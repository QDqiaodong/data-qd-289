"""Acceptance tests for the artifact-aware quality gate."""
import threading
import time
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from artifact_checks import ArtifactChecks, Run, payload_usage


BUNDLE_A = b'A' * 100
BUNDLE_B = b'B' * 100
SUMMARY = b'summary'           # 7 bytes


def write_project(root):
    (root / 'checks').mkdir()
    (root / 'lib').mkdir()
    (root / 'lib' / 'dep.py').write_text('MODE = "A"\n')
    (root / 'checks' / 'gen.py').write_text(
        'from pathlib import Path\n'
        'import artifact_checks, lib.dep as dep\n'
        'root = Path(__file__).resolve().parents[1]\n'
        'with artifact_checks.open_output("bundle") as out:\n'
        '    out.write(b"B" * 100 if (root / "use_b.flag").is_file() else b"A" * 100)\n'
    )
    (root / 'checks' / 'left.py').write_text(
        'from pathlib import Path\n'
        'import artifact_checks\n'
        'root = Path(__file__).resolve().parents[1]\n'
        'with artifact_checks.open_input("bundle") as src:\n'
        '    bundle = src.read()\n'
        'if (root / "left_extra.flag").is_file():\n'
        '    (root / "lib" / "helper.py").read_text()\n'
        'with artifact_checks.open_output("left_out") as out:\n'
        '    out.write(b"L" + bundle[:1] + b"side-output")\n'
    )
    (root / 'checks' / 'right.py').write_text(
        'from pathlib import Path\n'
        'import artifact_checks, time\n'
        'root = Path(__file__).resolve().parents[1]\n'
        'with artifact_checks.open_input("bundle") as src:\n'
        '    bundle = src.read()\n'
        'with artifact_checks.open_output("right_out") as out:\n'
        '    out.write(b"R" + bundle[:1] + b"side-output")\n'
        'if (root / "pause.flag").is_file():\n'
        '    while not (root / "resume.flag").is_file():\n'
        '        time.sleep(0.01)\n'
        'if (root / "right_fail.flag").is_file():\n'
        '    raise RuntimeError("right fails on purpose")\n'
    )
    (root / 'checks' / 'summary.py').write_text(
        'import artifact_checks\n'
        'with artifact_checks.open_input("left_out") as a:\n'
        '    left = a.read()\n'
        'with artifact_checks.open_input("right_out") as b:\n'
        '    right = b.read()\n'
        'with artifact_checks.open_output("summary") as out:\n'
        '    out.write(b"summary")\n'
    )
    (root / 'checks' / 'standalone.py').write_text(
        'import lib.dep\n'
        'import artifact_checks\n'
        'with artifact_checks.open_output("standalone_out") as out:\n'
        '    out.write(b"independent!")\n'
    )
    (root / 'lib' / 'helper.py').write_text('def helper():\n    return 1\n')


def jobs():
    return {
        'checks/gen.py': {'inputs': [], 'outputs': ['bundle']},
        'checks/left.py': {'inputs': ['bundle'], 'outputs': ['left_out']},
        'checks/right.py': {'inputs': ['bundle'], 'outputs': ['right_out']},
        'checks/summary.py': {
            'inputs': ['left_out', 'right_out'], 'outputs': ['summary']},
        'checks/standalone.py': {'inputs': [], 'outputs': ['standalone_out']},
    }


class PipelineTests(unittest.TestCase):
    def build(self, root, budget=271):
        write_project(root)
        return ArtifactChecks(root, root / 'store', jobs(), byte_budget=budget)

    def test_full_artifact_pipeline_acceptance(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            checks = self.build(root)
            first = checks.run({'lib/dep.py'})
            self.assertEqual(first, Run(
                ('checks/gen.py', 'checks/left.py', 'checks/right.py',
                 'checks/standalone.py', 'checks/summary.py'),
                (), (), True))
            self.assertEqual(checks.read_published('bundle'), BUNDLE_A)

            # Source change that keeps the produced bytes identical: the
            # directly affected generator and standalone checks rerun, but no
            # artifact consumer (left, right, summary) is started.
            dep = root / 'lib' / 'dep.py'
            dep.write_text('MODE = "A"\n# touched\n')
            same = checks.run({'lib/dep.py'})
            self.assertEqual(same, Run(
                ('checks/gen.py', 'checks/standalone.py'), (), (), True))
            self.assertEqual(sorted(
                set(same.selected) &
                {'checks/left.py', 'checks/right.py', 'checks/summary.py'}), [])
            self.assertEqual(checks.read_published('bundle'), BUNDLE_A)

            # Now the same dependency change makes the generator emit B.
            dep.write_text('MODE = "B"\n')
            (root / 'use_b.flag').touch()
            (root / 'pause.flag').touch()
            (root / 'right_fail.flag').touch()
            holder = {}
            thread = threading.Thread(
                target=lambda: holder.setdefault('result', checks.run({'lib/dep.py'})))
            thread.start()
            tmp_dir = root / 'store' / 'payload' / 'tmp'
            deadline = time.monotonic() + 5
            while time.monotonic() < deadline:
                candidates = list(tmp_dir.iterdir())
                if any('right' in p.name for p in candidates):
                    break
                time.sleep(0.01)
            self.assertTrue(any('right' in p.name for p in tmp_dir.iterdir()))
            # Readers still observe the previous publication while the batch
            # is paused in the right-hand check.
            self.assertEqual(checks.read_published('bundle'), BUNDLE_A)
            physical = payload_usage(root / 'store' / 'payload')
            # Exact on-disk accounting at the pause point:
            #   published generation A: bundle 100 + left 13 + right 13
            #                            + standalone 12 + summary 7 = 145
            #   candidate generation B: bundle 100 + left 13 + right 13 = 126
            #     (different artifact names always occupy separate files;
            #      only same-name identical bytes may share an inode)
            # Total = 271, i.e. the full two-generation budget.
            self.assertEqual(physical, 271)
            self.assertLessEqual(physical, checks.budget)
            # No room for a consumer to take another full copy of bundle.
            self.assertGreater(physical + len(BUNDLE_B), checks.budget)
            (root / 'resume.flag').touch()
            thread.join(timeout=10)
            self.assertFalse(thread.is_alive())
            self.assertEqual(holder['result'], Run(
                ('checks/gen.py', 'checks/left.py', 'checks/right.py',
                 'checks/standalone.py'),
                ('checks/right.py',), ('checks/summary.py',), False))
            self.assertEqual(checks.read_published('bundle'), BUNDLE_A)
            # Failed-batch candidate space is released.
            self.assertEqual(list(tmp_dir.iterdir()), [])

            # Reopen the same store: the last successful publication survives.
            del checks
            checks = ArtifactChecks(root, root / 'store', jobs(), byte_budget=271)
            self.assertEqual(checks.read_published('bundle'), BUNDLE_A)

            # Fix the right check; left now also reads a previously uncovered
            # source file.  Passing that unknown path forces a full batch.
            (root / 'right_fail.flag').unlink()
            (root / 'pause.flag').unlink()
            (root / 'resume.flag').unlink()
            (root / 'left_extra.flag').touch()
            retry = checks.run({'lib/dep.py', 'lib/helper.py'})
            self.assertEqual(retry.selected, (
                'checks/gen.py', 'checks/left.py', 'checks/right.py',
                'checks/standalone.py', 'checks/summary.py'))
            self.assertTrue(retry.published)
            self.assertEqual(retry.failed, retry.blocked, ())
            self.assertEqual(checks.read_published('bundle'), BUNDLE_B)
            self.assertEqual(checks.read_published('left_out'), b'LB' + b'side-output')
            self.assertEqual(checks.read_published('right_out'), b'RB' + b'side-output')

            # Both consumers actually observed B through their input streams.
            # (Their published outputs embed the first byte of the input.)
            self.assertEqual(checks.read_published('left_out')[1:2], b'B')
            self.assertEqual(checks.read_published('right_out')[1:2], b'B')
            # Summary ran exactly once in this batch and published.
            self.assertEqual(checks.read_published('summary'), SUMMARY)
            self.assertLessEqual(payload_usage(root / 'store' / 'payload'), checks.budget)

    def test_impact_driven_subset_and_full_unknown_path_fallback(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            checks = self.build(root)
            checks.run({'lib/dep.py'})
            result = checks.run({'lib/dep.py'})
            # dep.py is covered by gen and standalone, so this is an ordinary
            # impact-driven rerun rather than a full fallback.
            self.assertEqual(result.selected,
                             ('checks/gen.py', 'checks/standalone.py'))
            self.assertTrue(result.published)

    def test_unknown_changed_path_forces_full_batch(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            checks = self.build(root)
            checks.run(set())
            result = checks.run({'never_seen.py'})
            self.assertEqual(len(result.selected), 5)
            self.assertTrue(result.published)


class BoundaryTests(unittest.TestCase):
    def test_sized_budget_identical_rewrite_fits(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            (root / 'gen.py').write_text(
                'import artifact_checks\n'
                'with artifact_checks.open_output("data") as out:\n'
                '    out.write(b"x" * 50)\n')
            (root / 'use.py').write_text(
                'import artifact_checks\n'
                'with artifact_checks.open_input("data") as src:\n'
                '    assert src.read() == b"x" * 50\n'
                'with artifact_checks.open_output("seen") as out:\n'
                '    out.write(b"ok")\n')
            jobs = {
                'gen.py': {'inputs': [], 'outputs': ['data']},
                'use.py': {'inputs': ['data'], 'outputs': ['seen']},
            }
            checks = ArtifactChecks(root, root / 'store', jobs, byte_budget=52)
            self.assertTrue(checks.run(set()).published)
            # Touch the generator source; it rewrites the same 50 bytes and the
            # candidate hard-links the published inode, so 52 bytes suffice.
            (root / 'gen.py').write_text((root / 'gen.py').read_text() + '\n')
            result = checks.run({'gen.py'})
            self.assertEqual(result.failed, ())
            self.assertTrue(result.published)
            self.assertEqual(checks.read_published('data'), b'x' * 50)

    def test_sized_budget_changed_last_byte_fails_producer_and_blocks_successor(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            (root / 'gen.py').write_text(
                'from pathlib import Path\n'
                'import artifact_checks\n'
                'root = Path(__file__).resolve().parent\n'
                'with artifact_checks.open_output("data") as out:\n'
                '    if (root / "flip.flag").is_file():\n'
                '        out.write(b"x" * 49 + b"y")\n'
                '    else:\n'
                '        out.write(b"x" * 50)\n')
            (root / 'use.py').write_text(
                'import artifact_checks\n'
                'with artifact_checks.open_input("data") as src:\n'
                '    src.read()\n'
                'with artifact_checks.open_output("seen") as out:\n'
                '    out.write(b"ok")\n')
            jobs = {
                'gen.py': {'inputs': [], 'outputs': ['data']},
                'use.py': {'inputs': ['data'], 'outputs': ['seen']},
            }
            checks = ArtifactChecks(root, root / 'store', jobs, byte_budget=52)
            self.assertTrue(checks.run(set()).published)
            (root / 'flip.flag').touch()
            result = checks.run({'gen.py'})
            self.assertEqual(result.failed, ('gen.py',))
            self.assertEqual(result.blocked, ('use.py',))
            self.assertFalse(result.published)
            self.assertEqual(checks.read_published('data'), b'x' * 50)
            self.assertEqual(list((root / 'store' / 'payload' / 'tmp').iterdir()), [])
            # Retrying without the flip still works against the old publication.
            (root / 'flip.flag').unlink()
            retry = checks.run({'gen.py'})
            self.assertTrue(retry.published)


class ValidationTests(unittest.TestCase):
    def _base(self, root):
        (root / 'a.py').write_text('import artifact_checks\n')
        (root / 'b.py').write_text('import artifact_checks\n')
        return root

    def test_rejected_configs(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            self._base(root)
            store = root / 'store'
            with self.assertRaises(ValueError):
                ArtifactChecks(root, store, {}, byte_budget=1024)
            with self.assertRaises(ValueError):
                ArtifactChecks(root, store,
                               {'a.py': {'inputs': [], 'outputs': []}},
                               byte_budget=0)
            with self.assertRaises(ValueError):
                ArtifactChecks(root, store,
                               {'a.py': {'inputs': [], 'outputs': []}},
                               byte_budget=32 * 1024 * 1024 + 1)
            bad_name = {'a.py': {'inputs': ['bad name'], 'outputs': []}}
            with self.assertRaises(ValueError):
                ArtifactChecks(root, store, bad_name, byte_budget=1024)
            no_producer = {
                'a.py': {'inputs': ['ghost'], 'outputs': []},
                'b.py': {'inputs': [], 'outputs': []},
            }
            with self.assertRaises(ValueError):
                ArtifactChecks(root, store, no_producer, byte_budget=1024)
            two_producers = {
                'a.py': {'inputs': [], 'outputs': ['dup']},
                'b.py': {'inputs': [], 'outputs': ['dup']},
            }
            with self.assertRaises(ValueError):
                ArtifactChecks(root, store, two_producers, byte_budget=1024)
            cycle = {
                'a.py': {'inputs': ['y'], 'outputs': ['x']},
                'b.py': {'inputs': ['x'], 'outputs': ['y']},
            }
            with self.assertRaises(ValueError):
                ArtifactChecks(root, store, cycle, byte_budget=1024)
            with self.assertRaises(ValueError):
                ArtifactChecks(root, store,
                               {'../escape.py': {'inputs': [], 'outputs': []}},
                               byte_budget=1024)
            with self.assertRaises(ValueError):
                ArtifactChecks(root, store,
                               {'missing.py': {'inputs': [], 'outputs': []}},
                               byte_budget=1024)

    def test_store_is_bound_to_one_job_configuration(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            self._base(root)
            jobs_a = {'a.py': {'inputs': [], 'outputs': []}}
            checks = ArtifactChecks(root, root / 'store', jobs_a, byte_budget=1024)
            checks.run(set())
            jobs_b = {'b.py': {'inputs': [], 'outputs': []}}
            with self.assertRaises(ValueError):
                ArtifactChecks(root, root / 'store', jobs_b, byte_budget=1024)
            # Same jobs but a different budget is also a different
            # configuration for the same store.
            with self.assertRaises(ValueError):
                ArtifactChecks(root, root / 'store', jobs_a, byte_budget=2048)

    def test_read_before_first_publication_raises_keyerror(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            self._base(root)
            checks = ArtifactChecks(
                root, root / 'store',
                {'a.py': {'inputs': [], 'outputs': ['x']}}, byte_budget=1024)
            with self.assertRaises(KeyError):
                checks.read_published('x')


class InterfaceTests(unittest.TestCase):
    def _checks(self, root, gen_body, check_body, budget=4096,
                extra_outputs=()):
        (root / 'gen.py').write_text(
            'import artifact_checks\n'
            'with artifact_checks.open_output("data") as out:\n' + gen_body)
        outputs = ['seen', *extra_outputs]
        (root / 'use.py').write_text(
            'import artifact_checks\n' + check_body +
            ''.join(f'with artifact_checks.open_output("{n}") as out:\n'
                    f'    out.write(b"")\n' for n in outputs))
        jobs = {
            'gen.py': {'inputs': [], 'outputs': ['data']},
            'use.py': {'inputs': ['data'], 'outputs': outputs},
        }
        return ArtifactChecks(root, root / 'store', jobs, byte_budget=budget)

    def test_undeclared_access_and_caught_interface_errors_fail_script(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            (root / 'gen.py').write_text(
                'import artifact_checks\n'
                'try:\n'
                '    with artifact_checks.open_output("not_declared") as out:\n'
                '        out.write(b"x")\n'
                'except Exception:\n'
                '    pass\n'
                'with artifact_checks.open_output("data") as out:\n'
                '    out.write(b"ok")\n')
            (root / 'use.py').write_text(
                'import artifact_checks\n'
                'with artifact_checks.open_output("seen") as out:\n'
                '    out.write(b"")\n')
            jobs = {
                'gen.py': {'inputs': [], 'outputs': ['data']},
                'use.py': {'inputs': ['data'], 'outputs': ['seen']},
            }
            checks = ArtifactChecks(root, root / 'store', jobs, byte_budget=4096)
            result = checks.run(set())
            self.assertEqual(result.failed, ('gen.py',))
            self.assertEqual(result.blocked, ('use.py',))
            self.assertFalse(result.published)
            self.assertEqual(list((root / 'store' / 'payload' / 'tmp').iterdir()), [])

    def test_undeclared_input_access_fails(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            checks = self._checks(root, '    out.write(b"abc")\n',
                                  'try:\n    artifact_checks.open_input("ghost")\n'
                                  'except Exception:\n    pass\n')
            result = checks.run(set())
            self.assertEqual(result.failed, ('use.py',))
            self.assertTrue(result.published is False or result.failed)

    def test_chunk_limits_are_enforced(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            # Oversized write.
            checks = self._checks(
                root, f'    out.write(b"x" * {64 * 1024 + 1})\n',
                'pass\n')
            result = checks.run(set())
            self.assertEqual(result.failed, ('gen.py',))
            self.assertEqual(result.blocked, ('use.py',))
        with TemporaryDirectory() as temp:
            root = Path(temp)
            # Oversized read.
            checks = self._checks(
                root, '    out.write(b"abc")\n',
                f'with artifact_checks.open_input("data") as src:\n'
                f'    src.read({64 * 1024 + 1})\n')
            result = checks.run(set())
            self.assertEqual(result.failed, ('use.py',))

    def test_seek_restarts_from_beginning_and_two_opens_are_independent(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            checks = self._checks(
                root, '    out.write(b"abcdef")\n',
                'with artifact_checks.open_input("data") as src:\n'
                '    assert src.read(2) == b"ab"\n'
                '    src.seek(0)\n'
                '    assert src.read(3) == b"abc"\n'
                'with artifact_checks.open_input("data") as src:\n'
                '    assert src.read(10) == b"abcdef"\n')
            result = checks.run(set())
            self.assertEqual(result.failed, ())
            self.assertTrue(result.published)

    def test_output_must_be_opened_exactly_once(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            (root / 'gen.py').write_text(
                'import artifact_checks\n'
                'with artifact_checks.open_output("data") as out:\n'
                '    out.write(b"abc")\n'
                'with artifact_checks.open_output("data") as out:\n'
                '    out.write(b"def")\n')
            (root / 'use.py').write_text(
                'import artifact_checks\n'
                'with artifact_checks.open_output("seen") as out:\n'
                '    out.write(b"")\n')
            jobs = {
                'gen.py': {'inputs': [], 'outputs': ['data']},
                'use.py': {'inputs': ['data'], 'outputs': ['seen']},
            }
            checks = ArtifactChecks(root, root / 'store', jobs, byte_budget=4096)
            result = checks.run(set())
            self.assertEqual(result.failed, ('gen.py',))
            self.assertEqual(result.blocked, ('use.py',))

    def test_missing_output_is_a_failure_and_zero_byte_output_is_valid(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            (root / 'gen.py').write_text(
                'import artifact_checks\n'  # declares data but never writes it
                'pass\n')
            (root / 'use.py').write_text(
                'import artifact_checks\n'
                'with artifact_checks.open_input("data") as src:\n'
                '    assert src.read() == b""\n'
                'with artifact_checks.open_output("seen") as out:\n'
                '    out.write(b"")\n')
            jobs = {
                'gen.py': {'inputs': [], 'outputs': ['data']},
                'use.py': {'inputs': ['data'], 'outputs': ['seen']},
            }
            checks = ArtifactChecks(root, root / 'store', jobs, byte_budget=4096)
            result = checks.run(set())
            self.assertEqual(result.failed, ('gen.py',))
        with TemporaryDirectory() as temp:
            root = Path(temp)
            checks = self._checks(root, '    out.write(b"")\n',
                                  'with artifact_checks.open_input("data") as src:\n'
                                  '    assert src.read() == b""\n')
            result = checks.run(set())
            self.assertTrue(result.published)
            self.assertEqual(checks.read_published('data'), b'')

    def test_script_exception_and_timeout_fail_the_responsible_script(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            (root / 'gen.py').write_text('raise RuntimeError("boom")\n')
            (root / 'use.py').write_text(
                'import artifact_checks\n'
                'with artifact_checks.open_output("seen") as out:\n'
                '    out.write(b"")\n')
            jobs = {
                'gen.py': {'inputs': [], 'outputs': ['data']},
                'use.py': {'inputs': ['data'], 'outputs': ['seen']},
            }
            checks = ArtifactChecks(root, root / 'store', jobs, byte_budget=4096)
            result = checks.run(set())
            self.assertEqual(result.failed, ('gen.py',))
            self.assertEqual(result.blocked, ('use.py',))
        with TemporaryDirectory() as temp:
            root = Path(temp)
            (root / 'gen.py').write_text('import time\ntime.sleep(20)\n')
            (root / 'use.py').write_text(
                'import artifact_checks\n'
                'with artifact_checks.open_output("seen") as out:\n'
                '    out.write(b"")\n')
            jobs = {
                'gen.py': {'inputs': [], 'outputs': ['data']},
                'use.py': {'inputs': ['data'], 'outputs': ['seen']},
            }
            checks = ArtifactChecks(root, root / 'store', jobs, byte_budget=4096)
            start = time.monotonic()
            result = checks.run(set())
            self.assertLess(time.monotonic() - start, 15)
            self.assertEqual(result.failed, ('gen.py',))
            self.assertEqual(result.blocked, ('use.py',))
            self.assertEqual(list((root / 'store' / 'payload' / 'tmp').iterdir()), [])

    def test_true_prefix_of_old_artifact_is_charged_in_full(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            (root / 'gen.py').write_text(
                'from pathlib import Path\n'
                'import artifact_checks\n'
                'root = Path(__file__).resolve().parent\n'
                'with artifact_checks.open_output("data") as out:\n'
                '    if (root / "shrink.flag").is_file():\n'
                '        out.write(b"abcd")\n'
                '    else:\n'
                '        out.write(b"abcdefghij")\n')
            (root / 'use.py').write_text(
                'import artifact_checks\n'
                'with artifact_checks.open_output("seen") as out:\n'
                '    out.write(b"")\n')
            jobs = {
                'gen.py': {'inputs': [], 'outputs': ['data']},
                'use.py': {'inputs': ['data'], 'outputs': ['seen']},
            }
            # Budget holds the 10-byte original, but not 10 + a 4-byte
            # candidate even though the candidate is a prefix of the old one.
            checks = ArtifactChecks(root, root / 'store', jobs, byte_budget=10)
            self.assertTrue(checks.run(set()).published)
            (root / 'shrink.flag').touch()
            result = checks.run({'gen.py'})
            self.assertEqual(result.failed, ('gen.py',))
            self.assertEqual(checks.read_published('data'), b'abcdefghij')

    def test_matching_prefix_writes_are_free_until_first_divergence(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            (root / 'gen.py').write_text(
                'from pathlib import Path\n'
                'import artifact_checks\n'
                'root = Path(__file__).resolve().parent\n'
                'with artifact_checks.open_output("data") as out:\n'
                '    if (root / "flip.flag").is_file():\n'
                '        out.write(b"abcX")\n'
                '    else:\n'
                '        out.write(b"abcZ")\n')
            (root / 'use.py').write_text(
                'import artifact_checks\n'
                'with artifact_checks.open_output("seen") as out:\n'
                '    out.write(b"")\n')
            jobs = {
                'gen.py': {'inputs': [], 'outputs': ['data']},
                'use.py': {'inputs': ['data'], 'outputs': ['seen']},
            }
            # Exactly room for the old 4 bytes plus one full new 4-byte file;
            # prefix writes must not be charged early.
            checks = ArtifactChecks(root, root / 'store', jobs, byte_budget=8)
            self.assertTrue(checks.run(set()).published)
            (root / 'flip.flag').touch()
            result = checks.run({'gen.py'})
            self.assertEqual(result.failed, ())
            self.assertTrue(result.published)
            self.assertEqual(checks.read_published('data'), b'abcX')

    def test_multi_chunk_and_rerun_bytes_are_hashed_and_compared_correctly(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            (root / 'gen.py').write_text(
                'from pathlib import Path\n'
                'import artifact_checks\n'
                'root = Path(__file__).resolve().parent\n'
                'with artifact_checks.open_output("data") as out:\n'
                '    for i in range(4):\n'
                '        out.write(bytes([65 + i]) * 40000)\n'
                '    if (root / "flip.flag").is_file():\n'
                '        out.write(b"Z")\n')
            (root / 'use.py').write_text(
                'import artifact_checks\n'
                'with artifact_checks.open_input("data") as src:\n'
                '    total = b""\n'
                '    while True:\n'
                '        chunk = src.read(65536)\n'
                '        if not chunk:\n'
                '            break\n'
                '        total += chunk\n'
                'assert len(total) in (160000, 160001)\n'
                'with artifact_checks.open_output("seen") as out:\n'
                '    out.write(str(len(total)).encode())\n')
            jobs = {
                'gen.py': {'inputs': [], 'outputs': ['data']},
                'use.py': {'inputs': ['data'], 'outputs': ['seen']},
            }
            checks = ArtifactChecks(root, root / 'store', jobs, byte_budget=500000)
            first = checks.run(set())
            self.assertTrue(first.published)
            expected = b''.join(bytes([65 + i]) * 40000 for i in range(4))
            self.assertEqual(checks.read_published('data', 0, 65536),
                             expected[:65536])
            # Rerun with identical bytes: the consumer must not be selected.
            again = checks.run({'gen.py'})
            self.assertEqual(again.selected, ('gen.py',))
            self.assertTrue(again.published)
            self.assertEqual(checks.read_published('seen'), b'160000')
            # One extra byte changes the content; the consumer must rerun.
            (root / 'flip.flag').touch()
            changed = checks.run({'gen.py'})
            self.assertEqual(tuple(sorted(changed.selected)),
                             ('gen.py', 'use.py'))
            self.assertTrue(changed.published)
            self.assertEqual(checks.read_published('seen'), b'160001')
            self.assertEqual(checks.read_published('data', 160000, 65536), b'Z')

    def test_only_one_batch_at_a_time(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            (root / 'gen.py').write_text(
                'import artifact_checks\n'
                'with artifact_checks.open_output("data") as out:\n'
                '    out.write(b"abc")\n')
            (root / 'use.py').write_text(
                'import artifact_checks\n'
                'with artifact_checks.open_output("seen") as out:\n'
                '    out.write(b"")\n')
            jobs = {
                'gen.py': {'inputs': [], 'outputs': ['data']},
                'use.py': {'inputs': ['data'], 'outputs': ['seen']},
            }
            checks = ArtifactChecks(root, root / 'store', jobs, byte_budget=4096)
            checks.run(set())
            checks2 = ArtifactChecks(root, root / 'store', jobs, byte_budget=4096)
            lock = checks2._batch_lock()
            lock.__enter__()
            try:
                with self.assertRaises(RuntimeError):
                    checks.run(set())
                # A reader never needs the batch lock.
                self.assertEqual(checks.read_published('data'), b'abc')
            finally:
                lock.__exit__(None, None, None)

    def test_one_mib_artifact_limit(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            (root / 'gen.py').write_text(
                'import artifact_checks\n'
                'with artifact_checks.open_output("data") as out:\n'
                f'    for _ in range({1024 * 1024 // 64 // 1024 + 1}):\n'
                f'        out.write(b"x" * {64 * 1024})\n')
            (root / 'use.py').write_text(
                'import artifact_checks\n'
                'with artifact_checks.open_output("seen") as out:\n'
                '    out.write(b"")\n')
            jobs = {
                'gen.py': {'inputs': [], 'outputs': ['data']},
                'use.py': {'inputs': ['data'], 'outputs': ['seen']},
            }
            checks = ArtifactChecks(root, root / 'store', jobs,
                                    byte_budget=2 * 1024 * 1024)
            result = checks.run(set())
            self.assertEqual(result.failed, ('gen.py',))


if __name__ == '__main__':
    unittest.main()
