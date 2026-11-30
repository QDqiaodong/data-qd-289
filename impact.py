"""Select and actually execute quality checks using last passing file coverage."""
import json
import os
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from tempfile import TemporaryDirectory


WORKER = Path(__file__).with_name('coverage_worker.py').resolve()


@dataclass(frozen=True)
class Run:
    selected: tuple
    failed: tuple


def relative(name):
    path = PurePosixPath(name)
    if path.is_absolute() or '..' in path.parts or not path.parts or path.as_posix() != name:
        raise ValueError(f'expected normalized project-relative path: {name}')
    return name


class Checks:
    def __init__(self, project, catalog, suite):
        self.project = Path(project).resolve()
        self.catalog = Path(catalog).resolve()
        self.suite = tuple(sorted({relative(test) for test in suite}))
        if not self.suite:
            raise ValueError('empty suite')
        if any(not (self.project / test).resolve().is_relative_to(self.project) for test in self.suite):
            raise ValueError('checks must live in the project directory')

    def run(self, changed):
        changed = {relative(path) for path in changed}
        prior = json.loads(self.catalog.read_text()) if self.catalog.exists() else {}
        if prior.get('project') == str(self.project) and set(prior.get('tests', {})) == set(self.suite):
            coverage = prior['tests']
        else:
            coverage = {}
        known = {path for paths in coverage.values() for path in paths}
        if not coverage or changed - known:
            selected = self.suite
        else:
            selected = tuple(test for test in self.suite if changed.intersection(coverage[test]))
        failed = []
        observed = dict(coverage)
        with TemporaryDirectory(dir=self.catalog.parent) as work:
            for idx, test in enumerate(selected):
                output = Path(work) / f'{idx}.json'
                command = [sys.executable, '-I', '-B', '-X', f'pycache_prefix={work}/pycache',
                           str(WORKER), str(self.project), test, str(output)]
                try:
                    result = subprocess.run(command, cwd=self.project, capture_output=True, timeout=5)
                except subprocess.TimeoutExpired:
                    failed.append(test)
                    continue
                if result.returncode != 0 or not output.is_file():
                    failed.append(test)
                else:
                    observed[test] = json.loads(output.read_text())
            if selected and not failed:
                staged = Path(work) / 'catalog.json'
                staged.write_text(json.dumps({'project': str(self.project), 'tests': observed}, sort_keys=True))
                os.replace(staged, self.catalog)
        return Run(selected, tuple(failed))
