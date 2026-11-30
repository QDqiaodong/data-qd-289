from pathlib import Path
from tempfile import TemporaryDirectory

from impact import Checks, Run


def fixture(root):
    for name in ('encode', 'decode'):
        (root / f'{name}.py').write_text(f'def value():\n    return "{name}"\n')
        (root / f'check_{name}.py').write_text(f'import {name}\nassert {name}.value() == "{name}"\n')
    return Checks(root, root / 'coverage.json', ('check_encode.py', 'check_decode.py'))


def exercise(root):
    checks = fixture(root)
    initial = checks.run(set())
    good = checks.catalog.read_bytes()
    (root / 'encode.py').write_text('def value():\n    return "regression"\n')
    failure = checks.run({'encode.py'})
    assert checks.catalog.read_bytes() == good
    (root / 'encode.py').write_text('def value():\n    return "encode"\n')
    unknown = checks.run({'new_path.py'})
    return initial, failure, unknown


if __name__ == '__main__':
    with TemporaryDirectory() as temp:
        first, failed, fallback = exercise(Path(temp))
        assert first == fallback == Run(('check_decode.py', 'check_encode.py'), ())
        assert failed == Run(('check_encode.py',), ('check_encode.py',))
        print(f'initial={first.selected} failed={failed.failed} fallback={fallback.selected}')
