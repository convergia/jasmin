"""Offline checks for the widened Twisted requirement build step. No network.

Run from the repository root with any Python 3.10.12 or later:
    python convergia/test_relax_twisted_pin.py
"""
import io
import re
import sys
import tarfile
import tempfile
import unittest
import zipfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import relax_twisted_pin as relax  # noqa: E402


def pins(path):
    found = {}
    for line in path.read_text(encoding='utf-8').splitlines():
        match = re.match(r'^([A-Za-z0-9_.\-]+)==([^\s;]+)', line.strip())
        if match:
            found[match.group(1).lower()] = match.group(2)
    return found


def make_sdist(folder, top, files, extra=None):
    archive = Path(folder) / (top + '.tar.gz')
    with tarfile.open(archive, 'w:gz') as tar:
        for name, text in files.items():
            data = text.encode('utf-8')
            info = tarfile.TarInfo(top + '/' + name)
            info.size = len(data)
            tar.addfile(info, io.BytesIO(data))
        if extra is not None:
            tar.addfile(extra, io.BytesIO(b''))
    return archive


def make_wheel(folder, requires):
    wheel = Path(folder) / 'demo-1.0-py3-none-any.whl'
    meta = 'Metadata-Version: 2.1\nName: demo\nVersion: 1.0\n'
    meta += ''.join('Requires-Dist: %s\n' % r for r in requires)
    with zipfile.ZipFile(wheel, 'w') as zf:
        zf.writestr('demo-1.0.dist-info/METADATA', meta)
    return wheel


class RelaxPin(unittest.TestCase):
    def test_only_the_pin_changes(self):
        with tempfile.TemporaryDirectory() as tmp:
            source = Path(tmp) / 'setup.py'
            source.write_text("install_requires=['Twisted~=23.10.0'],\nname='x'\n", encoding='utf-8')
            relax.relax(tmp, 'setup.py')
            self.assertEqual(source.read_text(encoding='utf-8'),
                             "install_requires=['Twisted>=23.10.0,<27'],\nname='x'\n")

    def test_missing_or_repeated_pin_is_refused(self):
        for text in ('Twisted~=24.7.0\n', 'Twisted~=23.10.0\nTwisted~=23.10.0\n'):
            with tempfile.TemporaryDirectory() as tmp:
                (Path(tmp) / 'requirements.txt').write_text(text, encoding='utf-8')
                with self.assertRaises(ValueError):
                    relax.relax(tmp, 'requirements.txt')

    def test_extract_returns_the_single_top_folder(self):
        with tempfile.TemporaryDirectory() as tmp:
            archive = make_sdist(tmp, 'smpp.twisted3-0.8', {'requirements.txt': 'Twisted~=23.10.0\n'})
            root = relax.extract(archive, Path(tmp) / 'out')
            self.assertEqual(root.name, 'smpp.twisted3-0.8')
            relax.relax(root, 'requirements.txt')

    def test_extract_refuses_paths_outside_the_folder(self):
        with tempfile.TemporaryDirectory() as tmp:
            escape = tarfile.TarInfo('txAMQP3-0.9.4/../../escape.txt')
            archive = make_sdist(tmp, 'txAMQP3-0.9.4', {'setup.py': 'x\n'}, extra=escape)
            with self.assertRaises(Exception):
                relax.extract(archive, Path(tmp) / 'out')
            self.assertFalse((Path(tmp) / 'escape.txt').exists())

    def test_wheel_metadata_check(self):
        with tempfile.TemporaryDirectory() as tmp:
            relax.check_wheel(make_wheel(tmp, ['Twisted<27,>=23.10.0']))
        for requires in (['Twisted~=23.10.0'], [], ['Twisted>=23.10.0']):
            with tempfile.TemporaryDirectory() as tmp:
                with self.assertRaises(ValueError):
                    relax.check_wheel(make_wheel(tmp, requires))

    def test_sdist_list_matches_the_pinned_requirements(self):
        pinned = pins(HERE / 'requirements.txt')
        rebuilt = pins(HERE / 'requirements-twisted-sdists.txt')
        self.assertEqual(set(rebuilt), {'txamqp3', 'smpp.twisted3'})
        for name, version in rebuilt.items():
            self.assertEqual(pinned[name], version, name)
        self.assertEqual({k.lower() for k in relax.PACKAGES},
                         {'%s-%s' % (n, v) for n, v in rebuilt.items()})
        major = int(pinned['twisted'].split('.')[0])
        self.assertTrue(23 <= major < 27, pinned['twisted'])


if __name__ == '__main__':
    unittest.main()
