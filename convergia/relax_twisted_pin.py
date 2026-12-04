"""Rebuild txAMQP3 and smpp.twisted3 with a widened Twisted requirement.

Both packages are the latest releases from the Jasmin maintainers and declare
Twisted~=23.10.0 in their metadata only. The fork runs a newer Twisted to clear
published advisories, so pip check would fail on that pin. This helper changes
the requirement and nothing else, then checks the built wheel's metadata.
See the "Widened Twisted requirement" entry in convergia/patches.md.

Image build use (sdists downloaded with pip --require-hashes beforehand):
    python relax_twisted_pin.py <sdist_dir> <wheel_dir>
"""
import email.parser
import subprocess
import sys
import tarfile
import tempfile
import zipfile
from pathlib import Path

OLD = 'Twisted~=23.10.0'
NEW = 'Twisted>=23.10.0,<27'
# Distribution file name -> file inside the sdist that setup.py reads the pin from.
PACKAGES = {
    'txAMQP3-0.9.4': 'setup.py',
    'smpp.twisted3-0.8': 'requirements.txt',
}


def relax(source_root, filename):
    """Replace the single Twisted pin in one source file; refuse anything else."""
    path = Path(source_root) / filename
    text = path.read_text(encoding='utf-8')
    if text.count(OLD) != 1:
        raise ValueError('Expected exactly one %s in %s' % (OLD, filename))
    path.write_text(text.replace(OLD, NEW), encoding='utf-8')


def extract(archive, dest):
    """Unpack one sdist with the safe data filter and return its top folder."""
    with tarfile.open(archive, 'r:gz') as tar:
        tops = {member.name.split('/')[0] for member in tar.getmembers()}
        if len(tops) != 1:
            raise ValueError('Unexpected sdist layout in ' + Path(archive).name)
        tar.extractall(dest, filter='data')
    return Path(dest) / tops.pop()


def wheel_requirements(wheel):
    with zipfile.ZipFile(wheel) as zf:
        name = next(n for n in zf.namelist() if n.endswith('.dist-info/METADATA'))
        meta = email.parser.Parser().parsestr(zf.read(name).decode('utf-8'))
    return meta.get_all('Requires-Dist') or []


def parse_requirement(text):
    """'Twisted (<27,>=23.10.0)' -> ('twisted', frozenset({'<27', '>=23.10.0'}))."""
    text = text.split(';')[0].replace(' ', '').replace('(', '').replace(')', '')
    cut = next((i for i, c in enumerate(text) if c in '<>=!~'), len(text))
    return text[:cut].lower(), frozenset(s for s in text[cut:].split(',') if s)


def check_wheel(wheel):
    twisted = [parse_requirement(r) for r in wheel_requirements(wheel)
               if parse_requirement(r)[0] == 'twisted']
    if twisted != [parse_requirement(NEW)]:
        raise ValueError('Unexpected Twisted requirement in ' + Path(wheel).name)


def main(sdist_dir, wheel_dir):
    archives = sorted(Path(sdist_dir).glob('*.tar.gz'))
    found = {a.name[:-len('.tar.gz')] for a in archives}
    if found != set(PACKAGES):
        raise ValueError('Expected sdists %s, found %s' % (sorted(PACKAGES), sorted(found)))
    Path(wheel_dir).mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory() as work:
        for archive in archives:
            root = extract(archive, work)
            relax(root, PACKAGES[root.name])
            before = set(Path(wheel_dir).glob('*.whl'))
            subprocess.run([sys.executable, '-m', 'pip', 'wheel', '--no-deps', '--no-build-isolation',
                            '--wheel-dir', str(wheel_dir), str(root)], check=True)
            built = set(Path(wheel_dir).glob('*.whl')) - before
            if len(built) != 1:
                raise ValueError('Expected one wheel from ' + root.name)
            check_wheel(built.pop())
    print('Rebuilt with ' + NEW + ': ' + ', '.join(sorted(PACKAGES)))


if __name__ == '__main__':
    if len(sys.argv) != 3:
        sys.exit(__doc__)
    main(sys.argv[1], sys.argv[2])
