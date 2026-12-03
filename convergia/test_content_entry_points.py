"""Offline checks for the msgid plugin lookup in jasmin.managers.content. No network.

setuptools 81 and later no longer ship pkg_resources, so the lookup uses
importlib.metadata. Run from the repository root with the pinned dependencies
installed (inside the image, as for test_bind_password.py):
    python convergia/test_content_entry_points.py
"""
import importlib
import subprocess
import sys
import tempfile
import textwrap
import unittest
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


class MsgidPluginLookup(unittest.TestCase):
    def test_module_does_not_need_pkg_resources(self):
        source = (ROOT / 'jasmin/managers/content.py').read_text(encoding='utf-8')
        self.assertNotIn('pkg_resources', source)

    def test_default_generator_returns_a_uuid(self):
        sys.path.insert(0, str(ROOT))
        try:
            content = importlib.import_module('jasmin.managers.content')
        finally:
            sys.path.remove(str(ROOT))
        value = content.randomUniqueId(None, None, None, None)
        self.assertEqual(str(uuid.UUID(value)), value)

    def test_registered_plugin_replaces_the_default(self):
        with tempfile.TemporaryDirectory() as tmp:
            Path(tmp, 'fake_msgid.py').write_text(
                'def make(pdu_type, uid, source_cid, destination_cid):\n    return "plugin-id"\n',
                encoding='utf-8')
            info = Path(tmp, 'fake_msgid-1.0.dist-info')
            info.mkdir()
            (info / 'METADATA').write_text('Metadata-Version: 2.1\nName: fake-msgid\nVersion: 1.0\n',
                                           encoding='utf-8')
            (info / 'entry_points.txt').write_text('[jasmin.content]\nmsgid = fake_msgid:make\n',
                                                   encoding='utf-8')
            script = textwrap.dedent('''
                import sys
                sys.path[:0] = [sys.argv[1], sys.argv[2]]
                from jasmin.managers import content
                print(content.randomUniqueId(None, None, None, None))
            ''')
            run = subprocess.run([sys.executable, '-c', script, tmp, str(ROOT)],
                                 capture_output=True, text=True, check=True)
        self.assertEqual(run.stdout.strip().splitlines()[-1], 'plugin-id')


if __name__ == '__main__':
    unittest.main()
