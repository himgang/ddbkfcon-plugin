import os
from pathlib import Path
import sys
import tempfile
import unittest
from zipfile import ZipFile

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', '..', 'scripts'))
from build_archive import build


class ArchiveTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.target = self.root / 'ddbkfcon-connector/target'
        self.report = self.target / 'generated-sources/license/THIRD-PARTY.txt'
        self.report.parent.mkdir(parents=True)
        for name in ('LICENSE', 'NOTICE'):
            (self.root / name).write_text(name)
        (self.target / 'ddbkfcon-connector-1.2.jar').write_bytes(b'connector')
        jars = []
        for artifact in ('utils', 'utils-lite', 'slf4j-api'):
            jar = self.root / 'm2/org/example' / artifact / '3.0' / f'{artifact}-3.0.jar'
            jar.parent.mkdir(parents=True)
            jar.write_bytes(artifact.encode())
            jars.append(str(jar))
        (self.target / 'runtime-classpath.txt').write_text(os.pathsep.join(jars))
        self.report.write_text('Lists of 3 third-party dependencies.\n'
                               '     (MIT) Utils (org.example:utils:3.0 - https://example.org)\n'
                               '     (Apache-2.0) Lite (org.example:utils-lite:3.0 - https://example.org)\n'
                               '     (MIT) Only for tests (org.example:testing:3.0 - https://example.org)\n')

    def output(self, name):
        path = self.root / name
        path.mkdir()
        return path

    def test_contents_are_complete_and_repeatable(self):
        first, second = build(self.root, self.output('a')), build(self.root, self.output('b'))
        self.assertEqual(first.name, 'ddbkfcon-1.2.zip')
        self.assertEqual(first.read_bytes(), second.read_bytes())
        with ZipFile(first) as archive:
            self.assertEqual(archive.namelist(), ['ddbkfcon-1.2/' + name for name in (
                'LICENSE', 'NOTICE', 'README.txt', 'THIRD-PARTY.txt', 'ddbkfcon-connector-1.2.jar', 'utils-3.0.jar',
                'utils-lite-3.0.jar')])
            listed = archive.read('ddbkfcon-1.2/THIRD-PARTY.txt').decode()
        self.assertIn('(MIT) Utils', listed)
        self.assertIn('(Apache-2.0) Lite', listed)
        self.assertNotIn('Only for tests', listed)

    def test_a_library_without_a_licence_entry_is_refused(self):
        self.report.write_text(self.report.read_text().replace('utils-lite:3.0', 'utils-lite:2.9'))
        with self.assertRaisesRegex(RuntimeError, 'utils-lite-3.0.jar'):
            build(self.root, self.output('a'))

    def test_a_leftover_connector_jar_is_refused(self):
        (self.target / 'ddbkfcon-connector-1.1.jar').write_bytes(b'old')
        with self.assertRaisesRegex(RuntimeError, 'Expected one connector JAR'):
            build(self.root, self.output('a'))


if __name__ == '__main__':
    unittest.main()
