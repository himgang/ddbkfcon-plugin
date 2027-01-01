import hashlib
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch
from zipfile import ZipFile

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / 'scripts'))
import build_central_bundle as central


class CentralBundleTest(unittest.TestCase):
    def project(self, version='1.2', packed=b'jar'):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        root = Path(temp.name)
        target = root / 'ddbkfcon-connector/target'
        target.mkdir(parents=True)
        (root / 'pom.xml').write_text(f'<artifactId>ddbkfcon-parent</artifactId><version>{version}</version>')
        (root / 'ddbkfcon-connector/pom.xml').write_text('connector')
        for suffix, data in (('', b'jar'), ('-sources', b'sources'), ('-javadoc', b'javadoc')):
            (target / f'ddbkfcon-connector-{version}{suffix}.jar').write_bytes(data)
        archive = root / f'ddbkfcon-{version}.zip'
        with ZipFile(archive, 'w') as out:
            out.writestr(f'ddbkfcon-{version}/ddbkfcon-connector-{version}.jar', packed)
        return root, archive

    def test_every_file_is_signed_and_has_checksums(self):
        root, archive = self.project()

        def sign(command, check):
            Path(command[command.index('--output') + 1]).write_text('signature of ' + Path(command[-1]).name)
        with patch.object(subprocess, 'run', sign):
            central.build(root, archive, root / 'bundle.zip')
        with ZipFile(root / 'bundle.zip') as bundle:
            names = bundle.namelist()
            files = [name for name in names if not name.endswith(('.asc', '.md5', '.sha1', '.sha256', '.sha512'))]
            self.assertEqual([Path(name).name for name in files], [
                'ddbkfcon-parent-1.2.pom', 'ddbkfcon-connector-1.2.pom', 'ddbkfcon-connector-1.2.jar',
                'ddbkfcon-connector-1.2-sources.jar', 'ddbkfcon-connector-1.2-javadoc.jar', 'ddbkfcon-connector-1.2-plugin.zip'])
            self.assertEqual(len(names), 6 * len(files))
            for name in files:
                self.assertIn('signature of', bundle.read(name + '.asc').decode())
                self.assertEqual(bundle.read(name + '.sha1').decode(), hashlib.sha1(bundle.read(name)).hexdigest())

    def test_refuses_a_snapshot_and_files_of_different_builds(self):
        with self.assertRaisesRegex(RuntimeError, 'Not a release'):
            central.contents(*self.project('1.2-SNAPSHOT'))
        with self.assertRaisesRegex(RuntimeError, 'another build'):
            central.contents(*self.project(packed=b'older jar'))


if __name__ == '__main__':
    unittest.main()
