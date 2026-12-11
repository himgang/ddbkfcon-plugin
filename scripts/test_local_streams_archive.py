import hashlib
import io
import tarfile
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import connect_local_streams as subject


class ArchiveTest(unittest.TestCase):
    def archive(self, path, name='file', kind=tarfile.REGTYPE):
        with tarfile.open(path, 'w:gz') as tar:
            entry = tarfile.TarInfo(name)
            entry.type = kind
            if kind == tarfile.REGTYPE:
                entry.size = 2
                tar.addfile(entry, io.BytesIO(b'ok'))
            else:
                entry.linkname = 'file'
                tar.addfile(entry)
        return hashlib.sha256(path.read_bytes()).hexdigest()

    def test_private_copy_survives_original_mutation(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            original = root / 'input.tar.gz'
            work = root / 'work'
            work.mkdir(mode=0o700)
            pin = self.archive(original)
            real_digest = hashlib.file_digest
            def digest_and_mutate(file, algorithm):
                result = real_digest(file, algorithm)
                original.write_bytes(b'changed')
                return result
            with patch.object(subject, 'PIN', pin), patch.object(subject.hashlib, 'file_digest', digest_and_mutate):
                subject.extract_archive(original, work)
            self.assertEqual((work / 'file').read_bytes(), b'ok')
            self.assertEqual((work / 'verified-archive.tar.gz').stat().st_mode & 0o777, 0o400)

    def test_checksum_and_unsafe_members_rejected(self):
        for name, kind in [('safe', tarfile.REGTYPE), ('../escape', tarfile.REGTYPE), ('/absolute', tarfile.REGTYPE), ('link', tarfile.SYMTYPE), ('hardlink', tarfile.LNKTYPE)]:
            with self.subTest(name=name), tempfile.TemporaryDirectory() as temp:
                root = Path(temp)
                original = root / 'input.tar.gz'
                work = root / 'work'
                work.mkdir(mode=0o700)
                pin = self.archive(original, name, kind)
                with patch.object(subject, 'PIN', '0' * 64 if name == 'safe' else pin):
                    with self.assertRaises(RuntimeError):
                        subject.extract_archive(original, work)
                self.assertFalse((root / 'escape').exists())


if __name__ == '__main__':
    unittest.main()
