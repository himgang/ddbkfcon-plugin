import pathlib
import sys
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[2] / 'scripts'))


class IsolationTests(unittest.TestCase):
    def test_disposable_container_uses_existing_loopback(self):
        from connect_eos_isolation import validate
        self.assertFalse(validate('container', 'net:[1]', 'net:[2]', ['lo'], 1000, 0, 1))

    def test_default_namespace_requires_loopback_setup(self):
        from connect_eos_isolation import validate
        self.assertTrue(validate('unshare', 'net:[1]', 'net:[2]', ['lo'], 0, 1, 0))

    def test_unsafe_container_or_namespace_is_refused(self):
        from connect_eos_isolation import validate
        baseline = ['container', 'net:[1]', 'net:[2]', ['lo'], 1000, 0, 1]
        for index, value in enumerate(['other', 'invalid', 'net:[1]', ['lo', 'eth0'], 0, 1, 0]):
            with self.subTest(index=index), self.assertRaises(SystemExit):
                args = baseline.copy()
                args[index] = value
                validate(*args)
