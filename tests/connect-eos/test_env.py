import pathlib
import sys
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[2] / 'scripts'))
from connect_eos_env import worker_environment


class WorkerEnvironmentTest(unittest.TestCase):
    def test_removes_aws_and_proxies_without_mutating_input(self):
        source = {'AWS_ACCESS_KEY_ID': 'secret', 'aws_profile': 'profile',
                  'AWS_SESSION_TOKEN': 'token', 'HTTPS_PROXY': 'proxy',
                  'no_proxy': 'local', 'ALL_PROXY': 'proxy', 'PATH': '/bin'}
        self.assertEqual(worker_environment(source), {'PATH': '/bin'})
        self.assertIn('AWS_SESSION_TOKEN', source)


if __name__ == '__main__':
    unittest.main()
