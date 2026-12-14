import os
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', '..', 'scripts'))
from connect_eos_dependencies import fixture_jars


class DependenciesTest(unittest.TestCase):
    def test_runtime_classpath_selection(self):
        with tempfile.TemporaryDirectory() as repo:
            jars = [os.path.join(repo, name) for name in ('utils-1.jar', 'runtime-1.jar', 'slf4j-api-1.jar')]
            for path in jars:
                open(path, 'wb').close()
            self.assertEqual(jars[:2], fixture_jars(os.pathsep.join(jars + jars[:1])))
            with self.assertRaisesRegex(RuntimeError, 'Missing or invalid'):
                fixture_jars(os.path.join(repo, 'missing.jar'))

    def test_actual_runtime_graph_when_available(self):
        path = os.path.join(os.path.dirname(__file__), '..', '..', 'ddbkfcon-connector', 'target', 'runtime-classpath.txt')
        if not os.path.exists(path):
            self.skipTest('generate runtime classpath using test-connect-eos.sh')
        with open(path) as source:
            names = [os.path.basename(p) for p in fixture_jars(source.read())]
        for prefix in ('utils-', 'dynamodb-', 'sdk-core-'):
            self.assertTrue(any(n.startswith(prefix) for n in names), prefix)
        for prefix in ('mockito-', 'testng-', 'connect-runtime-', 'apache-client-'):
            self.assertFalse(any(n.startswith(prefix) for n in names), prefix)


if __name__ == '__main__':
    unittest.main()
