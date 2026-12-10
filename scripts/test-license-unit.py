#!/usr/bin/env python3
import importlib.util
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location('policy', ROOT / 'scripts/check-license-policy.py')
assert spec is not None and spec.loader is not None
policy = importlib.util.module_from_spec(spec)
spec.loader.exec_module(policy)

def node(scope='', children=None):
    value = dict(groupId='g', artifactId='a', version='1', type='jar', scope=scope)
    if children is not None:
        value['children'] = children
    return value

class PolicyTests(unittest.TestCase):
    def test_malformed(self):
        for tree in ({}, node(), node('', 'bad'), node('', [node('complie')]), node('', [None])):
            with self.subTest(tree=tree), self.assertRaises(ValueError):
                list(policy.validate_tree(tree, root=True))

    def test_excluded_parent_does_not_hide_child(self):
        child = node('runtime')
        self.assertEqual(list(policy.validate_tree(node('', [node('test', [child])]), root=True)), [child])

    def test_inheritance_and_expression_rejection(self):
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp) / 'repo'
            def pom(artifact, content):
                path = repo / 'g' / artifact / '1' / (artifact + '-1.pom')
                path.parent.mkdir(parents=True)
                path.write_text('<project xmlns="http://maven.apache.org/POM/4.0.0">' + content + '</project>')
            pom('parent', '<licenses><license><name>MIT</name></license></licenses>')
            pom('child', '<parent><groupId>g</groupId><artifactId>parent</artifactId><version>1</version></parent>')
            tree = Path(tmp) / 'tree.json'
            tree.write_text(json.dumps(node('', [dict(node('compile'), artifactId='child')])))
            def run():
                return subprocess.run([sys.executable, str(ROOT / 'scripts/check-license-policy.py'), str(tree), str(repo), str(ROOT)], capture_output=True, text=True)
            self.assertEqual(run().returncode, 0)
            pompath = repo / 'g/parent/1/parent-1.pom'
            pompath.write_text(pompath.read_text().replace('MIT', '${license.name}'))
            result = run()
            self.assertNotEqual(result.returncode, 0)
            self.assertIn('unresolved license name', result.stderr)
            pompath.write_text(pompath.read_text().replace('${license.name}', 'GNU General Public License'))
            childpath = repo / 'g/child/1/child-1.pom'
            childpath.write_text(childpath.read_text().replace('</project>', '<licenses><license><name>MIT</name></license></licenses></project>'))
            self.assertIn('GNU General Public License', run().stderr)
            childpath.write_text(childpath.read_text().replace('<version>1</version>', '<version>${parent.version}</version>'))
            self.assertIn('unresolved parent version', run().stderr)

if __name__ == '__main__':
    unittest.main()
