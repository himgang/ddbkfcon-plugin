#!/usr/bin/env python3
"""Exercise the SDK alignment gate with synthetic trees and real Maven builds."""
import json
import pathlib
import shutil
import subprocess
import sys
import tempfile
import unittest

ROOT = pathlib.Path(__file__).resolve().parent.parent
CHECK = ROOT / "scripts/check-aws-sdk-alignment.py"
EXPECTED = "2.59.2"
CONFLICT = "2.41.21"


def node(group="example", artifact="parent", version="1", scope="", **extra):
    return dict(groupId=group, artifactId=artifact, version=version, type="jar", scope=scope, **extra)


class AlignmentTest(unittest.TestCase):
    def check(self, tree):
        with tempfile.TemporaryDirectory() as directory:
            path = pathlib.Path(directory) / "tree.json"
            path.write_text(json.dumps(tree), encoding="utf-8")
            return subprocess.run([sys.executable, str(CHECK), str(path), EXPECTED], capture_output=True, text=True)

    def test_valid_empty_parent_and_aligned_nested_nodes(self):
        self.assertEqual(self.check(node(type_unused="ignored")).returncode, 0)
        tree = node(children=[node(scope="compile", children=[node("software.amazon.awssdk", "core", EXPECTED, "runtime")])])
        self.assertEqual(self.check(tree).returncode, 0)

    def test_nested_runtime_mismatch_is_rejected(self):
        tree = node(children=[node(scope="compile", children=[node("software.amazon.awssdk", "netty-nio-client", CONFLICT, "runtime")])])
        result = self.check(tree)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn(f"netty-nio-client:{CONFLICT}", result.stderr)

    def test_malformed_trees_fail_closed(self):
        malformed = [{}, {"children": []}, [], None, node(children={}), node(children=[None]),
                     node(scope="compile"), node(children=[node(scope="")])]
        for field in ("groupId", "artifactId", "version", "type", "scope"):
            bad = node()
            del bad[field]
            malformed.append(bad)
            bad_child = node(scope="compile")
            bad_child[field] = ""
            malformed.append(node(children=[bad_child]))
        for tree in malformed:
            with self.subTest(tree=tree):
                result = self.check(tree)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("Invalid AWS SDK dependency tree", result.stderr)

    def test_missing_tree_fails_closed(self):
        result = subprocess.run([sys.executable, str(CHECK), "/nonexistent/tree.json", EXPECTED], capture_output=True)
        self.assertNotEqual(result.returncode, 0)

    def test_maven_reactor_and_standalone_child_reject_explicit_conflict(self):
        # Copy only build inputs: never mutate the checkout or reuse its target trees.
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            for name in ("pom.xml", "LICENSE", "NOTICE"):
                shutil.copy2(ROOT / name, root / name)
            shutil.copytree(ROOT / "scripts", root / "scripts", ignore=shutil.ignore_patterns("__pycache__"))
            for module in ("ddbkfcon-connector", "ddbkfcon-kcl-connect"):
                (root / module).mkdir()
                shutil.copy2(ROOT / module / "pom.xml", root / module / "pom.xml")
            pom = root / "ddbkfcon-connector/pom.xml"
            text = pom.read_text(encoding="utf-8")
            old = "<artifactId>dynamodb</artifactId></dependency>"
            self.assertEqual(text.count(old), 1)
            pom.write_text(text.replace(old, f"<artifactId>dynamodb</artifactId><version>{CONFLICT}</version></dependency>"), encoding="utf-8")
            for args in (["-pl", "ddbkfcon-connector", "-am"], ["-f", "ddbkfcon-connector/pom.xml"]):
                with self.subTest(args=args):
                    result = subprocess.run(["mvn", "-B", "-ntp", *args, "validate"], cwd=root, capture_output=True, text=True, timeout=240)
                    output = result.stdout + result.stderr
                    self.assertNotEqual(result.returncode, 0, output)
                    self.assertIn(f"AWS SDK version mismatch; expected {EXPECTED}", output)
                    self.assertIn(f"dynamodb:{CONFLICT}", output)


if __name__ == "__main__":
    unittest.main()
