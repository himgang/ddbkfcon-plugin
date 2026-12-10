#!/usr/bin/env python3
"""Fail if the Maven dependency tree is malformed or AWS SDK v2 is unaligned."""
import json
import sys


def mismatches(node, expected, path="root", root=True):
    if not isinstance(node, dict):
        raise ValueError(f"{path}: node must be an object")
    for field in ("groupId", "artifactId", "version", "type"):
        value = node.get(field)
        if not isinstance(value, str) or not value.strip():
            raise ValueError(f"{path}: {field} must be a non-empty string")
    scope = node.get("scope")
    if not isinstance(scope, str) or (scope != "" if root else not scope.strip()):
        raise ValueError(f"{path}: scope must be {'empty for the root' if root else 'a non-empty string'}")
    children = node.get("children", [])
    if not isinstance(children, list):
        raise ValueError(f"{path}: children must be an array")
    result = []
    if node["groupId"] == "software.amazon.awssdk" and node["version"] != expected:
        result.append(f"{node['artifactId']}:{node['version']} (scope={scope})")
    for index, child in enumerate(children):
        result.extend(mismatches(child, expected, f"{path}.children[{index}]", False))
    return result


def main():
    if len(sys.argv) != 3:
        sys.exit("usage: check-aws-sdk-alignment.py DEPENDENCY_TREE_JSON EXPECTED_VERSION")
    try:
        if not sys.argv[2].strip():
            raise ValueError("expected version must not be empty")
        with open(sys.argv[1], encoding="utf-8") as tree_file:
            tree = json.load(tree_file)
        bad = mismatches(tree, sys.argv[2])
    except (OSError, ValueError, RecursionError) as error:
        sys.exit(f"Invalid AWS SDK dependency tree: {error}")
    if bad:
        sys.exit("AWS SDK version mismatch; expected " + sys.argv[2] + ": " + ", ".join(bad))
    print("AWS SDK dependencies aligned to " + sys.argv[2])


if __name__ == "__main__":
    main()
