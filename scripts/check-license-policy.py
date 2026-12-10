#!/usr/bin/env python3
"""Fail closed on declared license names in Maven dependency POM metadata.

This is not an effective-model builder or a legal review. Expressions in
license names, parent coordinates, and reactor coordinates are rejected.
"""
import json
import sys
import xml.etree.ElementTree as ET
from pathlib import Path

ALLOW = frozenset({'Apache 2', 'Apache 2.0', 'Apache License, Version 2.0', 'The Apache License, Version 2.0', 'The Apache Software License, Version 2.0', 'Apache License 2.0', 'Apache-2.0', 'BSD 2-Clause License', 'BSD-3-Clause', 'Go License', 'MIT-0', 'The MIT License (MIT)', 'MIT License', 'The MIT License', 'MIT', 'Public Domain'})
NS = {'m': 'http://maven.apache.org/POM/4.0.0'}
SCOPES = {'compile', 'runtime', 'provided', 'system', 'test'}
CHECKED = SCOPES - {'test'}

def text(node, path):
    return node.findtext(path, default='', namespaces=NS).strip()

def literal(value, description):
    if not value or '${' in value or '}' in value:
        raise ValueError(f'missing or unresolved {description}: {value!r}')
    return value

def reactor_poms(root):
    result, visited = {}, set()
    def visit(path):
        path = path.resolve()
        if path in visited:
            raise ValueError(f'duplicate or cyclic reactor module: {path}')
        visited.add(path)
        pom = ET.parse(path).getroot()
        parent = pom.find('m:parent', NS)
        coordinate = tuple(literal(text(pom, 'm:' + field) or (text(parent, 'm:' + field) if parent is not None and field != 'artifactId' else ''), f'reactor {field} in {path}') for field in ('groupId', 'artifactId', 'version'))
        if coordinate in result:
            raise ValueError(f'duplicate reactor coordinate: {coordinate}')
        result[coordinate] = path
        for module in pom.findall('m:modules/m:module', NS):
            name = literal((module.text or '').strip(), f'module in {path}')
            child = path.parent / name
            visit(child if child.name == 'pom.xml' else child / 'pom.xml')
    visit(root / 'pom.xml')
    return result

def validate_tree(node, root=False):
    if not isinstance(node, dict):
        raise ValueError('dependency tree node must be an object')
    for field in ('groupId', 'artifactId', 'version', 'type', 'scope'):
        if field not in node or not isinstance(node[field], str):
            raise ValueError(f'dependency tree node missing or invalid {field}')
        if field != 'scope':
            literal(node[field], f'tree {field}')
    if node['scope'] not in (SCOPES | ({''} if root else set())):
        raise ValueError(f'invalid dependency scope: {node["scope"]!r}')
    if root and 'children' not in node:
        raise ValueError('dependency tree root missing children')
    children = node.get('children', [])
    if not isinstance(children, list):
        raise ValueError('dependency tree children must be an array')
    for child in children:
        yield from validate_tree(child)
    if not root and node['scope'] in CHECKED:
        yield node

def main():
    if len(sys.argv) not in (4, 5):
        raise ValueError('usage: check-license-policy.py TREE LOCAL_REPOSITORY REACTOR_ROOT [PROJECT_POM]')
    repo = Path(sys.argv[2])
    reactor = reactor_poms(Path(sys.argv[3]))
    def pom_path(group, artifact, version):
        return reactor.get((group, artifact, version), repo / group.replace('.', '/') / artifact / version / f'{artifact}-{version}.pom')
    def licenses(path, seen=None):
        seen = seen if seen is not None else set()
        path = path.resolve()
        if path in seen:
            raise ValueError(f'cyclic POM parent: {path}')
        seen.add(path)
        root = ET.parse(path).getroot()
        entries = root.findall('m:licenses/m:license', NS)
        names = [literal(text(entry, 'm:name'), f'license name in {path}') for entry in entries]
        parent = root.find('m:parent', NS)
        if parent is None:
            return names
        coordinate = tuple(literal(text(parent, 'm:' + field), f'parent {field} in {path}') for field in ('groupId', 'artifactId', 'version'))
        return names + licenses(pom_path(*coordinate), seen)
    tree = json.loads(Path(sys.argv[1]).read_text())
    # Maven's JSON serializer omits children for a leaf root. Normalize only
    # for an explicitly identified, parentless, dependency-free aggregator.
    if len(sys.argv) == 5 and isinstance(tree, dict) and 'children' not in tree:
        project = ET.parse(sys.argv[4]).getroot()
        if (text(project, 'm:packaging') == 'pom' and project.find('m:parent', NS) is None
                and not project.findall('m:dependencies/m:dependency', NS)
                and not project.findall('m:profiles/m:profile', NS)
                and all(tree.get(k) == text(project, 'm:' + k) for k in ('groupId', 'artifactId', 'version'))):
            tree['children'] = []
    errors = []
    for dep in validate_tree(tree, root=True):
        coordinate = tuple(dep[k] for k in ('groupId', 'artifactId', 'version'))
        try:
            names = licenses(pom_path(*coordinate))
            if not names:
                errors.append(f'{":".join(coordinate)}: missing license')
            for name in names:
                if name not in ALLOW:
                    errors.append(f'{":".join(coordinate)}: forbidden or unknown license {name!r}')
        except (OSError, ET.ParseError, ValueError) as exc:
            errors.append(f'{":".join(coordinate)}: cannot determine license: {exc}')
    if errors:
        raise ValueError('\n'.join(errors))
    print('License policy passed: all resolved dependency licenses are allowlisted')

if __name__ == '__main__':
    try:
        main()
    except (OSError, ET.ParseError, ValueError, json.JSONDecodeError) as exc:
        print(f'License policy failed:\n{exc}', file=sys.stderr)
        sys.exit(1)
