#!/usr/bin/env python3
"""Pack the connector, the libraries it needs and their licences into one ZIP for Connect's plugin.path.

Run `mvn verify` and `mvn -pl ddbkfcon-connector dependency:build-classpath -DincludeScope=runtime
-Dmdep.outputFile=target/runtime-classpath.txt` first. The same inputs always give the same ZIP.
"""
from pathlib import Path
import re
import sys
from zipfile import ZIP_DEFLATED, ZipFile, ZipInfo

from connect_eos_dependencies import fixture_jars

README = '''{name}

NOT USABLE YET: this connector refuses to start. See https://github.com/himgang/ddbkfcon-plugin

Unpack this folder into a directory listed in the Connect worker's plugin.path, on every worker, and
restart the workers. It needs Java 17 or later. LICENSE and NOTICE cover the connector itself;
THIRD-PARTY.txt lists the licence of each library in this folder.
'''


def licences(report, jars):
    """The report also covers build and test dependencies. Every bundled library must have exactly one entry."""
    found = []
    for jar in jars:
        artifact, version = jar.parent.parent.name, jar.parent.name
        entries = [line.strip() for line in report.splitlines() if re.search(rf':{re.escape(artifact)}:{re.escape(version)} - ', line)]
        if jar.name != f'{artifact}-{version}.jar' or len(entries) != 1:
            raise RuntimeError(f'No single licence entry for {jar.name}: {entries}')
        found += entries
    return '\n'.join(sorted(found)) + '\n'


def build(root, output):
    root, target = Path(root), Path(root) / 'ddbkfcon-connector' / 'target'
    projects = [path for path in target.glob('ddbkfcon-connector-*.jar')
                if not path.stem.endswith(('-sources', '-javadoc', '-tests'))]
    if len(projects) != 1:
        raise RuntimeError(f'Expected one connector JAR, found {projects}')
    jars = [Path(path) for path in fixture_jars((target / 'runtime-classpath.txt').read_text())]
    name = projects[0].stem.replace('ddbkfcon-connector', 'ddbkfcon')
    files = {'README.txt': README.format(name=name).encode(),
             'LICENSE': (root / 'LICENSE').read_bytes(), 'NOTICE': (root / 'NOTICE').read_bytes(),
             'THIRD-PARTY.txt': licences((target / 'generated-sources/license/THIRD-PARTY.txt').read_text(), jars).encode()}
    for jar in [projects[0], *jars]:
        if jar.name in files:
            raise RuntimeError('Duplicate JAR name: ' + jar.name)
        files[jar.name] = jar.read_bytes()
    archive = Path(output) / (name + '.zip')
    with ZipFile(archive, 'x', ZIP_DEFLATED) as out:
        for path in sorted(files):
            info = ZipInfo(f'{name}/{path}')
            info.compress_type, info.external_attr = ZIP_DEFLATED, 0o100644 << 16
            out.writestr(info, files[path])
    return archive


if __name__ == '__main__':
    if len(sys.argv) != 2:
        raise SystemExit('Usage: build_archive.py <output directory>')
    print(build(Path(__file__).resolve().parent.parent, sys.argv[1]))
