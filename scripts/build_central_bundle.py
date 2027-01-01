#!/usr/bin/env python3
"""Pack and sign what Maven Central needs: the parent POM and the connector with its sources, Javadoc and plugin ZIP.

docs/releases/README.md has the commands to run first. This only writes a file; it uploads nothing. The signing key is
the one gpg picks for GNUPGHOME, or the one named with --key.
"""
import argparse
import hashlib
from pathlib import Path
import re
import subprocess
import tempfile
from zipfile import ZIP_DEFLATED, ZipFile

from connect_eos_dependencies import connector_jar

GROUP = 'io/github/himgang'


def contents(root, archive):
    """Repository paths and the files that go there."""
    root = Path(root)
    jar = connector_jar(root / 'ddbkfcon-connector/target')
    version = jar.stem.removeprefix('ddbkfcon-connector-')
    declared = re.search(r'<artifactId>ddbkfcon-parent</artifactId><version>([^<]+)', (root / 'pom.xml').read_text())[1]
    if declared != version or version.endswith('-SNAPSHOT'):
        raise RuntimeError(f'Not a release: the POM says {declared} and the JAR {version}')
    if Path(archive).name != f'ddbkfcon-{version}.zip':
        raise RuntimeError(f'{archive} is not the ZIP of {version}')
    with ZipFile(archive) as packed:
        if packed.read(f'ddbkfcon-{version}/{jar.name}') != jar.read_bytes():
            raise RuntimeError('The ZIP holds another build of the connector')
    parent, connector = (f'{GROUP}/{name}/{version}/{name}-{version}' for name in ('ddbkfcon-parent', 'ddbkfcon-connector'))
    return {f'{parent}.pom': root / 'pom.xml', f'{connector}.pom': root / 'ddbkfcon-connector/pom.xml',
            f'{connector}.jar': jar, f'{connector}-sources.jar': jar.with_name(f'{jar.stem}-sources.jar'),
            f'{connector}-javadoc.jar': jar.with_name(f'{jar.stem}-javadoc.jar'), f'{connector}-plugin.zip': Path(archive)}


def build(root, archive, output, key=None):
    files = contents(root, archive)
    with tempfile.TemporaryDirectory() as temp, ZipFile(output, 'x', ZIP_DEFLATED) as bundle:
        for number, (name, path) in enumerate(files.items()):
            data, signature = path.read_bytes(), Path(temp) / f'{number}.asc'
            subprocess.run(['gpg', '--batch', '--yes', *(['--local-user', key] if key else []), '--armor', '--detach-sign',
                            '--output', str(signature), str(path)], check=True)
            bundle.writestr(name, data)
            bundle.write(signature, name + '.asc')
            for kind in ('md5', 'sha1', 'sha256', 'sha512'):
                bundle.writestr(f'{name}.{kind}', hashlib.new(kind, data).hexdigest())
    return output


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('archive')
    parser.add_argument('output')
    parser.add_argument('--key')
    given = parser.parse_args()
    print(build(Path(__file__).resolve().parent.parent, given.archive, given.output, given.key))
