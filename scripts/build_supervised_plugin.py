#!/usr/bin/env python3
"""Build the supervised test plugin into a new directory. It is never part of the published artifact.

Run `mvn package` and `mvn -pl ddbkfcon-connector dependency:build-classpath -DincludeScope=runtime
-Dmdep.outputFile=target/runtime-classpath.txt` first. See docs/supervised-aws-test.md.
"""
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
from zipfile import ZipFile

from connect_eos_dependencies import fixture_jars

CLASS = 'io.github.himgang.ddbkfcon.connector.SupervisedSource'


def build(root, kafka, plugin, *, name=CLASS, sources=(), jar='supervised.jar', link=False, run=subprocess.check_call):
    """The local fixture builds itself around the same source, so what it tests is what this installs."""
    root, plugin = Path(root), Path(plugin)
    target = root / 'ddbkfcon-connector' / 'target'
    project = target / 'ddbkfcon-connector-0.1.0-SNAPSHOT.jar'
    with ZipFile(project) as production:
        if any('Supervised' in entry or 'Fixture' in entry for entry in production.namelist()):
            raise AssertionError('Test code leaked into the production artifact')
    plugin.mkdir(parents=True)
    for path in dict.fromkeys([str(project), *fixture_jars((target / 'runtime-classpath.txt').read_text())]):
        source = Path(path).resolve(strict=True)
        if link:
            (plugin / Path(path).name).symlink_to(source)
        else:
            shutil.copyfile(source, plugin / Path(path).name)
    with tempfile.TemporaryDirectory() as directory:
        classes = Path(directory)
        service = classes / 'META-INF/services/org.apache.kafka.connect.source.SourceConnector'
        service.parent.mkdir(parents=True)
        service.write_text(name + '\n')
        run(['timeout', '-k', '5s', '60s', 'javac', '-cp', f'{kafka}/libs/*:{plugin}/*', '-d', str(classes),
             *map(str, sorted((root / 'supervised').glob('*.java'))), *map(str, sources)])
        run(['timeout', '-k', '5s', '30s', 'jar', 'cf', str(plugin / jar), '-C', str(classes), '.'])


if __name__ == '__main__':
    if len(sys.argv) != 3:
        raise SystemExit('Usage: build_supervised_plugin.py <Kafka directory> <new plugin directory>')
    build(Path(__file__).resolve().parent.parent, sys.argv[1], sys.argv[2])
    print(f'Built {sys.argv[2]}. It will not start without an approved supervised.properties beside its JAR files.')
