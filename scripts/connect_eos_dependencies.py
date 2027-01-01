"""Select fixture JARs from Maven's resolved runtime classpath."""
import os
from pathlib import Path


def fixture_jars(classpath):
    jars = []
    for path in classpath.strip().split(os.pathsep):
        if not path or not os.path.isfile(path) or not path.endswith('.jar'):
            raise RuntimeError('Missing or invalid runtime dependency: ' + path)
        # The worker owns SLF4J; do not install a competing copy in the plugin.
        if os.path.basename(path).startswith('slf4j-api-'):
            continue
        jars.append(path)
    return list(dict.fromkeys(jars))


def connector_jar(target):
    """The connector's own JAR, whatever its version."""
    found = [path for path in Path(target).glob('ddbkfcon-connector-*.jar')
             if not path.stem.endswith(('-sources', '-javadoc', '-tests'))]
    if len(found) != 1:
        raise RuntimeError(f'Expected one connector JAR, found {found}')
    return found[0]
