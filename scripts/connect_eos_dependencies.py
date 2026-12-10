"""Select fixture JARs from Maven's resolved runtime classpath."""
import os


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
