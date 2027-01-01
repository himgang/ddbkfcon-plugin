"""Install the ZIP as a user would, and check that a worker finds the public connector, which still refuses to start."""
import os
from pathlib import Path
import subprocess
import time
from urllib.error import URLError
from zipfile import ZipFile

from build_archive import build
from connect_eos_env import worker_environment
from connect_eos_ledger_rollover import NAME, TOPIC, deploy_configured
from connect_eos_live_reader import STREAM
from connect_eos_rest import ConnectRest

CONNECTOR = 'io.github.himgang.ddbkfcon.connector.DdbSourceConnector'


def exercise(root, kafka, work, broker, cluster, spawn, run, exited, broker_process):
    work = Path(work).resolve()
    bootstrap = f'127.0.0.1:{broker}'
    plugins = work / 'plugins'
    plugins.mkdir()
    archive = build(root, work)
    with ZipFile(archive) as content:
        content.extractall(plugins)
    installed, = plugins.iterdir()
    version = installed.name.removeprefix('ddbkfcon-')
    # Connect's default only warns about a connector that is not registered properly; service_load ignores it.
    deployed = deploy_configured(kafka, work, bootstrap, plugins, run, exactly_once=False)
    request = ConnectRest(deployed.port).request
    with (work / 'worker.log').open('w') as log:
        worker = spawn([kafka + '/bin/connect-distributed.sh', str(deployed.properties)], stdout=log,
                       stderr=subprocess.STDOUT, env=worker_environment(os.environ))

    def wait(check, label):
        deadline, last = time.monotonic() + 90, None
        while time.monotonic() < deadline:
            if exited(broker_process) or exited(worker):
                break
            try:
                if last := check():
                    return last
            except (URLError, TimeoutError) as error:
                last = error
            time.sleep(.5)
        print('\n'.join((work / 'worker.log').read_text().splitlines()[-40:]), flush=True)
        raise AssertionError(f'No {label}: {last!r}')

    wait(lambda: request('/', timeout=2), 'worker')
    found = [plugin for plugin in request('/connector-plugins') if 'himgang' in plugin['class']]
    if found != [{'class': CONNECTOR, 'type': 'source', 'version': version}]:
        raise AssertionError(f'Expected only the public connector, version {version}: {found}')
    config = {'connector.class': CONNECTOR, 'tasks.max': '1', 'stream.arn': STREAM, 'topic': TOPIC,
              'witness.topic': 'archive-witness', 'ledger.topic': 'archive-ledger', 'ledger.id': 'archive',
              'worker.fingerprint': '0' * 64}
    request('/connectors', 'POST', {'name': NAME, 'config': config}, timeout=60)

    def refused():
        status = request(f'/connectors/{NAME}/status')
        if status['tasks'] or status['connector']['state'] == 'RUNNING':
            raise AssertionError(f'The public connector started: {status}')
        return status['connector']['state'] == 'FAILED' and status['connector']['trace']

    if 'cannot run safely' not in (trace := wait(refused, 'refusal')):
        raise AssertionError('Failed for another reason: ' + trace)
    print(f'PASS: installed {archive.name} ({archive.stat().st_size >> 20} MiB, {len(list(installed.glob("*.jar")))} JARs); '
          'the worker lists the connector, and it refuses to start', flush=True)
