"""Install the ZIP as a user would, and run the public connector with the user guide's own configuration against a local
stand-in for DynamoDB, through a worker crash."""
import hashlib
import json
import os
from pathlib import Path
import re
import signal
import subprocess
import time
from urllib.error import URLError
from zipfile import ZipFile

from build_archive import build
from build_supervised_plugin import build as build_tools
from connect_eos_env import worker_environment
from connect_eos_ledger_rollover import NAME, TOPIC, deploy_configured
from connect_eos_rest import ConnectRest
from connect_eos_supervised import STREAM
from fake_dynamodb import Table, serve

CONNECTOR = 'io.github.himgang.ddbkfcon.connector.DdbSourceConnector'


def guide_config(root, bootstrap):
    """The user guide's example, with only the values replaced that a user must replace."""
    guide = (Path(root) / 'docs/user-guide.md').read_text()
    example = json.loads(re.search(r'```json\n(.*?)```', guide, re.S)[1])['config']
    mine = {'stream.arn': STREAM, 'topic': TOPIC, 'internal.kafka.bootstrap.servers': bootstrap}
    if not mine.keys() <= example.keys():
        raise AssertionError(f'The guide no longer sets {mine.keys() - example.keys()}')
    return example | mine


def exercise(root, kafka, work, broker, cluster, spawn, run, exited, broker_process):
    work = Path(work).resolve()
    bootstrap = f'127.0.0.1:{broker}'
    plugins = work / 'plugins'
    plugins.mkdir()
    archive = build(root, work)
    with ZipFile(archive) as content:
        content.extractall(plugins)
        libraries = hashlib.sha256()
        for name in sorted(content.namelist()):
            part = hashlib.sha256(content.read(name)).hexdigest()
            if name.endswith('.jar') and 'ddbkfcon-connector' not in name:
                libraries.update(f'{part} {name}'.encode())
            else:
                print(f'PART {part}  {name}', flush=True)
        print(f'PART {libraries.hexdigest()}  all libraries', flush=True)
    installed, = plugins.iterdir()
    version = installed.name.removeprefix('ddbkfcon-')
    # The test writer and checker, where the worker cannot see them.
    build_tools(root, kafka, work / 'tools', run=run)
    tools = ['java', '-cp', f'{kafka}/libs/*:{work}/tools/*']
    # Connect's default only warns about a connector that is not registered properly; service_load ignores it.
    deployed = deploy_configured(kafka, work, bootstrap, plugins, run, exactly_once=False)
    request = ConnectRest(deployed.port).request
    config = guide_config(root, bootstrap)
    (work / 'connector.properties').write_text(''.join(f'{key}={value}\n' for key, value in {'name': NAME, **config}.items()))
    env = {**worker_environment(os.environ), 'AWS_ACCESS_KEY_ID': 'fake', 'AWS_SECRET_ACCESS_KEY': 'fake',
           'AWS_ENDPOINT_URL': serve(Table(STREAM))}

    def start_worker():
        with (work / 'worker.log').open('a') as log:
            return spawn([kafka + '/bin/connect-distributed.sh', str(deployed.properties)], stdout=log,
                         stderr=subprocess.STDOUT, env=env)

    def wait(check, label):
        deadline, last = time.monotonic() + 120, None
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

    def running():
        status = request(f'/connectors/{NAME}/status')
        rows = [status['connector'], *status['tasks']]
        if failed := [row for row in rows if row['state'] == 'FAILED']:
            raise AssertionError(f'Failed: {failed!r}')
        return len(rows) == 3 and all(row['state'] == 'RUNNING' for row in rows)

    worker = start_worker()
    wait(lambda: request('/', timeout=2), 'worker')
    found = [plugin for plugin in request('/connector-plugins') if 'himgang' in plugin['class']]
    if found != [{'class': CONNECTOR, 'type': 'source', 'version': version}]:
        raise AssertionError(f'Expected only the public connector, version {version}: {found}')
    request('/connectors', 'POST', {'name': NAME, 'config': config}, timeout=60)
    wait(running, 'running connector')

    journal = work / 'journal'
    with (work / 'writer.log').open('w') as log:
        writer = subprocess.Popen([*tools, 'io.github.himgang.ddbkfcon.connector.TestWriter', STREAM, str(journal), '6', '15', '30'],
                                  env=env, stdout=log, stderr=subprocess.STDOUT)

    def output(seen):
        done = subprocess.run([*tools, 'io.github.himgang.ddbkfcon.connector.OutputCheck', str(work / 'connector.properties'),
                               str(journal)], env=env, capture_output=True, text=True, timeout=90)
        if 'FAILED: ' in done.stdout:
            raise AssertionError(done.stdout)
        return re.search(seen, done.stdout) and done.stdout

    wait(lambda: journal.exists() and len(journal.read_text().splitlines()) > 100, 'changes')
    wait(lambda: output(r' [1-9]\d* changes, in order'), 'first events')
    os.killpg(worker.pid, signal.SIGKILL)
    while not exited(worker):
        time.sleep(.1)
    worker = start_worker()
    if writer.wait(timeout=90):
        raise AssertionError((work / 'writer.log').read_text())
    result = wait(lambda: output(r'(?m)^COMPLETE: '), 'every change in Kafka')
    wait(running, 'healthy connector')
    print(next(line for line in result.splitlines() if line.startswith('COMPLETE')), flush=True)
    print(f'SHA-256 {hashlib.sha256(archive.read_bytes()).hexdigest()}  {archive.name}', flush=True)
    print(f'PASS: installed {archive.name} ({archive.stat().st_size >> 20} MiB, {len(list(installed.glob("*.jar")))} JARs); the '
          "public connector ran with the user guide's configuration and lost nothing in a worker crash", flush=True)
