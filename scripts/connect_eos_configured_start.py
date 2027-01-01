"""Starting from the connector configuration alone: refused settings, a first start at LATEST that crashes, a restart,
and each way of losing part of the saved progress."""
import json
import os
from pathlib import Path
import signal
import subprocess
import time
from urllib.error import HTTPError, URLError

from connect_eos_env import worker_environment
from connect_eos_ledger_rollover import A, B, CONFIGURED, MAX_MESSAGE, NAME, OWN, TOPIC, deploy_configured
from connect_eos_live_reader import stage, unescape
from connect_eos_rest import ConnectRest


def exercise(root, kafka, work, broker, cluster, spawn, run, exited, broker_process):
    work = Path(work).resolve()
    bootstrap = f'127.0.0.1:{broker}'
    plugins = stage(root, kafka, work, run, NAME, 'LedgerRolloverFixture', CONFIGURED['connector.class'])
    deployed = deploy_configured(kafka, work, bootstrap, plugins, run)
    request, base = ConnectRest(deployed.port).request, '/connectors/' + NAME
    gates = work / 'gates'
    gates.mkdir()
    env = {k: v for k, v in worker_environment(os.environ).items() if not k.startswith('DDBKFCON_')}
    env |= {'DDBKFCON_LIVE_DIR': str(gates), 'DDBKFCON_LIVE_CREATED': str(int(time.time() * 1000))}
    config = {**deployed.approved, 'initial.position': 'LATEST'}

    def start_worker():
        with (work / 'worker.log').open('a') as log:
            return spawn([kafka + '/bin/connect-distributed.sh', str(deployed.properties)], stdout=log,
                         stderr=subprocess.STDOUT, env=env)

    def wait(check, label):
        deadline, last = time.monotonic() + 90, None
        while time.monotonic() < deadline:
            if exited(broker_process) or exited(worker):
                raise AssertionError('Worker or broker exited waiting for ' + label)
            try:
                if last := check():
                    return last
            except (URLError, TimeoutError) as error:
                last = error
            time.sleep(.5)
        print('\n'.join((work / 'worker.log').read_text().splitlines()[-60:]), flush=True)
        raise AssertionError(f'Timed out waiting for {label}: {last!r}')

    def topics(*args):
        path = work / 'topics.out'
        with path.open('w') as output:
            run(['timeout', '-k', '5s', '30s', kafka + '/bin/kafka-topics.sh', '--bootstrap-server', bootstrap, *args],
                stdout=output)
        return path.read_text()

    def output():
        path = work / 'read'
        with path.open('w') as target:
            run(['timeout', '-k', '5s', '30s', kafka + '/bin/kafka-console-consumer.sh', '--bootstrap-server', bootstrap,
                 '--topic', TOPIC, '--from-beginning', '--timeout-ms', '2500', '--consumer-property',
                 'isolation.level=read_committed', '--property',
                 'value.deserializer=org.apache.kafka.common.serialization.BytesDeserializer'], stdout=target)
        return sorted(json.loads(unescape(line))['after']['id']['data'] for line in path.read_bytes().splitlines())

    def statuses():
        status = request(base + '/status')
        return status['connector'], status['tasks']

    def running():
        connector, tasks = statuses()
        if 'FAILED' in [connector['state'], *(task['state'] for task in tasks)]:
            raise AssertionError(f'Failed: {connector!r} {tasks!r}')
        return connector['state'] == 'RUNNING' and len(tasks) == 2 and all(task['state'] == 'RUNNING' for task in tasks)

    def ledger():
        rows = [line.split()[1:] for line in deployed.java('connector.LedgerRolloverFixture$Tool', bootstrap, 'configured', 'read')
                if line.startswith('ENTRY ')]
        return {row[0]: row[2] for row in rows}

    def restart():
        nonlocal worker
        os.killpg(worker.pid, signal.SIGKILL)
        while not exited(worker):
            time.sleep(.1)
        worker = start_worker()

    def refuses(reason):
        """Connect keeps reporting the previous state until the restarted connector replaces it."""
        trace = wait(lambda: (c := statuses()[0])['state'] == 'FAILED' and reason in c.get('trace', '') and c['trace'],
                     'a connector that refuses: ' + reason)
        print('REFUSED: ' + trace.splitlines()[0][:230], flush=True)

    worker = start_worker()
    wait(lambda: request('/', timeout=2), 'the worker')
    for bad in ({'exactly.once.support': 'requested'}, {'value.converter': 'org.apache.kafka.connect.json.JsonConverter'},
                {'transforms': 'x', 'transforms.x.type': 'org.apache.kafka.connect.transforms.Filter'},
                {'initial.position': 'NOW'}, {'producer.override.max.request.size': '1048576'}):
        try:
            request('/connectors', 'POST', {'name': NAME, 'config': {**config, **bad}}, timeout=60)
        except HTTPError as error:
            message = error.read().decode()
            if error.code != 400 or next(iter(bad)) + ' ' not in message:
                raise AssertionError(f'Unhelpful refusal of {bad}: {error.code} {message}') from error
        else:
            raise AssertionError(f'Connect accepted {bad}')
    if TOPIC in topics('--list') or NAME + '-ddbkfcon' in topics('--list'):
        raise AssertionError('A refused configuration created topics')
    print('INVALID: Connect refused 5 unsafe configurations, and nothing was created', flush=True)

    # The first start records its position, then the worker dies before it has delivered anything.
    for gate in ('old-first', 'hold-read'):
        (gates / gate).touch()
    request('/connectors', 'POST', {'name': NAME, 'config': config}, timeout=60)
    wait(lambda: running() and 'READING' in ((gates / 'events').read_text() if (gates / 'events').exists() else ''),
         'a first read in flight')
    described = topics('--describe', '--topic', NAME + '-ddbkfcon.*')
    if described.count('cleanup.policy=compact') != 2 or described.count('unclean.leader.election.enable=false') != 2 \
            or described.count('PartitionCount: 1') != 2:
        raise AssertionError('Unsafe internal topics: ' + described)
    restart()
    (gates / 'hold-read').unlink()
    wait(lambda: running() and ledger() == {A: 'STARTED', B: 'STARTED'}, 'both shards to start after the crash')
    expected = [f'{A}/2', f'{B}/2']
    wait(lambda: output() == expected, 'only the changes made after the first start')
    if f'max.message.bytes={MAX_MESSAGE}' not in topics('--describe', '--topic', TOPIC):
        raise AssertionError('Connect did not create the output topic as configured')
    print('LATEST: a crash during the first start lost nothing, and older changes were skipped', flush=True)

    restart()
    for shard in (A, B):
        (gates / f'split-{shard}').touch()
    wait(lambda: running() and {f'{A}/3', f'{B}/3'} <= set(output()), 'progress after a restart')
    if (found := [row for row in output() if row.startswith((A, B))]) != [f'{A}/2', f'{A}/3', f'{B}/2', f'{B}/3']:
        raise AssertionError(f'The restart did not continue from the saved progress: {found!r}')
    print('RESTART: continued from the saved progress', flush=True)
    before = output()

    topics('--delete', '--topic', OWN['witness'])
    restart()
    refuses(f'topic {OWN["witness"]} is missing')
    topics('--delete', '--topic', OWN['ledger'])
    restart()
    refuses('Connect has offsets for this connector')
    if output() != before:
        raise AssertionError('A connector without its saved progress wrote output')
    print('PASS: the configuration alone decided the start; a first start happened only without any saved progress', flush=True)
