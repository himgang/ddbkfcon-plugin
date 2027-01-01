"""Shard rollover through the real ledger, with crashes at the two hand-over points and a ledger takeover."""
import json
import os
from pathlib import Path
import signal
import struct
import subprocess
import time
from types import SimpleNamespace
from urllib.error import URLError

from connect_eos_env import worker_environment
from connect_eos_live_reader import STREAM, stage, text, unescape, url
from connect_eos_rest import ConnectRest
from free_port import free_port

NAME = 'ledger-rollover'
TOPIC, WITNESS, OFFSETS, LEDGER = (f'{NAME}-{kind}' for kind in ('output', 'witness', 'offsets', 'ledger'))
CLASS = 'io.github.himgang.ddbkfcon.connector.LedgerRolloverFixture'
# The same plugin started from its configuration alone, as the public connector will be.
BYTES = 'org.apache.kafka.connect.converters.ByteArrayConverter'
OWN = {'witness': f'{NAME}-ddbkfcon-witness', 'ledger': f'{NAME}-ddbkfcon-ledger'}
CONFIGURED = {'name': NAME, 'connector.class': CLASS + '$Configured', 'tasks.max': '2', 'stream.arn': STREAM, 'topic': TOPIC,
              'exactly.once.support': 'required', 'key.converter': BYTES, 'value.converter': BYTES,
              'producer.override.max.request.size': str(8 << 20), 'topic.creation.default.partitions': '1',
              'topic.creation.default.replication.factor': '1', 'topic.creation.default.max.message.bytes': str(8 << 20)}
CONFIG = {'name': NAME, 'connector.class': CLASS, 'tasks.max': '2', 'transforms': '', 'errors.tolerance': 'none',
          'exactly.once.support': 'required', 'transaction.boundary': 'poll', 'stream.arn': STREAM,
          'topic': TOPIC, 'witness.topic': WITNESS, 'ledger.topic': LEDGER}
# Stream shard IDs are at least 28 characters.
A, B, C, D, E = (f'shardId-{0:020d}-{letter}' for letter in 'abcde')
PARENTS = {C: A, D: A, E: B}
RECORDS = 3
# LedgerDeployment.MAX_MESSAGE_BYTES, and the fixture's LARGE.
MAX_MESSAGE, LARGE = 8 << 20, 400_000


def check_output(rows, expected):
    """Exactly these record counts per shard, in order, with every child after its parent's last record."""
    seen = {}
    for _, value in rows:
        shard, index = json.loads(value)['after']['id']['data'].split('/')
        if int(index) != seen.get(shard, 0) + 1:
            raise AssertionError(f'Lost, duplicated or reordered record {shard}/{index}')
        parent = PARENTS.get(shard)
        if parent and seen.get(parent) != RECORDS:
            raise AssertionError(f'{shard} was read before {parent} finished')
        seen[shard] = int(index)
    if seen != expected:
        raise AssertionError(f'Unexpected record counts: {seen!r}')


def chains(rows):
    """Independent v1 parse: the checkpoints of each shard, checked as an unbroken chain that ends at most once."""
    result = {}
    for key, value in rows:
        size = struct.unpack('>I', key[:4])[0]
        shard = key[size + 8:].decode()
        if key != text(STREAM) + text(shard) or not value.startswith(b'W\x02C\x01' + key):
            raise AssertionError(f'Unexpected witness: {key!r}, {value!r}')
        at = 4 + len(key)
        kind, position = value[at], at + 2
        for _ in range(2):
            position += 4 + struct.unpack('>I', value[position:position + 4])[0]
        end = position + 8
        generation = struct.unpack('>q', value[position:end])[0]
        chain = result.setdefault(shard, [])
        since = struct.unpack('>q', value[-8:])[0]
        if value[end:-8] != (b'\x02' + chain[-1][0] if chain else b'\x01'):
            raise AssertionError(f'Broken witness chain for {shard}')
        if chain and (chain[-1][1] != 1 or generation < chain[-1][2]):
            raise AssertionError(f'Witness after SHARD_END or an older generation for {shard}')
        if chain and since < chain[-1][3]:
            raise AssertionError(f'The unread-since time moved back for {shard}')
        chain.append((value[2:end], kind, generation, since))
    return result


def stopped(pid):
    # The state follows the command name, which is in parentheses and may contain spaces.
    return all(stat.read_text().rpartition(')')[2].split()[0] == 'T' for stat in Path(f'/proc/{pid}/task').glob('*/stat'))


def deploy(kafka, work, bootstrap, cluster, plugins, config, run):
    """Follow docs/supervised-aws-test.md: topics, worker file, init, fingerprint, approval file."""
    classpath = f'{kafka}/libs/*:{plugins / NAME}/*'
    for topic, options in ((TOPIC, [f'max.message.bytes={MAX_MESSAGE}']), (WITNESS, ['retention.ms=-1', 'retention.bytes=-1']),
                           (OFFSETS, ['cleanup.policy=compact']), (LEDGER, ['cleanup.policy=compact'])):
        run(['timeout', '-k', '5s', '30s', kafka + '/bin/kafka-topics.sh', '--bootstrap-server', bootstrap,
             '--create', '--topic', topic, '--partitions', '1', '--replication-factor', '1',
             *(arg for option in options for arg in ('--config', option))])
    port, second_port = free_port(), free_port()
    properties = work / 'worker.properties'
    properties.write_text(f'''bootstrap.servers={bootstrap}
group.id={NAME}-group
config.storage.topic={NAME}-configs
offset.storage.topic={OFFSETS}
status.storage.topic={NAME}-status
config.storage.replication.factor=1
offset.storage.replication.factor=1
status.storage.replication.factor=1
offset.storage.partitions=1
status.storage.partitions=1
key.converter=org.apache.kafka.connect.converters.ByteArrayConverter
value.converter=org.apache.kafka.connect.converters.ByteArrayConverter
header.converter=org.apache.kafka.connect.storage.SimpleHeaderConverter
exactly.once.source.support=enabled
config.providers=
listeners=http://127.0.0.1:{port}
rest.advertised.host.name=127.0.0.1
plugin.path={plugins}
plugin.discovery=service_load
scheduled.rebalance.max.delay.ms=2000
producer.max.request.size={MAX_MESSAGE}
topic.creation.enable=false
''')
    connector = work / 'connector.properties'
    connector.write_text(''.join(f'{key}={value}\n' for key, value in config.items()))

    def java(main, *args):
        output = work / 'java.out'
        with output.open('w') as stream:
            run(['timeout', '-k', '5s', '60s', 'java', '-cp', classpath, 'io.github.himgang.ddbkfcon.' + main, *args],
                stdout=stream)
        return output.read_text().splitlines()

    ledger_id = next(line.removeprefix('ledger.id=') for line in java(
        'coordination.LedgerInit', str(properties), str(connector), '--confirm-first-start')
        if line.startswith('ledger.id='))

    fingerprint_file = work / 'fingerprint.out'
    with fingerprint_file.open('w') as stream:
        run(['timeout', '-k', '5s', '60s', 'env', f'CLASSPATH={plugins / NAME}/*', kafka + '/bin/kafka-run-class.sh',
             'io.github.himgang.ddbkfcon.connector.RunningWorker', str(plugins / NAME)], stdout=stream)
    fingerprint = fingerprint_file.read_text().strip().removeprefix('worker.fingerprint=')
    approved = {**config, 'ledger.id': ledger_id, 'worker.fingerprint': fingerprint}
    approval = plugins / NAME / 'supervised.properties'
    approval.write_text(''.join(f'{key}={value}\n' for key, value in {**approved, 'kafka.cluster.id': cluster}.items()))
    return SimpleNamespace(properties=properties, port=port, second_port=second_port, java=java, approved=approved,
                           approval=approval)


def deploy_configured(kafka, work, bootstrap, plugins, run, *, exactly_once=True):
    """A worker as an existing Connect cluster might run it: its own converters and message size, and no prepared topics.
    Exactly-once support is off in Connect unless an administrator turns it on."""
    port, second_port = free_port(), free_port()
    properties = work / 'worker.properties'
    properties.write_text(f'''bootstrap.servers={bootstrap}
group.id={NAME}-group
config.storage.topic={NAME}-configs
offset.storage.topic={OFFSETS}
status.storage.topic={NAME}-status
config.storage.replication.factor=1
offset.storage.replication.factor=1
status.storage.replication.factor=1
offset.storage.partitions=1
status.storage.partitions=1
key.converter=org.apache.kafka.connect.json.JsonConverter
value.converter=org.apache.kafka.connect.json.JsonConverter
exactly.once.source.support={'enabled' if exactly_once else 'disabled'}
listeners=http://127.0.0.1:{port}
rest.advertised.host.name=127.0.0.1
plugin.path={plugins}
plugin.discovery=service_load
scheduled.rebalance.max.delay.ms=2000
''')

    def java(main, *args):
        output = work / 'java.out'
        with output.open('w') as stream:
            run(['timeout', '-k', '5s', '60s', 'java', '-cp', f'{kafka}/libs/*:{plugins / NAME}/*',
                 'io.github.himgang.ddbkfcon.' + main, *args], stdout=stream)
        return output.read_text().splitlines()

    return SimpleNamespace(properties=properties, port=port, second_port=second_port, java=java,
                           approved={**CONFIGURED, 'internal.kafka.bootstrap.servers': bootstrap})


def exercise(root, kafka, work, broker, cluster, spawn, run, exited, broker_process, *, frozen=False, configured=False):
    work = Path(work).resolve()
    bootstrap = f'127.0.0.1:{broker}'
    service = CONFIGURED['connector.class'] if configured else None
    plugins = stage(root, kafka, work, run, NAME, 'LedgerRolloverFixture', service)
    deployed = (deploy_configured(kafka, work, bootstrap, plugins, run) if configured
                else deploy(kafka, work, bootstrap, cluster, plugins, CONFIG, run))
    properties, port, second_port, java = deployed.properties, deployed.port, deployed.second_port, deployed.java
    ledger_id = deployed.approved.get('ledger.id', 'configured')
    WITNESS = OWN['witness'] if configured else globals()['WITNESS']
    gates = work / 'gates'
    gates.mkdir()
    env = {k: v for k, v in worker_environment(os.environ).items() if not k.startswith('DDBKFCON_')}
    # The ledger begins at the first start, which here comes later. Changes must be newer for their time to count.
    created = int(time.time() * 1000) + (60_000 if configured else 0)
    env |= {'DDBKFCON_LIVE_DIR': str(gates), 'DDBKFCON_LIVE_CREATED': str(created)}

    def ledger(action='read'):
        rows = [line.split()[1:] for line in java('connector.LedgerRolloverFixture$Tool', bootstrap, ledger_id, action)
                if line.startswith('ENTRY ')]
        return {row[0]: tuple(row[1:]) for row in rows}

    request = ConnectRest(port).request
    base = '/connectors/' + NAME

    def start_worker(config=properties, log_name='worker.log'):
        with (work / log_name).open('a') as log:
            return spawn([kafka + '/bin/connect-distributed.sh', str(config)], stdout=log,
                         stderr=subprocess.STDOUT, env=env)

    def wait(check, label, *, worker_may_exit=False):
        deadline, last = time.monotonic() + 90, None
        while time.monotonic() < deadline:
            if exited(broker_process) or not worker_may_exit and exited(worker):
                raise AssertionError('Worker or broker exited waiting for ' + label)
            try:
                if last := check():
                    return last
            except (URLError, TimeoutError) as error:
                last = error
            time.sleep(.5)
        print('\n'.join((work / 'worker.log').read_text().splitlines()[-60:]), flush=True)
        raise AssertionError(f'Timed out waiting for {label}: {last!r}')

    def read(topic):
        path = work / f'read-{topic}'
        with path.open('w') as output:
            run(['timeout', '-k', '5s', '30s', kafka + '/bin/kafka-console-consumer.sh', '--bootstrap-server', bootstrap,
                 '--topic', topic, '--from-beginning', '--timeout-ms', '2500',
                 '--consumer-property', 'isolation.level=read_committed',
                 '--property', 'print.key=true', '--property', 'key.separator=\t',
                 '--property', 'key.deserializer=org.apache.kafka.common.serialization.BytesDeserializer',
                 '--property', 'value.deserializer=org.apache.kafka.common.serialization.BytesDeserializer'],
                stdout=output)
        return [tuple(map(unescape, line.split(b'\t', 1))) for line in path.read_bytes().splitlines()]

    def counts():
        result = {}
        for _, value in read(TOPIC):
            shard = json.loads(value)['after']['id']['data'].split('/')[0]
            result[shard] = result.get(shard, 0) + 1
        return result

    def events():
        path = gates / 'events'
        return path.read_text().splitlines() if path.exists() else []

    def assignments():
        rows = {task['id']['task']: task['config']['assigned.shards'] for task in request(base + '/tasks')}
        return rows.get(0), rows.get(1)

    def running():
        status = request(base + '/status')
        rows = [status['connector'], *status['tasks']]
        if any(row['state'] == 'FAILED' for row in rows):
            raise AssertionError(f'Failed: {status!r}')
        return len(rows) == 3 and all(row['state'] == 'RUNNING' for row in rows)

    def expect_ledger(expected, label):
        actual = ledger()
        if actual != expected:
            raise AssertionError(f'Unexpected ledger {label}: {actual!r}')

    def finished(shard):
        return chains(read(WITNESS)).get(shard, [(None, 0)])[-1][1] == 2

    def kill():
        os.killpg(worker.pid, signal.SIGKILL)
        deadline = time.monotonic() + 10
        while not exited(worker):
            if time.monotonic() > deadline:
                raise AssertionError('Worker survived SIGKILL')
            time.sleep(.1)

    worker = start_worker()
    info = wait(lambda: request('/', timeout=2), 'worker identity')
    if info.get('version') != '3.9.1' or info.get('kafka_cluster_id') != cluster:
        raise AssertionError(f'Unexpected worker identity: {info!r}')
    request('/connectors', 'POST', {'name': NAME, 'config': deployed.approved}, timeout=60)
    wait(lambda: running() and assignments() == (A, B), 'discovered roots in task configs')
    a, b = ('0', 'STARTED', '1', 'null'), ('1', 'STARTED', '1', 'null')
    # First, because reading an output topic that Connect has not created yet could create it.
    wait(lambda: running() and ledger() == {A: a, B: b}, 'both roots STARTED in the ledger')
    wait(lambda: running() and counts() == {A: 2, B: 2}, 'first records of both roots')
    large = [json.loads(value) for _, value in read(TOPIC) if len(value) > 1 << 20]
    if len(large) != 1 or any(large[0][image]['pad']['data'] != '\x01' * LARGE for image in ('before', 'after')):
        raise AssertionError('The large event was lost or changed')
    print('LARGE: an event with two 400 KB images was committed intact', flush=True)
    print('ROLLOVER: first discovery planned and started both roots', flush=True)

    if frozen:
        # A task of the first worker is waiting for a Streams response when the whole worker freezes.
        (gates / 'hold-read').touch()
        stale = wait(lambda: next((line.split()[1] for line in events() if line.startswith('READING')), None), 'a read in flight')
        first = worker
        os.killpg(first.pid, signal.SIGSTOP)
        # Under load, threads can keep running for a moment after the signal is sent.
        wait(lambda: stopped(first.pid), 'every thread of the first worker to stop')
        (gates / f'split-{A}').touch()
        (gates / 'hold-read').unlink()
        second = work / 'second.properties'
        second.write_text(properties.read_text().replace(f'127.0.0.1:{port}', f'127.0.0.1:{second_port}'))
        worker = start_worker(second, 'second.log')
        request = ConnectRest(second_port).request
        after_split = {A: 3, B: 2, C: 3, D: 3}
        wait(lambda: counts() == after_split, 'the replacement to finish the shard and its children')
        check_output(read(TOPIC), after_split)
        if f'RETURNED {stale}' in events():
            raise AssertionError(f'The first worker was not frozen: {events()!r}')
        committed = read(WITNESS)
        print('FROZEN: the replacement worker finished the shard and its children', flush=True)

        os.killpg(first.pid, signal.SIGCONT)
        wait(lambda: f'RETURNED {stale}' in events(), 'the stale read to return')
        log = work / 'worker.log'
        wait(lambda: any(word in log.read_text() for word in ('ProducerFencedException', 'InvalidProducerEpochException')),
             'Kafka to reject the first worker')
        time.sleep(5)
        if exited(first) or read(WITNESS) != committed or counts() != after_split:
            raise AssertionError('The woken worker changed committed state')
        wait(running, 'a healthy connector after the first worker woke')
        print('WOKEN: the first worker wrote nothing', flush=True)
        print('\n'.join(sorted({line[26:240] for line in log.read_text().splitlines()
                                 if 'fenced' in line.lower() or 'took over' in line})[:12]), flush=True)
        (gates / f'split-{B}').touch()
        final = {**after_split, B: 3, E: 3}
        wait(lambda: running() and counts() == final, 'a later shard to be read')
        check_output(read(TOPIC), final)
        chains(read(WITNESS))
        print('PASS: a worker frozen during a read and replaced could not commit its late records; '
              'every record once, and later shards still start', flush=True)
        return

    # Crash 1: the parent's SHARD_END is committed, but the held coordinator has not recorded it.
    (gates / 'hold-listing').touch()
    wait(lambda: 'HELD' in events(), 'a held coordinator')
    (gates / f'split-{A}').touch()
    wait(lambda: finished(A), 'a committed SHARD_END')
    expect_ledger({A: a, B: b}, 'before crash 1')
    kill()
    print('CRASH 1: SHARD_END committed, ledger still STARTED', flush=True)

    # Crash 2: the worker halts itself after committing the children to the ledger, before telling Connect.
    (gates / 'crash-on-plan').touch()
    (gates / 'hold-listing').unlink()
    worker = start_worker()
    wait(lambda: exited(worker), 'the worker to halt after planning', worker_may_exit=True)
    planned = {A: ('0', 'FINISHED', '1', 'null'), B: b,
               C: ('0', 'PLANNED', '2', A), D: ('0', 'PLANNED', '2', A)}
    expect_ledger(planned, 'after crash 2')
    if (gates / 'crash-on-plan').exists() or any(line.startswith((C, D)) for line in events()):
        raise AssertionError('The worker did not stop between planning and publication')
    print('CRASH 2: children planned in the ledger, never published', flush=True)

    worker = start_worker()
    wait(lambda: running() and assignments() == (f'{C},{D}', B), 'children published from the ledger')
    after_split = {A: 3, B: 2, C: 3, D: 3}
    wait(lambda: running() and counts() == after_split, 'all records of both children')
    check_output(read(TOPIC), after_split)
    started = {**planned, C: ('0', 'STARTED', '2', A), D: ('0', 'STARTED', '2', A)}
    wait(lambda: ledger() == started, 'both children STARTED')

    # Another instance takes the ledger. The connector must fail instead of planning, and nothing may be lost.
    if ledger('take') != started:
        raise AssertionError('The new ledger owner saw different entries')
    (gates / f'split-{B}').touch()
    status = wait(lambda: (s := request(base + '/status'))['connector']['state'] == 'FAILED' and s, 'a fenced connector')
    if 'another instance took over' not in status['connector'].get('trace', ''):
        raise AssertionError(f'Unexpected connector failure: {status!r}')
    wait(lambda: finished(B), 'the running task to finish its shard')
    time.sleep(2)
    expect_ledger(started, 'after the takeover')
    if any(line.startswith(E) for line in events()):
        raise AssertionError('A fenced connector released a child')
    print('FENCED: the connector failed and planned nothing', flush=True)

    kill()
    worker = start_worker()
    # Connect reports the old FAILED status until the restarted connector replaces it.
    wait(lambda: request(base + '/status')['connector']['state'] == 'RUNNING', 'a restarted connector')
    final = {**after_split, B: 3, E: 3}
    wait(lambda: running() and counts() == final, 'recovery after the takeover')
    wait(running, 'healthy connector and tasks')
    check_output(read(TOPIC), final)
    done = {**started, B: ('1', 'FINISHED', '1', 'null'), E: ('1', 'STARTED', '3', B)}
    wait(lambda: ledger() == done, 'the final ledger')
    history = chains(read(WITNESS))
    if {shard: chain[-1][1] for shard, chain in history.items()} != {
            A: 2, B: 2, C: 1, D: 1, E: 1}:
        raise AssertionError(f'Unexpected final checkpoints: {history!r}')
    offsets = sorted(({'partition': {'partition': '1.' + url(STREAM.encode()) + '.' + url(shard.encode())},
                       'offset': {'checkpoint': url(chain[-1][0])}} for shard, chain in history.items()), key=str)
    wait(lambda: sorted(request(base + '/offsets')['offsets'], key=str) == offsets, 'offsets matching the witnesses')
    if any(line.split()[2] != 'TRIM_HORIZON' for line in events()
           if line.startswith(tuple(PARENTS)) and line.split()[3] == '1'):
        raise AssertionError('A child did not start at the trim horizon')
    if any(chain[-1][3] != created for chain in history.values()):
        raise AssertionError(f'Witnesses do not carry the newest change time: {history!r}')

    # The worker comes back a day later. Unread changes may be gone, so no task may read, even if DynamoDB would answer.
    kill()
    (gates / 'day-later').touch()
    before = events()
    worker = start_worker()
    status = wait(lambda: (s := request(base + '/status')) and len(s['tasks']) == 2
                  and all(task['state'] == 'FAILED' for task in s['tasks']) and s, 'tasks that refuse to read')
    if any('DynamoDB can delete them after 24 hours' not in task['trace'] for task in status['tasks']):
        raise AssertionError(f'Unexpected task failure: {status!r}')
    if events() != before or counts() != final:
        raise AssertionError('A task read the stream after its unread changes could have expired')
    print('EXPIRED: after a day offline, both tasks refused to read', flush=True)
    print('PASS: shard rollover through the ledger survived crashes before recording and before publishing, and a '
          'ledger takeover; every record once, children after parents; a day offline halts', flush=True)
