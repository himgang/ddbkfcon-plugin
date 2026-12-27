"""Production SDK reader in a live Connect worker, with an in-memory Streams client."""
import base64
import json
import os
from pathlib import Path
import re
import signal
import socket
import struct
import subprocess
import time
from urllib.error import URLError
from zipfile import ZipFile

from connect_eos_dependencies import fixture_jars
from connect_eos_env import worker_environment
from connect_eos_rest import ConnectRest

NAME = 'live-reader'
TOPIC, WITNESS, OFFSETS = NAME + '-output', NAME + '-witness', NAME + '-offsets'
STREAM = 'arn:aws:dynamodb:us-east-1:000000000000:table/synthetic/stream/2026-01-01T00:00:00.000'
SHARDS = ('shardId-00000000000000000001-0000000a', 'shardId-00000000000000000002-0000000b')
CONNECTOR = 'org.example.ddbkfcon.connector.LiveReaderFixture'
CONFIG = {'name': NAME, 'connector.class': CONNECTOR, 'tasks.max': '2', 'transforms': '',
          'errors.tolerance': 'none', 'exactly.once.support': 'required', 'transaction.boundary': 'poll',
          'stream.incarnation': STREAM, 'topic': TOPIC, 'witness.topic': WITNESS}
# The fixture's synthetic retention bound. Its records have no creation time, so witnesses repeat the bound.
SINCE = int(time.time() * 1000)
# Last handled record index and kind of each batch, for five records in pages of two.
BATCHES = ((2, 'progress'), (4, 'progress'), (5, 'end'))


def text(value):
    payload = value.encode()
    return struct.pack('>I', len(payload)) + payload


def url(value):
    return base64.urlsafe_b64encode(value).decode().rstrip('=')


def sequence(slot, index):
    return f'{slot + 1}{index:020d}'


def expectations(slot, batches):
    """Independent v1 wire oracle: witness key, witness values, and Connect offsets for the first N batches."""
    key = text(STREAM) + text(SHARDS[slot])
    previous, witnesses, offsets = None, [], []
    for index, kind in BATCHES[:batches]:
        position = sequence(slot, index)
        checkpoint = (b'C\x01' + key + bytes((1 if kind == 'progress' else 2, 1)) + text(position)
                      + text(f'{kind}-{position}') + struct.pack('>q', 1))
        witnesses.append(b'W\x02' + checkpoint + (b'\x01' if previous is None else b'\x02' + previous)
                         + struct.pack('>q', SINCE))
        offsets.append({'checkpoint': url(checkpoint)})
        previous = checkpoint
    return key, witnesses, offsets


def partition(slot):
    return {'partition': '1.' + url(STREAM.encode()) + '.' + url(SHARDS[slot].encode())}


def unescape(value):
    """Invert Kafka's Bytes.toString; binary witnesses can contain tabs and newlines."""
    return re.sub(rb'\\x([0-9A-F]{2})', lambda match: bytes([int(match[1], 16)]), value)


def check_output(rows, count):
    """Exact ordered source records per shard, with no loss or duplicate."""
    actual = {slot: [] for slot in range(len(SHARDS))}
    for key, value in rows:
        key, value = json.loads(key), json.loads(value)
        slot = int(value['after']['id']['data'].split('-')[0])
        if (key != {'version': 1, 'stream_id': STREAM, 'keys': value['after']} or value['op'] != 'c'
                or value['before'] is not None or value['source']['stream_id'] != STREAM):
            raise AssertionError(f'Unexpected event: {key!r}, {value!r}')
        actual[slot].append((value['after']['id']['data'], value['source']['sequence_number']))
    expected = {slot: [(f'{slot}-{i}', sequence(slot, i)) for i in range(1, count + 1)] for slot in actual}
    if actual != expected:
        raise AssertionError(f'Lost, duplicated or reordered records: {actual!r}')


def check_witnesses(rows, batches):
    for slot in range(len(SHARDS)):
        key, expected, _ = expectations(slot, batches)
        if [value for actual, value in rows if actual == key] != expected:
            raise AssertionError(f'Unexpected witness chain for slot {slot}: {rows!r}')
    if len(rows) != batches * len(SHARDS):
        raise AssertionError(f'Unexpected witness records: {rows!r}')


def stage(root, kafka, work, run, name=NAME, fixture='LiveReaderFixture'):
    target = Path(root) / 'ddbkfcon-connector' / 'target'
    project = target / 'ddbkfcon-connector-0.1.0-SNAPSHOT.jar'
    with ZipFile(project) as production:
        if any(fixture in entry for entry in production.namelist()):
            raise AssertionError('Fixture leaked into the production artifact')
    plugin = work / 'plugins' / name
    plugin.mkdir(parents=True)
    for path in dict.fromkeys([str(project), *fixture_jars((target / 'runtime-classpath.txt').read_text())]):
        (plugin / Path(path).name).symlink_to(Path(path).resolve(strict=True))
    classes = work / 'fixture-classes'
    service = classes / 'META-INF/services/org.apache.kafka.connect.source.SourceConnector'
    service.parent.mkdir(parents=True)
    service.write_text(f'org.example.ddbkfcon.connector.{fixture}\n')
    run(['timeout', '-k', '5s', '60s', 'javac', '-cp', f'{kafka}/libs/*:{plugin}/*', '-d', str(classes),
         str(Path(root) / f'tests/connect-eos/{fixture}.java')])
    run(['timeout', '-k', '5s', '30s', 'jar', 'cf', str(plugin / 'live-fixture.jar'), '-C', str(classes), '.'])
    return plugin.parent


def probe_transactions(root, kafka, work, bootstrap, plugin, run):
    """Real broker transactions against the production Kafka readers and ledger writer, before any worker starts."""
    classes = work / 'probe-classes'
    classes.mkdir()
    classpath = f'{kafka}/libs/*:{plugin}/*'
    sources = Path(root) / 'tests/connect-eos'
    run(['timeout', '-k', '5s', '30s', kafka + '/bin/kafka-topics.sh', '--bootstrap-server', bootstrap, '--create',
         '--topic', 'probe-witness', '--partitions', '1', '--replication-factor', '1'])
    run(['timeout', '-k', '5s', '60s', 'javac', '-cp', classpath, '-d', str(classes),
         str(sources / 'StoredCheckpointProbe.java'), str(sources / 'ShardLedgerProbe.java')])
    for probe, topic in (('StoredCheckpointProbe', 'probe-witness'), ('ShardLedgerProbe', 'probe-ledger')):
        run(['timeout', '-k', '5s', '60s', 'java', '-cp', f'{classes}:{classpath}',
             'org.example.ddbkfcon.coordination.' + probe, bootstrap, topic])


def exercise(root, kafka, work, broker, cluster, spawn, run, exited, broker_process, *, precommit=False):
    work = Path(work).resolve()
    bootstrap = f'127.0.0.1:{broker}'
    plugins = stage(root, kafka, work, run)
    config = {**CONFIG, 'transaction.boundary': 'connector'} if precommit else CONFIG
    for topic, options in ((TOPIC, ['cleanup.policy=delete']), (WITNESS, ['cleanup.policy=delete']),
                           (OFFSETS, ['cleanup.policy=compact', 'min.compaction.lag.ms=3600000'])):
        run(['timeout', '-k', '5s', '30s', kafka + '/bin/kafka-topics.sh', '--bootstrap-server', bootstrap,
             '--create', '--topic', topic, '--partitions', '1', '--replication-factor', '1',
             *(arg for option in options for arg in ('--config', option))])
    if not precommit:
        probe_transactions(root, kafka, work, bootstrap, plugins / NAME, run)
    data_gate, commit_gate, events = work / 'data-gate', work / 'commit-gate', work / 'events'
    env = {k: v for k, v in worker_environment(os.environ).items() if not k.startswith('DDBKFCON_')}
    env |= {'DDBKFCON_LIVE_BOOTSTRAP': bootstrap, 'DDBKFCON_LIVE_DATA_GATE': str(data_gate),
            'DDBKFCON_LIVE_EVENTS': str(events), 'DDBKFCON_LIVE_SINCE': str(SINCE)}
    if precommit:
        env['DDBKFCON_LIVE_COMMIT_GATE'] = str(commit_gate)
    with socket.socket() as s:
        s.bind(('127.0.0.1', 0))
        port = s.getsockname()[1]
    properties = work / 'live-reader.properties'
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
exactly.once.source.support=enabled
producer.transaction.timeout.ms=300000
listeners=http://127.0.0.1:{port}
rest.advertised.host.name=127.0.0.1
plugin.path={plugins}
plugin.discovery=service_load
topic.creation.enable=false
''')
    request = ConnectRest(port).request
    base = '/connectors/' + NAME

    def start_worker():
        with (work / 'worker.log').open('a') as log:
            return spawn([kafka + '/bin/connect-distributed.sh', str(properties)], stdout=log,
                         stderr=subprocess.STDOUT, env=env)

    worker = start_worker()

    def wait(check, label):
        deadline, last = time.monotonic() + 90, None
        while time.monotonic() < deadline:
            if exited(worker) or exited(broker_process):
                raise AssertionError('Worker or broker exited waiting for ' + label)
            try:
                if result := check():
                    return result
            except (URLError, TimeoutError) as error:
                last = error
            time.sleep(.5)
        raise AssertionError(f'Timed out waiting for {label}: {last!r}')

    def read(topic, isolation='read_committed', raw=True):
        path = work / f'read-{topic}'
        with path.open('w') as output:
            run(['timeout', '-k', '5s', '30s', kafka + '/bin/kafka-console-consumer.sh', '--bootstrap-server', bootstrap,
                 '--topic', topic, '--from-beginning', '--timeout-ms', '2500',
                 '--consumer-property', 'isolation.level=' + isolation,
                 '--property', 'print.key=true', '--property', 'key.separator=\t',
                 *(('--property', 'key.deserializer=org.apache.kafka.common.serialization.BytesDeserializer',
                    '--property', 'value.deserializer=org.apache.kafka.common.serialization.BytesDeserializer')
                   if raw else ())], stdout=output)
        return [tuple(map(unescape, line.split(b'\t', 1))) for line in path.read_bytes().splitlines()]

    def identity():
        info = wait(lambda: request('/', timeout=2), 'worker identity')
        if info.get('version') != '3.9.1' or info.get('kafka_cluster_id') != cluster:
            raise AssertionError(f'Unexpected worker identity: {info!r}')

    def running():
        status = request(base + '/status')
        if any(row['state'] == 'FAILED' for row in [status['connector'], *status['tasks']]):
            raise AssertionError(f'Failed live reader: {status!r}')
        return status['connector']['state'] == 'RUNNING' and sorted(
            (task['id'], task['state']) for task in status['tasks']) == [(0, 'RUNNING'), (1, 'RUNNING')]

    def rest_matches(batches):
        rows = request(base + '/offsets')['offsets']
        expected = [{'partition': partition(slot), 'offset': expectations(slot, batches)[2][-1]}
                    for slot in range(len(SHARDS))] if batches else []
        return sorted(rows, key=str) == sorted(expected, key=str)

    def committed(batches):
        """The four independent committed views agree on exactly this many batches."""
        wait(lambda: running() and rest_matches(batches), f'{batches} committed batches in REST offsets')
        check_output(read(TOPIC), BATCHES[batches - 1][0] if batches else 0)
        check_witnesses(read(WITNESS), batches)
        history = [(json.loads(key), json.loads(value)) for key, value in read(OFFSETS)]
        for slot in range(len(SHARDS)):
            mine = [value for key, value in history if key == [NAME, partition(slot)]]
            if mine != expectations(slot, batches)[2]:
                raise AssertionError(f'Unexpected stored offsets for slot {slot}: {mine!r}')
        if len(history) != batches * len(SHARDS):
            raise AssertionError(f'Unexpected stored offset keys: {history!r}')

    def attempts():
        """Iterator requests by slot, then task instance in first-use order."""
        result = {slot: {} for slot in range(len(SHARDS))}
        for line in events.read_text().splitlines():
            slot, instance, kind, index = line.split()
            result[int(slot)].setdefault(instance, []).append((kind, int(index)))
        return {slot: list(instances.values()) for slot, instances in result.items()}

    def pending(copies):
        """Exact physical attempts exist, and nothing at all is committed."""
        def visible():
            rows, marks = read(TOPIC, 'read_uncommitted'), read(WITNESS, 'read_uncommitted')
            if len(rows) > 2 * copies * len(SHARDS) or len(marks) > copies * len(SHARDS):
                raise AssertionError(f'Extra uncommitted records: {rows!r}, {marks!r}')
            return (rows, marks) if (len(rows), len(marks)) == (2 * copies * len(SHARDS), copies * len(SHARDS)) else None

        rows, marks = wait(visible, f'{copies} uncommitted attempts')
        for group in (rows, marks):
            if any(group.count(row) != copies for row in group):
                raise AssertionError(f'Replay is not identical: {group!r}')
        committed(0)

    identity()
    request('/connectors', 'POST', {'name': NAME, 'config': config}, timeout=60)
    wait(running, 'two live reader tasks')
    tasks = sorted((t['id']['task'], t['config']['alpha.slot'], t['config']['assigned.shards'])
                   for t in wait(lambda: request(base + '/tasks'), 'task configs'))
    if tasks != [(slot, str(slot), shard) for slot, shard in enumerate(SHARDS)]:
        raise AssertionError(f'Unexpected task mapping: {tasks!r}')

    pending(1) if precommit else committed(1)
    print('LIVE before crash:', 'one uncommitted batch per shard' if precommit else 'one committed batch per shard',
          flush=True)

    original = worker.pid
    os.killpg(original, signal.SIGKILL)
    deadline = time.monotonic() + 10
    while not exited(worker):
        if time.monotonic() > deadline:
            raise AssertionError('Worker survived SIGKILL')
        time.sleep(.1)
    worker = start_worker()
    identity()
    wait(running, 'replacement live reader tasks')
    if precommit:
        pending(2)
        commit_gate.touch(exist_ok=False)
    else:
        wait(lambda: all(len(instances) == 2 for instances in attempts().values()), 'replacement reads')
    committed(1)
    print(f'CRASH: worker {original} killed; replacement {worker.pid}', flush=True)

    data_gate.touch(exist_ok=False)
    committed(len(BATCHES))
    # A finished shard must stay quiet: same offsets, healthy tasks, no further iterator requests.
    finished = attempts()
    time.sleep(5)
    committed(len(BATCHES))
    if attempts() != finished:
        raise AssertionError('A finished shard was read again')
    for slot, instances in finished.items():
        # The fixture starts slot 0 at an exact baseline and slot 1 at the trim horizon.
        start = ('AT_SEQUENCE_NUMBER' if int(slot) == 0 else 'TRIM_HORIZON', 1)
        restart = start if precommit else ('AFTER_SEQUENCE_NUMBER', 2)
        if len(instances) != 2 or any(('THROTTLED', 0) not in events for events in instances):
            raise AssertionError(f'Unexpected task incarnations for slot {slot}: {instances!r}')
        first, second = ([event for event in events if event[0] != 'THROTTLED'] for events in instances)
        if first[0] != start or second[0] != restart or second[-1] != ('AFTER_SEQUENCE_NUMBER', 4):
            raise AssertionError(f'Unexpected resume position for slot {slot}: {instances!r}')
    print('PASS: live SDK reader recovered from its own stored offset and witness after a',
          'pre-commit' if precommit else 'post-commit', 'crash; exact records, witness chain, SHARD_END and offsets',
          flush=True)
