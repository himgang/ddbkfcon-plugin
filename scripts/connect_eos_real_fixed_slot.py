"""Disposable fixed-slot Connect cases with synthetic admission evidence."""
import base64
import json
import os
from pathlib import Path
import signal
import socket
import struct
import subprocess
import sys
import time
from urllib.error import URLError
from uuid import UUID
from zipfile import ZipFile

from connect_eos_dependencies import fixture_jars
from connect_eos_env import worker_environment
from connect_eos_rest import ConnectRest

NAME = 'real-fixed-slot'
TOPIC = NAME + '-output'
WITNESS = NAME + '-unused-witness'  # Preserve the existing fixed-slot configuration.
OFFSETS = NAME + '-offsets'
STREAM = 'synthetic-fixed-slot-v1'
CONNECTOR = 'org.example.ddbkfcon.connector.RealFixedSlotFixture'
CONFIG = {'name': NAME, 'connector.class': CONNECTOR, 'tasks.max': '2', 'transforms': '',
          'errors.tolerance': 'none', 'exactly.once.support': 'required', 'transaction.boundary': 'poll',
          'stream.incarnation': STREAM, 'topic': TOPIC, 'witness.topic': WITNESS}
SHARDS = ('synthetic-a', 'synthetic-b')
EXPECTED = [({'partition': f'{STREAM}/{shard}'}, {'sequence_number': str(900719925474099300 + i)})
            for i, shard in enumerate(SHARDS, 1)]
CONTINUED = [(p, {'sequence_number': str(int(o['sequence_number']) + 2)}) for p, o in EXPECTED]
FIXTURE_ENV = ('DDBKFCON_FIXTURE_RESTART_PHASE', 'DDBKFCON_FIXTURE_CHECKPOINT_GATE',
               'DDBKFCON_FIXTURE_CHECKPOINT_RECOVER', 'DDBKFCON_FIXTURE_CHECKPOINT_COMMIT_GATE')


def command(run, *args, **kwargs):
    return run(['timeout', '-k', '5s', '30s', *map(str, args)], **kwargs)


def stage(root, kafka, work, run):
    """Offline build/check; only one fixture JAR is added to a private plugin location."""
    project_dir = Path(root) / 'ddbkfcon-connector' / 'target'
    project = project_dir / 'ddbkfcon-connector-0.1.0-SNAPSHOT.jar'
    with ZipFile(project) as production:
        if any('RealFixedSlotFixture' in entry for entry in production.namelist()):
            raise AssertionError('Fixture leaked into the production artifact')
    deps = fixture_jars((project_dir / 'runtime-classpath.txt').read_text())
    plugin = Path(work) / 'plugins' / 'real-fixed-slot'
    plugin.mkdir(parents=True)
    for path in dict.fromkeys([str(project), *deps]):
        (plugin / Path(path).name).symlink_to(Path(path).resolve(strict=True))
    fixture_classes = Path(work) / 'fixture-classes'
    fixture_classes.mkdir()
    classpath = f'{kafka}/libs/*:{plugin}/*'
    sources = Path(root) / 'tests' / 'connect-eos'
    command(run, 'javac', '-cp', classpath, '-d', fixture_classes, sources / 'RealFixedSlotFixture.java')
    service = fixture_classes / 'META-INF/services/org.apache.kafka.connect.source.SourceConnector'
    service.parent.mkdir(parents=True)
    service.write_text(CONNECTOR + '\n')
    command(run, 'jar', 'cf', plugin / 'real-fixed-slot-fixture.jar', '-C', fixture_classes, '.')
    test_classes = Path(work) / 'test-classes'
    test_classes.mkdir()
    command(run, 'javac', '-cp', f'{kafka}/libs/*', '-d', test_classes, sources / 'RealFixedSlotFixtureTest.java')
    command(run, 'java', f'-Dfixture.test.phase={Path(work).resolve() / "resume"}', '-cp', f'{kafka}/libs/*:{test_classes}', CONNECTOR + 'Test', plugin.parent,
            env={k: v for k, v in os.environ.items() if k not in FIXTURE_ENV})
    assert_offline_checkpoint_records((Path(work) / 'resume.records').read_text().splitlines())
    assert_offline_checkpoint_records((Path(work) / 'resume.crash.records').read_text().splitlines())
    assert_offline_checkpoint_records((Path(work) / 'resume.pending.records').read_text().splitlines())
    return plugin.parent


def by_shard(rows, partition):
    return sorted(rows, key=lambda row: partition(row)['partition'])


def restart_rows(rows, initial=None):
    """Require exact bounded output (ordered within each partition key), and fresh task IDs."""
    final = initial is not None
    expected = EXPECTED + CONTINUED if final else EXPECTED
    canonical = by_shard(rows, lambda row: row[0])
    if by_shard([(key, {'sequence_number': value.get('sequence_number')}) for key, value in rows],
                lambda row: row[0]) != by_shard(expected, lambda row: row[0]):
        raise AssertionError(f'Unexpected committed sequence or duplicate: {rows!r}')
    instances = set()
    before = {key['partition']: value for key, value in initial} if final else {}
    for key, value in canonical:
        shard = key['partition']
        previous = next(o['sequence_number'] for p, o in EXPECTED if p == key)
        first = value['sequence_number'] == previous
        instance = value.get('instance')
        if (set(value) != {'sequence_number', 'instance', 'restored'}
                or not isinstance(instance, str) or str(UUID(instance)) != instance
                or instance in instances or value['restored'] != ('none' if first else previous)
                or (final and first and value != before[shard])):
            raise AssertionError(f'Unexpected task incarnation or restored cursor: {rows!r}')
        instances.add(instance)


def checkpoint_expectations():
    """Independent v1 wire oracle; never derive expectations from fixture output or Java codecs."""
    def text(value):
        payload = value.encode('utf-8')
        return struct.pack('>I', len(payload)) + payload

    def url(value):
        return base64.urlsafe_b64encode(value).decode('ascii').rstrip('=')

    def json_bytes(value):
        return base64.b64encode(value).decode('ascii')

    output, progress, terminal, progress_witness, terminal_witness = [], [], [], [], []
    for slot, shard in enumerate(SHARDS):
        key = text(STREAM) + text(shard)
        partition = {'partition': '1.' + url(STREAM.encode()) + '.' + url(shard.encode())}
        sequence = f'90071992547409930{slot + 1}'

        def checkpoint(kind, position, batch):
            return b'C\x01' + key + bytes((kind, 1)) + text(position) + text(batch) + struct.pack('>q', 1)

        seed = checkpoint(1, '900719925474099300', f'synthetic-batch-{slot}')
        current = checkpoint(1, sequence, f'fixture-progress-{slot}')
        end = checkpoint(2, sequence, f'fixture-end-{slot}')
        output.append((json_bytes(bytes((slot,))), json_bytes(bytes((0, 128 + slot)))))
        progress_witness.append((json_bytes(key), json_bytes(b'W\x01' + current + b'\x02' + seed)))
        terminal_witness.append((json_bytes(key), json_bytes(b'W\x01' + end + b'\x02' + current)))
        progress.append((partition, {'checkpoint': url(current)}))
        terminal.append((partition, {'checkpoint': url(end)}))
    return output, progress, terminal, progress_witness, terminal_witness


def assert_checkpoint_topics(output, witness, expected_output, expected_witness):
    # Stable sort ignores inter-slot ordering, but preserves progress-before-terminal per witness key.
    def by_key(rows):
        return sorted(rows, key=lambda row: row[0])

    if by_key(output) != by_key(expected_output) or by_key(witness) != by_key(expected_witness):
        raise AssertionError(f'Unexpected committed checkpoint topic records: {output!r}, {witness!r}')


def assert_offline_checkpoint_records(lines):
    output, progress, terminal, progress_witness, terminal_witness = checkpoint_expectations()
    expected = []
    for event, marker, offset in zip(output, progress_witness, progress, strict=True):
        expected.extend([(TOPIC, *event, *offset), (WITNESS, *marker, *offset)])
    expected.extend((WITNESS, *marker, *offset) for marker, offset in zip(terminal_witness, terminal, strict=True))
    rows = [(topic, *map(json.loads, fields)) for topic, *fields in (line.split('\t') for line in lines)]
    if rows != expected:
        raise AssertionError(f'Unexpected offline checkpoint poll records: {rows!r}')
    print('PASS: offline plugin checkpoint batches match independent v1 wire expectations', flush=True)


def exercise(root, kafka, work, broker, cluster, spawn, run, exited, broker_process, *,
             restart=False, checkpoint_batch=False, crash=False, precommit_crash=False):
    if sum((restart, checkpoint_batch, crash, precommit_crash)) > 1:
        raise ValueError('Conflicting fixture modes')
    checkpoint_batch = checkpoint_batch or crash or precommit_crash
    config = {**CONFIG, 'transaction.boundary': 'connector'} if precommit_crash else CONFIG
    work = Path(work)
    plugins = stage(root, kafka, work, run)
    bootstrap = f'127.0.0.1:{broker}'
    command(run, kafka + '/bin/kafka-topics.sh', '--bootstrap-server', bootstrap, '--create',
            '--topic', TOPIC, '--partitions', 1, '--replication-factor', 1, '--config', 'cleanup.policy=delete')
    phase = work.resolve() / 'worker-resume'
    env = worker_environment(os.environ)
    for key in FIXTURE_ENV:
        env.pop(key, None)
    if restart or checkpoint_batch:
        # Keep both offset rounds observable in the bounded final read.
        command(run, kafka + '/bin/kafka-topics.sh', '--bootstrap-server', bootstrap, '--create',
                '--topic', OFFSETS, '--partitions', 1, '--replication-factor', 1,
                '--config', 'cleanup.policy=compact', '--config', 'min.compaction.lag.ms=3600000')
    if restart:
        env[FIXTURE_ENV[0]] = str(phase)
    gate = work.resolve() / 'release-checkpoint-terminal'
    commit_gate = work.resolve() / 'release-checkpoint-commit'
    if precommit_crash:
        env[FIXTURE_ENV[3]] = str(commit_gate)
    if checkpoint_batch:
        command(run, kafka + '/bin/kafka-topics.sh', '--bootstrap-server', bootstrap, '--create',
                '--topic', WITNESS, '--partitions', 1, '--replication-factor', 1, '--config', 'cleanup.policy=delete')
        env[FIXTURE_ENV[1]] = str(gate)
    with socket.socket() as s:
        s.bind(('127.0.0.1', 0))
        port = s.getsockname()[1]
    properties = work / 'real-fixed-slot.properties'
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
key.converter.schemas.enable=false
value.converter.schemas.enable=false
exactly.once.source.support=enabled
listeners=http://127.0.0.1:{port}
rest.advertised.host.name=127.0.0.1
plugin.path={plugins}
plugin.discovery=service_load
topic.creation.enable=false
''')
    if precommit_crash:
        # Leave enough time for bounded observation without relying on broker transaction expiry.
        with properties.open('a') as out:
            out.write('producer.transaction.timeout.ms=300000\n')
    def start_worker(environment):
        with (work / 'worker.log').open('a') as log:
            return spawn([kafka + '/bin/connect-distributed.sh', str(properties)], stdout=log,
                         stderr=subprocess.STDOUT, env=environment)

    worker = start_worker(env)
    request = ConnectRest(port).request

    def wait(check, label):
        deadline = time.monotonic() + 90
        last = None
        while time.monotonic() < deadline:
            if exited(worker) or exited(broker_process):
                raise AssertionError('Worker or broker exited waiting for ' + label)
            try:
                if result := check():
                    return result
            except (URLError, TimeoutError) as exc:
                last = exc
            time.sleep(.5)
        raise AssertionError(f'Timed out waiting for {label}: {last!r}')

    def read_topic(topic, isolation='read_committed'):
        path = work / f'{isolation}-{topic}'
        with path.open('w') as output:
            command(run, kafka + '/bin/kafka-console-consumer.sh', '--bootstrap-server', bootstrap,
                    '--topic', topic, '--from-beginning', '--timeout-ms', 2500,
                    '--consumer-property', f'isolation.level={isolation}', '--property', 'print.key=true',
                    '--property', 'key.separator=\t', stdout=output)
        pairs = [line.split(b'\t', 1) for line in path.read_bytes().splitlines()]
        return [tuple(map(json.loads, pair)) for pair in pairs], [key for key, _ in pairs]

    def read_committed(topic):
        return read_topic(topic, 'read_committed')

    def check_identity():
        info = wait(lambda: request('/', timeout=2), 'worker identity')
        if info.get('version') != '3.9.1' or info.get('kafka_cluster_id') != cluster:
            raise AssertionError(f'Unexpected worker identity: {info!r}')

    check_identity()
    base = '/connectors/' + NAME
    request('/connectors', 'POST', {'name': NAME, 'config': config}, timeout=60)
    if request(base + '/config') != config:
        raise AssertionError('Saved connector config differs from the baseline')

    def running():
        status = request(base + '/status')
        if any(row['state'] == 'FAILED' for row in [status['connector'], *status['tasks']]):
            raise AssertionError(f'Failed fixture lifecycle: {status!r}')
        return status['connector']['state'] == 'RUNNING' and sorted(
            (task['id'], task['state']) for task in status['tasks']) == [(0, 'RUNNING'), (1, 'RUNNING')]

    wait(running, 'two fixed slots running')
    def task_mapping():
        tasks = request(base + '/tasks')
        if precommit_crash and any(t['config'].get('transaction.boundary') != 'connector' for t in tasks):
            raise AssertionError(f'Unexpected pending replay transaction boundary: {tasks!r}')
        return sorted((t['id']['task'], t['config']['alpha.slot'], t['config']['assigned.shards'],
                       t['config']['alpha.generation'], t['config']['task.class']) for t in tasks)

    expected_tasks = [(i, str(i), shard, '1', CONNECTOR + '$FixtureTask') for i, shard in enumerate(SHARDS)]
    if (actual := task_mapping()) != expected_tasks:
        raise AssertionError(f'Unexpected task configs: {actual!r}')

    def rest_offsets(expected):
        expected_rows = [{'partition': p, 'offset': o} for p, o in expected]
        return by_shard(request(base + '/offsets')['offsets'], lambda x: x['partition']) == by_shard(
            expected_rows, lambda x: x['partition'])

    def backing_matches(snapshot, expected):
        backing, keys = snapshot
        return (by_shard(backing, lambda x: x[0][1]) ==
                by_shard([([NAME, p], o) for p, o in expected], lambda x: x[0][1])
                and sorted(keys) == sorted(json.dumps([NAME, p], separators=(',', ':')).encode()
                                           for p, _ in expected))

    if checkpoint_batch:
        output, progress, terminal, progress_witness, terminal_witness = checkpoint_expectations()

        def observe_pending(copies):
            def visible():
                actual = (read_topic(TOPIC, 'read_uncommitted')[0], read_topic(WITNESS, 'read_uncommitted')[0])
                for rows, expected in zip(actual, (output * copies, progress_witness * copies), strict=True):
                    # Slots can produce in either order, but extras or wrong wire values are failures.
                    remaining = expected.copy()
                    for row in rows:
                        if row not in remaining:
                            raise AssertionError(f'Unexpected pending records: {actual!r}')
                        remaining.remove(row)
                return actual if tuple(map(len, actual)) == (len(output) * copies, len(progress_witness) * copies) else None

            pending = wait(visible, f'{copies} physical attempt(s) at exact progress')
            committed = [read_committed(topic) for topic in (TOPIC, WITNESS, OFFSETS)]
            if (any(rows or keys for rows, keys in committed) or not rest_offsets([])
                    or commit_gate.exists() or gate.exists() or not running()):
                raise AssertionError(f'Pending checkpoint evidence disagrees: {pending!r}, {committed!r}')
            print(f'Observed {copies} exact physical attempt(s): {pending!r}; '
                  'committed output, witnesses, backing offsets and REST offsets all empty', flush=True)

        def observe(final):
            latest = terminal if final else progress
            history = progress + terminal if final else progress
            label = 'terminal' if final else 'progress'
            wait(lambda: rest_offsets(latest), f'exact {label} checkpoint REST offsets')
            assert_checkpoint_topics(read_committed(TOPIC)[0], read_committed(WITNESS)[0], output,
                                     progress_witness + terminal_witness if final else progress_witness)
            backing = read_committed(OFFSETS)
            if not backing_matches(backing, history) or not rest_offsets(latest) or not running():
                raise AssertionError(f'Unexpected {label} offset history or task state: {backing!r}')
            print(f'Observed exact committed {label} output, witness, backing and REST offsets', flush=True)

        if precommit_crash:
            observe_pending(1)
        else:
            observe(False)
        if crash or precommit_crash:
            if exited(worker) or exited(broker_process) or gate.exists() or commit_gate.exists():
                raise AssertionError('Fixture is not at the expected progress gate')
            original_pid = worker.pid
            os.killpg(original_pid, signal.SIGKILL)
            deadline = time.monotonic() + 10
            while not exited(worker):
                if time.monotonic() >= deadline:
                    raise AssertionError('Original worker did not exit after SIGKILL')
                time.sleep(.1)
            status = os.waitid(os.P_PID, original_pid, os.WEXITED | os.WNOWAIT)
            if status.si_code != os.CLD_KILLED or status.si_status != signal.SIGKILL or exited(broker_process):
                raise AssertionError(f'Unexpected worker exit or broker loss: {status!r}')
            worker = start_worker({**env, FIXTURE_ENV[2]: 'true'} if crash else env)
            check_identity()
            wait(running, 'replacement worker with both fixed slots')
            if (wait(task_mapping, 'saved task mapping') != expected_tasks
                    or wait(lambda: request(base + '/config', timeout=5), 'saved connector config') != config):
                raise AssertionError('Replacement worker did not recover the original connector configuration')
            if precommit_crash:
                observe_pending(2)
                commit_gate.touch(exist_ok=False)
            observe(False)
            print(f'CRASH: owned worker {original_pid} killed; replacement {worker.pid} on same broker', flush=True)
        gate.touch(exist_ok=False)
        observe(True)
        print('PASS: exact read_committed output, progress and marker-only terminal witnesses, '
              'backing offsets and raw keys, and effective REST offsets'
              + (' after worker crash; no committed progress replay' if crash else
                 ' after worker crash; exact pending progress replay' if precommit_crash else ''), flush=True)
        return

    wait(lambda: rest_offsets(EXPECTED), 'exact initial REST offsets')
    if restart:
        request(base + '/stop', 'PUT', timeout=60)

        def stopped():
            status = request(base + '/status')
            return status['connector']['state'] == 'STOPPED' and not status['tasks']

        wait(stopped, 'connector stopped with both tasks removed')
        initial, _ = read_committed(TOPIC)
        restart_rows(initial)
        pre = read_committed(OFFSETS)
        if not backing_matches(pre, EXPECTED) or not rest_offsets(EXPECTED) or not stopped():
            raise AssertionError(f'Unexpected durable offsets at stop: {pre!r}')
        print('BEFORE resume: exact committed output and raw backing offsets:', initial, pre, flush=True)
        phase.touch(exist_ok=False)
        request(base + '/resume', 'PUT', timeout=60)
        wait(running, 'both tasks running after resume')
        wait(lambda: rest_offsets(CONTINUED), 'exact continuation REST offsets')
        final, _ = read_committed(TOPIC)
        restart_rows(final, initial)
        post = read_committed(OFFSETS)
        if (not backing_matches(post, EXPECTED + CONTINUED) or not rest_offsets(CONTINUED)
                or not running() or task_mapping() != expected_tasks or request(base + '/config') != CONFIG):
            raise AssertionError(f'Unexpected post-restart config or durable offsets: {post!r}')
        print('PASS: orderly two-slot restart; exact read_committed continuation and stable raw offset keys:',
              final, post, flush=True)
        return

    expected_rest = [{'partition': p, 'offset': o} for p, o in EXPECTED]
    output, _ = read_committed(TOPIC)
    backing, backing_keys = read_committed(OFFSETS)
    expected_keys = [json.dumps([NAME, p], separators=(',', ':')).encode() for p, _ in EXPECTED]
    if (by_shard(output, lambda x: x[0]) != EXPECTED
            or by_shard(backing, lambda x: x[0][1]) != [([NAME, p], o) for p, o in EXPECTED]
            or sorted(backing_keys) != sorted(expected_keys)
            or not running()):
        raise AssertionError(f'Unexpected committed output/offsets: {output!r}, {backing!r}')
    print('PASS: real lifecycle with synthetic evidence; exact two-slot read_committed output and offsets:',
          output, backing, expected_rest, flush=True)


if __name__ == '__main__':
    # Explicit staging only: no broker, worker, or network access.
    root, work = sys.argv[1:]
    stage(Path(root).resolve(), os.environ['KAFKA_HOME'], Path(work),
          lambda args, **kwargs: subprocess.run(args, check=True, **kwargs))
