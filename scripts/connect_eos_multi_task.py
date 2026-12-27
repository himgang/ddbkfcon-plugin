"""Two-task baseline, same-slot worker restart, and orderly transfer."""
import json
import os
from pathlib import Path
import signal
import socket
import subprocess
import time
import urllib.error
import uuid

from connect_eos_env import worker_environment
from connect_eos_rest import ConnectRest


def exercise(root, kafka, work, broker, cluster, spawn, run, exited, broker_process, *, transfer=False, restart=False):
    name = 'multi-task'
    topic = 'multi-task-output'
    offset_topic = 'multi-task-offsets'
    manifest = 'v1;1;alpha;beta'
    bootstrap = f'127.0.0.1:{broker}'
    work = Path(work)
    barrier = work / 'multi-task-barrier'
    barrier.mkdir()
    plugins = work / 'plugins' / 'synthetic'
    plugins.mkdir(parents=True)

    def command(*args, **kwargs):
        return run(['timeout', '-k', '5s', '30s', *args], **kwargs)

    command('javac', '-cp', kafka + '/libs/*', '-d', str(plugins),
            root + '/tests/connect-eos/MultiTaskSource.java')
    command(kafka + '/bin/kafka-topics.sh', '--version')
    command(kafka + '/bin/kafka-topics.sh', '--bootstrap-server', bootstrap, '--create',
            '--topic', topic, '--partitions', '1', '--replication-factor', '1',
            '--config', 'cleanup.policy=delete')
    with socket.socket() as s:
        s.bind(('127.0.0.1', 0))
        port = s.getsockname()[1]
    properties = work / 'multi-task.properties'
    properties.write_text(f'''bootstrap.servers={bootstrap}
group.id=multi-task-group
config.storage.topic=multi-task-configs
offset.storage.topic={offset_topic}
status.storage.topic=multi-task-status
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
plugin.path={plugins.parent}
''')
    def start_worker(log_name):
        with (work / log_name).open('w') as log:
            return spawn([kafka + '/bin/connect-distributed.sh', str(properties)], stdout=log,
                         stderr=subprocess.STDOUT, env=worker_environment(os.environ))

    worker = start_worker('worker.log')
    request = ConnectRest(port).request

    def await_condition(check, label, seconds=80):
        deadline = time.monotonic() + seconds
        last = None
        while time.monotonic() < deadline:
            if exited(worker) or exited(broker_process):
                raise AssertionError('Worker or broker exited while waiting for ' + label)
            try:
                last = check()
                if last:
                    return last
            except urllib.error.URLError as exc:
                last = repr(exc)
            time.sleep(.25)
        raise AssertionError(f'Timed out waiting for {label}: {last!r}')

    def committed(which):
        path = work / ('read-' + which)
        with path.open('w') as out:
            command(kafka + '/bin/kafka-console-consumer.sh', '--bootstrap-server', bootstrap,
                    '--topic', which, '--from-beginning', '--timeout-ms', '2500',
                    '--consumer-property', 'isolation.level=read_committed',
                    '--property', 'print.key=true', '--property', 'key.separator=\t', stdout=out)
        return [tuple(map(json.loads, row.split('\t', 1))) for row in path.read_text().splitlines()]

    base = '/connectors/' + name

    def running():
        status = request(base + '/status', timeout=3)
        tasks = [(task['id'], task['state']) for task in status['tasks']]
        return status if (status['connector']['state'] == 'RUNNING'
                          and sorted(tasks) == [(0, 'RUNNING'), (1, 'RUNNING')]) else None

    def task_configs():
        return sorted((task['id']['task'], task['config']['fixture.slot'],
                       task['config']['assignment.manifest']) for task in request(base + '/tasks'))

    def by_shard(rows):
        return sorted(rows, key=lambda entry: entry['partition']['shard'])

    def raw_keys(which):
        return [row.split(b'\t', 1)[0] for row in (work / ('read-' + which)).read_bytes().splitlines()]

    def assert_stage(label, initial, extra, effective, *, concurrent_extra=False):
        await_condition(
            lambda: by_shard(request(base + '/offsets')['offsets']) == effective,
            label + ' exact REST offsets')
        output = committed(topic)
        backing = committed(offset_topic)
        expected_backing = [([name, partition], checkpoint) for partition, checkpoint in initial + extra]
        print('MULTI-TASK', label, 'output:', output, 'backing:', backing, flush=True)

        def ordered(rows, key):
            suffix = sorted(rows[2:], key=key) if concurrent_extra else rows[2:]
            return sorted(rows[:2], key=key) + suffix

        if (ordered(output, lambda row: row[0]['shard']) != initial + extra
                or ordered(backing, lambda row: row[0][1]['shard']) != expected_backing
                or not running()):
            raise AssertionError(f'Unexpected broker records or task state at {label}')

    try:
        info = await_condition(lambda: request('/', timeout=2), 'worker REST')
        if info.get('version') != '3.9.1' or info.get('kafka_cluster_id') != cluster:
            raise AssertionError(f'Wrong worker version or cluster: {info!r}')
        print('MULTI-TASK WORKER:', info, flush=True)
        config = {
            'connector.class': 'fixture.MultiTaskSource', 'tasks.max': '2', 'topic': topic,
            'barrier.dir': str(barrier), 'assignment.manifest': manifest,
            'exactly.once.support': 'required', 'transaction.boundary': 'poll'}
        request('/connectors', 'POST', {'name': name, 'config': config}, timeout=60)
        status = await_condition(running, 'two running tasks')
        actual_configs = task_configs()
        if actual_configs != [(0, '0', manifest), (1, '1', manifest)]:
            raise AssertionError(f'Wrong task config publication: {actual_configs!r}')
        paths = [barrier / f'arrived-{slot}' for slot in range(2)]
        arrivals = await_condition(lambda: [p.read_text() for p in paths] if all(p.exists() for p in paths) else None,
                                   'both tasks simultaneously held inside poll')
        instances = []
        expected_output, expected_rest, expected_backing = [], [], []
        for slot, shard in enumerate(('alpha', 'beta')):
            generation, actual_shard, instance = arrivals[slot].split(':')
            if (generation, actual_shard, str(uuid.UUID(instance))) != ('1', shard, instance):
                raise AssertionError(f'Wrong task arrival: {arrivals!r}')
            instances.append(instance)
            partition = {'stream_id': 'synthetic-multitask-v1', 'shard': shard}
            checkpoint = {'version': '1', 'generation': '1', 'slot': str(slot), 'instance': instance,
                          'sequence_number': ('900719925474099301', '900719925474099302')[slot]}
            expected_output.append((partition, checkpoint))
            expected_rest.append({'partition': partition, 'offset': checkpoint})
            expected_backing.append(([name, partition], checkpoint))
        if instances[0] == instances[1] or committed(topic) or request(base + '/offsets')['offsets']:
            raise AssertionError('Expected distinct held tasks and no output or offsets before release')
        print('MULTI-TASK BEFORE RELEASE:', status, actual_configs, arrivals, flush=True)
        (barrier / 'release').touch()

        def exact_rest():
            entries = request(base + '/offsets')['offsets']
            return entries if by_shard(entries) == expected_rest else None

        offsets = await_condition(exact_rest, 'exact REST offsets for both shards')
        output = committed(topic)
        backing = committed(offset_topic)
        print('MULTI-TASK EVIDENCE:', 'output', output, 'backing', backing, 'REST', offsets, flush=True)
        if (sorted(output, key=lambda row: row[0]['shard']) != expected_output
                or sorted(backing, key=lambda row: row[0][1]['shard']) != expected_backing
                or not running() or [p.read_text() for p in paths] != arrivals):
            raise AssertionError('Unexpected exact committed output, backing offsets, or final task state')
        print('PASS: two concurrent baseline task polls, distinct stable source partitions, exact output and checkpoints.', flush=True)
        if restart:
            baseline_keys = {which: sorted(raw_keys(which)) for which in (topic, offset_topic)}
            if exited(worker) or exited(broker_process):
                raise AssertionError('Worker or broker exited before orderly restart')
            original_pid = worker.pid
            os.killpg(original_pid, signal.SIGTERM)
            deadline = time.monotonic() + 45
            while not exited(worker):
                if time.monotonic() >= deadline:
                    raise AssertionError('Original worker did not stop after SIGTERM')
                time.sleep(.1)
            # Leave the leader unreaped for supervisor cleanup and PID/group safety.
            status = os.waitid(os.P_PID, original_pid, os.WEXITED | os.WNOWAIT)
            if status is None or (status.si_code, status.si_status) not in (
                    (os.CLD_EXITED, 0), (os.CLD_EXITED, 128 + signal.SIGTERM), (os.CLD_KILLED, signal.SIGTERM)):
                raise AssertionError(f'Unexpected original worker exit: {status}')
            (barrier / 'restart').touch()
            worker = start_worker('worker-restart.log')
            info = await_condition(lambda: request('/', timeout=2), 'replacement worker REST')
            if info.get('version') != '3.9.1' or info.get('kafka_cluster_id') != cluster:
                raise AssertionError(f'Wrong replacement worker version or cluster: {info!r}')
            print(f'MULTI-TASK WORKER RESTART: {original_pid} -> {worker.pid}', flush=True)
            await_condition(running, 'both replacement tasks running')
            next_paths = [barrier / f'arrived-restart-{slot}' for slot in range(2)]

            def restart_arrivals():
                return [p.read_text() for p in next_paths] if all(p.exists() for p in next_paths) else None

            recovered = await_condition(restart_arrivals, 'both replacement polls held after offset recovery')
            replacements, resumed_output = [], []
            for evidence, (partition, prefix), sequence in zip(
                    recovered, expected_output, ('900719925474099302', '900719925474099303'), strict=True):
                generation, shard, instance, old_id, old_seq = evidence.split(':')
                if (generation, shard, str(uuid.UUID(instance)), old_id, old_seq) != (
                        '1', partition['shard'], instance, prefix['instance'], prefix['sequence_number']):
                    raise AssertionError(f'Wrong same-slot recovery: {evidence!r}')
                replacements.append(instance)
                resumed_output.append((partition, {**prefix, 'instance': instance, 'sequence_number': sequence}))
            if len(set(instances + replacements)) != 4 or task_configs() != actual_configs:
                raise AssertionError('Expected two new instances with unchanged slot configs')
            print('MULTI-TASK RECOVERED:', recovered, flush=True)
            assert_stage('restart held before release', expected_output, [], expected_rest)
            (barrier / 'release-restart').touch()
            resumed_rest = [{'partition': partition, 'offset': offset} for partition, offset in resumed_output]
            assert_stage('restart committed', expected_output, resumed_output, resumed_rest, concurrent_extra=True)
            for which, keys in baseline_keys.items():
                observed = raw_keys(which)
                if sorted(observed[:2]) != keys or sorted(observed[2:]) != keys:
                    raise AssertionError(f'Serialized keys changed across worker restart on {which}: {observed!r}')
            if task_configs() != actual_configs or restart_arrivals() != recovered or [p.read_text() for p in paths] != arrivals:
                raise AssertionError('Task configs or arrival evidence changed during worker restart')
            print('PASS: both slots resumed their own exact committed offsets after orderly worker restart.', flush=True)
            return
        if not transfer:
            return

        next_manifest = 'v1;2;;alpha,beta'
        # Update through the ordinary distributed Connect API only after both prefix commits.
        request(base + '/config', 'PUT', {**config, 'name': name, 'assignment.manifest': next_manifest}, timeout=60)
        next_configs = [(0, '0', next_manifest), (1, '1', next_manifest)]
        await_condition(lambda: task_configs() == next_configs, 'both generation-2 task configs')
        next_paths = [barrier / f'arrived-2-{slot}' for slot in range(2)]
        idle, resumed = await_condition(
            lambda: [p.read_text().split(':') for p in next_paths] if all(p.exists() for p in next_paths) else None,
            'idle slot and replacement reader')
        if (len(idle) != 3 or idle[:2] != ['2', 'idle']
                or len(resumed) != 5 or resumed[:2] != ['2', 'alpha'] or resumed[3:] != instances):
            raise AssertionError(f'Wrong transfer startup evidence: {idle!r}, {resumed!r}')
        new_instances = [idle[2], resumed[2]]
        if len(set(instances + new_instances)) != 4 or any(str(uuid.UUID(x)) != x for x in new_instances):
            raise AssertionError(f'Expected new instances in both task slots: {new_instances!r}')
        await_condition(running, 'generation-2 tasks running after checkpoint read')
        assert_stage('resumed, before terminal release', expected_output, [], expected_rest)

        parent = expected_output[0][0]
        terminal = {'version': '1', 'generation': '2', 'slot': '1', 'instance': resumed[2],
                    'sequence_number': '900719925474099302', 'terminal': 'true'}
        terminal_rest = [{'partition': parent, 'offset': terminal}, expected_rest[1]]
        (barrier / 'release-terminal').touch()
        assert_stage('parent terminal, before child release', expected_output, [(parent, terminal)], terminal_rest)

        child = {'stream_id': 'synthetic-multitask-v1', 'shard': 'alpha-child'}
        child_checkpoint = {'version': '1', 'generation': '2', 'slot': '1', 'instance': resumed[2],
                            'sequence_number': '900719925474099401'}
        child_rest = by_shard(terminal_rest + [{'partition': child, 'offset': child_checkpoint}])
        (barrier / 'release-child').touch()
        assert_stage('child committed', expected_output, [(parent, terminal), (child, child_checkpoint)], child_rest)
        if task_configs() != next_configs or [p.read_text() for p in paths] != arrivals:
            raise AssertionError('Task configs or baseline arrival evidence changed during transfer')
        print('PASS: orderly config transfer resumed alpha in slot 1 and committed the parent before the child; not fencing proof.',
              flush=True)
    finally:
        (barrier / 'cancel').touch()
