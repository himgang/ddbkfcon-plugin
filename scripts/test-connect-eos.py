#!/usr/bin/env python3
import base64
"""Trusted-code test supervisor; network namespace is not a sandbox.

The filesystem and host Unix sockets remain accessible. Descendants can escape
process groups, and neither disk use nor complete cleanup is guaranteed.
"""
import os
import json
import urllib.error
from connect_eos_rest import ConnectRest, await_factory_offset
from connect_eos_policy import assert_policy_rejection, assert_safe_baseline
from connect_eos_filtered import backing_latest, rest_map
from connect_eos_dependencies import fixture_jars
from connect_eos_attempts import assert_restart_attempts
from connect_eos_overlap import assert_overlap_evidence
from connect_eos_isolation import setup_required
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
from free_port import free_port

SIGNALS = (signal.SIGTERM, signal.SIGINT, signal.SIGHUP)
children = []
work = None

def interrupted(sig, frame):
    raise SystemExit(128 + sig)

for sig in SIGNALS:
    signal.signal(sig, interrupted)

def spawn(args, **kwargs):
    # A pending termination cannot interrupt Popen before the child is tracked.
    old = signal.pthread_sigmask(signal.SIG_BLOCK, SIGNALS)
    try:
        def child_unblock():
            signal.pthread_sigmask(signal.SIG_SETMASK, old)
        process = subprocess.Popen(args, start_new_session=True, preexec_fn=child_unblock, **kwargs)
        children.append(process)
        return process
    finally:
        signal.pthread_sigmask(signal.SIG_SETMASK, old)

def exited(process):
    return os.waitid(os.P_PID, process.pid, os.WEXITED | os.WNOHANG | os.WNOWAIT) is not None

def run(args, **kwargs):
    process = spawn(args, **kwargs)
    while not exited(process):
        time.sleep(.1)
    status = os.waitid(os.P_PID, process.pid, os.WEXITED | os.WNOWAIT)
    if status.si_code != os.CLD_EXITED or status.si_status:
        raise SystemExit(f'Command failed ({status.si_status}): ' + ' '.join(map(str, args)))
    return process

def stop_all():
    for sig in SIGNALS:
        signal.signal(sig, signal.SIG_IGN)
    # Leaders remain unreaped so their group IDs cannot be recycled.
    for sig in (signal.SIGTERM, signal.SIGKILL):
        for process in reversed(children):
            try:
                os.killpg(process.pid, sig)
            except ProcessLookupError:
                pass
        if sig == signal.SIGTERM and children:
            time.sleep(2)
    deadline = time.monotonic() + 5
    all_reaped = True
    for process in children:
        try:
            process.wait(timeout=max(0, deadline - time.monotonic()))
        except subprocess.TimeoutExpired:
            all_reaped = False
            print(f'Could not reap process {process.pid} before cleanup deadline', file=sys.stderr)
    return all_reaped

try:
    mode = os.environ.get('CONNECT_EOS_ISOLATION', 'unshare')
    configure_loopback = setup_required(mode)
    print(f'Isolation: {mode}, outside={os.environ["OFFSET_IT_OUTSIDE_NETNS"]}, '
          f'inside={os.readlink("/proc/self/ns/net")}, interfaces={socket.if_nameindex()}', flush=True)
    root = sys.argv[1]
    kafka = os.environ['KAFKA_HOME']
    old = signal.pthread_sigmask(signal.SIG_BLOCK, SIGNALS)
    try:
        work = tempfile.mkdtemp(prefix='offset-broker-it.')
    finally:
        signal.pthread_sigmask(signal.SIG_SETMASK, old)
    if configure_loopback:
        run(['timeout', '-k', '2s', '10s', 'ip', 'link', 'set', 'lo', 'up'])
    broker, controller = free_port(), free_port()
    config = os.path.join(work, 'server.properties')
    with open(config, 'w') as f:
        f.write(f'''process.roles=broker,controller
node.id=1
controller.quorum.voters=1@127.0.0.1:{controller}
listeners=PLAINTEXT://127.0.0.1:{broker},CONTROLLER://127.0.0.1:{controller}
advertised.listeners=PLAINTEXT://127.0.0.1:{broker}
listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
controller.listener.names=CONTROLLER
inter.broker.listener.name=PLAINTEXT
log.dirs={work}/data
num.partitions=1
offsets.topic.replication.factor=1
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
group.initial.rebalance.delay.ms=0
auto.create.topics.enable=false
''')
    os.environ['KAFKA_HEAP_OPTS'] = '-Xms128m -Xmx512m'
    os.environ['MAVEN_OPTS'] = os.environ.get('MAVEN_OPTS', '') + ' -Duser.home=' + os.environ['HOME']
    os.environ['LOG_DIR'] = os.path.join(work, 'logs')
    os.mkdir(os.environ['LOG_DIR'])
    cluster_path = os.path.join(work, 'cluster-id')
    with open(cluster_path, 'w') as output:
        run(['timeout', '-k', '10s', '30s', kafka + '/bin/kafka-storage.sh', 'random-uuid'], stdout=output)
    with open(cluster_path) as f:
        cluster = f.read().strip()
    if not cluster:
        raise SystemExit('Empty cluster ID')
    with open(os.path.join(work, 'format.log'), 'w') as output:
        run(['timeout', '-k', '10s', '30s', kafka + '/bin/kafka-storage.sh', 'format', '-t', cluster, '-c', config], stdout=output, stderr=subprocess.STDOUT)
    with open(os.path.join(work, 'broker.log'), 'w') as log:
        child = spawn([kafka + '/bin/kafka-server-start.sh', config], stdout=log, stderr=subprocess.STDOUT)
        ready = False
        for _ in range(90):
            if exited(child):
                break
            try:
                with socket.create_connection(('127.0.0.1', broker), timeout=.2):
                    ready = True
                    break
            except OSError:
                time.sleep(1)
        if not ready or exited(child):
            log.flush()
            with open(os.path.join(work, 'broker.log')) as f:
                print(f.read(), file=sys.stderr)
            raise SystemExit('Broker did not start')
        # Verify the generated cluster identity before starting the worker.
        check = os.path.join(work, 'identity.txt')
        try:
            with open(check, 'w') as output:
                run(['timeout', '-k', '5s', '30s', kafka + '/bin/kafka-cluster.sh', 'cluster-id', '--bootstrap-server', f'127.0.0.1:{broker}'], stdout=output, stderr=subprocess.STDOUT)
        except SystemExit:
            # Both logs live in scratch space that is deleted on exit.
            for name in ('identity.txt', 'broker.log'):
                with open(os.path.join(work, name)) as f:
                    print(f'--- {name}\n' + ''.join(f.readlines()[-60:]), file=sys.stderr, flush=True)
            raise
        text = open(check).read()
        if cluster not in text:
            raise SystemExit('Cluster identity mismatch: ' + text)
        if sys.argv[2:] == ['--local-streams']:
            from connect_local_streams import exercise
            exercise(root, kafka, work, broker, cluster, spawn, run, exited, child)
            raise SystemExit(0)
        if sys.argv[2:]:
            raise SystemExit('Unknown arguments')
        real_baseline = os.environ.get('CONNECT_REAL_FIXED_SLOT_ONLY') == '1'
        real_restart = os.environ.get('CONNECT_REAL_FIXED_SLOT_RESTART_ONLY') == '1'
        checkpoint_batch = os.environ.get('CONNECT_REAL_FIXED_SLOT_CHECKPOINT_ONLY') == '1'
        real_crash = os.environ.get('CONNECT_REAL_FIXED_SLOT_CRASH_ONLY') == '1'
        precommit_crash = os.environ.get('CONNECT_REAL_FIXED_SLOT_PRECOMMIT_CRASH_ONLY') == '1'
        if sum((real_baseline, real_restart, checkpoint_batch, real_crash, precommit_crash)) > 1:
            raise SystemExit('Select just one real fixed-slot case: baseline, restart, checkpoint batch, post-commit crash, or pre-commit crash')
        if real_baseline or real_restart or checkpoint_batch or real_crash or precommit_crash:
            from connect_eos_real_fixed_slot import exercise
            exercise(root, kafka, work, broker, cluster, spawn, run, exited, child,
                     restart=real_restart, checkpoint_batch=checkpoint_batch, crash=real_crash,
                     precommit_crash=precommit_crash)
            raise SystemExit(0)
        live = os.environ.get('CONNECT_LIVE_READER_ONLY') == '1'
        live_precommit = os.environ.get('CONNECT_LIVE_READER_PRECOMMIT_CRASH_ONLY') == '1'
        if live and live_precommit:
            raise SystemExit('Select one live reader case')
        if live or live_precommit:
            from connect_eos_live_reader import exercise
            exercise(root, kafka, work, broker, cluster, spawn, run, exited, child, precommit=live_precommit)
            raise SystemExit(0)
        if os.environ.get('CONNECT_SUPERVISED_PLUGIN_ONLY') == '1':
            from connect_eos_supervised import exercise
            exercise(root, kafka, work, broker, cluster, spawn, run, exited, child)
            raise SystemExit(0)
        emulator = os.environ.get('CONNECT_EMULATOR_PORT')
        repeats = os.environ.get('CONNECT_AWS_AT_LEAST_ONCE') == '1'
        if emulator and os.environ.get('CONNECT_AWS_RUNNER_ONLY') == '1':
            from connect_eos_aws_runner import exercise
            exercise(root, kafka, work, run, emulator, exactly_once=not repeats)
            raise SystemExit(0)
        if emulator or os.environ.get('CONNECT_AWS_REHEARSAL_ONLY') == '1' or repeats:
            from connect_eos_rehearsal import exercise
            exercise(root, kafka, work, broker, cluster, spawn, run, exited, child, emulator=emulator, exactly_once=not repeats)
            raise SystemExit(0)
        frozen = os.environ.get('CONNECT_LEDGER_FROZEN_WORKER_ONLY') == '1'
        configured = os.environ.get('CONNECT_CONFIGURED_ROLLOVER_ONLY') == '1'
        if os.environ.get('CONNECT_CONFIGURED_START_ONLY') == '1':
            from connect_eos_configured_start import exercise
            exercise(root, kafka, work, broker, cluster, spawn, run, exited, child)
            raise SystemExit(0)
        if os.environ.get('CONNECT_ARCHIVE_ONLY') == '1':
            from connect_eos_archive import exercise
            exercise(root, kafka, work, broker, cluster, spawn, run, exited, child)
            raise SystemExit(0)
        for mode, exactly_once in (('CONNECT_AT_LEAST_ONCE_ONLY', False), ('CONNECT_AT_LEAST_ONCE_EOS_WORKER_ONLY', True)):
            if os.environ.get(mode) == '1':
                from connect_eos_at_least_once import exercise
                exercise(root, kafka, work, broker, cluster, spawn, run, exited, child, exactly_once=exactly_once)
                raise SystemExit(0)
        for mode, exactly_once in (('CONNECT_SHARED_CLUSTER_ONLY', True), ('CONNECT_SHARED_CLUSTER_AT_LEAST_ONCE_ONLY', False)):
            if os.environ.get(mode) == '1':
                from connect_eos_shared_cluster import exercise
                exercise(root, kafka, work, broker, cluster, spawn, run, exited, child, exactly_once=exactly_once)
                raise SystemExit(0)
        for mode, exactly_once in (('CONNECT_THREE_BROKERS_ONLY', True), ('CONNECT_THREE_BROKERS_AT_LEAST_ONCE_ONLY', False)):
            if os.environ.get(mode) == '1':
                from connect_eos_three_brokers import exercise
                exercise(root, kafka, work, cluster, spawn, run, exited, child, exactly_once=exactly_once)
                raise SystemExit(0)
        if frozen and configured:
            raise SystemExit('Select one ledger case')
        if frozen or configured:
            from connect_eos_ledger_rollover import exercise
            exercise(root, kafka, work, broker, cluster, spawn, run, exited, child, frozen=frozen)
            raise SystemExit(0)
        transfer = os.environ.get('CONNECT_MULTI_TASK_TRANSFER_ONLY') == '1'
        restart = os.environ.get('CONNECT_MULTI_TASK_RESTART_ONLY') == '1'
        if restart and (transfer or os.environ.get('CONNECT_MULTI_TASK_ONLY') == '1'):
            raise SystemExit('Select the two-task restart independently of baseline and transfer')
        if restart or transfer or os.environ.get('CONNECT_MULTI_TASK_ONLY') == '1':
            from connect_eos_multi_task import exercise
            exercise(root, kafka, work, broker, cluster, spawn, run, exited, child, transfer=transfer, restart=restart)
            raise SystemExit(0)
        if os.environ.get('CONNECT_ABORT_ONLY') == '1':
            from connect_eos_abort import exercise
            exercise(root, kafka, work, broker, cluster, spawn, run, exited, child)
            raise SystemExit(0)
        if os.environ.get('CONNECT_REASSIGNMENT_ONLY') == '1':
            from connect_eos_reassignment import exercise
            exercise(root, kafka, work, broker, cluster, spawn, run, exited, child)
            raise SystemExit(0)
        rest = free_port()
        # Identity is verified before the first topic creation or worker write.
        run(['timeout', '-k', '5s', '30s', kafka + '/bin/kafka-topics.sh', '--bootstrap-server', f'127.0.0.1:{broker}', '--create', '--topic', 'synthetic-output', '--partitions', '1', '--replication-factor', '1'])
        run(['timeout', '-k', '5s', '30s', kafka + '/bin/kafka-topics.sh', '--bootstrap-server', f'127.0.0.1:{broker}', '--create', '--topic', 'factory-output', '--partitions', '1', '--replication-factor', '1'])
        run(['timeout', '-k', '5s', '30s', kafka + '/bin/kafka-topics.sh', '--bootstrap-server', f'127.0.0.1:{broker}', '--create', '--topic', 'provider-output', '--partitions', '1', '--replication-factor', '1'])
        for topic in ('cooperative-output', 'overlap-output', 'marker-data', 'marker-control', 'marker-filtered-data', 'marker-filtered-control', 'marker-data-filtered-data', 'marker-data-filtered-control'):
            run(['timeout', '-k', '5s', '30s', kafka + '/bin/kafka-topics.sh', '--bootstrap-server', f'127.0.0.1:{broker}', '--create', '--topic', topic, '--partitions', '1', '--replication-factor', '1'])
        fixed_slot_crash = os.environ.get('CONNECT_FIXED_SLOT_CRASH_ONLY') == '1'
        fixed_slot_only = fixed_slot_crash or os.environ.get('CONNECT_FIXED_SLOT_ONLY') == '1'
        if fixed_slot_only:
            run(['timeout', '-k', '5s', '30s', kafka + '/bin/kafka-topics.sh', '--bootstrap-server', f'127.0.0.1:{broker}', '--create', '--topic', 'fixed-slot-output', '--partitions', '1', '--replication-factor', '1', '--config', 'cleanup.policy=delete'])
        worker_config = os.path.join(work, 'connect.properties')
        os.mkdir(os.path.join(work, 'plugins'))
        os.mkdir(os.path.join(work, 'plugins', 'synthetic'))
        if fixed_slot_only:
            run(['timeout', '-k', '5s', '30s', 'javac', '-cp', kafka + '/libs/*', '-d', os.path.join(work, 'plugins', 'synthetic'), os.path.join(root, 'tests/connect-eos/FixedSlotSource.java')])
        run(['timeout', '-k', '5s', '30s', 'javac', '-cp', kafka + '/libs/*', '-d', os.path.join(work, 'plugins', 'synthetic'), os.path.join(root, 'tests/connect-eos/SyntheticSource.java'), os.path.join(root, 'tests/connect-eos/PolicySource.java')])
        run(['timeout', '-k', '5s', '30s', 'javac', '-cp', kafka + '/libs/*', '-d', os.path.join(work, 'plugins', 'synthetic'), os.path.join(root, 'tests/connect-eos/CooperativeSource.java')])
        run(['timeout', '-k', '5s', '30s', 'javac', '-cp', kafka + '/libs/*', '-d', os.path.join(work, 'plugins', 'synthetic'), os.path.join(root, 'tests/connect-eos/OverlapSource.java')])
        run(['timeout', '-k', '5s', '30s', 'java', '-cp', kafka + '/libs/*:' + os.path.join(work, 'plugins', 'synthetic'), 'fixture.PolicySource'])
        run(['timeout', '-k', '5s', '30s', 'javac', '-cp', kafka + '/libs/*', '-d', os.path.join(work, 'plugins', 'synthetic'), os.path.join(root, 'tests/connect-eos/MarkerSource.java')])
        run(['timeout', '-k', '5s', '30s', 'javac', '-cp', kafka + '/libs/*', '-d', os.path.join(work, 'plugins', 'synthetic'), os.path.join(root, 'tests/connect-eos/DropEmptyMarker.java')])
        run(['timeout', '-k', '5s', '30s', 'javac', '-cp', kafka + '/libs/*', '-d', os.path.join(work, 'plugins', 'synthetic'), os.path.join(root, 'tests/connect-eos/DropParentData.java')])
        run(['timeout', '-k', '5s', '30s', 'javac', '-cp', kafka + '/libs/*', '-d', os.path.join(work, 'plugins', 'synthetic'), os.path.join(root, 'tests/connect-eos/DropOne.java')])
        # Use the separately resolved runtime graph and original Maven artifacts.
        # No SDK client is created; SLF4J remains worker-owned.
        plugin = os.path.join(work, 'plugins', 'factory')
        os.mkdir(plugin)
        classpath = open(os.path.join(root, 'ddbkfcon-connector/target/runtime-classpath.txt')).read()
        jars = fixture_jars(classpath)
        project = os.path.join(root, 'ddbkfcon-connector/target/ddbkfcon-connector-0.1.0-SNAPSHOT.jar')
        if not os.path.isfile(project): raise RuntimeError('Build the project JAR first')
        for path in [project] + list(dict.fromkeys(jars)):
            os.symlink(path, os.path.join(plugin, os.path.basename(path)))
        classes = os.path.join(work, 'factory-classes')
        os.mkdir(classes)
        run(['timeout', '-k', '5s', '30s', 'javac', '-cp', kafka + '/libs/*:' + plugin + '/*', '-d', classes, os.path.join(root, 'tests/connect-eos/FactorySource.java')])
        run(['timeout', '-k', '5s', '30s', 'jar', 'cf', os.path.join(plugin, 'fixture.jar'), '-C', classes, '.'])
        limit = os.path.join(work, 'limit')
        with open(limit, 'w') as f: f.write('5')
        with open(worker_config, 'w') as f:
            f.write(f"""bootstrap.servers=127.0.0.1:{broker}
group.id=connect-probe
config.storage.topic=probe-connect-configs
offset.storage.topic=probe-connect-offsets
status.storage.topic=probe-connect-status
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
offset.flush.interval.ms=1000
listeners=http://127.0.0.1:{rest}
rest.advertised.host.name=127.0.0.1
plugin.path={work}/plugins
config.providers=file
config.providers.file.class=org.apache.kafka.common.config.provider.FileConfigProvider
""")
        rest_client = ConnectRest(rest)
        worker_log = os.path.join(work, 'worker.log')
        with open(worker_log, 'w') as output:
            from connect_eos_env import worker_environment
            worker_env = dict(worker_environment(os.environ), FIXTURE_POLICY_EVENTS=os.path.join(work, 'policy-events'), FIXTURE_TRANSFORM_EVENTS=os.path.join(work, 'transform-events'))
            worker = spawn([kafka + '/bin/connect-distributed.sh', worker_config], stdout=output, stderr=subprocess.STDOUT, env=worker_env)
            ready = False
            for _ in range(120):
                if exited(worker) or exited(child): break
                try:
                    info = rest_client.request('/', timeout=1)
                    if info.get('version') != '3.9.1' or info.get('kafka_cluster_id') != cluster:
                        raise RuntimeError('Unexpected worker version or broker cluster: ' + repr(info))
                    print('WORKER REST:', info)
                    ready = True
                    break
                except (OSError, urllib.error.URLError):
                    time.sleep(1)
            if not ready:
                output.flush()
                print(open(worker_log).read(), file=sys.stderr)
                raise SystemExit('Connect worker did not start')
            request = rest_client.request
            def await_condition(fn, label, seconds=90):
                deadline = time.monotonic() + seconds
                error = None
                while time.monotonic() < deadline:
                    if exited(worker) or exited(child): raise RuntimeError('Worker or broker exited')
                    try:
                        result = fn()
                        if result: return result
                    except (urllib.error.URLError, ValueError, KeyError) as e: error = e
                    time.sleep(.5)
                raise RuntimeError(f'Timeout waiting for {label}: {error}')
            def committed(topic, isolation='read_committed'):
                path = os.path.join(work, topic + '-read.txt')
                with open(path, 'w') as out:
                    run(['timeout', '-k', '5s', '30s', kafka + '/bin/kafka-console-consumer.sh', '--bootstrap-server', f'127.0.0.1:{broker}', '--topic', topic, '--from-beginning', '--timeout-ms', '2000', '--consumer-property', 'isolation.level=' + isolation, '--property', 'print.key=true', '--property', 'key.separator=\t'], stdout=out)
                with open(path) as f:
                    return [(json.loads(k), json.loads(v)) for k, v in (line.rstrip('\n').split('\t', 1) for line in f)]

            if fixed_slot_crash:
                from connect_eos_fixed_slot_crash import exercise

                def replace_worker(after_death):
                    global worker
                    if exited(worker) or exited(child):
                        raise RuntimeError('Worker or broker exited before deliberate crash')
                    original_pid = worker.pid
                    os.killpg(original_pid, signal.SIGKILL)
                    deadline = time.monotonic() + 10
                    while not exited(worker):
                        if time.monotonic() >= deadline:
                            raise RuntimeError('Original worker did not exit after SIGKILL')
                        time.sleep(.1)
                    status = os.waitid(os.P_PID, original_pid, os.WEXITED | os.WNOWAIT)
                    if status is None or status.si_code != os.CLD_KILLED or status.si_status != signal.SIGKILL:
                        raise RuntimeError(f'Unexpected original worker exit: {status}')
                    after_death()
                    worker = spawn([kafka + '/bin/connect-distributed.sh', worker_config],
                                   stdout=output, stderr=subprocess.STDOUT, env=worker_env)

                    def replacement_ready():
                        info = request('/', timeout=2)
                        if info.get('version') != '3.9.1' or info.get('kafka_cluster_id') != cluster:
                            raise RuntimeError(f'Unexpected replacement worker: {info}')
                        return info

                    await_condition(replacement_ready, 'replacement worker REST identity')
                    print(f'CRASH original PID {original_pid} killed; replacement PID {worker.pid}', flush=True)

                exercise(request, await_condition, committed, work, replace_worker)
                raise SystemExit(0)
            if fixed_slot_only:
                from connect_eos_fixed_slot_restart import exercise
                exercise(request, await_condition, committed, work)
                raise SystemExit(0)
            coop = os.path.join(work, 'cooperative-barrier')
            os.mkdir(coop, 0o700)
            try:
                request('/connectors', 'POST', {'name': 'cooperative', 'config': {'connector.class': 'fixture.CooperativeSource', 'tasks.max': '1', 'topic': 'cooperative-output', 'barrier.dir': coop, 'exactly.once.support': 'required'}}, timeout=60)
                await_condition(lambda: os.path.exists(coop + '/first') and os.path.exists(coop + '/poll-' + open(coop + '/first').read()), 'old cooperative poll')
                old_id = open(coop + '/first').read()
                baseline = [(k, v) for k, v in committed('probe-connect-offsets') if k[0] == 'cooperative']
                if baseline != []: raise AssertionError('Nonempty cooperative baseline: ' + repr(baseline))
                baseline_rest = request('/connectors/cooperative/offsets')
                if baseline_rest != {'offsets': []}: raise AssertionError('Nonempty cooperative REST baseline: ' + repr(baseline_rest))
                print('COOPERATIVE exact empty baseline backing and REST:', repr(baseline), repr(baseline_rest), flush=True)
                status = request('/connectors/cooperative/status')
                if [task['id'] for task in status['tasks']] != [0]: raise AssertionError('Unexpected old task identity: ' + repr(status))
                request('/connectors/cooperative/tasks/0/restart', 'POST', timeout=60)
                deadline = time.monotonic() + 35
                while time.monotonic() < deadline and not os.path.exists(coop + '/observed-' + old_id) and not os.path.exists(coop + '/timeout-' + old_id):
                    time.sleep(.1)
                observed = coop + '/observed-' + old_id
                replacement = [x[6:] for x in os.listdir(coop) if x.startswith('start-') and x[6:] != old_id]
                if len(replacement) != 1 or not os.path.exists(observed) or open(observed).read() != replacement[0] or os.path.exists(coop + '/timeout-' + old_id):
                    print('INCONCLUSIVE cooperative: live poll handshake not established:', repr(os.listdir(coop)), flush=True)
                else:
                    status = request('/connectors/cooperative/status')
                    if [task['id'] for task in status['tasks']] != [0]: raise AssertionError('Unexpected replacement task identity: ' + repr(status))
                    print('COOPERATIVE live poll handshake old/replacement:', old_id, replacement[0], 'REST task id 0; stop observed:', os.path.exists(coop + '/stop-' + old_id), flush=True)
                    with open(coop + '/release', 'x') as f: f.write('release after live handshake')
                    await_condition(lambda: os.path.exists(coop + '/released-' + old_id) or os.path.exists(coop + '/timeout-' + old_id), 'old poll outcome', seconds=10)
                    if os.path.exists(coop + '/timeout-' + old_id):
                        print('INCONCLUSIVE cooperative: old poll timed out during release race', flush=True)
                    else:
                        expected_offsets = [(['cooperative', {'shard': 'probe'}], {'seq': 2})]
                        expected_rest = {'offsets': [{'partition': {'shard': 'probe'}, 'offset': {'seq': 2}}]}
                        def exact_cooperative():
                            values = committed('cooperative-output')
                            offsets = [(k, v) for k, v in committed('probe-connect-offsets') if k[0] == 'cooperative']
                            rest_offsets = request('/connectors/cooperative/offsets')
                            print('COOPERATIVE read_committed:', repr(values), 'backing:', repr(offsets), 'REST:', repr(rest_offsets), flush=True)
                            if values not in ([], [('probe', 'replacement')]) or offsets not in ([], expected_offsets):
                                raise AssertionError('Unexpected cooperative output or offsets')
                            return values == [('probe', 'replacement')] and offsets == expected_offsets and rest_offsets == expected_rest
                        await_condition(exact_cooperative, 'exact cooperative output and offsets', seconds=60)
                        # A released marker precedes poll() returning: it is not a
                        # worker-handling acknowledgment. Re-read independently for
                        # a bounded interval, including a complete read after it.
                        window_end = time.monotonic() + 15
                        reads = 0
                        while True:
                            if exited(worker) or exited(child): raise RuntimeError('Worker or broker exited during cooperative observation')
                            if os.path.exists(coop + '/timeout-' + old_id): raise AssertionError('Old cooperative poll timed out')
                            starts = sorted(x[6:] for x in os.listdir(coop) if x.startswith('start-'))
                            if starts != sorted([old_id, replacement[0]]): raise AssertionError('Unexpected cooperative task instances: ' + repr(starts))
                            if not exact_cooperative(): raise AssertionError('Cooperative state changed during observation window')
                            reads += 1
                            if time.monotonic() >= window_end: break
                            time.sleep(.5)
                        print('COOPERATIVE bounded observation: 15 seconds after first exact match,', reads, 'independent read rounds; no terminal old-task handling signal established; later stale output remains possible.', flush=True)
                        raw_logs = open(worker_log, errors='replace').read().splitlines()
                        indexes = [i for i, line in enumerate(raw_logs) if any(t in line.lower() for t in ('producer is closed', 'producerfenced', 'producer has been closed'))]
                        print('COOPERATIVE unattributed producer log excerpts:', repr([raw_logs[i:min(len(raw_logs), i + 8)] for i in indexes]), flush=True)
                        print('COOPERATIVE observation only: producer log is unattributed; no broker fencing established.', flush=True)
            finally:
                # Defer termination signals until the release file is closed.
                previous_mask = signal.pthread_sigmask(signal.SIG_BLOCK, SIGNALS)
                try:
                    with open(coop + '/release', 'a') as f: f.write('cleanup release')
                finally:
                    signal.pthread_sigmask(signal.SIG_SETMASK, previous_mask)
            policy_limit = os.path.join(work, 'policy-limit')
            with open(policy_limit, 'w') as f: f.write('0')
            safe = {'name': 'policy', 'connector.class': 'fixture.PolicySource', 'tasks.max': '1', 'topic': 'synthetic-output', 'limit.file': policy_limit, 'exactly.once.support': 'required'}
            unsafe = [dict(safe, transforms='drop', **{'transforms.drop.type': 'fixture.DropParentData'}), dict(safe, **{'errors.tolerance': 'all'})]
            validate_path = '/connector-plugins/fixture.PolicySource/config/validate'
            valid = request(validate_path, 'PUT', safe, timeout=60)
            if valid['error_count'] != 0: raise AssertionError('safe validation reported errors')
            for cfg in unsafe:
                result = request(validate_path, 'PUT', cfg, timeout=60)
                expected = 'Transforms are forbidden' if 'transforms' in cfg else 'errors.tolerance=all is forbidden'
                if result['error_count'] < 1 or expected not in json.dumps(result): raise AssertionError('unsafe validation did not report policy')
                print('POLICY VALIDATION REJECTED:', result['error_count'])
            for i, cfg in enumerate(unsafe):
                bad_name = f'policy-bad-{i}'
                bad = dict(cfg, name=bad_name)
                expected = 'Transforms are forbidden' if 'transforms' in cfg else 'errors.tolerance=all is forbidden'
                assert_policy_rejection(request, '/connectors', 'POST', {'name': bad_name, 'config': bad}, expected)
            request('/connectors', 'POST', {'name': 'policy', 'config': safe}, timeout=60)
            current = request('/connectors/policy/config', timeout=60)
            assert_safe_baseline(safe, current)
            for cfg in unsafe:
                expected = 'Transforms are forbidden' if 'transforms' in cfg else 'errors.tolerance=all is forbidden'
                for method in ('PUT', 'PATCH'):
                    assert_policy_rejection(request, '/connectors/policy/config', method, cfg, expected, allow_unsupported=(method == 'PATCH'))
                    if request('/connectors/policy/config', timeout=60) != current:
                        raise AssertionError('unsafe update changed config')
            print('POLICY SAFE CONFIG UNCHANGED')
            await_condition(lambda: 'start:policy:empty' in open(worker_env['FIXTURE_POLICY_EVENTS']).read().splitlines(), 'baseline policy start event')
            provider_file = os.path.join(work, 'provider.properties')
            provider_limit = os.path.join(work, 'provider-limit')
            events_file = worker_env['FIXTURE_POLICY_EVENTS']
            transform_file = worker_env['FIXTURE_TRANSFORM_EVENTS']
            with open(provider_file, 'w') as f: f.write('transforms=\n')
            os.chmod(provider_file, 0o600)
            with open(provider_limit, 'w') as f: f.write('0')
            provider_config = {'name': 'provider-policy', 'connector.class': 'fixture.PolicySource', 'tasks.max': '1', 'topic': 'provider-output', 'limit.file': provider_limit, 'events.file': events_file, 'exactly.once.support': 'required', 'config.action.reload': 'none', 'transforms': '${file:' + provider_file + ':transforms}', 'transforms.drop.type': 'fixture.DropOne'}
            prior_events = open(events_file).read().splitlines()
            result = request(validate_path, 'PUT', provider_config, timeout=60)
            if result['error_count'] != 0: raise AssertionError('Provider initial validation failed: ' + repr(result))
            request('/connectors', 'POST', {'name': 'provider-policy', 'config': provider_config}, timeout=60)
            def provider_running():
                status = request('/connectors/provider-policy/status')
                return status['connector']['state'] == 'RUNNING' and len(status['tasks']) == 1 and status['tasks'][0]['state'] == 'RUNNING'
            await_condition(provider_running, 'provider task running')
            def provider_offset(n):
                offsets = request('/connectors/provider-policy/offsets')['offsets']
                return any(x.get('partition') == {'source': 'synthetic'} and x.get('offset') == {'seq': n} for x in offsets)
            with open(provider_limit, 'w') as f: f.write('1')
            await_condition(lambda: provider_offset(0), 'provider first offset')
            baseline_config = request('/connectors/provider-policy/config')
            if baseline_config != provider_config: raise AssertionError('provider saved config mismatch: ' + repr(baseline_config))
            before_tasks = request('/connectors/provider-policy/tasks')
            before_events = open(events_file).read().splitlines()
            provider_events = before_events[len(prior_events):]
            if not before_events[:len(prior_events)] == prior_events or provider_events.count('validate:provider-policy:empty') < 2 or [x for x in provider_events if x.startswith('start:')] != ['start:provider-policy:empty']:
                raise AssertionError('unexpected baseline policy events: ' + repr(provider_events))
            before_starts = open(provider_limit + '.starts').read().splitlines()
            if before_starts != ['0']: raise AssertionError('unexpected task starts: ' + repr(before_starts))
            before_start_events = open(provider_limit + '.start-events').read().splitlines()
            if len(before_start_events) != 1: raise AssertionError('unexpected baseline task identities: ' + repr(before_start_events))
            with open(provider_file, 'w') as f: f.write('transforms=drop\n')
            request('/connectors/provider-policy/tasks/0/restart', 'POST', timeout=60)
            def provider_restarted():
                lines = open(provider_limit + '.starts').read().splitlines()
                return lines if len(lines) >= 2 else False
            starts = await_condition(provider_restarted, 'provider task restart')
            if starts != ['0', '1']: raise AssertionError('unexpected provider restarts: ' + repr(starts))
            await_condition(provider_running, 'provider restarted task running')
            with open(provider_limit, 'w') as f: f.write('3')
            await_condition(lambda: provider_offset(2), 'provider final offset')
            after_config = request('/connectors/provider-policy/config')
            after_tasks = request('/connectors/provider-policy/tasks')
            after_events = open(events_file).read().splitlines()
            if after_config != baseline_config: raise AssertionError('provider saved config changed')
            if after_tasks != before_tasks: raise AssertionError('provider task REST config changed')
            if after_events != before_events: raise AssertionError('policy was re-invoked: ' + repr(after_events))
            provider_output = os.path.join(work, 'provider-output.txt')
            with open(provider_output, 'w') as out:
                run(['timeout', '-k', '5s', '30s', kafka + '/bin/kafka-console-consumer.sh', '--bootstrap-server', f'127.0.0.1:{broker}', '--topic', 'provider-output', '--from-beginning', '--timeout-ms', '3000', '--consumer-property', 'isolation.level=read_committed'], stdout=out)
            values = [json.loads(line) for line in open(provider_output)]
            emits = open(provider_limit + '.emits').read().splitlines()
            final_starts = open(provider_limit + '.starts').read().splitlines()
            start_events = open(provider_limit + '.start-events').read().splitlines()
            final_events = open(events_file).read().splitlines()
            transforms = open(transform_file).read().splitlines()
            if final_events != before_events: raise AssertionError('late policy invocation: ' + repr(final_events))
            if start_events[:1] != before_start_events: raise AssertionError('baseline task identity changed: ' + repr(start_events))
            polls = assert_restart_attempts(start_events, emits, transforms)
            print('PROVIDER task start events:', start_events, 'poll attempts:', emits, 'transform decisions:', transforms, 'final policy events:', final_events, flush=True)
            print('PROVIDER observed saved config:', repr(after_config), 'task configs before/after:', repr(before_tasks), repr(after_tasks), 'policy events before/after:', repr(before_events), repr(after_events), 'task starts:', repr(starts), 'task emitted:', repr(emits), 'output:', repr(values), flush=True)
            if final_starts != starts: raise AssertionError('additional task starts: ' + repr(final_starts))
            if values != [0, 2]: raise AssertionError('provider behavior differs from observed 3.9.1 counterexample: ' + repr(values))
            print('COUNTEREXAMPLE: task-only restart activated changed provider transform without policy recheck', flush=True)
            request('/connectors', 'POST', {'name': 'synthetic', 'config': {'connector.class': 'fixture.SyntheticSource', 'tasks.max': '1', 'topic': 'synthetic-output', 'limit.file': limit, 'exactly.once.support': 'required'}}, timeout=60)
            def offset_is(n):
                offsets = request('/connectors/synthetic/offsets')['offsets']
                return any(x.get('partition') == {'source':'synthetic'} and x.get('offset', {}).get('seq') == n for x in offsets)
            def running():
                status = request('/connectors/synthetic/status')
                return status['connector']['state'] == 'RUNNING' and len(status['tasks']) == 1 and status['tasks'][0]['state'] == 'RUNNING'
            await_condition(running, 'running task')
            await_condition(lambda: offset_is(4), 'first committed source offset')
            request('/connectors/synthetic/tasks/0/restart', 'POST', timeout=60)
            def restarted():
                try: lines = open(limit + '.starts').read().splitlines()
                except FileNotFoundError: return False
                return lines if len(lines) >= 2 else False
            starts = await_condition(restarted, 'task restart')
            if starts != ['0', '5']: raise AssertionError('Unexpected task start offsets: ' + repr(starts))
            await_condition(running, 'restarted task running')
            with open(limit + '.new', 'w') as f: f.write('10')
            os.replace(limit + '.new', limit)
            await_condition(lambda: offset_is(9), 'second committed source offset')
            await_condition(running, 'task remains running')
            # Console consumer uses read_committed; capture all ten expected values.
            consumer = os.path.join(work, 'consumer.txt')
            with open(consumer, 'w') as out:
                run(['timeout', '-k', '5s', '45s', kafka + '/bin/kafka-console-consumer.sh', '--bootstrap-server', f'127.0.0.1:{broker}', '--topic', 'synthetic-output', '--from-beginning', '--max-messages', '10', '--consumer-property', 'isolation.level=read_committed'], stdout=out)
            values = [json.loads(line) for line in open(consumer)]
            if values != list(range(10)): raise AssertionError('Unexpected committed sequence: ' + repr(values))
            # Check there are no duplicate trailing records after the ten expected values.
            # A bounded second read observes through the current high watermark.
            check = os.path.join(work, 'all.txt')
            with open(check, 'w') as out:
                run(['timeout', '-k', '5s', '30s', kafka + '/bin/kafka-console-consumer.sh', '--bootstrap-server', f'127.0.0.1:{broker}', '--topic', 'synthetic-output', '--from-beginning', '--timeout-ms', '3000', '--consumer-property', 'isolation.level=read_committed'], stdout=out)
            all_values = [json.loads(line) for line in open(check)]
            if all_values != list(range(10)): raise AssertionError('Duplicate or missing committed records: ' + repr(all_values))
            print('PASS: independent synthetic source restart.')
            factory_limit = os.path.join(work, 'factory-limit')
            with open(factory_limit, 'w') as f: f.write('5')
            request('/connectors', 'POST', {'name': 'factory', 'config': {'connector.class': 'fixture.FactorySource', 'tasks.max': '1', 'topic': 'factory-output', 'limit.file': factory_limit, 'exactly.once.support': 'required'}}, timeout=60)
            arn = 'arn:aws:dynamodb:us-east-1:123456789012:table/t/stream/2026-01-01T00:00:00.000'
            partition = {'partition': '1.' + base64.urlsafe_b64encode(arn.encode('utf-8')).decode('ascii').rstrip('=') + '.' + base64.urlsafe_b64encode(b'shard-1').decode('ascii').rstrip('=')}
            expected_key = json.dumps(['factory', partition], separators=(',', ':'), ensure_ascii=False).encode('utf-8')
            def factory_offset(n):
                path = os.path.join(work, 'offset-observation.txt')
                with open(path, 'w') as out:
                    run(['timeout', '-k', '5s', '30s', kafka + '/bin/kafka-console-consumer.sh', '--bootstrap-server', f'127.0.0.1:{broker}', '--topic', 'probe-connect-offsets', '--from-beginning', '--timeout-ms', '2000', '--consumer-property', 'isolation.level=read_committed', '--property', 'print.key=true', '--property', 'key.separator=\t'], stdout=out)
                entries = []
                with open(path, 'rb') as observed:
                    for line in observed:
                        k, v = line.rstrip(b'\n').split(b'\t', 1)
                        key = json.loads(k)
                        if key[0] == 'factory':
                            print('Factory offset topic raw key:', repr(k), 'raw value:', repr(v), flush=True)
                            if k != expected_key:
                                raise AssertionError('Non-canonical factory offset key bytes: ' + repr(k))
                            entries.append(json.loads(v))
                return bool(entries) and entries[-1] == {'version':'1', 'sequence_number':str(n)}
            def check_rest(n):
                offset = await_factory_offset(request, partition, n)
                print('Factory REST observed:', repr(offset), flush=True)
            await_condition(lambda: factory_offset(4), 'factory first exact committed offset')
            check_rest(4)
            request('/connectors/factory/tasks/0/restart', 'POST', timeout=60)
            def factory_restarted():
                try: lines = open(factory_limit + '.starts').read().splitlines()
                except FileNotFoundError: return False
                return lines if len(lines) >= 2 else False
            starts = await_condition(factory_restarted, 'factory task restart')
            if starts != ['0', '5']: raise AssertionError('Unexpected factory starts: ' + repr(starts))
            if not factory_offset(4): raise AssertionError('Offset changed after first restart')
            with open(factory_limit + '.new', 'w') as f: f.write('10')
            os.replace(factory_limit + '.new', factory_limit)
            await_condition(lambda: factory_offset(9), 'factory second exact offset')
            check_rest(9)
            request('/connectors/factory/tasks/0/restart', 'POST', timeout=60)
            await_condition(lambda: len(open(factory_limit + '.starts').read().splitlines()) >= 3, 'factory second task restart')
            starts = open(factory_limit + '.starts').read().splitlines()
            if starts != ['0', '5', '10']: raise AssertionError('Unexpected factory starts: ' + repr(starts))
            if not factory_offset(9): raise AssertionError('Offset changed after second restart')
            with open(os.path.join(work, 'factory-output.txt'), 'w') as out:
                run(['timeout', '-k', '5s', '30s', kafka + '/bin/kafka-console-consumer.sh', '--bootstrap-server', f'127.0.0.1:{broker}', '--topic', 'factory-output', '--from-beginning', '--timeout-ms', '3000', '--consumer-property', 'isolation.level=read_committed', '--property', 'print.key=true', '--property', 'key.separator=\t'], stdout=out)
            actual = []
            for line in open(os.path.join(work, 'factory-output.txt')):
                k, v = line.rstrip('\n').split('\t', 1)
                actual.append((json.loads(k), json.loads(v)))
            expected = []
            for i in range(10):
                seq = str(i)
                key = {'version':1, 'stream_id':arn, 'keys':{'pk':{'type':'S','data':'key-'+seq}}}
                value = {'version':1, 'op':'c', 'before':None, 'after':{'n':{'type':'N','data':'1.00'}}, 'source':{'stream_id':arn, 'event_id':'id-'+seq, 'event_type':'INSERT', 'event_version':'1.1', 'event_source':'aws:dynamodb', 'region':'us-east-1', 'creation_time':'2026-01-01T00:00:00Z', 'sequence_number':seq, 'size_bytes':42, 'stream_view_type':'NEW_IMAGE', 'identity':None}}
                expected.append((key, value))
            if actual != expected: raise AssertionError('Factory output mismatch: ' + repr(actual))
            print('PASS: factory worker read_committed exact JSON keys and envelopes, exact partition/offset 4 and 9; restart resumed at 5; no duplicates.')

            starts_file = os.path.join(work, 'marker-starts')
            request('/connectors', 'POST', {'name': 'marker', 'config': {'connector.class': 'fixture.MarkerSource', 'tasks.max': '1', 'data.topic': 'marker-data', 'control.topic': 'marker-control', 'starts.file': starts_file, 'exactly.once.support': 'required'}}, timeout=60)
            expected_parents = {'empty': {'kind': 'complete', 'last': 'none'}, 'full': {'kind': 'complete', 'last': '1'}}
            def marker_rest():
                entries = request('/connectors/marker/offsets')['offsets']
                actual = {e['partition']['shard']: e.get('offset') for e in entries}
                return all(actual.get(k) == v for k, v in expected_parents.items())
            await_condition(marker_rest, 'non-null exact marker REST offsets')
            barrier = os.path.join(work, 'overlap-barrier')
            os.mkdir(barrier)
            request('/connectors', 'POST', {'name': 'overlap', 'config': {'connector.class': 'fixture.OverlapSource', 'tasks.max': '2', 'topic': 'overlap-output', 'barrier.dir': barrier, 'exactly.once.support': 'required'}}, timeout=60)
            def overlap_running():
                status = request('/connectors/overlap/status')
                return status if status['connector']['state'] == 'RUNNING' and len(status['tasks']) == 2 and {t['id'] for t in status['tasks']} == {0, 1} and all(t['state'] == 'RUNNING' for t in status['tasks']) else False
            status = await_condition(overlap_running, 'two overlap tasks')
            configs = request('/connectors/overlap/tasks')
            if {(t['id']['task'], t['config']['fixture.task']) for t in configs} != {(0, '0'), (1, '1')} or len(configs) != 2:
                raise AssertionError('Unexpected overlap task mapping: ' + repr(configs))
            await_condition(lambda: all(os.path.exists(os.path.join(barrier, 'arrived-' + i)) for i in ('0', '1')), 'overlap barrier')
            if [open(os.path.join(barrier, 'arrived-' + i)).read() for i in ('0', '1')] != ['{shard=same}'] * 2:
                raise AssertionError('Different fixture partitions')
            await_condition(lambda: any(e.get('partition') == {'shard': 'same'} and e.get('offset') == {'seq': 0} for e in request('/connectors/overlap/offsets')['offsets']), 'overlap offset')
            def overlap_values():
                observed = committed('overlap-output')
                return observed if len(observed) >= 2 else False
            values = await_condition(overlap_values, 'two committed overlap records', seconds=60)
            offsets = [(k, v) for k, v in committed('probe-connect-offsets') if k[0] == 'overlap']
            rest_offsets = request('/connectors/overlap/offsets')
            status = await_condition(overlap_running, 'overlap tasks still running')
            log_lines = [line for line in open(worker_log, errors='replace') if 'overlap' in line.lower() and any(x in line.lower() for x in ('restart', 'fenc', 'transaction', 'started'))]
            print('OVERLAP status:', repr(status), 'task configs:', repr(configs), 'REST offsets:', repr(rest_offsets), 'backing:', repr(offsets), 'read_committed:', repr(values), 'worker restart/fencing logs:', repr(log_lines), flush=True)
            if sorted(values) != [('same', 'task-0-seq-0'), ('same', 'task-1-seq-0')]:
                raise AssertionError('Overlap observed different committed output: ' + repr(values))
            assert_overlap_evidence(offsets, log_lines)
            if set(os.listdir(barrier)) != {'start-0', 'start-1', 'arrived-0', 'arrived-1'} or open(barrier + '/start-0').read() == open(barrier + '/start-1').read():
                raise AssertionError('Unexpected overlap task instances')
            print('PASS: distinct task IDs co-visible on the same synthetic shard; not a general fencing guarantee.', flush=True)
            offsets = committed('probe-connect-offsets')
            marker_offsets = [(key, val) for key, val in offsets if key[0] == 'marker']
            for shard, value in expected_parents.items():
                versions = [v for k, v in marker_offsets if k == ['marker', {'shard': shard}]]
                if not versions or versions[-1] != value: raise AssertionError('Marker backing offset mismatch: ' + repr(marker_offsets))
            if committed('marker-control') != [('empty', 'empty-complete'), ('full', 'full-complete')]: raise AssertionError('Control marker mismatch')
            if committed('marker-data') != [('full', 'full-0'), ('full', 'full-1')]: raise AssertionError('Parent data mismatch or premature child')
            request('/connectors/marker/tasks/0/restart', 'POST', timeout=60)
            def marker_restarted():
                try: lines = open(starts_file).read().splitlines()
                except FileNotFoundError: return False
                return lines if len(lines) >= 2 else False
            starts = await_condition(marker_restarted, 'marker task restart')
            if starts != ['not-ready', 'ready']: raise AssertionError('Unexpected marker starts: ' + repr(starts))
            def child_rest():
                entries = request('/connectors/marker/offsets')['offsets']
                return any(e.get('partition') == {'shard': 'child'} and e.get('offset') == {'kind': 'child', 'last': '0'} for e in entries)
            await_condition(child_rest, 'child committed offset')
            if committed('marker-data') != [('full', 'full-0'), ('full', 'full-1'), ('child', 'child-0')]: raise AssertionError('Restarted marker data mismatch')
            if committed('marker-control') != [('empty', 'empty-complete'), ('full', 'full-complete')]: raise AssertionError('Restart duplicated markers')
            print('PASS: synthetic empty and nonempty completion markers, exact committed offsets, and restart reader-gated child; co-visible, not proof of atomicity.')

            data_starts = os.path.join(work, 'data-filtered-starts')
            data_name = 'marker-data-filtered'
            request('/connectors', 'POST', {'name': data_name, 'config': {'connector.class': 'fixture.MarkerSource', 'tasks.max': '1', 'data.topic': 'marker-data-filtered-data', 'control.topic': 'marker-data-filtered-control', 'starts.file': data_starts, 'exactly.once.support': 'required', 'transforms': 'drop', 'transforms.drop.type': 'fixture.DropParentData'}}, timeout=60)
            def data_offsets():
                entries = committed('probe-connect-offsets')
                return backing_latest(entries, data_name)
            await_condition(lambda: data_offsets() == expected_parents, 'data-filtered parent backing offsets', seconds=60)
            await_condition(lambda: rest_map(request('/connectors/' + data_name + '/offsets')) == expected_parents, 'data-filtered parent REST offsets', seconds=60)
            before = data_offsets()
            control = [('empty', 'empty-complete'), ('full', 'full-complete')]
            parent_data = [('full', 'full-1')]
            if before != expected_parents or committed('marker-data-filtered-control') != control or committed('marker-data-filtered-data') != parent_data:
                raise AssertionError('Unexpected data-filtered pre-restart state: ' + repr(before))
            print('DATA FILTER counterexample before restart:', repr(before), 'control:', repr(control), 'data:', repr(parent_data), flush=True)
            request('/connectors/' + data_name + '/tasks/0/restart', 'POST', timeout=60)
            def data_restarted():
                try: lines = open(data_starts).read().splitlines()
                except FileNotFoundError: return False
                return lines if len(lines) >= 2 else False
            starts = await_condition(data_restarted, 'data-filtered restart')
            if starts != ['not-ready', 'ready']: raise AssertionError('Unexpected data-filtered starts: ' + repr(starts))
            after_expected = {**expected_parents, 'child': {'kind': 'child', 'last': '0'}}
            await_condition(lambda: data_offsets() == after_expected, 'data-filtered child backing offset', seconds=60)
            await_condition(lambda: rest_map(request('/connectors/' + data_name + '/offsets')) == after_expected, 'data-filtered child REST offset', seconds=60)
            after = data_offsets()
            after_data = committed('marker-data-filtered-data')
            after_control = committed('marker-data-filtered-control')
            if after != after_expected or after_data != parent_data + [('child', 'child-0')] or after_control != control:
                raise AssertionError('Unexpected data-filtered post-restart state: ' + repr((after, after_data, after_control)))
            print('PASS COUNTEREXAMPLE: filtered full-0, markers passed, child admitted; after:', repr(after), 'control:', repr(after_control), 'data:', repr(after_data), flush=True)

            filtered_starts = os.path.join(work, 'filtered-starts')
            request('/connectors', 'POST', {'name': 'marker-filtered', 'config': {'connector.class': 'fixture.MarkerSource', 'tasks.max': '1', 'data.topic': 'marker-filtered-data', 'control.topic': 'marker-filtered-control', 'starts.file': filtered_starts, 'exactly.once.support': 'required', 'transforms': 'drop', 'transforms.drop.type': 'fixture.DropEmptyMarker'}}, timeout=60)
            expected_filtered = {'full': expected_parents['full']}
            def filtered_backing_ready():
                latest = backing_latest(committed('probe-connect-offsets'))
                if 'empty' in latest:
                    raise AssertionError('COUNTEREXAMPLE: filtered empty completion is durable before restart: ' + repr(latest))
                if set(latest) - {'full'} or ('full' in latest and latest['full'] != expected_filtered['full']):
                    raise AssertionError('Unexpected filtered backing offsets before restart: ' + repr(latest))
                return latest if latest == expected_filtered else False
            filtered_backing = await_condition(filtered_backing_ready, 'filtered backing full completion', seconds=45)
            def filtered_rest_ready():
                actual = rest_map(request('/connectors/marker-filtered/offsets'))
                if set(actual) - {'full'} or ('full' in actual and actual['full'] not in (None, expected_filtered['full'])):
                    raise AssertionError('Unexpected filtered REST offsets before restart: ' + repr(actual))
                return actual if actual == filtered_backing else False
            filtered_rest = await_condition(filtered_rest_ready, 'exact filtered REST offsets', seconds=45)
            # Re-read after REST convergence: backing topic is authoritative.
            latest_before_restart = backing_latest(committed('probe-connect-offsets'))
            if 'empty' in latest_before_restart:
                raise AssertionError('COUNTEREXAMPLE: filtered empty completion became durable before restart: ' + repr(latest_before_restart))
            if latest_before_restart != expected_filtered:
                raise AssertionError('Filtered backing offsets changed before restart: ' + repr(latest_before_restart))
            print('FILTERED exact backing and REST offsets before restart:', repr(filtered_backing), repr(filtered_rest), flush=True)
            before_control = committed('marker-filtered-control')
            before_data = committed('marker-filtered-data')
            print('FILTERED control before restart:', repr(before_control), 'data:', repr(before_data), flush=True)
            if before_control != [('full', 'full-complete')] or before_data != [('full', 'full-0'), ('full', 'full-1')]: raise AssertionError('Unexpected filtered initial output')
            request('/connectors/marker-filtered/tasks/0/restart', 'POST', timeout=60)
            def filtered_restarted():
                try: lines = open(filtered_starts).read().splitlines()
                except FileNotFoundError: return False
                return lines if len(lines) >= 2 else False
            starts = await_condition(filtered_restarted, 'filtered task restart')
            print('FILTERED starts:', repr(starts), flush=True)
            if starts == ['not-ready', 'ready']:
                await_condition(lambda: any(e.get('partition') == {'shard': 'child'} and e.get('offset') == {'kind': 'child', 'last': '0'} for e in request('/connectors/marker-filtered/offsets')['offsets']), 'filtered child committed')
            else:
                time.sleep(5)
            after_control = committed('marker-filtered-control')
            after_data = committed('marker-filtered-data')
            after_offsets = [(key, val) for key, val in committed('probe-connect-offsets') if key[0] == 'marker-filtered']
            print('FILTERED control after restart:', repr(after_control), 'data:', repr(after_data), 'backing:', repr(after_offsets), flush=True)
            if after_control != [('full', 'full-complete')]: raise AssertionError('Filtered control output changed')
            if starts == ['not-ready', 'ready'] and after_data == [('full', 'full-0'), ('full', 'full-1'), ('child', 'child-0')]:
                latest = backing_latest(after_offsets)
                if latest != {**expected_parents, 'child': {'kind': 'child', 'last': '0'}}:
                    raise AssertionError('Counterexample offsets not durable: ' + repr(after_offsets))
                raise AssertionError('COUNTEREXAMPLE: child admitted although empty completion marker was filtered; backing=' + repr(latest))
            elif starts == ['not-ready', 'not-ready'] and after_data == before_data:
                latest = backing_latest(after_offsets)
                if latest != expected_filtered:
                    raise AssertionError('Unexpected durable filtered offsets: ' + repr(after_offsets))
                print('PASS: no child admitted during bounded observation after filtered marker.', flush=True)
            else: raise AssertionError('Unexpected filtered restart outcome')

except BaseException as error:
    if not (isinstance(error, SystemExit) and error.code == 0) and work and os.path.exists(os.path.join(work, 'worker.log')):
        print(open(os.path.join(work, 'worker.log')).read()[-30000:], file=sys.stderr)
    raise
finally:
    reaped = stop_all()
    if work is not None and reaped:
        shutil.rmtree(work)
    elif work is not None:
        print(f'Leaving temporary data at {work}: a child was not reaped', file=sys.stderr)
