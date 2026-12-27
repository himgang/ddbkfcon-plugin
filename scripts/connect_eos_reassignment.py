"""Two-worker ordinary reassignment, invoked only by the guarded broker supervisor."""
import json
import os
import signal
import socket
import subprocess
import time
import urllib.error
import uuid
from connect_eos_rest import ConnectRest
from connect_eos_env import worker_environment


def exercise(root, kafka, work, broker, cluster, spawn, run, exited, broker_process):
    def command(*args, **kw):
        return run(['timeout', '-k', '5s', '45s', *args], **kw)
    def port():
        with socket.socket() as s:
            s.bind(('127.0.0.1', 0))
            return s.getsockname()[1]
    ports = [port(), port()]
    while ports[1] == ports[0]: ports[1] = port()
    plugins = os.path.join(work, 'plugins', 'synthetic')
    os.makedirs(plugins)
    command('javac', '-cp', kafka + '/libs/*', '-d', plugins, root + '/tests/connect-eos/ReassignmentSource.java')
    command(kafka + '/bin/kafka-topics.sh', '--bootstrap-server', f'127.0.0.1:{broker}', '--create', '--topic', 'reassignment-output', '--partitions', '1', '--replication-factor', '1')
    limit = work + '/limit'
    def set_limit(value):
        temporary = limit + '.new'
        with open(temporary, 'w') as out:
            out.write(str(value))
        os.replace(temporary, limit)
    set_limit(0)
    workers, clients = {}, {}
    for name, p in zip(('worker_a', 'worker_b'), ports):
        config = work + '/' + name + '.properties'
        open(config, 'w').write(f'''bootstrap.servers=127.0.0.1:{broker}
group.id=reassignment-group
config.storage.topic=reassignment-configs
offset.storage.topic=reassignment-offsets
status.storage.topic=reassignment-status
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
scheduled.rebalance.max.delay.ms=5000
listeners=http://127.0.0.1:{p}
rest.advertised.host.name=127.0.0.1
plugin.path={work}/plugins
''')
        log = open(work + '/' + name + '.log', 'w')
        workers[name] = spawn([kafka + '/bin/connect-distributed.sh', config], stdout=log, stderr=subprocess.STDOUT, env=dict(worker_environment(os.environ), FIXTURE_WORKER=name))
        log.close()
        clients[name] = ConnectRest(p)
    def await_get(fn, label, seconds=100):
        end = time.monotonic() + seconds
        last = None
        while time.monotonic() < end:
            if exited(broker_process): raise RuntimeError('broker exited')
            try:
                last = fn()
                if last: return last
            except (urllib.error.URLError, OSError, ValueError, KeyError) as e:
                last = repr(e)
            time.sleep(.5)
        raise AssertionError(f'timeout waiting for {label}: {last!r}')
    try:
        for name in workers:
            def ready(name=name):
                if exited(workers[name]): raise RuntimeError(name + ' exited')
                info = clients[name].request('/', timeout=2)
                if info.get('version') != '3.9.1' or info.get('kafka_cluster_id') != cluster: raise AssertionError(info)
                return info
            print(name, 'REST', await_get(ready, name), flush=True)
        clients['worker_a'].request('/connectors', 'POST', {'name': 'reassignment', 'config': {'connector.class': 'fixture.ReassignmentSource', 'tasks.max': '1', 'topic': 'reassignment-output', 'limit.file': limit, 'exactly.once.support': 'required'}}, timeout=60)
        def starts():
            try: return open(limit + '.owners').read().splitlines()
            except FileNotFoundError: return []
        def status(client):
            x = client.request('/connectors/reassignment/status', timeout=3)
            tasks = x.get('tasks', [])
            if len(tasks) != 1 or tasks[0].get('id') != 0 or tasks[0].get('state') != 'RUNNING': return None
            return tasks[0]['worker_id']
        def stable_initial():
            entries = starts()
            if len(entries) > 1: raise AssertionError(('extra initial starts', entries))
            owner = status(clients['worker_a'])
            if not owner or len(entries) != 1: return None
            name, instance, position = entries[0].split(':')
            if name not in workers or position != '0' or owner != f'127.0.0.1:{ports[list(workers).index(name)]}': return None
            return name, instance, owner
        owner, first_id, first_rest = await_get(stable_initial, 'initial task and correlated start')
        other = 'worker_b' if owner == 'worker_a' else 'worker_a'
        print('INITIAL', owner, first_id, first_rest, flush=True)
        set_limit(5)
        def exact_offset(client, seq):
            response = client.request('/connectors/reassignment/offsets', timeout=3)
            return response if response == {'offsets': [{'partition': {'source': 'synthetic'}, 'offset': {'seq': seq}}]} else None
        print('OFFSET 4 REST', await_get(lambda: exact_offset(clients[owner], 4), 'offset 4'), flush=True)
        def committed(topic):
            path = work + '/read-' + topic
            with open(path, 'w') as out:
                command(kafka + '/bin/kafka-console-consumer.sh', '--bootstrap-server', f'127.0.0.1:{broker}', '--topic', topic, '--from-beginning', '--timeout-ms', '3000', '--consumer-property', 'isolation.level=read_committed', '--property', 'print.key=true', '--property', 'key.separator=\t', stdout=out)
            return [line.rstrip('\n').split('\t', 1) for line in open(path)]
        def check_backing(seq):
            rows = committed('reassignment-offsets')
            wanted = [(k, v) for k, v in rows if json.loads(k)[0] == 'reassignment']
            if not wanted or any(k != '["reassignment",{"source":"synthetic"}]' for k, _ in wanted) or json.loads(wanted[-1][1]) != {'seq': seq}:
                raise AssertionError(('backing offset', seq, wanted))
            print('RAW BACKING', seq, wanted, flush=True)
        check_backing(4)
        process = workers[owner]
        if exited(process): raise AssertionError('owner already exited')
        os.killpg(process.pid, signal.SIGTERM)
        deadline = time.monotonic() + 30
        while not exited(process) and time.monotonic() < deadline: time.sleep(.2)
        if not exited(process):
            os.killpg(process.pid, signal.SIGKILL)
            deadline = time.monotonic() + 5
            while not exited(process) and time.monotonic() < deadline: time.sleep(.2)
        if not exited(process): raise AssertionError('owner failed to stop')
        # Do not reap the tracked leader: supervisor owns its process group until cleanup.
        def moved():
            if exited(workers[other]): raise RuntimeError('surviving worker exited')
            entries = starts()
            if len(entries) > 2: raise AssertionError(('extra task starts', entries))
            worker_id = status(clients[other])
            target = f'127.0.0.1:{ports[list(workers).index(other)]}'
            if len(entries) != 2 or worker_id != target: return None
            name, instance, position = entries[1].split(':')
            if name != other or instance == first_id or position != '5': raise AssertionError(('bad replacement start', entries))
            return name, instance, worker_id
        replacement = await_get(moved, 'actual reassignment')
        print('MOVED', replacement, 'starts', starts(), flush=True)
        print('OFFSET 4 AFTER MOVE', await_get(lambda: exact_offset(clients[other], 4), 'moved offset 4'), flush=True)
        set_limit(10)
        print('OFFSET 9 REST', await_get(lambda: exact_offset(clients[other], 9), 'offset 9'), flush=True)
        check_backing(9)
        rows = committed('reassignment-output')
        values = [(json.loads(k), json.loads(v)) for k, v in rows]
        if values != [(str(n), n) for n in range(10)]: raise AssertionError(('unexpected output', values))
        expected = [f'{owner}:{first_id}:0', f'{other}:{replacement[1]}:5']
        for identity in (first_id, replacement[1]):
            if str(uuid.UUID(identity)) != identity: raise AssertionError('invalid task UUID')
        if first_id == replacement[1] or starts() != expected:
            raise AssertionError(('final task starts mismatch', starts(), expected))
        if exited(workers[other]) or status(clients[other]) != replacement[2]:
            raise AssertionError('final task owner is not the surviving worker')
        if starts() != expected: raise AssertionError(('task restarted during final status check', starts()))
        print('FINAL IDENTITIES', expected, 'owner', replacement[2], flush=True)
        print('PASS reassignment read_committed', values, flush=True)
    except BaseException:
        print('Worker logs withheld; diagnostics may contain sensitive configuration.', flush=True)
        raise
