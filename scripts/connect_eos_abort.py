"""Opt-in connector abort probe, called only by the guarded supervisor."""
import json
import os
import socket
import signal
import uuid
import time
import urllib.error
from connect_eos_env import worker_environment
from connect_eos_rest import ConnectRest


def exercise(root, kafka, work, broker, cluster, spawn, run, exited, broker_process):
    def command(*args, **kwargs):
        return run(['timeout', '-k', '5s', '45s', *args], **kwargs)
    def await_value(fn, label, seconds=100):
        deadline = time.monotonic() + seconds
        last = None
        while time.monotonic() < deadline:
            if exited(broker_process) or exited(worker): raise RuntimeError('broker or worker exited')
            try:
                last = fn()
                if last: return last
            except (urllib.error.URLError, OSError) as exc:
                last = repr(exc)
            time.sleep(.5)
        raise AssertionError(f'timed out: {label}: {last!r}')
    plugins = work + '/plugins/synthetic'
    os.makedirs(plugins)
    command('javac', '-cp', kafka + '/libs/*', '-d', plugins, root + '/tests/connect-eos/AbortSource.java')
    command(kafka + '/bin/kafka-topics.sh', '--bootstrap-server', f'127.0.0.1:{broker}', '--create', '--topic', 'abort-output', '--partitions', '1', '--replication-factor', '1', '--config', 'cleanup.policy=delete')
    with socket.socket() as s:
        s.bind(('127.0.0.1', 0)); port = s.getsockname()[1]
    config = work + '/abort-worker.properties'
    with open(config, 'w') as out:
        out.write(f'''bootstrap.servers=127.0.0.1:{broker}
group.id=abort-group
config.storage.topic=abort-configs
offset.storage.topic=abort-offsets
status.storage.topic=abort-status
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
listeners=http://127.0.0.1:{port}
rest.advertised.host.name=127.0.0.1
plugin.path={work}/plugins
''')
    with open(work + '/abort-worker.log', 'w') as log:
        worker = spawn([kafka + '/bin/connect-distributed.sh', config], stdout=log, stderr=log, env=worker_environment(os.environ))
    client = ConnectRest(port)
    def ready():
        info = client.request('/', timeout=2)
        if info.get('version') != '3.9.1' or info.get('kafka_cluster_id') != cluster: raise AssertionError(info)
        return info
    print('WORKER', await_value(ready, 'worker'), flush=True)
    events = work + '/abort-events'
    try:
        client.request('/connectors', 'POST', {'name': 'abort-probe', 'config': {'connector.class': 'fixture.AbortSource', 'tasks.max': '1', 'topic': 'abort-output', 'events': events, 'exactly.once.support': 'required', 'transaction.boundary': 'connector'}}, timeout=60)
        expected = {'aborted': {'completion': 'aborted'}, 'control': {'completion': 'control'}}
        def offsets():
            response = client.request('/connectors/abort-probe/offsets', timeout=3)
            return {x['partition']['shard']: x['offset'] for x in response['offsets']}
        def read(topic, isolation):
            path = work + '/read-' + topic + '-' + isolation
            with open(path, 'w') as out:
                command(kafka + '/bin/kafka-console-consumer.sh', '--bootstrap-server', f'127.0.0.1:{broker}', '--topic', topic, '--from-beginning', '--timeout-ms', '3000', '--consumer-property', 'isolation.level=' + isolation, '--property', 'print.key=true', '--property', 'key.separator=\t', stdout=out)
            with open(path) as src: return [line.rstrip('\n').split('\t', 1) for line in src]
        def marker_on_disk():
            rows = [(json.loads(k), json.loads(v)) for k, v in read('abort-output', 'read_uncommitted')]
            return rows == [('aborted', 'aborted-marker')]
        await_value(marker_on_disk, 'uncommitted marker physically visible', seconds=60)
        with open(events + '.release', 'w') as out: out.write('release')
        await_value(lambda: offsets() == expected, 'both REST offsets')
        def check():
            uncommitted = [(json.loads(k), json.loads(v)) for k,v in read('abort-output', 'read_uncommitted')]
            committed = [(json.loads(k), json.loads(v)) for k,v in read('abort-output', 'read_committed')]
            if uncommitted != [('aborted','aborted-marker'), ('control','control-marker')]: raise AssertionError(('uncommitted', uncommitted))
            if committed != [('control','control-marker')]: raise AssertionError(('committed', committed))
            raw = read('abort-offsets', 'read_committed')
            latest = {}
            for k,v in raw:
                key = json.loads(k)
                if key[0] == 'abort-probe':
                    shard = key[1]['shard']
                    if k != '["abort-probe",{"shard":"' + shard + '"}]': raise AssertionError(('raw key', k))
                    latest[shard] = json.loads(v)
            if latest != expected: raise AssertionError(('backing', latest))
            if offsets() != expected: raise AssertionError(('rest', offsets()))
            print('OUTPUT uncommitted', uncommitted, 'committed', committed, 'RAW offsets', latest, 'REST', offsets(), flush=True)
        check()
        client.request('/connectors/abort-probe/tasks/0/restart', 'POST', timeout=30)
        def entries():
            try:
                with open(events) as f: return f.read().splitlines()
            except FileNotFoundError: return []
        def restarted():
            lines = entries()
            recovered = [x.split(':', 1) for x in lines if ':recovered:' in x]
            if len(recovered) > 2: raise AssertionError(('extra instances', lines))
            if len(recovered) < 2: return False
            first, second = recovered
            for ident, _ in recovered:
                if str(uuid.UUID(ident)) != ident: raise AssertionError(('invalid instance UUID', ident))
            if first[0] == second[0] or first[1] != 'recovered:null:null' or second[1] != 'recovered:{completion=aborted}:{completion=control}':
                raise AssertionError(('recovered', recovered))
            if second[0] + ':poll-entered' not in lines: return False
            status = client.request('/connectors/abort-probe/status', timeout=3)
            if status.get('connector', {}).get('state') != 'RUNNING' or [(t['id'], t['state']) for t in status['tasks']] != [(0, 'RUNNING')]: return False
            expected_events = [first[0] + ':' + event for event in ('recovered:null:null', 'poll-entered', 'emit:aborted', 'request:abort', 'emit:control')]
            expected_events += [second[0] + ':recovered:{completion=aborted}:{completion=control}', second[0] + ':poll-entered']
            if lines != expected_events: raise AssertionError(('events', lines))
            return lines
        observed = await_value(restarted, 'validated restart, post-validation poll and RUNNING task')
        deadline = time.monotonic() + 15
        rounds = 0
        while True:
            check()
            if restarted() != observed: raise AssertionError(('restart state changed', entries()))
            rounds += 1
            if rounds >= 2 and time.monotonic() >= deadline: break
        print('PASS bounded no-replay observation (15 seconds):', rounds, 'rounds; events', observed, flush=True)
    finally:
        # Ensure release even if create/restart is interrupted; restore the mask
        # on every path, including a failed release write.
        previous_mask = signal.pthread_sigmask(signal.SIG_BLOCK, {signal.SIGTERM, signal.SIGINT})
        try:
            with open(events + '.release', 'a') as out: out.write('cleanup release')
        finally:
            signal.pthread_sigmask(signal.SIG_SETMASK, previous_mask)
