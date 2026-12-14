"""One-shard DynamoDB Local/Connect experiment; invoked only by guarded runner."""
import base64
import hashlib
import json
import os
import socket
import subprocess
import shutil
import tarfile
import time
import urllib.error
from pathlib import Path
from connect_eos_dependencies import fixture_jars
from connect_eos_env import worker_environment
from connect_eos_rest import ConnectRest

PIN = '7a94eb65f81aee270738751a4e5e3e6a7ad02a5d25194f55b83e08ec2ba6342b'

def port():
    with socket.socket() as s:
        s.bind(('127.0.0.1', 0))
        return s.getsockname()[1]

def extract_archive(archive, work):
    # work is the runner's private mkdtemp (0700); same-account attackers are
    # outside the threat model. Never reopen the caller-supplied archive.
    copy = Path(work, 'verified-archive.tar.gz')
    with open(archive, 'rb') as source, copy.open('xb') as destination:
        shutil.copyfileobj(source, destination)
    os.chmod(copy, 0o400)
    with copy.open('rb') as source:
        if hashlib.file_digest(source, 'sha256').hexdigest() != PIN:
            raise RuntimeError('DynamoDB Local archive checksum mismatch')
        source.seek(0)
        with tarfile.open(fileobj=source, mode='r:gz') as tar:
            members = tar.getmembers()
            for m in members:
                if m.name.startswith('/') or '..' in m.name.split('/') or not (m.isfile() or m.isdir()):
                    raise RuntimeError('Unsafe archive member: ' + m.name)
            tar.extractall(path=work, members=members, filter='data')

def exercise(root, kafka, work, broker, cluster, spawn, run, exited, broker_process):
    extract_archive(Path(os.environ['DDB_LOCAL_ARCHIVE']), work)
    ddb_port, rest_port = port(), port()
    env = dict(worker_environment(os.environ), LOCAL_STREAMS_ISOLATED='yes', AWS_EC2_METADATA_DISABLED='true')
    log = open(work + '/dynamodb.log', 'w')
    server = spawn([os.environ['JAVA_HOME'] + '/bin/java', '-Djava.library.path=' + work + '/DynamoDBLocal_lib', '-Djava.net.preferIPv4Stack=true', '-jar', work + '/DynamoDBLocal.jar', '-port', str(ddb_port), '-inMemory', '-sharedDb', '-disableTelemetry'], stdout=log, stderr=subprocess.STDOUT, env=env)
    deadline = time.monotonic() + 90
    while True:
        if exited(server) or time.monotonic() > deadline:
            log.flush(); raise RuntimeError('DynamoDB Local startup failed: ' + Path(work + '/dynamodb.log').read_text(errors='replace'))
        try:
            with socket.create_connection(('127.0.0.1', ddb_port), timeout=.2): break
        except OSError: time.sleep(.2)
    plugins = Path(work, 'plugins'); plugins.mkdir()
    plugin = plugins / 'local'; plugin.mkdir()
    cp = Path(root, 'ddbkfcon-connector/target/runtime-classpath.txt').read_text()
    project = Path(root, 'ddbkfcon-connector/target/ddbkfcon-connector-0.1.0-SNAPSHOT.jar')
    for jar in [str(project)] + fixture_jars(cp):
        os.symlink(jar, plugin / Path(jar).name)
    classes = Path(work, 'classes'); classes.mkdir()
    run(['timeout', '-k', '5s', '60s', 'javac', '-cp', kafka + '/libs/*:' + str(plugin) + '/*', '-d', str(classes), root + '/tests/connect-eos/LocalStreamsSetup.java', root + '/tests/connect-eos/LocalStreamsSource.java'])
    run(['timeout', '-k', '5s', '30s', 'jar', 'cf', str(plugin / 'fixture.jar'), '-C', str(classes), '.'])
    def setup(action):
        out = Path(work, action + '.txt')
        with out.open('w') as f:
            run(['timeout', '-k', '5s', '60s', 'java', '-cp', str(classes) + ':' + str(plugin) + '/*:' + kafka + '/libs/*', 'fixture.LocalStreamsSetup', action, str(ddb_port)], stdout=f, env=env)
        lines = [x.split('\t', 1) for x in out.read_text().splitlines() if '\t' in x]
        return dict(lines)
    info = setup('setup')
    if set(info) != {'ARN', 'SHARD', 'INSERT', 'MODIFY'}: raise AssertionError(info)
    print('SDK setup:', info, flush=True)
    run(['timeout', '-k', '5s', '30s', kafka + '/bin/kafka-topics.sh', '--bootstrap-server', f'127.0.0.1:{broker}', '--create', '--topic', 'local-output', '--partitions', '1', '--replication-factor', '1'])
    config = Path(work, 'local-connect.properties')
    config.write_text(f'''bootstrap.servers=127.0.0.1:{broker}
group.id=connect-local
config.storage.topic=local-configs
offset.storage.topic=local-offsets
status.storage.topic=local-status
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
listeners=http://127.0.0.1:{rest_port}
rest.advertised.host.name=127.0.0.1
plugin.path={plugins}
''')
    output = open(work + '/worker.log', 'w')
    worker = spawn([kafka + '/bin/connect-distributed.sh', str(config)], stdout=output, stderr=subprocess.STDOUT, env=env)
    request = ConnectRest(rest_port).request
    def wait(fn, label, seconds=120):
        end = time.monotonic() + seconds; last = None
        while time.monotonic() < end:
            if any(exited(p) for p in (worker, server, broker_process)): raise RuntimeError('A service exited while waiting for ' + label)
            try:
                last = fn()
                if last: return last
            except (OSError, urllib.error.URLError) as e: last = e
            time.sleep(.5)
        raise RuntimeError('Timeout waiting for ' + label + ': ' + repr(last))
    worker_info = wait(lambda: request('/'), 'worker')
    if worker_info.get('version') != '3.9.1' or worker_info.get('kafka_cluster_id') != cluster: raise AssertionError(worker_info)
    starts = Path(work, 'starts')
    request('/connectors', 'POST', {'name': 'local-streams', 'config': {'connector.class': 'fixture.LocalStreamsSource', 'tasks.max': '1', 'topic': 'local-output', 'port': str(ddb_port), 'stream.arn': info['ARN'], 'shard.id': info['SHARD'], 'starts.file': str(starts), 'exactly.once.support': 'required'}}, timeout=60)
    enc = lambda x: base64.urlsafe_b64encode(x.encode()).decode().rstrip('=')
    partition = {'partition': '1.' + enc(info['ARN']) + '.' + enc(info['SHARD'])}
    def offset(seq):
        actual = request('/connectors/local-streams/offsets')
        return actual == {'offsets': [{'partition': partition, 'offset': {'version': '1', 'sequence_number': seq}}]}
    wait(lambda: offset(info['MODIFY']), 'MODIFY REST offset')
    def consume(topic):
        path = Path(work, topic + '.txt')
        with path.open('w') as f:
            run(['timeout', '-k', '5s', '35s', kafka + '/bin/kafka-console-consumer.sh', '--bootstrap-server', f'127.0.0.1:{broker}', '--topic', topic, '--from-beginning', '--timeout-ms', '2500', '--consumer-property', 'isolation.level=read_committed', '--property', 'print.key=true', '--property', 'key.separator=\t'], stdout=f)
        return [line.split('\t', 1) for line in path.read_text().splitlines()]
    def backing(seq):
        pairs = consume('local-offsets')
        expected_key = json.dumps(['local-streams', partition], separators=(',', ':'), ensure_ascii=False)
        matches = [(k, json.loads(v)) for k, v in pairs if json.loads(k)[0] == 'local-streams']
        if not matches or any(k != expected_key for k, _ in matches) or matches[-1][1] != {'version': '1', 'sequence_number': seq}: raise AssertionError(('raw offsets', matches, expected_key))
        print('RAW offsets:', matches, 'REST:', request('/connectors/local-streams/offsets'), flush=True)
    backing(info['MODIFY'])
    request('/connectors/local-streams/tasks/0/restart', 'POST', timeout=60)
    def restarted():
        lines = starts.read_text().splitlines() if starts.exists() else []
        status = request('/connectors/local-streams/status')
        running = status.get('connector', {}).get('state') == 'RUNNING' and [(t['id'], t['state']) for t in status.get('tasks', [])] == [(0, 'RUNNING')]
        return lines if len(lines) >= 2 and running else None
    lines = wait(restarted, 'task restart')
    rows = [x.split('\t') for x in lines]
    if len(rows) != 2 or len({r[0] for r in rows}) != 2 or [r[1:] for r in rows] != [['TRIM_HORIZON', '-'], ['AFTER_SEQUENCE_NUMBER', info['MODIFY']]]: raise AssertionError(('starts', rows))
    print('Task starts:', rows, flush=True)
    deletion = setup('delete')
    if set(deletion) != {'DELETE'} or deletion['DELETE'] in (info['INSERT'], info['MODIFY']): raise AssertionError(deletion)
    print('SDK deletion:', deletion, flush=True)
    wait(lambda: offset(deletion['DELETE']), 'REMOVE REST offset')
    backing(deletion['DELETE'])
    records = [(json.loads(k), json.loads(v)) for k, v in consume('local-output')]
    events = [(v['source']['event_type'], v['source']['sequence_number']) for _, v in records]
    expected = [('INSERT', info['INSERT']), ('MODIFY', info['MODIFY']), ('REMOVE', deletion['DELETE'])]
    if events != expected: raise AssertionError(('output event sequence/duplicates', events, expected))
    key = {'version': 1, 'stream_id': info['ARN'], 'keys': {'pk': {'type': 'S', 'data': 'key'}}}
    one = {'pk': {'type': 'S', 'data': 'key'}, 'v': {'type': 'S', 'data': 'one'}}
    two = {'pk': {'type': 'S', 'data': 'key'}, 'v': {'type': 'S', 'data': 'two'}}
    if [(k, v['op'], v['before'], v['after']) for k, v in records] != [(key, 'c', None, one), (key, 'u', one, two), (key, 'd', two, None)]:
        raise AssertionError(('output keys/images', records))
    if any(v['source']['stream_id'] != info['ARN'] or v['source']['stream_view_type'] != 'NEW_AND_OLD_IMAGES' for _, v in records):
        raise AssertionError(('source metadata', records))
    if starts.read_text().splitlines() != lines:
        raise AssertionError('Unexpected additional or changed task starts')
    status = request('/connectors/local-streams/status')
    if status.get('connector', {}).get('state') != 'RUNNING' or [(t['id'], t['state']) for t in status.get('tasks', [])] != [(0, 'RUNNING')]:
        raise AssertionError(('final status', status))
    print('read_committed output:', records, flush=True)
    print('PASS: SDK sequences, REST and raw backing offsets, task restart and exact three committed events; bounded no-duplicate observation.', flush=True)
