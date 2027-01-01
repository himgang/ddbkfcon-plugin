"""The connector as users will run it: on two workers that also run an unrelated connector with other converters and no
settings of ours. Covers a rebalance, a lost worker, deleting and recreating the connector, and losing only its offsets.
The unrelated connector must keep working throughout."""
import json
import os
from pathlib import Path
import signal
import subprocess
import time
from urllib.error import HTTPError, URLError

from connect_eos_at_least_once import check
from connect_eos_env import worker_environment
from connect_eos_ledger_rollover import A, B, C, D, E, CONFIGURED, NAME, TOPIC, deploy_configured
from connect_eos_live_reader import stage, unescape
from connect_eos_rest import ConnectRest

OTHERS = ('neighbour', 'newcomer')


def exercise(root, kafka, work, broker, cluster, spawn, run, exited, broker_process, *, exactly_once):
    work = Path(work).resolve()
    bootstrap = f'127.0.0.1:{broker}'
    plugins = stage(root, kafka, work, run, NAME, 'LedgerRolloverFixture', CONFIGURED['connector.class'])
    other = plugins / 'other'
    (other / 'META-INF/services').mkdir(parents=True)
    (other / 'META-INF/services/org.apache.kafka.connect.source.SourceConnector').write_text('fixture.SyntheticSource\n')
    run(['timeout', '-k', '5s', '30s', 'javac', '-cp', kafka + '/libs/*', '-d', str(other),
         str(Path(root) / 'tests/connect-eos/SyntheticSource.java')])
    deployed = deploy_configured(kafka, work, bootstrap, plugins, run, exactly_once=exactly_once)
    base = '/connectors/' + NAME
    gates = work / 'gates'
    gates.mkdir()
    env = {k: v for k, v in worker_environment(os.environ).items() if not k.startswith('DDBKFCON_')}
    env |= {'DDBKFCON_LIVE_DIR': str(gates), 'DDBKFCON_LIVE_CREATED': str(int(time.time() * 1000) + 60_000)}
    config = {key: value for key, value in deployed.approved.items() if exactly_once or key != 'exactly.once.support'}
    workers, sent = {}, {}

    def start_worker(port):
        properties = work / f'worker-{port}.properties'
        text = deployed.properties.read_text().replace(f'127.0.0.1:{deployed.port}', f'127.0.0.1:{port}')
        # Connect's own number of offsets partitions, so one connector's offsets are spread among another's.
        text = text.replace('offset.storage.partitions=1\n', '').replace('status.storage.partitions=1\n', '')
        properties.write_text(text + 'offset.flush.interval.ms=500\n')
        with (work / f'worker-{port}.log').open('a') as log:
            workers[port] = spawn([kafka + '/bin/connect-distributed.sh', str(properties)], stdout=log,
                                  stderr=subprocess.STDOUT, env=env)

    def request(path, method='GET', data=None):
        """Any worker takes any request, and passes it on. A change refused only because of a rebalance is repeated."""
        deadline = time.monotonic() + 60
        while True:
            try:
                return ConnectRest(next(iter(workers))).request(path, method, data, timeout=30)
            except HTTPError as error:
                body = error.read().decode()
                if error.code == 404 and path.endswith('/status'):
                    return None  # Just created: nothing has reported a status yet.
                if error.code != 409 or 'rebalanc' not in body or time.monotonic() > deadline:
                    raise AssertionError(f'{method} {path}: {error.code} {body}') from error
                time.sleep(.5)

    def wait(probe, label):
        deadline, last = time.monotonic() + 90, None
        while time.monotonic() < deadline:
            if exited(broker_process) or any(exited(worker) for worker in workers.values()):
                raise AssertionError('Worker or broker exited waiting for ' + label)
            try:
                if last := probe():
                    return last
            except (URLError, TimeoutError) as error:
                last = error
            time.sleep(.5)
        for log in sorted(work.glob('worker-*.log')):
            print('\n'.join(log.read_text().splitlines()[-40:]), flush=True)
        raise AssertionError(f'Timed out waiting for {label}: {last!r}')

    def topics(*args):
        path = work / 'topics.out'
        with path.open('w') as output:
            run(['timeout', '-k', '5s', '30s', kafka + '/bin/kafka-topics.sh', '--bootstrap-server', bootstrap, *args],
                stdout=output)
        return path.read_text()

    def values(topic):
        if topic not in topics('--list').split():
            return []
        path = work / 'read'
        with path.open('w') as target:
            run(['timeout', '-k', '5s', '30s', kafka + '/bin/kafka-console-consumer.sh', '--bootstrap-server', bootstrap,
                 '--topic', topic, '--from-beginning', '--timeout-ms', '2500', '--consumer-property',
                 'isolation.level=read_committed', '--property',
                 'value.deserializer=org.apache.kafka.common.serialization.BytesDeserializer'], stdout=target)
        return [json.loads(unescape(line)) for line in path.read_bytes().splitlines()]

    def output():
        return [value['after']['id']['data'] for value in values(TOPIC)]

    def running(name=NAME, tasks=2):
        found = request(f'/connectors/{name}/status')
        if not found:
            return None
        rows = [found['connector'], *found['tasks']]
        if any(row['state'] == 'FAILED' for row in rows):
            raise AssertionError(f'Failed: {found!r}')
        return len(rows) == 1 + tasks and all(row['state'] == 'RUNNING' for row in rows) and found

    def delivered(expected):
        rows = output()
        if exactly_once and len(rows) != len(set(rows)):
            raise AssertionError(f'Repeated with exactly-once: {rows!r}')
        return check(rows, expected)

    def create_other(name):
        sent[name] = 0
        (work / name).write_text('0')
        request('/connectors', 'POST', {'name': name, 'config': {'name': name, 'connector.class': 'fixture.SyntheticSource',
                'tasks.max': '1', 'topic': name + '-output', 'limit.file': str(work / name),
                'topic.creation.default.partitions': '1', 'topic.creation.default.replication.factor': '1'}})

    def others_work():
        """New records arrive, in order and in Connect's default JSON format. At-least-once may repeat some."""
        for name in sent:
            sent[name] += 5
            (work / name).write_text(str(sent[name]))
        for name, count in sent.items():
            def arrived():
                rows = [value['payload'] for value in values(name + '-output')]
                return (rows if exactly_once else sorted(set(rows))) == list(range(count)) and running(name, 1)
            wait(arrived, f'{count} records of {name}')

    def log_lines():
        """What the connector adds to the workers' logs, which every connector shares."""
        return sum(f'[{NAME}|' in line for log in work.glob('worker-*.log') for line in log.read_text().splitlines())

    def saved(name):
        return request(f'/connectors/{name}/offsets')['offsets']

    for port in (deployed.port, deployed.second_port):
        start_worker(port)
    for port in workers:
        wait(lambda: ConnectRest(port).request('/', timeout=2), 'both workers')
    create_other(OTHERS[0])
    others_work()
    request('/connectors', 'POST', {'name': NAME, 'config': config})
    wait(lambda: running() and delivered({A: 2, B: 2}), 'the first changes')
    used = wait(lambda: len(used := {row['worker_id'] for name, tasks in ((NAME, 2), (OTHERS[0], 1)) if (s := running(name, tasks))
                                    for row in (s['connector'], *s['tasks'])}) == 2 and used, 'work on both workers')
    others_work()
    print(f'SHARED: both connectors run across {len(used)} workers', flush=True)

    create_other(OTHERS[1])
    (gates / f'split-{A}').touch()
    split = {A: 3, B: 2, C: 3, D: 3}
    wait(lambda: running() and delivered(split), 'a shard change while another connector joins')
    others_work()
    print('REBALANCE: another connector joined during a shard change', flush=True)

    lost = int(running()['connector']['worker_id'].rsplit(':', 1)[1])
    os.killpg(workers[lost].pid, signal.SIGKILL)
    process = workers.pop(lost)
    while not exited(process):
        time.sleep(.1)
    (gates / f'split-{B}').touch()
    final = {**split, B: 3, E: 3}
    wait(lambda: delivered(final) and running(), 'the remaining worker to take over')
    others_work()
    print('LOST WORKER: the other worker took over every connector', flush=True)

    start_worker(lost)
    wait(lambda: ConnectRest(lost).request('/', timeout=2), 'the worker to return')
    time.sleep(3)
    wait(running, 'the connector to settle')
    before = output()
    request(base, 'DELETE')
    others_work()
    # A changed starting position must not matter, because there is saved progress.
    request('/connectors', 'POST', {'name': NAME, 'config': {**config, 'initial.position': 'LATEST'}})
    wait(running, 'the recreated connector')
    time.sleep(3)
    logged = log_lines()
    time.sleep(5)
    if (logged := log_lines() - logged) > 5:
        raise AssertionError(f'{logged} log lines from an idle connector in 5 seconds')
    if not running() or (after := output()) != before:
        raise AssertionError(f'The recreated connector did not continue: {before!r} {after!r}')
    print('RECREATED: deleted and created again, it continued without repeating anything', flush=True)

    request(base + '/stop', 'PUT')
    wait(lambda: request(base + '/status')['connector']['state'] == 'STOPPED', 'the connector to stop')
    if not saved(NAME):
        raise AssertionError('The connector had no saved offsets to lose')
    request(base + '/offsets', 'DELETE')
    if saved(NAME):
        raise AssertionError('The offsets are still there')
    request(base + '/resume', 'PUT')

    def refused():
        status = request(base + '/status')
        rows = [status['connector'], *status['tasks']]
        failed = [row['trace'] for row in rows if row['state'] == 'FAILED']
        return failed if status['connector']['state'] == 'FAILED' or len(failed) == 2 else None

    resumed, logged = time.monotonic(), log_lines()
    traces = wait(refused, 'a refusal without offsets')
    print(f'NO OFFSETS: refused after {time.monotonic() - resumed:.0f} s and {log_lines() - logged} log lines', flush=True)
    for trace in traces:
        print('REFUSED: ' + trace.splitlines()[0][:230], flush=True)
        if 'offset' not in trace.splitlines()[0]:
            raise AssertionError('The reason does not mention the offsets')
    time.sleep(2)
    if output() != before:
        raise AssertionError('A connector without its offsets wrote output')
    others_work()
    if not saved(OTHERS[0]):
        raise AssertionError('The other connector lost its offsets')
    print('PASS: the connector shared a cluster, and its losses and failures did not reach the other connectors', flush=True)
