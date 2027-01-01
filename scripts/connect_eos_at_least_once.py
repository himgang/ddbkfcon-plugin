"""At-least-once delivery: nothing is skipped through a crash before any offset is saved, a frozen and replaced worker,
a crash while planning, a day offline and lost offsets. Repeats are allowed, and expected where Connect has no
transactions. Also run on a worker with exactly-once enabled, where Connect uses them even if not asked to."""
import json
import os
from pathlib import Path
import signal
import subprocess
import time
from urllib.error import HTTPError, URLError

from connect_eos_env import worker_environment
from connect_eos_ledger_rollover import (A, B, C, D, E, CONFIGURED, NAME, OFFSETS, PARENTS, TOPIC, deploy_configured,
                                         stopped)
from connect_eos_live_reader import stage, unescape
from connect_eos_rest import ConnectRest


def check(rows, expected):
    """Every change up to the expected count was delivered, and was first delivered in order, children after parents."""
    first = {}
    for row in rows:
        shard, index = row.split('/')
        if int(index) > first.get(shard, 0):
            if int(index) != first.get(shard, 0) + 1:
                raise AssertionError(f'{row} was delivered before the change it follows: {rows!r}')
            if first.get(shard, 0) == 0 and shard in PARENTS and first.get(PARENTS[shard]) != 3:
                raise AssertionError(f'{shard} was read before its parent finished: {rows!r}')
            first[shard] = int(index)
    return first == expected


def exercise(root, kafka, work, broker, cluster, spawn, run, exited, broker_process, *, exactly_once):
    work = Path(work).resolve()
    bootstrap = f'127.0.0.1:{broker}'
    plugins = stage(root, kafka, work, run, NAME, 'LedgerRolloverFixture', CONFIGURED['connector.class'])
    deployed = deploy_configured(kafka, work, bootstrap, plugins, run, exactly_once=exactly_once)
    base = '/connectors/' + NAME
    gates = work / 'gates'
    gates.mkdir()
    env = {k: v for k, v in worker_environment(os.environ).items() if not k.startswith('DDBKFCON_')}
    env |= {'DDBKFCON_LIVE_DIR': str(gates), 'DDBKFCON_LIVE_CREATED': str(int(time.time() * 1000) + 60_000)}
    config = {key: value for key, value in deployed.approved.items() if key != 'exactly.once.support'}

    def start_worker(port, flush_ms=500):
        nonlocal request
        properties = work / f'worker-{port}.properties'
        properties.write_text(deployed.properties.read_text().replace(f'127.0.0.1:{deployed.port}', f'127.0.0.1:{port}')
                              + f'offset.flush.interval.ms={flush_ms}\n')
        request = ConnectRest(port).request
        with (work / f'worker-{port}.log').open('a') as log:
            return spawn([kafka + '/bin/connect-distributed.sh', str(properties)], stdout=log,
                         stderr=subprocess.STDOUT, env=env)

    def wait(check, label, *, may_exit=False):
        deadline, last = time.monotonic() + 90, None
        while time.monotonic() < deadline:
            if exited(broker_process) or not may_exit and exited(worker):
                raise AssertionError('Worker or broker exited waiting for ' + label)
            try:
                if last := check():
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

    def output():
        path = work / 'read'
        with path.open('w') as target:
            run(['timeout', '-k', '5s', '30s', kafka + '/bin/kafka-console-consumer.sh', '--bootstrap-server', bootstrap,
                 '--topic', TOPIC, '--from-beginning', '--timeout-ms', '2500', '--consumer-property',
                 'isolation.level=read_committed', '--property',
                 'value.deserializer=org.apache.kafka.common.serialization.BytesDeserializer'], stdout=target)
        return [json.loads(unescape(line))['after']['id']['data'] for line in path.read_bytes().splitlines()]

    def delivered(expected):
        # Reading an output topic that Connect has not created yet could create it.
        return TOPIC in topics('--list').split() and check(output(), expected)

    def status():
        return request(base + '/status')

    def running():
        rows = [(s := status())['connector'], *s['tasks']]
        if any(row['state'] == 'FAILED' for row in rows):
            raise AssertionError(f'Failed: {s!r}')
        return len(rows) == 3 and all(row['state'] == 'RUNNING' for row in rows)

    def ledger():
        rows = [line.split()[1:] for line in deployed.java('connector.LedgerRolloverFixture$Tool', bootstrap, 'at-least-once', 'read')
                if line.startswith('ENTRY ')]
        return {row[0]: row[2] for row in rows}

    def events():
        return (gates / 'events').read_text().splitlines() if (gates / 'events').exists() else []

    def kill(process):
        os.killpg(process.pid, signal.SIGKILL)
        while not exited(process):
            time.sleep(.1)

    request = None
    # Connect would save its first offsets only after ten minutes, so the crash comes before any are saved.
    worker = start_worker(deployed.port, flush_ms=600_000)
    wait(lambda: request('/', timeout=2), 'the worker')
    if not exactly_once:
        try:
            request('/connectors', 'POST', {'name': NAME, 'config': {**config, 'exactly.once.support': 'required'}}, timeout=60)
        except HTTPError as error:
            message = error.read().decode()
            if error.code != 400 or 'exactly-once' not in message.lower():
                raise AssertionError(f'Unexpected refusal: {error.code} {message}') from error
            print('REQUIRED: Connect refused exactly-once on a worker without it', flush=True)
        else:
            raise AssertionError('Connect accepted exactly-once on a worker without it')
    request('/connectors', 'POST', {'name': NAME, 'config': config}, timeout=60)
    roots = {A: 2, B: 2}
    wait(lambda: running() and delivered(roots), 'the first changes')
    if len(output()) != 4:
        raise AssertionError(f'Repeated without a crash: {output()!r}')
    kill(worker)
    worker = start_worker(deployed.port)
    wait(lambda: ledger() == {A: 'STARTED', B: 'STARTED'}, 'saved offsets in the ledger')
    wait(lambda: running() and delivered(roots), 'recovery')
    copies = {row: output().count(row) for row in output()}
    if set(copies.values()) != {1 if exactly_once else 2}:
        raise AssertionError(f'Unexpected copies after a crash before any offset was saved: {copies!r}')
    print(f'CRASH: before any offset was saved; nothing skipped, each change delivered {copies[A + "/1"]} time(s)', flush=True)

    # The whole worker freezes during a read, and is replaced. It then wakes and goes on with what it had read.
    (gates / 'hold-read').touch()
    stale = wait(lambda: next((line.split()[1] for line in events() if line.startswith('READING')), None), 'a read in flight')
    first = worker
    os.killpg(first.pid, signal.SIGSTOP)
    wait(lambda: stopped(first.pid), 'every thread of the first worker to stop')
    (gates / f'split-{A}').touch()
    (gates / 'hold-read').unlink()
    worker = start_worker(deployed.second_port)
    split = {A: 3, B: 2, C: 3, D: 3}
    wait(lambda: delivered(split), 'the replacement to finish the shard and its children')
    if f'RETURNED {stale}' in events():
        raise AssertionError('The first worker was not frozen')
    os.killpg(first.pid, signal.SIGCONT)
    wait(lambda: f'RETURNED {stale}' in events(), 'the stale read to return')
    time.sleep(5)
    wait(lambda: running() and delivered(split), 'a healthy connector after the first worker woke')
    print(f'FROZEN: replaced and woken; nothing skipped, last change delivered {output().count(A + "/3")} time(s)', flush=True)
    kill(first)

    # The worker halts itself after writing a child to the ledger, before telling Connect.
    (gates / 'crash-on-plan').touch()
    (gates / f'split-{B}').touch()
    wait(lambda: exited(worker), 'the worker to halt after planning', may_exit=True)
    if (state := ledger())[B] != 'FINISHED' or state[E] != 'PLANNED':
        raise AssertionError(f'Unexpected ledger after the crash: {state!r}')
    worker = start_worker(deployed.port)
    final = {**split, B: 3, E: 3}
    wait(lambda: running() and delivered(final), 'the child of the second root')
    done = {A: 'FINISHED', B: 'FINISHED', C: 'STARTED', D: 'STARTED', E: 'STARTED'}
    wait(lambda: ledger() == done, 'the final ledger')
    print('ROLLOVER: children followed their parents through a crash while planning', flush=True)

    kill(worker)
    (gates / 'day-later').touch()
    before, reads = output(), events()
    worker = start_worker(deployed.port)
    wait(lambda: len(tasks := status()['tasks']) == 2 and all('DynamoDB can delete them after 24 hours' in task.get('trace', '')
                                                             for task in tasks), 'tasks that refuse to read')
    kill(worker)
    (gates / 'day-later').unlink()
    print('EXPIRED: after a day offline, both tasks refused to read', flush=True)
    topics('--delete', '--topic', OFFSETS)
    worker = start_worker(deployed.port)
    wait(lambda: 'its saved offset was lost' in status()['connector'].get('trace', ''), 'a connector that misses its offsets')
    time.sleep(2)
    if output() != before or events() != reads:
        raise AssertionError('A connector that should have stopped read or wrote changes')
    print('LOST: without its saved offsets the connector refused to start', flush=True)
    print('PASS: at-least-once delivery skipped nothing and stopped when it could have', flush=True)
