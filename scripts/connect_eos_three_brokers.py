"""The real supervised plugin on three brokers with every topic on all of them, while a writer keeps changing the table.
Each broker is killed in turn, so every partition loses its leader, and then two are killed at once, so Kafka refuses
writes. The connector must carry on by itself, without a restart."""
import os
from pathlib import Path
import re
import signal
import subprocess
import time
from urllib.error import HTTPError, URLError

from build_supervised_plugin import build
from connect_eos_env import worker_environment
from connect_eos_ledger_rollover import NAME, deploy_supervised
from connect_eos_rest import ConnectRest
from connect_eos_supervised import STREAM
from fake_dynamodb import Table, serve
from free_port import free_port

NODES = (1, 2, 3)


def exercise(root, kafka, work, cluster, spawn, run, exited, single_broker, *, exactly_once):
    os.killpg(single_broker.pid, signal.SIGTERM)  # Not used here, and memory is short.
    work = Path(work).resolve()
    address, controller = ({node: f'127.0.0.1:{free_port()}' for node in NODES} for _ in range(2))
    bootstrap = ','.join(address.values())
    brokers = {}

    def start_broker(node):
        with (work / f'broker-{node}.log').open('a') as log:
            brokers[node] = spawn([kafka + '/bin/kafka-server-start.sh', str(work / f'server-{node}.properties')],
                                  stdout=log, stderr=subprocess.STDOUT, env={**os.environ, 'LOG_DIR': str(work / f'logs-{node}')})

    def kill(*nodes):
        for node in nodes:
            os.killpg(brokers[node].pid, signal.SIGKILL)
        for node in nodes:
            while not exited(brokers[node]):
                time.sleep(.1)

    for node in NODES:
        properties = work / f'server-{node}.properties'
        properties.write_text(f'''process.roles=broker,controller
node.id={node}
controller.quorum.voters={','.join(f'{n}@{a}' for n, a in controller.items())}
listeners=PLAINTEXT://{address[node]},CONTROLLER://{controller[node]}
advertised.listeners=PLAINTEXT://{address[node]}
listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
controller.listener.names=CONTROLLER
inter.broker.listener.name=PLAINTEXT
log.dirs={work}/data-{node}
default.replication.factor=3
min.insync.replicas=2
offsets.topic.replication.factor=3
transaction.state.log.replication.factor=3
transaction.state.log.min.isr=2
auto.create.topics.enable=false
''')
        with (work / 'format.log').open('a') as output:
            run(['timeout', '-k', '10s', '30s', kafka + '/bin/kafka-storage.sh', 'format', '-t', cluster, '-c', str(properties)],
                stdout=output, stderr=subprocess.STDOUT)
    for node in NODES:
        start_broker(node)

    plugins = work / 'plugins'
    build(root, kafka, plugins / NAME, run=run)
    deployed = deploy_supervised(kafka, work, bootstrap, plugins, STREAM, run, exactly_once=exactly_once,
                                 extra={'topic.creation.default.replication.factor': '-1'})
    deployed.properties.write_text(deployed.properties.read_text().replace('replication.factor=1', 'replication.factor=3'))
    table = Table(STREAM)
    env = {**worker_environment(os.environ), 'AWS_ACCESS_KEY_ID': 'fake', 'AWS_SECRET_ACCESS_KEY': 'fake',
           'AWS_ENDPOINT_URL': serve(table)}
    log = work / 'worker.log'
    request = ConnectRest(deployed.port).request
    command = ['java', '-cp', f'{kafka}/libs/*:{plugins / NAME}/*']
    worker = None

    def wait(check, label, limit=90):
        deadline, last = time.monotonic() + limit, None
        while time.monotonic() < deadline:
            if worker and exited(worker):
                raise AssertionError('The worker exited waiting for ' + label)
            try:
                if last := check():
                    return last
            except (HTTPError, URLError, TimeoutError, subprocess.TimeoutExpired) as error:
                last = error
            time.sleep(1)
        print('\n'.join(log.read_text().splitlines()[-80:] if log.exists() else ()), flush=True)
        raise AssertionError(f'Timed out waiting for {label}: {last!r}')

    def describe():
        done = subprocess.run([kafka + '/bin/kafka-topics.sh', '--bootstrap-server', bootstrap, '--describe'],
                              capture_output=True, text=True, timeout=45)
        return [(m[1], int(m[2]), m[3].split(','), m[4].split(',')) for m in re.finditer(
            r'Topic: (\S+)\s+Partition: \d+\s+Leader: (\d+)\s+Replicas: ([\d,]+)\s+Isr: ([\d,]+)', done.stdout)]

    def replicated():
        rows = describe()
        return rows if rows and all(len(isr) == 3 for *_, isr in rows) else None

    def listening():
        done = subprocess.run([kafka + '/bin/kafka-broker-api-versions.sh', '--bootstrap-server', bootstrap],
                              capture_output=True, text=True, timeout=45)
        return done.stdout.count(' (id: ') == 3

    def running():
        """No part of the connector may fail, because nobody restarts it here."""
        status = request(f'/connectors/{NAME}/status')
        rows = [status['connector'], *status['tasks']]
        if failed := [row for row in rows if row['state'] == 'FAILED']:
            raise AssertionError(f'The connector did not survive: {failed!r}')
        return len(rows) == 3 and all(row['state'] == 'RUNNING' for row in rows)

    wait(listening, 'three brokers')
    with log.open('a') as output:
        worker = spawn([kafka + '/bin/connect-distributed.sh', str(deployed.properties)], stdout=output,
                       stderr=subprocess.STDOUT, env=env)
    wait(lambda: request('/', timeout=2), 'worker identity')
    request('/connectors', 'POST', {'name': NAME, 'config': deployed.approved}, timeout=60)
    wait(running, 'a first start')

    journal, writer_log = work / 'journal', work / 'writer.log'
    with writer_log.open('w') as output:
        writer = subprocess.Popen([*command, 'io.github.himgang.ddbkfcon.connector.TestWriter', STREAM, str(journal), '6', '15', '150'],
                                  env=env, stdout=output, stderr=subprocess.STDOUT)
    wait(lambda: journal.exists() and len(journal.read_text().splitlines()) > 60, 'the first writes')

    def output_check():
        done = subprocess.run([*command, 'io.github.himgang.ddbkfcon.connector.OutputCheck', str(deployed.approval), str(journal)],
                              env=env, capture_output=True, text=True, timeout=90)
        text = done.stdout + done.stderr
        if 'FAILED: ' in text:
            raise AssertionError(text)
        return done.returncode, text

    def delivered(more_than=0):
        """Changes in Kafka. Counted only if the check itself worked, which a failing broker can prevent."""
        found = re.search(r'(\d+) changes, (?:each|in order)', output_check()[1])
        return int(found[1]) if found and int(found[1]) > more_than else None

    wait(delivered, 'the first events in Kafka')
    rows = wait(replicated, 'topics on all three brokers')
    own = {topic for topic, *_ in rows if topic.startswith(NAME) or topic == '__transaction_state'}
    missing = {f'{NAME}-{kind}' for kind in ('output', 'offsets', 'ddbkfcon-witness', 'ddbkfcon-ledger')} - own
    if missing or exactly_once and '__transaction_state' not in own:
        raise AssertionError(f'Missing topics {missing}: {sorted(own)}')

    for node in NODES:
        led = sorted({topic for topic, leader, *_ in wait(replicated, 'full replication') if leader == node})
        before = wait(delivered, 'a count')
        began = time.monotonic()
        kill(node)
        # More than could have been in flight, so these were read and written after the loss.
        after = wait(lambda: delivered(before + 60), f'delivery without broker {node}')
        running()
        print(f'LOST BROKER {node}, leader of {", ".join(led)}: {before} -> {after} changes after '
              f'{time.monotonic() - began:.0f} s without it', flush=True)
        start_broker(node)
        wait(listening, 'the broker to return')
    wait(replicated, 'full replication')

    kill(1, 2)
    time.sleep(15)
    start_broker(1)
    start_broker(2)
    wait(listening, 'two brokers to return')
    wait(replicated, 'full replication')
    print('NO MAJORITY: two brokers were gone for 15 s', flush=True)

    if writer.wait(timeout=170) != 0:
        raise AssertionError(writer_log.read_text())
    result = wait(lambda: (r := output_check())[0] == 0 and r, 'every confirmed change in Kafka', 150)
    print('\n'.join(line for line in result[1].splitlines() if line.startswith(('COMPLETE', 'Delay'))), flush=True)
    wait(running, 'a healthy connector')
    print('PASS: the connector survived the loss of each broker and of two at once without a restart; '
          + ('every change once and in order' if exactly_once else 'no change was lost'), flush=True)
