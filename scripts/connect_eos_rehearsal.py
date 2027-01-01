"""Rehearse the AWS test offline: the real supervised plugin, AWS SDK clients and test tools against a local DynamoDB.

The stand-in adds lost replies, throttling and a shard split. An emulator has none of those, but it was not written
from this project's assumptions."""
import json
import os
from pathlib import Path
import signal
import subprocess
import time
from urllib.error import URLError
from urllib.request import Request, urlopen

from build_supervised_plugin import build
from connect_eos_env import worker_environment
from connect_eos_ledger_rollover import NAME, TOPIC, deploy_supervised
from connect_eos_rest import ConnectRest
from connect_eos_supervised import STREAM
from fake_dynamodb import Table, serve


def create_table(endpoint):
    """Create the test table on an emulator and return its stream ARN."""
    def call(operation, **body):
        # Emulators read the region from the credential scope and do not verify the signature.
        return json.load(urlopen(Request(endpoint, json.dumps(body).encode(), {
            'Content-Type': 'application/x-amz-json-1.0', 'X-Amz-Target': 'DynamoDB_20120810.' + operation,
            'X-Amz-Date': '20260101T000000Z',
            'Authorization': 'AWS4-HMAC-SHA256 Credential=fake/20260101/us-east-1/dynamodb/aws4_request, '
                             'SignedHeaders=host, Signature=0'}), timeout=60))

    name = 'ddbkfcon-test-local'
    deadline = time.monotonic() + 90
    while True:
        try:
            call('ListTables')
            break
        except (URLError, ConnectionError, TimeoutError):
            if time.monotonic() > deadline:
                raise
            time.sleep(1)
    call('CreateTable', TableName=name, BillingMode='PAY_PER_REQUEST',
         AttributeDefinitions=[{'AttributeName': 'id', 'AttributeType': 'S'}],
         KeySchema=[{'AttributeName': 'id', 'KeyType': 'HASH'}],
         StreamSpecification={'StreamEnabled': True, 'StreamViewType': 'NEW_AND_OLD_IMAGES'})
    while (table := call('DescribeTable', TableName=name)['Table'])['TableStatus'] != 'ACTIVE':
        time.sleep(.5)
    return table['LatestStreamArn']


def exercise(root, kafka, work, broker, cluster, spawn, run, exited, broker_process, *, emulator=None, exactly_once=True):
    work = Path(work).resolve()
    bootstrap = f'127.0.0.1:{broker}'
    plugins = work / 'plugins'
    build(root, kafka, plugins / NAME, sources=[Path(root) / 'tests/connect-eos/RepeatLast.java'], run=run)
    table = None
    if emulator:
        endpoint, stream = f'http://127.0.0.1:{emulator}', create_table(f'http://127.0.0.1:{emulator}')
        print('STREAM: ' + stream, flush=True)
    else:
        table, stream = Table(STREAM), STREAM
        endpoint = serve(table)
    deployed = deploy_supervised(kafka, work, bootstrap, plugins, stream, run, exactly_once=exactly_once)
    env = {**worker_environment(os.environ), 'AWS_ACCESS_KEY_ID': 'fake', 'AWS_SECRET_ACCESS_KEY': 'fake',
           'AWS_ENDPOINT_URL': endpoint}
    log = work / 'worker.log'
    request = ConnectRest(deployed.port).request
    command = ['java', '-cp', f'{kafka}/libs/*:{plugins / NAME}/*']

    def tool(name, *args):
        done = subprocess.run([*command, f'io.github.himgang.ddbkfcon.connector.{name}', *map(str, args)], env=env,
                              capture_output=True, text=True, timeout=90)
        return done.returncode, done.stdout + done.stderr

    def expect(status, result, text):
        if result[0] != status or text not in result[1]:
            raise AssertionError(f'Expected {status} and {text!r}: {result!r}')
        print('\n'.join(line for line in result[1].splitlines()
                        if not line.startswith(('Picked up', 'log4j', 'SLF4J'))), flush=True)

    def start():
        with log.open('a') as output:
            return spawn([kafka + '/bin/connect-distributed.sh', str(deployed.properties)], stdout=output,
                         stderr=subprocess.STDOUT, env=env)

    def wait(check, label, limit=120):
        deadline, last = time.monotonic() + limit, None
        while time.monotonic() < deadline:
            if exited(broker_process) or exited(worker):
                raise AssertionError('Worker or broker exited waiting for ' + label)
            try:
                if last := check():
                    return last
            except (URLError, TimeoutError) as error:
                last = error
            time.sleep(1)
        print('\n'.join(log.read_text().splitlines()[-60:]), flush=True)
        raise AssertionError(f'Timed out waiting for {label}: {last!r}')

    expect(1, tool('TestWriter', stream.replace('ddbkfcon-test-', 'orders-'), work / 'refused', 1, 1, 1), 'ddbkfcon-test-')
    if table and (table.writes or table.reads):
        raise AssertionError('A tool contacted a table it must refuse')

    worker = start()
    wait(lambda: request('/', timeout=2), 'worker identity')
    request('/connectors', 'POST', {'name': NAME, 'config': deployed.approved}, timeout=60)
    journal = work / 'journal'
    writer_log = work / 'writer.log'
    with writer_log.open('w') as output:
        writer = subprocess.Popen([*command, 'io.github.himgang.ddbkfcon.connector.TestWriter', stream, str(journal), '6', '15', '45'],
                                  env=env, stdout=output, stderr=subprocess.STDOUT)
    wait(lambda: journal.exists() and len(journal.read_text().splitlines()) > 150, 'the first writes')
    children = table.split(table.roots[0]) if table else []

    def output_check():
        return tool('OutputCheck', deployed.approval, journal)

    def some_output():
        status, text = output_check()
        if status == 1:
            raise AssertionError(text)
        return ' 0 changes' not in text

    wait(some_output, 'the first events in Kafka')
    os.killpg(worker.pid, signal.SIGKILL)
    while not exited(worker):
        time.sleep(.1)
    print('CRASH: the worker was killed while changes were flowing', flush=True)
    worker = start()
    if writer.wait(timeout=90) != 0:
        raise AssertionError(writer_log.read_text())

    def complete():
        result = output_check()
        if result[0] == 1:
            raise AssertionError(result[1])
        return result if result[0] == 0 else None

    result = wait(complete, 'every confirmed change in Kafka', 180)
    expect(0, result, 'COMPLETE')
    if table and (not all(table.faults.values()) or not all(table.shards[child]['records'] for child in children)):
        raise AssertionError(f'The rehearsal did not exercise every case: {table.faults!r}')
    if table:
        print(f'FAULTS: {table.faults}', flush=True)
    status = request(f'/connectors/{NAME}/status')
    if any(row['state'] != 'RUNNING' for row in (status['connector'], *status['tasks'])):
        raise AssertionError(f'Unhealthy connector: {status!r}')
    expect(0, tool('StreamCheck', stream, 'read'), 'PASS')
    expect(0, tool('StreamCheck', stream, 'watch', 0), children[0] if children else ' new shardId-')

    # The checkers must notice errors, not only accept good runs.
    lines = journal.read_text().splitlines()
    claimed = work / 'claimed'
    claimed.write_text('\n'.join([*lines, f"0 {sum(line.startswith('0 ') for line in lines) + 1}"]) + '\n')
    expect(3, tool('OutputCheck', deployed.approval, claimed), 'INCOMPLETE: 1 ')
    if table:
        records = table.shards[children[0]]['records']
        middle = len(records) // 2
        dropped = records.pop(middle)
        expect(1, tool('StreamCheck', STREAM, 'read'), 'FAILED: changes of')
        records.insert(middle + 1, dropped)
        expect(1, tool('StreamCheck', STREAM, 'read'), 'FAILED: sequence numbers do not increase')
    run(['timeout', '-k', '5s', '60s', *command, 'io.github.himgang.ddbkfcon.connector.RepeatLast', bootstrap, TOPIC])
    if exactly_once:
        expect(1, output_check(), 'FAILED: duplicated or reordered')
    else:
        before = int(result[1].split(' repeated deliveries')[0].split()[-1])
        expect(0, output_check(), f'{before + 1} repeated deliveries')
        print('PASS: with at-least-once delivery, no change was lost through a split and a crash, and the checkers '
              'counted repeats', flush=True)
        return
    if table:
        print('PASS: the AWS test plan ran offline: every change reached Kafka once and in order through a split and a '
              'crash, and the checkers caught loss, reordering and a duplicate', flush=True)
    else:
        print('PASS: every change to an emulated table reached Kafka once and in order through a worker crash',
              flush=True)
