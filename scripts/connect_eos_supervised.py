"""The real supervised plugin in a live worker without a network: it starts only with a matching approval and a stream
it can list, then keeps retrying AWS. Nothing leaves the isolated network namespace."""
import os
from pathlib import Path
import signal
import subprocess
import time
from urllib.error import URLError

from build_supervised_plugin import build
from connect_eos_env import worker_environment
from connect_eos_ledger_rollover import NAME, deploy_supervised
from connect_eos_rest import ConnectRest
from fake_dynamodb import Table, serve

STREAM = 'arn:aws:dynamodb:us-east-1:000000000000:table/ddbkfcon-test-local/stream/2026-01-01T00:00:00.000'


def exercise(root, kafka, work, broker, cluster, spawn, run, exited, broker_process):
    work = Path(work).resolve()
    plugins = work / 'plugins'
    build(root, kafka, plugins / NAME, run=run)
    deployed = deploy_supervised(kafka, work, f'127.0.0.1:{broker}', plugins, STREAM, run)
    # Fake keys, so that the client gets as far as opening a connection.
    unreachable = {**worker_environment(os.environ), 'AWS_ACCESS_KEY_ID': 'fake', 'AWS_SECRET_ACCESS_KEY': 'fake'}
    log = work / 'worker.log'
    request = ConnectRest(deployed.port).request

    def start(env):
        with log.open('a') as output:
            return spawn([kafka + '/bin/connect-distributed.sh', str(deployed.properties)], stdout=output,
                         stderr=subprocess.STDOUT, env=env)

    def wait(check, label):
        deadline, last = time.monotonic() + 90, None
        while time.monotonic() < deadline:
            if exited(broker_process) or exited(worker):
                raise AssertionError('Worker or broker exited waiting for ' + label)
            try:
                if last := check():
                    return last
            except (URLError, TimeoutError) as error:
                last = error
            time.sleep(.5)
        print('\n'.join(log.read_text().splitlines()[-60:]), flush=True)
        raise AssertionError(f'Timed out waiting for {label}: {last!r}')

    def status():
        return request(f'/connectors/{NAME}/status')

    def stop():
        os.killpg(worker.pid, signal.SIGKILL)
        while not exited(worker):
            time.sleep(.1)

    def failure(text, label):
        found = wait(lambda: (s := status())['connector']['state'] == 'FAILED' and s, label)
        if text not in found['connector']['trace']:
            raise AssertionError(f'Unexpected failure: {found!r}')

    def healthy():
        s = status()
        return len(s['tasks']) == 2 and all(row['state'] == 'RUNNING' for row in (s['connector'], *s['tasks']))

    approval = deployed.approval.read_text()
    deployed.approval.write_text(approval.replace('tasks.max=2', 'tasks.max=3'))
    worker = start(unreachable)
    wait(lambda: request('/', timeout=2), 'worker identity')
    request('/connectors', 'POST', {'name': NAME, 'config': deployed.approved}, timeout=60)
    failure('differs from the approved', 'a rejected config')
    print('REJECTED: the submitted config did not match the approval file', flush=True)
    stop()

    # A first start must see the stream's shards, so it fails rather than guess.
    deployed.approval.write_text(approval)
    worker = start(unreachable)
    wait(lambda: "Could not list the stream's shards" in log.read_text(), 'a failed first listing')
    failure("Could not list the stream's shards", 'a first start without AWS')
    print('NO AWS: the first start failed and can be repeated', flush=True)
    stop()

    worker = start({**unreachable, 'AWS_ENDPOINT_URL': serve(Table(STREAM))})
    wait(healthy, 'a first start')
    wait(lambda: 'First start of ' + NAME in log.read_text(), 'the first start in the log')
    stop()

    seen = log.stat().st_size
    worker = start(unreachable)
    line = wait(lambda: next((x for x in log.read_text()[seen:].splitlines() if 'Shard coordination will retry' in x), None),
                'a failed listing')
    wait(healthy, 'a connector and two tasks that wait for AWS')
    time.sleep(5)
    if not healthy():
        raise AssertionError(f'An AWS outage stopped the connector: {status()!r}')
    print(line[:400], flush=True)
    print('PASS: the supervised plugin starts only with a matching approval, and once started waits while AWS is unreachable',
          flush=True)
