#!/usr/bin/env python3
"""Disposable KRaft restart and explicit synthetic discovery pruning."""
import json
import os
from pathlib import Path
import re
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time

from connect_eos_isolation import setup_required
from retention_restart_fixture import (ADVANCED, CHECKPOINT, CHILD, NULL, OUTPUT,
                                       PARENT, PARENT_DISCOVERY, Halt, admitted_checkpoint,
                                       decode, encode, replay)
from free_port import free_port

SIGNALS = (signal.SIGINT, signal.SIGTERM, signal.SIGHUP)
DISCOVERY = 'synthetic-discovery'
STATE = 'synthetic-checkpoint-lineage'
RESULTS = 'synthetic-results'


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


class Supervisor:
    def __init__(self, work):
        self.work = work
        self.children = []
        self.kafka = Path(os.environ['KAFKA_HOME']) / 'bin'
        self.env = dict(os.environ, LOG_DIR=str(work), KAFKA_HEAP_OPTS='-Xms128m -Xmx512m')
        self.broker = None
        self.command_count = 0

    def spawn(self, args, **kwargs):
        old = signal.pthread_sigmask(signal.SIG_BLOCK, SIGNALS)
        try:
            child = subprocess.Popen(args, start_new_session=True, env=self.env,
                                     preexec_fn=lambda: signal.pthread_sigmask(signal.SIG_SETMASK, old),
                                     **kwargs)
            self.children.append(child)
            return child
        finally:
            signal.pthread_sigmask(signal.SIG_SETMASK, old)

    @staticmethod
    def kill_group(child, sig):
        try:
            os.killpg(child.pid, sig)
        except ProcessLookupError:
            return False
        return True

    @staticmethod
    def status(child):
        return os.waitid(os.P_PID, child.pid, os.WEXITED | os.WNOHANG | os.WNOWAIT)

    def stop(self, child):
        # Keep the leader unreaped until all signals have been sent.
        self.kill_group(child, signal.SIGTERM)
        deadline = time.monotonic() + 15
        while self.status(child) is None and time.monotonic() < deadline:
            time.sleep(.1)
        self.kill_group(child, signal.SIGKILL)
        child.wait(timeout=5)
        require(not self.kill_group(child, 0), f'Process group still exists: {child.pid}')
        self.children.remove(child)

    def tooling(self, executable, *args, data=''):
        self.command_count += 1
        out_path = self.work / f'command-{self.command_count}.out'
        err_path = out_path.with_suffix('.err')
        with (tempfile.TemporaryFile(mode='w+', dir=self.work) as source,
              out_path.open('w') as output, err_path.open('w') as errors):
            source.write(data)
            source.seek(0)
            child = self.spawn([str(executable), *map(str, args)], stdin=source, stdout=output,
                               stderr=errors)
            deadline = time.monotonic() + 45
            while (status := self.status(child)) is None and time.monotonic() < deadline:
                time.sleep(.1)
            self.stop(child)
        text = out_path.read_text()
        require(status is not None and status.si_code == os.CLD_EXITED and status.si_status == 0,
                f'{executable} failed or timed out:\n{text}\n{err_path.read_text()}')
        return text

    def tool(self, name, *args, data=''):
        return self.tooling(self.kafka / f'kafka-{name}.sh', *args, data=data)

    def start(self):
        with (self.work / 'broker.log').open('a') as log:
            self.broker = self.spawn([str(self.kafka / 'kafka-server-start.sh'), str(self.config)],
                                     stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT)
        deadline = time.monotonic() + 45
        while self.status(self.broker) is None and time.monotonic() < deadline:
            try:
                with socket.create_connection(('127.0.0.1', self.port), timeout=.2):
                    break
            except OSError:
                time.sleep(.2)
        else:
            raise RuntimeError('Broker did not start:\n' + (self.work / 'broker.log').read_text()[-6000:])
        text = self.tool('cluster', 'cluster-id', '--bootstrap-server', self.bootstrap)
        require(re.findall(r'^Cluster ID:\s*(\S+)\s*$', text, re.M) == [self.cluster],
                f'Wrong broker cluster: {text}')

    def restart(self):
        broker = self.broker
        if broker is None:
            raise RuntimeError('No broker to restart')
        self.stop(broker)
        require(broker.returncode in (0, 143, -signal.SIGTERM),
                f'Broker did not stop normally: {broker.returncode}')
        self.start()

    def create(self, topic, policy):
        configs = ['--config', 'retention.ms=-1'] if policy == 'delete' else [
            '--config', 'min.compaction.lag.ms=86400000']
        self.tool('topics', '--bootstrap-server', self.bootstrap, '--create', '--topic', topic,
                  '--partitions', 1, '--replication-factor', 1, '--config',
                  'cleanup.policy=' + policy, *configs)
        info = self.tool('topics', '--bootstrap-server', self.bootstrap, '--describe', '--topic', topic)
        require(re.search(r'\bcleanup\.policy=' + policy + r'(?=[,\s]|$)', info),
                f'Missing {policy} policy: {info}')

    def put(self, topic, *records):
        self.tool('console-producer', '--bootstrap-server', self.bootstrap, '--topic', topic,
                  '--sync', '--producer-property', 'acks=all', '--property', 'parse.key=true',
                  '--property', 'null.marker=' + NULL,
                  data=''.join(encode(*record) for record in records))

    def offset(self, topic, timestamp):
        out = self.tool('get-offsets', '--bootstrap-server', self.bootstrap, '--topic', topic,
                        '--time', timestamp)
        offsets = re.findall(r'^' + re.escape(topic) + r':0:(\d+)$', out, re.M)
        require(len(offsets) == 1, f'Unexpected offsets: {out}')
        return int(offsets[0])

    def read(self, topic):
        begin, end = self.offset(topic, -2), self.offset(topic, -1)
        require(0 <= end - begin <= 10, f'Unexpected fixture bounds for {topic}: {begin}:{end}')
        if end == begin:
            return (begin, end), []
        text = self.tool('console-consumer', '--bootstrap-server', self.bootstrap, '--topic', topic,
                         '--partition', 0, '--offset', begin, '--max-messages', end - begin,
                         '--timeout-ms', 10000, '--property', 'print.key=true',
                         '--property', 'null.literal=' + NULL)
        records = decode(text)
        require(len(records) == end - begin, f'Partial read of {topic}: {text}')
        return (begin, end), records

    def prune_parent(self):
        request = self.work / 'prune.json'
        request.write_text(json.dumps({'version': 1, 'partitions': [
            {'topic': DISCOVERY, 'partition': 0, 'offset': 1}]}))
        self.tool('delete-records', '--bootstrap-server', self.bootstrap, '--offset-json-file', request)
        require(self.read(DISCOVERY) == ((1, 2), [('child', CHILD)]),
                'Discovery did not lose exactly the synthetic parent record')

    def attempt_resume(self):
        require(self.read(DISCOVERY) == ((1, 2), [('child', CHILD)]), 'Discovery changed')
        evidence = replay(self.read(STATE)[1])
        checkpoint = admitted_checkpoint(CHILD, evidence)
        require(checkpoint == CHECKPOINT, 'Did not resume from expected original checkpoint')
        self.put(RESULTS, ('child', OUTPUT))
        self.put(STATE, ('checkpoint', ADVANCED))

    def exercise(self, bring_up_loopback):
        if bring_up_loopback:
            self.tooling('ip', 'link', 'set', 'lo', 'up')
        with socket.socket() as broker, socket.socket() as controller:
            broker.bind(('127.0.0.1', free_port()))
            controller.bind(('127.0.0.1', free_port()))
            self.port = broker.getsockname()[1]
            controller_port = controller.getsockname()[1]
            broker.listen()
            with socket.create_connection(broker.getsockname(), timeout=1):
                pass
        self.bootstrap = f'127.0.0.1:{self.port}'
        self.config = self.work / 'server.properties'
        self.config.write_text(f'''process.roles=broker,controller
node.id=1
controller.quorum.voters=1@127.0.0.1:{controller_port}
listeners=PLAINTEXT://{self.bootstrap},CONTROLLER://127.0.0.1:{controller_port}
advertised.listeners=PLAINTEXT://{self.bootstrap}
listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
controller.listener.names=CONTROLLER
inter.broker.listener.name=PLAINTEXT
log.dirs={self.work}/data
num.partitions=1
num.network.threads=2
num.io.threads=4
auto.create.topics.enable=false
''')
        self.cluster = self.tool('storage', 'random-uuid').strip()
        require(re.fullmatch(r'[A-Za-z0-9_-]{22}', self.cluster), 'Invalid generated cluster ID')
        self.tool('storage', 'format', '-t', self.cluster, '-c', self.config)
        self.start()
        self.create(DISCOVERY, 'delete')
        self.create(STATE, 'compact')
        self.create(RESULTS, 'delete')
        self.put(DISCOVERY, ('parent', PARENT_DISCOVERY), ('child', CHILD))
        self.put(STATE, ('checkpoint', CHECKPOINT), ('parent', PARENT))
        require(self.read(DISCOVERY) == ((0, 2), [('parent', PARENT_DISCOVERY), ('child', CHILD)]),
                'Initial discovery not present')
        self.prune_parent()
        self.restart()
        require(self.read(STATE) == ((0, 2), [('checkpoint', CHECKPOINT), ('parent', PARENT)]),
                'Checkpoint or empty-parent completion did not persist')
        self.attempt_resume()
        expected_results = ((0, 1), [('child', OUTPUT)])
        require(self.read(RESULTS) == expected_results, 'Expected one resumed child output')
        print('PASS: discovery parent pruned; persisted checkpoint and empty-parent completion admitted child after broker restart')

        self.put(STATE, ('parent', None))
        self.restart()
        before = self.read(STATE)
        require(before == ((0, 4), [('checkpoint', CHECKPOINT), ('parent', PARENT),
                                    ('checkpoint', ADVANCED), ('parent', None)]),
                'Negative fixture must preserve advanced checkpoint and tombstone parent completion')
        try:
            self.attempt_resume()
        except Halt as exc:
            require(str(exc) == 'missing or invalid parent completion', f'Wrong halt reason: {exc}')
        else:
            raise RuntimeError('Missing parent completion admitted child')
        require(self.read(STATE) == before and self.read(RESULTS) == expected_results,
                'Halt advanced checkpoint or emitted output')
        print('PASS: missing parent evidence halted after restart; output and checkpoint unchanged')


def interrupted(sig, _frame):
    raise SystemExit(128 + sig)


def main():
    bring_up = setup_required(os.environ.get('RETENTION_IT_MODE', ''))
    for sig in SIGNALS:
        signal.signal(sig, interrupted)
    work = Path(tempfile.mkdtemp(prefix='retention-restart.'))
    supervisor = Supervisor(work)
    try:
        supervisor.exercise(bring_up)
    finally:
        for sig in SIGNALS:
            signal.signal(sig, signal.SIG_IGN)
        clean = True
        for child in reversed(supervisor.children[:]):
            try:
                supervisor.stop(child)
            except (RuntimeError, OSError, subprocess.TimeoutExpired) as exc:
                clean = False
                print(f'Process cleanup failed: {exc}', file=sys.stderr)
        if clean:
            shutil.rmtree(work)
        else:
            raise RuntimeError(f'Could not verify process cleanup; leaving scratch {work}')


if __name__ == '__main__':
    main()
