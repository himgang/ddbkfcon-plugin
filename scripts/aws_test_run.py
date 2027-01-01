#!/usr/bin/env python3
"""Runs the supervised AWS test on this machine: Kafka, the connector and every step of the plan. See docs/aws-test-run.md.

It keeps everything in one new directory and never deletes it. Kafka and Connect listen on loopback only.
"""
import argparse
import json
import os
from pathlib import Path
import shutil
import signal
import subprocess
import sys
import time
from urllib.error import URLError

from build_supervised_plugin import CLASS, build
from connect_eos_env import worker_environment
from connect_eos_ledger_rollover import CONFIG, NAME, TOPIC, deploy, stopped
from connect_eos_rest import ConnectRest
from free_port import free_port

UNIT = 'ddbkfcon-aws-test'
FREE_READS, MAX_READS = 2_500_000, 2_000_000
# What an outage of the network or of AWS looks like. Nothing was lost, so the worker may be started again.
OUTAGES = ('Streams reads kept failing', 'Shard coordination has failed since', 'Streams client failed')
MAX_OUTAGES = 10
REFUSED = 'DynamoDB can delete them after 24 hours'
# Keys, writes a second and seconds for the writer.
LOADS = {'listing': (4, 5, 30), 'steady': (20, 10, 3600), 'crash': (20, 10, 3600), 'throttle': (6, 50, 300),
         'shards': (20, 2, 32400), 'after-idle': (4, 5, 30), 'unread': (4, 5, 30)}
QUICK = {'listing': (4, 10, 5), 'steady': (6, 15, 20), 'crash': (6, 15, 75), 'throttle': (6, 50, 10),
         'shards': (6, 15, 15), 'after-idle': (4, 10, 5), 'unread': (4, 10, 5)}
IDLE = OFFLINE = 24 * 3600


class Contradiction(Exception):
    """The test found something that must not happen. The run stops for good."""


class Interrupted(Exception):
    """The step could not finish, but nothing wrong was found. It can be run again."""


class Runner:
    STEPS = ('listing', 'steady', 'crash', 'throttle', 'shards', 'idle', 'offline')

    def __init__(self, directory):
        self.dir = Path(directory).resolve()
        self.file = self.dir / 'state.json'
        self.state = json.loads(self.file.read_text())
        self.quick = self.state['endpoint'] is not None
        self.kafka = self.state['kafka']
        self.children, self.offsets, self.reads, self.active = {}, {}, 0, 'worker'
        self.loads = QUICK if self.quick else LOADS
        self.interval = 5 if self.quick else 300

    # State and report

    def save(self, **changes):
        self.state.update(changes)
        temporary = self.file.with_suffix('.tmp')
        temporary.write_text(json.dumps(self.state, indent=1))
        temporary.replace(self.file)

    def report(self, text):
        line = time.strftime('%Y-%m-%dT%H:%M:%SZ ', time.gmtime()) + text
        print(line, flush=True)
        with (self.dir / 'report.log').open('a') as output:
            output.write(line + '\n')

    # Processes

    def env(self, profile):
        env = worker_environment(os.environ) | {'JAVA_HOME': self.state['java_home'], 'PATH': self.state['path'],
                                                'KAFKA_HEAP_OPTS': '-Xms256m -Xmx1g'}
        if self.quick:
            return env | {'AWS_ENDPOINT_URL': self.state['endpoint'], 'AWS_ACCESS_KEY_ID': 'fake',
                          'AWS_SECRET_ACCESS_KEY': 'fake'}
        return env | {'AWS_PROFILE': profile, 'AWS_EC2_METADATA_DISABLED': 'true'}

    def spawn(self, name, command, profile='reader', log=None):
        logs = self.dir / 'logs' / name
        logs.mkdir(parents=True, exist_ok=True)
        with (self.dir / (log or name + '.log')).open('a') as output:
            process = subprocess.Popen(command, stdin=subprocess.DEVNULL, stdout=output, stderr=subprocess.STDOUT,
                                       start_new_session=True, env=self.env(profile) | {'LOG_DIR': str(logs)})
        self.children[name] = process
        return process

    def end(self, name, *, kill=False):
        process = self.children.pop(name, None)
        if process is None:
            return
        for sig, wait in (((signal.SIGTERM, 90),) if not kill else ()) + ((signal.SIGKILL, 30),):
            try:
                os.killpg(process.pid, signal.SIGCONT)
                os.killpg(process.pid, sig)
                process.wait(wait)
                return
            except ProcessLookupError:
                process.wait()
                return
            except subprocess.TimeoutExpired:
                self.report(f'{name} did not stop within {wait} seconds')

    def end_all(self):
        for name in sorted(self.children, key=lambda name: name == 'broker'):
            self.end(name)

    def java(self, tool, *args):
        return ['java', '-cp', f'{self.kafka}/libs/*:{self.dir}/plugins/{NAME}/*',
                f'io.github.himgang.ddbkfcon.connector.{tool}', *map(str, args)]

    def tool(self, name, *args, timeout=900):
        done = subprocess.run(self.java(name, *args), env=self.env('reader'), capture_output=True, text=True,
                              timeout=timeout, stdin=subprocess.DEVNULL)
        text = '\n'.join(line for line in (done.stdout + done.stderr).splitlines()
                         if not line.startswith(('Picked up', 'log4j', 'SLF4J')))
        with (self.dir / 'tools.log').open('a') as output:
            output.write(f'{name}: exit {done.returncode}\n{text}\n')
        if 'FAILED: ' in text:
            raise Contradiction(f'{name}: {text[text.index("FAILED: "):].splitlines()[0]}')
        return done.returncode, text

    def start_broker(self):
        self.spawn('broker', [self.kafka + '/bin/kafka-server-start.sh', str(self.dir / 'server.properties')])

        def cluster():
            done = subprocess.run([self.kafka + '/bin/kafka-cluster.sh', 'cluster-id', '--bootstrap-server',
                                   self.state['bootstrap']], env=self.env('reader'), capture_output=True, text=True, timeout=30)
            return self.state['cluster'] in done.stdout
        self.wait(cluster, 'the Kafka broker', 120)

    def start_worker(self, name=None):
        name = name or self.active
        self.spawn(name, [self.kafka + '/bin/connect-distributed.sh', str(self.dir / f'{name}.properties')])
        self.wait(lambda: self.request('/', name=name), 'the Connect worker', 180)

    def request(self, path, method='GET', data=None, *, name=None):
        return ConnectRest(self.state['ports'][name or self.active]).request(path, method, data, timeout=30)

    def wait(self, check, label, limit):
        deadline, last = time.monotonic() + limit, None
        while time.monotonic() < deadline:
            for name in ('broker', self.active):
                if name in self.children and self.children[name].poll() is not None:
                    raise Interrupted(f'{name} exited while waiting for {label}; see {self.dir}/{name}.log')
            try:
                if last := check():
                    return last
            except (URLError, OSError, subprocess.TimeoutExpired) as error:
                last = error
            time.sleep(1)
        raise Interrupted(f'Timed out waiting for {label}: {last!r}')

    # Checks

    def status(self):
        try:
            return self.request(f'/connectors/{NAME}/status')
        except (URLError, OSError):
            return None

    @staticmethod
    def running(status):
        return bool(status) and len(status['tasks']) == 2 and all(
            row['state'] == 'RUNNING' for row in (status['connector'], *status['tasks']))

    def health(self):
        """Starts the worker again after an outage. Any other failure ends the test."""
        for name in ('broker', self.active):
            if self.children[name].poll() is not None:
                raise Interrupted(f'{name} exited; see {self.dir}/{name}.log')
        status = self.status()
        failed = [row.get('trace', '') for row in (status['connector'], *status['tasks'])
                  if row['state'] == 'FAILED'] if status else []
        if not failed:
            return
        with (self.dir / 'failures.log').open('a') as output:
            output.write('\n'.join(failed) + '\n')
        if not all(any(outage in trace for outage in OUTAGES) for trace in failed):
            raise Contradiction('The connector halted: ' + failed[0].splitlines()[0])
        outages = self.state['outages'] + 1
        self.save(outages=outages)
        self.report(f'OUTAGE {outages}: {failed[0].splitlines()[0]}')
        if outages > MAX_OUTAGES:
            raise Interrupted('Too many outages')
        self.end(self.active)
        self.start_worker()
        self.healthy()

    def healthy(self):
        self.wait(lambda: self.running(self.status()), 'a running connector and tasks', 300)

    def count_reads(self):
        for log in (*self.dir.glob('worker*.log'), self.dir / 'tools.log'):
            if not log.exists():
                continue
            with log.open('rb') as lines:
                lines.seek(self.offsets.get(log, 0))
                for line in lines:
                    if not line.endswith(b'\n'):
                        break
                    self.offsets[log] = self.offsets.get(log, 0) + len(line)
                    if line.startswith(b'STREAM READS '):
                        self.reads += int(line.split()[2])
        # Each task reports every 1,000 reads and when it stops, so a running or killed worker hides up to 2,000.
        total = self.reads + 2000 * (self.state['kills'] + 1)
        self.save(reads=total)
        if total > MAX_READS:
            raise Contradiction(f'{total} stream reads, close to the {FREE_READS} that are free each month')
        return total

    def journal(self, step):
        return self.dir / 'journals' / f'{step}-{self.state["attempt"]}'

    def output(self, step):
        """True once every confirmed change is in Kafka. Anything wrong raises."""
        code, text = self.tool('OutputCheck', self.dir / 'worker.properties', self.dir / 'connector.properties',
                               self.journal(step))
        self.last_output = [line for line in text.splitlines() if 'COMPLETE' in line or line.startswith('Delay')]
        if code not in (0, 3):
            self.report('The output check itself failed and will be repeated; see tools.log')
        return code == 0

    def write(self, step):
        self.journal(step).parent.mkdir(exist_ok=True)
        return self.spawn('writer', self.java('TestWriter', self.state['stream'], self.journal(step), *self.loads[step]),
                          'writer', log=f'writer-{step}.log')

    def finish_writing(self, step, *, each=lambda: None, check=True):
        writer = self.children['writer']
        due = time.monotonic() + self.interval
        while writer.poll() is None:
            each()
            if check and time.monotonic() >= due:
                self.health()
                self.output(step)
                self.count_reads()
                due = time.monotonic() + self.interval
            time.sleep(1)
        del self.children['writer']
        if writer.returncode:
            raise Interrupted(f'The writer failed; see {self.dir}/writer-{step}.log')

    def complete(self, step):
        deadline = time.monotonic() + (120 if self.quick else 900)
        while not self.output(step):
            self.health()
            if time.monotonic() > deadline:
                raise Contradiction(f'Changes are still missing after {step}: {self.last_output}')
            time.sleep(5)
        self.report(f'{step}: ' + '; '.join(self.last_output))

    def load(self, step, **options):
        self.write(step)
        self.finish_writing(step, **options)
        self.complete(step)

    # Steps

    def listing(self):
        """Before the connector reads anything."""
        self.write('listing')
        self.finish_writing('listing', check=False)
        time.sleep(10)
        self.read_stream()

    def read_stream(self):
        code, text = self.tool('StreamCheck', self.state['stream'], 'read', timeout=7200)
        for line in text.splitlines():
            if not line.startswith('STREAM READS'):
                self.report('stream: ' + line)
        if code:
            raise Interrupted('The stream check itself failed; see tools.log')

    def connect(self):
        if 'worker' in self.children or 'worker2' in self.children:
            return
        self.start_worker()
        if not self.state['submitted']:
            self.request('/connectors', 'POST', {'name': NAME, 'config': self.state['approved']})
            self.save(submitted=True)
        self.healthy()

    def steady(self):
        self.load('steady')

    def crash(self):
        done, due = [], [time.monotonic() + 10]
        pause = 10 if self.quick else 240

        def disturb():
            if time.monotonic() < due[0]:
                return
            if len(done) % 2 == 0:
                self.end(self.active, kill=True)
                self.save(kills=self.state['kills'] + 1)
                time.sleep(3)
                self.start_worker()
                done.append('kill')
            else:
                self.freeze()
                done.append('freeze')
            self.healthy()
            self.output('crash')
            due[0] = time.monotonic() + pause
        self.load('crash', each=disturb)
        self.report(f'crash: {done.count("kill")} workers killed, {done.count("freeze")} frozen and replaced')
        if len(done) < 2:
            raise Interrupted('The step was too short to kill and to freeze a worker')

    def freeze(self):
        """Another worker takes over while this one is frozen. Then the old one wakes and must not write."""
        old, new = self.active, 'worker2' if self.active == 'worker' else 'worker'
        self.start_worker(new)
        process = self.children[old]
        os.killpg(process.pid, signal.SIGSTOP)
        self.active = new
        self.wait(lambda: stopped(process.pid), 'a frozen worker', 10)
        address = f'127.0.0.1:{self.state["ports"][new]}'
        self.wait(lambda: self.running(status := self.status()) and all(
            row['worker_id'] == address for row in (status['connector'], *status['tasks'])), 'the replacement worker', 300)
        time.sleep(5 if self.quick else 60)
        os.killpg(process.pid, signal.SIGCONT)
        time.sleep(5 if self.quick else 60)
        self.end(old)

    def throttle(self):
        self.load('throttle')
        throttled = sum('Retrying change' in line for line in (self.dir / 'writer-throttle.log').read_text().splitlines())
        self.report(f'throttle: {throttled} repeated writes' if throttled else 'throttle: NOT OBSERVED, no write was refused')

    def shards(self):
        log = self.dir / f'shards-{self.state["attempt"]}.log'

        def watch():
            process = self.children.get('watch')
            if process is not None and process.poll() is None:
                return
            if log.exists() and 'FAILED: ' in log.read_text():
                raise Contradiction('StreamCheck: ' + log.read_text().split('FAILED: ')[1].splitlines()[0])
            time.sleep(2)
            self.spawn('watch', self.java('StreamCheck', self.state['stream'], 'watch', 0 if self.quick else 600), log=log.name)
        self.load('shards', each=watch)
        self.end('watch')
        # A new watcher lists every shard again, so count names.
        rows = [line.split() for line in log.read_text().splitlines() if ' shardId-' in line]
        names = {next(word for word in row if word.startswith('shardId-')) for row in rows}
        children = {row[2] for row in rows if row[1] == 'new' and row[-1] != 'null'}
        self.report(f'shards: {len(names)} seen, {len(children)} with a parent'
                    + ('' if children else '. NOT OBSERVED: a shard change'))
        # Nothing else may read the stream while it is checked.
        self.end(self.active)
        self.read_stream()
        self.start_worker()
        self.healthy()

    def idle(self):
        end = time.time() + (10 if self.quick else IDLE)
        while time.time() < end:
            self.health()
            self.count_reads()
            time.sleep(min(self.interval, 60))
        self.report('idle: no false halt')
        self.load('after-idle')

    def events(self):
        done = subprocess.run([self.kafka + '/bin/kafka-get-offsets.sh', '--bootstrap-server', self.state['bootstrap'],
                               '--topic', TOPIC], env=self.env('reader'), capture_output=True, text=True, timeout=60)
        if done.returncode or not done.stdout.strip():
            raise Interrupted('Cannot read the end of the output topic: ' + done.stderr[-300:])
        return done.stdout.strip()

    def offline(self):
        if self.quick:
            self.report('offline: SKIPPED, a quick run cannot wait a day')
            return
        if not self.state.get('offline_since'):
            # Changes that nothing has read yet, which DynamoDB may then delete.
            self.end(self.active)
            self.write('unread')
            self.finish_writing('unread', check=False)
            self.save(offline_since=time.time(), offline_events=self.events())
            self.report('offline: the connector is stopped and has unread changes')
        while time.time() < self.state['offline_since'] + OFFLINE:
            time.sleep(30)
        self.start_worker()

        def refused():
            status = self.status()
            return status and [task['trace'] for task in status['tasks'] if task['state'] == 'FAILED']
        traces = self.wait(refused, 'a task that refuses to read', 900)
        time.sleep(60)
        if not any(REFUSED in trace for trace in traces):
            raise Contradiction('A task failed for another reason: ' + traces[0].splitlines()[0])
        if self.events() != self.state['offline_events']:
            raise Contradiction('The connector wrote changes after a day offline')
        self.report('offline: the connector refused to read, and wrote nothing')

    def run(self, until):
        if self.state['halted']:
            raise SystemExit(f'This run stopped for good: {self.state["halted"]}\nKeep {self.dir} for the investigation.')
        for sig in (signal.SIGTERM, signal.SIGINT, signal.SIGHUP):
            signal.signal(sig, self.on_signal)
        try:
            self.start_broker()
            for step in self.STEPS[:self.STEPS.index(until) + 1]:
                if step in self.state['done']:
                    continue
                self.save(attempt=self.state['attempt'] + 1, step=step)
                if step not in ('listing', 'offline'):
                    self.connect()
                self.report(f'START {step}')
                getattr(self, step)()
                reads = self.count_reads()
                self.save(done=[*self.state['done'], step], step=None)
                self.report(f'PASS {step}. Stream reads so far: at most about {reads} of {FREE_READS} free')
            self.report(f'Every step up to {until} is done. Stopping Kafka and the connector.')
        except Contradiction as found:
            self.save(halted=str(found))
            self.report(f'STOPPED FOR GOOD: {found}')
            return 1
        except (Interrupted, subprocess.SubprocessError, OSError) as problem:
            self.report(f'INTERRUPTED, nothing wrong was found: {problem}')
            return 3
        finally:
            self.end_all()
        return 0

    def on_signal(self, *_):
        for sig in (signal.SIGTERM, signal.SIGINT, signal.SIGHUP):
            signal.signal(sig, signal.SIG_IGN)
        raise Interrupted('asked to stop')


def prepare(directory, stream, endpoint):
    root = Path(__file__).resolve().parent.parent
    work = Path(directory).resolve()
    parts = stream.split('/')
    if len(parts) != 4 or not parts[1].startswith('ddbkfcon-test-'):
        raise SystemExit('Expected the stream ARN of a table named ddbkfcon-test-*')
    if endpoint and not endpoint.startswith('http://127.0.0.1:'):
        raise SystemExit('An emulator must be on 127.0.0.1')
    if work.exists():
        raise SystemExit(f'{work} already exists')
    kafka, java_home = os.environ['KAFKA_HOME'], os.environ['JAVA_HOME']
    aws = shutil.which('aws')
    if not endpoint and not aws:
        raise SystemExit('The AWS CLI is not on the PATH')
    path = ':'.join([java_home + '/bin', *([str(Path(aws).parent)] if aws else []), '/usr/local/bin', '/usr/bin', '/bin'])
    if not endpoint:
        clock = subprocess.run(['timedatectl', 'show', '-p', 'NTPSynchronized', '--value'], capture_output=True, text=True)
        if clock.stdout.strip() != 'yes':
            raise SystemExit("This machine's clock is not synchronized. The age limit depends on it.")
        for profile in ('reader', 'writer'):
            identity = subprocess.run(['aws', 'sts', 'get-caller-identity', '--profile', profile, '--query', 'Arn', '--output', 'text'],
                                      env=worker_environment(os.environ), capture_output=True, text=True, timeout=60)
            if f'/{parts[1]}-{profile}/' not in identity.stdout:
                raise SystemExit(f'The profile {profile} is not the role {parts[1]}-{profile}: '
                                 + (identity.stderr or identity.stdout).strip())
    print(f'Directory: {work}\nStream: {stream}\nThis sets up Kafka here, records the first start and approves the '
          'connector for this stream.\nThe connector must then start within 23 hours.')
    if input('Type the table name to approve: ').strip() != parts[1]:
        raise SystemExit('Nothing was changed.')

    os.environ['PATH'] = path
    work.mkdir(parents=True)
    plugins = work / 'plugins'
    build(root, kafka, plugins / NAME)
    broker, controller = free_port(), free_port()
    server = work / 'server.properties'
    server.write_text(f'''process.roles=broker,controller
node.id=1
controller.quorum.voters=1@127.0.0.1:{controller}
listeners=PLAINTEXT://127.0.0.1:{broker},CONTROLLER://127.0.0.1:{controller}
advertised.listeners=PLAINTEXT://127.0.0.1:{broker}
listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
controller.listener.names=CONTROLLER
inter.broker.listener.name=PLAINTEXT
log.dirs={work}/data
num.partitions=1
log.retention.hours=-1
offsets.topic.replication.factor=1
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
auto.create.topics.enable=false
''')
    cluster = subprocess.check_output([kafka + '/bin/kafka-storage.sh', 'random-uuid'], text=True).split()[-1]
    with (work / 'format.log').open('w') as output:
        subprocess.check_call([kafka + '/bin/kafka-storage.sh', 'format', '-t', cluster, '-c', str(server)],
                              stdout=output, stderr=subprocess.STDOUT)
    state = {'stream': stream, 'endpoint': endpoint, 'kafka': kafka, 'java_home': java_home, 'path': path,
             'bootstrap': f'127.0.0.1:{broker}', 'cluster': cluster, 'done': [], 'step': None, 'attempt': 0, 'submitted': False,
             'halted': None, 'outages': 0, 'kills': 0, 'reads': 0}
    (work / 'state.json').write_text(json.dumps(state))
    runner = Runner(work)
    runner.active = 'none'
    try:
        runner.start_broker()
        config = {**CONFIG, 'connector.class': CLASS, 'stream.arn': stream}
        deployed = deploy(kafka, work, state['bootstrap'], cluster, plugins, config, subprocess.check_call)
    finally:
        runner.end_all()
    text = deployed.properties.read_text()
    (work / 'worker2.properties').write_text(text.replace(f':{deployed.port}\n', f':{deployed.second_port}\n'))
    runner.save(approved=deployed.approved, ports={'worker': deployed.port, 'worker2': deployed.second_port},
                prepared=time.time())
    runner.report('Prepared and approved')


def show(directory):
    state = json.loads((Path(directory) / 'state.json').read_text())
    print(f'Done: {", ".join(state["done"]) or "nothing"}. Now: {state["step"] or "no step"}. '
          f'Outages: {state["outages"]}. Stream reads: at most about {state["reads"]} of {FREE_READS} free')
    if state['halted']:
        print('STOPPED FOR GOOD: ' + state['halted'])
    print('\n'.join((Path(directory) / 'report.log').read_text().splitlines()[-15:]))


def start(directory, until):
    """Hands the run to systemd, so that it outlives this terminal."""
    if json.loads((Path(directory) / 'state.json').read_text())['endpoint'] is None and shutil.which('loginctl'):
        linger = subprocess.run(['loginctl', 'show-user', str(os.getuid()), '-p', 'Linger', '--value'],
                                capture_output=True, text=True).stdout.strip()
        if linger != 'yes':
            raise SystemExit('Run "loginctl enable-linger" first, or logging out would stop the test.')
    subprocess.check_call(['systemd-run', '--user', '--collect', f'--unit={UNIT}', '--property=KillMode=mixed',
                           '--property=TimeoutStopSec=300', f'--setenv=PATH={os.environ["PATH"]}', sys.executable,
                           str(Path(__file__).resolve()), 'run', str(Path(directory).resolve()), '--until', until])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest='command', required=True)
    for name in ('prepare', 'run', 'start', 'status', 'stop'):
        command = commands.add_parser(name)
        if name != 'stop':
            command.add_argument('directory')
        if name == 'prepare':
            command.add_argument('stream')
            command.add_argument('--emulator', help='test only: an emulator on 127.0.0.1, with short steps')
        if name in ('run', 'start'):
            command.add_argument('--until', choices=Runner.STEPS, required=True)
    args = parser.parse_args()
    os.umask(0o077)
    if args.command == 'prepare':
        prepare(args.directory, args.stream, args.emulator)
    elif args.command == 'run':
        raise SystemExit(Runner(args.directory).run(args.until))
    elif args.command == 'start':
        start(args.directory, args.until)
    elif args.command == 'status':
        show(args.directory)
    else:
        subprocess.check_call(['systemctl', '--user', 'stop', UNIT])


if __name__ == '__main__':
    main()
