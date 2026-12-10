#!/usr/bin/env python3
"""Trusted-code test supervisor; network namespace is not a sandbox.

The filesystem and host Unix sockets remain accessible. Descendants can escape
process groups, and neither disk use nor complete cleanup is guaranteed.
"""
import os
import re
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time

SIGNALS = (signal.SIGTERM, signal.SIGINT, signal.SIGHUP)
children = []
work = None

def interrupted(sig, frame):
    raise SystemExit(128 + sig)

for sig in SIGNALS:
    signal.signal(sig, interrupted)

def spawn(args, **kwargs):
    # A pending termination cannot interrupt Popen before the child is tracked.
    old = signal.pthread_sigmask(signal.SIG_BLOCK, SIGNALS)
    try:
        def child_unblock():
            signal.pthread_sigmask(signal.SIG_SETMASK, old)
        process = subprocess.Popen(args, start_new_session=True, preexec_fn=child_unblock, **kwargs)
        children.append(process)
        return process
    finally:
        signal.pthread_sigmask(signal.SIG_SETMASK, old)

def exited(process):
    return os.waitid(os.P_PID, process.pid, os.WEXITED | os.WNOHANG | os.WNOWAIT) is not None

def run(args, **kwargs):
    process = spawn(args, **kwargs)
    while not exited(process):
        time.sleep(.1)
    status = os.waitid(os.P_PID, process.pid, os.WEXITED | os.WNOWAIT)
    if status.si_code != os.CLD_EXITED or status.si_status:
        raise SystemExit(f'{args[0]} failed: {status.si_status}')
    return process

def stop_all():
    for sig in SIGNALS:
        signal.signal(sig, signal.SIG_IGN)
    # Leaders remain unreaped so their group IDs cannot be recycled.
    for sig in (signal.SIGTERM, signal.SIGKILL):
        for process in reversed(children):
            try:
                os.killpg(process.pid, sig)
            except ProcessLookupError:
                pass
        if sig == signal.SIGTERM and children:
            time.sleep(2)
    deadline = time.monotonic() + 5
    all_reaped = True
    for process in children:
        try:
            process.wait(timeout=max(0, deadline - time.monotonic()))
        except subprocess.TimeoutExpired:
            all_reaped = False
            print(f'Could not reap process {process.pid} before cleanup deadline', file=sys.stderr)
    return all_reaped

try:
    own = os.readlink('/proc/self/ns/net')
    host = os.environ.get('OFFSET_IT_OUTSIDE_NETNS', '')
    if not re.fullmatch(r'net:\[\d+\]', own) or not re.fullmatch(r'net:\[\d+\]', host) or own == host:
        raise SystemExit('Refusing to run outside a separate network namespace')
    if [name for _, name in socket.if_nameindex()] != ['lo']:
        raise SystemExit('Refusing network namespace with non-loopback interfaces')
    root = sys.argv[1]
    kafka = os.environ['KAFKA_HOME']
    old = signal.pthread_sigmask(signal.SIG_BLOCK, SIGNALS)
    try:
        work = tempfile.mkdtemp(prefix='offset-broker-it.')
    finally:
        signal.pthread_sigmask(signal.SIG_SETMASK, old)
    run(['timeout', '-k', '2s', '10s', 'ip', 'link', 'set', 'lo', 'up'])
    with socket.socket() as a, socket.socket() as b:
        a.bind(('127.0.0.1', 0)); b.bind(('127.0.0.1', 0))
        broker, controller = a.getsockname()[1], b.getsockname()[1]
    config = os.path.join(work, 'server.properties')
    with open(config, 'w') as f:
        f.write(f'''process.roles=broker,controller
node.id=1
controller.quorum.voters=1@127.0.0.1:{controller}
listeners=PLAINTEXT://127.0.0.1:{broker},CONTROLLER://127.0.0.1:{controller}
advertised.listeners=PLAINTEXT://127.0.0.1:{broker}
listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
controller.listener.names=CONTROLLER
inter.broker.listener.name=PLAINTEXT
log.dirs={work}/data
num.partitions=1
offsets.topic.replication.factor=1
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
group.initial.rebalance.delay.ms=0
auto.create.topics.enable=false
''')
    os.environ['KAFKA_HEAP_OPTS'] = '-Xms128m -Xmx512m'
    os.environ['MAVEN_OPTS'] = os.environ.get('MAVEN_OPTS', '') + ' -Duser.home=' + os.environ['HOME']
    os.environ['LOG_DIR'] = os.path.join(work, 'logs')
    os.mkdir(os.environ['LOG_DIR'])
    cluster_path = os.path.join(work, 'cluster-id')
    with open(cluster_path, 'w') as output:
        run(['timeout', '-k', '10s', '30s', kafka + '/bin/kafka-storage.sh', 'random-uuid'], stdout=output)
    with open(cluster_path) as f:
        cluster = f.read().strip()
    if not cluster:
        raise SystemExit('Empty cluster ID')
    with open(os.path.join(work, 'format.log'), 'w') as output:
        run(['timeout', '-k', '10s', '30s', kafka + '/bin/kafka-storage.sh', 'format', '-t', cluster, '-c', config], stdout=output, stderr=subprocess.STDOUT)
    with open(os.path.join(work, 'broker.log'), 'w') as log:
        child = spawn([kafka + '/bin/kafka-server-start.sh', config], stdout=log, stderr=subprocess.STDOUT)
        ready = False
        for _ in range(90):
            if exited(child):
                break
            try:
                with socket.create_connection(('127.0.0.1', broker), timeout=.2):
                    ready = True
                    break
            except OSError:
                time.sleep(1)
        if not ready or exited(child):
            log.flush()
            with open(os.path.join(work, 'broker.log')) as f:
                print(f.read(), file=sys.stderr)
            raise SystemExit('Broker did not start')
        maven = spawn(['timeout', '-k', '10s', '180s', 'mvn', '-pl', 'ddbkfcon-connector', '-Dtest=KafkaOffsetBrokerIT', '-Doffset.it.bootstrap=127.0.0.1:' + str(broker), '-Doffset.it.cluster.id=' + cluster, '-Doffset.it.outside.netns=' + host, 'test'], cwd=root)
        while not exited(maven):
            if exited(child):
                raise SystemExit('Broker exited during test')
            time.sleep(.2)
        status = os.waitid(os.P_PID, maven.pid, os.WEXITED | os.WNOWAIT)
        if exited(child):
            raise SystemExit('Broker exited during test')
        raise SystemExit(status.si_status if status.si_code == os.CLD_EXITED else 128 + status.si_status)
finally:
    reaped = stop_all()
    if work is not None and reaped:
        shutil.rmtree(work)
    elif work is not None:
        print(f'Leaving temporary data at {work}: a child was not reaped', file=sys.stderr)
