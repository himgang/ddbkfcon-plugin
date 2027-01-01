#!/usr/bin/env python3
"""Opt-in, isolated real Kafka Connect lifecycle check; never contacts AWS."""
import json
import os
from pathlib import Path
import shlex
import signal
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
import uuid

ROOT = Path(__file__).resolve().parent.parent
CLASS = 'io.github.himgang.ddbkfcon.connector.DdbSourceConnector'
NAME = 'fail-closed-check'
TIMEOUT = int(os.environ.get('SMOKE_TIMEOUT', '180'))


def check_plugins(data):
    if not any(p.get('class') == CLASS for p in data):
        raise AssertionError('connector missing from plugin discovery')


def check_status(data):
    connector = data['connector']
    if connector['state'] != 'FAILED':
        raise AssertionError(f"connector state is {connector['state']}")
    trace = connector.get('trace', '')
    if not all(word in trace for word in ('coordination', 'checkpointing', 'not implemented')):
        raise AssertionError(trace)
    if data['tasks']:
        raise AssertionError(f"unexpected tasks: {data['tasks']}")


def main():
    compose = shlex.split(os.environ.get('COMPOSE_COMMAND', 'docker compose'))
    if not compose:
        raise ValueError('COMPOSE_COMMAND must not be empty')
    if TIMEOUT <= 0:
        raise ValueError('SMOKE_TIMEOUT must be positive')
    subprocess.run(['docker', 'info'], stdout=subprocess.DEVNULL, check=True, timeout=30)
    subprocess.run(compose + ['version'], stdout=subprocess.DEVNULL, check=True, timeout=30)
    signal.signal(signal.SIGTERM, lambda *_: (_ for _ in ()).throw(KeyboardInterrupt()))
    project = 'ddbsmoke' + uuid.uuid4().hex[:12]
    started = False
    with tempfile.TemporaryDirectory(prefix='ddb-connect-smoke-') as temp:
        plugin = Path(temp) / 'plugins' / 'ddb'
        plugin.mkdir(parents=True)
        # Docker containers must traverse the temporary parent directory.
        os.chmod(temp, 0o755)
        env = os.environ.copy()
        env['PLUGIN_DIR'] = str(plugin.parent)
        cmd = compose + ['-p', project, '-f', str(ROOT / 'integration-tests/compose.yaml')]
        def run(args, **kwargs):
            return subprocess.run(args, cwd=ROOT, env=env, check=True, timeout=600, **kwargs)
        def dc(*args, **kwargs):
            return run(cmd + list(args), **kwargs)
        try:
            run(['mvn', '-B', 'verify'])
            run(['mvn', '-B', '-f', 'ddbkfcon-connector/pom.xml', 'validate',
                 'org.apache.maven.plugins:maven-dependency-plugin:3.7.0:copy-dependencies',
                 '-DincludeScope=runtime', '-DoutputDirectory=' + str(plugin)])
            import shutil
            jars = list((ROOT / 'ddbkfcon-connector/target').glob('ddbkfcon-connector-*.jar'))
            jars = [x for x in jars if not x.name.endswith(('-sources.jar', '-javadoc.jar', '-tests.jar'))]
            if len(jars) != 1:
                raise RuntimeError(f'expected exactly one connector jar, found {jars}')
            shutil.copy2(jars[0], plugin)
            started = True
            dc('up', '-d')
            cid = dc('ps', '-q', 'connect', capture_output=True, text=True).stdout.strip()
            address = run(['docker', 'inspect', '-f', '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}', cid], capture_output=True, text=True).stdout.strip()
            if not address:
                raise RuntimeError('Connect container has no network address')
            base = f'http://{address}:8083'
            opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
            def request(method, path, payload=None):
                body = json.dumps(payload).encode() if payload is not None else None
                req = urllib.request.Request(base + path, data=body, method=method, headers={'Content-Type': 'application/json'})
                with opener.open(req, timeout=30 if method == 'POST' else 3) as response:
                    data = response.read()
                    return json.loads(data) if data else None
            deadline = time.monotonic() + TIMEOUT
            while True:
                try:
                    check_plugins(request('GET', '/connector-plugins'))
                    request('GET', '/connectors')
                    break
                except (OSError, ValueError, AssertionError):
                    if time.monotonic() >= deadline:
                        raise RuntimeError('timed out waiting for connector discovery')
                    time.sleep(2)
            print('PASS: connector discovered', flush=True)
            request('POST', '/connectors', {'name': NAME, 'config': {
                'connector.class': CLASS, 'tasks.max': '1', 'stream.arn': 'arn:example:stream',
                'aws.region': 'us-east-1', 'destination.topic': 'events'}})
            deadline = time.monotonic() + TIMEOUT
            while True:
                try:
                    status = request('GET', f'/connectors/{NAME}/status')
                    if status['connector']['state'] == 'FAILED':
                        check_status(status)
                        break
                except (OSError, KeyError, ValueError):
                    pass
                if time.monotonic() >= deadline:
                    raise RuntimeError('timed out waiting for FAILED connector')
                time.sleep(2)
            print('PASS: FAILED with coordination/checkpointing diagnostic and no tasks', flush=True)
            request('DELETE', f'/connectors/{NAME}')
            deadline = time.monotonic() + TIMEOUT
            while True:
                if NAME not in request('GET', '/connectors'):
                    break
                if time.monotonic() >= deadline:
                    raise RuntimeError('timed out waiting for connector deletion')
                time.sleep(2)
            print('PASS: connector deletion verified', flush=True)
        except BaseException:
            if started:
                subprocess.run(cmd + ['logs', '--tail', '60'], cwd=ROOT, env=env, timeout=60, check=False)
            raise
        finally:
            if started:
                dc('down', '--volumes', '--remove-orphans')


if __name__ == '__main__':
    try:
        main()
    except (Exception, KeyboardInterrupt) as exc:
        print(f'SMOKE FAILED: {exc}', file=sys.stderr)
        sys.exit(1)
