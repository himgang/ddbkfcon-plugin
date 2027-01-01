"""Runs the AWS test runner itself, with short steps, against an emulator."""
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import time

from connect_eos_ledger_rollover import NAME, TOPIC
from connect_eos_rehearsal import create_table


def exercise(root, kafka, work, run, emulator, *, exactly_once=True):
    endpoint = f'http://127.0.0.1:{emulator}'
    stream = create_table(endpoint)
    directory = Path(work).resolve() / 'run'
    script = [sys.executable, str(Path(root) / 'scripts/aws_test_run.py')]

    def call(status, text, *args, typed='', limit=600):
        done = subprocess.run([*script, *map(str, args)], input=typed, capture_output=True, text=True, timeout=limit)
        output = done.stdout + done.stderr
        if done.returncode != status or text not in output:
            logs = '\n'.join(f'== {log.name}\n' + '\n'.join(log.read_text(errors='replace').splitlines()[-25:])
                             for log in sorted(directory.glob('*.log')))
            raise AssertionError(f'Expected {status} and {text!r} from {args}:\n{output}\n{logs}')
        print(output, flush=True)

    delivery = 'exactly-once' if exactly_once else 'at-least-once'
    prepare = ('prepare', directory, stream, '--delivery', delivery, '--emulator', endpoint)
    call(1, 'Expected the stream ARN', 'prepare', directory, stream.replace('ddbkfcon-test-', 'orders-'), '--delivery', delivery,
         '--emulator', endpoint)
    call(1, 'Nothing was changed', *prepare, typed='wrong\n')
    call(0, 'Prepared and approved', *prepare, typed=stream.split('/')[1] + '\n')
    call(1, 'already exists', *prepare)
    call(0, 'PASS steady', 'run', directory, '--until', 'steady')

    # Stopping in the middle of a step is not a failure, and leaves nothing running.
    process = subprocess.Popen([*script, 'run', str(directory), '--until', 'crash'], stdout=subprocess.PIPE, text=True)
    for line in process.stdout:
        if 'START crash' in line:
            break
    time.sleep(8)
    process.send_signal(signal.SIGTERM)
    rest = process.communicate(timeout=200)[0]
    if process.returncode != 3 or 'nothing wrong was found: asked to stop' not in rest:
        raise AssertionError(f'Unexpected stop: {process.returncode} {rest!r}')
    left = [pid.name for pid in Path('/proc').glob('[0-9]*')
            if str(directory).encode() in ((pid / 'cmdline').read_bytes() if (pid / 'cmdline').exists() else b'')]
    if left:
        raise AssertionError(f'Processes left running: {left}')
    print('STOPPED: in the middle of a step, with nothing left running', flush=True)

    call(0, 'Every step up to offline is done', 'run', directory, '--until', 'offline', limit=900)
    state = json.loads((directory / 'state.json').read_text())
    if state['halted'] or state['kills'] < 1 or not 100 < state['reads'] < 100_000:
        raise AssertionError(f'Unexpected state: {state!r}')

    # A duplicate in Kafka must end the run for good, unless the connector may repeat changes.
    state['done'] = ['listing']
    (directory / 'state.json').write_text(json.dumps(state))
    planted = directory / 'planted.py'
    planted.write_text(f'''import subprocess, sys
sys.path.insert(0, {str(Path(root) / 'scripts')!r})
import aws_test_run as runner
original = runner.Runner.complete
def complete(self, step):
    original(self, step)
    subprocess.check_call(['java', '-cp', '{kafka}/libs/*:{work}/classes', 'io.github.himgang.ddbkfcon.connector.RepeatLast',
                           self.state['bootstrap'], {TOPIC!r}])
    original(self, step)
runner.Runner.complete = complete
raise SystemExit(runner.Runner({str(directory)!r}).run('steady'))
''')
    classes = Path(work) / 'classes'
    classes.mkdir()
    run(['timeout', '60s', 'javac', '-cp', f'{kafka}/libs/*', '-d', str(classes), str(Path(root) / 'tests/connect-eos/RepeatLast.java')])
    done = subprocess.run([sys.executable, str(planted)], capture_output=True, text=True, timeout=400)
    if not exactly_once:
        if done.returncode or 'PASS steady' not in done.stdout:
            raise AssertionError(f'A repeated change was not accepted: {done!r}')
        call(0, 'repeated deliveries', 'status', directory)
        print('PASS: the AWS test runner completed its short steps with at-least-once delivery, and accepted a repeat', flush=True)
        return
    if done.returncode != 1 or 'STOPPED FOR GOOD: OutputCheck: FAILED: duplicated or reordered' not in done.stdout:
        raise AssertionError(f'The duplicate was missed: {done!r}')
    call(1, 'This run stopped for good', 'run', directory, '--until', 'steady')
    call(0, 'STOPPED FOR GOOD', 'status', directory)
    print('PASS: the AWS test runner completed its short steps, stopped cleanly, resumed, and ended for good on a duplicate',
          flush=True)
