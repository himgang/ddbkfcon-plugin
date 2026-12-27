import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / 'scripts'))
import aws_test_run
from aws_test_run import Contradiction, Interrupted, OUTAGES, REFUSED, Runner


class Process:
    def poll(self):
        return None


class RunnerTest(unittest.TestCase):
    """What a short run against an emulator cannot reach: outages, halts, the read limit and the day offline."""

    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.dir = Path(directory.name)
        (self.dir / 'state.json').write_text(json.dumps({
            'stream': 'arn', 'endpoint': None, 'kafka': '/kafka', 'done': [], 'step': None, 'attempt': 0, 'submitted': True,
            'halted': None, 'outages': 0, 'kills': 0, 'reads': 0, 'ports': {'worker': 1, 'worker2': 2}}))
        self.runner = Runner(self.dir)
        self.runner.children = {'broker': Process(), 'worker': Process()}
        self.started = []
        self.runner.start_worker = lambda name=None: self.started.append(name)
        self.runner.end = lambda name, **_: None
        self.runner.healthy = lambda: None
        self.enterContext(patch('builtins.print'))

    def failed(self, trace):
        task = {'state': 'FAILED', 'trace': trace}
        self.runner.status = lambda: {'connector': {'state': 'RUNNING'}, 'tasks': [task, {'state': 'RUNNING'}]}

    def test_the_messages_are_still_the_connectors(self):
        source = ''.join(path.read_text() for path in (ROOT / 'ddbkfcon-connector/src/main').rglob('*.java'))
        for message in (*OUTAGES, REFUSED):
            self.assertIn(message, source)

    def test_an_outage_restarts_the_worker_a_limited_number_of_times(self):
        self.failed('org.x: Streams reads kept failing for shard\n\tat x')
        for _ in range(aws_test_run.MAX_OUTAGES):
            self.runner.health()
        self.assertEqual(aws_test_run.MAX_OUTAGES, len(self.started))
        with self.assertRaises(Interrupted):
            self.runner.health()

    def test_any_other_failure_ends_the_test(self):
        self.failed('org.x: Cannot continue shard x\n\tat x')
        with self.assertRaisesRegex(Contradiction, 'Cannot continue shard'):
            self.runner.health()
        self.assertEqual([], self.started)

    def test_reads_add_up_across_logs_and_stop_the_test(self):
        log = self.dir / 'worker.log'
        log.write_text('x\nSTREAM READS 1000\nSTREAM READS 12\nSTREAM READS 9')
        (self.dir / 'tools.log').write_text('STREAM READS 5\n')
        self.assertEqual(3017, self.runner.count_reads())
        with log.open('a') as output:
            output.write('0\n')
        self.assertEqual(3107, self.runner.count_reads())
        with log.open('a') as output:
            output.write(f'STREAM READS {aws_test_run.MAX_READS}\n')
        with self.assertRaisesRegex(Contradiction, 'stream reads'):
            self.runner.count_reads()

    def offline(self, trace, events):
        self.failed(trace)
        self.runner.save(offline_since=1, offline_events='t:0:7')
        self.runner.events = lambda: events
        with patch('aws_test_run.time.sleep'):
            self.runner.offline()

    def test_a_day_offline_must_be_refused_without_output(self):
        refusal = f'org.x: Shard s may have unread changes; {REFUSED}'
        self.offline(refusal, 't:0:7')
        with self.assertRaisesRegex(Contradiction, 'wrote changes'):
            self.offline(refusal, 't:0:9')
        with self.assertRaisesRegex(Contradiction, 'another reason'):
            self.offline('org.x: other', 't:0:7')

    def test_a_run_that_stopped_for_good_does_not_start(self):
        self.runner.save(halted='lost')
        with self.assertRaises(SystemExit):
            self.runner.run('steady')


if __name__ == '__main__':
    unittest.main()
