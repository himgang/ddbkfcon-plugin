import pathlib
import sys
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[2] / 'scripts'))
from connect_eos_overlap import assert_overlap_evidence


def line(task):
    return (f'[2026-12-11 04:23:56,133] INFO [overlap|task-{task}] '
            f'[Producer clientId=connector-producer-overlap-{task}, '
            f'transactionalId=connect-probe-overlap-{task}] '
            'Instantiated a transactional producer. '
            '(org.apache.kafka.clients.producer.KafkaProducer:621)\n')


class OverlapEvidenceTest(unittest.TestCase):
    def setUp(self):
        self.offset = (['overlap', {'shard': 'same'}], {'seq': 0})
        self.logs = [line(0), line(1)]

    def test_valid_and_extra_offsets(self):
        assert_overlap_evidence([self.offset] * 2, self.logs)
        assert_overlap_evidence([self.offset] * 3, self.logs)

    def test_insufficient_or_wrong_offsets(self):
        for entries in ([], [self.offset], [self.offset, (['overlap', {'shard': 'other'}], {'seq': 0})],
                        [self.offset, (['overlap', {'shard': 'same'}], {'seq': 1})]):
            with self.subTest(entries=entries), self.assertRaises(AssertionError):
                assert_overlap_evidence(entries, self.logs)

    def test_rejects_unattributed_or_wrong_producer(self):
        for second in ('transactional.id = connect-probe-overlap-1\n',
                       line(1).replace('transactionalId=connect-probe-overlap-1', 'transactionalId=connect-probe-overlap-10'),
                       line(1).replace('[overlap|task-1]', '[other|task-1]'),
                       line(1).replace('connector-producer-overlap-1', 'connector-producer-overlap-0'),
                       line(1).replace('Instantiated a transactional producer.', 'Other event.')):
            with self.subTest(second=second), self.assertRaises(AssertionError):
                assert_overlap_evidence([self.offset] * 2, [line(0), second])


if __name__ == '__main__':
    unittest.main()
