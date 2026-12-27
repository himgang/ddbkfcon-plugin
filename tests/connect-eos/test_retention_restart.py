import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / 'scripts'))

from retention_restart_fixture import (ADVANCED, CHECKPOINT, CHILD, PARENT, Halt,
                                       admitted_checkpoint, decode, encode, replay)


class RetentionEvidenceTest(unittest.TestCase):
    def test_tombstone_wire_roundtrip_preserves_latest_checkpoint(self):
        records = [('checkpoint', CHECKPOINT), ('parent', PARENT),
                   ('checkpoint', ADVANCED), ('parent', None)]
        wire = ''.join(encode(*record) for record in records)
        self.assertEqual(records, decode(wire))
        self.assertEqual({'checkpoint': ADVANCED}, replay(decode(wire)))

    def test_invalid_checkpoint_never_defaults_to_a_start_position(self):
        with self.assertRaisesRegex(Halt, 'checkpoint'):
            admitted_checkpoint(CHILD, {
                'checkpoint': CHECKPOINT | {'position': 'unexpected'}, 'parent': PARENT})

    def test_pruned_empty_parent_can_be_admitted_from_durable_evidence(self):
        self.assertEqual(CHECKPOINT, admitted_checkpoint(
            CHILD, replay([('checkpoint', CHECKPOINT), ('parent', PARENT)])))

    def test_tombstoned_parent_halts_despite_surviving_checkpoint(self):
        with self.assertRaisesRegex(Halt, 'parent completion'):
            admitted_checkpoint(CHILD, replay([
                ('checkpoint', CHECKPOINT), ('parent', PARENT), ('parent', None)]))

    def test_absent_checkpoint_is_not_a_fresh_start(self):
        with self.assertRaisesRegex(Halt, 'checkpoint'):
            admitted_checkpoint(CHILD, {'parent': PARENT})

    def test_mismatched_or_incomplete_parent_never_admits_child(self):
        for changes in ({'stream': 'different-incarnation'}, {'shard': 'different-parent'},
                        {'complete': False}, {'complete': 1}):
            with self.subTest(changes=changes), self.assertRaisesRegex(Halt, 'parent completion'):
                admitted_checkpoint(CHILD, {
                    'checkpoint': CHECKPOINT, 'parent': PARENT | changes})

    def test_stream_recreation_is_not_a_resume(self):
        with self.assertRaisesRegex(Halt, 'checkpoint'):
            admitted_checkpoint(CHILD | {'stream': 'different-incarnation'}, {
                'checkpoint': CHECKPOINT, 'parent': PARENT})
