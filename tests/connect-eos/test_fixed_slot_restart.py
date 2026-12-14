import pathlib
import sys
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[2] / 'scripts'))


class FixedSlotRestartTests(unittest.TestCase):
    def test_rest_scope_is_limited_to_slot_zero(self):
        from connect_eos_rest import ConnectRest
        self.assertIn(('GET', '/connectors/fixed-slot/status'), ConnectRest.ALLOWED)
        self.assertIn(('POST', '/connectors/fixed-slot/tasks/0/restart'), ConnectRest.ALLOWED)
        self.assertNotIn(('POST', '/connectors/fixed-slot/tasks/1/restart'), ConnectRest.ALLOWED)

    def test_observations_require_matching_checkpoint_and_full_prefix(self):
        from connect_eos_fixed_slot_restart import check_parent
        parent = 'test-stream-v1/parent'
        data = (parent, {'kind': 'data', 'seq': '0', 'instance': 'old'})
        checkpoint = {'kind': 'complete', 'last': '0', 'instance': 'old'}
        marker = (parent, checkpoint)
        offsets = [(['fixed-slot', {'partition': parent}], checkpoint)]
        check_parent([data, marker], offsets, 'old')
        with self.assertRaises(AssertionError):
            check_parent([marker], offsets, 'old')
        with self.assertRaises(AssertionError):
            check_parent([data, marker], offsets, 'new')
        with self.assertRaises(AssertionError):
            check_parent([data, marker], offsets + [(offsets[0][0], None)], 'old')
