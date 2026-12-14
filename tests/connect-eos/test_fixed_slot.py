import pathlib
import sys
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[2] / 'scripts'))
from connect_eos_fixed_slot import require_parent_completion


class FixedSlotCompletionTest(unittest.TestCase):
    def test_offset_only_abort_does_not_prove_completion(self):
        parent = ('stream-incarnation-1', 'parent')
        checkpoint = {'kind': 'complete', 'last': '2', 'instance': 'old'}
        with self.assertRaisesRegex(AssertionError, 'one committed parent marker'):
            require_parent_completion(parent, ('1', '2'), [], {parent: checkpoint})

    def test_filtered_parent_data_invalidates_visible_marker(self):
        parent = ('stream-incarnation-1', 'parent')
        checkpoint = {'kind': 'complete', 'last': '2', 'instance': 'old'}
        rows = [{'partition': parent, 'kind': 'data', 'seq': '2', 'instance': 'old'},
                {'partition': parent, **checkpoint}]
        with self.assertRaisesRegex(AssertionError, 'committed parent prefix'):
            require_parent_completion(parent, ('1', '2'), rows, {parent: checkpoint})

    def test_empty_parent_requires_matching_durable_checkpoint(self):
        parent = ('stream-incarnation-1', 'parent')
        checkpoint = {'kind': 'complete', 'last': None, 'instance': 'old'}
        rows = [{'partition': parent, **checkpoint}]
        for offsets in ({}, {('other-stream', 'parent'): checkpoint},
                        {parent: {**checkpoint, 'instance': 'new'}},
                        {parent: {**checkpoint, 'last': '1'}}):
            with self.subTest(offsets=offsets):
                with self.assertRaisesRegex(AssertionError, 'matching durable parent checkpoint'):
                    require_parent_completion(parent, (), rows, offsets)
        require_parent_completion(parent, (), rows, {parent: checkpoint})

    def test_checkpoint_and_marker_must_name_the_observed_prefix(self):
        parent = ('stream-incarnation-1', 'parent')
        checkpoint = {'kind': 'complete', 'last': '2', 'instance': 'new'}
        rows = [{'partition': parent, 'kind': 'data', 'seq': '1', 'instance': 'old'},
                {'partition': parent, **checkpoint}]
        with self.assertRaisesRegex(AssertionError, 'matching durable parent checkpoint'):
            require_parent_completion(parent, ('1',), rows, {parent: checkpoint})
        checkpoint['last'] = '1'
        rows[-1]['last'] = '1'
        require_parent_completion(parent, ('1',), rows, {parent: checkpoint})
