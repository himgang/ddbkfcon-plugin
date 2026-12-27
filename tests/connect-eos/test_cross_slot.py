import unittest

from connect_eos_cross_slot import Inconclusive, assert_open_fence, assert_visibility


class CrossSlotEvidenceTest(unittest.TestCase):
    def setUp(self):
        self.before = ('Ongoing', 17, 2)
        self.after = ('Empty', 17, 4)

    def test_broker_epoch_and_open_old_poll_are_required(self):
        assert_open_fence(self.before, self.after, held=True, herder=True)
        for before, after, held, herder in (
            (('CompleteCommit', 17, 2), self.after, True, True),
            (self.before, self.after, False, True),
            (self.before, self.after, True, False),
            (self.before, ('Empty', 17, 2), True, True),
            (self.before, ('Ongoing', 17, 4), True, True),
        ):
            with self.subTest(before=before, after=after, held=held, herder=herder):
                with self.assertRaises(Inconclusive):
                    assert_open_fence(before, after, held=held, herder=herder)

    def test_raw_stale_batch_is_required_and_committed_stale_batch_fails(self):
        assert_visibility(['prefix', 'old', 'new'], ['prefix', 'new'], 'old', ['prefix', 'new'])
        with self.assertRaises(Inconclusive):
            assert_visibility(['prefix', 'new'], ['prefix', 'new'], 'old', ['prefix', 'new'])
        with self.assertRaises(AssertionError):
            assert_visibility(['prefix', 'old', 'new'], ['prefix', 'old', 'new'], 'old', ['prefix', 'new'])
