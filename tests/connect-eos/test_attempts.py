import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', '..', 'scripts'))
from connect_eos_attempts import assert_restart_attempts


class AttemptCorrelationTest(unittest.TestCase):
    def setUp(self):
        self.a = '11111111-1111-4111-8111-111111111111'
        self.b = '22222222-2222-4222-8222-222222222222'
        self.starts = [self.a + ':0', self.b + ':1']
        self.polls = [self.a + ':1:0', self.a + ':2:1', self.b + ':1:1', self.b + ':2:2']
        self.decisions = [self.b + ':1:1:drop', self.b + ':2:2:pass']

    def test_distinct_restart_and_duplicate_poll(self):
        assert_restart_attempts(self.starts, self.polls, self.decisions)

    def test_old_poll_after_replacement_does_not_require_global_order(self):
        polls = [self.polls[0], self.polls[2], self.polls[3], self.polls[1]]
        assert_restart_attempts(self.starts, polls, self.decisions)
        with self.assertRaises(AssertionError):
            assert_restart_attempts(self.starts, polls, self.decisions + [self.a + ':2:1:drop'])

    def test_unexpected_poll_value_rejected(self):
        with self.assertRaises(AssertionError):
            assert_restart_attempts(self.starts, self.polls + [self.a + ':3:3'], self.decisions)

    def test_original_decision_is_rejected_even_if_poll_matches(self):
        with self.assertRaises(AssertionError):
            assert_restart_attempts(self.starts, self.polls, [self.a + ':2:1:drop', self.b + ':2:2:pass'])

    def test_unexpected_starts_and_unknown_poll_rejected(self):
        for starts, polls in [(self.starts + [self.b + ':2'], self.polls), ([self.starts[0], self.a + ':1'], self.polls), (self.starts, self.polls + ['33333333-3333-4333-8333-333333333333:1:1'])]:
            with self.subTest(starts=starts, polls=polls), self.assertRaises(AssertionError):
                assert_restart_attempts(starts, polls, self.decisions)

    def test_missing_or_mismatched_decision_rejected(self):
        for decisions in [self.decisions[:1], [self.b + ':9:1:drop', self.decisions[1]]]:
            with self.subTest(decisions=decisions), self.assertRaises(AssertionError):
                assert_restart_attempts(self.starts, self.polls, decisions)


if __name__ == '__main__':
    unittest.main()
