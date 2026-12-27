import unittest

from connect_eos_real_fixed_slot import (EXPECTED, NAME, assert_checkpoint_topics,
                                        checkpoint_expectations, restart_rows)
from connect_eos_rest import ConnectRest


class RealFixedSlotRestTest(unittest.TestCase):
    def test_checkpoint_topics_require_exact_payload_count_and_per_key_order(self):
        output, _, _, progress, terminal = checkpoint_expectations()
        expected = progress + terminal
        assert_checkpoint_topics(output[::-1], [progress[1], terminal[1], progress[0], terminal[0]],
                                 output, expected)
        for actual_output, actual_witness in (
            (output + output[:1], expected),  # terminal must not emit another output
            (output, expected[:-1]),
            (output, terminal + progress),
            (output, [(progress[0][0], terminal[0][1])] + expected[1:]),
        ):
            with self.subTest(witness=actual_witness), self.assertRaises(AssertionError):
                assert_checkpoint_topics(actual_output, actual_witness, output, expected)

    def test_fixture_allowlist_is_exact(self):
        base = '/connectors/' + NAME
        actual = {(method, path) for method, path in ConnectRest.ALLOWED if path.startswith(base)}
        self.assertEqual(actual, {('GET', f'{base}/{suffix}') for suffix in ('config', 'status', 'tasks', 'offsets')}
                         | {('PUT', base + '/stop'), ('PUT', base + '/resume')})

    def test_restart_rejects_duplicate_output_and_reused_instance(self):
        initial = [(p, dict(o, instance=f'00000000-0000-4000-8000-00000000000{i}', restored='none'))
                   for i, (p, o) in enumerate(EXPECTED, 1)]
        continued = [(p, dict(sequence_number=str(int(o['sequence_number']) + 2),
                              instance=f'00000000-0000-4000-8000-00000000000{i+2}',
                              restored=o['sequence_number'])) for i, (p, o) in enumerate(EXPECTED, 1)]
        restart_rows(initial + continued, initial)
        with self.assertRaises(AssertionError):
            restart_rows(initial + continued + continued[:1], initial)
        with self.assertRaises(AssertionError):
            restart_rows(initial + [(continued[0][0], dict(continued[0][1], instance=initial[1][1]['instance'])),
                                    continued[1]], initial)
