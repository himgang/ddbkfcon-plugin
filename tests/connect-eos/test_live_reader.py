import json
import unittest

from connect_eos_live_reader import (BATCHES, NAME, SHARDS, STREAM, check_output, check_witnesses,
                                     expectations, sequence, unescape)
from connect_eos_rest import ConnectRest


def row(slot, index):
    keys = {'id': {'type': 'S', 'data': f'{slot}-{index}'}}
    return (json.dumps({'version': 1, 'stream_id': STREAM, 'keys': keys}),
            json.dumps({'op': 'c', 'before': None, 'after': keys,
                        'source': {'stream_id': STREAM, 'sequence_number': sequence(slot, index)}}))


class LiveReaderOracleTest(unittest.TestCase):
    def test_output_rejects_loss_duplicates_and_reordering(self):
        rows = [row(slot, index) for index in (1, 2) for slot in (1, 0)]
        check_output(rows, 2)
        for bad in (rows[:-1], rows + rows[:1], rows[::-1], []):
            with self.subTest(rows=len(bad)), self.assertRaises(AssertionError):
                check_output(bad, 2)

    def test_witnesses_reject_broken_chain_and_extra_keys(self):
        chains = [expectations(slot, len(BATCHES)) for slot in range(len(SHARDS))]
        rows = [(key, value) for key, values, _ in chains for value in values]
        check_witnesses(rows, len(BATCHES))
        for bad in (rows[1:], rows + rows[-1:], rows[::-1], rows + [(b'other', b'x')]):
            with self.subTest(rows=len(bad)), self.assertRaises(AssertionError):
                check_witnesses(bad, len(BATCHES))

    def test_binary_escape_round_trip(self):
        self.assertEqual(unescape(rb'a\x09\x0A\x5Cx41\xFF'), b'a\t\n\\x41\xff')

    def test_allowlist_is_exact(self):
        base = '/connectors/' + NAME
        self.assertEqual({entry for entry in ConnectRest.ALLOWED if entry[1].startswith(base)},
                         {('GET', f'{base}/{suffix}') for suffix in ('status', 'tasks', 'offsets')})


if __name__ == '__main__':
    unittest.main()
