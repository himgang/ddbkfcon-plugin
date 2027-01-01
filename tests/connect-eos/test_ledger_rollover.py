import json
import struct
import unittest

from connect_eos_ledger_rollover import A, C, NAME, STREAM, chains, check_output
from connect_eos_live_reader import text
from connect_eos_rest import ConnectRest


def row(shard, index):
    return b'', json.dumps({'after': {'id': {'type': 'S', 'data': f'{shard}/{index}'}}}).encode()


def witness(shard, kind, generation, previous=None, since=5):
    key = text(STREAM) + text(shard)
    checkpoint = b'C\x01' + key + bytes((kind, 1)) + text('7') + text('batch') + struct.pack('>q', generation)
    return checkpoint, (key, b'W\x02' + checkpoint + (b'\x02' + previous if previous else b'\x01')
                         + struct.pack('>q', since))


class LedgerRolloverOracleTest(unittest.TestCase):
    def test_output_rejects_loss_duplicates_and_early_children(self):
        parent = [row(A, i) for i in (1, 2, 3)]
        child = [row(C, 1)]
        counts = {A: 3, C: 1}
        check_output(parent + child, counts)
        for bad in (parent[:2] + child + parent[2:], parent + child * 2, parent[1:] + child, parent):
            with self.subTest(rows=len(bad)), self.assertRaises(AssertionError):
                check_output(bad, counts)

    def test_chain_rejects_gaps_restarts_and_continuing_after_the_end(self):
        first, one = witness(A, 1, 1)
        second, two = witness(A, 2, 2, first)
        self.assertEqual([(kind, gen) for _, kind, gen, _ in chains([one, two])[A]], [(1, 1), (2, 2)])
        for bad in ([two], [one, one], [one, witness(A, 2, 2, first, since=4)[1]], [one, two, witness(A, 1, 2, second)[1]],
                    [witness(A, 1, 2)[1], witness(A, 1, 1, witness(A, 1, 2)[0])[1]]):
            with self.subTest(rows=len(bad)), self.assertRaises(AssertionError):
                chains(bad)

    def test_allowlist_is_exact(self):
        base = '/connectors/' + NAME
        self.assertEqual({entry for entry in ConnectRest.ALLOWED if entry[1].startswith(base)},
                         {('GET', f'{base}/{suffix}') for suffix in ('status', 'tasks', 'offsets')}
                         # Only the shared cluster test deletes anything.
                         | {('PUT', base + '/stop'), ('PUT', base + '/resume'), ('DELETE', base + '/offsets'), ('DELETE', base)})


if __name__ == '__main__':
    unittest.main()
