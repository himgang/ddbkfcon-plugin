import pathlib
import sys
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[2] / 'scripts'))
from connect_eos_filtered import backing_latest, rest_map, FULL, EMPTY


class FilteredObservationsTest(unittest.TestCase):
    def test_latest_and_tombstone(self):
        records = [(['marker-filtered', {'shard': 'empty'}], EMPTY),
                   (['marker-filtered', {'shard': 'empty'}], None),
                   (['other', {'shard': 'child'}], EMPTY),
                   (['marker-filtered', {'shard': 'full'}], {'old': 'value'}),
                   (['marker-filtered', {'shard': 'full'}], FULL)]
        self.assertEqual(backing_latest(records), {'full': FULL})
        records.append((['marker-filtered', {'shard': 'empty'}], EMPTY))
        self.assertEqual(backing_latest(records), {'full': FULL, 'empty': EMPTY})

    def test_malformed_and_duplicate(self):
        with self.assertRaises(AssertionError):
            backing_latest([(['marker-filtered', {'shard': 'full', 'extra': 1}], FULL)])
        entry = {'partition': {'shard': 'full'}, 'offset': FULL}
        self.assertEqual(rest_map({'offsets': [entry]}), {'full': FULL})
        with self.assertRaises(AssertionError):
            rest_map({'offsets': [entry, entry]})
        with self.assertRaises(AssertionError):
            rest_map({'offsets': [{'partition': {'shard': 'full'}}]})


if __name__ == '__main__':
    unittest.main()
