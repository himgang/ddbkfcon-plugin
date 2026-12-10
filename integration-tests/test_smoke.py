import unittest
import smoke


class Checks(unittest.TestCase):
    def test_discovery_requires_exact_class(self):
        smoke.check_plugins([{'class': smoke.CLASS}])
        with self.assertRaises(AssertionError):
            smoke.check_plugins([{'class': 'other'}])

    def test_fail_closed_requires_message_and_no_tasks(self):
        good = {'connector': {'state': 'FAILED', 'trace': 'coordination checkpointing not implemented'}, 'tasks': []}
        smoke.check_status(good)
        for bad in [
            {'connector': {'state': 'RUNNING'}, 'tasks': []},
            {'connector': {'state': 'FAILED', 'trace': 'unrelated'}, 'tasks': []},
            {'connector': good['connector'], 'tasks': [{'state': 'RUNNING'}]},
        ]:
            with self.assertRaises(AssertionError):
                smoke.check_status(bad)


if __name__ == '__main__':
    unittest.main()
