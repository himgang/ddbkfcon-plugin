import io
import json
import sys
import unittest
import urllib.error
from pathlib import Path
from unittest.mock import Mock

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / 'scripts'))
from connect_eos_policy import assert_policy_rejection, assert_safe_baseline


def failure(code, message):
    body = json.dumps({'message': message}).encode()
    return urllib.error.HTTPError('http://fixture', code, 'error', {}, io.BytesIO(body))


class PolicyEvidenceTest(unittest.TestCase):
    def test_rejections_require_matching_error(self):
        for method in ('POST', 'PUT', 'PATCH'):
            with self.subTest(method=method):
                self.assertTrue(assert_policy_rejection(Mock(side_effect=failure(400, 'Transforms are forbidden')), '/', method, {}, 'Transforms are forbidden', method == 'PATCH'))
                with self.assertRaises(AssertionError):
                    assert_policy_rejection(Mock(side_effect=failure(400, 'unrelated')), '/', method, {}, 'Transforms are forbidden', method == 'PATCH')
                with self.assertRaises(AssertionError):
                    assert_policy_rejection(Mock(return_value={}), '/', method, {}, 'Transforms are forbidden', method == 'PATCH')

    def test_405_only_patch_is_unsupported(self):
        for method in ('POST', 'PUT'):
            with self.assertRaises(AssertionError):
                assert_policy_rejection(Mock(side_effect=failure(405, 'unsupported')), '/', method, {}, 'policy')
        self.assertFalse(assert_policy_rejection(Mock(side_effect=failure(405, 'unsupported')), '/', 'PATCH', {}, 'policy', True))

    def test_baseline_must_be_exact(self):
        safe = {'name': 'policy', 'tasks.max': '1'}
        assert_safe_baseline(safe, dict(safe))
        for other in ({'name': 'policy'}, dict(safe, extra='x'), dict(safe, **{'tasks.max': '2'})):
            with self.assertRaises(AssertionError): assert_safe_baseline(safe, other)

if __name__ == '__main__': unittest.main()
