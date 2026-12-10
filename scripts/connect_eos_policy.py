"""Assertions for the synthetic-only policy REST experiment; never use real secrets."""
import json
import urllib.error


def assert_policy_rejection(request, path, method, payload, expected, allow_unsupported=False):
    try:
        request(path, method, payload, timeout=60)
    except urllib.error.HTTPError as error:
        if allow_unsupported and error.code == 405:
            print('POLICY PATCH UNSUPPORTED: HTTP 405 (not policy validation)')
            return False
        if error.code != 400:
            raise AssertionError(f'{method} expected HTTP 400, got {error.code}') from None
        try:
            body = json.loads(error.read(65537))
        except (ValueError, UnicodeDecodeError):
            raise AssertionError(f'{method} rejection has invalid JSON') from None
        if not isinstance(body, dict) or not isinstance(body.get('message'), str) or expected not in body['message']:
            raise AssertionError(f'{method} HTTP 400 missing expected policy error') from None
        print(f'POLICY {method} REJECTED: HTTP 400; expected policy message present')
        return True
    raise AssertionError(f'unsafe {method} accepted')


def assert_safe_baseline(submitted, current):
    # This fixture supplies all stored keys as strings, including name. Connect 3.9.1
    # returns them unchanged; no normalization is necessary or silently tolerated.
    if current != submitted:
        raise AssertionError('saved baseline differs from submitted safe fixture config')
