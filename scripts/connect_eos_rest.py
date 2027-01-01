"""Restricted REST client for the trusted synthetic Connect experiment."""
import io
import json
import time
import urllib.error
import urllib.request


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


class ConnectRest:
    # Deliberately only the paths and methods used by this experiment.
    ALLOWED = {('GET', '/'), ('POST', '/connectors'), ('GET', '/connector-plugins'),
               ('GET', '/connectors/local-streams/status'),
               ('GET', '/connectors/local-streams/offsets'),
               ('POST', '/connectors/local-streams/tasks/0/restart'),
               ('GET', '/connectors/abort-probe/status'),
               ('GET', '/connectors/abort-probe/offsets'),
               ('POST', '/connectors/abort-probe/tasks/0/restart'),
               ('GET', '/connectors/reassignment/status'),
               ('GET', '/connectors/reassignment/offsets'),
               ('PUT', '/connector-plugins/fixture.PolicySource/config/validate'),
               ('GET', '/connectors/policy/config'),
               ('PUT', '/connectors/policy/config'),
               ('PATCH', '/connectors/policy/config'),
               ('GET', '/connectors/provider-policy/config'),
               ('GET', '/connectors/provider-policy/status'),
               ('GET', '/connectors/provider-policy/tasks'),
               ('GET', '/connectors/provider-policy/offsets'),
               ('POST', '/connectors/provider-policy/tasks/0/restart'),
               ('POST', '/connectors/cooperative/tasks/0/restart'),
               ('GET', '/connectors/cooperative/offsets'),
               ('GET', '/connectors/cooperative/status'),
               ('GET', '/connectors/overlap/status'),
               ('GET', '/connectors/overlap/tasks'),
               ('GET', '/connectors/overlap/offsets'),
               ('GET', '/connectors/real-fixed-slot/config'),
               ('GET', '/connectors/real-fixed-slot/status'),
               ('GET', '/connectors/real-fixed-slot/tasks'),
               ('GET', '/connectors/real-fixed-slot/offsets'),
               ('PUT', '/connectors/real-fixed-slot/stop'),
               ('PUT', '/connectors/real-fixed-slot/resume'),
               ('GET', '/connectors/ledger-rollover/status'),
               ('GET', '/connectors/ledger-rollover/tasks'),
               ('GET', '/connectors/ledger-rollover/offsets'),
               ('DELETE', '/connectors/ledger-rollover/offsets'),
               ('DELETE', '/connectors/ledger-rollover'),
               ('PUT', '/connectors/ledger-rollover/stop'),
               ('PUT', '/connectors/ledger-rollover/resume'),
               ('GET', '/connectors/neighbour/status'),
               ('GET', '/connectors/neighbour/offsets'),
               ('GET', '/connectors/newcomer/status'),
               ('GET', '/connectors/live-reader/status'),
               ('GET', '/connectors/live-reader/tasks'),
               ('GET', '/connectors/live-reader/offsets'),
               ('GET', '/connectors/multi-task/status'),
               ('GET', '/connectors/multi-task/tasks'),
               ('GET', '/connectors/multi-task/offsets'),
               ('PUT', '/connectors/multi-task/config'),
               ('GET', '/connectors/synthetic/offsets'),
               ('GET', '/connectors/synthetic/status'),
               ('GET', '/connectors/fixed-slot/status'),
               ('GET', '/connectors/fixed-slot/offsets'),
               ('POST', '/connectors/fixed-slot/tasks/0/restart'),
               ('POST', '/connectors/synthetic/tasks/0/restart'),
               ('GET', '/connectors/factory/offsets'),
               ('GET', '/connectors/factory/status'),
               ('POST', '/connectors/factory/tasks/0/restart'),
               ('GET', '/connectors/marker/offsets'),
               ('POST', '/connectors/marker/tasks/0/restart'),
               ('GET', '/connectors/marker-data-filtered/offsets'),
               ('POST', '/connectors/marker-data-filtered/tasks/0/restart'),
               ('GET', '/connectors/marker-filtered/offsets'),
               ('POST', '/connectors/marker-filtered/tasks/0/restart')}

    def __init__(self, port):
        if type(port) is not int or not 1 <= port <= 65535:
            raise ValueError('Invalid loopback port')
        self.base = f'http://127.0.0.1:{port}'
        self.opener = urllib.request.build_opener(urllib.request.ProxyHandler({}), NoRedirect())

    def request(self, path, method='GET', data=None, timeout=5, raw=False):
        if (method, path) not in self.ALLOWED:
            raise ValueError('REST method/path not permitted')
        if not 0 < timeout <= 60:
            raise ValueError('REST timeout must be in (0, 60] seconds')
        payload = None if data is None else json.dumps(data).encode()
        req = urllib.request.Request(self.base + path, data=payload, method=method,
                                     headers={'Content-Type': 'application/json'})
        deadline = time.monotonic() + timeout
        while True:
            try:
                with self.opener.open(req, timeout=max(.1, deadline - time.monotonic())) as response:
                    body = response.read()
                    return body if raw else (json.loads(body) if body else None)
            except urllib.error.HTTPError as error:
                body = error.read()
                # Connect refuses reads for a moment while it reassigns work. Only a read is safe to repeat.
                if method != 'GET' or b'a rebalance is expected' not in body or time.monotonic() + .2 >= deadline:
                    raise urllib.error.HTTPError(error.url, error.code, error.msg, error.headers,
                                                 io.BytesIO(body)) from None
            time.sleep(.2)


def await_factory_offset(request, partition, sequence, timeout=30, interval=0.2):
    """Wait for the exact checkpoint; reject structurally invalid responses."""
    deadline = time.monotonic() + timeout
    expected = {'version': '1', 'sequence_number': str(sequence)}
    last = None
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise AssertionError('Timed out waiting for REST offset ' + repr(expected)
                                 + '; last response: ' + repr(last))
        last = request('/connectors/factory/offsets', timeout=min(5, remaining))
        if not isinstance(last, dict) or not isinstance(last.get('offsets'), list):
            raise AssertionError('Unexpected REST response: ' + repr(last))
        entries = last['offsets']
        if len(entries) != 1 or not isinstance(entries[0], dict) or entries[0].get('partition') != partition:
            raise AssertionError('Unexpected REST partition entries: ' + repr(last))
        entry = entries[0]
        if 'offset' not in entry:
            raise AssertionError('Missing REST offset: ' + repr(last))
        offset = entry['offset']
        if offset == expected:
            return offset
        # Only null or an earlier, well-formed fixture checkpoint can be stale.
        if offset is not None and not (isinstance(offset, dict)
                and set(offset) == {'version', 'sequence_number'}
                and offset['version'] == '1'
                and isinstance(offset['sequence_number'], str)
                and offset['sequence_number'].isascii()
                and offset['sequence_number'].isdigit()
                and str(int(offset['sequence_number'])) == offset['sequence_number']
                and int(offset['sequence_number']) < sequence):
            raise AssertionError('Unexpected REST offset: ' + repr(last))
        remaining = deadline - time.monotonic()
        if remaining > 0:
            time.sleep(min(interval, remaining))
