"""Restricted REST client for the trusted synthetic Connect experiment."""
import json
import urllib.request


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


class ConnectRest:
    # Deliberately only the paths and methods used by this experiment.
    ALLOWED = {('GET', '/'), ('POST', '/connectors'),
               ('GET', '/connectors/synthetic/offsets'),
               ('GET', '/connectors/synthetic/status'),
               ('POST', '/connectors/synthetic/tasks/0/restart'),
               ('GET', '/connectors/factory/offsets'),
               ('GET', '/connectors/factory/status'),
               ('POST', '/connectors/factory/tasks/0/restart')}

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
        with self.opener.open(req, timeout=timeout) as response:
            body = response.read()
            return body if raw else (json.loads(body) if body else None)
