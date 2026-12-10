import os
import sys
import threading
import unittest
import urllib.error
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / 'scripts'))
from connect_eos_rest import ConnectRest


class RestTest(unittest.TestCase):
    def test_proxy_and_redirect_are_not_used(self):
        hits = []
        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                hits.append((self.server.server_port, self.path))
                self.send_response(302 if self.server is worker else 200)
                if self.server is worker:
                    self.send_header('Location', f'http://127.0.0.1:{other.server_port}/stolen')
                self.end_headers()
            def log_message(self, *args):
                pass
        worker = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
        other = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
        threads = [threading.Thread(target=s.serve_forever, daemon=True) for s in (worker, other)]
        for t in threads: t.start()
        try:
            proxy = f'http://127.0.0.1:{other.server_port}'
            with patch.dict(os.environ, {'http_proxy': proxy, 'HTTP_PROXY': proxy, 'no_proxy': '', 'NO_PROXY': ''}):
                client = ConnectRest(worker.server_port)
                with self.assertRaises(urllib.error.HTTPError) as error:
                    client.request('/')
                self.assertEqual(error.exception.code, 302)
            self.assertEqual(hits, [(worker.server_port, '/')])
        finally:
            for s in (worker, other): s.shutdown(); s.server_close()
            for t in threads: t.join()

    def test_invalid_requests_rejected_before_network(self):
        client = ConnectRest(1)
        for path in ('//example.com/', 'http://example.com/', '/?x=1', '/connectors/../'):
            with self.subTest(path=path), self.assertRaises(ValueError): client.request(path)
        with self.assertRaises(ValueError): client.request('/', 'POST')
        for timeout in (0, -1, 61, float('nan')):
            with self.subTest(timeout=timeout), self.assertRaises(ValueError): client.request('/', timeout=timeout)
        for port in (0, 65536, '80', True):
            with self.subTest(port=port), self.assertRaises(ValueError): ConnectRest(port)

if __name__ == '__main__':
    unittest.main()
