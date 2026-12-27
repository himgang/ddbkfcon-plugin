import http.server
import json
from pathlib import Path
import sys
import threading
import unittest
import urllib.error

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / 'scripts'))
from connect_eos_rest import ConnectRest

PATH = '/connectors/policy/config'
REBALANCE = 'Request cannot be completed because a rebalance is expected'


class RebalanceTest(unittest.TestCase):
    def serve(self, failures, message):
        """Fail the first requests with the message, then answer; returns the client and the methods seen."""
        seen = []

        class Handler(http.server.BaseHTTPRequestHandler):
            def answer(self):
                self.rfile.read(int(self.headers.get('Content-Length', 0)))
                seen.append(self.command)
                failed = len(seen) <= failures
                body = json.dumps({'message': message} if failed else {'ok': 'yes'}).encode()
                self.send_response(500 if failed else 200)
                self.send_header('Content-Length', str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            do_GET = do_PUT = answer

            def log_message(self, *args):
                pass

        server = http.server.ThreadingHTTPServer(('127.0.0.1', 0), Handler)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        return ConnectRest(server.server_port), seen

    def test_repeats_a_read_during_a_rebalance(self):
        client, seen = self.serve(2, REBALANCE)
        self.assertEqual({'ok': 'yes'}, client.request(PATH))
        self.assertEqual(['GET'] * 3, seen)

    def test_gives_up_at_the_timeout_and_keeps_the_error(self):
        client, _ = self.serve(100, REBALANCE)
        with self.assertRaises(urllib.error.HTTPError) as error:
            client.request(PATH, timeout=.7)
        self.assertEqual(500, error.exception.code)
        self.assertIn(REBALANCE, error.exception.read().decode())

    def test_never_repeats_a_write_or_another_error(self):
        for method, message in (('PUT', REBALANCE), ('GET', 'broken')):
            with self.subTest(method=method):
                client, seen = self.serve(1, message)
                with self.assertRaises(urllib.error.HTTPError) as error:
                    client.request(PATH, method, {} if method == 'PUT' else None)
                self.assertIn(message, error.exception.read().decode())
                self.assertEqual([method], seen)


if __name__ == '__main__':
    unittest.main()
