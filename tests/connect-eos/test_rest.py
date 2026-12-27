import os
import sys
import threading
import unittest
import urllib.error
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from unittest.mock import patch, Mock

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / 'scripts'))
from connect_eos_rest import ConnectRest, await_factory_offset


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

    def test_multi_task_allows_only_named_reads_and_one_config_update_route(self):
        expected = {('GET', f'/connectors/multi-task/{path}') for path in ('status', 'tasks', 'offsets')}
        expected.add(('PUT', '/connectors/multi-task/config'))
        self.assertEqual({entry for entry in ConnectRest.ALLOWED
                          if entry[1].startswith('/connectors/multi-task')}, expected)


class OffsetPollingTest(unittest.TestCase):
    partition = {'partition': 'canonical'}

    def response(self, offset):
        return {'offsets': [{'partition': self.partition, 'offset': offset}]}

    def test_stale_then_expected(self):
        expected = {'version': '1', 'sequence_number': '9'}
        request = Mock(side_effect=[self.response(None), self.response({'version': '1', 'sequence_number': '4'}), self.response(expected)])
        self.assertEqual(await_factory_offset(request, self.partition, 9, interval=0), expected)
        self.assertEqual(request.call_count, 3)

    def test_timeout_reports_last_null(self):
        response = self.response(None)
        with self.assertRaisesRegex(AssertionError, 'last response:.*None'):
            await_factory_offset(Mock(return_value=response), self.partition, 9, timeout=0.01, interval=0.001)

    def test_invalid_responses_fail_immediately(self):
        good = self.response(None)['offsets'][0]
        bad = [ {'offsets': []}, {'offsets': [good, good]},
                {'offsets': [{'partition': {'wrong': 'partition'}, 'offset': None}]},
                {'offsets': [{'partition': self.partition}]},
                self.response({'version': '1', 'sequence_number': '10'}),
                self.response({'version': 'wrong', 'sequence_number': '4'}) ]
        for response in bad:
            with self.subTest(response=response):
                request = Mock(return_value=response)
                with self.assertRaises(AssertionError):
                    await_factory_offset(request, self.partition, 9)
                self.assertEqual(request.call_count, 1)


if __name__ == '__main__':
    unittest.main()
