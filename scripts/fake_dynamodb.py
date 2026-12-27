"""A tiny loopback stand-in for one DynamoDB table and its stream, for rehearsing the AWS test without AWS.

It models only what the supervised plugin and test tools use. It says nothing about how AWS behaves.
"""
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import sys
import threading
import time


class Fault(Exception):
    def __init__(self, status, name):
        self.status, self.name = status, name


class Table:
    """Two root shards. A split closes one and gives it two children."""

    def __init__(self, arn):
        self.arn, self.lock = arn, threading.Lock()
        self.items, self.shards, self.children = {}, {}, {}
        self.sequence, self.writes, self.reads = 10 ** 20, 0, 0
        self.faults = {'lost reply': 0, 'throttled write': 0, 'failed read': 0}
        self.roots = [self.add(None), self.add(None)]

    def add(self, parent):
        self.sequence += 1
        shard = f'shardId-{len(self.shards):020d}-{self.sequence % 10 ** 8:08d}'
        self.shards[shard] = {'parent': parent, 'start': str(self.sequence), 'end': None, 'records': []}
        return shard

    def split(self, shard):
        with self.lock:
            self.shards[shard]['end'] = str(self.sequence)
            self.children[shard] = [self.add(shard), self.add(shard)]
            return self.children[shard]

    def shard_of(self, key):
        # By TestWriter's key number, not its random run ID, so that every run fills the same shards.
        code = int(key.rpartition('/')[2])
        shard = self.roots[code % 2]
        while shard in self.children:
            code //= 2
            shard = self.children[shard][code % 2]
        return shard

    def write(self, request, item):
        with self.lock:
            self.writes += 1
            if self.writes % 41 == 0:
                self.faults['throttled write'] += 1
                raise Fault(400, 'ProvisionedThroughputExceededException')
            key = (item or request['Key'])['id']['S']
            old = self.items.get(key)
            allowed = {'attribute_not_exists(#id)': lambda: old is None,
                       '#seq = :before': lambda: old and old['seq'] == request['ExpressionAttributeValues'][':before']}
            if not allowed[request['ConditionExpression']]():
                raise Fault(400, 'ConditionalCheckFailedException')
            if item is None:
                del self.items[key]
            else:
                self.items[key] = item
            self.sequence += 1
            data = {'Keys': {'id': {'S': key}}, 'SequenceNumber': str(self.sequence), 'SizeBytes': 1,
                    'StreamViewType': 'NEW_AND_OLD_IMAGES', 'ApproximateCreationDateTime': int(time.time())}
            if old:
                data['OldImage'] = old
            if item:
                data['NewImage'] = item
            self.shards[self.shard_of(key)]['records'].append({
                'eventID': str(self.sequence), 'eventName': 'REMOVE' if item is None else 'MODIFY' if old else 'INSERT',
                'eventVersion': '1.1', 'eventSource': 'aws:dynamodb', 'awsRegion': 'us-east-1', 'dynamodb': data})
            if self.writes % 37 == 0:
                self.faults['lost reply'] += 1
                raise ConnectionAbortedError
            return {}

    def call(self, operation, request):
        if operation in ('PutItem', 'DeleteItem'):
            if request['TableName'] != self.arn.split('/')[1]:
                raise Fault(400, 'ResourceNotFoundException')
            return self.write(request, request.get('Item'))
        with self.lock:
            if operation == 'DescribeStream':
                ids = list(self.shards)
                start = ids.index(request['ExclusiveStartShardId']) + 1 if request.get('ExclusiveStartShardId') else 0
                page = ids[start:start + 2]
                shards = []
                for shard in page:
                    state = self.shards[shard]
                    limits = {'StartingSequenceNumber': state['start']}
                    if state['end']:
                        limits['EndingSequenceNumber'] = state['end']
                    shards.append({'ShardId': shard, 'SequenceNumberRange': limits}
                                  | ({'ParentShardId': state['parent']} if state['parent'] else {}))
                more = {'LastEvaluatedShardId': page[-1]} if start + 2 < len(ids) else {}
                return {'StreamDescription': {'StreamArn': self.arn, 'StreamStatus': 'ENABLED', 'Shards': shards} | more}
            if operation == 'GetShardIterator':
                records = self.shards[request['ShardId']]['records']
                at = 0
                if request['ShardIteratorType'] != 'TRIM_HORIZON':
                    at = [r['dynamodb']['SequenceNumber'] for r in records].index(request['SequenceNumber'])
                    at += request['ShardIteratorType'] == 'AFTER_SEQUENCE_NUMBER'
                return {'ShardIterator': f"{request['ShardId']}|{at}"}
            if operation == 'GetRecords':
                self.reads += 1
                if self.reads % 29 == 0:
                    self.faults['failed read'] += 1
                    raise Fault(500, 'InternalServerError')
                shard, at = request['ShardIterator'].split('|')
                state, at = self.shards[shard], int(at)
                page = state['records'][at:at + min(request.get('Limit', 1000), 40)]
                end = at + len(page)
                done = state['end'] and end == len(state['records'])
                return {'Records': page} | ({} if done else {'NextShardIterator': f'{shard}|{end}'})
        raise Fault(400, 'UnknownOperationException')


def serve(table):
    class Handler(BaseHTTPRequestHandler):
        protocol_version = 'HTTP/1.1'

        def do_POST(self):
            request = json.loads(self.rfile.read(int(self.headers['Content-Length'])))
            status = 200
            try:
                reply = table.call(self.headers['X-Amz-Target'].rpartition('.')[2], request)
            except Fault as fault:
                status, reply = fault.status, {'__type': 'com.amazonaws#' + fault.name, 'message': 'injected or expected'}
            except ConnectionAbortedError:
                self.close_connection = True
                return
            body = json.dumps(reply).encode()
            self.send_response(status)
            self.send_header('Content-Type', 'application/x-amz-json-1.0')
            self.send_header('Content-Length', str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *_):
            pass

    class Server(ThreadingHTTPServer):
        def handle_error(self, request, client_address):
            # Clients that exit or are killed reset their connections.
            if not isinstance(sys.exc_info()[1], ConnectionError):
                super().handle_error(request, client_address)

    server = Server(('127.0.0.1', 0), Handler)
    server.daemon_threads = True
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return f'http://127.0.0.1:{server.server_port}'
