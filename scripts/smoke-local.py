#!/usr/bin/env python3
"""Exercise only the local infrastructure, not a connector."""
import datetime
import hashlib
import hmac
import json
import sys
import time
import urllib.error
import urllib.request
import uuid

DDB = 'http://127.0.0.1:18000/'
CONNECT = 'http://127.0.0.1:18083/'
REGION = 'us-east-1'
# Deliberately fake; no host credentials or AWS endpoint are consulted.
ACCESS, SECRET = 'localtest', 'localtest'
# Do not forward even fake signed requests through host proxy settings.
OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))

def request(url, body=None, headers=None):
    with OPENER.open(urllib.request.Request(url, data=body, headers=headers or {}), timeout=4) as response:
        return json.load(response)

def api(service, operation, payload):
    target = ('DynamoDB_20120810.' if service == 'dynamodb' else 'DynamoDBStreams_20120810.') + operation
    body = json.dumps(payload, separators=(',', ':')).encode()
    now = datetime.datetime.now(datetime.timezone.utc)
    stamp, day = now.strftime('%Y%m%dT%H%M%SZ'), now.strftime('%Y%m%d')
    host = '127.0.0.1:18000'
    canonical_headers = f'content-type:application/x-amz-json-1.0\nhost:{host}\nx-amz-date:{stamp}\nx-amz-target:{target}\n'
    signed = 'content-type;host;x-amz-date;x-amz-target'
    canonical = f'POST\n/\n\n{canonical_headers}\n{signed}\n{hashlib.sha256(body).hexdigest()}'
    scope = f'{day}/{REGION}/dynamodb/aws4_request'
    to_sign = f'AWS4-HMAC-SHA256\n{stamp}\n{scope}\n{hashlib.sha256(canonical.encode()).hexdigest()}'
    def sign(key, text):
        return hmac.new(key, text.encode(), hashlib.sha256).digest()
    key = sign(sign(sign(sign(('AWS4' + SECRET).encode(), day), REGION), 'dynamodb'), 'aws4_request')
    signature = hmac.new(key, to_sign.encode(), hashlib.sha256).hexdigest()
    headers = {'Content-Type': 'application/x-amz-json-1.0', 'Host': host, 'X-Amz-Date': stamp, 'X-Amz-Target': target,
               'Authorization': f'AWS4-HMAC-SHA256 Credential={ACCESS}/{scope}, SignedHeaders={signed}, Signature={signature}'}
    return request(DDB, body, headers)

def wait(label, fn, timeout=240):
    deadline = time.monotonic() + timeout
    error = None
    while time.monotonic() < deadline:
        try:
            result = fn()
            if result:
                return result
        except (OSError, ValueError, urllib.error.HTTPError) as exc:
            error = exc
        time.sleep(1)
    raise RuntimeError(f'{label} not ready within {timeout}s: {error}')

def validate_records(records, key, first, second):
    expected = [('INSERT', None, first), ('MODIFY', first, second), ('REMOVE', second, None)]
    if len(records) != len(expected):
        raise ValueError(f'unexpected record count: {len(records)}')
    for record, (event, old, new) in zip(records, expected):
        data = record['dynamodb']
        if record['eventName'] != event:
            raise ValueError(f'unexpected event; expected {event}: {record}')
        if data['Keys'] != key or data.get('OldImage') != old or data.get('NewImage') != new:
            raise ValueError(f'unexpected keys or images: {record}')

def main():
    wait('Kafka Connect and broker', lambda: (request(CONNECT + 'connectors'), True)[1])
    request(CONNECT + 'connector-plugins')
    wait('DynamoDB Local', lambda: api('dynamodb', 'ListTables', {}))
    table = 'smoke_' + uuid.uuid4().hex
    created = False
    try:
        api('dynamodb', 'CreateTable', {'TableName': table, 'KeySchema': [{'AttributeName': 'id', 'KeyType': 'HASH'}],
            'AttributeDefinitions': [{'AttributeName': 'id', 'AttributeType': 'S'}],
            'BillingMode': 'PAY_PER_REQUEST', 'StreamSpecification': {'StreamEnabled': True, 'StreamViewType': 'NEW_AND_OLD_IMAGES'}})
        created = True
        desc = wait('stream', lambda: api('dynamodb', 'DescribeTable', {'TableName': table})['Table'].get('LatestStreamArn'))
        stream = wait('stream shards', lambda: api('streams', 'DescribeStream', {'StreamArn': desc})['StreamDescription'].get('Shards'))
        iterators = [api('streams', 'GetShardIterator', {'StreamArn': desc, 'ShardId': s['ShardId'], 'ShardIteratorType': 'TRIM_HORIZON'})['ShardIterator'] for s in stream]
        key = {'id': {'S': 'item-1'}}
        first = {**key, 'value': {'S': 'before'}}
        second = {**key, 'value': {'S': 'after'}}
        api('dynamodb', 'PutItem', {'TableName': table, 'Item': first})
        api('dynamodb', 'PutItem', {'TableName': table, 'Item': second})
        api('dynamodb', 'DeleteItem', {'TableName': table, 'Key': key})
        records = []
        def poll():
            for i, iterator in enumerate(iterators):
                if iterator:
                    result = api('streams', 'GetRecords', {'ShardIterator': iterator})
                    iterators[i] = result.get('NextShardIterator')
                    records.extend(result.get('Records', []))
            return len(records) >= 3
        wait('three stream records', poll)
        validate_records(records, key, first, second)
        print('PASS: Connect HTTP responds; DynamoDB Streams INSERT/MODIFY/REMOVE keys and images match')
    finally:
        if created:
            api('dynamodb', 'DeleteTable', {'TableName': table})

if __name__ == '__main__':
    try:
        main()
    except Exception as exc:
        print(f'FAIL: {exc}', file=sys.stderr)
        sys.exit(1)
