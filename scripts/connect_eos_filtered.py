"""Strict observations for the filtered-marker fixture's single-field keys."""

CONNECTOR = 'marker-filtered'
FULL = {'kind': 'complete', 'last': '1'}
EMPTY = {'kind': 'complete', 'last': 'none'}


def backing_latest(records, connector=CONNECTOR):
    latest = {}
    for key, value in records:
        if not isinstance(key, list) or not key or key[0] != connector:
            continue
        if len(key) != 2 or not isinstance(key[1], dict) or set(key[1]) != {'shard'} or not isinstance(key[1]['shard'], str):
            raise AssertionError('Malformed filtered backing key: ' + repr(key))
        latest[key[1]['shard']] = value
    # Null values are tombstones, not durable offsets.
    return {k: v for k, v in latest.items() if v is not None}


def rest_map(response):
    if not isinstance(response, dict) or set(response) != {'offsets'} or not isinstance(response['offsets'], list):
        raise AssertionError('Malformed filtered REST response: ' + repr(response))
    result = {}
    for entry in response['offsets']:
        if not isinstance(entry, dict) or set(entry) != {'partition', 'offset'}:
            raise AssertionError('Malformed filtered REST entry: ' + repr(entry))
        partition = entry['partition']
        if not isinstance(partition, dict) or set(partition) != {'shard'} or not isinstance(partition['shard'], str) or partition['shard'] in result:
            raise AssertionError('Malformed or duplicate filtered REST partition: ' + repr(entry))
        result[partition['shard']] = entry['offset']
    return result
