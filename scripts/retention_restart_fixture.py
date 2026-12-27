"""Synthetic retention fixture only; not an AWS or production admission model."""
import json

STREAM = 'synthetic-stream/incarnation-1'
CHILD = {'stream': STREAM, 'shard': 'child', 'parent': 'empty-parent'}
PARENT_DISCOVERY = {'stream': STREAM, 'shard': CHILD['parent']}
PARENT = PARENT_DISCOVERY | {'complete': True, 'empty': True}
CHECKPOINT = CHILD | {'position': 'opaque-before-restart'}
ADVANCED = CHILD | {'position': 'opaque-after-restart'}
OUTPUT = {'stream': STREAM, 'shard': 'child', 'position': ADVANCED['position']}
NULL = '<fixture-tombstone>'


class Halt(RuntimeError):
    """No child output or checkpoint advancement is admissible."""


def admitted_checkpoint(child, evidence):
    checkpoint = evidence.get('checkpoint')
    if (not isinstance(checkpoint, dict) or
            any(checkpoint.get(field) != child[field] for field in ('stream', 'shard', 'parent')) or
            checkpoint.get('position') not in (CHECKPOINT['position'], ADVANCED['position'])):
        raise Halt('missing or invalid checkpoint')
    parent = evidence.get('parent')
    if (not isinstance(parent, dict) or parent.get('complete') is not True or
            parent.get('stream') != child['stream'] or parent.get('shard') != child['parent']):
        raise Halt('missing or invalid parent completion')
    return checkpoint


def replay(records):
    result = {}
    for key, value in records:
        if value is None:
            result.pop(key, None)
        else:
            result[key] = value
    return result


def encode(key, value):
    return key + '\t' + (NULL if value is None else json.dumps(value, separators=(',', ':'))) + '\n'


def decode(text):
    records = []
    for line in text.splitlines():
        key, value = line.split('\t', 1)
        records.append((key, None if value == NULL else json.loads(value)))
    return records
