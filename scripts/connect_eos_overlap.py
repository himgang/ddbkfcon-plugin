"""Assertions for the Kafka 3.9.1 synthetic overlap experiment."""
import re


def assert_overlap_evidence(offsets, log_lines):
    expected_offset = (['overlap', {'shard': 'same'}], {'seq': 0})
    if len(offsets) < 2 or any(entry != expected_offset for entry in offsets):
        raise AssertionError('Expected at least two matching overlap backing offsets: ' + repr(offsets))

    # Require the task context, producer client ID, transactional ID and exact
    # producer-instantiation message on the same worker log line. Config dumps,
    # unrelated connector names and mismatched task/producer IDs do not count.
    pattern = re.compile(
        r'^\[[^\]\n]+\] INFO \[overlap\|task-([01])\] '
        r'\[Producer clientId=connector-producer-overlap-\1, '
        r'transactionalId=connect-probe-overlap-\1\] '
        r'Instantiated a transactional producer\. '
        r'\(org\.apache\.kafka\.clients\.producer\.KafkaProducer:\d+\)\s*$'
    )
    found = {match.group(1) for line in log_lines if (match := pattern.fullmatch(line))}
    if found != {'0', '1'}:
        raise AssertionError('Missing task-specific transactional producer instantiation: ' + repr(found))
