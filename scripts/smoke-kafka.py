#!/usr/bin/env python3
"""Produce and consume one record in a disposable local Kafka topic."""
import os
import shlex
import subprocess
import sys
import uuid


def main():
    compose = shlex.split(os.environ.get('COMPOSE_COMMAND', 'docker compose'))
    if not compose:
        raise ValueError('COMPOSE_COMMAND must not be empty')
    topic = 'ddbkfcon-smoke-' + uuid.uuid4().hex
    message = 'local-infrastructure-smoke'

    def kafka(tool, *args, input_text=None):
        return subprocess.run(
            compose + ['exec', '-T', 'kafka', '/opt/kafka/bin/kafka-' + tool + '.sh',
                       *args], input=input_text, text=True, capture_output=True,
            timeout=90, check=True)

    created = False
    try:
        kafka('topics', '--bootstrap-server', 'kafka:9092', '--create',
              '--topic', topic, '--partitions', '1', '--replication-factor', '1')
        created = True
        kafka('console-producer', '--bootstrap-server', 'kafka:9092', '--topic', topic,
              input_text=message + '\n')
        result = kafka('console-consumer', '--bootstrap-server', 'kafka:9092',
                       '--topic', topic, '--from-beginning', '--max-messages', '1',
                       '--timeout-ms', '30000')
        if result.stdout.splitlines() != [message]:
            raise RuntimeError(f'unexpected Kafka output: {result.stdout!r}')
        print('PASS: Kafka produced and consumed the expected record')
    finally:
        if created:
            kafka('topics', '--bootstrap-server', 'kafka:9092', '--delete', '--topic', topic)
            print(f'Deleted test topic: {topic}')


if __name__ == '__main__':
    try:
        main()
    except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as exc:
        print(f'FAIL: {exc}', file=sys.stderr)
        if isinstance(exc, subprocess.CalledProcessError) and exc.stderr:
            print(exc.stderr, file=sys.stderr)
        sys.exit(1)
