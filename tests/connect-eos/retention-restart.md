# Synthetic checkpoint and lineage retention

From the repository root, use local, unpacked Kafka 3.9.1 and a compatible JDK:

```sh
KAFKA_HOME=/path/to/kafka_2.13-3.9.1 bash scripts/test-retention-restart.sh
```

If Linux user/network namespaces are unavailable, use local Docker access and a
preloaded Python image (the runner does not pull):

```sh
JAVA_HOME=/path/to/jdk KAFKA_HOME=/path/to/kafka_2.13-3.9.1 \
  RETENTION_DOCKER_IMAGE=python:3.12-slim-bookworm \
  bash scripts/test-retention-restart.sh --docker
```

Offline (no broker):

```sh
python3 -B -m unittest discover -s tests/connect-eos -p test_retention_restart.py
```

The runner checks namespace identity and loopback, then validates the generated
cluster ID before writing. Docker runs in the foreground with no published ports
or network access other than loopback. The namespace runner isolates host TCP,
not the host filesystem or Unix sockets. Use trusted code only.

The broker test advances the discovery log's start offset with Kafka DeleteRecords
to model pruned discovery deterministically. A restarted broker retains the
child checkpoint and explicit empty-parent completion on a separate compact-policy
topic. The fixture replays that evidence, resumes the child, and verifies its
output and advanced checkpoint. A parent completion tombstone then creates a
missing-evidence case; after a second restart, the fixture must halt specifically
for missing parent completion and leave both Kafka logs unchanged.

The test deliberately holds compaction off during the run. It does not exercise
time-based deletion, compaction, Connect offset/transaction behavior, actual
DynamoDB Streams behavior, or production retention continuity. See
[`docs/retention-continuity.md`](../../docs/retention-continuity.md).
