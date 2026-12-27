# Production SDK reader in a live worker

These cases run the production `SdkFixedSlotReader`, checkpoint batches and connector/task lifecycle in distributed Connect 3.9.1 with two concurrent tasks. A separate test-only plugin supplies an in-memory `DynamoDbStreamsClient`; no AWS client, endpoint or credential is involved.

```sh
# With the tool environment from real-fixed-slot.md; omit --docker where unshare works.
CONNECT_LIVE_READER_ONLY=1 bash scripts/test-connect-eos.sh --docker
CONNECT_LIVE_READER_PRECOMMIT_CRASH_ONLY=1 bash scripts/test-connect-eos.sh --docker
```

Each shard has five records in pages of two and ends with a null iterator. Every client instance throttles its first read. Only the first page is visible until the runner opens a gate, so the worker is killed while its tasks are idle.

- **Post-commit crash:** each replacement must resume strictly after the committed record.
- **Pre-commit crash:** the outer plugin holds each transaction open. The replacement must find nothing committed and write identical records and witnesses. Exactly one copy may commit.

Every poll rebuilds the recovery cut from Kafka: Connect's stored offset and the shard's `read_committed` witness chain. The production recovery decision must accept the pair. The runner compares output, witnesses, backing offsets and REST offsets with an independent v1 wire oracle, and checks that a finished shard is not read again. Workers use `ByteArrayConverter` for keys and values.

## Limits

- Source data, worker pins, ownership, freshness and retention evidence are synthetic. The head attestation is built from the observations it approves, so it is not evidence of a trustworthy authority.
- The fixture's witness reader is test code. Tasks share one witness partition, so another task's open transaction can hide a committed witness. The fixture waits for the offset and witness to agree. If both are hidden, it would see a fresh shard; a production reader must not treat that absence as freshness.
- There is no parent/child shard, retention expiry, stale-writer or real DynamoDB Streams coverage.
