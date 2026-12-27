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

Every poll rebuilds the recovery cut from Kafka: Connect's stored offset and the shard's `read_committed` witness chain. The production `StoredCheckpointReader` makes both observations and the production recovery decision must accept the pair. The runner compares output, witnesses, backing offsets and REST offsets with an independent v1 wire oracle, and checks that a finished shard is not read again. Workers use `ByteArrayConverter` for keys and values.

Before the post-commit case starts its worker, `StoredCheckpointProbe` runs that reader against real transactions. Another producer's open transaction hides a committed witness from `read_committed` consumers; the reader must report it as unavailable, leave unrelated shards readable, and ignore an aborted successor. `ShardLedgerProbe` then checks the [shard ledger](../../docs/shard-ledger.md) writer: a stale, late or dead writer cannot overwrite newer entries. It also runs the `init` command and the startup checks.

## Limits

- Source data, worker pins, ownership, freshness and retention evidence are synthetic. The head attestation is built from the observations it approves, so it is not evidence of a trustworthy authority.
- There is no parent/child shard, retention expiry, stale-writer or real DynamoDB Streams coverage.
