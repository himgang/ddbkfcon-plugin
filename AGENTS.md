# ddbkfcon-plugin: development checkpoint

**Pre-release, for testing only.** The public connector starts from its configuration alone, as the [approved design](docs/startup-design.md) describes. The owner decided on 1 January 2027 that a pre-release may come before the second AWS test and the independent review; the first full release may not. Never describe it as ready for data that matters before then.

- A first start is allowed only when the ledger, the witnesses and the saved offsets are **all** missing. Losing only some of them must halt the connector.
- Moving a shard between slots, and changing the stream, topic, `tasks.max` or delivery guarantee under the same name, are out of scope.
- Use Kafka Connect's own settings wherever they exist. Add one only if nothing in Connect covers it.

## What works and what is verified

- `DdbSourceConnector` adds nothing to `ConfiguredSource`, which the live fixtures and the supervised AWS plugin also extend. `CONNECT_ARCHIVE_ONLY` installs the ZIP and runs it with the configuration in the [user guide](docs/user-guide.md), so keep the two in step. The sealed profile, `FixedSlotConnector`, `LedgerInit` and `RunningWorker` belong to an earlier startup that only older tests use.
- The connector module contains sealed-profile and published-manifest admission, checkpoint batch/witness encoding and reconciliation, retention and starting-position checks, and an internal SDK reader. Tests with a fake SDK cover exact inclusive baselines, exclusive resume, iterator renewal, and no SDK calls when evidence is missing, mismatched, or expired.
- Isolated Kafka and Connect 3.9.1 runs exercised the real connector lifecycle via a separate test-only plugin, with synthetic authority and source data. Both fixed slots resumed after orderly restart. Integrated pre-commit crash recovery showed pending records only under `read_uncommitted`, exact replay, and one committed copy per shard; the post-commit control did not replay committed progress. Committed output, progress and terminal witnesses, and backing and REST offsets matched.
- A separate retention fixture recovered using persisted parent evidence and halted after explicit removal of that evidence. This is not proof of time-based retention or compaction. The orderly cross-slot experiment is retained as research, not an alpha release gate or fencing proof.

- `SdkFixedSlotReader` emits one shard batch per poll through `CheckpointBatchBuilder`: JSON-bytes data, then the witness, all with the recoverable checkpoint offset. It holds that shard until the exact emitted checkpoint is the admitted head, writes `SHARD_END` after a final page, and backs off for at most 15 minutes on throttling, 5xx, connection and credential renewal failures. Fake-SDK tests feed each batch's stored offset and witness back through recovery. The [live reader fixture](tests/connect-eos/live-reader.md) runs it in a real worker with an in-memory Streams client and recovers from stored offsets and committed witnesses after pre-commit and post-commit crashes. `StoredCheckpointReader` observes the stored offset and witness, and reports a witness that an open transaction may be hiding as unavailable, never absent. An absent observation is not freshness.

## Before an AWS test or release

- Do not derive freshness from missing offsets alone, or trust two stores solely because they match. Success with a simulated stream does not establish a guarantee on AWS.
- Use only a disposable test table, stream, and scoped role after explicit approval for AWS access. Real AWS resources have been used once, in the approved [December 2026 test](docs/aws-test-results.md); they are deleted, and that approval does not cover another run. Do not replace or relax the DynamoDB Local archive checksum pin.
- Read the [shard ledger](docs/shard-ledger.md), the [design review](docs/design-review.md), the [AWS test results](docs/aws-test-results.md), the [release plan](docs/release-plan.md) and the [integrated fixture runbook](tests/connect-eos/real-fixed-slot.md). Documents in `docs/history/` are background, not the current design. Follow the [isolation skill](.agents/skills/isolated-kafka-broker-test/SKILL.md) for live local broker tests. Keep code writes under the folder that contains this repository and use DCO sign-off (`git commit -s`).
