# ddbkfcon-plugin: development checkpoint

**Not alpha-ready.** Alpha is scoped to multiple concurrent tasks with fixed shard-to-slot ownership. Same-slot worker recovery is in scope; moving a shard between slots is not. Public connector and task startup remain fail-closed. Never enable them via an environment variable or a REST setting.

## What works and what is verified

- The connector module contains sealed-profile and published-manifest admission, checkpoint batch/witness encoding and reconciliation, retention and starting-position checks, and an internal SDK reader. Tests with a fake SDK cover exact inclusive baselines, exclusive resume, iterator renewal, and no SDK calls when evidence is missing, mismatched, or expired.
- Isolated Kafka and Connect 3.9.1 runs exercised the real connector lifecycle via a separate test-only plugin, with synthetic authority and source data. Both fixed slots resumed after orderly restart. Integrated pre-commit crash recovery showed pending records only under `read_uncommitted`, exact replay, and one committed copy per shard; the post-commit control did not replay committed progress. Committed output, progress and terminal witnesses, and backing and REST offsets matched.
- A separate retention fixture recovered using persisted parent evidence and halted after explicit removal of that evidence. This is not proof of time-based retention or compaction. The orderly cross-slot experiment is retained as research, not an alpha release gate or fencing proof.

- `SdkFixedSlotReader` emits one shard batch per poll through `CheckpointBatchBuilder`: JSON-bytes data, then the witness, all with the recoverable checkpoint offset. It holds that shard until the exact emitted checkpoint is the admitted head, writes `SHARD_END` after a final page, and backs off a bounded number of times on throttling, 5xx and connection failures. Fake-SDK tests feed each batch's stored offset and witness back through recovery. This path has not run in a live worker, and nothing in production code reads witnesses from Kafka or supplies head, ownership or retention evidence.

## Before an AWS test or release

- Build the trusted test deployment that supplies current worker/profile and manifest evidence, an independently justified fresh baseline or latest committed head, complete lineage, a conservative unread-history bound, and a stop margin. Do not derive freshness from missing offsets or trust two stores solely because they match. Confirm effective configuration enforcement, evidence retention, same-slot stale-writer rejection, and the gap-recovery procedure; isolated synthetic success does not establish these guarantees.
- Use only a disposable test table, stream, and scoped role after explicit approval for AWS access. No real AWS resources have been used. Do not replace or relax the DynamoDB Local archive checksum pin.
- Read [environment readiness](docs/environment-readiness.md), the [handover](docs/HANDOVER.md), the [coordination proposal](docs/coordination-proposal.md), and the [integrated fixture runbook](tests/connect-eos/real-fixed-slot.md). Follow the [isolation skill](.agents/skills/isolated-kafka-broker-test/SKILL.md) for live local broker tests. Keep code writes under `/home/himgang/code` and use DCO sign-off (`git commit -s`).
