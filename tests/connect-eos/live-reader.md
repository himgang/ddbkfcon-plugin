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

## Shard rollover

```sh
CONNECT_CONFIGURED_ROLLOVER_ONLY=1 bash scripts/test-connect-eos.sh --docker
CONNECT_LEDGER_FROZEN_WORKER_ONLY=1 bash scripts/test-connect-eos.sh --docker
CONNECT_SUPERVISED_PLUGIN_ONLY=1 bash scripts/test-connect-eos.sh --docker
CONNECT_AWS_REHEARSAL_ONLY=1 bash scripts/test-connect-eos.sh --docker
CONNECT_AWS_AT_LEAST_ONCE=1 bash scripts/test-connect-eos.sh --docker
```

`LedgerRolloverFixture` runs the connector, started from its configuration, on a stream of two roots. One root splits into two children and the other later gets one child.

- **Crash 1:** the worker is killed after a parent's `SHARD_END` commits but before the ledger records it.
- **Crash 2:** the worker halts after the ledger holds the children but before Connect is told to publish them.
- **Takeover:** another instance opens the ledger. The connector must fail without planning the next child, while its running tasks finish their shards. A restart then recovers.
- **A day offline:** the worker restarts with its task clock 24 hours ahead. Both tasks must refuse to read, although the stream would still answer.

The runner checks that every record is committed once, that children come after their parents, and that the witness chains, ledger entries and REST offsets agree.

## Started from configuration

```sh
CONNECT_CONFIGURED_START_ONLY=1 bash scripts/test-connect-eos.sh --docker
```

This runs `ConfiguredSource`, the startup in the [approved design](../../docs/startup-design.md), with no `init` command or prepared topics. The worker keeps ordinary settings: JSON converters and the default message size. The stream is still in memory, and no other connector shares the worker.

- **Start:** Connect refuses five unsafe configurations and creates nothing. A first start at `LATEST` is killed before it delivers anything, then skips only the older change. A restart continues. With the witness topic deleted, and then the ledger topic too, the connector refuses to start and writes nothing.

## At least once

```sh
CONNECT_AT_LEAST_ONCE_ONLY=1 bash scripts/test-connect-eos.sh --docker
CONNECT_AT_LEAST_ONCE_EOS_WORKER_ONLY=1 bash scripts/test-connect-eos.sh --docker
```

`ConfiguredSource` without `exactly.once.support`, on a worker with exactly-once off (Connect's default) and then on. With it on, Connect uses transactions even if the connector does not ask for them, so changes do not repeat.

Each change must be delivered at least once, and first delivered in order, with children after parents. The run kills a worker before any offset is saved, freezes and replaces one during a read and then wakes it, and crashes one while it plans a child. The connector must then refuse to read after a day offline, and refuse to start once its offsets are deleted. With exactly-once off, Connect must also refuse a connector that requires it.

## On three brokers

```sh
CONNECT_THREE_BROKERS_ONLY=1 bash scripts/test-connect-eos.sh --docker
CONNECT_THREE_BROKERS_AT_LEAST_ONCE_ONLY=1 bash scripts/test-connect-eos.sh --docker
```

The supervised plugin and the AWS test writer run against `scripts/fake_dynamodb.py`, on three brokers with three replicas of every topic and `min.insync.replicas=2`. While changes flow, each broker is killed and replaced in turn, so every partition loses its leader, and changes must keep arriving without it. Then two brokers are killed at once for 15 seconds, so Kafka refuses writes. The connector must never fail or need a restart, and the output must match the writer's journal. All three brokers share one machine and disk, so this does not cover a slow or divided network.

## Limits

- In the first two cases, source data, worker pins, ownership, freshness and retention evidence are synthetic. The supervised plugin case installs the real [supervised plugin](../../docs/supervised-aws-test.md) in a worker without a network. The rollover and frozen worker cases run the same startup with an in-memory stream. The frozen worker case stops a whole worker during a read, lets another finish the shard, then wakes the first. The head attestation is built from the observations it approves, so it is not evidence of a trustworthy authority.
- The rollover case uses the real age bound, but no stream here ever trims a record. There is no stale-writer or real DynamoDB Streams coverage.

## On a shared cluster

`CONNECT_SHARED_CLUSTER_ONLY=1` (exactly once) and `CONNECT_SHARED_CLUSTER_AT_LEAST_ONCE_ONLY=1` run the connector the way users will: two workers with Connect's own JSON converters and number of offsets partitions, and unrelated connectors running beside it. After every step, the other connectors must deliver new records, in order and in the worker's format.

1. Both connectors start, with work on both workers.
2. Another connector joins during a shard change.
3. The worker that runs our connector is killed, and the other one takes over everything.
4. Our connector is deleted and created again with `initial.position=LATEST`. It continues from its saved progress, repeats nothing, and adds almost nothing to the shared log while idle.
5. Our connector is stopped and its offsets are deleted through Connect's REST API. It refuses to continue, writes nothing, and the other connector keeps its offsets.

The first runs found two faults, both fixed: an exactly-once task took five minutes to refuse when its offset and witness disagreed, and logged about 20 lines a second while it waited. It now takes about 30 seconds.
