# Shard ledger design

**Status: approved design, partly implemented.** `ShardLedger` and `ShardLedgerCodec` hold the record format, transitions and recovery rules, and `ShardLedgerStore` reads and writes the topic. `LedgerInit` is the operator command and `LedgerDeployment` the startup check. `LedgerCoordinator` runs in the connector and `LedgerSlot` in each task, but only a test plugin builds them; public startup stays fail-closed.

## Decision

Recovery must know things that Connect offsets and witnesses cannot prove about themselves. A Kafka **ledger topic** holds them. An operator creates it with a one-time `init` command; the connector maintains it from then on and never initializes it itself.

## What the record must answer

`StoredCheckpointReader` reports what Kafka holds. These questions remain:

| Question | Why the current topics cannot answer it |
|---|---|
| Is this shard new, or was its state lost? | Both cases look like "no offset, no witness" |
| Are these the original topics? | A deleted and recreated topic has the same name |
| Were both stores rewound together? | An older offset and witness still agree with each other |
| Which slot owns this shard, and who are its parents? | Task configs are a published copy, not the authority; DynamoDB eventually stops listing old parents |
| Where must a first read start? | A missing offset gives no baseline |

It also carries what the [age bound](#age-bound-on-unread-changes) needs to survive restarts.

## Why shards cannot be approved by hand

AWS describes shards as [created and deleted automatically](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/Streams), and an [AWS blog post](https://aws.amazon.com/blogs/database/build-scalable-event-driven-architectures-with-amazon-dynamodb-and-aws-lambda) gives them a lifespan of up to four hours. That is at least six new shards per table partition per day. Records last up to 24 hours. Any design needing a person to approve each shard will stall and then lose data.

## Comparison with the AWS adapter

The [DynamoDB Streams Kinesis Adapter](https://github.com/awslabs/dynamodb-streams-kinesis-adapter) (source read at `7f735b8`) keeps one lease per shard in a DynamoDB table. The ledger copies that model: one record per shard, and children follow their parents.

It differs on one point. In the adapter's `DynamoDBStreamsShardSyncer`, a shard with no lease and no leased ancestor starts at the configured initial position. A lost or emptied lease table therefore looks like a first start: `LATEST` can skip records, and `TRIM_HORIZON` replays whatever is retained. Here, a ledger without its `init` record halts.

An earlier draft put the first-start approval in a file on every worker. The `init` record detects the same failures without distributing a file. A file would also survive loss of the Kafka cluster, but the saved positions would not.

## Design

### Init record

Written once by the operator command. It holds its creation time, a random ledger ID, the stream ARN, connector name, slot count, Kafka cluster ID, and the **topic IDs** of the offset, witness and ledger topics. Kafka gives a recreated topic a new ID, and the 3.9.1 admin client exposes it.

The operator copies the ledger ID into the connector config. A missing record, or any mismatch, halts startup. Starting over means new topics and a new `init`, never a reset.

The command takes the properties files the deployment already uses, plus a `ledger.topic` line in the connector file. Create the topics first.

```
java -cp "$KAFKA_HOME/libs/*:<plugin directory>/*" io.github.himgang.ddbkfcon.coordination.LedgerInit \
  worker.properties connector.properties [--confirm-first-start]
```

Without the flag it only checks. It refuses if:

- the witness or ledger topic has ever held a record;
- the ledger has more than one partition;
- the data topic's `max.message.bytes` or the worker's `producer.max.request.size` is below 8388608 (8 MiB);
- the offset, witness or ledger topic can expire data or allows unclean leader election. The witness topic may use `cleanup.policy=delete` only with unlimited retention.

Startup repeats the topic checks, except for the unused-topic one. Offsets topics are shared across a Connect cluster, so `init` does not check for old offsets; one without a witness halts that shard.

The connector config also needs a `worker.fingerprint`. Print it on a known-good installation:

```
CLASSPATH="<plugin directory>/*" "$KAFKA_HOME/bin/kafka-run-class.sh" \
  io.github.himgang.ddbkfcon.connector.RunningWorker <plugin directory>
```

It covers the names and contents of the worker's and plugin's JAR files, so it changes with every upgrade.

### Ledger topic

One partition, compacted, written only by the connector instance through a fenced transactional producer. Each shard has one record:

```
PLANNED ──► STARTED ──► FINISHED
```

- **PLANNED:** slot, parent, start, generation and unread-since time. The start is `TRIM_HORIZON`, meaning everything DynamoDB still retains when the shard is first read, or an exact sequence. `LATEST` is not offered: it can skip records. Written before any task may read the shard.
- **STARTED:** written once the connector sees the shard's first committed witness.
- **FINISHED:** written once it sees the matching `SHARD_END`. A child may be planned only when its parent is FINISHED. DynamoDB reports at most one parent per shard.

STARTED and FINISHED records also carry a **high-water mark**: the partition and offset of a witness already seen in the witness topic, refreshed periodically.

### Recovery rules

| Ledger | Offset and witness | Result |
|---|---|---|
| No record | anything | Halt |
| PLANNED | both absent | Start at the planned position |
| PLANNED | agree | Resume; the connector then records STARTED |
| STARTED | both absent | **Halt: state was lost** |
| STARTED | agree, at or after the mark | Resume |
| STARTED | behind the mark | **Halt: state was rewound** |
| STARTED | at the mark's offset but different, or the mark's checkpoint elsewhere | **Halt: history was rewritten** |
| FINISHED | matching `SHARD_END` | Nothing to read |
| any | disagree or unavailable | Halt |

The ledger supplies the anchor; `CheckpointReconciler` still applies the ownership, visibility, lineage and retention checks. Tasks only read the ledger. They must use the same hidden-transaction check as `StoredCheckpointReader`.

### Age bound on unread changes

DynamoDB may delete a change 24 hours after it was made, and need not report that it did. So each task computes how old the oldest unread change *could* be and halts at 23 hours, before it reads. It checks again after the read, in case the process was suspended in between. It logs a warning at 12 hours.

The bound comes from a time before which nothing is unread:

| Situation | Unread since |
|---|---|
| Shard without a parent, nothing read yet | The `init` record's creation time |
| Child shard, nothing read yet | The later of its parent's last value and the last listing that showed the parent open |
| After a committed batch | The creation time of the newest change in it, stored in the witness (v2) in the same transaction |
| Finished shard | Not checked; nothing is left to read |

**The promise starts at `init`.** Changes made after it are delivered or the connector halts. Older changes are read if DynamoDB still has them. Covering them too would halt every first start, because the oldest retained change is always about 24 hours old. The connector must therefore first run within 23 hours of `init`.

The listing rule keeps an idle table healthy: its shards keep closing without any change to move the bound. An open idle shard moves it only when it closes, which AWS says takes about four hours. A shard that stayed open and idle for 23 hours would halt for no reason.

The bound assumes that:

- changes in a shard are listed in the order they were made, and a child's changes come after its parent closed;
- worker, operator and DynamoDB clocks agree to well within the one-hour margin. A task halts if a change appears more than five minutes in its future, but a fast clock or an idle table hides the difference. Run NTP;
- a listing is not more than minutes out of date.

**A halt here is final for that ledger,** because the bound only gets older. Recovering means a backfill or accepting the loss, then new topics and a new `init`.

## Known gaps in this design

- **First-batch window.** If both stores are lost after a shard's first commit but before STARTED is written, the shard replays from its planned start. That duplicates records but does not lose any still retained by DynamoDB.
- **Mark interval.** A rewind to a point after the latest mark goes unnoticed. Unclean leader election must be disabled and replication sized so that this requires an operator action, not a broker failure.
- **Two connector instances.** A writer fences all earlier writers first and reads second. The last one to open therefore always holds the current ledger, even an old instance that starts late, and the others' next commit fails. No state is overwritten, but an old instance can still interrupt the right one. A fenced instance stops and fails the connector rather than reopen in a loop. Its tasks keep reading the shards they have, but no new shard starts until an operator restarts the connector, so this failure needs an alert.
- **Task restarts.** Publishing new shards through task configs restarts the connector's tasks, and shard turnover makes that frequent. Batching helps; the cost must be measured.
- **Growth.** `FixedSlotOwnershipValidator` currently requires every past shard to stay in the manifest forever. A pruning rule is needed: for example, drop a FINISHED shard once all its children are FINISHED and DynamoDB no longer lists it.
- **Trust.** Anyone who can write to the ledger topic can forge state. ACLs must limit it to the connector and the `init` command.
- **Unknown parents.** On the first discovery, a parent DynamoDB no longer lists is accepted as expired, because `TRIM_HORIZON` never promised its records. Later, the same thing means a shard was missed and the connector must halt. A parent counts as gone only when two complete listings show the child and lack the parent. That guards against one stale listing; it is not proof.
- **Late first read.** A planned shard that waits too long can lose its oldest records before it is read, and `TRIM_HORIZON` then starts at the next one without an error. The [age bound](#age-bound-on-unread-changes) halts first.

## Not solved here

- **Retention on real AWS:** the age bound's assumptions are untested against DynamoDB. See [retention continuity](retention-continuity.md).
- **Alerting:** a halt is a failed task or connector. Someone must watch for it, and for the 12-hour warning.
- **Changes before the first read:** `TRIM_HORIZON` covers only what DynamoDB still retains. Older table contents need a separate backfill.
- **Stale task writers** within one slot, beyond Connect's own fencing.

## Build order

1. **Done:** record format, transitions and recovery rules, with every row of the table tested.
2. **Done:** ledger reader and fenced writer, and witness offsets from `StoredCheckpointReader`. `ShardLedgerProbe` tests stale, late and dead writers, open transactions and a recreated ledger topic on a real broker. Rewound offset and witness topics are covered only by unit tests of the recovery rules.
3. **Done:** the `init` command and startup checks, tested on a real broker including a recreated witness topic. Replication and ACLs are not checked.
4. **Done:** `TRIM_HORIZON` starts, including shards that never held a record, and `ShardDiscovery`, which lists shards and plans new ones after their parents.
5. **Done, test plugin only:** `LedgerCoordinator` records witnesses in the ledger, discovers shards, commits plans, then publishes task configs. It stops when fenced or when history was missed. `LedgerSlot` checks a task's assignment against the ledger and applies the recovery rules. The [live rollover fixture](../tests/connect-eos/live-reader.md#shard-rollover) covers crashes and a takeover. The sealed profile pins the ledger topic and ID.
6. **Done, test plugin only:** the age bound, including a live check that tasks refuse to read after a day offline.
7. **Done:** the [design review](design-review.md), which lists what is still needed before an AWS test and proposes that test.

## Open question

**How large is the target table?** Partition count decides whether restarting tasks for new shards is affordable or needs a different mechanism.
