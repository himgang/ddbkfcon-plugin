# Starting the public connector

**Status: approved by the owner on 1 January 2027. Built. The public connector starts this way.**

## Decision

The connector is a plugin for an existing Kafka Connect cluster, and its configuration decides how it starts. There is no `init` command, approval file or ledger ID to copy. This is how Debezium and the Kinesis Client Library (KCL) behave.

```json
{
  "name": "orders-stream",
  "config": {
    "connector.class": "io.github.himgang.ddbkfcon.connector.DdbSourceConnector",
    "tasks.max": "2",
    "stream.arn": "arn:aws:dynamodb:...",
    "topic": "orders-changes",
    "initial.position": "TRIM_HORIZON",
    "internal.kafka.bootstrap.servers": "kafka:9092",
    "exactly.once.support": "requested",
    "key.converter": "org.apache.kafka.connect.converters.ByteArrayConverter",
    "value.converter": "org.apache.kafka.connect.converters.ByteArrayConverter",
    "producer.override.max.request.size": "8388608"
  }
}
```

### Settings

**Use Kafka Connect's own settings wherever they exist, and add one only when nothing in Connect covers it.** The connector adds four:

| Setting | Why Connect has none |
|---|---|
| `stream.arn` | The source. It also selects the AWS region |
| `topic` | The output topic. Sink connectors have `topics`; source connectors have no standard setting |
| `initial.position` | Where a first start begins. Optional |
| `internal.kafka.*` | Connect does not tell a plugin how to reach Kafka. Only `bootstrap.servers` is required; security settings use the same prefix |

Everything else is Connect's: `tasks.max`, `exactly.once.support`, converters, `producer.override.*`, and `topic.creation.*` for the output topic. AWS credentials come from the AWS SDK's default chain. The names of the two internal topics follow from the connector's name and are not settings. `witness.topic`, `ledger.topic`, `ledger.id` and `worker.fingerprint` go away.

## Delivery guarantee

The user chooses it with `exactly.once.support`, the setting Kafka Connect already has for source connectors. No setting of our own is needed.

| `exactly.once.support` | Guarantee | Needs |
|---|---|---|
| `requested` (Connect's default) | **At least once.** No change is skipped, but some can be repeated after a crash, restart or rebalance | Any distributed Connect cluster |
| `required` | **Exactly once,** for consumers that read with `isolation.level=read_committed` | `exactly.once.source.support=enabled` on the whole Connect cluster, which is off by default. Without it, Connect rejects the connector |

With at-least-once, a replaced worker that is still running can also write old changes after newer ones. Consumers that care should compare `sequence_number` for the same item.

Recovery differs, because without transactions the saved offset can lag behind what was sent, and a witness can be saved although its data was not:

| | Exactly once | At least once |
|---|---|---|
| Resume from | Offset and witness, which must agree | The saved offset only. A newer witness is normal and proves nothing |
| Before reading on in a shard | Wait for the batch to commit | Do not wait. Connect saves an offset only after everything before it was delivered, by default once a minute |
| Mark a shard started or finished, and start its children | When the witness is committed | When the saved offset shows it. Children can wait about a minute longer |
| Saved offset moved back | Halt | Repeat the changes. The ledger does not record progress between start and end, so this is not logged |
| Offset each record carries | The end of its batch, which commits as a whole | Its own position, because Connect can save it as soon as that record is delivered |
| Witness | One per batch | Only at a shard's end, to carry that offset |
| Started shard with no offset | Halt | Halt |
| Time of the oldest unread change | In the witness | In the saved offset, so that it always matches the position |

In both modes the connector halts at the 23-hour limit, and starts children only after their parent is finished. The mode is recorded in the ledger. In the first version, changing it needs a new connector name.

## First start and restart

| What the connector finds | What it does |
|---|---|
| No ledger, no witnesses, and no saved offset for any listed shard | First start: creates its topics and ledger, and starts at `initial.position` |
| A ledger that matches the configuration | Continues from saved progress; `initial.position` is ignored |
| Some of these but not others, or a mismatch | Halts and says what is missing or different |

`initial.position` works like the KCL setting, which is [only used when leases are first created](https://docs.aws.amazon.com/streams/latest/dev/kcl-configuration.html):

- `TRIM_HORIZON` (default, as in KCL): everything DynamoDB still has, up to 24 hours back.
- `LATEST`: changes made from five minutes before the first start. The margin allows for clocks that differ. The connector reads from the oldest change and skips older ones by creation time. Asking AWS for the latest position instead could lose changes if a worker crashed before saving its first one.

**What this gives up.** If the ledger, witnesses and offsets are all lost together, that looks like a first start. With `TRIM_HORIZON`, retained changes are sent again and expired ones are missed without an error. KCL has the same limit when its lease table is lost. The `init` command would have caught this; losing only some of the state is still caught.

**What does not change.** The connector still halts if changes may have gone unread for 23 hours. Debezium also [stops when its saved position is no longer available](https://debezium.io/documentation/reference/stable/connectors/mysql.html). To start over, use a new connector name.

## What moves out of the worker

Today's checks read the worker's settings file. A plugin in someone else's cluster cannot rely on that.

| Needed | Today | Proposed |
|---|---|---|
| Exactly-once | Always required, read from the worker file | The user's choice. With `required`, Connect itself checks the worker |
| Byte converters | Worker setting | Set on the connector, so other connectors are unaffected |
| 8 MiB messages | Worker setting | `producer.override.max.request.size`. Connect allows this by default, but an administrator can forbid it |
| Kafka connection | Worker file | `internal.kafka.*` connector settings, because Connect does not give plugins its own. Security settings use the same prefix |
| Offsets topic identity | Topic ID in the ledger | Dropped. A lost or rewound offset is still caught by comparing it with the witness and ledger |
| Witness and ledger topics | Created by hand | Created by the connector with safe settings, or checked if they exist |
| JAR fingerprint | Required | Dropped. The plugin logs its version and Connect's |

Transforms and `errors.tolerance=all` stay refused, because they could drop or change progress records.

## Requirements on the cluster

- Distributed mode. Exactly-once support only if the user chooses it.
- Java 17. Confluent Platform 8.3 and 8.4 [support 17, 21 and 25](https://docs.confluent.io/platform/current/installation/versions-interoperability.html), so a JAR built for 25 would not load on a cluster running 17 or 21. This replaces the plan's "21 first".
- A Kafka Connect version we test. Only 3.9.1 has been. An untested version should log a warning, not refuse.
- Permission for the connector to create, read and write its two internal topics.

## Limits

- Changing the stream, output topic or `tasks.max` needs a new connector name, because shards are tied to task slots. KCL has no such limit, so this is worth improving later.
- Events are JSON only. Other converters, such as Avro, would need witnesses to be written another way.
- A first start checks for saved offsets only for the shards DynamoDB still lists. Offsets of older shards cannot be found through Connect.
- If `transforms` is set through a config provider, its value can change later without the connector being told. See [configuration safety](config-safety.md).

## Rules this changes

`AGENTS.md` said never to enable startup through a REST setting, and never to derive a first start from missing offsets. This design does the first, and does the second only when the ledger and witnesses are missing too. The owner's approval of this document replaced those two rules at the final step below.

## How it would be built

1. **Done:** startup from configuration (`ConfiguredSource`). Covers internal topics, first-start rules, `initial.position`, and connector-level settings. See the [live tests](../tests/connect-eos/live-reader.md#started-from-configuration).
2. **Done:** at-least-once recovery (`AtLeastOnceSlot`), with its own [crash, frozen worker and shard change tests](../tests/connect-eos/live-reader.md#at-least-once). They show that nothing is skipped; repeats are allowed.
3. **Done:** Java 17, and one [installable archive](testing.md#the-installable-archive).
4. **Done:** [live tests on a shared Connect cluster](../tests/connect-eos/live-reader.md#on-a-shared-cluster) with other connectors running, in both guarantees. `LATEST` with a crash, lost internal topics, and `required` on a cluster that does not support it are tested without other connectors, in steps 1 and 2.
5. **Done:** the [supervised plugin](supervised-aws-test.md) starts through the same code, so later AWS tests run what will be released. It keeps its table name guard and approval file. The AWS test tools support both guarantees. The earlier startup (`LedgerInit`, `RunningWorker`, the sealed profile) now runs only in older tests and can be removed.
6. **Done:** the refusal was removed in a separate, final pull request, after the three-broker test. The [installed ZIP](testing.md#the-installable-archive) runs with the configuration in the [user guide](user-guide.md). The owner decided on 1 January 2027 that a **pre-release for testing** may come before the second AWS test and the independent review. Both are still required before the first full release.
