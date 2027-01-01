# ddbkfcon-plugin

A Kafka Connect source connector that copies changes from Amazon DynamoDB Streams into Kafka. It keeps all of its progress in Kafka, so it needs no DynamoDB lease table.

> **Not usable yet.** The public connector deliberately refuses to start, and nothing has been released. The [release plan](docs/release-plan.md) lists what is missing.

## What it is designed to do

- **Deliver each change once,** using Kafka Connect's exactly-once support for source connectors. Consumers must read with `isolation.level=read_committed`.
- **Keep the order of changes to each item.** A child shard is read only after its parent is finished.
- **Stop rather than skip.** DynamoDB deletes stream records after 24 hours. If changes may have gone unread for 23 hours, or saved progress is missing or damaged, the connector halts and says why.

It does not take a snapshot of existing items, recover expired changes, or write to DynamoDB.

## How it works

| Kafka topic | Holds |
|---|---|
| Output | One JSON event for each change |
| Offsets | Kafka Connect's own record of progress |
| Witness | A second record of progress, committed in the same transaction as the events |
| Ledger | Every known shard, the task slot that reads it, and whether it is planned, started or finished |

An operator creates the ledger once with an `init` command. After that, the connector finds new shards itself and gives each to a fixed task slot. After a restart or crash, a task continues only if the offset, witness and ledger agree. Kafka's transaction fencing stops an old worker that wakes up late from writing.

The [shard ledger](docs/shard-ledger.md) explains the design and its recovery rules.

## Events

Each event's key holds the stream's ARN and the item's key, so all changes to one item go to the same Kafka partition. The value has the item before and after the change:

```json
{
  "version": 1,
  "op": "u",
  "before": {"id": {"type": "S", "data": "42"}, "count": {"type": "N", "data": "1"}},
  "after": {"id": {"type": "S", "data": "42"}, "count": {"type": "N", "data": "2"}},
  "source": {"event_type": "MODIFY", "sequence_number": "...", "creation_time": "..."}
}
```

`op` is `c`, `u` or `d`. `source` is shortened here. The format resembles Debezium's but is not compatible with it. See the [full format](docs/debezium-style-format.md).

## What has been tested

A separate test plugin, built from the same code, ran for three days against one small DynamoDB table in December 2026. All 142,266 changes it was meant to deliver arrived once and in order, through killed and frozen workers, throttling and shard changes. After a day offline it refused to continue, as designed.

That table only ever had one open shard at a time, and Kafka had a single broker. Several shards at once were tested only with simulated streams. The [results](docs/aws-test-results.md) list what was and was not shown.

## Build

You need JDK 17 or later, Maven and Python 3. Kafka Connect 3.9.1 is the only version the connector has run on.

```sh
mvn clean verify
```

[Packing it for a Connect worker](docs/testing.md#the-installable-archive) gives one ZIP with its libraries and licences. The connector in it still refuses to start.

This needs no AWS account. [Testing](docs/testing.md) covers the tests that use a real Kafka broker and the DynamoDB emulators.

## Documentation

- **Design:** [shard ledger](docs/shard-ledger.md), [design review](docs/design-review.md), [source positions](docs/source-position-codec.md), [event format](docs/debezium-style-format.md)
- **Safety:** [retention](docs/retention-continuity.md), [configuration](docs/config-safety.md)
- **AWS test:** [results](docs/aws-test-results.md), [setup and cost](docs/aws-test-setup.md), [running it](docs/aws-test-run.md), [test plugin](docs/supervised-aws-test.md)
- **Background:** [early plans and experiments](docs/history), including why the connector does not use the Kinesis Client Library

## Related projects

- [AWS DynamoDB Streams Kinesis Adapter](https://github.com/awslabs/dynamodb-streams-kinesis-adapter) reads the same streams through the Kinesis Client Library.
- [Trustpilot's kafka-connect-dynamodb](https://github.com/trustpilot/kafka-connect-dynamodb) is another source connector for DynamoDB.

## Contributing and license

See [CONTRIBUTING.md](CONTRIBUTING.md) and the [Code of Conduct](CODE_OF_CONDUCT.md). Commits need a Developer Certificate of Origin sign-off. Report vulnerabilities [privately](SECURITY.md).

Licensed under the [Apache License 2.0](LICENSE). See also [NOTICE](NOTICE).
