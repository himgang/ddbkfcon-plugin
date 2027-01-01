# User guide

> **Pre-releases are for testing only, not for data that matters.** Against real DynamoDB, only an earlier startup with exactly-once delivery and one open shard at a time has been tested. At-least-once delivery and several shards at once have only run against simulated streams. Nobody but the author has reviewed the code.

## Before you start

- **Kafka Connect in distributed mode, on Java 17 or later.** Only Apache Kafka 3.9.1 has been tested. On other versions the connector logs a warning and runs.
- **A DynamoDB table with a stream.** Choose *new and old images* to get both sides of each change.
- **A way to notice a stopped connector.** DynamoDB deletes changes after 24 hours, so a stopped connector must be fixed within 23 hours. See [alerts](#alerts).

The connector copies changes only. It takes no snapshot of existing items.

## Install

Download the ZIP from [Releases](https://github.com/himgang/ddbkfcon-plugin/releases). Unpack it into a directory on the `plugin.path` of every worker, then restart the workers. To build it yourself, see [testing](testing.md#the-installable-archive).

## Configure

Send this to Connect's REST API with your own stream ARN, topic and Kafka address:

```json
{
  "name": "orders-stream",
  "config": {
    "connector.class": "io.github.himgang.ddbkfcon.connector.DdbSourceConnector",
    "tasks.max": "2",
    "stream.arn": "arn:aws:dynamodb:<region>:<account>:table/<table>/stream/<label>",
    "topic": "orders-changes",
    "internal.kafka.bootstrap.servers": "kafka:9092",
    "key.converter": "org.apache.kafka.connect.converters.ByteArrayConverter",
    "value.converter": "org.apache.kafka.connect.converters.ByteArrayConverter",
    "producer.override.max.request.size": "8388608",
    "topic.creation.default.partitions": "6",
    "topic.creation.default.replication.factor": "-1",
    "topic.creation.default.max.message.bytes": "8388608"
  }
}
```

| Setting | Meaning |
|---|---|
| `stream.arn` | The stream to read. It also selects the AWS region |
| `topic` | The output topic |
| `internal.kafka.bootstrap.servers` | The Kafka cluster that Connect writes to. Put security settings for the same cluster under `internal.kafka.` too, such as `internal.kafka.security.protocol` |
| `initial.position` | Where a first start begins. `TRIM_HORIZON`, the default: everything DynamoDB still has. `LATEST`: changes from about five minutes before the first start |
| `exactly.once.support` | The [delivery guarantee](#choose-a-delivery-guarantee) |
| `tasks.max` | How many tasks share the shards |

The rest are Connect's own settings. The connector writes JSON itself, so both converters must be `ByteArrayConverter`. One change can be as large as 8 MiB as JSON, so an existing output topic needs `max.message.bytes` of at least 8388608. Connect rejects an unsafe setting and says why.

**These cannot be changed later:** `stream.arn`, `topic`, `tasks.max` and the delivery guarantee. To change one, [start over](#start-over).

### AWS access

Credentials come from the [AWS SDK's default chain](https://docs.aws.amazon.com/sdk-for-java/latest/developer-guide/credentials-chain.html) on the worker, never from the connector configuration. The connector needs only this:

```json
{
  "Version": "2012-10-17",
  "Statement": [{
    "Effect": "Allow",
    "Action": ["dynamodb:DescribeStream", "dynamodb:GetShardIterator", "dynamodb:GetRecords"],
    "Resource": "arn:aws:dynamodb:<region>:<account>:table/<table>/stream/*"
  }]
}
```

AWS charges for `GetRecords` calls, which the connector makes all the time, even when nothing changes. See [DynamoDB pricing](https://aws.amazon.com/dynamodb/pricing/).

### Kafka access

If your cluster uses ACLs, the `internal.kafka.*` identity must be able to create, describe, read and write the connector's two topics, `<name>-ddbkfcon-witness` and `<name>-ddbkfcon-ledger`, and read their settings. It also needs to describe the cluster and the output topic with its settings, and to use the transactional ID `ddbkfcon-ledger-<name>-ddbkfcon-ledger`. **Nothing else should be able to write to those two topics, or delete them.** They hold the connector's progress.

## Choose a delivery guarantee

| `exactly.once.support` | Guarantee | Needs |
|---|---|---|
| `requested`, or not set | **At least once.** No change is skipped, but some can repeat | Nothing |
| `required` | **Exactly once** for consumers that use `isolation.level=read_committed` | `exactly.once.source.support=enabled` on every worker |

With at-least-once, **a crash can repeat about the last minute of changes,** because Connect saves progress every 60 seconds by default (`offset.flush.interval.ms` on the worker). Repeats can also arrive after newer changes to the same item. If that matters, compare `source.sequence_number` for the same item, as a number.

## Read the events

[The event format](debezium-style-format.md#contract) lists every field. All changes to one item have the same key, so they are in the same partition and in order.

## Alerts

Connect does not restart a failed connector or task. Alert on these:

| Watch | What it means |
|---|---|
| `GET /connectors/<name>/status`: the connector **or any task** is `FAILED` | It has stopped, in full or in part. The `trace` says why |
| `may have unread changes from` in a worker's log | 12 hours have passed without proof that everything was read. **You have 11 hours left** |
| `Shard coordination will retry` in a worker's log, for more than a few minutes | DynamoDB or Kafka cannot be reached. After 15 minutes the connector fails |

Once running, the connector waits through a Kafka or DynamoDB outage of up to 15 minutes. If Connect starts it or one of its tasks *during* an outage, that start can fail after about 30 seconds and needs a restart.

A failed connector can leave its tasks running. They finish their shards, but no new shard starts, so check both.

## When it stops

Fix the cause, then restart what failed:

```sh
curl -X POST '<connect>/connectors/<name>/restart?includeTasks=true&onlyFailed=true'
```

| The trace says | What to do |
|---|---|
| `Could not list the stream's shards`, at a first start | Check the ARN, credentials and network, then restart |
| `Streams reads kept failing` or `Shard coordination has failed since` | An outage of more than 15 minutes. Restart once it is over |
| `another instance took over` | Another copy of this connector started. Make sure only one cluster runs it, then restart |
| `clock is behind` | Synchronize the worker's clock, then restart |
| `must be at least 8388608` | Raise that limit, then restart |
| `may have unread changes from`, `Shards were missed` or `Required Streams history is missing` | Changes may be lost for good. Copy the table's current items another way, then [start over](#start-over) |
| `Saved progress is incomplete`, `Cannot continue shard` or `Committed witnesses were lost` | After a long Kafka outage, restart first: the progress may only have been unreadable. If the error returns, an offset or internal topic was deleted, damaged or moved back. Restore it if you can. Otherwise [start over](#start-over) |

### Start over

Delete the connector and create it with **a new name**. It then makes a first start from `initial.position`. With `TRIM_HORIZON`, changes from the last 24 hours that were already delivered are sent again.

Deleting a connector and creating it with the same name is not starting over. It continues from its saved progress.

**Never delete the connector's offsets and both of its topics together while keeping its name.** That looks like a first start, and changes that DynamoDB has already deleted are missed without an error.

## Limits

- Output is JSON only, without a schema registry.
- `transforms` and `errors.tolerance=all` are refused, because they could drop progress records. Do not set them through a config provider, where the connector cannot see them change.
- The ledger keeps an entry for every shard it has ever read.
- There are no metrics of its own yet.
