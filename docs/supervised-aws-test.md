# Supervised plugin for the AWS test

**Not a release.** It ran against AWS once, with [these results](aws-test-results.md). The test itself, its pass conditions and its stop conditions are in the [design review](design-review.md#proposed-aws-test). Each run needs the owner's explicit approval.

The published connector refuses to start. This separate plugin, `supervised/SupervisedSource.java`, joins the same parts so that they can run. It is built by hand and never enters the published artifact.

## What stops it from running by accident

- It reads only tables whose name starts with `ddbkfcon-test-`.
- It starts only with a `supervised.properties` file beside its JAR files. The submitted connector config must equal that file.
- The file pins the Kafka cluster, ledger ID and worker fingerprint. The fingerprint covers the plugin itself, so a rebuilt plugin needs a new approval.

These guard against mistakes, not against someone who controls the worker host.

## Setup

1. Build it into a new directory under the worker's `plugin.path`:

   ```
   mvn package
   mvn -pl ddbkfcon-connector dependency:build-classpath -DincludeScope=runtime \
     -Dmdep.outputFile=target/runtime-classpath.txt
   python3 scripts/build_supervised_plugin.py "$KAFKA_HOME" <plugin directory>
   ```

2. Create the topics. Data topic: `max.message.bytes=8388608`. Witness topic: one partition, `retention.ms=-1`, `retention.bytes=-1`. Offsets and ledger topics: compacted, and one partition for the ledger. Set `unclean.leader.election.enable=false`.
3. Write the worker file. It needs `exactly.once.source.support=enabled`, `producer.max.request.size=8388608`, an empty `config.providers`, and `ByteArrayConverter` for keys and values.
4. Write the connector file: `name`, `connector.class=io.github.himgang.ddbkfcon.connector.SupervisedSource`, `tasks.max` (at least 2), an empty `transforms`, `errors.tolerance=none`, `exactly.once.support=required`, `transaction.boundary=poll`, `stream.arn`, `topic`, `witness.topic` and `ledger.topic`.
5. Run `LedgerInit` and `RunningWorker` as described in the [shard ledger](shard-ledger.md#init-record). Add `ledger.id` and `worker.fingerprint` to the connector file.
6. Copy the connector file to `<plugin directory>/supervised.properties` and add `kafka.cluster.id`. **This is the approval.**
7. Start the worker with `connect-distributed.sh <worker file>` and no other argument, then submit the connector config.

`scripts/connect_eos_supervised.py` performs these steps in an isolated container without a network.

## Test tools

They are built into the plugin directory with the plugin, and also refuse tables without the `ddbkfcon-test-` prefix. Run each with `java -cp "$KAFKA_HOME/libs/*:<plugin directory>/*" io.github.himgang.ddbkfcon.connector.<tool>`.

| Tool | Use |
|---|---|
| `TestWriter <stream ARN> <new journal> <keys> <writes per second> <seconds>` | Writes numbered changes and journals each one DynamoDB confirmed. At most 50 a second for 12 hours |
| `OutputCheck <worker.properties> <connector.properties> <journal>` | Compares the Kafka topic with the journal. Exit 0: complete. Exit 3: only the newest changes are missing, so try again. Exit 1: a change is lost, duplicated, reordered or wrong, or the check itself failed |
| `StreamCheck <stream ARN> read` | Reads the whole stream and checks order, creation times, images and parent-child order. Stop the connector and the writer first |
| `StreamCheck <stream ARN> watch <minutes>` | Lists shards every minute and prints when each appears, closes and disappears. Safe beside the connector |

The table needs a string partition key named `id`, no sort key, and a stream with new and old images. A missing change stays at exit 3 if it is the last one for its key, so treat exit 3 as a loss if it lasts after the writer stops.

`CONNECT_AWS_REHEARSAL_ONLY` runs the plugin and these tools against `scripts/fake_dynamodb.py`, a loopback stand-in. It proves the plan and the tools, not how AWS behaves. `CONNECT_EMULATOR_ONLY=localstack` or `dynamodb-local` runs them against an emulator instead; see [the emulator rehearsal](../tests/connect-eos/emulators.md).

## AWS access

Credentials come from the AWS SDK's default chain in the worker's environment. The [setup script](aws-test-setup.md) creates the table and both identities. The connector's identity needs only this, on the test table's stream:

```json
{
  "Version": "2012-10-17",
  "Statement": [{
    "Effect": "Allow",
    "Action": ["dynamodb:DescribeStream", "dynamodb:GetShardIterator", "dynamodb:GetRecords"],
    "Resource": "arn:aws:dynamodb:<region>:<account>:table/ddbkfcon-test-<name>/stream/*"
  }]
}
```

`StreamCheck` can use the same role. `TestWriter` needs a separate one with only `dynamodb:PutItem` and `dynamodb:DeleteItem` on the table itself.

## While it runs

- The connector lists shards every 30 seconds. A new shard starts after two listings show it.
- Watch connector and task state. Nothing restarts them after a halt.
- Watch the worker log for `may have unread changes`, the 12-hour warning.
