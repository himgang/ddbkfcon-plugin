# Supervised plugin for the AWS test

**Not a release, and not approved to run against AWS.** The test itself, its pass conditions and its stop conditions are in the [design review](design-review.md#proposed-aws-test). Each run needs the owner's explicit approval.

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
4. Write the connector file: `name`, `connector.class=org.example.ddbkfcon.connector.SupervisedSource`, `tasks.max` (at least 2), an empty `transforms`, `errors.tolerance=none`, `exactly.once.support=required`, `transaction.boundary=poll`, `stream.arn`, `topic`, `witness.topic` and `ledger.topic`.
5. Run `LedgerInit` and `RunningWorker` as described in the [shard ledger](shard-ledger.md#init-record). Add `ledger.id` and `worker.fingerprint` to the connector file.
6. Copy the connector file to `<plugin directory>/supervised.properties` and add `kafka.cluster.id`. **This is the approval.**
7. Start the worker with `connect-distributed.sh <worker file>` and no other argument, then submit the connector config.

`scripts/connect_eos_supervised.py` performs these steps in an isolated container without a network.

## AWS access

Credentials come from the AWS SDK's default chain in the worker's environment. The connector's role needs only this, on the test table's stream:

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

## While it runs

- The connector lists shards every 30 seconds. A new shard starts after two listings show it.
- Watch connector and task state. Nothing restarts them after a halt.
- Watch the worker log for `may have unread changes`, the 12-hour warning.
