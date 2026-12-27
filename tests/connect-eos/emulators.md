# Emulator rehearsal

Runs the real supervised plugin, AWS SDK clients, test writer and checkers against a DynamoDB emulator, and kills the worker while changes are flowing. Neither container has a network beyond a shared loopback, and the AWS credentials are fake.

```sh
docker pull <the image pinned in scripts/test-connect-eos.sh>
CONNECT_EMULATOR_ONLY=localstack bash scripts/test-connect-eos.sh --docker
CONNECT_EMULATOR_ONLY=dynamodb-local bash scripts/test-connect-eos.sh --docker
```

The other variables are the same as for the [live reader](live-reader.md). The images are pinned by digest. This does not change the DynamoDB Local archive pin used by the older tests.

## What it covers

Table and stream ARNs, listing, iterators, records, images, conditional writes and large items as an emulator implements them, rather than as `scripts/fake_dynamodb.py` assumes. Every change must reach Kafka once and in order through the crash.

It does not cover shard splits, throttling, lost replies, IAM, 24-hour trimming or listing delay. Each emulated stream has one open shard. The stand-in covers splits, throttling and lost replies; only AWS can show the real behavior.

## LocalStack

- 4.14.0 is pinned because later releases need an account token. It gets no further updates.
- The test selects LocalStack's `v2` providers, which wrap DynamoDB Local. The two modes are therefore not independent evidence about streams.
- LocalStack's default provider builds the stream on a Kinesis emulator. It is not usable here:
  - It downloads that emulator on first use, so creating a table hangs without a network.
  - It drops changes. With no connector running, the writer's large item (changes 51 and 52 of key 0) never reached the stream, and LocalStack logged `Data object is too large`. Changes written just after the table was created were also missing. The connector cannot detect a change that its source never shows.
  - Its sequence numbers have 56 digits. The DynamoDB Streams API allows 21 to 40, so the connector refuses to resume from one and the task fails after its first batch.
