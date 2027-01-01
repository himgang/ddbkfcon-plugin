# Design review before an AWS test

Reviewed 2026-12-27, by the same author as most of the code. **It does not replace the independent review the release gates require.**

**Verdict: ready to ask for the supervised AWS test, not for release.** Recovery, rollover, takeover and the age bound work together on a real Kafka broker with a simulated stream. The blockers it found were missing pieces, not errors in that logic, and are closed locally.

## Fixed during this review

| Problem | Fix |
|---|---|
| The coordinator failed after 10 quick errors, so an AWS outage of a few seconds could stop the connector | It retries for 15 minutes |
| Closing the coordinator relied on a thread interrupt that a client library can swallow | It also checks a flag |
| A task gave up after 30 seconds if the witness topic was too long to read, and halted for no reason | It waits as long as for any outage, 15 minutes |
| The ledger topic and ID were outside the sealed profile | The profile pins them, and rejects ledger settings it does not expect |

## Blockers found, now closed locally

| Blocker | Now |
|---|---|
| Nothing built an AWS client, and public and sealed setting names differed | `StreamsClients` takes the region from the stream ARN and credentials from the SDK's default chain, with timeouts and retries. Both use `stream.arn` and `topic` |
| A paused worker was not tested against its replacement | A worker frozen during a read, replaced, then woken commits nothing (`CONNECT_LEDGER_FROZEN_WORKER_ONLY`) |
| Large items could stop a shard for good | `init` and startup require 8 MiB for the data topic's `max.message.bytes` and the worker's `producer.max.request.size`. An event with two 400 KB images passes through a live worker |
| No real evidence of what the worker runs | `RunningWorker` reads the launch command, settings file and loaded JAR files. A pinned `worker.fingerprint` must match |

Limits of these fixes:

- The client has only talked to a loopback server. Credentials and AWS behaviour are untested.
- 8 MiB does not cover every possible item. One made of hundreds of thousands of tiny nested values can grow more than that as JSON. Such a shard halts.
- The fingerprint catches mistakes, not someone who controls the host. It does not cover JVM options.

## Still needed before the AWS test

Nothing more to build. What remains is the owner's approval, an AWS account to use, and the resources listed below.

The plugin that joins these parts now exists as a [separate supervised build](supervised-aws-test.md). The rollover and frozen worker cases run that same class with a simulated stream. With the real client it has run only against a loopback stand-in for DynamoDB, which also exercises the test tools.

## Measure during the AWS test

- **Task restarts.** Each new shard restarts all tasks. With *P* table partitions and shards lasting about four hours, that is roughly one restart every 240/*P* minutes: about every two minutes at 100 partitions. Batching new shards would help and is not built. Start with a small table.
- **Throughput.** A shard has one batch in flight, and every poll queries Kafka for stored state. Nobody has measured how fast that is.
- **Witness topic size.** Every task start reads the whole topic. It should be compacted with small segments. With unlimited retention instead, start time grows forever.

## Accepted for a supervised test

- After a ledger takeover or a missed shard, running tasks continue but no new shard starts. Someone must watch connector state.
- One failed shard stops the other shards in its slot.
- Topic identity is checked at startup, not while running.
- If compaction runs while the coordinator is stalled, it can see a gap in the witness chain and halt. A restart recovers.
- `ShardLedger` never prunes finished shards.

## Proposed AWS test

**This ran once, in December 2026, and passed: see the [results](aws-test-results.md). Running it again needs explicit approval.**

**Resources:** one new table with no real data, provisioned within DynamoDB's free tier ([setup and cost](aws-test-setup.md)), its stream with new and old images, and two IAM roles. The connector's role allows only `DescribeStream`, `GetShardIterator` and `GetRecords` on that stream. A separate writer role can write only to that table. Everything is deleted afterwards. Kafka and Connect run on this machine.

| Step | Time | Pass condition |
|---|---|---|
| 1. Listing and reads, no Kafka output | Minutes | Shard fields, creation times and sequence order match what the code assumes |
| 2. Steady writes with a known sequence per key | 1 hour | Every write appears once, in order per key |
| 3. Kill, freeze and replace workers during writes | 1 hour | Same, and frozen workers commit nothing |
| 4. Run across natural shard changes | At least 9 hours | Children follow parents; listing delay and restart cost recorded |
| 5. Leave the table idle | At least 24 hours | No false halt |
| 6. Stop the connector, then restart it | At least 24 hours | It refuses to read |

Step 6 checks the refusal, not whether AWS really deleted the records.

**Stop at once** if any write is lost, duplicated or out of order, or if a listing contradicts an assumption.

**Assumptions to check in step 1 and step 4:**

- `ApproximateCreationDateTime` is present, and its rounding is well within the one-hour margin.
- A child's changes come after its parent closed.
- A listing shows a closed shard as closed within minutes.
- Idle shards close after about four hours.
- A shard keeps naming its parent after the parent is gone.

AWS documents that [`DescribeStream`](https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_streams_DescribeStream.html) may be called 10 times a second, and that [one shard supports two readers, or one for global tables](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/Constraints.html). No other consumer should read the test stream.
