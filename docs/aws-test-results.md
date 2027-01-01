# AWS test results

**Passed, 27 to 30 December 2026.** The [supervised plugin](supervised-aws-test.md) built from commit `4902d78` read one disposable table in `ap-south-1`. Every change it was meant to deliver, 142,266 in all, reached Kafka once and in order per key. The table and roles have been deleted.

This is one run, with made-up data, on one small table and one machine with a single Kafka broker. It used an earlier startup than the connector has now, and exactly-once delivery.

## Steps

The steps and pass conditions are in [Running the AWS test](aws-test-run.md).

| Step | Changes | Result |
|---|---|---|
| `listing` | 150 | The raw stream matched what the code assumes |
| `steady`, 1 hour | 36,000 | Each once and in order. Median delay 0.35 s |
| `crash`, 1 hour | 36,000 | The same, with 6 workers killed and 6 frozen and replaced. The woken workers were fenced |
| `throttle`, 5 minutes | 5,166 | The same. DynamoDB throttled the writer, which repeated 90 writes |
| `shards`, 9 hours | 64,800 | The same, across 3 shard changes. One of them happened while the connector was stopped |
| `idle`, 24 hours | 150 afterwards | No false halt, across several more shard changes |
| `offline`, 24 hours | 150 left unread | The connector refused to read and wrote nothing |

A later listing showed that DynamoDB had deleted the 150 unread changes. Without the refusal, the connector would have skipped them without an error.

Stream reads were at most about 250,000 of the 2.5 million free each month.

## Assumptions

| Assumption | Seen |
|---|---|
| Creation times are present and never step back within a shard | Yes, in 142,116 records |
| A child's changes come after its parent's | Yes, for 3 parent and child pairs |
| A closed shard is soon listed as closed | Yes. The connector moved on to each new shard without help |
| Idle shards close after about four hours | Yes. New shards appeared every 3.5 to 4.3 hours, with or without writes |
| A shard keeps naming its parent after the parent is gone | Yes, for the one such shard seen |

Creation times were between 1 second before and 248 seconds after the time the writer recorded. The large values probably come from writes that were repeated during network outages. That was not confirmed.

## Problems found

- **A short outage stops a task.** The machine's internet connection failed several times. Two outages of about three minutes used up the reader's retries, so the task failed and the test runner had to start the worker again. The coordinator retries for 15 minutes. Nothing was lost, but a real deployment would have stopped until someone acted.
- **Every shard change restarts the tasks.** That was harmless with one open shard. The cost with many is unknown.

## Not shown

- **More than one open shard.** The table never had two at once, so parallel shards and both slots working together were only tested with simulated streams.
- **A parent that expires before its child was seen.** The halt for missed shards has only unit and simulated tests.
- **More than one Kafka broker,** and losing a broker or its disk.
- **Real tables:** their item shapes, sizes and write rates.
