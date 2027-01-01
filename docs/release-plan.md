# Release plan

It lists what stands between the repository after the [AWS test](aws-test-results.md) and a public release.

There are two separate goals. **The owner decided on 1 January 2027 to make this repository public first, with its full history.**

## Goal 1: make the source public

Done. The connector still refuses to start, and the README says so.

## Goal 2: a first version that people can run

| | Work | Why |
|---|---|---|
| 1 | Done: keep a task retrying as long as the coordinator, 15 minutes | Found by the AWS test |
| 2 | A safe way to start the public connector | It refuses today. The [design](startup-design.md) is approved and not built yet |
| 3 | A second AWS test with several open shards, in both delivery modes | The first never had two at once and only tested exactly-once. It needs more write capacity than the free tier, so it has a cost to estimate first |
| 4 | Measure task restarts with many shards, and prune finished shards from the ledger | Both grow with the table |
| 5 | Test with three brokers, and lose one | Only single brokers were used |
| 6 | Done: Java 17 | See below |
| 7 | Done: an [installable archive](testing.md#the-installable-archive) with licences. Still to do: a user guide, and a legal review of the bundled libraries | The licence check only reads declared names |
| 8 | Metrics, or at least documented log messages to alert on | A halt at 23 hours cannot be undone, so someone must act on the 12-hour warning |
| 9 | Review by someone who did not write it | The design review was mostly a review of the author's own work |

**Java.** The connector is meant to be added to existing Kafka Connect clusters, which may still run Java 17. It is built for Java 17, and CI runs the unit tests on 17 and 25 and the live tests on a mix of the two. The AWS test ran on 25.

## Recommended order

The rest of goal 2, in the order listed. The change that lets the public connector start comes last, after items 3, 5 and 9.

## Question for the owner

Who could do the independent review?
