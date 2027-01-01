# Release plan

It lists what stands between the repository after the [AWS test](aws-test-results.md) and a public release.

There are two separate goals. **The owner decided on 1 January 2027 to make this repository public first, with its full history.**

## Goal 1: make the source public

Done.

## Goal 2: a first version that people can run

| | Work | Why |
|---|---|---|
| 1 | Done: keep a task retrying as long as the coordinator, 15 minutes | Found by the AWS test |
| 2 | Done: the public connector [starts from its configuration](startup-design.md) | It refused to start before |
| 3 | A second AWS test with several open shards, in both delivery modes | The first never had two at once and only tested exactly-once. It needs more write capacity than the free tier, so it has a cost to estimate first |
| 4 | Measure task restarts with many shards, and prune finished shards from the ledger | Both grow with the table |
| 5 | Done: [three brokers](../tests/connect-eos/live-reader.md#on-three-brokers), losing each one and two at once | Only single brokers were used before |
| 6 | Done: Java 17 | See below |
| 7 | Done: an [installable archive](testing.md#the-installable-archive) with licences. Done: a [user guide](user-guide.md). Still to do: a legal review of the bundled libraries | The licence check only reads declared names |
| 8 | Done for a pre-release: [what to alert on](user-guide.md#alerts). Still to do: metrics | A halt at 23 hours cannot be undone, so someone must act on the 12-hour warning |
| 9 | Review by someone who did not write it | The design review was mostly a review of the author's own work |

**Java.** The connector is meant to be added to existing Kafka Connect clusters, which may still run Java 17. It is built for Java 17, and CI runs the unit tests on 17 and 25 and the live tests on a mix of the two. The AWS test ran on 25.

## Recommended order

**Pre-release for testing first,** as the owner decided on 1 January 2027. Its [release notes](releases/0.1.0-alpha.1.md) are ready. They must say plainly that:

- it is for testing, not for data that matters
- real DynamoDB has only been tested with one open shard at a time, with exactly-once delivery and an earlier startup
- nobody but its author has reviewed it

**Then the first full release.** It still needs items 3, 4 and 9, and the legal review in item 7.

## Question for the owner

Who could do the independent review?
