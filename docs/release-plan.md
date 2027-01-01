# Release plan

It lists what stands between the repository after the [AWS test](aws-test-results.md) and a public release.

There are two separate goals. **The owner decided on 1 January 2027 to make this repository public first, with its full history.**

## Goal 1: make the source public

The connector still refuses to start, and the README says so. Still to do:

| | Work | Needs a decision |
|---|---|---|
| 1 | Replace the placeholder `org.example` group ID and package name | Yes: a name you control, such as `io.github.<account>` |
| 2 | Rewrite the README and remove or mark outdated documents | |
| 3 | Remove paths of one machine from `AGENTS.md` and the test documents | |
| 4 | Add a security policy | |

## Goal 2: a first version that people can run

| | Work | Why |
|---|---|---|
| 1 | Keep a task retrying as long as the coordinator, 15 minutes | Found by the AWS test |
| 2 | A safe way to start the public connector | It refuses today. The supervised plugin needs an approval file made for each test. The ledger, the pinned IDs and the fingerprint already exist; what an operator must confirm is undecided |
| 3 | A second AWS test with several open shards | The first never had two at once. It needs more write capacity than the free tier, so it has a cost to estimate first |
| 4 | Measure task restarts with many shards, and prune finished shards from the ledger | Both grow with the table |
| 5 | Test with three brokers, and lose one | Only single brokers were used |
| 6 | Java 21 | See below |
| 7 | An installable archive with licences, and the worker settings it needs | There is none |
| 8 | Metrics, or at least documented log messages to alert on | A halt at 23 hours cannot be undone, so someone must act on the 12-hour warning |
| 9 | Review by someone who did not write it | The design review was mostly a review of the author's own work |

**Java.** The code already compiles for Java 21, but the tests have not been run on it. Java 17 needs changes in at least five files that use pattern matching in `switch`. Recommendation: 21 first, and 17 if users ask.

## Recommended order

1. Goal 2, item 1, because it is small and the AWS test showed it matters.
2. The rest of goal 1.
3. The rest of goal 2, in the order listed. Item 2 starts with a short design for the owner to approve.

## Questions for the owner

1. Which group ID and package name?
2. Who could do the independent review?
