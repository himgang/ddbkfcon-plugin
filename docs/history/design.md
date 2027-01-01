# Design proposal: DynamoDB Streams source

> **Historical.** This describes an early plan or experiment from December 2026 and is kept for its reasoning and sources. Much of it was replaced: see the [shard ledger](../shard-ledger.md) for the current design and the [AWS test results](../aws-test-results.md) for what was tested.

**Status: unimplemented; all approaches and guarantees below require experiments.** No compatibility, delivery semantics, throughput, or support level has been established.

## Scope

Read changes from an existing DynamoDB Stream and expose them as Kafka Connect source records. This is not a table snapshot or backfill, and is not a DynamoDB sink. Starting a stream consumer cannot reconstruct earlier table contents. Event representation, schema, topic routing, configuration, credentials, supported versions, and operations are deliberately undecided.

DynamoDB Streams retains records for 24 hours; an outage or backlog exceeding the retention window can permanently lose unread events.[1] Alert on age and lag well before expiration, treat an expired checkpoint as an explicit operator-visible failure, and document recovery from an independently obtained snapshot/reconciliation; never silently advance to the current head and call it complete. Stream disable/re-enable changes identity, so source partition identity must include the stream ARN rather than table name alone.[1]

## Candidate: unmodified adapter and KCL

Use the AWS DynamoDB Streams Kinesis Adapter and KCL as unmodified dependencies, with project-owned integration code only. The adapter provides a Kinesis-compatible interface to DynamoDB Streams for KCL.[2] The investigation baseline is adapter **2.6.0 with KCL 3.5.1**; separately test **3.5.4**, not as an assumed upgrade or a claim about future latest versions. Resolve and record the actual dependency tree and any overrides. These are test targets, not a compatibility matrix.

A possible pipeline is stream shards → adapter/KCL callbacks → bounded per-task handoff → Connect `SourceTask.poll()` → Kafka. Backpressure, shutdown, retries, memory limits, and task thread ownership need explicit design. Connect source records carry source partition and offset information, and Connect manages source offsets.[3][4] A plausible source partition is stream ARN plus shard ID, with a sequence number as offset; validate the exact resume semantics and identity rules with real streams. Iterator tokens are temporary transport state, not durable offsets.[9]

### Checkpoint and assignment hazards

KCL leases and checkpoints and Connect task assignment and offsets are independent control planes. A KCL checkpoint taken after a callback or after `poll()`, but before Kafka records and corresponding Connect offsets are durably committed, can skip data after a crash. Conversely, replay from an earlier safe point can produce duplicates. `poll()` returning a record is not proof of a durable Kafka/offset commit. Do not promise exactly-once or even at-least-once until failure injection demonstrates the full protocol, including Connect source EOS where applicable.

The spike must establish one authoritative recovery position and prove how a KCL checkpoint is held behind the actual Connect durable offset boundary; investigate `commit` / `commitRecord` semantics, partial batches, out-of-order acknowledgements, failed commits, rebalance, shutdown, crash, and fencing. If no reliable bridge exists, reject this approach rather than checkpoint optimistically. Also determine whether KCL leases can coexist safely with Connect-assigned tasks: neither system may assume it exclusively owns assignment. Test multiple workers, scaling, task reassignment, old owners continuing to run, network partitions, and duplicate processors. A single scheduler/task is an experiment, not a production scaling guarantee.

### Parent/child ordering

A shard's child must not be processed ahead of completion of its parent. DynamoDB documents parent-before-child shard processing for stream ordering.[1] Distinguish KCL's notion of completed processing from the point at which every parent record and its offset are durably committed by Connect; a parent marked complete prematurely could expose a child while parent data remains uncommitted. Kafka ordering additionally depends on topic/partition selection and producer behavior, and is not a global ordering guarantee. Test closed parent shards, child creation, concurrent processing, rebalances, restart and partial commits; reject a design that cannot preserve the stated ordering boundary.

### Source-level spike findings

Inspection of adapter 2.6.0 and KCL 3.5.1 source only, not a runtime or AWS API experiment:

- `StreamsSchedulerFactory` installs its own `DynamoDBStreamsLeaseManagementFactory`, overriding a factory already configured there.[5] A custom factory alone cannot be assumed to survive adapter setup.
- KCL `Scheduler` directly constructs `CoordinatorStateDAO`, `DynamoDBLeaseTableDao`, and `WorkerMetricStatsDAO` outside the lease factory.[12] Coordinator startup initializes table migration and describes the coordinator table even in legacy mode.[12][13][14] Worker metrics behavior is mode-dependent; DAO construction does not establish that its table is always accessed. Intercepting the lease factory alone therefore does not remove all coordination-table dependencies.
- KCL's shard-end shutdown path requires the checkpoint to reach `SHARD_END`; otherwise the shutdown task fails.[15] This constrains any attempt to defer KCL completion until Connect has durably committed parent records.

These are source observations, not proof of runtime requests, permissions, compatibility, delivery guarantees, or a viable interception strategy. Verify actual behavior with the runtime experiments below.

### Dependency exclusions requiring validation

The `ddbkfcon-kcl-connect` module POM excludes `com.github.spotbugs:spotbugs-annotations` from the adapter dependency; `ddbkfcon-connector` excludes `javax.ws.rs:javax.ws.rs-api` from its `provided` Kafka Connect API dependency. Neither exclusion has been proven safe. A provided dependency is not packaged by that declaration, but no assumption that a particular Connect host supplies the excluded JAX-RS API, or that annotations are unnecessary at runtime, has been established. Resolve the effective dependency tree and validate class loading and execution in the actual target worker and plugin classloader before retaining either exclusion.

## Spike plan and decision gates

1. Resolve adapter 2.6.0 / KCL 3.5.1 dependency tree, compile and run a minimal scheduler against a disposable real DynamoDB stream and lease table. Record setup, observed dependencies, permissions, cleanup, and failures. Do not infer compatibility from compilation alone.
2. Inspect the adapter's `StreamsSchedulerFactory`: version 2.6.0 installs its own `DynamoDBStreamsLeaseManagementFactory` on the lease management config.[5] Any proposed custom factory or override must be applied at the correct point and must preserve the adapter's stream-specific behavior; prove the actual factory used at runtime instead of assuming an earlier override survives. Inspect its implementation and lifecycle.[11]
3. Repeat separately with KCL 3.5.4. Its `Scheduler` also creates a `DynamoDBLeaseTableDao` directly in addition to obtaining components through the lease management factory.[6] Consequently, overriding the factory alone cannot be assumed to intercept every lease-table access. Trace DAO construction, access and side effects for each version, and test whether the intended checkpoint/assignment integration remains possible without modifying AWS code. Source inspection is not runtime verification.
4. With real Connect and Kafka, inject failures at fetch, queue, poll, Kafka acknowledgment, offset commit, checkpoint, rebalance and restart boundaries. Compare stream records, Kafka outputs, stored offsets and KCL state; test duplicates, gaps and parent/child ordering. Exercise bounded queues and throttling, expired checkpoints and recovery, stream recreation, and worker loss. Record versions and observed outcomes.
5. Decide only after the evidence: retain the unmodified adapter/KCL integration if the control-plane and durability invariants can be demonstrated; otherwise investigate the fallback below. No production-readiness claim follows merely from a successful smoke test.

## Fallback: direct DynamoDB Streams SDK

If adapter/KCL coordination cannot meet the required invariants, consider a project-owned consumer using the DynamoDB Streams SDK directly. This avoids an additional KCL checkpoint/assignment plane but shifts shard discovery, parent/child lifecycle, leases or Connect assignment, iterator renewal, pagination, retries, throttling, and commit/recovery correctness into this project. `GetShardIterator` defines positions and iterator expiration, while `GetRecords` returns records and the next iterator.[9][10] The same durability, retention and ordering gates apply. This is an alternative to evaluate, not an implemented or automatically safer solution.

## Prior art

The upstream AWS adapter is the relevant integration reference, not code to copy.[2][5] Trustpilot's Kafka Connect DynamoDB project is an example of prior art, not evidence of compatibility, current maintenance, or correctness for this design.[8] Evaluate its design and licensing independently before drawing conclusions; do not copy AWS code.

## Sources

[1] https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/Streams.html
[2] https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/Streams.KCLAdapter.html
[3] https://kafka.apache.org/36/kafka-connect/connector-development-guide
[4] https://kafka.apache.org/36/javadoc/org/apache/kafka/connect/source/SourceTask.html
[5] https://github.com/awslabs/dynamodb-streams-kinesis-adapter/blob/2.6.0/src/main/java/com/amazonaws/services/dynamodbv2/streamsadapter/StreamsSchedulerFactory.java
[6] https://github.com/awslabs/amazon-kinesis-client/blob/v3.5.4/amazon-kinesis-client/src/main/java/software/amazon/kinesis/coordinator/Scheduler.java
[8] https://github.com/trustpilot/kafka-connect-dynamodb
[9] https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_streams_GetShardIterator.html
[10] https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_streams_GetRecords.html
[11] https://github.com/awslabs/dynamodb-streams-kinesis-adapter/blob/2.6.0/src/main/java/com/amazonaws/services/dynamodbv2/streamsadapter/DynamoDBStreamsLeaseManagementFactory.java
[12] https://github.com/awslabs/amazon-kinesis-client/blob/v3.5.1/amazon-kinesis-client/src/main/java/software/amazon/kinesis/coordinator/Scheduler.java
[13] https://github.com/awslabs/amazon-kinesis-client/blob/v3.5.1/amazon-kinesis-client/src/main/java/software/amazon/kinesis/coordinator/CoordinatorStateDAO.java
[14] https://github.com/awslabs/amazon-kinesis-client/blob/v3.5.1/amazon-kinesis-client/src/main/java/software/amazon/kinesis/coordinator/migration/TableMigrationStateMachineImpl.java
[15] https://github.com/awslabs/amazon-kinesis-client/blob/v3.5.1/amazon-kinesis-client/src/main/java/software/amazon/kinesis/lifecycle/ShutdownTask.java
