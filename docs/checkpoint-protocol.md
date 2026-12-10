# Connect/KCL checkpoint bridge: design gate

**Status: unresolved; fail closed.** This is not an implemented protocol or a delivery guarantee. The repo pins Kafka Connect 3.9.1, KCL 3.5.1, and DynamoDB Streams adapter 2.6.0. Source inspection establishes that a post-commit notification exists, but not that its callback identifies the offsets committed. A bridge based only on `commit()`/`commitRecord()` is not established. Do not enable the connector, advance a KCL checkpoint, or advertise at-least-once/exactly-once based on this document. No AWS writes were performed. See `design.md` and `kcl-spike.md` for other control-plane risks.

## Invariants and identities

For each `(stream ARN, shard ID)` and valid ownership epoch, the KCL persisted checkpoint must never pass the **verified durable Connect source offset**, which itself must represent a contiguous handled prefix under an explicitly approved handling policy. Sequence number and, where applicable, subsequence must be encoded losslessly and compared according to the source/KCL contract, not as ordinary lexicographic strings. Stream recreation must not reuse identity. `SHARD_END` may be persisted only after the complete parent prefix is verified durable, including the empty-parent case. KCL ownership loss cancels pending work and fences subsequent checkpoint attempts; a stale owner must not advance a checkpoint. Connect and KCL state are distinct stores; no atomic write across them is assumed.

Intended authority: Connect offsets define the output recovery boundary, KCL is no further ahead and controls shard lifecycle. This is a *proposal*, not proof that KCL will replay correctly when behind or that source offset readback is sufficiently consistent. Restart must explicitly reconcile absent, invalid, divergent, reset, or administratively changed offsets; never choose a later value optimistically. Reject unsupported offset resets and old KCL state until a repair protocol is designed.

## Source observations and verification status (version-specific)

**Verification status:** The versioned Kafka, KCL, and adapter source files cited below were retrieved and inspected for these paths. These are source observations, not runtime, integration, or delivery proof; store visibility, configuration, concurrency and failure behavior still require the tests below. No AWS writes were performed.

* `SourceTask.poll()` returns records; `commit()` is periodic and the offsets committed need not be the latest returned by `poll()`. It has no offset or commit-generation argument. `stop()` may run on another thread, and `poll()` must return regularly and unblock on stop. [K1]
* Non-EOS `WorkerSourceTask` takes and clears its current `committableOffsets` snapshot, adds those offsets to the offset writer, and calls `commit()` after a successful writer flush. This new snapshot is **not the entire flush**: the writer may retain offsets recombined after an earlier failed or cancelled flush. An empty new snapshot does not imply an empty writer; only when `beginFlush` finds no writer data does that path call `commit()` without flushing. Failed or timed-out flushes do not reach the success callback; a timeout may have an ambiguous outcome. Pending records can be excluded from the new snapshot. Thus the callback is neither a latest-polled watermark nor a named snapshot acknowledgment. [K2,K8]
* In non-EOS `commitRecord` is called on producer acknowledgment, before the corresponding durable offset flush; filtering and transformation/conversion drops invoke the null-metadata dropped path. A tolerated asynchronous producer failure also invokes a null-metadata callback; a non-tolerated failure is retained as a worker error. A callback alone proves neither output nor durable offset. `SubmittedRecords` tracks committable prefixes; out-of-order completion cannot safely be replaced by max acknowledged sequence. [K2,K3,K4]
* In EOS, the nonempty success path flushes source offsets through the transaction, checks errors, commits the producer transaction, then invokes collected record callbacks and `commit()`. With no open framework transaction and no offsets to flush, it instead calls `commit()` without a producer transaction commit. A commit/flush exception prevents that success callback, but a timeout or exception does not establish that the transaction was uncommitted. EOS asynchronous producer errors are not the non-EOS tolerated-error callback path: they are expected to surface at transaction commit; separately, filtered or transformation/conversion-dropped records are collected with null metadata. These are implementation observations, not an unconditional end-to-end guarantee. [K3,K5]
* Connect catches and logs exceptions from both task callbacks; throwing from a callback alone is not a reliable fail-closed mechanism. A persistent error state and a subsequent worker-visible failure/stop strategy require testing. [K3]
* `SourceTaskContext.offsetStorageReader()` exposes stored offsets by source partition [K6,K7]. The API does not give `commit()` a snapshot or promise that a concurrent read is exactly the snapshot associated with that callback. Read visibility, caching, transactional isolation, concurrent writers, error handling and read-after-write behavior for the configured store remain to be verified; an absent/stale/error response is not permission to advance. Do not substitute an unverified reader result for a commit proof.
* The adapter scheduler installs its own consumer task factory, which creates `DynamoDBStreamsShutdownTask`, not stock KCL `ShutdownTask`. On `SHARD_END`, with a held parent lease and child shards present, the adapter creates child leases and updates the parent lease's child metadata before the application callback. It reads the persisted parent checkpoint and invokes `shardEnded` only if it is not already `SHARD_END`; after the callback it verifies the checkpointer's last checkpoint is `SHARD_END`. The adapter task's outer `finally` ends metrics, not the stock cleanup enqueue. [A4,A5,A6]
* For comparison, stock KCL `ShutdownTask` may enqueue a lease for deletion in its shard-end `finally` even if checkpointing fails when the child list is empty. Enqueueing is not proof of deletion, and this stock path must not be attributed to the adapter task. Child admission cannot be inferred from lease creation alone: KCL's `BlockOnParentShardTask` blocks for a present parent lease with null or non-`SHARD_END` checkpoint, but a missing parent lease does **not** block. Parent retention and all cleanup/restart paths therefore remain proof obligations. [A1,A7]
* The KCL per-shard `ShardRecordProcessorCheckpointer` passes the shard concurrency token when persisting a checkpoint. At shard end the adapter sets its largest permitted value to `SHARD_END` and records the prior final sequence; a no-argument checkpoint uses the largest permitted value, and an explicit checkpoint at that final sequence can be translated to `SHARD_END`. Neither is safe until the complete parent prefix is verified durable. Checkpoint exceptions and ownership loss are not success; the application must follow the shard processor lifecycle contract. [A2,A3,A5,A8]

## The candidate/commit race

```text
poll returns A              worker snapshots committable offsets [A]
poll returns B / B acked    offset flush [A] succeeds
commit() called             task's latest candidate is B
unsafe: checkpoint B        B was not proven in the flush
```

Likewise callbacks may race with the worker's snapshot, and a `commit()` with no flushed offsets is legal. A lock around connector candidates does not lock the worker's internal snapshot. Swapping a candidate set at callback entry, using the most recent `commitRecord`, or waiting for a *subsequent* callback without a proven happens-before relationship to the worker snapshot is not a proof. Partial shard batches and out-of-order callbacks make a global max still less safe. Callback exceptions are logged by Connect, not a commit veto.

Potential research path: after a signal, read the exact partition's persisted Connect offset from `offsetStorageReader`, validate identity/epoch and the contiguous locally tracked prefix, and only then allow a checkpoint at or behind that observed value. This requires a proven lower-bound/read-after-write property (including EOS and store implementation), isolation from stale owners/resets, and a clear rule for read failures. A later read may reflect a later commit, not the signaled one; it is usable only if independently proven durable and valid for the current epoch. Until proven, this path is a hypothesis, not an approved bridge. If those properties cannot be established through public APIs, a runtime-supported commit snapshot hook or another architecture is required.

```text
KCL thread: process parent -> queue records -> shardEnded awaits predicate
Connect worker: poll returns promptly -> sends -> offset/transaction commit -> signal
independent coordinator: verify durable parent offset -> wake KCL thread
KCL thread: recheck ownership and predicate -> checkpoint SHARD_END -> return
```

This is a **conditional single-worker strategy**, not established implementation: bounded queue; separate KCL callback and Connect poll/commit execution; no locks held across waits, Connect callbacks, offset reads, or AWS calls; timeouts/stop/lease loss cancel the wait and do not checkpoint. `poll()` must return periodically even when idle, particularly in EOS where the send loop itself drives transaction boundaries; blocking poll or `commit()` while awaiting a future commit can deadlock. Ensure queue backpressure does not hold a resource needed by polling. Empty shard requires a separately proven durable completion marker/parent predicate: no invented record/offset and no unconditional SHARD_END. Child admission also requires proof of KCL's parent gating and surviving restart. The scheduler may use multiple internal threads even in a single Connect task; prove actual thread/lease behavior before relying on this sketch.

## Failure windows and policy

* Crash before output/offset durability: KCL remains behind; replay is required. Crash after Connect commit but before KCL checkpoint: replay is possible; deduplication/EOS claims require separate proof. Crash after KCL checkpoint: restart must not skip beyond durable Connect state. Offset rewind/deletion while KCL is ahead is a distinct unsafe operational case, not automatically repaired.
* Filtered SMT records, conversion failures and tolerated producer failures are not equivalent to successful delivery. Default design gate: prohibit lossy transforms/error tolerance, and reject null-metadata callbacks as unsafe until a verifiable policy covers them. Verify that configuration enforcement can actually detect all transformations and failures; asynchronous observation alone may be too late to stop Connect committing later offsets.
* Ownership handoff, split-brain, checkpoint throttling, shutdown, interrupted waits and ambiguous commit outcomes all retain the previous safe checkpoint and fail closed. Do not assume retries are safe without KCL fencing and idempotency evidence. Retention expiry is operator-visible data loss risk, never a silent reset.

## Minimum upstream seam and decisions

The minimum *Connect* seam is a trustworthy, durable per-partition offset watermark with ownership/generation and explicit failure semantics, either proven through the existing offset reader under constrained conditions or supplied by an upstream/runtime hook. `commit()` alone does not supply it.

The minimum *AWS* seam must preserve KCL's normal lease/fencing and parent/child lifecycle while allowing application-controlled, delayed checkpoint including `SHARD_END` on the valid shard callback. Prove checkpointer lifetime/thread affinity, last-permitted sequence/subsequence, callbacks on lease loss, retry/throttle behavior, and that callback waiting does not prevent lease renewal or child scheduling. The adapter's scheduler and lease factory are not a complete interception seam: the prior spike observed factory replacement and documented scheduler-created coordination DAOs. Inventory every KCL 3.5.1 coordination/lease/checkpoint store path and adapter effect before proposing substitution; do not assume a lease-factory override removes AWS I/O or provides authoritative Connect-backed checkpoints. Multi-task ownership, stable fencing, external reset, old leases, and KCL worker migration remain unresolved.

## Next executable acceptance tests

No commit-bridge simulation is provided yet: modeling an invented exact-offset callback would hide the unresolved API boundary. First build a deterministic harness exercising **actual Kafka 3.9.1 worker classes and backing store**, with controlled producer/store futures, scheduler steps and actual `SourceTask` callbacks; simulated KCL checkpointer only, no AWS writes. A pure model is supplemental, not evidence that Connect provides the modeled callback. Repeat standard and EOS workers separately and capture exact offsets and callback ordering.

1. Return A/B; snapshot A, acknowledge B before callback; assert observed callback cannot authorize B. Exercise empty new snapshots both with and without retained writer offsets, partial shards, out-of-order acknowledgments and duplicate callbacks.
2. Fail, timeout and delay offset flush; test late successful write and readback. Assert no checkpoint without independently verified durable offset; force stale/absent/error reads and concurrent writes/reset.
3. Drop/filter, conversion error and tolerated producer failure; assert null callback/actual offset progression and demonstrate fail-closed behavior even though callback exceptions are swallowed.
4. EOS commit, abort, producer fencing, ambiguous commit errors and the no-open-transaction/no-offset path; record actual transaction visibility/read isolation and callbacks; no checkpoint on failed or ambiguous transaction.
5. Parent with records and empty parent: hold KCL thread at shard end while poll returns and commits progress; assert no deadlock, no early SHARD_END, correct cancellation on stop/lease loss, and no child before verified parent completion. Exercise bounded-queue saturation.
6. Crash at each transition and restart with stored Connect and KCL states, including checkpoint success followed by crash, KCL-behind, KCL-ahead, missing/corrupt offsets, stream recreation and offset reset. Assert no skipping under the explicitly tested recovery policy, not a blanket delivery guarantee.

Acceptance requires tests to run locally against pinned actual Connect code, exact event traces and assertions, plus separate KCL/adapter integration tests for ownership and checkpoint range. Real Kafka integration and ultimately controlled AWS validation are separate gates. If the needed read semantics or ownership proof cannot be established, keep fail-closed and reject the bridge.

## Versioned source references

* [K1] https://github.com/apache/kafka/blob/3.9.1/connect/api/src/main/java/org/apache/kafka/connect/source/SourceTask.java
* [K2] https://github.com/apache/kafka/blob/3.9.1/connect/runtime/src/main/java/org/apache/kafka/connect/runtime/WorkerSourceTask.java
* [K3] https://github.com/apache/kafka/blob/3.9.1/connect/runtime/src/main/java/org/apache/kafka/connect/runtime/AbstractWorkerSourceTask.java
* [K4] https://github.com/apache/kafka/blob/3.9.1/connect/runtime/src/main/java/org/apache/kafka/connect/runtime/SubmittedRecords.java
* [K5] https://github.com/apache/kafka/blob/3.9.1/connect/runtime/src/main/java/org/apache/kafka/connect/runtime/ExactlyOnceWorkerSourceTask.java
* [K6] https://github.com/apache/kafka/blob/3.9.1/connect/api/src/main/java/org/apache/kafka/connect/source/SourceTaskContext.java
* [K7] https://github.com/apache/kafka/blob/3.9.1/connect/api/src/main/java/org/apache/kafka/connect/storage/OffsetStorageReader.java
* [A1] https://github.com/awslabs/amazon-kinesis-client/blob/v3.5.1/amazon-kinesis-client/src/main/java/software/amazon/kinesis/lifecycle/ShutdownTask.java
* [A2] https://github.com/awslabs/amazon-kinesis-client/blob/v3.5.1/amazon-kinesis-client/src/main/java/software/amazon/kinesis/processor/RecordProcessorCheckpointer.java
* [A3] https://github.com/awslabs/amazon-kinesis-client/blob/v3.5.1/amazon-kinesis-client/src/main/java/software/amazon/kinesis/processor/ShardRecordProcessor.java
* [A4] https://github.com/awslabs/dynamodb-streams-kinesis-adapter/blob/2.6.0/src/main/java/com/amazonaws/services/dynamodbv2/streamsadapter/StreamsSchedulerFactory.java

* [K8] https://github.com/apache/kafka/blob/3.9.1/connect/runtime/src/main/java/org/apache/kafka/connect/storage/OffsetStorageWriter.java
* [A5] https://github.com/awslabs/dynamodb-streams-kinesis-adapter/blob/2.6.0/src/main/java/com/amazonaws/services/dynamodbv2/streamsadapter/tasks/DynamoDBStreamsShutdownTask.java
* [A6] https://github.com/awslabs/dynamodb-streams-kinesis-adapter/blob/2.6.0/src/main/java/com/amazonaws/services/dynamodbv2/streamsadapter/DynamoDBStreamsConsumerTaskFactory.java
* [A7] https://github.com/awslabs/amazon-kinesis-client/blob/v3.5.1/amazon-kinesis-client/src/main/java/software/amazon/kinesis/lifecycle/BlockOnParentShardTask.java
* [A8] https://github.com/awslabs/amazon-kinesis-client/blob/v3.5.1/amazon-kinesis-client/src/main/java/software/amazon/kinesis/checkpoint/ShardRecordProcessorCheckpointer.java
