---
name: streaming-source-connectors
description: Use when building stream sources. Verify recovery.
version: 1.0.0
author: Hermes Agent
license: Apache-2.0
metadata:
  hermes:
    tags: [streaming, connectors, offsets, testing]
    related_skills: [isolated-kafka-broker-test]
---

# Stream source connector development

## When to Use

Use for implementation, review, or troubleshooting of source connectors that read ordered streams and checkpoint progress.

## Procedure

1. Record the user's delivery, licensing, package-name, runtime-version and publication constraints before coding; preserve them throughout. Keep a connector explicitly fail-closed until its ownership, durable recovery and shard-ordering gates are proven rather than presenting an idle task as healthy.
2. Inspect the pinned upstream implementation and API contracts before selecting extension points. Exercise actual libraries with controlled local dependencies where possible; document version-specific observations separately from executable evidence and hypotheses. For Kafka Connect and local broker experiments, load `isolated-kafka-broker-test`.
3. Separate pure, independently testable building blocks from runtime orchestration. Validate and preserve stream identity, shard identity and opaque sequence values; implement event conversion and source-position assembly without implying that producing a record durably commits it. Test both restart and the worker's offset-management API using the actual converter and backing store: equal source-partition maps can serialize to different byte keys after reconstruction. Compare raw offset-writer bytes across fresh JVMs, and treat every partition-format change as a migration requiring an explicit recovery plan. Test malformed inputs, immutability, missing versus empty images, nested values, delete behavior and precise numeric/binary representation. Preserve SDK response list-presence flags, raw lifecycle status and whether stream identity was verified: SDK getters can normalize absent lists to empty and hide an incomplete response.
4. Establish the actual durable offset boundary before implementing checkpoint advancement. Treat per-record acknowledgments and generic commit callbacks as distinct from a named, durable offset snapshot; never infer a completed parent from an empty read, an acknowledged record or a locally tracked latest value. Test marker and parent-data filtering separately, and verify the pinned worker's connector-requested abort semantics: a completion offset alone does not prove every parent record or marker was delivered. Exercise any proposed strict configuration policy through actual connector creation and updates, checking the specific rejection reason and unchanged saved configuration; unsupported operations are not evidence of policy enforcement. Test provider-backed setting changes followed by task-only restart: connector validation and startup may not run again, so protect raw configuration and worker settings at an independently enforced deployment boundary rather than claiming connector-only enforcement. Explicitly test final records, empty closed shards, restart, partial batches, expired iterators and offset resets. Require an explicit start boundary and resume only from a durable offset; do not infer continuity from a successful iterator or the absence of a trim exception when the service contract does not guarantee detection. Treat traversal limits as count limits, not byte or transport-allocation bounds, and never equate a completed paginated traversal with an atomic, complete topology snapshot.
5. Prove exclusive ownership and handoff across task replacement and task-count changes, not merely deterministic assignment. Test overlapping distinct task IDs for the same source partition: EOS fencing of one producer identity does not establish mutual exclusion between different task IDs. A stored offset or compacted topic alone is not compare-and-swap or a lease; transactional producer fencing applies to its producer identity and must not be assumed to fence arbitrary shard moves or external effects.
6. Capture source-specific semantics and exact test scopes using `references/stream-lifecycle.md`; do not substitute a local emulator, mocked log, synthetic source or model for a real worker, service or end-to-end test. For loopback SDK fixtures, explicitly disable inherited proxies, use fake credentials and finite request timeouts, and stop servers even when setup fails: a loopback endpoint override alone does not prevent proxy routing. State what ran, what was mocked, what was skipped, and which guarantees remain unproven.
7. Run the full project verification, licence-policy checks and selected integration tests with the required runtime; inspect actual test counts and skips. Independently review safety-sensitive changes and verify subprocess cleanup. Commit local checkpoints when authorized, but do not push, publish, create a public repository, or perform live external writes without the necessary explicit authorization.
