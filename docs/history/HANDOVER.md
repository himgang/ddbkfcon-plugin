# Connector foundation handover

> **Historical.** This describes an early plan or experiment from December 2026 and is kept for its reasoning and sources. Much of it was replaced: see the [shard ledger](../shard-ledger.md) for the current design and the [AWS test results](../aws-test-results.md) for what was tested.

## Objective and status

Build a Kafka Connect source for changes from existing DynamoDB Streams, without a DynamoDB lease table. This is not a snapshot/backfill or sink. The intended direction is Kafka-based coordination with Connect offsets as the proposed recovery authority, rather than KCL's DynamoDB-backed coordination. The coordination protocol, ownership, fencing, and checkpoint integration are **not implemented or proven**. Choosing Kafka as a coordination store does not itself solve those problems. The KCL investigation and direct Streams SDK alternative remain research, not an approved production architecture; see [design](design.md), [direct SDK spike](direct-sdk-spike.md), and [checkpoint protocol](checkpoint-protocol.md).

The repository has foundation helpers, tests, and experimental fixtures, but no usable production connector. `DdbSourceConnector.start` and task configuration, and `DdbSourceTask.start` and `poll`, fail closed with a `ConnectException`. Keep that behavior until the safety gates are met. No delivery, compatibility, or production-readiness guarantee is established. The Maven group ID is `io.github.himgang` and requires owner approval to change.

At handover the branch is `feat/connector-foundation`; the inspected baseline is `03bf647` (local Streams through a test Connect worker). Recheck the branch, working tree and later commits when resuming. This document is not a deployment guide and contains no credentials. The repository includes the work-created `streaming-source-connectors` and `isolated-kafka-broker-test` skills, including their references, under `.agents/skills/`. For Hermes, repo-local skills require trusting the checkout: review them, then run `hermes skills trust .` from the repository root if appropriate for the deployment. Other agents can read the same `SKILL.md` files; automatic discovery depends on the agent. The repository documents remain the portable source of project-specific context.

## Code and evidence map

- `ddbkfcon-connector/src/main/java/io/github/himgang/ddbkfcon/connector/`: fail-closed connector/task, configuration, source position codec, iterator request factory, discovery accumulator, page decoder and failure classifier.
- `ddbkfcon-connector/src/main/java/io/github/himgang/ddbkfcon/`: event conversion, Debezium-style formatting and Connect source record construction; see [format](../debezium-style-format.md) and [position codec](../source-position-codec.md).
- `ddbkfcon-kcl-connect/`: shard assignment planner and offline KCL/direct SDK research tests; not a production coordination implementation. `docs/kcl-spike.md` records version-specific KCL observations.
- `docs/checkpoint-protocol.md`, `docs/retention-continuity.md`, and `docs/config-safety.md`: unresolved durability, retention and configuration release gates.
- `tests/connect-eos/` and `scripts/test-connect-eos.sh`: synthetic Kafka Connect worker experiments. `scripts/test-local-streams-connect.sh` combines a test-only source with DynamoDB Local; neither runs the production connector.
- `docs/testing.md`, `docs/dynamodb-local-stream-test.md`, `integration-tests/README.md`, and `tests/connect-eos/README.md`: prerequisites, exact scope and cleanup caveats for each experiment.

## Correctness findings and limitations

- Connect poll or producer acknowledgement is not proof that the corresponding source offset and output are durably committed. `commit()` does not identify a committed offset snapshot; KCL checkpointing must not advance optimistically. The bridge and offset-read visibility remain unresolved. See [checkpoint protocol](checkpoint-protocol.md).
- In a bounded Kafka Connect 3.9.1 synthetic EOS experiment, an explicitly requested abort left a source offset durable while the corresponding marker was absent from read-committed output. Filtering experiments likewise show that a completion marker/offset alone does not prove every parent record reached output. These are scoped counterexamples, not claims about every configuration.
- Two synthetic task IDs claiming the same source partition produced visible output under EOS: task-incarnation fencing is not a logical shard lease. Ownership, epochs, stale owners and parent-before-child completion need an explicit, tested protocol.
- A ConfigProvider experiment demonstrated that a previously validated transform policy could change across task restart without an observed policy callback. Fixture-only validation is not a production safety control; see `tests/connect-eos/README.md`.
- DynamoDB Streams retention is finite (24 hours); a durable offset alone cannot establish continuous retained history. Expired or ambiguous continuity needs an operator-visible failure and independently designed recovery, not silent advancement. Stream identity must distinguish stream recreation; shard completion must not precede durable parent handling. See [retention continuity](../retention-continuity.md).
- KCL/adapter source inspection found coordination-table dependencies outside a simple lease-factory override and a `SHARD_END` constraint. Those observations are version-specific, not runtime proof. Dependency exclusions and actual target worker/plugin classloading also remain unvalidated; see [design](design.md).
- Local and synthetic observations are bounded: they do not prove real AWS behavior, general fencing, crash recovery, or exactly-once/at-least-once delivery. Read each experiment's caveats before drawing conclusions.

## Verification from repository root

Use JDK 25, Maven, and Python 3. Set `JAVA_HOME` and `PATH` for the selected tools; online Maven needs access to dependencies/plugins, while the isolated scripts require them already cached. The CI-equivalent checks are:

```sh
mvn -B -ntp clean verify
python3 scripts/test-license-unit.py
python3 scripts/test-license-policy.py
python3 scripts/test-aws-sdk-alignment.py
python3 -m unittest discover -s integration-tests -p 'test*.py'
python3 -O -m unittest discover -s integration-tests -p 'test*.py'
```

Optional isolated experiments (Linux user/network namespaces, `unshare`, `ip`, `timeout`, Python 3, JDK 25 including `javac`, Maven with dependencies/plugins cached, and Apache Kafka 3.9.1 distribution):

```sh
KAFKA_HOME=/path/to/kafka_2.13-3.9.1 scripts/test-connect-eos.sh
CONNECT_ABORT_ONLY=1 KAFKA_HOME=/path/to/kafka_2.13-3.9.1 scripts/test-connect-eos.sh
CONNECT_REASSIGNMENT_ONLY=1 KAFKA_HOME=/path/to/kafka_2.13-3.9.1 scripts/test-connect-eos.sh
```

For the local stream plus worker fixture, additionally supply `jar`, Python with tar extraction filters and the pinned DynamoDB Local archive, authenticated through your organization's trusted process:

```sh
JAVA_HOME=/path/to/jdk-25 KAFKA_HOME=/path/to/kafka_2.13-3.9.1 \
  DDB_LOCAL_ARCHIVE=/path/to/dynamodb_local_latest.tar.gz \
  PATH=/path/to/jdk-25/bin:/path/to/maven/bin:$PATH scripts/test-local-streams-connect.sh
```

For the separate DynamoDB Local SDK integration, set `JAVA_HOME`, `MAVEN_HOME`, and `DDB_LOCAL_ARCHIVE` to the JDK, Maven distribution, and pinned archive, then run `scripts/test-dynamodb-local.sh`. The expected archive SHA-256 and its provenance limitation are documented in [the local test](../dynamodb-local-stream-test.md). These wrappers build offline and run trusted code; namespace isolation is not a filesystem or Unix-socket sandbox. Use no real credentials or sensitive data; cleanup is best effort. Consult the linked test documentation for other prerequisites, restrictions and what each assertion does and does not prove. Docker Compose smoke tests are separate and do not establish connector end-to-end behavior.

## Remaining work and recommended sequence

Use the [environment readiness checklist](environment-readiness.md) to separate isolated fixture work, proper test preparation, and live release decisions.

See the [fixed-slot coordination proposal](coordination-proposal.md) for a candidate first milestone and its acceptance experiment.

1. Agree on an explicit Kafka coordination design: shard ownership, epochs and fencing, assignment/reassignment, discovery, parent/child barriers, state durability, recovery and operational ownership. Establish whether Connect offsets can safely be the authoritative recovery boundary, including resets and ambiguous commits; do not treat a topic or EOS setting as a lease by itself.
2. Define and enforce a safe handling/configuration policy, including transforms, errors, provider changes and aborts. Design retention continuity and operator recovery before enabling reads.
3. Implement bounded polling, pagination, iterator renewal, throttling/retry, backpressure and shutdown with a testable shard lifecycle. Preserve stream/shard identity and lossless positions; do not mark parents complete ahead of their durably handled prefix.
4. After explicit owner authorization for real AWS resources and writes, test with real Kafka/Connect and disposable real DynamoDB Streams, including crash and rebalance boundaries, stale owners, parent/child transitions, gaps, duplicates, checkpoint expiry and stream recreation. Verify exact worker/plugin dependency compatibility and exclusions. Record versions, observations and failures without overclaiming.
5. Only after independent review of these gates, decide whether to remove fail-closed startup and document a supported deployment, recovery and release process. Review the PR against its actual diff and tests, and describe remaining limitations.

## Licensing and contribution

The project is Apache-2.0; contributions require a DCO `Signed-off-by` on **every** submitted commit (`git commit -s`). Write original code, do not copy AWS implementation, review dependencies and attribution, and update `NOTICE` when appropriate. The Maven validate license gate checks declared dependency license names conservatively; it is not a legal review of distributed artifacts. See `CONTRIBUTING.md`, `LICENSE`, `NOTICE`, and `README.md`. Do not include secrets in the PR, logs, or test fixtures.
