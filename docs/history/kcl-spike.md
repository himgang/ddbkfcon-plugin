# Offline KCL feasibility spike

> **Historical.** This describes an early plan or experiment from December 2026 and is kept for its reasoning and sources. Much of it was replaced: see the [shard ledger](../shard-ledger.md) for the current design and the [AWS test results](../aws-test-results.md) for what was tested.

## Decision status

**Open; no safe checkpoint/commit protocol has been demonstrated.** The experiment shows that an adapter-created scheduler can reach local coordination operations, and that an early lease-factory substitution does not survive adapter setup. It does not establish a viable integration, delivery guarantee, production readiness, or fail-closed behavior in general. No AWS production service was used. This is a spike, not a claim that the connector implements the proposed protocol.

## Scope and versions

The offline experiment used the DynamoDB Streams Kinesis Adapter **2.6.0** and KCL **3.5.1**, with a disposable DynamoDB Local endpoint and an ad hoc Java harness, not the project connector. The harness configured polling, one scheduler, a no-op record processor, and disabled CloudWatch metrics. It created a local stream-enabled table and used a recording proxy around the scheduler's DynamoDB async client; setup and cleanup used the real local client directly. No real Connect worker, Kafka broker, durable offset commit, or AWS service was exercised.

The original resolved dependency tree mixed SDK versions: for example KCL paths included **2.41.21** and Glue paths **2.32.25**. Selected jars were manually substituted for the first run; its result is conditional on that ad hoc classpath. The project now imports the **2.59.2** SDK BOM and checks resolved SDK versions. A follow-up run using the aligned project classpath reached local lease creation and operations without the earlier `NoSuchMethodError`, but timed out during shutdown. This is not proof of full compatibility. KCL **3.5.4** remains a separate, runtime-untested target.

The temporary harness, classpaths, logs and dependency tree were under `~/.hermes/cache/scratch/kcl-spike/` and `~/.hermes/cache/scratch/sdk-tree.txt`; scratch files are ephemeral, not checked-in reproducibility artifacts. The allow log has no captured normal shutdown result. SLF4J had no provider, so scheduler logs were unavailable.

## Observations

### Source inspection (not runtime proof)

The source observations already documented in [design.md](design.md#source-level-spike-findings) concern adapter 2.6.0 and KCL 3.5.1: the adapter installs its own `DynamoDBStreamsLeaseManagementFactory`; the scheduler directly constructs coordination DAOs outside that factory; and shard-end shutdown requires `SHARD_END`. DAO construction alone does not prove an API request occurs or establish permissions. See the version-pinned upstream references in that section of the design document.

### Local runtime observations

- The harness installed a marker `LeaseManagementFactory` before `StreamsSchedulerFactory.createScheduler`. Both runs printed `BEFORE marker=true`, followed by `AFTER marker=false`; the config and constructed scheduler reported `DynamoDBStreamsLeaseManagementFactory`. This confirms replacement for this setup, not a proof that no later supported seam exists.
- The allow proxy recorded requests for `DescribeTable`, `CreateTable`, `GetItem`, `PutItem`, `UpdateTable`, `Scan` and `UpdateItem`. Request contents included migration and leader items, a worker-metrics item and a shard lease with initial `TRIM_HORIZON` checkpoint. The log also shows describes of coordinator-state and worker-metrics table names. Requests were observed, not a complete inventory of operations in every mode; these observations alone do not establish the outcome of each request or production IAM requirements.
- In the deny-all run, the proxy failed its first scheduler `DescribeTable` request; with one configured initialization attempt, the scheduler thread had exited and reported `shutdownComplete=true` when inspected. This is a narrow startup-path observation, not proof of fail-closed behavior for later failures, data processing, or the whole system.
- The allow run was stopped by timeout rather than demonstrating a normal completed shutdown. It did not establish record delivery, checkpoint safety or recovery. Emulator behavior is not proof of AWS behavior.

## Required decision gates and next plan

1. **Reproduce dependencies and runtime.** Capture a clean effective dependency tree and a repeatable harness with exact Java, emulator and all SDK versions; resolve mixed versions deliberately without treating the substitutions above as a fix. Test adapter 2.6.0/KCL 3.5.1, then separately KCL 3.5.4. Validate class loading in the actual Connect plugin environment. Run a disposable real AWS stream and coordination tables with explicit permissions and cleanup; record requests, failures and results.
2. **Find a supported scheduler seam.** Trace every coordination DAO and table operation, mode and lifecycle, including migration, leader and metrics paths. Determine whether a supported post-adapter seam can preserve stream-specific lease behavior and enforce the desired policy without modifying AWS code. Factory replacement alone is insufficient evidence. Test denied and interrupted operations during startup and after ownership or processing begins.
3. **Define the durable recovery boundary.** Choose one authoritative recovery position and show precisely how Connect source record acknowledgements and durable source-offset commits relate to KCL checkpoints. Neither a callback, `poll()` return, nor a single record acknowledgement alone proves the corresponding offset is durably committed. Address partial batches, out-of-order acknowledgements, failed commits, crash windows, rebalance and restart. A KCL checkpoint must not advance beyond the proven durable Connect boundary; if that bridge cannot be established, reject this integration rather than checkpoint optimistically. Do not claim at-least-once or exactly-once before evidence, including source EOS where applicable.
4. **Prove ownership and fencing.** Define how Connect task assignment and KCL leases interact, including stale owners, lease loss, epochs/fencing and prevention of old owners publishing or advancing state after reassignment. Exercise multiple workers, partitions, network isolation, scaling and task rebalance; measure duplicates and gaps.
5. **Prove shard lifecycle and operations.** Test parent/child ordering and `SHARD_END` against the durable boundary, as well as bounded handoff, backpressure, shutdown, retries, retention expiry and stream recreation. Compare input records, Kafka output, Connect offsets and KCL state under injected failures. Decide whether to retain unmodified adapter/KCL only after these gates pass; otherwise evaluate the direct Streams SDK fallback described in [design.md](design.md).
