# Dynamic configuration safety gate

**Status: proven gap; proposed mitigation unimplemented and untested.** Connector validation and `start()` checks alone cannot enforce a stable handling policy on Kafka Connect 3.9.1. No administrative control below establishes an intrinsic connector guarantee or makes the [checkpoint protocol](checkpoint-protocol.md) safe by itself.

## Bounded worker observation

The actual isolated 3.9.1 worker test in [the test notes](../tests/connect-eos/README.md) used a synthetic `PolicySource` that rejects nonempty `transforms` and `errors.tolerance=all` during validation and connector start. A file provider initially resolved the configured transform list to empty; validation and creation succeeded. After offset 0 committed, the test changed only the provider file to `drop` and restarted **only the task**, with `config.action.reload=none`. The instrumented worker-wide event sink recorded no further connector validation or start during the observed interval; the raw connector and task REST configurations were unchanged. The restarted task's actual `DropOne` transform dropped synthetic parent record 1, passed 2, and the read-committed output was `[0, 2]`, with the task reaching offset 2. Attempt tags associate the drop with the restarted task, not with the earlier duplicate poll. This is a bounded counterexample, not proof for every provider, restart path, or the production connector.

Source inspection supports the distinction: validation resolves provider references before connector validation [1]; config-state task retrieval transforms stored values using current provider data [2]; `WorkerConfigTransformer` resolves values independently of whether TTL-triggered restart is scheduled [3]. Task startup constructs its connector configuration and converters from its inputs, with worker converter fallback [4]. These source observations explain relevant boundaries but do not replace the runtime test.

## Candidate administrative controls — not an implemented guarantee

An admission service **in front of Connect**, under a trusted administrator's control, could be evaluated as one layer of defense:

* Reject provider-reference syntax anywhere in every raw submitted configuration value, not just known safety keys; enforce an empty transform list and `errors.tolerance=none` on the effective approved configuration. Define and test parsing, defaults, aliases and malformed or nested references conservatively; fail closed when uncertain.
* Explicitly approve and protect key, value and header converter classes **and their settings**, including connector overrides and worker fallback; do not assume an arbitrary converter is lossless. Protect worker settings, installed converter/provider/transform plugins and their dependencies from unauthorized change.
* Restrict **all** Connect REST access and other control paths, including create, update, patch, task/connector restart and administrative operations, so none bypass admission. Restrict writes to the Connect config topic and access to worker hosts and provider backends. Protect the admission service and its policy as well. Operator privileges capable of changing these controls remain trusted, not constrained by the connector.
* Inventory existing configurations and running tasks, migrate or reject unsafe ones, and control worker/task restarts and upgrades. Verify the policy across every worker and all configuration origins before allowing operation; do not assume that deploying admission retroactively changes running tasks or stored configuration.

These controls are a research proposal, not tested enforcement or a complete threat model. Acceptance requires adversarial integration tests for bypasses, provider syntax and resolution, converter behavior, direct REST/topic access, existing state, worker changes, migration and each restart path. Even a successful administrative policy would depend on trusted administration and would not resolve EOS transaction and offset semantics, ownership/fencing, checkpoint reconciliation or stream retention. The [explicit-abort worker counterexample](../tests/connect-eos/README.md#distributed-connect-eos-restart-experiment) shows that a connector-requested abort can leave a durable offset without its read-committed marker. The candidate protocol must not intentionally request aborts; this restriction does not resolve other transaction failures, filtering or error paths. Those remain separate **fail-closed** gates in the [checkpoint protocol](checkpoint-protocol.md).

## Versioned upstream sources

1. [AbstractHerder.java, validation and config transformation](https://github.com/apache/kafka/blob/3.9.1/connect/runtime/src/main/java/org/apache/kafka/connect/runtime/AbstractHerder.java#L651-L667)
2. [ClusterConfigState.java, task config transformation](https://github.com/apache/kafka/blob/3.9.1/connect/runtime/src/main/java/org/apache/kafka/connect/storage/ClusterConfigState.java#L189-L202)
3. [WorkerConfigTransformer.java, transformation and reload scheduling](https://github.com/apache/kafka/blob/3.9.1/connect/runtime/src/main/java/org/apache/kafka/connect/runtime/WorkerConfigTransformer.java#L53-L73)
4. [Worker.java, task configuration and converter selection](https://github.com/apache/kafka/blob/3.9.1/connect/runtime/src/main/java/org/apache/kafka/connect/runtime/Worker.java#L635-L693)
