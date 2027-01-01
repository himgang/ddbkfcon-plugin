# Real connector lifecycle with synthetic fixed slots (Kafka Connect 3.9.1)

These cases stage a separate `real-fixed-slot-fixture.jar` alongside the **unchanged** production JAR in one disposable plugin location. The fixture's public no-arg classes delegate to the real package-private injected `DdbSourceConnector`/`DdbSourceTask` lifecycle. The production no-arg paths still fail closed. The offline check loads both JARs through Kafka's actual plugin loader and checks exact task publications, admissions and source records, including rejection of tampered task assignments and incorrect task count.

The fixture uses fabricated worker pins, ownership, recovery witness reads, recovery authority, and retention checks for admission. The baseline and checkpoint batch cases also fabricate their starting checkpoints. Connect 3.9.1's public source-task context has no trusted task index: the fixture uses the published `alpha.slot` routing label, and the runner checks its mapping to the actual task ID via REST. This does not authorize a production use of that label. The unchanged baseline behavior emits one in-memory record per slot without reading saved offsets. Neither the baseline nor the orderly restart mode produces a witness. None of these cases uses an AWS client or tests transfer or fencing.

The live check requires slots 0 and 1 to be running and compares all bounded `read_committed` output and backing-offset entries (including raw offset-key bytes), plus exact REST offsets. The two `partition` values are `synthetic-fixed-slot-v1/synthetic-a` and `synthetic-fixed-slot-v1/synthetic-b`; the corresponding string sequence numbers are `900719925474099301` and `900719925474099302`. No inter-slot order is required. A pass would show observed co-visibility, not prove transaction atomicity or recovery.

From the repository root, with Kafka 3.9.1, the project JDK and cached Maven dependencies configured as in the main Connect EOS README:

```sh
# Namespace runner; if the kernel disallows unshare, it fails closed.
CONNECT_REAL_FIXED_SLOT_ONLY=1 bash scripts/test-connect-eos.sh

# Interactive alternative only, with an already-local trusted image and the documented env:
CONNECT_REAL_FIXED_SLOT_ONLY=1 bash scripts/test-connect-eos.sh --docker
```

## Orderly two-slot restart

`CONNECT_REAL_FIXED_SLOT_RESTART_ONLY=1` uses the same fixture plugin, task mapping, fixed generation, worker, broker, connector config and topics throughout. The runner waits for both exact REST offsets, stops the connector via REST and requires `STOPPED` with no active tasks. Before resuming it independently reads exact output and raw backing-topic keys/offsets using `read_committed` and rechecks REST offsets. It then changes a private fixture phase file and resumes the same connector. Each new task must read its exact saved cursor through Connect's `OffsetStorageReader`; missing, wrong-type, or incorrect offsets fail closed. The fixture uses the observed cursor as the sequence in its fabricated recovery cut. Each replacement emits one record with its restored cursor and a fresh task-instance UUID in the value. The stable source-partition key and source-offset schema contain no UUID or restart phase.

Continuation is `900719925474099303` for slot 0 and `900719925474099304` for slot 1 (the next entry per slot in the fixture's interleaved sequence). The final bounded output read must contain exactly the original and continuation for each slot, in per-slot order, with four distinct task UUIDs and no duplicates; no cross-slot ordering is imposed. The backing-topic read must contain exactly the two rounds on the same raw offset keys, and REST must return only the latest exact offset for each key. The disposable compacted offsets topic has a one-hour minimum compaction lag to keep both rounds observable during the test. This checks an orderly same-worker stop/resume, not worker process restart, real-source recovery, transaction atomicity, or production authorization. The live observations are worker REST, the Connect offset reader, and committed broker records; worker pins, ownership, witness, recovery authority and retention evidence remain fabricated.

```sh
# From the repository root. cache is a folder holding the JDK, Kafka, Maven and an offline Maven repository.
cache=/path/to/tool-cache
export JAVA_HOME="$cache/jdk-25.0.5.1" KAFKA_HOME="$cache/kafka_2.13-3.9.1"
export PATH="$JAVA_HOME/bin:$cache/apache-maven-3.9.11/bin:$PATH"
export CONNECT_EOS_M2="$cache/m2" CONNECT_EOS_DOCKER_IMAGE=python:3.12-slim-bookworm
env -u CONNECT_REAL_FIXED_SLOT_ONLY CONNECT_REAL_FIXED_SLOT_RESTART_ONLY=1 bash scripts/test-connect-eos.sh --docker
```

## Checkpoint batch and marker-only terminal

`CONNECT_REAL_FIXED_SLOT_CHECKPOINT_ONLY=1` is a separate test-only scenario. Each slot uses `CheckpointBatchBuilder` to emit one binary output and one V1 progress witness in one poll, sharing the same source partition and versioned checkpoint offset. The progress witness links to the fabricated admitted predecessor. The runner opens a private terminal gate only after checking exact progress output, witness, backing offsets, and REST offsets. Each slot then emits only a V1 `SHARD_END` witness, linking to its progress checkpoint and preserving the same handled position. The witness topic retains the legacy name `real-fixed-slot-unused-witness` to preserve the other modes' config.

The live assertions require exactly two output records across both phases, exactly two witnesses at progress and four at terminal (in order per shard), and exactly two then four backing entries, with stable raw backing keys and exact latest REST offsets. A separate V1 wire oracle checks all keys and payloads. A passing live run would show these bounded `read_committed` observations, not prove transaction atomicity, crash recovery, fencing, or a trustworthy live recovery cut. The offline check uses Kafka's isolated plugin loader and JSON converter to exercise both polls and compare the resulting records with the same independent wire expectations. It performs no broker reads or writes.

```sh
# With the cached tool environment above, from the repository root:
CONNECT_REAL_FIXED_SLOT_CHECKPOINT_ONLY=1 bash scripts/test-connect-eos.sh
# Interactive alternative if user namespaces are unavailable and the local image is configured:
CONNECT_REAL_FIXED_SLOT_CHECKPOINT_ONLY=1 bash scripts/test-connect-eos.sh --docker
```

## Crash after committed progress

`CONNECT_REAL_FIXED_SLOT_CRASH_ONLY=1` waits for the exact committed progress checkpoint history, witnesses, output, and REST offsets with the terminal gate closed. It kills only the owned Connect worker group, checks the worker was killed, and starts one replacement against the same live broker, worker configuration and topics without reposting the connector. No producers are raced. The replacement slots must read their exact versioned progress checkpoint from Connect's offset reader under the same source-partition keys; missing or incorrect checkpoints fail closed. The runner rechecks the exact progress state before releasing the terminal gate. The final read must show only the original two output records, one progress and one terminal witness per shard in order, exactly two backing entries per shard on the same raw keys, and exactly the terminal REST offsets. This checks that committed progress is not replayed and that the replacement can finish with the correct predecessor. It does not exercise abort/replay of an in-flight transaction or establish live witness-based authorization: the runner observes actual committed witnesses, but the task's admission witness and authority are still fabricated.

```sh
# From the repository root. cache is a folder holding the JDK, Kafka, Maven and an offline Maven repository.
cache=/path/to/tool-cache
export JAVA_HOME="$cache/jdk-25.0.5.1" KAFKA_HOME="$cache/kafka_2.13-3.9.1"
export PATH="$JAVA_HOME/bin:$cache/apache-maven-3.9.11/bin:$PATH"
export CONNECT_EOS_M2="$cache/m2" TMPDIR="$cache" PYTHONDONTWRITEBYTECODE=1
CONNECT_REAL_FIXED_SLOT_CRASH_ONLY=1 bash scripts/test-connect-eos.sh
# Interactive alternative with an already-local trusted image:
CONNECT_EOS_DOCKER_IMAGE=python:3.12-slim-bookworm CONNECT_REAL_FIXED_SLOT_CRASH_ONLY=1 bash scripts/test-connect-eos.sh --docker
```

## Crash before progress commits

`CONNECT_REAL_FIXED_SLOT_PRECOMMIT_CRASH_ONLY=1` uses connector-defined transaction boundaries in the outer test plugin only. The real delegate retains its sealed poll profile. Before killing the owned worker group, the runner requires exactly one copy of both slots' output and progress witnesses under `read_uncommitted`, none under `read_committed`, and no committed backing offsets or effective REST offsets. Both the commit and terminal gates remain closed. Neither a task-requested abort nor a second producer is used.

The replacement starts against the same broker and saved connector config. Both slots require absent Connect offsets and replay the same synthetic progress batch. Before releasing commit, the runner requires exactly two physical copies of each progress record and witness, with all committed views still empty. After release it requires exactly one committed copy per slot, matching progress witness and versioned backing offset (including raw key bytes), and identical effective REST offsets. Only then does it open the terminal gate and require the same output plus exact marker-only terminal witnesses and terminal offset history. Recovery witness reads, the starting checkpoint and admission authority remain synthetic; this is not production recovery evidence.

```sh
CONNECT_REAL_FIXED_SLOT_PRECOMMIT_CRASH_ONLY=1 bash scripts/test-connect-eos.sh
# Interactive alternative with an already-local trusted image:
CONNECT_REAL_FIXED_SLOT_PRECOMMIT_CRASH_ONLY=1 bash scripts/test-connect-eos.sh --docker
```

Offline staging (including replay equality, commit gating, in-memory offset checks, and an independent V1 wire oracle), after `mvn -o package` and offline runtime classpath generation as in `scripts/test-connect-eos.sh`:

```sh
work=$(mktemp -d "${TMPDIR:-/tmp}/real-slot.XXXXXX")
PYTHONDONTWRITEBYTECODE=1 python3 scripts/connect_eos_real_fixed_slot.py "$PWD" "$work"
```
