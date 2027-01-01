package io.github.himgang.ddbkfcon.connector;

import io.github.himgang.ddbkfcon.coordination.CheckpointBatchBuilder;
import io.github.himgang.ddbkfcon.coordination.CheckpointReconciler;
import io.github.himgang.ddbkfcon.coordination.CheckpointRecoveryAdapter;
import io.github.himgang.ddbkfcon.coordination.CheckpointWireCodec;
import io.github.himgang.ddbkfcon.coordination.FixedSlotOwnershipValidator.*;
import io.github.himgang.ddbkfcon.coordination.SealedAlphaProfileValidator;
import io.github.himgang.ddbkfcon.coordination.SealedAlphaProfileValidator.*;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Base64;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.connect.connector.Task;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.source.ExactlyOnceSupport;
import org.apache.kafka.connect.source.SourceConnector;
import org.apache.kafka.connect.source.SourceRecord;
import org.apache.kafka.connect.source.SourceTask;

/** Synthetic, single-worker fixture only. Compile beside the production JAR in one plugin loader. */
public final class RealFixedSlotFixture extends SourceConnector {
    static final String NAME = "real-fixed-slot";
    private static final String STREAM = "synthetic-fixed-slot-v1";
    private static final String TOPIC = "real-fixed-slot-output";
    private static final String WITNESS = "real-fixed-slot-unused-witness";
    static final Map<String, String> CONNECTOR = Map.of(
            "name", NAME, "connector.class", DdbSourceConnector.class.getName(), "tasks.max", "2",
            "transforms", "", "errors.tolerance", "none", "exactly.once.support", "required",
            "transaction.boundary", "poll", "stream.arn", STREAM, "topic", TOPIC, "witness.topic", WITNESS);
    // These are deliberately synthetic pins/attestations, NOT measurements of the actual worker.
    private static final Map<String, String> SYNTHETIC_WORKER = Map.of(
            "bootstrap.servers", "127.0.0.1:1", "group.id", "synthetic-group",
            "config.storage.topic", "synthetic-config", "offset.storage.topic", "synthetic-offset",
            "status.storage.topic", "synthetic-status", "key.converter", "synthetic-key",
            "value.converter", "synthetic-value", "header.converter", "synthetic-header",
            "config.providers", "", "exactly.once.source.support", "enabled");
    private static final List<String> SHARDS = List.of("synthetic-a", "synthetic-b");
    private static final Instant NOW = Instant.parse("2000-01-01T00:00:00Z");
    private final FixedSlotConnector delegate = new FixedSlotConnector(RealFixedSlotFixture::evidence);

    private static String commitGate() {
        return System.getProperty("ddbkfcon.fixture.checkpoint.commit.gate",
                System.getenv("DDBKFCON_FIXTURE_CHECKPOINT_COMMIT_GATE"));
    }

    // Connect uses the outer fixture boundary; the injected delegate retains its pinned poll profile.
    private static void normalizeBoundary(Map<String, String> config) {
        if (commitGate() != null && !"connector".equals(config.replace("transaction.boundary", "poll"))) {
            throw new ConnectException("Pending checkpoint fixture requires connector-defined boundaries");
        }
    }

    @Override public void start(Map<String, String> properties) {
        var config = new HashMap<>(properties);
        if (!getClass().getName().equals(config.replace("connector.class", DdbSourceConnector.class.getName()))) {
            throw new ConnectException("Expected synthetic fixture connector class");
        }
        normalizeBoundary(config);
        delegate.start(config);
    }
    @Override public Class<? extends Task> taskClass() { return FixtureTask.class; }
    @Override public List<Map<String, String>> taskConfigs(int maxTasks) {
        return delegate.taskConfigs(maxTasks).stream().map(config -> {
            var published = new HashMap<>(config);
            published.put("connector.class", getClass().getName());
            if (commitGate() != null) published.put("transaction.boundary", "connector");
            return Map.copyOf(published);
        }).toList();
    }
    @Override public void stop() { delegate.stop(); }
    @Override public ConfigDef config() { return new ConfigDef(); }
    @Override public String version() { return new DdbSourceConnector().version(); }
    @Override public org.apache.kafka.connect.source.ConnectorTransactionBoundaries canDefineTransactionBoundaries(
            Map<String, String> properties) {
        return org.apache.kafka.connect.source.ConnectorTransactionBoundaries.SUPPORTED;
    }

    @Override public ExactlyOnceSupport exactlyOnceSupport(Map<String, String> properties) {
        return ExactlyOnceSupport.SUPPORTED; // Fixture transaction policy only; not a production capability.
    }

    private static FixedSlotAlphaBoundary.Evidence evidence() {
        var digests = Map.of("synthetic-artifact", "0".repeat(64));
        var worker = FixedSlotAlphaBoundary.properties(SYNTHETIC_WORKER);
        var seal = SealedAlphaProfileValidator.seal(new Pins("synthetic-profile", "synthetic-cluster", STREAM,
                2, TOPIC, WITNESS, digests), worker, FixedSlotAlphaBoundary.properties(CONNECTOR));
        var manifest = fixtureHead();
        return new FixedSlotAlphaBoundary.Evidence(seal,
                new FixedSlotAlphaBoundary.WorkerLaunch(worker, worker, "3.9.1", "synthetic-cluster", digests),
                new VerifiedFresh(seal), manifest, new PublishedHead(manifest), Set.copyOf(SHARDS));
    }

    private static Manifest fixtureHead() {
        var deployment = new Deployment("synthetic-group", NAME, "synthetic-offset", STREAM);
        return new Manifest(deployment, 1, List.of(new Slot("0", 1, List.of(SHARDS.get(0))),
                new Slot("1", 1, List.of(SHARDS.get(1)))));
    }

    private static SyntheticFixedSlotRuntime.ReadCut cut(int slot, String restored, byte[] saved) {
        String shardId = SHARDS.get(slot);
        var shard = new CheckpointReconciler.Shard(STREAM, shardId);
        var position = new CheckpointReconciler.Sequence(restored == null ? "900719925474099300" : restored);
        var expected = new CheckpointReconciler.Checkpoint(1, shard, position, "synthetic-batch-" + slot, 1,
                CheckpointReconciler.Kind.PROGRESS);
        var wire = new CheckpointWireCodec.Checkpoint(1, new CheckpointWireCodec.Shard(STREAM, shardId),
                new CheckpointWireCodec.Sequence(position.exact()), expected.batchId(), 1, CheckpointWireCodec.Kind.PROGRESS);
        var previous = saved == null ? null : expected;
        var link = saved == null ? CheckpointWireCodec.Initial.INSTANCE : new CheckpointWireCodec.Linked(wire);
        if (saved != null) {
            wire = CheckpointWireCodec.decodeCheckpoint(saved, wire.shard());
            expected = new CheckpointReconciler.Checkpoint(1, shard,
                    new CheckpointReconciler.Sequence(progressPosition(slot)), progressBatch(slot), 1,
                    CheckpointReconciler.Kind.PROGRESS);
        }
        var reads = new CheckpointRecoveryAdapter.Reads(
                CheckpointRecoveryAdapter.present(saved == null ? CheckpointWireCodec.encodeCheckpoint(wire) : saved),
                CheckpointRecoveryAdapter.present(CheckpointWireCodec.encodeWitness(
                        new CheckpointWireCodec.Witness(wire, link))));
        var authority = new CheckpointRecoveryAdapter.Authority(new CheckpointRecoveryAdapter.Attestation(
                new CheckpointReconciler.Preconditions(true, true, true, true),
                new CheckpointReconciler.Head(new CheckpointReconciler.Witness(expected, previous)),
                CheckpointReconciler.NoAttempt.INSTANCE), Set.of(), Map.of());
        var retention = new RetentionAdmissionGate.VerifiedEvidence(STREAM, NOW, NOW.plusSeconds(60),
                Duration.ofMinutes(1), new RetentionAdmissionGate.StopEnvelope(Duration.ofMinutes(10),
                Duration.ofMinutes(8), Duration.ofMinutes(2)), EnumSet.allOf(RetentionAdmissionGate.VerifiedCheck.class));
        return new SyntheticFixedSlotRuntime.ReadCut(fixtureHead(), retention,
                Map.of(shard, new SyntheticFixedSlotRuntime.Recovery(reads, Map.of(), authority)));
    }

    private static String progressPosition(int slot) { return "90071992547409930" + (slot + 1); }
    private static String progressBatch(int slot) { return "fixture-progress-" + slot; }

    public static final class FixtureTask extends SourceTask {
        private final String instance = UUID.randomUUID().toString();
        private volatile FixedSlotTask delegate;
        private Path commitGate;
        private boolean commitPending;
        @Override public void start(Map<String, String> properties) {
            stop();
            var config = new HashMap<>(properties);
            if (!getClass().getName().equals(config.remove("task.class"))) {
                throw new ConnectException("Missing Connect-injected fixture task class");
            }
            if (!RealFixedSlotFixture.class.getName().equals(
                    config.replace("connector.class", DdbSourceConnector.class.getName()))) {
                throw new ConnectException("Expected synthetic fixture connector class in task config");
            }
            // Public SourceTaskContext has no worker task ID. Trust the fixture's own routing label
            // only in this disposable baseline; the runner independently checks REST task indexes.
            int slot = switch (config.getOrDefault("alpha.slot", "")) {
                case "0" -> 0;
                case "1" -> 1;
                default -> throw new ConnectException("Invalid synthetic fixture slot");
            };
            String phase = System.getProperty("ddbkfcon.fixture.restart.phase",
                    System.getenv("DDBKFCON_FIXTURE_RESTART_PHASE"));
            String gate = System.getProperty("ddbkfcon.fixture.checkpoint.gate",
                    System.getenv("DDBKFCON_FIXTURE_CHECKPOINT_GATE"));
            boolean recovery = "true".equals(System.getProperty("ddbkfcon.fixture.checkpoint.recover",
                    System.getenv("DDBKFCON_FIXTURE_CHECKPOINT_RECOVER")));
            String commitPath = RealFixedSlotFixture.commitGate();
            if ((phase != null && gate != null) || (recovery && gate == null)
                    || (commitPath != null && (gate == null || recovery))) {
                throw new ConnectException("Conflicting fixture modes");
            }
            normalizeBoundary(config);
            if (commitPath != null) {
                var key = SourcePositionCodec.encodePartition(new SourcePositionCodec.Partition(STREAM, SHARDS.get(slot)));
                if (context == null || context.transactionContext() == null
                        || context.offsetStorageReader().offset(key) != null) {
                    throw new ConnectException("Pending replay requires a transaction context and absent slot offset");
                }
            }
            String restored = null;
            if (phase != null) {
                boolean resuming = Files.exists(Path.of(phase));
                var saved = context.offsetStorageReader().offset(partition(slot));
                if (resuming) {
                    String expected = "90071992547409930" + (slot + 1);
                    if (!Map.of("sequence_number", expected).equals(saved)) {
                        throw new ConnectException("Missing or unexpected durable fixture offset for slot " + slot + ": " + saved);
                    }
                    restored = (String) saved.get("sequence_number");
                } else if (saved != null) {
                    throw new ConnectException("Initial fixture task unexpectedly found an offset: " + saved);
                }
            }
            byte[] recovered = recovery ? readProgress(slot) : null;
            String checkpoint = restored;
            // Only the Connect cursor is observed; cut() still fabricates witness and authority.
            var next = new FixedSlotTask(new SyntheticFixedSlotRuntime(slot, RealFixedSlotFixture::evidence,
                    () -> cut(slot, checkpoint, recovered), Clock.fixed(NOW, ZoneOffset.UTC),
                    gate == null ? new SyntheticReader(slot, phase == null ? null : instance, checkpoint)
                            : new BatchReader(slot, Path.of(gate), recovery)));
            next.start(config);
            commitGate = commitPath == null ? null : Path.of(commitPath);
            commitPending = false;
            delegate = next;
        }
        private byte[] readProgress(int slot) {
            var shard = new CheckpointWireCodec.Shard(STREAM, SHARDS.get(slot));
            var key = SourcePositionCodec.encodePartition(new SourcePositionCodec.Partition(STREAM, SHARDS.get(slot)));
            var saved = context.offsetStorageReader().offset(key);
            var expected = new CheckpointWireCodec.Checkpoint(1, shard,
                    new CheckpointWireCodec.Sequence(progressPosition(slot)), progressBatch(slot), 1,
                    CheckpointWireCodec.Kind.PROGRESS);
            var encoded = Base64.getUrlEncoder().withoutPadding().encodeToString(CheckpointWireCodec.encodeCheckpoint(expected));
            if (!Map.of("checkpoint", encoded).equals(saved)) {
                throw new ConnectException("Missing or unexpected committed progress checkpoint for slot " + slot);
            }
            return Base64.getUrlDecoder().decode((String) saved.get("checkpoint"));
        }

        @Override public List<SourceRecord> poll() throws InterruptedException {
            var task = delegate;
            if (task == null) throw new ConnectException("Synthetic fixture task is not running");
            if (commitGate != null && commitPending) {
                if (Files.exists(commitGate)) {
                    context.transactionContext().commitTransaction();
                    commitPending = false;
                }
                Thread.sleep(100);
                return List.of();
            }
            var records = task.poll();
            if (commitGate != null && !records.isEmpty()) commitPending = true;
            if (records.isEmpty()) Thread.sleep(100);
            return records;
        }
        @Override public void stop() {
            var task = delegate;
            delegate = null;
            if (task != null) task.stop();
        }
        @Override public String version() { return new DdbSourceConnector().version(); }
    }

    private static Map<String, String> partition(int slot) {
        return Map.of("partition", STREAM + "/" + SHARDS.get(slot));
    }

    private static final class BatchReader implements SyntheticFixedSlotRuntime.SyntheticSource {
        private final int slot;
        private final Path terminalGate;
        private final boolean recovery;
        private CheckpointWireCodec.Checkpoint progress;
        private boolean ended;

        BatchReader(int slot, Path terminalGate, boolean recovery) {
            this.slot = slot;
            this.terminalGate = terminalGate;
            this.recovery = recovery;
        }

        @Override public List<SourceRecord> poll(List<CheckpointReconciler.Checkpoint> checkpoints) {
            if (ended || ((recovery || progress != null) && !Files.exists(terminalGate))) return List.of();
            var admitted = checkpoints.get(0);
            var shard = new CheckpointWireCodec.Shard(admitted.shard().streamIncarnation(), admitted.shard().shardId());
            var limits = new CheckpointBatchBuilder.Limits(2, 4096, Duration.ofSeconds(2).toNanos());
            long started = System.nanoTime();
            if (recovery) {
                progress = new CheckpointWireCodec.Checkpoint(1, shard,
                        new CheckpointWireCodec.Sequence(((CheckpointReconciler.Sequence) admitted.position()).exact()),
                        admitted.batchId(), admitted.assignmentGeneration(), CheckpointWireCodec.Kind.PROGRESS);
            }
            if (progress == null) {
                var predecessor = new CheckpointWireCodec.Checkpoint(1, shard,
                        new CheckpointWireCodec.Sequence(((CheckpointReconciler.Sequence) admitted.position()).exact()),
                        admitted.batchId(), admitted.assignmentGeneration(), CheckpointWireCodec.Kind.PROGRESS);
                var output = new CheckpointBatchBuilder.Output(shard,
                        new CheckpointWireCodec.Sequence(progressPosition(slot)),
                        new byte[]{(byte) slot}, new byte[]{0, (byte) (128 + slot)});
                var records = CheckpointBatchBuilder.build(TOPIC, WITNESS, shard, progressBatch(slot),
                        admitted.assignmentGeneration(), new CheckpointWireCodec.Linked(predecessor), false,
                        List.of(output), limits, started);
                progress = CheckpointWireCodec.decodeWitness((byte[]) records.get(records.size() - 1).value(), shard).checkpoint();
                return records;
            }
            var terminal = CheckpointBatchBuilder.build(TOPIC, WITNESS, shard, "fixture-end-" + slot,
                    admitted.assignmentGeneration(), new CheckpointWireCodec.Linked(progress), true,
                    List.of(), limits, started);
            ended = true;
            return terminal;
        }
    }

    private static final class SyntheticReader implements SyntheticFixedSlotRuntime.SyntheticSource {
        private final int slot;
        private final String instance;
        private final String restored;
        private boolean emitted;
        SyntheticReader(int slot, String instance, String restored) {
            this.slot = slot;
            this.instance = instance;
            this.restored = restored;
        }
        @Override public List<SourceRecord> poll(List<CheckpointReconciler.Checkpoint> checkpoints) {
            if (emitted) return List.of();
            var checkpoint = checkpoints.get(0);
            var partition = Map.of("partition", checkpoint.shard().streamIncarnation() + "/" + checkpoint.shard().shardId());
            var position = (CheckpointReconciler.Sequence) checkpoint.position();
            String sequence = new java.math.BigInteger(position.exact())
                    .add(java.math.BigInteger.valueOf(restored == null ? slot + 1L : 2L)).toString();
            var offset = Map.of("sequence_number", sequence);
            var value = instance == null ? offset : Map.of("sequence_number", sequence, "instance", instance,
                    "restored", restored == null ? "none" : restored);
            emitted = true;
            return List.of(new SourceRecord(partition, offset, TOPIC, null, partition, null, value));
        }
    }
}
