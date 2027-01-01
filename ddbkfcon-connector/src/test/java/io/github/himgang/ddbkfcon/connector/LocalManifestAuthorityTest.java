package io.github.himgang.ddbkfcon.connector;

import static org.testng.Assert.*;
import io.github.himgang.ddbkfcon.coordination.CheckpointReconciler.*;
import io.github.himgang.ddbkfcon.coordination.CheckpointRecoveryAdapter;
import io.github.himgang.ddbkfcon.coordination.CheckpointRecoveryAdapter.*;
import io.github.himgang.ddbkfcon.coordination.CheckpointWireCodec;
import io.github.himgang.ddbkfcon.coordination.FixedSlotOwnershipValidator.*;
import io.github.himgang.ddbkfcon.coordination.SealedAlphaProfileValidator;
import io.github.himgang.ddbkfcon.coordination.SealedAlphaProfileValidator.*;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.source.SourceRecord;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class LocalManifestAuthorityTest {
    private static final Map<String, String> WORKER = Map.of(
            "bootstrap.servers", "localhost:9092", "group.id", "group", "config.storage.topic", "cfg",
            "offset.storage.topic", "offsets", "status.storage.topic", "status", "key.converter", "key",
            "value.converter", "value", "header.converter", "header", "config.providers", "",
            "exactly.once.source.support", "enabled");
    private static final Map<String, String> CONNECTOR = Map.of(
            "name", "ddb", "connector.class", DdbSourceConnector.class.getName(), "tasks.max", "2",
            "transforms", "", "errors.tolerance", "none", "exactly.once.support", "required",
            "transaction.boundary", "poll", "stream.arn", "stream", "topic", "data",
            "witness.topic", "witness");
    private static final Map<String, String> DIGESTS = Map.of("plugin", "a".repeat(64));
    private static final Profile SEAL = SealedAlphaProfileValidator.seal(
            new Pins("alpha-v1", "cluster", "stream", 2, "data", "witness", DIGESTS),
            props(WORKER), props(CONNECTOR));
    private static final Deployment DEPLOYMENT = new Deployment("group", "ddb", "offsets", "stream");
    private static final Manifest INITIAL = manifest(1, List.of("a"), List.of("b"));
    private static final Manifest NEXT = manifest(2, List.of("a"), List.of("b", "c"));
    private Path root;
    private Path store;

    @BeforeMethod
    public void setup() throws IOException {
        root = Files.createTempDirectory(Path.of("target"), "synthetic-manifest-");
        store = root.resolve("authority");
    }

    @AfterMethod
    public void cleanup() throws IOException {
        try (var paths = Files.walk(root)) {
            for (var path : paths.sorted(Comparator.reverseOrder()).toList()) Files.delete(path);
        }
    }

    @Test
    public void onlyExplicitBootstrapCanCreateStateAndRestartRecoversSameSlot() throws Exception {
        assertThrows(IOException.class, () -> restarted().recover(Set.of("a", "b")));
        assertThrows(IllegalArgumentException.class,
                () -> restarted().bootstrap(INITIAL, Set.of("a", "b")));
        var first = bootstrap();
        assertThrows(IOException.class, this::bootstrap);
        for (int slot = 0; slot < 2; slot++) {
            int assigned = slot;
            var config = first.configs().get(slot);
            assertEquals(restarted().recover(Set.of("a", "b")), first);
            restarted().admit(slot, props(config), Set.of("a", "b"));
            assertThrows(IllegalArgumentException.class,
                    () -> restarted().admit(1 - assigned, props(config), Set.of("a", "b")));
        }
    }

    @Test
    public void reopenedFixedSlotsReachSyntheticReaderOnlyAfterExactRecoveryAndRetentionAdmission() throws Exception {
        var published = bootstrap();
        var reopened = restarted();
        var discovered = Set.of("a", "b");
        var plan = reopened.recover(discovered);
        assertEquals(plan, published);
        var connector = new DdbSourceConnector(() -> reopened.trustedEvidence(discovered));
        assertThrows(ConnectException.class, () -> connector.taskConfigs(2));
        var tampered = new java.util.HashMap<>(CONNECTOR);
        tampered.put("topic", "wrong-topic");
        assertThrows(ConnectException.class, () -> connector.start(tampered));
        assertThrows(ConnectException.class, () -> connector.taskConfigs(2));
        connector.start(CONNECTOR);
        assertEquals(connector.taskClass(), DdbSourceTask.class);
        assertThrows(ConnectException.class, () -> connector.taskConfigs(1));
        assertEquals(connector.taskConfigs(2), plan.configs());
        connector.stop();
        assertThrows(ConnectException.class, () -> connector.taskConfigs(2));
        var disabled = new DdbSourceConnector();
        assertThrows(ConnectException.class, () -> disabled.start(CONNECTOR));
        assertThrows(ConnectException.class, () -> disabled.taskConfigs(2));
        var disabledTask = new DdbSourceTask();
        assertThrows(ConnectException.class, () -> disabledTask.start(plan.configs().get(0)));
        assertThrows(ConnectException.class, disabledTask::poll);
        assertEquals(plan.configs().stream().map(c -> c.get("assigned.shards")).toList(), List.of("a", "b"));

        var shardA = new Shard(DEPLOYMENT.streamId(), "a");
        var shardB = new Shard(DEPLOYMENT.streamId(), "b");
        var checkpointA = new Checkpoint(1, shardA, new Sequence(" 0007:β\u0000 "), "batch-a", 1, Kind.PROGRESS);
        var checkpointB = new Checkpoint(1, shardB, new Sequence("000007"), "batch-b", 1, Kind.PROGRESS);
        var readsA = checkpointReads(checkpointA);
        var readsB = checkpointReads(checkpointB);
        var authorityA = checkpointAuthority(checkpointA);
        var authorityB = checkpointAuthority(checkpointB);
        var now = Instant.parse("2000-01-01T00:00:00Z");
        var retention = new RetentionAdmissionGate.VerifiedEvidence(DEPLOYMENT.streamId(), now,
                now.plusSeconds(60), Duration.ofMinutes(8).minusSeconds(5),
                new RetentionAdmissionGate.StopEnvelope(Duration.ofMinutes(10), Duration.ofMinutes(8),
                        Duration.ofMinutes(2)), EnumSet.allOf(RetentionAdmissionGate.VerifiedCheck.class));
        var configA = plan.configs().get(0);
        var configB = plan.configs().get(1);
        var calls = new ArrayList<Checkpoint>();

        for (int slot = 0; slot < 2; slot++) {
            var checkpoint = slot == 0 ? checkpointA : checkpointB;
            var task = task(reopened, discovered, slot, checkpoint.shard(), checkpointReads(checkpoint),
                    checkpointAuthority(checkpoint), now, retention, calls::add);
            assertThrows(ConnectException.class, task::poll);
            task.start(plan.configs().get(slot));
            assertEquals(calls.size(), slot, "start must not read");
            var records = task.poll();
            assertEquals(records.size(), 1);
            assertEquals(records.get(0).sourcePartition(), Map.of("shard", checkpoint.shard().shardId()));
            assertEquals(records.get(0).value(), ((Sequence) checkpoint.position()).exact());
            task.stop();
            assertThrows(ConnectException.class, task::poll);
        }
        assertEquals(calls, List.of(checkpointA, checkpointB));

        Consumer<Checkpoint> forbidden = checkpoint -> fail("reader called on rejected input: " + checkpoint);
        var wrongSlot = task(reopened, discovered, 1, shardB, readsB, authorityB, now, retention, forbidden);
        assertThrows(ConnectException.class, () -> wrongSlot.start(configA));
        assertThrows(ConnectException.class, wrongSlot::poll);
        rejectPoll(task(reopened, discovered, 0, shardB, readsB, authorityB, now, retention, forbidden), configA);
        rejectPoll(task(reopened, discovered, 0, shardA, readsB, authorityA, now, retention, forbidden), configA);
        rejectPoll(task(reopened, discovered, 0, shardA, readsA, null, now, retention, forbidden), configA);
        var future = new Checkpoint(1, shardA, checkpointA.position(), "future-batch", 2, Kind.PROGRESS);
        rejectPoll(task(reopened, discovered, 0, shardA, checkpointReads(future), checkpointAuthority(future),
                now, retention, forbidden), configA);
        rejectPoll(task(reopened, discovered, 1, shardB, readsB, authorityB, now, null, forbidden), configB);
        rejectPoll(task(reopened, discovered, 1, shardB, readsB, authorityB, now.plusSeconds(5), retention, forbidden), configB);

        var allShards = Set.of("a", "b", "c");
        var stale = task(reopened, discovered, 0, shardA, readsA, authorityA, now, retention, forbidden);
        stale.start(configA);
        reopened.publish(plan.head(), NEXT, Set.of("c"));
        assertThrows(ConnectException.class, stale::poll);
        rejectPoll(task(reopened, allShards, NEXT, 1, shardB, readsB, authorityB, now, retention, forbidden),
                reopened.recover(allShards).configs().get(1));
        var missing = task(reopened, allShards, NEXT, 0, shardA, readsA, authorityA, now, retention, forbidden);
        missing.start(reopened.recover(allShards).configs().get(0));
        Files.delete(store.resolve("manifest"));
        assertThrows(ConnectException.class, missing::poll);
    }

    private static void rejectPoll(DdbSourceTask task, Map<String, String> config) {
        task.start(config);
        assertThrows(ConnectException.class, task::poll);
    }

    private static DdbSourceTask task(LocalManifestAuthority reopened, Set<String> discovered, int slot,
            Shard shard, Reads reads, Authority authority, Instant now,
            RetentionAdmissionGate.VerifiedEvidence retention, Consumer<Checkpoint> reader) {
        return task(reopened, discovered, INITIAL, slot, shard, reads, authority, now, retention, reader);
    }

    private static DdbSourceTask task(LocalManifestAuthority reopened, Set<String> discovered, Manifest cutHead,
            int slot, Shard shard, Reads reads, Authority authority, Instant now,
            RetentionAdmissionGate.VerifiedEvidence retention, Consumer<Checkpoint> reader) {
        return new DdbSourceTask(new SyntheticFixedSlotRuntime(slot, () -> reopened.trustedEvidence(discovered),
                () -> new SyntheticFixedSlotRuntime.ReadCut(cutHead, retention,
                        Map.of(shard, new SyntheticFixedSlotRuntime.Recovery(reads, Map.of(), authority))),
                Clock.fixed(now, ZoneOffset.UTC),
                checkpoints -> {
                    checkpoints.forEach(reader);
                    return checkpoints.stream().map(checkpoint -> new SourceRecord(
                            Map.of("shard", checkpoint.shard().shardId()), Map.of(), "data", null,
                            ((Sequence) checkpoint.position()).exact())).toList();
                }));
    }

    private static Reads checkpointReads(Checkpoint checkpoint) {
        var shard = checkpoint.shard();
        var wire = new CheckpointWireCodec.Checkpoint(checkpoint.version(),
                new CheckpointWireCodec.Shard(shard.streamIncarnation(), shard.shardId()),
                new CheckpointWireCodec.Sequence(((Sequence) checkpoint.position()).exact()),
                checkpoint.batchId(), checkpoint.assignmentGeneration(), CheckpointWireCodec.Kind.PROGRESS);
        return new Reads(CheckpointRecoveryAdapter.present(CheckpointWireCodec.encodeCheckpoint(wire)),
                CheckpointRecoveryAdapter.present(CheckpointWireCodec.encodeWitness(
                        new CheckpointWireCodec.Witness(wire, CheckpointWireCodec.Initial.INSTANCE))));
    }

    private static Authority checkpointAuthority(Checkpoint expected) {
        return new Authority(new Attestation(new Preconditions(true, true, true, true),
                new Head(new Witness(expected, null)), NoAttempt.INSTANCE), Set.of(), Map.of());
    }

    @Test
    public void failedPublicationLeavesPreviousCompletePlanAndRetryPublishesAllSlots() throws Exception {
        var first = bootstrap();
        var path = store.resolve("manifest");
        var before = Files.readAllBytes(path);
        var writer = authority(new VerifiedRestart(SEAL, props(CONNECTOR)), () -> {
            assertEquals(Files.readAllBytes(path), before);
            throw new IOException("simulated failure before rename");
        });
        assertThrows(IOException.class, () -> writer.publish(first.head(), NEXT, Set.of("c")));
        // A killed publisher may leave a staged file; recovery reads only the committed name.
        Files.writeString(store.resolve("pending-orphan.manifest"), "uncommitted");
        assertEquals(restarted().recover(Set.of()), first);
        var next = restarted().publish(first.head(), NEXT, Set.of("c"));
        assertEquals(next.configs().stream().map(c -> c.get("alpha.generation")).toList(), List.of("2", "2"));
        assertEquals(next.configs().get(1).get("assigned.shards"), "b,c");
        assertEquals(restarted().recover(Set.of("c")), next);
        assertThrows(IllegalArgumentException.class,
                () -> restarted().admit(1, props(first.configs().get(1)), Set.of("c")));
        restarted().admit(1, props(next.configs().get(1)), Set.of("c"));
    }

    @Test
    public void invalidOrCompetingProposalsCannotOverwriteHead() throws Exception {
        var first = bootstrap();
        var a = restarted();
        assertThrows(IllegalArgumentException.class,
                () -> a.publish(first.head(), manifest(2, List.of(), List.of("a", "b")), Set.of()));
        assertThrows(IllegalArgumentException.class,
                () -> a.publish(first.head(), manifest(3, List.of("a"), List.of("b")), Set.of()));
        assertThrows(IllegalArgumentException.class,
                () -> a.publish(first.head(), manifest(2, List.of("a", "c,d"), List.of("b")), Set.of("c,d")));
        assertEquals(a.recover(Set.of()), first);
        var ready = new CountDownLatch(2);
        var start = new CountDownLatch(1);
        var pool = Executors.newFixedThreadPool(2);
        try {
            var contenders = List.of(NEXT, manifest(2, List.of("a", "c"), List.of("b")));
            var results = contenders.stream().map(proposal -> pool.submit(() -> {
                ready.countDown();
                assertTrue(start.await(5, TimeUnit.SECONDS));
                try {
                    return restarted().publish(first.head(), proposal, Set.of("c"));
                } catch (LocalManifestAuthority.Conflict e) {
                    return null;
                }
            })).toList();
            assertTrue(ready.await(5, TimeUnit.SECONDS));
            start.countDown();
            var left = results.get(0).get(5, TimeUnit.SECONDS);
            var right = results.get(1).get(5, TimeUnit.SECONDS);
            assertTrue((left == null) != (right == null));
            assertEquals(restarted().recover(Set.of("c")), left == null ? right : left);
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    public void corruptionOrMissingHeadCannotBeHealedFromTaskConfigOrBootstrap() throws Exception {
        var first = bootstrap();
        var path = store.resolve("manifest");
        var bytes = Files.readAllBytes(path);
        bytes[bytes.length / 2] ^= 1;
        Files.write(path, bytes);
        assertThrows(IOException.class, () -> restarted().recover(Set.of()));
        assertThrows(IOException.class, () -> restarted().publish(first.head(), NEXT, Set.of("c")));
        Files.delete(path);
        assertThrows(IOException.class, () -> restarted().admit(0, props(first.configs().get(0)), Set.of()));
        assertThrows(IOException.class, this::bootstrap);
        assertFalse(Files.exists(path));
    }

    @Test
    public void restartRejectsDifferentSealedWorkerSettingsEvenWithSameProfileId() throws Exception {
        bootstrap();
        var worker = new java.util.HashMap<>(WORKER);
        worker.put("value.converter", "different");
        var drifted = SealedAlphaProfileValidator.seal(SEAL.pins(), props(worker), props(CONNECTOR));
        var authority = new LocalManifestAuthority(store, drifted,
                new FixedSlotAlphaBoundary.WorkerLaunch(props(worker), props(worker), "3.9.1", "cluster", DIGESTS),
                new VerifiedRestart(drifted, props(CONNECTOR)), props(CONNECTOR), () -> {});
        assertThrows(IOException.class, () -> authority.recover(Set.of()));
    }

    private LocalManifestAuthority.Publication bootstrap() throws IOException {
        return authority(new VerifiedFresh(SEAL), () -> {}).bootstrap(INITIAL, Set.of("a", "b"));
    }

    private LocalManifestAuthority restarted() {
        return authority(new VerifiedRestart(SEAL, props(CONNECTOR)), () -> {});
    }

    private LocalManifestAuthority authority(StartupEvidence startup, LocalManifestAuthority.BeforeRename hook) {
        return new LocalManifestAuthority(store, SEAL,
                new FixedSlotAlphaBoundary.WorkerLaunch(props(WORKER), props(WORKER), "3.9.1", "cluster", DIGESTS),
                startup, props(CONNECTOR), hook);
    }

    private static Manifest manifest(long generation, List<String> left, List<String> right) {
        return new Manifest(DEPLOYMENT, generation,
                List.of(new Slot("0", generation, left), new Slot("1", generation, right)));
    }

    private static List<Property> props(Map<String, String> settings) {
        return settings.entrySet().stream().map(e -> new Property(e.getKey(), e.getValue())).toList();
    }
}
