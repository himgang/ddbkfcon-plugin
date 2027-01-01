package io.github.himgang.ddbkfcon.connector;

import static org.testng.Assert.*;
import io.github.himgang.ddbkfcon.coordination.CheckpointReconciler.*;
import io.github.himgang.ddbkfcon.coordination.CheckpointRecoveryAdapter;
import io.github.himgang.ddbkfcon.coordination.CheckpointRecoveryAdapter.*;
import io.github.himgang.ddbkfcon.coordination.CheckpointWireCodec;
import io.github.himgang.ddbkfcon.coordination.FixedSlotOwnershipValidator.*;
import io.github.himgang.ddbkfcon.coordination.SealedAlphaProfileValidator;
import io.github.himgang.ddbkfcon.coordination.SealedAlphaProfileValidator.*;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.source.SourceRecord;
import org.testng.annotations.Test;

public class SyntheticLifecycleTest {
    static final String STREAM = "arn:aws:dynamodb:us-east-1:123456789012:table/test/stream/2026-01-01T00:00:00.000";
    static final String SHARD = "shardId-000000000000000000001";
    private static final String SEQUENCE = "000000000000000000007";
    private static final String NEXT = "000000000000000000008";
    private static final Map<String, String> WORKER = Map.of(
            "bootstrap.servers", "localhost:9092", "group.id", "group", "config.storage.topic", "cfg",
            "offset.storage.topic", "offsets", "status.storage.topic", "status", "key.converter", "key",
            "value.converter", "value", "header.converter", "header", "config.providers", "",
            "exactly.once.source.support", "enabled");
    private static final Map<String, String> CONNECTOR = Map.of(
            "name", "ddb", "connector.class", DdbSourceConnector.class.getName(), "tasks.max", "2",
            "transforms", "", "errors.tolerance", "none", "exactly.once.support", "required",
            "transaction.boundary", "poll", "stream.arn", STREAM, "topic", "data",
            "witness.topic", "witness");
    private static final Map<String, String> DIGESTS = Map.of("plugin", "a".repeat(64));
    private static final Profile SEAL = SealedAlphaProfileValidator.seal(
            new Pins("alpha-v1", "cluster", STREAM, 2, "data", "witness", DIGESTS),
            FixedSlotAlphaBoundary.properties(WORKER), FixedSlotAlphaBoundary.properties(CONNECTOR));
    private static final Deployment DEPLOYMENT = new Deployment("group", "ddb", "offsets", STREAM);
    private static final Manifest HEAD = new Manifest(DEPLOYMENT, 1,
            List.of(new Slot("0", 1, List.of(SHARD)), new Slot("1", 1, List.of())));
    private static final FixedSlotAlphaBoundary.Evidence EVIDENCE = new FixedSlotAlphaBoundary.Evidence(
            SEAL, new FixedSlotAlphaBoundary.WorkerLaunch(FixedSlotAlphaBoundary.properties(WORKER),
                    FixedSlotAlphaBoundary.properties(WORKER), "3.9.1", "cluster", DIGESTS),
            new VerifiedFresh(SEAL),
            HEAD, new PublishedHead(HEAD), Set.of(SHARD));
    private static final Map<String, String> TASK = FixedSlotAlphaBoundary.preview(2,
            FixedSlotAlphaBoundary.properties(CONNECTOR), EVIDENCE).get(0);
    private static final SourceRecord RECORD = new SourceRecord(Map.of(), Map.of(), "data", null, "record");
    private static final Instant NOW = Instant.parse("2000-01-01T00:00:00Z");

    static FixedSlotTask sdkTask(SdkFixedSlotReader reader, Clock clock,
            SyntheticFixedSlotRuntime.ExactEvidence evidence) {
        var task = new FixedSlotTask(SyntheticFixedSlotRuntime.withSdk(0, () -> EVIDENCE, evidence, clock, reader));
        task.start(TASK);
        return task;
    }

    static SyntheticFixedSlotRuntime.ExactReadCut exactCut(StartingPositionVerifier.Cut cut, Reads reads,
            StartingPositionVerifier.BoundEvidence evidence) {
        return new SyntheticFixedSlotRuntime.ExactReadCut(HEAD, Map.of(cut.shard(),
                new SyntheticFixedSlotRuntime.ExactShard(cut, reads, Map.of(), evidence)));
    }

    @Test
    public void sdkLifecycleRequiresBoundExactFreshEvidenceBeforeAnyRequest() {
        var shard = new Shard(STREAM, SHARD);
        var cut = new StartingPositionVerifier.Cut(shard, "fresh", new StartingPositionVerifier.Baseline(SEQUENCE));
        var authority = new Authority(new Attestation(new Preconditions(true, true, true, true),
                new Fresh(shard), NoAttempt.INSTANCE), Set.of(), Map.of());
        var reads = new Reads(NonValue.ABSENT, NonValue.ABSENT);
        var bound = new StartingPositionVerifier.BoundEvidence(cut, recovery().retention(), authority);
        var sdk = new SdkFixedSlotReaderTest.FakeSdk();
        var supplied = new AtomicReference<SyntheticFixedSlotRuntime.ExactReadCut>();
        var task = new FixedSlotTask(SyntheticFixedSlotRuntime.withSdk(0, () -> EVIDENCE, supplied::get,
                Clock.fixed(NOW, ZoneOffset.UTC), new SdkFixedSlotReader(sdk, "data", "witness")));
        task.start(TASK);
        assertThrows(ConnectException.class, task::poll);
        var other = new StartingPositionVerifier.Cut(shard, "fresh", new StartingPositionVerifier.Baseline(NEXT));
        for (var requested : List.of(other, cut)) {
            var evidence = new SyntheticFixedSlotRuntime.ExactShard(requested, reads, Map.of(),
                    requested.equals(cut) ? null : bound);
            supplied.set(new SyntheticFixedSlotRuntime.ExactReadCut(HEAD, Map.of(shard, evidence)));
            assertThrows(ConnectException.class, task::poll);
        }
        assertTrue(sdk.opens.isEmpty());
        assertTrue(sdk.reads.isEmpty());
        supplied.set(new SyntheticFixedSlotRuntime.ExactReadCut(HEAD, Map.of(shard,
                new SyntheticFixedSlotRuntime.ExactShard(cut, reads, Map.of(), bound))));
        sdk.pages.add(SdkFixedSlotReaderTest.page("next", SdkFixedSlotReaderTest.record(SEQUENCE)));
        assertEquals(task.poll().get(0).sourceOffset(),
                SdkFixedSlotReaderTest.offset(shard, SEQUENCE, "progress-" + SEQUENCE));
        assertSdkRequest(sdk, "AT_SEQUENCE_NUMBER");
    }

    @Test
    public void sdkLifecycleRequiresTheReconciledCheckpointNotJustItsSequence() {
        var shard = new Shard(STREAM, SHARD);
        var recovery = recovery();
        var observations = recovery.shards().get(shard);
        var expected = new Checkpoint(1, shard, new Sequence(SEQUENCE), "batch", 1, Kind.PROGRESS);
        var other = new Checkpoint(1, shard, new Sequence(SEQUENCE), "other-batch", 1, Kind.PROGRESS);
        var cut = new StartingPositionVerifier.Cut(shard, "resume", new StartingPositionVerifier.Recovery(expected));
        var mismatched = new StartingPositionVerifier.Cut(shard, "resume", new StartingPositionVerifier.Recovery(other));
        var sdk = new SdkFixedSlotReaderTest.FakeSdk();
        var supplied = new AtomicReference<SyntheticFixedSlotRuntime.ExactReadCut>();
        var task = new FixedSlotTask(SyntheticFixedSlotRuntime.withSdk(0, () -> EVIDENCE, supplied::get,
                Clock.fixed(NOW, ZoneOffset.UTC), new SdkFixedSlotReader(sdk, "data", "witness")));
        task.start(TASK);

        var bound = new StartingPositionVerifier.BoundEvidence(cut, recovery.retention(), observations.authority());
        var admitted = new SyntheticFixedSlotRuntime.ExactShard(cut, observations.reads(), Map.of(), bound);
        var staleHead = new Manifest(DEPLOYMENT, 2,
                List.of(new Slot("0", 2, List.of(SHARD)), new Slot("1", 2, List.of())));
        for (var rejected : List.of(
                new SyntheticFixedSlotRuntime.ExactReadCut(staleHead, Map.of(shard, admitted)),
                new SyntheticFixedSlotRuntime.ExactReadCut(HEAD, Map.of()),
                new SyntheticFixedSlotRuntime.ExactReadCut(HEAD, Map.of(shard,
                        new SyntheticFixedSlotRuntime.ExactShard(cut, observations.reads(), Map.of(), null))),
                new SyntheticFixedSlotRuntime.ExactReadCut(HEAD, Map.of(shard,
                        new SyntheticFixedSlotRuntime.ExactShard(mismatched, observations.reads(), Map.of(),
                                new StartingPositionVerifier.BoundEvidence(mismatched, recovery.retention(),
                                        observations.authority())))))) {
            supplied.set(rejected);
            assertThrows(ConnectException.class, task::poll);
        }
        assertTrue(sdk.opens.isEmpty());
        assertTrue(sdk.reads.isEmpty());

        supplied.set(new SyntheticFixedSlotRuntime.ExactReadCut(HEAD, Map.of(shard, admitted)));
        sdk.pages.add(SdkFixedSlotReaderTest.page("next", SdkFixedSlotReaderTest.record(NEXT)));
        assertEquals(task.poll().get(0).sourceOffset(),
                SdkFixedSlotReaderTest.offset(shard, NEXT, "progress-" + NEXT));
        assertSdkRequest(sdk, "AFTER_SEQUENCE_NUMBER");
    }

    private static void assertSdkRequest(SdkFixedSlotReaderTest.FakeSdk sdk, String mode) {
        assertEquals(sdk.opens.size(), 1);
        var request = sdk.opens.get(0);
        assertEquals(request.streamArn(), STREAM);
        assertEquals(request.shardId(), SHARD);
        assertEquals(request.sequenceNumber(), SEQUENCE);
        assertEquals(request.shardIteratorTypeAsString(), mode);
        assertEquals(sdk.reads, List.of("open-1"));
    }

    @Test
    public void invalidSecondShardPreventsSdkRequestsForTheEntireSlot() {
        String secondId = "shardId-000000000000000000002";
        var head = new Manifest(DEPLOYMENT, 1,
                List.of(new Slot("0", 1, List.of(SHARD, secondId)), new Slot("1", 1, List.of())));
        var deployment = new FixedSlotAlphaBoundary.Evidence(SEAL, EVIDENCE.worker(), EVIDENCE.startup(), head,
                new PublishedHead(head), Set.of(SHARD, secondId));
        var first = new Shard(STREAM, SHARD);
        var second = new Shard(STREAM, secondId);
        var start = new StartingPositionVerifier.Baseline(SEQUENCE);
        var firstCut = new StartingPositionVerifier.Cut(first, "first-cut", start);
        var secondCut = new StartingPositionVerifier.Cut(second, "second-cut", start);
        var absent = new Reads(NonValue.ABSENT, NonValue.ABSENT);
        var firstBound = new StartingPositionVerifier.BoundEvidence(firstCut, recovery().retention(),
                new Authority(new Attestation(new Preconditions(true, true, true, true), new Fresh(first),
                        NoAttempt.INSTANCE), Set.of(), Map.of()));
        var cut = new SyntheticFixedSlotRuntime.ExactReadCut(head, Map.of(
                first, new SyntheticFixedSlotRuntime.ExactShard(firstCut, absent, Map.of(), firstBound),
                second, new SyntheticFixedSlotRuntime.ExactShard(secondCut, absent, Map.of(), firstBound)));
        var sdk = new SdkFixedSlotReaderTest.FakeSdk();
        var task = new FixedSlotTask(SyntheticFixedSlotRuntime.withSdk(0, () -> deployment, () -> cut,
                Clock.fixed(NOW, ZoneOffset.UTC), new SdkFixedSlotReader(sdk, "data", "witness")));
        task.start(FixedSlotAlphaBoundary.publishedConfigs(2, FixedSlotAlphaBoundary.properties(CONNECTOR),
                deployment).get(0));
        assertTrue(expectThrows(ConnectException.class, task::poll).getMessage().contains(secondId));
        assertTrue(sdk.opens.isEmpty());
        assertTrue(sdk.reads.isEmpty());
    }

    @Test
    public void finishedShardDoesNotStopItsSiblingInTheSameSlot() {
        String secondId = "shardId-000000000000000000002";
        var head = new Manifest(DEPLOYMENT, 1,
                List.of(new Slot("0", 1, List.of(SHARD, secondId)), new Slot("1", 1, List.of())));
        var deployment = new FixedSlotAlphaBoundary.Evidence(SEAL, EVIDENCE.worker(), EVIDENCE.startup(), head,
                new PublishedHead(head), Set.of(SHARD, secondId));
        var checks = new Preconditions(true, true, true, true);
        var first = new Shard(STREAM, SHARD);
        var second = new Shard(STREAM, secondId);
        var end = new Checkpoint(1, first, new Sequence(SEQUENCE), "end", 1, Kind.SHARD_END);
        var wire = CheckpointRecoveryAdapter.toWire(end);
        var endReads = new Reads(CheckpointRecoveryAdapter.present(CheckpointWireCodec.encodeCheckpoint(wire)),
                CheckpointRecoveryAdapter.present(CheckpointWireCodec.encodeWitness(
                        new CheckpointWireCodec.Witness(wire, CheckpointWireCodec.Initial.INSTANCE))));
        var endCut = new StartingPositionVerifier.Cut(first, "end", new StartingPositionVerifier.Recovery(end));
        var freshCut = new StartingPositionVerifier.Cut(second, "fresh", new StartingPositionVerifier.Baseline(SEQUENCE));
        var cut = new SyntheticFixedSlotRuntime.ExactReadCut(head, Map.of(
                first, new SyntheticFixedSlotRuntime.ExactShard(endCut, endReads, Map.of(),
                        new StartingPositionVerifier.BoundEvidence(endCut, recovery().retention(), new Authority(
                                new Attestation(checks, new Head(new Witness(end, null)), NoAttempt.INSTANCE),
                                Set.of(), Map.of()))),
                second, new SyntheticFixedSlotRuntime.ExactShard(freshCut, new Reads(NonValue.ABSENT, NonValue.ABSENT),
                        Map.of(), new StartingPositionVerifier.BoundEvidence(freshCut, recovery().retention(),
                                new Authority(new Attestation(checks, new Fresh(second), NoAttempt.INSTANCE),
                                        Set.of(), Map.of())))));
        var sdk = new SdkFixedSlotReaderTest.FakeSdk();
        sdk.pages.add(SdkFixedSlotReaderTest.page("next", SdkFixedSlotReaderTest.record(SEQUENCE)));
        var task = new FixedSlotTask(SyntheticFixedSlotRuntime.withSdk(0, () -> deployment, () -> cut,
                Clock.fixed(NOW, ZoneOffset.UTC), new SdkFixedSlotReader(sdk, "data", "witness")));
        task.start(FixedSlotAlphaBoundary.publishedConfigs(2, FixedSlotAlphaBoundary.properties(CONNECTOR),
                deployment).get(0));
        assertEquals(task.poll().size(), 2);
        assertEquals(sdk.opens.stream().map(request -> request.shardId()).toList(), List.of(secondId));
    }

    @Test
    public void unpublishedNextGenerationCanBePreviewedButNotAdmitted() {
        var manifest = new Manifest(DEPLOYMENT, 2,
                List.of(new Slot("0", 2, List.of(SHARD)), new Slot("1", 2, List.of())));
        var proposal = new FixedSlotAlphaBoundary.Evidence(SEAL, EVIDENCE.worker(), EVIDENCE.startup(),
                manifest, new Continuation(EVIDENCE.manifest(), 2), Set.of(SHARD));
        var config = FixedSlotAlphaBoundary.preview(2, FixedSlotAlphaBoundary.properties(CONNECTOR), proposal)
                .get(0);
        var connector = new FixedSlotConnector(() -> proposal);
        var task = task(() -> proposal, SyntheticLifecycleTest::recovery, ignored -> List.of(RECORD));
        assertThrows(ConnectException.class, () -> connector.start(CONNECTOR));
        assertThrows(ConnectException.class, () -> task.start(config));
        var current = new AtomicReference<>(EVIDENCE);
        var running = new FixedSlotConnector(current::get);
        running.start(CONNECTOR);
        current.set(proposal);
        assertThrows(ConnectException.class, () -> running.taskConfigs(2));
    }

    @Test
    public void rejectsRecoveryFromDifferentManifestWithSameAssignedShards() {
        var next = new Manifest(DEPLOYMENT, 2,
                List.of(new Slot("0", 2, List.of(SHARD)), new Slot("1", 2, List.of("b"))));
        var published = new FixedSlotAlphaBoundary.Evidence(SEAL, EVIDENCE.worker(), EVIDENCE.startup(),
                next, new PublishedHead(next), Set.of(SHARD, "b"));
        var cut = recovery();
        var other = new Manifest(DEPLOYMENT, 2,
                List.of(new Slot("0", 2, List.of(SHARD)), new Slot("1", 2, List.of())));
        var selectedHead = new AtomicReference<>(HEAD);
        var task = task(() -> published, () -> new SyntheticFixedSlotRuntime.ReadCut(
                selectedHead.get(), cut.retention(), cut.shards()), ignored -> {
            if (selectedHead.get().equals(next)) return List.of(RECORD);
            fail("reader called with a stale recovery cut");
            return List.of();
        });
        task.start(FixedSlotAlphaBoundary.publishedConfigs(2, FixedSlotAlphaBoundary.properties(CONNECTOR),
                published).get(0));
        for (var mismatch : List.of(HEAD, other)) {
            selectedHead.set(mismatch);
            var error = expectThrows(ConnectException.class, task::poll);
            assertTrue(error.getMessage().contains("manifest"), error.getMessage());
        }
        selectedHead.set(next);
        assertEquals(task.poll(), List.of(RECORD), "a historical checkpoint may resume under a matching cut");
    }

    @Test
    public void rechecksRetentionExpiryAcrossPollsEvenWhenTheCutIsUnchanged() {
        var cut = recovery();
        var time = new AtomicReference<>(NOW);
        var clock = new Clock() {
            @Override public ZoneId getZone() { return ZoneOffset.UTC; }
            @Override public Clock withZone(ZoneId zone) { return Clock.fixed(instant(), zone); }
            @Override public Instant instant() { return time.get(); }
        };
        var read = new AtomicBoolean();
        var task = new FixedSlotTask(new SyntheticFixedSlotRuntime(0, () -> EVIDENCE, () -> cut, clock,
                ignored -> {
                    assertFalse(read.getAndSet(true), "reader called after retention expired");
                    return List.of(RECORD);
                }));
        task.start(TASK);
        assertEquals(task.poll(), List.of(RECORD));
        time.set(cut.retention().validUntil());
        var error = expectThrows(ConnectException.class, task::poll);
        assertTrue(error.getMessage().contains("retention"), error.getMessage());
    }

    @Test
    public void stopInvalidatesPendingConnectorStart() throws Exception {
        var gate = new Gate();
        var connector = new FixedSlotConnector(() -> gate.pause(EVIDENCE));
        rejectAcross(gate, () -> { connector.start(CONNECTOR); return null; }, connector::stop);
        assertThrows(ConnectException.class, () -> connector.taskConfigs(2));
    }

    @Test
    public void supersededTaskStartCannotReplaceNewerIncarnation() throws Exception {
        var gate = new Gate();
        var task = task(() -> gate.pause(EVIDENCE), SyntheticLifecycleTest::recovery, ignored -> List.of(RECORD));
        rejectAcross(gate, () -> { task.start(TASK); return null; }, () -> task.start(TASK));
        assertEquals(task.poll(), List.of(RECORD));
    }

    @Test
    public void taskConfigsRejectsResultAfterIdenticalRestart() throws Exception {
        var gate = new Gate();
        var connector = new FixedSlotConnector(() -> gate.pause(EVIDENCE));
        connector.start(CONNECTOR);
        rejectAcross(gate, () -> connector.taskConfigs(2), () -> {
            connector.stop();
            connector.start(CONNECTOR);
        });
        assertEquals(connector.taskConfigs(2).get(0), TASK);
    }

    @Test
    public void identicalRestartWhileRecoveringPreventsReaderEntry() throws Exception {
        var gate = new Gate();
        var readerCalled = new AtomicBoolean();
        var task = task(() -> EVIDENCE, () -> gate.pause(recovery()), ignored -> {
            readerCalled.set(true);
            return List.of(RECORD);
        });
        task.start(TASK);
        rejectAcross(gate, task::poll, () -> {
            task.stop();
            task.start(TASK);
        });
        assertFalse(readerCalled.get());
        assertEquals(task.poll(), List.of(RECORD));
    }

    @Test
    public void stopDoesNotWaitForAdmittedReaderAndLateRecordsAreRejected() throws Exception {
        var gate = new Gate();
        var task = task(() -> EVIDENCE, SyntheticLifecycleTest::recovery, ignored -> gate.pause(List.of(RECORD)));
        task.start(TASK);
        rejectAcross(gate, task::poll, task::stop);
        assertThrows(ConnectException.class, task::poll);
    }

    private static FixedSlotTask task(SyntheticFixedSlotRuntime.DeploymentEvidence evidence,
            SyntheticFixedSlotRuntime.RecoveryEvidence recovery, SyntheticFixedSlotRuntime.SyntheticSource source) {
        return new FixedSlotTask(new SyntheticFixedSlotRuntime(0, evidence, recovery,
                Clock.fixed(NOW, ZoneOffset.UTC), source));
    }

    private static SyntheticFixedSlotRuntime.ReadCut recovery() {
        var shard = new Shard(STREAM, SHARD);
        var checkpoint = new Checkpoint(1, shard, new Sequence(SEQUENCE), "batch", 1, Kind.PROGRESS);
        var wire = new CheckpointWireCodec.Checkpoint(1, new CheckpointWireCodec.Shard(STREAM, SHARD),
                new CheckpointWireCodec.Sequence(SEQUENCE), "batch", 1, CheckpointWireCodec.Kind.PROGRESS);
        var reads = new Reads(CheckpointRecoveryAdapter.present(CheckpointWireCodec.encodeCheckpoint(wire)),
                CheckpointRecoveryAdapter.present(CheckpointWireCodec.encodeWitness(
                        new CheckpointWireCodec.Witness(wire, CheckpointWireCodec.Initial.INSTANCE))));
        var authority = new Authority(new Attestation(new Preconditions(true, true, true, true),
                new Head(new Witness(checkpoint, null)), NoAttempt.INSTANCE), Set.of(), Map.of());
        var retention = new RetentionAdmissionGate.VerifiedEvidence(STREAM, NOW, NOW.plusSeconds(60),
                Duration.ofMinutes(7), new RetentionAdmissionGate.StopEnvelope(Duration.ofMinutes(10),
                Duration.ofMinutes(8), Duration.ofMinutes(2)), EnumSet.allOf(RetentionAdmissionGate.VerifiedCheck.class));
        return new SyntheticFixedSlotRuntime.ReadCut(HEAD, retention,
                Map.of(shard, new SyntheticFixedSlotRuntime.Recovery(reads, Map.of(), authority)));
    }

    private static void rejectAcross(Gate gate, Callable<?> stale, Runnable transition) throws Exception {
        var threads = Executors.newCachedThreadPool();
        try {
            gate.armed.set(true);
            var old = threads.submit(stale);
            try {
                await(gate.entered);
                // The transition must finish with the old callback still blocked.
                threads.submit(transition).get(5, TimeUnit.SECONDS);
            } finally {
                gate.release.countDown();
            }
            var failure = expectThrows(ExecutionException.class, () -> old.get(5, TimeUnit.SECONDS));
            assertTrue(failure.getCause() instanceof ConnectException, String.valueOf(failure.getCause()));
        } finally {
            threads.shutdownNow();
        }
    }

    private static final class Gate {
        private final AtomicBoolean armed = new AtomicBoolean();
        private final CountDownLatch entered = new CountDownLatch(1);
        private final CountDownLatch release = new CountDownLatch(1);

        private <T> T pause(T value) {
            if (armed.compareAndSet(true, false)) {
                entered.countDown();
                await(release);
            }
            return value;
        }
    }

    private static void await(CountDownLatch latch) {
        try {
            assertTrue(latch.await(10, TimeUnit.SECONDS), "lifecycle latch timed out");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
    }
}
