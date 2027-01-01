package io.github.himgang.ddbkfcon.connector;

import java.time.Duration;
import java.time.Instant;
import java.util.EnumSet;
import java.util.Map;
import java.util.Set;

import io.github.himgang.ddbkfcon.coordination.CheckpointWireCodec;
import org.testng.annotations.Test;

import static io.github.himgang.ddbkfcon.connector.RetentionAdmissionGate.*;
import static io.github.himgang.ddbkfcon.connector.StartingPositionVerifier.*;
import static io.github.himgang.ddbkfcon.coordination.CheckpointReconciler.*;
import static io.github.himgang.ddbkfcon.coordination.CheckpointRecoveryAdapter.*;
import static org.testng.Assert.assertEquals;

public class StartingPositionVerifierTest {
    private static final Shard SHARD = new Shard("stream-incarnation", "shard-1");
    private static final Cut BASELINE = new Cut(SHARD, "cut-1", new Baseline("000123"));
    private static final Instant NOW = Instant.parse("2026-01-01T00:00:00Z");
    private static final Preconditions CHECKS = new Preconditions(true, true, true, true);
    private static final Authority FRESH = authority(new Fresh(SHARD));
    private static final Reads ABSENT = new Reads(NonValue.ABSENT, NonValue.ABSENT);

    @Test
    public void startsOnlyAtTheIndependentlyApprovedBaseline() {
        var supplied = new BoundEvidence(BASELINE, retention(NOW.plusSeconds(60)), FRESH);
        assertEquals(Action.START, verify(BASELINE, NOW, ABSENT, Map.of(), supplied));
        assertEquals(Action.HALT, verify(new Cut(SHARD, "cut-1", new Baseline("123")), NOW,
                ABSENT, Map.of(), supplied));
    }

    @Test
    public void horizonStartsOnlyAFreshShardAndIsNotInterchangeableWithABaseline() {
        var horizon = new Cut(SHARD, "cut-1", StartingPositionVerifier.Horizon.INSTANCE);
        var supplied = new BoundEvidence(horizon, retention(NOW.plusSeconds(60)), FRESH);
        assertEquals(verify(horizon, NOW, ABSENT, Map.of(), supplied), Action.START);
        assertEquals(verify(BASELINE, NOW, ABSENT, Map.of(), supplied), Action.HALT);
        assertEquals(verify(horizon, NOW, new Reads(NonValue.ABSENT, NonValue.UNAVAILABLE), Map.of(), supplied),
                Action.HALT);
        assertEquals(verify(horizon, NOW.plusSeconds(61), ABSENT, Map.of(), supplied), Action.HALT);
    }

    @Test
    public void evidenceCannotBeReplayedAcrossCutShardOrIncarnation() {
        var supplied = new BoundEvidence(BASELINE, retention(NOW.plusSeconds(60)), FRESH);
        for (var other : new Cut[]{new Cut(SHARD, "cut-2", BASELINE.position()),
                new Cut(new Shard(SHARD.streamIncarnation(), "shard-2"), "cut-1", BASELINE.position()),
                new Cut(new Shard("recreated-stream", SHARD.shardId()), "cut-1", BASELINE.position())}) {
            assertEquals(verify(other, NOW, ABSENT, Map.of(), supplied), Action.HALT);
        }
    }

    @Test
    public void missingExpiredAndFutureEvidenceWithholdAdmission() {
        var deadline = NOW.plusSeconds(60);
        var supplied = new BoundEvidence(BASELINE, retention(deadline), FRESH);
        assertEquals(verify(BASELINE, NOW, ABSENT, Map.of(), null), Action.HALT);
        assertEquals(verify(BASELINE, NOW, ABSENT, Map.of(), new BoundEvidence(BASELINE, null, FRESH)), Action.HALT);
        assertEquals(verify(BASELINE, NOW, ABSENT, Map.of(), new BoundEvidence(BASELINE, retention(deadline), null)),
                Action.HALT);
        assertEquals(verify(BASELINE, NOW.minusNanos(1), ABSENT, Map.of(), supplied), Action.HALT);
        assertEquals(verify(BASELINE, deadline.minusNanos(1), ABSENT, Map.of(), supplied), Action.START);
        assertEquals(verify(BASELINE, deadline, ABSENT, Map.of(), supplied), Action.HALT);
    }

    @Test
    public void stopThresholdOverridesAnUnexpiredBundle() {
        var stop = NOW.plus(Duration.ofHours(19));
        var supplied = new BoundEvidence(BASELINE, retention(stop.plusSeconds(60)), FRESH);
        assertEquals(verify(BASELINE, stop.minusNanos(1), ABSENT, Map.of(), supplied), Action.START);
        assertEquals(verify(BASELINE, stop, ABSENT, Map.of(), supplied), Action.HALT);
    }

    @Test
    public void freshEvidenceCannotTurnTombstoneIntoAnInitialStart() {
        var supplied = new BoundEvidence(BASELINE, retention(NOW.plusSeconds(60)), FRESH);
        assertEquals(verify(BASELINE, NOW, new Reads(NonValue.TOMBSTONE, NonValue.ABSENT), Map.of(), supplied),
                Action.HALT);
    }

    @Test
    public void recoveryRequiresTheExactReconciledCheckpoint() {
        var checkpoint = new Checkpoint(1, SHARD, new Sequence("000123"), "batch-1", 2, Kind.PROGRESS);
        var reads = reads(checkpoint);
        var recovery = new Cut(SHARD, "cut-2", new Recovery(checkpoint));
        var head = authority(new Head(new Witness(checkpoint, null)));
        var retention = retention(NOW.plusSeconds(60));
        var supplied = new BoundEvidence(recovery, retention, head);
        assertEquals(verify(recovery, NOW, reads, Map.of(), supplied), Action.RESUME);
        assertEquals(verify(recovery, NOW, ABSENT, Map.of(), supplied), Action.HALT);
        assertEquals(verify(recovery, NOW.plusSeconds(60), reads, Map.of(), supplied), Action.HALT);

        var wrongBatch = new Checkpoint(1, SHARD, checkpoint.position(), "batch-2", 2, Kind.PROGRESS);
        var wrong = new Cut(SHARD, "cut-2", new Recovery(wrongBatch));
        assertEquals(verify(wrong, NOW, reads, Map.of(), new BoundEvidence(wrong, retention, head)), Action.HALT);
    }

    @Test
    public void aVerifiedTerminalCheckpointDoesNotAdmitSourceReads() {
        var end = new Checkpoint(1, SHARD, new Sequence("000123"), "batch-end", 2, Kind.SHARD_END);
        var cut = new Cut(SHARD, "cut-3", new Recovery(end));
        var head = authority(new Head(new Witness(end, null)));
        var reads = reads(end);
        assertEquals(recover(SHARD, reads, Map.of(), head).action(), Action.COMPLETE);
        assertEquals(verify(cut, NOW, reads, Map.of(), new BoundEvidence(cut, retention(NOW.plusSeconds(60)), head)),
                Action.HALT);
    }

    private static Reads reads(Checkpoint checkpoint) {
        var wire = new CheckpointWireCodec.Checkpoint(checkpoint.version(),
                new CheckpointWireCodec.Shard(SHARD.streamIncarnation(), SHARD.shardId()),
                new CheckpointWireCodec.Sequence(((Sequence) checkpoint.position()).exact()), checkpoint.batchId(),
                checkpoint.assignmentGeneration(), CheckpointWireCodec.Kind.valueOf(checkpoint.kind().name()));
        return new Reads(present(CheckpointWireCodec.encodeCheckpoint(wire)), present(CheckpointWireCodec.encodeWitness(
                new CheckpointWireCodec.Witness(wire, CheckpointWireCodec.Initial.INSTANCE))));
    }

    private static Authority authority(Anchor anchor) {
        return new Authority(new Attestation(CHECKS, anchor, NoAttempt.INSTANCE), Set.of(), Map.of());
    }

    private static VerifiedEvidence retention(Instant validUntil) {
        return new VerifiedEvidence(SHARD.streamIncarnation(), NOW, validUntil, Duration.ofHours(1),
                new StopEnvelope(Duration.ofHours(24), Duration.ofHours(20), Duration.ofHours(4)),
                EnumSet.allOf(VerifiedCheck.class));
    }
}
