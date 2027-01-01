package io.github.himgang.ddbkfcon.connector;

import java.time.Instant;
import java.util.Map;

import io.github.himgang.ddbkfcon.coordination.CheckpointReconciler.Action;
import io.github.himgang.ddbkfcon.coordination.CheckpointReconciler.Checkpoint;
import io.github.himgang.ddbkfcon.coordination.CheckpointReconciler.Decision;
import io.github.himgang.ddbkfcon.coordination.CheckpointReconciler.Shard;
import io.github.himgang.ddbkfcon.coordination.CheckpointRecoveryAdapter;
import io.github.himgang.ddbkfcon.coordination.CheckpointRecoveryAdapter.Authority;
import io.github.himgang.ddbkfcon.coordination.CheckpointRecoveryAdapter.Reads;

/** Offline, point-in-time starting-position check. No source I/O, authority discovery, or release approval. */
public final class StartingPositionVerifier {
    private StartingPositionVerifier() { }

    public sealed interface StartPosition permits Baseline, Horizon, CreatedSince, Recovery { }

    /** Inclusive exact starting sequence. Evidence must cover disposition of all pre-boundary history.
     * A moving trim horizon, latest position, or timestamp is not an exact sequence boundary. */
    public record Baseline(String inclusiveSequence) implements StartPosition { }

    /** Oldest record DynamoDB retains when the shard is first read, for a shard the ledger planned that way.
     * It does not show that nothing was trimmed first; the retention evidence must cover that. */
    public enum Horizon implements StartPosition { INSTANCE }

    /** As {@link Horizon}, skipping the shard's leading changes from before this time. */
    public record CreatedSince(Instant time) implements StartPosition { }

    /** Exclusive resume after the exact reconciled progress checkpoint, not just a matching sequence. */
    public record Recovery(Checkpoint checkpoint) implements StartPosition { }

    /** The cut ID must uniquely identify the stable observation/fencing cut for this shard and must
     * not be reused for a new observation or assignment. The shard pins the exact stream incarnation. */
    public record Cut(Shard shard, String cutId, StartPosition position) { }

    /** Trust boundary: supply this bundle as independently established evidence, not assembled by
     * relabeling generic or stale evidence with the requested cut. Both retention and checkpoint
     * authority must cover this entire cut, including required ancestry; the retention deadline
     * must bound freshness of the full bundle. This verifier cannot establish provenance or truth. */
    public record BoundEvidence(Cut cut, RetentionAdmissionGate.VerifiedEvidence retention, Authority authority) { }

    /** Reads must be the stable observations from the requested cut. START or RESUME applies only
     * to its exact position at {@code now}; COMPLETE and ambiguous or expired inputs do not admit reads. */
    public static Action verify(Cut requested, Instant now, Reads targetReads, Map<Shard, Reads> parentReads,
                                BoundEvidence supplied) {
        var decision = decide(requested, now, targetReads, parentReads, supplied);
        if (decision == null) return Action.HALT;
        return switch (requested.position()) {
            case Baseline baseline -> text(baseline.inclusiveSequence()) && decision.action() == Action.START
                    ? Action.START : Action.HALT;
            case Horizon ignored -> decision.action() == Action.START ? Action.START : Action.HALT;
            case CreatedSince ignored -> decision.action() == Action.START ? Action.START : Action.HALT;
            case Recovery recovery -> decision.action() == Action.RESUME && decision.checkpoint().equals(recovery.checkpoint())
                    ? Action.RESUME : Action.HALT;
            case null -> Action.HALT;
        };
    }

    /** True only for the exact reconciled terminal checkpoint under the same evidence rules as
     * {@link #verify}. The shard needs no further reads; this never admits one. */
    public static boolean completed(Cut requested, Instant now, Reads targetReads, Map<Shard, Reads> parentReads,
                                    BoundEvidence supplied) {
        var decision = decide(requested, now, targetReads, parentReads, supplied);
        return decision != null && decision.action() == Action.COMPLETE
                && requested.position() instanceof Recovery recovery
                && decision.checkpoint().equals(recovery.checkpoint());
    }

    private static Decision decide(Cut requested, Instant now, Reads targetReads, Map<Shard, Reads> parentReads,
                                   BoundEvidence supplied) {
        if (requested == null || requested.shard() == null || !text(requested.shard().streamIncarnation())
                || !text(requested.shard().shardId()) || !text(requested.cutId()) || supplied == null
                || !requested.equals(supplied.cut()) || RetentionAdmissionGate.evaluate(
                        requested.shard().streamIncarnation(), now, supplied.retention())
                        != RetentionAdmissionGate.Decision.ADMIT) {
            return null;
        }
        return CheckpointRecoveryAdapter.recover(requested.shard(), targetReads, parentReads, supplied.authority());
    }

    private static boolean text(String value) {
        return value != null && !value.isBlank();
    }
}
