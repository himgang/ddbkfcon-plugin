package io.github.himgang.ddbkfcon.coordination;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/** Offline decision logic only. Callers must supply truthful, independently verified attestations
 * and immutable inputs from the same recovery cut. This class establishes neither producer fencing,
 * Kafka visibility/atomicity, source exhaustion, nor retention continuity. */
public final class CheckpointReconciler {
    private CheckpointReconciler() {}

    public record Shard(String streamIncarnation, String shardId) {}

    /** All four attestations must cover this shard and this recovery cut. For a parent,
     * the fence attests stability of its observed checkpoint, not permission for this slot to read it.
     * Bounded visibility attests independent read barriers for both stores within the deadline;
     * identical values, successful reads, and a worker callback do not establish it. */
    public record Preconditions(boolean currentAssignmentAndFenced, boolean boundedVisibility,
                                boolean completeLineage, boolean retainedHistory) {}

    public enum State { ABSENT, PRESENT, TOMBSTONE, INVALID, UNAVAILABLE }

    /** Read-committed current head candidates (not historical witnesses behind a verified head)
     * and the effective durable Connect offset for the exact partition. Do not collapse a known
     * tombstone, unavailable read, malformed value, or competing head to absence. */
    public record Observations(State witnessState, List<Witness> witnesses,
                               State offsetState, Checkpoint offset) {
        public Observations {
            // Preserve absent/malformed inputs so reconciliation can reject them.
            if (witnesses != null) witnesses = Collections.unmodifiableList(new ArrayList<>(witnesses));
        }
    }

    public enum Kind { PROGRESS, SHARD_END }
    public sealed interface Position permits Sequence, EmptyPrefix {}
    public record Sequence(String exact) implements Position {}
    public enum EmptyPrefix implements Position { INSTANCE }
    public record Checkpoint(int version, Shard shard, Position position, String batchId,
                             long assignmentGeneration, Kind kind) {}
    public record Witness(Checkpoint checkpoint, Checkpoint predecessor) {}

    public sealed interface Anchor permits Fresh, Head {}

    /** Independently initialized shard with no previous commit and a verified initial boundary. */
    public record Fresh(Shard shard) implements Anchor {}

    /** Independently authorized latest head and exact predecessor link. Attests a contiguous handled
     * prefix, including all required output and the witness and offset in the same committed transaction;
     * a terminal head also attests confirmed exhaustion. Never derive it from just the two observations
     * being reconciled: a stale anchor or matching pair does not prove any of these properties. */
    public record Head(Witness latest) implements Anchor {}

    public sealed interface Pending permits NoAttempt, Attempt {}
    public enum NoAttempt implements Pending { INSTANCE }
    public enum Outcome { UNRESOLVED, COMMITTED, CANNOT_COMMIT }

    /** Independent disposition of the one attempted extension. CANNOT_COMMIT means even a late
     * commit is excluded. It does not excuse an offset-only advance made by Connect. */
    public record Attempt(Anchor prior, Witness candidate, Outcome outcome) implements Pending {}

    public record Evidence(Preconditions checks, Observations observations, Anchor anchor, Pending pending) {}

    public enum Action { HALT, START, RESUME, COMPLETE }
    public record Decision(Action action, Checkpoint checkpoint) {}
    private static final Decision HALT = new Decision(Action.HALT, null);

    /** Required parents come from independently complete lineage, not from whichever parents were
     * observed. Parent attestations cover their own lineage and checkpoint history. COMPLETE is
     * terminal evidence, not permission to issue a source read. This function performs no I/O. */
    public static Decision reconcile(Shard shard, Evidence evidence, Set<Shard> requiredParents,
                                     Map<Shard, Evidence> parentEvidence) {
        var decision = checkpointDecision(shard, evidence);
        if (decision.action() == Action.HALT || requiredParents == null || parentEvidence == null
                || !requiredParents.equals(parentEvidence.keySet())) return HALT;
        for (var parent : requiredParents) {
            if (!valid(parent) || parent.equals(shard) || !shard.streamIncarnation().equals(parent.streamIncarnation())
                    || checkpointDecision(parent, parentEvidence.get(parent)).action() != Action.COMPLETE) return HALT;
        }
        return decision;
    }

    private static Decision checkpointDecision(Shard shard, Evidence evidence) {
        if (!valid(shard) || evidence == null || evidence.checks() == null) return HALT;
        var checks = evidence.checks();
        var reads = evidence.observations();
        var anchor = evidence.anchor();
        if (!checks.currentAssignmentAndFenced()
                || !checks.boundedVisibility() || !checks.completeLineage() || !checks.retainedHistory()
                || reads == null || reads.witnesses() == null || !resolved(shard, anchor, evidence.pending())) {
            return HALT;
        }
        if (anchor instanceof Fresh fresh && shard.equals(fresh.shard())
                && reads.witnessState() == State.ABSENT && reads.witnesses().isEmpty()
                && reads.offsetState() == State.ABSENT && reads.offset() == null) {
            return new Decision(Action.START, null);
        }
        if (anchor instanceof Head head && valid(shard, head.latest())
                && reads.witnessState() == State.PRESENT && reads.witnesses().size() == 1
                && head.latest().equals(reads.witnesses().getFirst()) && reads.offsetState() == State.PRESENT
                && head.latest().checkpoint().equals(reads.offset())) {
            var checkpoint = head.latest().checkpoint();
            return new Decision(checkpoint.kind() == Kind.SHARD_END ? Action.COMPLETE : Action.RESUME, checkpoint);
        }
        return HALT;
    }

    private static boolean resolved(Shard shard, Anchor anchor, Pending pending) {
        if (pending == NoAttempt.INSTANCE) return true;
        if (!(pending instanceof Attempt attempt) || attempt.outcome() == null
                || attempt.outcome() == Outcome.UNRESOLVED || !valid(shard, attempt.candidate())) return false;

        if (attempt.prior() instanceof Fresh fresh) {
            if (!shard.equals(fresh.shard()) || attempt.candidate().predecessor() != null) return false;
        } else if (attempt.prior() instanceof Head head && valid(shard, head.latest())) {
            if (!Objects.equals(head.latest().checkpoint(), attempt.candidate().predecessor())) return false;
        } else {
            return false;
        }
        return Objects.equals(anchor, attempt.outcome() == Outcome.COMMITTED
                ? new Head(attempt.candidate()) : attempt.prior());
    }

    private static boolean valid(Shard shard, Witness witness) {
        if (witness == null || !valid(shard, witness.checkpoint())) return false;
        var checkpoint = witness.checkpoint();
        var previous = witness.predecessor();
        // Positions are opaque. This is structural validation, not a source-order check.
        // The independent Head attestation must establish forward progress or a valid terminal transition.
        return previous == null || (valid(shard, previous) && previous.kind() == Kind.PROGRESS
                && checkpoint.position() != EmptyPrefix.INSTANCE && !checkpoint.batchId().equals(previous.batchId())
                && checkpoint.assignmentGeneration() >= previous.assignmentGeneration()
                && (checkpoint.kind() == Kind.SHARD_END || !checkpoint.position().equals(previous.position())));
    }

    private static boolean valid(Shard shard, Checkpoint checkpoint) {
        return checkpoint != null && checkpoint.version() == 1 && shard.equals(checkpoint.shard())
                && checkpoint.assignmentGeneration() >= 0 && text(checkpoint.batchId()) && checkpoint.kind() != null
                && ((checkpoint.position() instanceof Sequence sequence && text(sequence.exact()))
                    || (checkpoint.kind() == Kind.SHARD_END && checkpoint.position() == EmptyPrefix.INSTANCE));
    }

    private static boolean valid(Shard shard) {
        return shard != null && text(shard.streamIncarnation()) && text(shard.shardId());
    }

    private static boolean text(String value) {
        return value != null && value.codePoints().anyMatch(c -> !Character.isWhitespace(c)
                && !Character.isSpaceChar(c)) && StandardCharsets.UTF_8.newEncoder().canEncode(value);
    }
}
