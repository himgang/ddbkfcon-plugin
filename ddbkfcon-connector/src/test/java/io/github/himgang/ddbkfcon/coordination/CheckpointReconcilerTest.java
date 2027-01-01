package io.github.himgang.ddbkfcon.coordination;

import org.testng.annotations.Test;

import java.util.List;
import java.util.Map;
import java.util.Set;

import static io.github.himgang.ddbkfcon.coordination.CheckpointReconciler.*;
import static org.testng.Assert.assertEquals;

public class CheckpointReconcilerTest {
    private static final Shard ROOT = new Shard("stream:incarnation", "root");
    private static final Preconditions READY = new Preconditions(true, true, true, true);
    private static final Observations ABSENT = new Observations(State.ABSENT, List.of(), State.ABSENT, null);

    @Test
    public void boundedDualAbsenceStillRequiresIndependentFreshness() {
        assertEquals(reconcile(ROOT, READY, ABSENT, null).action(), Action.HALT);
        assertEquals(reconcile(ROOT, READY, ABSENT, new Fresh(ROOT)).action(), Action.START);
    }

    @Test
    public void resumesOnlyExactIndependentlyAuthorizedHead() {
        var old = checkpoint("01", "a", 1);
        var current = checkpoint("02", "b", 2);
        var witness = new Witness(current, old);
        var anchor = new Head(witness);
        assertEquals(reconcile(ROOT, READY, pair(witness), anchor), new Decision(Action.RESUME, current));
        assertEquals(reconcile(ROOT, READY, pair(new Witness(old, null)), anchor).action(), Action.HALT);
        assertEquals(reconcile(ROOT, READY, pair(new Witness(current, null)), anchor).action(), Action.HALT);
        assertEquals(reconcile(ROOT, READY, pair(witness), null).action(), Action.HALT);
        assertEquals(reconcile(ROOT, READY, ABSENT, anchor).action(), Action.HALT);
    }

    @Test
    public void rejectsOneSidedEvidenceExtraWitnessesAndTombstones() {
        var position = checkpoint("01", "a", 1);
        var witness = new Witness(position, null);
        var anchor = new Head(witness);
        for (var reads : List.of(
                new Observations(State.ABSENT, List.of(), State.PRESENT, position),
                new Observations(State.PRESENT, List.of(witness), State.ABSENT, null),
                new Observations(State.PRESENT, List.of(witness, witness), State.PRESENT, position),
                new Observations(State.TOMBSTONE, List.of(), State.ABSENT, null),
                new Observations(State.ABSENT, List.of(), State.TOMBSTONE, null),
                new Observations(State.INVALID, List.of(), State.PRESENT, position),
                new Observations(State.UNAVAILABLE, List.of(), State.PRESENT, position),
                new Observations(State.PRESENT, List.of(witness), State.INVALID, null),
                new Observations(State.PRESENT, List.of(witness), State.UNAVAILABLE, null),
                new Observations(State.PRESENT, List.of(witness), State.PRESENT, checkpoint("1", "a", 1)))) {
            assertEquals(reconcile(ROOT, READY, reads, anchor).action(), Action.HALT);
            assertEquals(reconcile(ROOT, READY, reads, new Fresh(ROOT)).action(), Action.HALT);
        }
    }

    private static Checkpoint checkpoint(String sequence, String batch, long generation) {
        return new Checkpoint(1, ROOT, new Sequence(sequence), batch, generation, Kind.PROGRESS);
    }

    private static Observations pair(Witness witness) {
        return new Observations(State.PRESENT, List.of(witness), State.PRESENT, witness.checkpoint());
    }

    @Test
    public void ambiguousAttemptMustResolveAgainstItsExactPriorOrCommittedHead() {
        var prior = new Witness(checkpoint("01", "before", 1), null);
        var next = new Witness(checkpoint("02", "attempt", 1), prior.checkpoint());
        var before = new Head(prior);
        var after = new Head(next);
        for (var outcome : Outcome.values()) {
            var attempt = new Attempt(before, next, outcome);
            assertEquals(decide(ROOT, before, pair(prior), attempt, Set.of(), Map.of()).action(),
                    outcome == Outcome.CANNOT_COMMIT ? Action.RESUME : Action.HALT);
            assertEquals(decide(ROOT, after, pair(next), attempt, Set.of(), Map.of()).action(),
                    outcome == Outcome.COMMITTED ? Action.RESUME : Action.HALT);
        }
        var unrelated = new Witness(next.checkpoint(), null);
        assertEquals(decide(ROOT, new Head(unrelated), pair(unrelated),
                new Attempt(before, unrelated, Outcome.COMMITTED), Set.of(), Map.of()).action(), Action.HALT);
    }

    @Test
    public void excludedLateCommitStillDoesNotAuthorizeOffsetOnlyAdvance() {
        var prior = new Witness(checkpoint("01", "before", 1), null);
        var next = new Witness(checkpoint("02", "aborted", 1), prior.checkpoint());
        var before = new Head(prior);
        var split = new Observations(State.PRESENT, List.of(prior), State.PRESENT, next.checkpoint());
        assertEquals(decide(ROOT, before, split, new Attempt(before, next, Outcome.CANNOT_COMMIT),
                Set.of(), Map.of()).action(), Action.HALT);

        var fresh = new Fresh(ROOT);
        var first = new Witness(next.checkpoint(), null);
        var offsetOnly = new Observations(State.ABSENT, List.of(), State.PRESENT, first.checkpoint());
        assertEquals(decide(ROOT, fresh, offsetOnly, new Attempt(fresh, first, Outcome.CANNOT_COMMIT),
                Set.of(), Map.of()).action(), Action.HALT);
    }

    @Test
    public void childNeedsExactReconciledTerminalEvidenceFromEveryParent() {
        var other = new Shard(ROOT.streamIncarnation(), "other");
        var child = new Shard(ROOT.streamIncarnation(), "child");
        var prior = checkpoint("01", "progress", 1);
        var nonempty = new Witness(new Checkpoint(1, ROOT, prior.position(), "end", 2, Kind.SHARD_END), prior);
        var empty = new Witness(new Checkpoint(1, other, EmptyPrefix.INSTANCE, "empty", 1, Kind.SHARD_END), null);
        var required = Set.of(ROOT, other);
        var complete = new Evidence(READY, pair(nonempty), new Head(nonempty), NoAttempt.INSTANCE);
        var emptyComplete = new Evidence(READY, pair(empty), new Head(empty), NoAttempt.INSTANCE);
        var progress = new Witness(prior, null);
        var notComplete = new Evidence(READY, pair(progress), new Head(progress), NoAttempt.INSTANCE);
        var offsetOnly = new Evidence(READY, new Observations(State.ABSENT, List.of(), State.PRESENT,
                nonempty.checkpoint()), new Head(nonempty), NoAttempt.INSTANCE);
        assertEquals(decide(child, new Fresh(child), ABSENT, NoAttempt.INSTANCE, required,
                Map.of(ROOT, complete, other, emptyComplete)).action(), Action.START);
        for (var parents : List.of(Map.of(ROOT, complete), Map.of(ROOT, notComplete, other, emptyComplete),
                Map.of(ROOT, offsetOnly, other, emptyComplete), Map.of(ROOT, emptyComplete, other, complete))) {
            assertEquals(decide(child, new Fresh(child), ABSENT, NoAttempt.INSTANCE, required, parents).action(),
                    Action.HALT);
        }
    }

    private static Decision decide(Shard shard, Anchor anchor, Observations observations, Pending pending,
                                   Set<Shard> required, Map<Shard, Evidence> parents) {
        return CheckpointReconciler.reconcile(shard, new Evidence(READY, observations, anchor, pending),
                required, parents);
    }

    private static Decision reconcile(Shard root, Preconditions checks, Observations observations, Anchor anchor) {
        return CheckpointReconciler.reconcile(root, new Evidence(checks, observations, anchor, NoAttempt.INSTANCE),
                Set.of(), Map.of());
    }

    @Test
    public void neitherFreshnessNorMatchingReadsProvesBoundedVisibility() {
        var head = new Witness(checkpoint("01", "a", 1), null);
        for (var missing : List.of(new Preconditions(false, true, true, true),
                new Preconditions(true, false, true, true), new Preconditions(true, true, false, true),
                new Preconditions(true, true, true, false))) {
            assertEquals(reconcile(ROOT, missing, ABSENT, new Fresh(ROOT)).action(), Action.HALT);
            assertEquals(reconcile(ROOT, missing, pair(head), new Head(head)).action(), Action.HALT);
        }
    }

    @Test
    public void evenMatchingMalformedPairsHalt() {
        var old = checkpoint("01", "previous", 2);
        for (var invalid : List.of(
                new Witness(new Checkpoint(2, ROOT, new Sequence("02"), "a", 2, Kind.PROGRESS), null),
                new Witness(new Checkpoint(1, ROOT, EmptyPrefix.INSTANCE, "a", 2, Kind.PROGRESS), null),
                new Witness(new Checkpoint(1, ROOT, EmptyPrefix.INSTANCE, "a", 2, Kind.SHARD_END), old),
                new Witness(new Checkpoint(1, new Shard("other:incarnation", ROOT.shardId()),
                        new Sequence("02"), "a", 2, Kind.PROGRESS), null),
                new Witness(checkpoint("02", "a", 1), old),
                new Witness(checkpoint("02", "previous", 2), old),
                new Witness(checkpoint("01", "same-position", 2), old),
                new Witness(checkpoint("02", "after-terminal", 2),
                        new Checkpoint(1, ROOT, old.position(), "already-ended", 2, Kind.SHARD_END)),
                new Witness(checkpoint("\u00a0", "a", 2), null))) {
            assertEquals(reconcile(ROOT, READY, pair(invalid), new Head(invalid)).action(), Action.HALT);
        }
    }
}
