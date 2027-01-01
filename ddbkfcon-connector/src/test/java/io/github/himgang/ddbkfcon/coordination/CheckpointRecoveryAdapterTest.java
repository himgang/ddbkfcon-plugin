package io.github.himgang.ddbkfcon.coordination;

import java.util.Map;
import java.util.Set;

import org.testng.annotations.Test;

import static io.github.himgang.ddbkfcon.coordination.CheckpointReconciler.*;
import static io.github.himgang.ddbkfcon.coordination.CheckpointRecoveryAdapter.*;
import static org.testng.Assert.*;

public class CheckpointRecoveryAdapterTest {
    private static final Shard SHARD = new Shard("stream", "child");
    private static final Shard PARENT = new Shard("stream", "parent");
    private static final String EXACT = " 0007:β\u0000 ";
    private static final Preconditions CHECKS = new Preconditions(true, true, true, true);
    private static final Checkpoint FIRST = new Checkpoint(1, SHARD, new Sequence(EXACT), "first", 0, Kind.PROGRESS);

    @Test
    public void resumesExactSequenceOnlyWithIndependentAuthority() {
        var reads = initialReads(FIRST, new CheckpointWireCodec.Sequence(EXACT));
        var authority = new Authority(attest(new Head(new Witness(FIRST, null))), Set.of(), Map.of());
        assertEquals(recover(SHARD, reads, Map.of(), authority), new Decision(Action.RESUME, FIRST));
        assertEquals(recover(SHARD, reads, Map.of(), null).action(), Action.HALT);
    }

    @Test
    public void onlyExplicitAbsenceCanStartFresh() {
        var authority = new Authority(attest(new Fresh(SHARD)), Set.of(), Map.of());
        assertEquals(recover(SHARD, new Reads(NonValue.ABSENT, NonValue.ABSENT), Map.of(), authority).action(),
                Action.START);
        for (var bad : new Read[]{NonValue.TOMBSTONE, NonValue.INVALID, NonValue.UNAVAILABLE, null,
                present(null), present(new byte[]{0x43}), present(new byte[CheckpointWireCodec.MAX_WITNESS_BYTES + 1])}) {
            assertEquals(recover(SHARD, new Reads(bad, NonValue.ABSENT), Map.of(), authority).action(), Action.HALT);
            assertEquals(recover(SHARD, new Reads(NonValue.ABSENT, bad), Map.of(), authority).action(), Action.HALT);
        }
    }

    @Test
    public void wrongWireTypeAndCrossShardValuesHalt() {
        var reads = initialReads(FIRST, new CheckpointWireCodec.Sequence(EXACT));
        var authority = new Authority(attest(new Head(new Witness(FIRST, null))), Set.of(), Map.of());
        assertEquals(recover(SHARD, new Reads(reads.witness(), reads.offset()), Map.of(), authority).action(), Action.HALT);
        var other = new Checkpoint(1, PARENT, FIRST.position(), FIRST.batchId(), 0, Kind.PROGRESS);
        assertEquals(recover(SHARD, initialReads(other, new CheckpointWireCodec.Sequence(EXACT)), Map.of(), authority)
                .action(), Action.HALT);
    }

    @Test
    public void matchingRewindDoesNotReplaceIndependentLinkedHead() {
        var first = initialReads(FIRST, new CheckpointWireCodec.Sequence(EXACT));
        var next = new Checkpoint(1, SHARD, new Sequence("0008"), "second", 1, Kind.PROGRESS);
        var authority = new Authority(attest(new Head(new Witness(next, FIRST))), Set.of(), Map.of());
        assertEquals(recover(SHARD, first, Map.of(), authority).action(), Action.HALT);
        assertEquals(recover(SHARD, initialReads(next, new CheckpointWireCodec.Sequence("0008")), Map.of(), authority)
                .action(), Action.HALT);
        assertEquals(recover(SHARD, reads(wire(next), new CheckpointWireCodec.Linked(wire(FIRST))), Map.of(), authority),
                new Decision(Action.RESUME, next));
    }

    @Test
    public void requiredParentMustHaveIndependentlyAttestedTerminalEvidence() {
        var parentEnd = new Checkpoint(1, PARENT, EmptyPrefix.INSTANCE, "end", 2, Kind.SHARD_END);
        var terminal = initialReads(parentEnd, CheckpointWireCodec.EmptyPrefix.INSTANCE);
        var child = initialReads(FIRST, new CheckpointWireCodec.Sequence(EXACT));
        var childAttestation = attest(new Head(new Witness(FIRST, null)));
        var parentAttestation = attest(new Head(new Witness(parentEnd, null)));
        var authority = new Authority(childAttestation, Set.of(PARENT), Map.of(PARENT, parentAttestation));
        assertEquals(recover(SHARD, child, Map.of(PARENT, terminal), authority), new Decision(Action.RESUME, FIRST));
        assertEquals(recover(PARENT, terminal, Map.of(), new Authority(parentAttestation, Set.of(), Map.of())),
                new Decision(Action.COMPLETE, parentEnd));
        assertEquals(recover(SHARD, child, Map.of(), authority).action(), Action.HALT);
        assertEquals(recover(SHARD, child, Map.of(PARENT, terminal),
                new Authority(childAttestation, Set.of(PARENT), Map.of())).action(), Action.HALT);
        var parentProgress = new Checkpoint(1, PARENT, new Sequence(EXACT), "progress", 0, Kind.PROGRESS);
        var progress = initialReads(parentProgress, new CheckpointWireCodec.Sequence(EXACT));
        var progressAuthority = new Authority(childAttestation, Set.of(PARENT),
                Map.of(PARENT, attest(new Head(new Witness(parentProgress, null)))));
        assertEquals(recover(SHARD, child, Map.of(PARENT, progress), progressAuthority).action(), Action.HALT);
    }

    @Test
    public void suppliedUnresolvedAttemptBlocksOtherwiseMatchingEvidence() {
        var head = new Witness(FIRST, null);
        var checks = new Attestation(CHECKS, new Head(head), new Attempt(new Fresh(SHARD), head, Outcome.UNRESOLVED));
        assertEquals(recover(SHARD, initialReads(FIRST, new CheckpointWireCodec.Sequence(EXACT)), Map.of(),
                new Authority(checks, Set.of(), Map.of())).action(), Action.HALT);
    }

    @Test
    public void presentSnapshotsBytesAndRejectsOversizeBeforeDecoding() {
        var value = wire(FIRST);
        var offset = CheckpointWireCodec.encodeCheckpoint(value);
        var reads = new Reads(present(offset), initialReads(FIRST, value.position()).witness());
        offset[0] = 0;
        var authority = new Authority(attest(new Head(new Witness(FIRST, null))), Set.of(), Map.of());
        assertEquals(recover(SHARD, reads, Map.of(), authority), new Decision(Action.RESUME, FIRST));
        assertSame(present(new byte[CheckpointWireCodec.MAX_WITNESS_BYTES + 1]), NonValue.INVALID);
    }

    private static Attestation attest(Anchor anchor) {
        return new Attestation(CHECKS, anchor, NoAttempt.INSTANCE);
    }

    private static Reads initialReads(Checkpoint model, CheckpointWireCodec.Position position) {
        var shard = new CheckpointWireCodec.Shard(model.shard().streamIncarnation(), model.shard().shardId());
        var value = new CheckpointWireCodec.Checkpoint(model.version(), shard, position, model.batchId(),
                model.assignmentGeneration(), CheckpointWireCodec.Kind.valueOf(model.kind().name()));
        return reads(value, CheckpointWireCodec.Initial.INSTANCE);
    }

    private static CheckpointWireCodec.Checkpoint wire(Checkpoint model) {
        return new CheckpointWireCodec.Checkpoint(model.version(),
                new CheckpointWireCodec.Shard(model.shard().streamIncarnation(), model.shard().shardId()),
                new CheckpointWireCodec.Sequence(((Sequence) model.position()).exact()), model.batchId(),
                model.assignmentGeneration(), CheckpointWireCodec.Kind.valueOf(model.kind().name()));
    }

    private static Reads reads(CheckpointWireCodec.Checkpoint value, CheckpointWireCodec.Link link) {
        return new Reads(present(CheckpointWireCodec.encodeCheckpoint(value)),
                present(CheckpointWireCodec.encodeWitness(new CheckpointWireCodec.Witness(value, link))));
    }
}
