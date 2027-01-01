package io.github.himgang.ddbkfcon.coordination;

import java.time.Instant;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;

import static io.github.himgang.ddbkfcon.coordination.CheckpointReconciler.*;

/** Offline bridge from an already collected recovery cut to a reconciliation decision. No I/O or
 * authority discovery. Callers must supply stable observations keyed to the exact shards at that cut. */
public final class CheckpointRecoveryAdapter {
    private CheckpointRecoveryAdapter() {}

    public sealed interface Read permits NonValue, Present {}

    public enum NonValue implements Read {
        ABSENT(State.ABSENT), TOMBSTONE(State.TOMBSTONE), INVALID(State.INVALID), UNAVAILABLE(State.UNAVAILABLE);

        private final State state;

        NonValue(State state) {
            this.state = state;
        }
    }

    public static final class Present implements Read {
        private final byte[] bytes;

        private Present(byte[] bytes) {
            this.bytes = bytes.clone();
        }
    }

    /** Snapshot a claimed value. A null payload here is malformed, not absence or a tombstone. */
    public static Read present(byte[] bytes) {
        return bytes == null || bytes.length > CheckpointWireCodec.MAX_WITNESS_BYTES
                ? NonValue.INVALID : new Present(bytes);
    }

    private static final String OFFSET_FIELD = "checkpoint";

    /** The only source-offset representation that recovery accepts. */
    static Map<String, String> connectOffset(CheckpointWireCodec.Checkpoint checkpoint) {
        return Map.of(OFFSET_FIELD, Base64.getUrlEncoder().withoutPadding()
                .encodeToString(CheckpointWireCodec.encodeCheckpoint(checkpoint)));
    }

    /** Observe an offset returned by Connect's offset reader. Connect reports both a missing key and a
     * tombstone as null, so ABSENT here never proves freshness. Any other shape, including a bare
     * sequence-number offset, is INVALID rather than absent. */
    public static Read offsetRead(Map<String, ?> offset) {
        if (offset == null) return NonValue.ABSENT;
        if (offset.size() != 1 || !(offset.get(OFFSET_FIELD) instanceof String text)) return NonValue.INVALID;
        try {
            var bytes = Base64.getUrlDecoder().decode(text);
            return Base64.getUrlEncoder().withoutPadding().encodeToString(bytes).equals(text)
                    ? present(bytes) : NonValue.INVALID;
        } catch (IllegalArgumentException e) {
            return NonValue.INVALID;
        }
    }

    /** The decoded stored checkpoint, or null when the observation holds none for this shard. */
    static CheckpointWireCodec.Checkpoint checkpoint(Read offset, CheckpointWireCodec.Shard shard) {
        try {
            return offset instanceof Present value ? CheckpointWireCodec.decodeCheckpoint(value.bytes, shard) : null;
        } catch (IllegalArgumentException malformed) {
            return null;
        }
    }

    /** The decoded observed witness, or null when there is none. Decoding does not attest it as the head. */
    public static Witness witness(Read read, Shard shard) {
        return decodeWitness(read, new CheckpointWireCodec.Shard(shard.streamIncarnation(), shard.shardId()), shard).value();
    }

    /** When the observed witness says nothing older is unread, or null if it does not say. */
    public static Instant unreadSince(Read read, CheckpointWireCodec.Shard shard) {
        return read instanceof Present value ? CheckpointWireCodec.decodeWitness(value.bytes, shard).unreadSince() : null;
    }

    public static CheckpointWireCodec.Checkpoint toWire(Checkpoint model) {
        final CheckpointWireCodec.Position position;
        if (model.position() instanceof Sequence sequence) {
            position = new CheckpointWireCodec.Sequence(sequence.exact());
        } else if (model.position() == EmptyPrefix.INSTANCE) {
            position = CheckpointWireCodec.EmptyPrefix.INSTANCE;
        } else {
            throw new IllegalArgumentException("unknown position");
        }
        return new CheckpointWireCodec.Checkpoint(model.version(), new CheckpointWireCodec.Shard(
                model.shard().streamIncarnation(), model.shard().shardId()), position, model.batchId(),
                model.assignmentGeneration(), CheckpointWireCodec.Kind.valueOf(model.kind().name()));
    }

    /** One effective offset and one current witness head. Report competing heads as INVALID;
     * do not pick a head by matching it to the offset. */
    public record Reads(Read offset, Read witness) {}

    public record Attestation(Preconditions checks, Anchor anchor, Pending pending) {}

    /** Supplied independently of the wire observations: verified checks, anchor, pending outcome,
     * and complete required parent set for this cut. This carrier does not establish their truth. */
    public record Authority(Attestation target, Set<Shard> requiredParents, Map<Shard, Attestation> parents) {
        public Authority {
            if (requiredParents != null) requiredParents = Set.copyOf(requiredParents);
            if (parents != null) parents = Map.copyOf(parents);
        }
    }

    public static Decision recover(Shard shard, Reads reads, Map<Shard, Reads> parentReads, Authority authority) {
        if (authority == null || authority.requiredParents() == null || authority.parents() == null
                || parentReads == null || !authority.requiredParents().equals(parentReads.keySet())
                || !authority.requiredParents().equals(authority.parents().keySet())) {
            return new Decision(Action.HALT, null);
        }
        var parents = new HashMap<Shard, Evidence>();
        for (var parent : authority.requiredParents()) {
            parents.put(parent, evidence(parent, parentReads.get(parent), authority.parents().get(parent)));
        }
        return reconcile(shard, evidence(shard, reads, authority.target()), authority.requiredParents(), parents);
    }

    private static Evidence evidence(Shard shard, Reads reads, Attestation attestation) {
        if (shard == null || reads == null || attestation == null) return null;
        var expected = new CheckpointWireCodec.Shard(shard.streamIncarnation(), shard.shardId());
        var offset = decodeOffset(reads.offset(), expected, shard);
        var witness = decodeWitness(reads.witness(), expected, shard);
        var observations = new Observations(witness.state(), witness.value() == null
                ? List.of() : List.of(witness.value()), offset.state(), offset.value());
        return new Evidence(attestation.checks(), observations, attestation.anchor(), attestation.pending());
    }

    private record Decoded<T>(State state, T value) {}

    private static <T> Decoded<T> decode(Read read, Function<byte[], T> decoder) {
        if (read instanceof Present value) {
            try {
                return new Decoded<>(State.PRESENT, decoder.apply(value.bytes));
            } catch (IllegalArgumentException e) {
                // Malformed evidence must never be downgraded to absence.
                return new Decoded<>(State.INVALID, null);
            }
        }
        return new Decoded<>(read instanceof NonValue missing ? missing.state : State.INVALID, null);
    }

    private static Decoded<Checkpoint> decodeOffset(Read read, CheckpointWireCodec.Shard expected, Shard shard) {
        return decode(read, bytes -> toModel(CheckpointWireCodec.decodeCheckpoint(bytes, expected), shard));
    }

    private static Decoded<Witness> decodeWitness(Read read, CheckpointWireCodec.Shard expected, Shard shard) {
        return decode(read, bytes -> {
            var witness = CheckpointWireCodec.decodeWitness(bytes, expected);
            return new Witness(toModel(witness.checkpoint(), shard), witness.link() instanceof CheckpointWireCodec.Linked link
                    ? toModel(link.predecessor(), shard) : null);
        });
    }

    static Checkpoint toModel(CheckpointWireCodec.Checkpoint wire, Shard shard) {
        final Position position;
        if (wire.position() instanceof CheckpointWireCodec.Sequence sequence) {
            position = new Sequence(sequence.exact());
        } else if (wire.position() == CheckpointWireCodec.EmptyPrefix.INSTANCE) {
            position = EmptyPrefix.INSTANCE;
        } else {
            throw new IllegalArgumentException("unknown position");
        }
        Kind kind = switch (wire.kind()) {
            case PROGRESS -> Kind.PROGRESS;
            case SHARD_END -> Kind.SHARD_END;
        };
        return new Checkpoint(wire.version(), shard, position, wire.batchId(), wire.assignmentGeneration(), kind);
    }
}
