package io.github.himgang.ddbkfcon.coordination;

import org.testng.annotations.Test;

import static io.github.himgang.ddbkfcon.coordination.CheckpointWireCodec.*;
import static org.testng.Assert.*;

public class CheckpointWireCodecTest {
    private static final Shard SHARD = new Shard("stream/incarnation", "shard-0");
    private static final Checkpoint FIRST = new Checkpoint(1, SHARD,
            new Sequence(" 0007:β\u0000 "), "first", 0, Kind.PROGRESS);

    @Test
    public void checkpointRoundTripPreservesOpaqueSequence() {
        assertEquals(decodeCheckpoint(encodeCheckpoint(FIRST), SHARD), FIRST);
    }

    private static final Checkpoint END = new Checkpoint(1, SHARD,
            FIRST.position(), "end", 1, Kind.SHARD_END);

    @Test
    public void witnessRoundTripPreservesExactPredecessorAcrossGenerations() {
        var witness = new Witness(END, new Linked(FIRST));
        assertEquals(decodeWitness(encodeWitness(witness), SHARD), witness);
        var timed = new Witness(END, new Linked(FIRST), java.time.Instant.ofEpochMilli(0x0102030405L));
        assertEquals(decodeWitness(encodeWitness(timed), SHARD), timed);
        var expected = java.util.Arrays.copyOf(encodeWitness(witness), encodeWitness(witness).length + 8);
        expected[1] = 2;
        System.arraycopy(new byte[]{0, 0, 0, 1, 2, 3, 4, 5}, 0, expected, expected.length - 8, 8);
        assertEquals(encodeWitness(timed), expected);
    }

    @Test
    public void emptyTerminalWitnessHasAnExplicitInitialLink() {
        var empty = new Checkpoint(1, SHARD, EmptyPrefix.INSTANCE, "empty", 0, Kind.SHARD_END);
        var witness = new Witness(empty, Initial.INSTANCE);
        assertEquals(decodeWitness(encodeWitness(witness), SHARD), witness);
    }

    @Test
    public void rejectsMissingOrInvalidWitnessLinkage() {
        assertThrows(IllegalArgumentException.class, () -> encodeWitness(new Witness(END, null)));
        assertThrows(IllegalArgumentException.class, () -> encodeWitness(new Witness(END, new Linked(null))));
        assertThrows(IllegalArgumentException.class, () -> encodeWitness(new Witness(FIRST, new Linked(END))));
        assertThrows(IllegalArgumentException.class, () -> encodeWitness(new Witness(FIRST, new Linked(FIRST))));
        byte[] linked = encodeWitness(new Witness(END, new Linked(FIRST)));
        byte[] badVersion = linked.clone();
        badVersion[1] = 2;
        assertThrows(IllegalArgumentException.class, () -> decodeWitness(badVersion, SHARD));
        byte[] badPredecessorShard = linked.clone();
        int predecessorStart = linked.length - encodeCheckpoint(FIRST).length;
        badPredecessorShard[predecessorStart + 6] = 'X'; // first UTF-8 byte of predecessor stream
        assertThrows(IllegalArgumentException.class, () -> decodeWitness(badPredecessorShard, SHARD));
        // Header, current checkpoint, and LINKED tag are present, but the predecessor is missing.
        byte[] missing = java.util.Arrays.copyOf(linked, linked.length - encodeCheckpoint(FIRST).length);
        assertThrows(IllegalArgumentException.class, () -> decodeWitness(missing, SHARD));
        assertThrows(IllegalArgumentException.class, () -> decodeWitness(linked, new Shard(SHARD.streamIncarnation(), "other")));
    }

    @Test
    public void stableKeyUsesExactUnambiguousStreamAndShardOnly() {
        assertEquals(encodeKey(FIRST.shard()), encodeKey(END.shard()));
        assertEquals(java.util.HexFormat.of().formatHex(encodeKey(new Shard("a", "bc"))), "0000000161000000026263");
        assertFalse(java.util.Arrays.equals(encodeKey(new Shard("ab", "c")), encodeKey(new Shard("a", "bc"))));
    }

    @Test
    public void rejectsWrongStreamOrShard() {
        byte[] encoded = encodeCheckpoint(FIRST);
        assertThrows(IllegalArgumentException.class, () -> decodeCheckpoint(encoded, new Shard("other", SHARD.shardId())));
        assertThrows(IllegalArgumentException.class, () -> decodeCheckpoint(encoded, new Shard(SHARD.streamIncarnation(), "other")));
    }

    @Test
    public void rejectsInvalidCheckpointFramingAndFields() {
        byte[] encoded = encodeCheckpoint(FIRST);
        for (int length = 0; length < encoded.length; length++) {
            byte[] shortFrame = java.util.Arrays.copyOf(encoded, length);
            assertThrows(IllegalArgumentException.class, () -> decodeCheckpoint(shortFrame, SHARD));
        }
        assertThrows(IllegalArgumentException.class, () -> decodeCheckpoint(java.util.Arrays.copyOf(encoded, encoded.length + 1), SHARD));
        assertThrows(IllegalArgumentException.class, () -> decodeCheckpoint(null, SHARD));
        assertRejectsByteMutation(encoded, 1, 2); // unsupported version
        assertRejectsByteMutation(encoded, 2, 255); // negative string length
        assertRejectsByteMutation(encoded, 4, 127); // oversized string length
        assertRejectsByteMutation(encoded, 6, 255); // malformed UTF-8
        int kind = 2 + 4 + SHARD.streamIncarnation().length() + 4 + SHARD.shardId().length();
        assertRejectsByteMutation(encoded, kind, 3);
        assertRejectsByteMutation(encoded, kind + 1, 3);
        assertRejectsByteMutation(encoded, encoded.length - Long.BYTES, 255);
        assertThrows(IllegalArgumentException.class, () -> encodeCheckpoint(new Checkpoint(1, SHARD, EmptyPrefix.INSTANCE, "batch", 0, Kind.PROGRESS)));
        assertThrows(IllegalArgumentException.class, () -> encodeCheckpoint(new Checkpoint(1, SHARD, new Sequence("\uD800"), "batch", 0, Kind.PROGRESS)));
        assertThrows(IllegalArgumentException.class, () -> encodeCheckpoint(new Checkpoint(1, SHARD, new Sequence("β".repeat(2049)), "batch", 0, Kind.PROGRESS)));
    }

    private static void assertRejectsByteMutation(byte[] encoded, int index, int value) {
        byte[] bad = encoded.clone();
        bad[index] = (byte) value;
        assertThrows(IllegalArgumentException.class, () -> decodeCheckpoint(bad, SHARD));
    }
}
