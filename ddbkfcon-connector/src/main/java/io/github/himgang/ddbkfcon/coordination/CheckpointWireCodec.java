package io.github.himgang.ddbkfcon.coordination;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.BufferUnderflowException;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.temporal.ChronoUnit;

/** Structural wire validation only; decoded values do not attest to checkpoint trust. */
public final class CheckpointWireCodec {
    private CheckpointWireCodec() {}

    public static final int VERSION = 1;
    private static final int TIMED_WITNESS = 2;
    private static final int MAX_TEXT_BYTES = 4096;
    private static final int MAX_CHECKPOINT_BYTES = 4 * (Integer.BYTES + MAX_TEXT_BYTES) + 12;
    static final int MAX_WITNESS_BYTES = 3 + 2 * MAX_CHECKPOINT_BYTES + Long.BYTES;
    private static final int CHECKPOINT = 0x43;

    public record Shard(String streamIncarnation, String shardId) {}
    public enum Kind { PROGRESS, SHARD_END }
    public sealed interface Position permits Sequence, EmptyPrefix {}
    public record Sequence(String exact) implements Position {}
    public enum EmptyPrefix implements Position { INSTANCE }
    public record Checkpoint(int version, Shard shard, Position position, String batchId,
                             long assignmentGeneration, Kind kind) {}

    /** Stable across assignment generations and value-codec versions. Lengths are big-endian. */
    public static byte[] encodeKey(Shard shard) {
        return write(out -> writeShard(out, shard));
    }

    static Shard decodeKey(byte[] key) {
        return read(key, 2 * (Integer.BYTES + MAX_TEXT_BYTES), in -> new Shard(readText(in), readText(in)));
    }

    /** V1: type, version, shard (two strings), kind, position tag and optional sequence,
     * batch ID, generation (signed big-endian 64-bit). Strings carry 32-bit UTF-8 byte lengths. */
    public static byte[] encodeCheckpoint(Checkpoint checkpoint) {
        return write(out -> writeCheckpoint(out, checkpoint));
    }

    public static Checkpoint decodeCheckpoint(byte[] bytes, Shard expectedShard) {
        return read(bytes, MAX_CHECKPOINT_BYTES, in -> readCheckpoint(in, expectedShard));
    }

    public sealed interface Link permits Initial, Linked {}
    /** Explicit absence of a predecessor on the wire; this does not prove freshness. */
    public enum Initial implements Link { INSTANCE }
    public record Linked(Checkpoint predecessor) implements Link {}
    /** No change to the shard after this checkpoint was created before {@code unreadSince}. Null if unknown. */
    public record Witness(Checkpoint checkpoint, Link link, Instant unreadSince) {
        public Witness {
            if (unreadSince != null) unreadSince = unreadSince.truncatedTo(ChronoUnit.MILLIS);
        }
        public Witness(Checkpoint checkpoint, Link link) {
            this(checkpoint, link, null);
        }
    }

    /** V1: witness type, version, current checkpoint, link tag, optional predecessor checkpoint.
     * V2 adds the unread-since time as signed big-endian epoch milliseconds. */
    public static byte[] encodeWitness(Witness witness) {
        validateWitness(witness);
        return write(out -> {
            out.writeByte(0x57);
            out.writeByte(witness.unreadSince() == null ? VERSION : TIMED_WITNESS);
            writeCheckpoint(out, witness.checkpoint());
            if (witness.link() instanceof Linked linked) {
                out.writeByte(2);
                writeCheckpoint(out, linked.predecessor());
            } else {
                out.writeByte(1);
            }
            if (witness.unreadSince() != null) out.writeLong(witness.unreadSince().toEpochMilli());
        });
    }

    public static Witness decodeWitness(byte[] bytes, Shard expectedShard) {
        return read(bytes, MAX_WITNESS_BYTES, in -> {
            require(in.get() == 0x57, "not a witness");
            int version = in.get();
            require(version == VERSION || version == TIMED_WITNESS, "unsupported witness version");
            var current = readCheckpoint(in, expectedShard);
            Link link = switch (in.get()) {
                case 1 -> Initial.INSTANCE;
                case 2 -> new Linked(readCheckpoint(in, expectedShard));
                default -> throw new IllegalArgumentException("invalid witness linkage tag");
            };
            var witness = new Witness(current, link, version == VERSION ? null : Instant.ofEpochMilli(in.getLong()));
            validateWitness(witness);
            return witness;
        });
    }

    private static void validateWitness(Witness witness) {
        require(witness != null && witness.link() != null, "missing witness linkage");
        var current = witness.checkpoint();
        validateCheckpoint(current);
        if (witness.link() instanceof Linked linked) {
            var prior = linked.predecessor();
            validateCheckpoint(prior);
            require(current.shard() != null && current.shard().equals(prior.shard())
                    && prior.kind() == Kind.PROGRESS && current.position() != EmptyPrefix.INSTANCE
                    && current.batchId() != null && !current.batchId().equals(prior.batchId())
                    && current.assignmentGeneration() >= prior.assignmentGeneration()
                    && (current.kind() == Kind.SHARD_END || !current.position().equals(prior.position())),
                    "invalid witness predecessor");
        }
    }

    static void writeCheckpoint(DataOutputStream out, Checkpoint value) throws IOException {
        validateCheckpoint(value);
        out.writeByte(CHECKPOINT);
        out.writeByte(VERSION);
        writeShard(out, value.shard());
        out.writeByte(value.kind() == Kind.PROGRESS ? 1 : 2);
        if (value.position() instanceof Sequence sequence) {
            out.writeByte(1);
            writeText(out, sequence.exact());
        } else {
            out.writeByte(2);
        }
        writeText(out, value.batchId());
        out.writeLong(value.assignmentGeneration());
    }

    static Checkpoint readCheckpoint(ByteBuffer in, Shard expectedShard) {
        require(in.get() == CHECKPOINT, "not a checkpoint");
        require(in.get() == VERSION, "unsupported checkpoint version");
        var shard = new Shard(readText(in), readText(in));
        require(shard.equals(expectedShard), "wrong stream or shard");
        var kind = switch (in.get()) {
            case 1 -> Kind.PROGRESS;
            case 2 -> Kind.SHARD_END;
            default -> throw new IllegalArgumentException("invalid checkpoint kind");
        };
        var position = switch (in.get()) {
            case 1 -> new Sequence(readText(in));
            case 2 -> EmptyPrefix.INSTANCE;
            default -> throw new IllegalArgumentException("invalid position tag");
        };
        var result = new Checkpoint(VERSION, shard, position, readText(in), in.getLong(), kind);
        validateCheckpoint(result);
        return result;
    }

    private static void validateCheckpoint(Checkpoint value) {
        require(value != null && value.version() == VERSION, "missing or unsupported checkpoint");
        require(value.kind() != null && value.assignmentGeneration() >= 0, "invalid checkpoint fields");
        require(value.position() instanceof Sequence
                || (value.position() == EmptyPrefix.INSTANCE && value.kind() == Kind.SHARD_END), "invalid position");
    }

    static void writeShard(DataOutputStream out, Shard shard) throws IOException {
        require(shard != null, "missing shard");
        writeText(out, shard.streamIncarnation());
        writeText(out, shard.shardId());
    }

    private static void validateText(String value) {
        require(value != null && value.codePoints().anyMatch(c -> !Character.isWhitespace(c)
                && !Character.isSpaceChar(c)), "missing or blank string field");
    }

    static void writeText(DataOutputStream out, String value) throws IOException {
        require(value != null && value.length() <= MAX_TEXT_BYTES, "invalid string length");
        validateText(value);
        require(StandardCharsets.UTF_8.newEncoder().canEncode(value), "invalid string field");
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        require(bytes.length <= MAX_TEXT_BYTES, "invalid UTF-8 length");
        out.writeInt(bytes.length);
        out.write(bytes);
    }

    static String readText(ByteBuffer in) {
        int size = in.getInt();
        require(size > 0 && size <= MAX_TEXT_BYTES && size <= in.remaining(), "invalid UTF-8 length");
        try {
            String value = StandardCharsets.UTF_8.newDecoder().decode(in.slice(in.position(), size)).toString();
            validateText(value);
            in.position(in.position() + size);
            return value;
        } catch (CharacterCodingException e) {
            throw new IllegalArgumentException("invalid UTF-8", e);
        }
    }

    static void require(boolean valid, String message) {
        if (!valid) throw new IllegalArgumentException(message);
    }

    interface Writer { void write(DataOutputStream out) throws IOException; }
    interface Reader<T> { T read(ByteBuffer in); }

    static byte[] write(Writer writer) {
        var buffer = new ByteArrayOutputStream();
        try (var out = new DataOutputStream(buffer)) {
            writer.write(out);
        } catch (IOException e) {
            throw new IllegalStateException("in-memory write failed", e);
        }
        return buffer.toByteArray();
    }

    static <T> T read(byte[] bytes, int limit, Reader<T> reader) {
        require(bytes != null && bytes.length <= limit, "invalid wire length");
        var in = ByteBuffer.wrap(bytes);
        try {
            T result = reader.read(in);
            require(!in.hasRemaining(), "trailing wire bytes");
            return result;
        } catch (BufferUnderflowException e) {
            throw new IllegalArgumentException("truncated wire value", e);
        }
    }
}
