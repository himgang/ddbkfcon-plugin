package io.github.himgang.ddbkfcon.coordination;

import io.github.himgang.ddbkfcon.connector.SourcePositionCodec;
import java.time.Instant;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.source.SourceRecord;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.function.LongSupplier;

import static io.github.himgang.ddbkfcon.coordination.CheckpointWireCodec.*;

/** Offline assembly only. Never submit a subset of the returned records. The caller must establish
 * freshness or a verified predecessor, source order and continuity, and actual exhaustion for
 * SHARD_END. This class establishes neither a Connect transaction boundary nor durable visibility. */
public final class CheckpointBatchBuilder {
    private CheckpointBatchBuilder() {}

    /** Record count includes the witness; payload bytes include record keys and values, not Kafka
     * framing, serialization overhead or offset-store writes. Time is elapsed monotonic nanoseconds. */
    public record Limits(int maxRecords, long maxPayloadBytes, long maxElapsedNanos) {}

    /** One already serialized, non-tombstone output per handled source record, in source order.
     * The caller must not mutate the inputs during assembly. */
    public record Output(Shard shard, Sequence position, byte[] key, byte[] value) {}

    public static List<SourceRecord> build(String outputTopic, String controlTopic, Shard shard,
                                           String batchId, long generation, Link link, boolean exhausted,
                                           List<Output> outputs, Limits limits, long startedAtNanos) {
        return build(outputTopic, controlTopic, shard, batchId, generation, link, exhausted, outputs, null, limits,
                startedAtNanos);
    }

    /** The witness also records {@code unreadSince}: no change after this batch was created before it. */
    public static List<SourceRecord> build(String outputTopic, String controlTopic, Shard shard,
                                           String batchId, long generation, Link link, boolean exhausted,
                                           List<Output> outputs, Instant unreadSince, Limits limits,
                                           long startedAtNanos) {
        return build(outputTopic, controlTopic, shard, batchId, generation, link, exhausted,
                outputs, unreadSince, limits, startedAtNanos, System::nanoTime);
    }

    static List<SourceRecord> build(String outputTopic, String controlTopic, Shard shard,
                                    String batchId, long generation, Link link, boolean exhausted,
                                    List<Output> outputs, Limits limits, long startedAtNanos, LongSupplier clock) {
        return build(outputTopic, controlTopic, shard, batchId, generation, link, exhausted, outputs, null, limits,
                startedAtNanos, clock);
    }

    private static List<SourceRecord> build(String outputTopic, String controlTopic, Shard shard,
                                            String batchId, long generation, Link link, boolean exhausted,
                                            List<Output> outputs, Instant unreadSince, Limits limits,
                                            long startedAtNanos, LongSupplier clock) {
        validateTopic(outputTopic);
        validateTopic(controlTopic);
        require(!outputTopic.equals(controlTopic), "output and witness topics must be distinct");
        require(shard != null && link != null && outputs != null, "missing batch input");
        require(limits != null && limits.maxRecords() > 0 && limits.maxPayloadBytes() > 0
                && limits.maxElapsedNanos() > 0, "invalid limits");
        require(outputs.size() < limits.maxRecords(), "too many batch records including witness");
        require(exhausted || !outputs.isEmpty(), "progress requires output");
        checkTime(startedAtNanos, clock, limits);

        Checkpoint predecessor = link instanceof Linked linked ? linked.predecessor() : null;
        require(!(link instanceof Linked) || predecessor != null, "missing predecessor");
        Position position = predecessor == null ? EmptyPrefix.INSTANCE : predecessor.position();
        var seen = new HashSet<Position>();
        seen.add(position);
        long remainingBytes = limits.maxPayloadBytes();
        for (var output : outputs) {
            checkTime(startedAtNanos, clock, limits);
            require(output != null && shard.equals(output.shard()) && output.position() != null
                    && output.key() != null && output.value() != null, "invalid output record");
            position = output.position();
            // Validate each opaque sequence, not just the one that becomes the offset.
            encodeCheckpoint(new Checkpoint(VERSION, shard, position, batchId, generation, Kind.PROGRESS));
            require(seen.add(position), "repeated source position");
            remainingBytes -= (long) output.key().length + output.value().length;
            require(remainingBytes >= 0, "batch payload too large");
        }
        var checkpoint = new Checkpoint(VERSION, shard, position, batchId, generation,
                exhausted ? Kind.SHARD_END : Kind.PROGRESS);
        var witness = new Witness(checkpoint, link, unreadSince);
        byte[] witnessValue = encodeWitness(witness);
        byte[] witnessKey = encodeKey(shard);
        require(remainingBytes >= witnessValue.length + (long) witnessKey.length, "batch payload too large");
        var partition = SourcePositionCodec.encodePartition(
                new SourcePositionCodec.Partition(shard.streamIncarnation(), shard.shardId()));
        var offset = CheckpointRecoveryAdapter.connectOffset(checkpoint);
        var records = new ArrayList<SourceRecord>(outputs.size() + 1);
        for (var output : outputs) {
            checkTime(startedAtNanos, clock, limits);
            records.add(record(partition, offset, outputTopic, output.key().clone(), output.value().clone()));
        }
        records.add(record(partition, offset, controlTopic, witnessKey, witnessValue));
        var result = List.copyOf(records);
        checkTime(startedAtNanos, clock, limits);
        return result;
    }

    /** For at-least-once delivery, where Connect may save any record's offset as soon as that record was delivered.
     * Each output therefore carries its own position, never the end of the batch. Progress needs no witness, as
     * nothing reads it; a shard's end keeps its witness, because only a record can carry that offset. */
    public static List<SourceRecord> withOwnOffsets(List<SourceRecord> batch, List<Output> outputs, List<Instant> unreadSince,
                                                    Checkpoint end, Instant endUnreadSince) {
        require(batch.size() == outputs.size() + 1 && unreadSince.size() == outputs.size(), "batch does not match its outputs");
        var result = new ArrayList<SourceRecord>(batch.size());
        for (int i = 0; i < batch.size(); i++) {
            var record = batch.get(i);
            final Map<String, String> offset;
            if (i < outputs.size()) {
                var position = (Sequence) outputs.get(i).position();
                offset = SavedOffset.encode(new Checkpoint(VERSION, outputs.get(i).shard(), position,
                        "progress-" + position.exact(), end.assignmentGeneration(), Kind.PROGRESS), unreadSince.get(i));
            } else if (end.kind() == Kind.SHARD_END) {
                offset = SavedOffset.encode(end, endUnreadSince);
            } else {
                break;
            }
            result.add(new SourceRecord(record.sourcePartition(), offset, record.topic(), null, record.keySchema(),
                    record.key(), record.valueSchema(), record.value()));
        }
        return List.copyOf(result);
    }

    private static void checkTime(long start, LongSupplier clock, Limits limits) {
        long elapsed = clock.getAsLong() - start;
        require(elapsed >= 0 && elapsed <= limits.maxElapsedNanos(), "invalid or expired batch time budget");
    }

    private static void validateTopic(String topic) {
        require(topic != null && topic.length() <= 249 && !topic.equals(".") && !topic.equals("..")
                && topic.matches("[a-zA-Z0-9._-]+"), "invalid Kafka topic name");
    }

    private static void require(boolean valid, String message) {
        if (!valid) throw new IllegalArgumentException(message);
    }

    private static SourceRecord record(Map<String, String> partition, Map<String, String> offset,
                                       String topic, byte[] key, byte[] value) {
        return new SourceRecord(partition, offset, topic, null, Schema.BYTES_SCHEMA, key, Schema.BYTES_SCHEMA, value);
    }
}
