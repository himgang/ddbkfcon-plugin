package io.github.himgang.ddbkfcon.coordination;

import io.github.himgang.ddbkfcon.connector.SourcePositionCodec;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.source.SourceRecord;
import org.testng.annotations.Test;

import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static io.github.himgang.ddbkfcon.coordination.CheckpointBatchBuilder.*;
import static io.github.himgang.ddbkfcon.coordination.CheckpointWireCodec.*;
import static org.testng.Assert.*;

public class CheckpointBatchBuilderTest {
    private static final Shard SHARD = new Shard("stream incarnation", "shard-1");
    private static final Limits LIMITS = new Limits(3, 4096, 10);

    @Test
    public void terminalMarkerPreservesEmptyOrPreviouslyHandledPrefix() {
        var previous = new Checkpoint(VERSION, SHARD, new Sequence("0009"), "previous", 2, Kind.PROGRESS);
        for (Link link : List.of(Initial.INSTANCE, new Linked(previous))) {
            var records = build("output", "control", SHARD, "end", 3, link, true, List.of(), LIMITS, 1, () -> 2);
            assertEquals(records.size(), 1);
            var record = records.get(0);
            var expected = new Checkpoint(VERSION, SHARD,
                    link instanceof Initial ? EmptyPrefix.INSTANCE : previous.position(), "end", 3, Kind.SHARD_END);
            assertEquals(record.topic(), "control");
            assertEquals((byte[]) record.key(), encodeKey(SHARD));
            assertEquals(decodeWitness((byte[]) record.value(), SHARD), new Witness(expected, link));
            assertEquals(decodeCheckpoint(Base64.getUrlDecoder().decode((String) record.sourceOffset().get("checkpoint")), SHARD), expected);
        }
    }

    @Test
    public void rejectsMalformedOrIncoherentBatches() {
        var other = new Shard(SHARD.streamIncarnation(), "other");
        var event = new Output(SHARD, new Sequence("0010"), new byte[]{1}, new byte[]{2});
        var previous = new Checkpoint(VERSION, SHARD, new Sequence("0009"), "previous", 2, Kind.PROGRESS);
        for (var bad : List.of(new Output(other, event.position(), event.key(), event.value()),
                new Output(SHARD, new Sequence("\u2003"), event.key(), event.value()),
                new Output(SHARD, null, event.key(), event.value()),
                new Output(SHARD, event.position(), event.key(), null))) {
            assertThrows(IllegalArgumentException.class, () -> batch(Initial.INSTANCE, List.of(bad, event), LIMITS, 2));
        }
        assertThrows(IllegalArgumentException.class, () -> batch(Initial.INSTANCE, List.of(), LIMITS, 2));
        assertThrows(IllegalArgumentException.class, () -> batch(Initial.INSTANCE, List.of(event, event), LIMITS, 2));
        assertThrows(IllegalArgumentException.class, () -> batch(null, List.of(event), LIMITS, 2));
        assertThrows(IllegalArgumentException.class, () -> batch(new Linked(previous),
                List.of(new Output(SHARD, (Sequence) previous.position(), event.key(), event.value()), event), LIMITS, 2));
        for (var invalid : List.of(new Checkpoint(VERSION, other, previous.position(), "previous", 2, Kind.PROGRESS),
                new Checkpoint(VERSION, SHARD, previous.position(), "previous", 4, Kind.PROGRESS),
                new Checkpoint(VERSION, SHARD, previous.position(), "next", 2, Kind.PROGRESS),
                new Checkpoint(VERSION, SHARD, previous.position(), "previous", 2, Kind.SHARD_END))) {
            assertThrows(IllegalArgumentException.class, () -> batch(new Linked(invalid), List.of(event), LIMITS, 2));
        }
        for (String topic : List.of("control", "bad topic", "..")) {
            assertThrows(IllegalArgumentException.class, () -> build(topic, "control", SHARD,
                    "next", 3, Initial.INSTANCE, false, List.of(event), LIMITS, 1, () -> 2));
        }
    }

    @Test
    public void finalDataAndTerminalWitnessKeepPartitionStableAcrossGenerations() {
        var first = new Output(SHARD, new Sequence("opaque-z"), new byte[]{1}, new byte[]{2});
        var batch = batch(Initial.INSTANCE, List.of(first), LIMITS, 2);
        var progress = batch.get(batch.size() - 1);
        var prior = decodeWitness((byte[]) progress.value(), SHARD).checkpoint();
        var last = new Output(SHARD, new Sequence("opaque-a"), new byte[]{3}, new byte[]{4});
        var records = build("output", "control", SHARD, "end", 4, new Linked(prior), true,
                List.of(last), LIMITS, 1, () -> 2);
        assertEquals(records.size(), 2);
        assertEquals(records.get(0).sourcePartition(), progress.sourcePartition());
        var terminal = records.get(records.size() - 1);
        assertEquals((byte[]) terminal.key(), (byte[]) progress.key());
        assertEquals(decodeWitness((byte[]) terminal.value(), SHARD),
                new Witness(new Checkpoint(VERSION, SHARD, last.position(), "end", 4, Kind.SHARD_END), new Linked(prior)));
        assertEquals(terminal.sourceOffset(), records.get(0).sourceOffset());
        assertNotEquals(terminal.sourceOffset(), progress.sourceOffset());
    }

    @Test
    public void boundsIncludeWitnessPayloadAndAssemblyTime() {
        byte[] payload = {1};
        var event = new Output(SHARD, new Sequence("0010"), payload, payload);
        var witness = new Witness(new Checkpoint(VERSION, SHARD, event.position(), "next", 3, Kind.PROGRESS), Initial.INSTANCE);
        int bytes = 2 + encodeKey(SHARD).length + encodeWitness(witness).length;
        assertThrows(IllegalArgumentException.class, () -> batch(Initial.INSTANCE, List.of(event), new Limits(1, bytes, 10), 2));
        assertThrows(IllegalArgumentException.class, () -> batch(Initial.INSTANCE, List.of(event), new Limits(2, bytes - 1, 10), 2));
        assertThrows(IllegalArgumentException.class, () -> batch(Initial.INSTANCE, List.of(event), new Limits(2, bytes, 10), 12));
        var time = new AtomicInteger(8);
        assertThrows(IllegalArgumentException.class, () -> build("output", "control", SHARD, "next", 3,
                Initial.INSTANCE, false, List.of(event), new Limits(2, bytes, 10), 1, time::incrementAndGet));
        var records = batch(Initial.INSTANCE, List.of(event), new Limits(2, bytes, 10), 11);
        payload[0] = 7;
        assertEquals((byte[]) records.get(0).value(), new byte[]{1});
    }

    private static List<SourceRecord> batch(Link link, List<Output> outputs, Limits limits, long now) {
        return build("output", "control", SHARD, "next", 3, link, false, outputs, limits, 1, () -> now);
    }

    @Test
    public void constructsExactOrderedOutputAndMatchingWitness() {
        var previous = new Checkpoint(VERSION, SHARD, new Sequence("0009"), "previous", 2, Kind.PROGRESS);
        var link = new Linked(previous);
        var records = build("output", "control", SHARD, "next", 3, link, false,
                List.of(new Output(SHARD, new Sequence("0010"), new byte[]{1}, new byte[]{2}),
                        new Output(SHARD, new Sequence("0011"), new byte[]{3}, new byte[]{4})), LIMITS, 1, () -> 2);
        var checkpoint = new Checkpoint(VERSION, SHARD, new Sequence("0011"), "next", 3, Kind.PROGRESS);
        var witness = new Witness(checkpoint, link);
        assertEquals(records.size(), 3);
        var expectedPartition = SourcePositionCodec.encodePartition(
                new SourcePositionCodec.Partition(SHARD.streamIncarnation(), SHARD.shardId()));
        var checkpointBytes = encodeCheckpoint(checkpoint);
        var expectedOffset = Map.of("checkpoint", Base64.getUrlEncoder().withoutPadding().encodeToString(checkpointBytes));
        for (var record : records) {
            assertEquals(record.sourcePartition(), expectedPartition);
            assertEquals(record.sourceOffset(), expectedOffset);
            assertEquals(record.keySchema(), Schema.BYTES_SCHEMA);
            assertEquals(record.valueSchema(), Schema.BYTES_SCHEMA);
            assertNull(record.kafkaPartition());
            assertNull(record.timestamp());
            assertTrue(record.headers().isEmpty());
        }
        for (int i = 0; i < 2; i++) {
            assertEquals(records.get(i).topic(), "output");
            assertEquals((byte[]) records.get(i).key(), new byte[]{(byte) (2 * i + 1)});
            assertEquals((byte[]) records.get(i).value(), new byte[]{(byte) (2 * i + 2)});
        }
        var marker = records.get(records.size() - 1);
        assertEquals(marker.topic(), "control");
        assertEquals((byte[]) marker.key(), encodeKey(SHARD));
        assertEquals((byte[]) marker.value(), encodeWitness(witness));
        assertEquals(decodeWitness((byte[]) marker.value(), SHARD).checkpoint(),
                decodeCheckpoint(Base64.getUrlDecoder().decode((String) marker.sourceOffset().get("checkpoint")), SHARD));
        assertThrows(UnsupportedOperationException.class, records::clear);
    }
}
