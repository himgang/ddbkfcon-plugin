package io.github.himgang.ddbkfcon.coordination;

import io.github.himgang.ddbkfcon.coordination.CheckpointReconciler.Shard;
import io.github.himgang.ddbkfcon.coordination.CheckpointRecoveryAdapter.NonValue;
import io.github.himgang.ddbkfcon.coordination.CheckpointWireCodec.*;
import java.time.Duration;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.connect.storage.OffsetStorageReader;

/** Disposable-broker check that a real open transaction cannot make a committed witness look absent. */
public final class StoredCheckpointProbe {
    private static final Shard HIDDEN = new Shard("stream", "hidden");
    private static final Shard UNRELATED = new Shard("stream", "unrelated");
    private static final CheckpointWireCodec.Shard WIRE = new CheckpointWireCodec.Shard("stream", "hidden");

    private static final class Offsets implements OffsetStorageReader {
        private Map<String, ?> stored;
        @Override @SuppressWarnings("unchecked") public <T> Map<String, Object> offset(Map<String, T> partition) {
            return partition.get("partition").equals(io.github.himgang.ddbkfcon.connector.SourcePositionCodec.encodePartition(
                    new io.github.himgang.ddbkfcon.connector.SourcePositionCodec.Partition("stream", "hidden")).get("partition"))
                    ? (Map<String, Object>) stored : null;
        }
        @Override public <T> Map<Map<String, T>, Map<String, Object>> offsets(Collection<Map<String, T>> partitions) {
            throw new UnsupportedOperationException();
        }
    }

    private static KafkaProducer<byte[], byte[]> producer(String bootstrap, String id) {
        var producer = new KafkaProducer<>(Map.<String, Object>of("bootstrap.servers", bootstrap, "transactional.id", id),
                new ByteArraySerializer(), new ByteArraySerializer());
        producer.initTransactions();
        return producer;
    }

    private static Checkpoint checkpoint(String batch) {
        return new Checkpoint(1, WIRE, new Sequence("sequence-" + batch), batch, 1, Kind.PROGRESS);
    }

    private static void send(KafkaProducer<byte[], byte[]> producer, String topic, byte[] key, byte[] value) {
        producer.beginTransaction();
        producer.send(new ProducerRecord<>(topic, key, value));
        producer.flush();
    }

    private static void require(boolean condition, String message) {
        if (!condition) throw new AssertionError(message);
    }

    public static void main(String[] args) {
        String bootstrap = args[0];
        String topic = args[1];
        var wait = Duration.ofSeconds(3);
        var key = CheckpointWireCodec.encodeKey(WIRE);
        var first = checkpoint("1");
        var second = checkpoint("2");
        var offsets = new Offsets();
        try (var blocker = producer(bootstrap, "probe-blocker"); var writer = producer(bootstrap, "probe-writer");
                var naive = new KafkaConsumer<>(Map.<String, Object>of("bootstrap.servers", bootstrap,
                        "isolation.level", "read_committed"), new ByteArrayDeserializer(), new ByteArrayDeserializer());
                var reader = StoredCheckpointReader.open(Map.of("bootstrap.servers", bootstrap), topic,
                        Set.of(HIDDEN, UNRELATED), offsets)) {
            send(blocker, topic, new byte[]{0}, new byte[]{0});
            send(writer, topic, key, CheckpointWireCodec.encodeWitness(new Witness(first, Initial.INSTANCE)));
            writer.commitTransaction();
            var partition = new TopicPartition(topic, 0);
            require(naive.endOffsets(List.of(partition)).get(partition) == 0, "blocker did not hide the committed witness");
            var reads = reader.observe(wait);
            require(reads.get(HIDDEN).witness() == NonValue.UNAVAILABLE, "hidden committed witness: " + reads);
            require(reads.get(UNRELATED).witness() == NonValue.ABSENT, "unrelated shard was blocked: " + reads);

            blocker.abortTransaction();
            offsets.stored = CheckpointRecoveryAdapter.connectOffset(first);
            requireHead(reader, first, wait);

            send(writer, topic, key, CheckpointWireCodec.encodeWitness(new Witness(second, new Linked(first))));
            require(reader.observe(wait).get(HIDDEN).witness() == NonValue.UNAVAILABLE, "undecided successor was ignored");
            writer.abortTransaction();
            requireHead(reader, first, wait);
        }
        System.out.println("PASS: an open transaction makes a hidden committed witness unavailable, not absent; "
                + "unrelated shards and aborted successors are unaffected");
    }

    private static void requireHead(StoredCheckpointReader reader, Checkpoint expected, Duration wait) {
        var witness = CheckpointRecoveryAdapter.witness(reader.observe(wait).get(HIDDEN).witness(), HIDDEN);
        require(witness != null && CheckpointRecoveryAdapter.toWire(witness.checkpoint()).equals(expected),
                "unexpected head: " + witness);
    }
}
