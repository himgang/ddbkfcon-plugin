package io.github.himgang.ddbkfcon;

import java.nio.ByteBuffer;
import java.net.NetworkInterface;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.ExecutionException;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.errors.ProducerFencedException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.connect.json.JsonConverter;
import org.apache.kafka.connect.runtime.WorkerConfig;
import org.apache.kafka.connect.runtime.distributed.DistributedConfig;
import org.apache.kafka.connect.storage.KafkaOffsetBackingStore;
import org.apache.kafka.connect.util.TopicAdmin;
import org.testng.annotations.Test;
import static org.mockito.Mockito.*;
import static org.testng.Assert.*;

/** Explicitly invoked integration test: real Kafka clients and broker, no AWS. */
public class KafkaOffsetBrokerIT {
    @Test
    public void realStoreAndTransactionalVisibility() throws Exception {
        // A cluster ID is not an isolation boundary. Fail closed before any client exists.
        String ownNamespace = Files.readSymbolicLink(Path.of("/proc/self/ns/net")).toString();
        String hostNamespace = System.getProperty("offset.it.outside.netns");
        assertTrue(ownNamespace.matches("net:\\[\\d+\\]"), "Invalid process network namespace");
        assertNotNull(hostNamespace, "Run via scripts/test-offset-broker.sh");
        assertTrue(hostNamespace.matches("net:\\[\\d+\\]"), "Invalid outside network namespace");
        assertNotEquals(ownNamespace, hostNamespace, "Refusing to run in outside network namespace");
        List<NetworkInterface> interfaces = java.util.Collections.list(NetworkInterface.getNetworkInterfaces());
        assertEquals(interfaces.size(), 1, "Only loopback network interface is permitted");
        assertEquals(interfaces.get(0).getName(), "lo", "Only loopback network interface is permitted");
        assertTrue(interfaces.get(0).isLoopback(), "lo must be loopback");
        String bootstrap = System.getProperty("offset.it.bootstrap");
        assertNotNull(bootstrap, "Run via scripts/test-offset-broker.sh");
        assertTrue(bootstrap.matches("127\\.0\\.0\\.1:[0-9]{1,5}"), "Bootstrap must be loopback-only");
        int port = Integer.parseInt(bootstrap.substring(10));
        assertTrue(port > 0 && port <= 65535, "Invalid bootstrap port");
        String expectedClusterId = System.getProperty("offset.it.cluster.id");
        assertNotNull(expectedClusterId, "Expected disposable cluster ID is required");
        assertFalse(expectedClusterId.isBlank(), "Expected disposable cluster ID must not be blank");
        String topic = "offset-it-" + UUID.randomUUID();
        String fencingTopic = "fencing-it-" + UUID.randomUUID();
        Map<String, Object> common = Map.of("bootstrap.servers", bootstrap, "default.api.timeout.ms", "15000", "request.timeout.ms", "10000");
        // Read-only identity check must precede topic creation and all writes.
        try (Admin identity = Admin.create(common)) {
            assertEquals(identity.describeCluster().clusterId().get(15, TimeUnit.SECONDS), expectedClusterId,
                    "Refusing to write to an unexpected Kafka cluster");
        }
        try (Admin creator = Admin.create(common)) {
            creator.createTopics(List.of(new NewTopic(fencingTopic, 1, (short) 1)
                    .configs(Map.of("cleanup.policy", "delete")))).all().get(15, TimeUnit.SECONDS);
        }
        WorkerConfig config = mock(WorkerConfig.class);
        when(config.exactlyOnceSourceEnabled()).thenReturn(true);
        when(config.getInt(DistributedConfig.OFFSET_STORAGE_PARTITIONS_CONFIG)).thenReturn(1);
        when(config.getShort(DistributedConfig.OFFSET_STORAGE_REPLICATION_FACTOR_CONFIG)).thenReturn((short) 1);
        when(config.originals()).thenReturn(common);
        JsonConverter converter = new JsonConverter();
        converter.configure(Map.of("schemas.enable", false), true);
        byte[] keyBytes = converter.fromConnectData(topic, null, List.of("connector", Map.of("shard", "one")));
        ByteBuffer key = ByteBuffer.wrap(keyBytes);
        Map<String, Object> producerProps = new java.util.HashMap<>(common);
        producerProps.put("key.serializer", ByteArraySerializer.class);
        producerProps.put("value.serializer", ByteArraySerializer.class);
        Map<String, Object> consumerProps = new java.util.HashMap<>(common);
        consumerProps.put("key.deserializer", ByteArrayDeserializer.class);
        consumerProps.put("value.deserializer", ByteArrayDeserializer.class);
        consumerProps.put("auto.offset.reset", "earliest");
        consumerProps.put("enable.auto.commit", false);
        consumerProps.put("isolation.level", "read_committed");
        try (TopicAdmin admin = new TopicAdmin(common);
             KafkaProducer<byte[], byte[]> producer = new KafkaProducer<>(producerProps);
             KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(consumerProps)) {
            KafkaOffsetBackingStore store = KafkaOffsetBackingStore.readWriteStore(topic, producer, consumer, admin, converter);
            boolean configured = false;
            try {
                store.configure(config);
                configured = true;
                store.start();
                ByteBuffer first = ByteBuffer.wrap(new byte[]{1});
                store.set(Map.of(key, first), (e, v) -> {}).get(15, TimeUnit.SECONDS);
                assertEquals(store.get(List.of(key)).get(15, TimeUnit.SECONDS).get(key), first);
                Map<String, Object> txProps = new java.util.HashMap<>(producerProps);
                txProps.put("transactional.id", "offset-it-" + UUID.randomUUID());
                try (KafkaProducer<byte[], byte[]> tx = new KafkaProducer<>(txProps)) {
                    tx.initTransactions();
                    tx.beginTransaction();
                    tx.send(new ProducerRecord<>(topic, keyBytes, new byte[]{2})).get(15, TimeUnit.SECONDS);
                    tx.abortTransaction();
                    assertEquals(store.get(List.of(key)).get(15, TimeUnit.SECONDS).get(key), first, "aborted offset must remain invisible");
                    tx.beginTransaction();
                    tx.send(new ProducerRecord<>(topic, keyBytes, new byte[]{3})).get(15, TimeUnit.SECONDS);
                    tx.commitTransaction();
                    assertEquals(store.get(List.of(key)).get(15, TimeUnit.SECONDS).get(key), ByteBuffer.wrap(new byte[]{3}), "committed offset must become visible");
                }

                // Replacement with the same transactional ID fences the old producer.
                byte[] fencedKeyBytes = converter.fromConnectData(topic, null, List.of("connector", Map.of("shard", "fenced")));
                byte[] outputKey = converter.fromConnectData(topic, null, List.of("connector", Map.of("shard", "output-" + UUID.randomUUID())));
                Map<String, Object> replacementProps = new java.util.HashMap<>(producerProps);
                replacementProps.put("transactional.id", "fence-it-" + UUID.randomUUID());
                try (KafkaProducer<byte[], byte[]> old = new KafkaProducer<>(replacementProps);
                     KafkaProducer<byte[], byte[]> replacement = new KafkaProducer<>(replacementProps)) {
                    old.initTransactions();
                    old.beginTransaction();
                    old.send(new ProducerRecord<>(fencingTopic, outputKey, new byte[]{10})).get(15, TimeUnit.SECONDS);
                    old.send(new ProducerRecord<>(fencingTopic, fencedKeyBytes, new byte[]{4})).get(15, TimeUnit.SECONDS);
                    replacement.initTransactions();
                    replacement.beginTransaction();
                    replacement.send(new ProducerRecord<>(fencingTopic, outputKey, new byte[]{11})).get(15, TimeUnit.SECONDS);
                    replacement.send(new ProducerRecord<>(fencingTopic, fencedKeyBytes, new byte[]{5})).get(15, TimeUnit.SECONDS);
                    replacement.commitTransaction();
                    expectThrows(ProducerFencedException.class, old::commitTransaction);
                    try {
                        old.send(new ProducerRecord<>(fencingTopic, fencedKeyBytes, new byte[]{8})).get(15, TimeUnit.SECONDS);
                        fail("fenced producer must not send");
                    } catch (ProducerFencedException expected) {
                        // send can fail synchronously
                    } catch (ExecutionException expected) {
                        assertTrue(expected.getCause() instanceof ProducerFencedException,
                                "send future must fail with ProducerFencedException: " + expected.getCause());
                    }
                    // The delete-policy topic preserves the aborted records as a control.
                    assertEquals(scan(fencingTopic, consumerProps, "read_uncommitted", outputKey, fencedKeyBytes),
                            List.of("output:10", "offset:4", "output:11", "offset:5"), "physical log must contain old and replacement markers");
                    assertEquals(scan(fencingTopic, consumerProps, "read_committed", outputKey, fencedKeyBytes),
                            List.of("output:11", "offset:5"), "committed log must contain only replacement markers");
                }

                // Different IDs model reassignment to a different task ID, not Connect ownership.
                byte[] sharedBytes = converter.fromConnectData(topic, null, List.of("connector", Map.of("shard", "shared")));
                Map<String, Object> aProps = new java.util.HashMap<>(producerProps);
                Map<String, Object> bProps = new java.util.HashMap<>(producerProps);
                aProps.put("transactional.id", "task-a-" + UUID.randomUUID());
                bProps.put("transactional.id", "task-b-" + UUID.randomUUID());
                try (KafkaProducer<byte[], byte[]> a = new KafkaProducer<>(aProps);
                     KafkaProducer<byte[], byte[]> b = new KafkaProducer<>(bProps)) {
                    a.initTransactions();
                    a.beginTransaction();
                    a.send(new ProducerRecord<>(fencingTopic, sharedBytes, new byte[]{6})).get(15, TimeUnit.SECONDS);
                    b.initTransactions();
                    b.beginTransaction();
                    b.send(new ProducerRecord<>(fencingTopic, sharedBytes, new byte[]{7})).get(15, TimeUnit.SECONDS);
                    b.commitTransaction();
                    a.commitTransaction();
                    // The backing store is a latest-value cache; inspect the committed log instead.
                    KafkaConsumer<byte[], byte[]> reader = new KafkaConsumer<>(consumerProps);
                    try {
                        TopicPartition partition = new TopicPartition(fencingTopic, 0);
                        reader.assign(List.of(partition));
                        reader.seekToBeginning(List.of(partition));
                        List<ByteBuffer> values = new ArrayList<>();
                        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
                        while (values.size() < 2 && System.nanoTime() < deadline) {
                            reader.poll(Duration.ofMillis(250)).forEach(record -> {
                                if (Arrays.equals(record.key(), sharedBytes)) {
                                    values.add(ByteBuffer.wrap(record.value()));
                                }
                            });
                        }
                        assertEquals(values, List.of(ByteBuffer.wrap(new byte[]{6}), ByteBuffer.wrap(new byte[]{7})),
                                "both same-key writes must be visible in the read_committed log");
                    } finally {
                        reader.close(Duration.ofSeconds(15));
                    }
                }
            } finally { if (configured) store.stop(); }
        }
    }
    private static List<String> scan(String topic, Map<String, Object> props, String isolation,
                                     byte[] outputKey, byte[] offsetKey) {
        Map<String, Object> readerProps = new java.util.HashMap<>(props);
        readerProps.put("isolation.level", isolation);
        try (KafkaConsumer<byte[], byte[]> reader = new KafkaConsumer<>(readerProps)) {
            TopicPartition partition = new TopicPartition(topic, 0);
            reader.assign(List.of(partition));
            reader.seekToBeginning(List.of(partition));
            assertEquals(reader.position(partition, Duration.ofSeconds(15)), 0L, "scan must start at beginning");
            long end = reader.endOffsets(List.of(partition), Duration.ofSeconds(15)).get(partition);
            List<String> records = new ArrayList<>();
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
            while (reader.position(partition, Duration.ofSeconds(15)) < end && System.nanoTime() < deadline) {
                reader.poll(Duration.ofMillis(250)).forEach(record -> {
                    String key = Arrays.equals(record.key(), outputKey) ? "output"
                            : Arrays.equals(record.key(), offsetKey) ? "offset" : "unexpected";
                    records.add(key + ":" + (record.value() == null || record.value().length != 1
                            ? "invalid" : Byte.toUnsignedInt(record.value()[0])));
                });
            }
            assertTrue(reader.position(partition, Duration.ofSeconds(15)) >= end, isolation + " scan timed out");
            return records;
        }
    }

}
