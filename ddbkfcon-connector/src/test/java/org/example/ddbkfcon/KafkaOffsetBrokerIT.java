package org.example.ddbkfcon;

import java.nio.ByteBuffer;
import java.net.NetworkInterface;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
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
        Map<String, Object> common = Map.of("bootstrap.servers", bootstrap, "default.api.timeout.ms", "15000", "request.timeout.ms", "10000");
        // Read-only identity check must precede topic creation and all writes.
        try (Admin identity = Admin.create(common)) {
            assertEquals(identity.describeCluster().clusterId().get(15, TimeUnit.SECONDS), expectedClusterId,
                    "Refusing to write to an unexpected Kafka cluster");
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
            } finally { if (configured) store.stop(); }
        }
    }
}
