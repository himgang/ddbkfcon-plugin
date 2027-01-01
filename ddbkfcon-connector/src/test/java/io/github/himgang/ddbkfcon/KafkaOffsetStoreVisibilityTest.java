package io.github.himgang.ddbkfcon;

import java.nio.ByteBuffer;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.connect.json.JsonConverter;
import org.apache.kafka.connect.storage.KafkaOffsetBackingStore;
import org.apache.kafka.connect.util.Callback;
import org.apache.kafka.connect.util.KafkaBasedLog;
import org.testng.annotations.Test;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;
import static org.testng.Assert.*;

/** Store behavior with a controlled log: this is not a Kafka broker or transaction test. */
public class KafkaOffsetStoreVisibilityTest {
    private static class Store extends KafkaOffsetBackingStore {
        Store(KafkaBasedLog<byte[], byte[]> log, JsonConverter converter) {
            super(() -> null, () -> "test", converter);
            offsetLog = log;
        }
        void consume(byte[] key, byte[] value) {
            consumedCallback.onCompletion(null, new ConsumerRecord<>("offsets", 0, 0L, key, value));
        }
    }

    @Test
    public void readWaitsForLogAndReturnsConsumedCacheNotProducerAcknowledgement() throws Exception {
        @SuppressWarnings("unchecked") KafkaBasedLog<byte[], byte[]> log = mock(KafkaBasedLog.class);
        JsonConverter converter = new JsonConverter();
        converter.configure(Map.of("schemas.enable", false), true);
        Store store = new Store(log, converter);
        byte[] keyBytes = converter.fromConnectData("offsets", null, List.of("connector", Map.of("shard", "one")));
        ByteBuffer key = ByteBuffer.wrap(keyBytes);
        ByteBuffer oldValue = ByteBuffer.wrap(new byte[] {1});
        ByteBuffer newValue = ByteBuffer.wrap(new byte[] {2});
        AtomicReference<Callback<Void>> readCallback = new AtomicReference<>();
        doAnswer(inv -> { readCallback.set(inv.getArgument(0)); return null; }).when(log).readToEnd(any(Callback.class));
        doAnswer(inv -> { org.apache.kafka.clients.producer.Callback cb = inv.getArgument(2); cb.onCompletion(null, null); return null; })
                .when(log).send(any(), any(), any(org.apache.kafka.clients.producer.Callback.class));
        store.consume(keyBytes, oldValue.array());
        Future<Void> written = store.set(Map.of(key, newValue), (error, ignored) -> assertNull(error));
        // Kafka's SetCallbackFuture timed get can reach wait(0), so it is not a hard bound.
        // The connector POM's Surefire forkedProcessTimeoutInSeconds=120 is the process backstop.
        written.get(1, TimeUnit.SECONDS);
        Future<Map<ByteBuffer, ByteBuffer>> first = store.get(List.of(key));
        assertFalse(first.isDone());
        readCallback.get().onCompletion(null, null);
        assertEquals(first.get(1, TimeUnit.SECONDS).get(key), oldValue);
        Future<Map<ByteBuffer, ByteBuffer>> second = store.get(List.of(key));
        store.consume(keyBytes, newValue.array());
        readCallback.get().onCompletion(null, null);
        assertEquals(second.get(1, TimeUnit.SECONDS).get(key), newValue);
        Future<Map<ByteBuffer, ByteBuffer>> third = store.get(List.of(key));
        store.consume(keyBytes, null);
        readCallback.get().onCompletion(null, null);
        assertNull(third.get(1, TimeUnit.SECONDS).get(key));
        verify(log, times(3)).readToEnd(any(Callback.class));
    }
}
