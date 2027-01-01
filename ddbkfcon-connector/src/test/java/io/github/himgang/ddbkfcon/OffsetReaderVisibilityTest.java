package io.github.himgang.ddbkfcon;

import java.nio.ByteBuffer;
import java.util.Collection;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.kafka.connect.json.JsonConverter;
import org.apache.kafka.connect.runtime.WorkerConfig;
import org.apache.kafka.connect.storage.OffsetBackingStore;
import org.apache.kafka.connect.storage.OffsetStorageReaderImpl;
import org.apache.kafka.connect.storage.OffsetStorageWriter;
import org.apache.kafka.connect.util.Callback;
import org.testng.annotations.Test;
import static org.testng.Assert.*;

/** Actual Connect reader/writer with a controlled, non-durable backing store, not a worker or broker test. */
public class OffsetReaderVisibilityTest {
    private static final Map<String, String> PARTITION = Map.of("shard", "one");

    private static final class ControlledStore implements OffsetBackingStore {
        private final Map<ByteBuffer, ByteBuffer> written = new HashMap<>();
        private Map<ByteBuffer, ByteBuffer> visible = new HashMap<>();
        private boolean autoPublish = true;
        private int gets;

        @Override public void start() { }
        @Override public void stop() { }
        @Override public void configure(WorkerConfig config) { }
        @Override public Set<Map<String, Object>> connectorPartitions(String connectorName) {
            throw new UnsupportedOperationException();
        }
        @Override public Future<Map<ByteBuffer, ByteBuffer>> get(Collection<ByteBuffer> keys) {
            gets++;
            Map<ByteBuffer, ByteBuffer> result = new HashMap<>();
            for (ByteBuffer key : keys) {
                if (visible.containsKey(key)) result.put(key, visible.get(key));
            }
            return CompletableFuture.completedFuture(result);
        }
        @Override public Future<Void> set(Map<ByteBuffer, ByteBuffer> values, Callback<Void> callback) {
            written.putAll(values);
            if (autoPublish) publish();
            callback.onCompletion(null, null);
            return CompletableFuture.completedFuture(null);
        }
        private void publish() { visible = new HashMap<>(written); }
    }

    private static void flush(OffsetStorageWriter writer, long sequence) throws Exception {
        writer.offset(PARTITION, Map.of("sequence", sequence));
        assertTrue(writer.beginFlush());
        AtomicReference<Throwable> failure = new AtomicReference<>();
        boolean[] called = {false};
        Future<Void> future = writer.doFlush((error, result) -> { called[0] = true; failure.set(error); });
        assertNotNull(future);
        future.get(5, TimeUnit.SECONDS);
        assertTrue(called[0], "flush callback must complete");
        assertNull(failure.get());
    }

    @Test
    public void existingReaderFetchesAgainButCannotOvercomeStaleStore() throws Exception {
        ControlledStore store = new ControlledStore();
        JsonConverter converter = new JsonConverter();
        converter.configure(Map.of("schemas.enable", false), false);
        OffsetStorageReaderImpl reader = new OffsetStorageReaderImpl(store, "connector", converter, converter);
        OffsetStorageWriter writer = new OffsetStorageWriter(store, "connector", converter, converter);
        try {
            assertNull(reader.offset(PARTITION));
            flush(writer, 1L);
            assertEquals(reader.offset(PARTITION), Map.of("sequence", 1L));
            flush(writer, 2L);
            assertEquals(reader.offset(PARTITION), Map.of("sequence", 2L));
            store.autoPublish = false;
            flush(writer, 3L);
            assertEquals(reader.offset(PARTITION), Map.of("sequence", 2L), "reader reflects stale store view");
            store.publish();
            assertEquals(reader.offset(PARTITION), Map.of("sequence", 3L));
            assertEquals(store.gets, 5, "each read must consult the backing store");
        } finally {
            reader.close();
            converter.close();
            store.stop();
        }
    }
}
