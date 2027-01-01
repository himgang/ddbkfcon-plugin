/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.github.himgang.ddbkfcon.connector;

import java.nio.ByteBuffer;
import java.util.Base64;
import java.util.Collection;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.connect.json.JsonConverter;
import org.apache.kafka.connect.runtime.WorkerConfig;
import org.apache.kafka.connect.storage.OffsetBackingStore;
import org.apache.kafka.connect.storage.OffsetStorageWriter;
import org.apache.kafka.connect.util.Callback;

/** Fork entry point: capture the bytes actually sent by Connect's writer. */
public final class OffsetSerializationFork {
    private OffsetSerializationFork() { }

    public static void main(String[] args) throws Exception {
        JsonConverter converter = new JsonConverter();
        converter.configure(Map.of("schemas.enable", false), false);
        try {
            CaptureStore store = new CaptureStore();
            OffsetStorageWriter writer = new OffsetStorageWriter(store, "connector", converter, converter);
            writer.offset(SourcePositionCodec.encodePartition(new SourcePositionCodec.Partition("arn:stream", "shard-1")),
                    SourcePositionCodec.encodeOffset(new SourcePositionCodec.Offset("123")));
            if (!writer.beginFlush()) throw new AssertionError("flush did not start");
            Future<Void> flush = writer.doFlush((error, result) -> {
                if (error != null) throw new AssertionError(error);
            });
            flush.get(5, TimeUnit.SECONDS);
            if (store.values == null || store.values.size() != 1) throw new AssertionError("missing offset write");
            var entry = store.values.entrySet().iterator().next();
            System.out.println(Base64.getEncoder().encodeToString(bytes(entry.getKey())));
            System.out.println(Base64.getEncoder().encodeToString(bytes(entry.getValue())));
        } finally {
            converter.close();
        }
    }

    private static byte[] bytes(ByteBuffer buffer) {
        ByteBuffer copy = buffer.duplicate();
        byte[] result = new byte[copy.remaining()];
        copy.get(result);
        return result;
    }

    private static final class CaptureStore implements OffsetBackingStore {
        private Map<ByteBuffer, ByteBuffer> values;
        @Override public void start() { }
        @Override public void stop() { }
        @Override public void configure(WorkerConfig config) { }
        @Override public Set<Map<String, Object>> connectorPartitions(String name) { throw new UnsupportedOperationException(); }
        @Override public Future<Map<ByteBuffer, ByteBuffer>> get(Collection<ByteBuffer> keys) { throw new UnsupportedOperationException(); }
        @Override public Future<Void> set(Map<ByteBuffer, ByteBuffer> values, Callback<Void> callback) {
            this.values = values;
            callback.onCompletion(null, null);
            return CompletableFuture.completedFuture(null);
        }
    }
}
