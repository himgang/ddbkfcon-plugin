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
package org.example.ddbkfcon.connector;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;

/** Pure, fail-closed codec for tentative v1 Connect source positions. */
public final class SourcePositionCodec {
    private static final String VERSION = "1";
    private static final Set<String> PARTITION_KEYS = Set.of("version", "stream_arn", "shard_id");
    private static final Set<String> OFFSET_KEYS = Set.of("version", "sequence_number");

    private SourcePositionCodec() { }

    /** Exact stream incarnation and shard identity, without normalization. */
    public record Partition(String streamArn, String shardId) {
        public Partition {
            requireNonblank(streamArn, "stream_arn");
            requireNonblank(shardId, "shard_id");
        }
    }

    /** Opaque sequence number: no ordering or numeric interpretation is implied. */
    public record Offset(String sequenceNumber) {
        public Offset {
            requireNonblank(sequenceNumber, "sequence_number");
        }
    }

    public static Map<String, String> encodePartition(Partition partition) {
        if (partition == null) throw new IllegalArgumentException("partition is null");
        Map<String, String> fields = new LinkedHashMap<>();
        fields.put("version", VERSION);
        fields.put("stream_arn", partition.streamArn());
        fields.put("shard_id", partition.shardId());
        return Collections.unmodifiableMap(fields);
    }

    public static Partition decodePartition(Map<String, ?> map) {
        validateKeysAndVersion(map, PARTITION_KEYS);
        return new Partition(stringField(map, "stream_arn"), stringField(map, "shard_id"));
    }

    public static Map<String, String> encodeOffset(Offset offset) {
        if (offset == null) throw new IllegalArgumentException("offset is null");
        Map<String, String> fields = new LinkedHashMap<>();
        fields.put("version", VERSION);
        fields.put("sequence_number", offset.sequenceNumber());
        return Collections.unmodifiableMap(fields);
    }

    public static Offset decodeOffset(Map<String, ?> map) {
        validateKeysAndVersion(map, OFFSET_KEYS);
        return new Offset(stringField(map, "sequence_number"));
    }

    private static void validateKeysAndVersion(Map<String, ?> map, Set<String> keys) {
        if (map == null || !map.keySet().equals(keys)) {
            throw new IllegalArgumentException("position fields do not match v1 contract");
        }
        if (!VERSION.equals(stringField(map, "version"))) {
            throw new IllegalArgumentException("unsupported position version");
        }
    }

    private static String stringField(Map<String, ?> map, String key) {
        Object value = map.get(key);
        if (!(value instanceof String string)) {
            throw new IllegalArgumentException(key + " must be a string");
        }
        return string;
    }

    private static void requireNonblank(String value, String field) {
        if (value == null || value.isEmpty() || value.codePoints().allMatch(
                c -> Character.isWhitespace(c) || Character.isSpaceChar(c))) {
            throw new IllegalArgumentException(field + " must be nonblank");
        }
    }
}
