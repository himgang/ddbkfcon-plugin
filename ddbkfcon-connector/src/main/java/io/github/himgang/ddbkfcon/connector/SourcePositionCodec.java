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
import java.nio.CharBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;

/** Pure, fail-closed codec for tentative v1 Connect source positions. */
public final class SourcePositionCodec {
    private static final String VERSION = "1";
    private static final Set<String> PARTITION_KEYS = Set.of("partition");
    private static final Set<String> OFFSET_KEYS = Set.of("version", "sequence_number");

    private SourcePositionCodec() { }

    /** Exact stream incarnation and shard identity, without normalization. */
    public record Partition(String streamArn, String shardId) {
        public Partition {
            requireNonblank(streamArn, "stream_arn");
            requireNonblank(shardId, "shard_id");
            utf8(streamArn);
            utf8(shardId);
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
        return Map.of("partition", VERSION + "." + encodeComponent(partition.streamArn())
                + "." + encodeComponent(partition.shardId()));
    }

    public static Partition decodePartition(Map<String, ?> map) {
        if (map == null || !map.keySet().equals(PARTITION_KEYS)) {
            throw new IllegalArgumentException("partition fields do not match v1 contract");
        }
        String[] parts = stringField(map, "partition").split("\\.", -1);
        if (parts.length != 3 || !VERSION.equals(parts[0])) {
            throw new IllegalArgumentException("unsupported or malformed partition version");
        }
        return new Partition(decodeComponent(parts[1]), decodeComponent(parts[2]));
    }

    private static byte[] utf8(String value) {
        try {
            ByteBuffer bytes = StandardCharsets.UTF_8.newEncoder()
                    .onMalformedInput(CodingErrorAction.REPORT).onUnmappableCharacter(CodingErrorAction.REPORT)
                    .encode(CharBuffer.wrap(value));
            byte[] result = new byte[bytes.remaining()];
            bytes.get(result);
            return result;
        } catch (CharacterCodingException e) {
            throw new IllegalArgumentException("invalid UTF-16 partition component", e);
        }
    }

    private static String encodeComponent(String value) {
        return Base64.getUrlEncoder().withoutPadding().encodeToString(utf8(value));
    }

    private static String decodeComponent(String value) {
        try {
            byte[] bytes = Base64.getUrlDecoder().decode(value);
            if (!Base64.getUrlEncoder().withoutPadding().encodeToString(bytes).equals(value)) {
                throw new IllegalArgumentException("noncanonical base64url component");
            }
            return StandardCharsets.UTF_8.newDecoder()
                    .onMalformedInput(CodingErrorAction.REPORT).onUnmappableCharacter(CodingErrorAction.REPORT)
                    .decode(ByteBuffer.wrap(bytes)).toString();
        } catch (IllegalArgumentException | CharacterCodingException e) {
            throw new IllegalArgumentException("invalid partition component", e);
        }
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
