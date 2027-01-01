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

import static org.testng.Assert.*;

import java.util.HashMap;
import java.util.Map;
import org.apache.kafka.connect.json.JsonConverter;
import org.apache.kafka.connect.data.SchemaAndValue;
import org.testng.annotations.Test;

public class SourcePositionCodecTest {
    private static final SourcePositionCodec.Partition PARTITION =
            new SourcePositionCodec.Partition("arn:aws:dynamodb:region:account:table/t/stream/first", " shard-1 ");
    private static final SourcePositionCodec.Offset OFFSET =
            new SourcePositionCodec.Offset("9".repeat(1000));

    @Test
    public void roundTripAndValueSemantics() {
        var partitionMap = SourcePositionCodec.encodePartition(PARTITION);
        var offsetMap = SourcePositionCodec.encodeOffset(OFFSET);
        assertEquals(partitionMap, Map.of("partition", "1.YXJuOmF3czpkeW5hbW9kYjpyZWdpb246YWNjb3VudDp0YWJsZS90L3N0cmVhbS9maXJzdA.IHNoYXJkLTEg"));
        assertEquals(offsetMap, Map.of("version", "1", "sequence_number", OFFSET.sequenceNumber()));
        assertEquals(SourcePositionCodec.decodePartition(partitionMap), PARTITION);
        assertEquals(SourcePositionCodec.decodeOffset(offsetMap), OFFSET);
        assertEquals(SourcePositionCodec.decodePartition(partitionMap).hashCode(), PARTITION.hashCode());
        assertNotEquals(PARTITION, new SourcePositionCodec.Partition(PARTITION.streamArn() + "-recreated", PARTITION.shardId()));
        assertNotEquals(OFFSET, new SourcePositionCodec.Offset("9"));
        assertThrows(UnsupportedOperationException.class, () -> partitionMap.put("shard_id", "other"));
        assertThrows(UnsupportedOperationException.class, () -> offsetMap.clear());
        var mutable = new HashMap<String, Object>(partitionMap);
        var decoded = SourcePositionCodec.decodePartition(mutable);
        mutable.put("shard_id", "changed");
        assertEquals(decoded, PARTITION);
    }

    @Test
    public void rejectsMalformedMapsAndWrongKinds() {
        assertThrows(IllegalArgumentException.class, () -> SourcePositionCodec.decodePartition(null));
        assertThrows(IllegalArgumentException.class, () -> SourcePositionCodec.decodeOffset(null));
        assertThrows(IllegalArgumentException.class, () -> SourcePositionCodec.encodePartition(null));
        assertThrows(IllegalArgumentException.class, () -> SourcePositionCodec.encodeOffset(null));
        assertThrows(IllegalArgumentException.class, () -> SourcePositionCodec.decodePartition(SourcePositionCodec.encodeOffset(OFFSET)));
        assertThrows(IllegalArgumentException.class, () -> SourcePositionCodec.decodeOffset(SourcePositionCodec.encodePartition(PARTITION)));
        for (boolean partition : new boolean[] {true, false}) {
            Map<String, Object> valid = new HashMap<>(partition ? SourcePositionCodec.encodePartition(PARTITION) : SourcePositionCodec.encodeOffset(OFFSET));
            for (String key : valid.keySet()) {
                var missing = new HashMap<>(valid); missing.remove(key);
                reject(partition, missing);
                for (Object invalid : new Object[] {null, 1, true, "", " \t\n", "\u2003\u00a0"}) {
                    var wrong = new HashMap<>(valid); wrong.put(key, invalid);
                    reject(partition, wrong);
                }
            }
            var extra = new HashMap<>(valid); extra.put("extra", "value"); reject(partition, extra);
            var future = new HashMap<>(valid); future.put("version", "2"); reject(partition, future);
            var nullKey = new HashMap<>(valid); nullKey.put(null, "value"); reject(partition, nullKey);
        }
        assertThrows(IllegalArgumentException.class, () -> new SourcePositionCodec.Partition(null, "shard"));
        assertThrows(IllegalArgumentException.class, () -> new SourcePositionCodec.Partition("arn", " "));
        assertThrows(IllegalArgumentException.class, () -> new SourcePositionCodec.Offset(null));
        assertThrows(IllegalArgumentException.class, () -> new SourcePositionCodec.Offset("\u00a0"));
    }

    @Test
    public void rejectsNoncanonicalAndInvalidUnicode() {
        for (String token : new String[] {"2.YQ.Yg", "1.YQ==.Yg", "1.YR.Yg", "1._w.Yg", "1.77-9.Yg.", "1..Yg", "1.IA.Yg", "1.YQ.Yg+"}) {
            assertThrows(IllegalArgumentException.class, () -> SourcePositionCodec.decodePartition(Map.of("partition", token)));
        }
        assertThrows(IllegalArgumentException.class, () -> SourcePositionCodec.decodePartition(Map.of("version", "1", "stream_arn", "a", "shard_id", "b")));
        assertThrows(IllegalArgumentException.class, () -> new SourcePositionCodec.Partition("\ud800", "b"));
        assertThrows(IllegalArgumentException.class, () -> new SourcePositionCodec.Partition("a", "\udc00"));
        var unicode = new SourcePositionCodec.Partition(" a.😀 ", "é.分");
        assertEquals(SourcePositionCodec.decodePartition(SourcePositionCodec.encodePartition(unicode)), unicode);
        assertNotEquals(SourcePositionCodec.encodePartition(new SourcePositionCodec.Partition("a.b", "c")),
                SourcePositionCodec.encodePartition(new SourcePositionCodec.Partition("a", "b.c")));
    }

    private static void reject(boolean partition, Map<String, ?> map) {
        assertThrows(IllegalArgumentException.class, () -> {
            if (partition) SourcePositionCodec.decodePartition(map);
            else SourcePositionCodec.decodeOffset(map);
        });
    }

    @Test
    public void jsonConverterSchemalessRoundTrip() {
        JsonConverter converter = new JsonConverter();
        converter.configure(Map.of("schemas.enable", false), false);
        try {
            assertEquals(SourcePositionCodec.decodePartition(convert(converter, SourcePositionCodec.encodePartition(PARTITION))), PARTITION);
            assertEquals(SourcePositionCodec.decodeOffset(convert(converter, SourcePositionCodec.encodeOffset(OFFSET))), OFFSET);
        } finally {
            converter.close();
        }
    }

    @Test
    public void writerSerializesCanonicalBytesAcrossJvmRestarts() throws Exception {
        byte[] expectedKey = "[\"connector\",{\"partition\":\"1.YXJuOnN0cmVhbQ.c2hhcmQtMQ\"}]".getBytes(java.nio.charset.StandardCharsets.UTF_8);
        byte[] expectedValue = "{\"version\":\"1\",\"sequence_number\":\"123\"}".getBytes(java.nio.charset.StandardCharsets.UTF_8);
        String classpath = System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));
        String javaExecutable = java.nio.file.Path.of(System.getProperty("java.home"), "bin", "java").toString();
        for (int i = 0; i < 8; i++) {
            // A file avoids a full stdout pipe blocking the child while we wait for it.
            java.nio.file.Path outputFile = java.nio.file.Files.createTempFile("offset-fork-", ".out");
            try {
                Process process = new ProcessBuilder(javaExecutable, "-cp", classpath, OffsetSerializationFork.class.getName())
                        .redirectOutput(outputFile.toFile()).redirectError(ProcessBuilder.Redirect.INHERIT).start();
                Throwable failure = null;
                try {
                    boolean completed = process.waitFor(20, java.util.concurrent.TimeUnit.SECONDS);
                    String output = java.nio.file.Files.readString(outputFile).trim();
                    assertTrue(completed, "fork " + i + " timed out; output: " + output);
                    assertEquals(process.exitValue(), 0, "fork " + i + " failed: " + output);
                    String[] lines = output.split("\\R");
                    assertEquals(lines.length, 2, output);
                    assertEquals(java.util.Base64.getDecoder().decode(lines[0]), expectedKey, "partition key bytes, fork " + i);
                    assertEquals(java.util.Base64.getDecoder().decode(lines[1]), expectedValue, "offset value bytes, fork " + i);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    failure = e;
                    throw e;
                } catch (Throwable t) {
                    failure = t;
                    throw t;
                } finally {
                    try {
                        terminateFork(process, i);
                    } catch (Throwable cleanupFailure) {
                        if (failure != null) failure.addSuppressed(cleanupFailure);
                        else throw cleanupFailure;
                    }
                }
            } finally {
                java.nio.file.Files.deleteIfExists(outputFile);
            }
        }
    }

    private static void terminateFork(Process process, int fork) throws InterruptedException {
        boolean interrupted = Thread.interrupted();
        try {
            process.destroy();
            long deadline = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(2);
            while (process.isAlive() && System.nanoTime() < deadline) {
                try {
                    process.waitFor(Math.max(1, deadline - System.nanoTime()), java.util.concurrent.TimeUnit.NANOSECONDS);
                } catch (InterruptedException e) {
                    interrupted = true;
                }
            }
            if (process.isAlive()) {
                process.destroyForcibly();
                deadline = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(2);
                while (process.isAlive() && System.nanoTime() < deadline) {
                    try {
                        process.waitFor(Math.max(1, deadline - System.nanoTime()), java.util.concurrent.TimeUnit.NANOSECONDS);
                    } catch (InterruptedException e) {
                        interrupted = true;
                    }
                }
            }
            assertFalse(process.isAlive(), "fork " + fork + " could not be terminated");
            if (interrupted) throw new InterruptedException("interrupted while cleaning up fork " + fork);
        } finally {
            if (interrupted) Thread.currentThread().interrupt();
        }
    }

    @SuppressWarnings("unchecked")
    private static Map<String, ?> convert(JsonConverter converter, Map<String, String> map) {
        byte[] bytes = converter.fromConnectData("offsets", null, map);
        SchemaAndValue result = converter.toConnectData("offsets", bytes);
        assertNull(result.schema());
        assertTrue(result.value() instanceof Map);
        return (Map<String, ?>) result.value();
    }
}
