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

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.himgang.ddbkfcon.coordination.ShardLedger.Delivery;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;

/** Compares the Kafka topic with a {@link TestWriter} journal: every confirmed change, in order for each key, with the
 * right images. With exactly-once delivery a repeated change is an error. With at-least-once it is counted, and only the
 * first delivery of each change must be in order. Exit status 0 means complete, 1 means a contradiction, and 3 means
 * only that the newest changes are not there yet. */
public final class OutputCheck {
    private static final Duration TIMEOUT = Duration.ofSeconds(60);
    private static final ObjectMapper JSON = new ObjectMapper();

    private final Path journal;
    private final boolean repeats;
    private final String run;
    private final long[] confirmed;
    private final long[] seen;
    private final List<Long> delays = new ArrayList<>();
    private long earliest = Long.MAX_VALUE;
    private long latest = Long.MIN_VALUE;
    private long other;
    private long repeated;

    private OutputCheck(Path file, boolean repeats) throws IOException {
        journal = file;
        this.repeats = repeats;
        var header = lines().get(0).split(" ");
        run = header[1];
        confirmed = new long[Integer.parseInt(header[2])];
        seen = new long[confirmed.length];
    }

    /** The writer may still be running, so ignore a line it has not finished. */
    private List<String> lines() throws IOException {
        var text = Files.readString(journal);
        return text.substring(0, text.lastIndexOf('\n')).lines().toList();
    }

    private void loadConfirmed() throws IOException {
        var journal = lines();
        for (var line : journal.subList(1, journal.size())) {
            var parts = line.split(" ");
            int key = Integer.parseInt(parts[0]);
            long change = Long.parseLong(parts[1]);
            require(change == confirmed[key] + 1, "the journal is damaged at " + line);
            confirmed[key] = change;
        }
    }

    public static void main(String[] args) throws IOException {
        if (args.length != 2) {
            System.err.println("Usage: OutputCheck <connector.properties> <journal file>");
            System.exit(2);
        }
        var startup = StartupConfig.parse(SupervisedSource.load(Path.of(args[0])));
        var settings = new HashMap<String, Object>(startup.client());
        settings.put("isolation.level", "read_committed");
        settings.put("enable.auto.commit", "false");
        settings.put("allow.auto.create.topics", "false");
        var topic = startup.deployment().dataTopic();
        var check = new OutputCheck(Path.of(args[1]), startup.deployment().delivery() == Delivery.AT_LEAST_ONCE);
        try (var consumer = new KafkaConsumer<>(settings, new ByteArrayDeserializer(), new ByteArrayDeserializer())) {
            System.exit(check.read(consumer, topic));
        } catch (IllegalStateException contradiction) {
            System.out.println("FAILED: " + contradiction.getMessage());
            System.exit(1);
        }
    }

    private int read(KafkaConsumer<byte[], byte[]> consumer, String topic) throws IOException {
        var partitions = consumer.partitionsFor(topic).stream().map(p -> new TopicPartition(topic, p.partition())).toList();
        consumer.assign(partitions);
        consumer.seekToBeginning(partitions);
        var ends = consumer.endOffsets(partitions);
        long deadline = System.nanoTime() + TIMEOUT.toNanos();
        while (!ends.entrySet().stream().allMatch(end -> consumer.position(end.getKey()) >= end.getValue())) {
            require(System.nanoTime() < deadline, "the topic could not be read to its end within a minute without progress");
            for (var record : consumer.poll(Duration.ofMillis(500))) {
                deadline = System.nanoTime() + TIMEOUT.toNanos();
                accept(JSON.readTree(record.value()), record.timestamp());
            }
        }
        // Only now: read earlier, a journal still being written would lack changes that are already in Kafka.
        loadConfirmed();
        long total = 0;
        long missing = 0;
        for (int key = 0; key < seen.length; key++) {
            // A change can be made just before the writer stops, without being confirmed.
            require(seen[key] <= confirmed[key] + 1, "key " + key + " has changes the writer never made");
            total += seen[key];
            missing += Math.max(0, confirmed[key] - seen[key]);
        }
        if (!delays.isEmpty()) {
            delays.sort(null);
            System.out.println("Delay from write to Kafka in ms: median " + delays.get(delays.size() / 2) + ", highest " + delays.get(delays.size() - 1));
            System.out.println("Creation time minus the writer's clock in ms: " + earliest + " to " + latest);
        }
        if (other > 0) System.out.println("Ignored " + other + " events of other runs");
        System.out.println((missing == 0 ? "COMPLETE: " : "INCOMPLETE: " + missing + " confirmed changes missing, ")
                + total + " changes, " + (repeats ? "in order, and " + repeated + " repeated deliveries" : "each once and in order"));
        return missing == 0 ? 0 : 3;
    }

    private void accept(JsonNode event, long timestamp) {
        var before = event.get("before");
        var after = event.get("after");
        var image = after.isNull() ? before : after;
        var id = image.at("/id/data").asText().split("/");
        if (!id[0].equals(run)) {
            other++;
            return;
        }
        int key = Integer.parseInt(id[1]);
        long change = after.isNull() ? sequence(before) + 1 : sequence(after);
        long expected = seen[key] + 1;
        var where = "key " + key + ", change " + change;
        require(change >= expected || repeats && change > 0, "duplicated or reordered: " + where + " after " + seen[key]);
        require(change <= expected, "lost: " + where + " follows " + seen[key]);
        boolean absent = TestWriter.absentBefore(change);
        require(event.get("op").asText().equals(TestWriter.removes(change) ? "d" : absent ? "c" : "u"), "wrong operation: " + where);
        require(absent ? before.isNull() : sequence(before) == change - 1, "wrong old image: " + where);
        require(after.isNull() == TestWriter.removes(change), "wrong new image: " + where);
        requirePad(before, key, change - 1, where);
        requirePad(after, key, change, where);
        if (change < expected) {
            repeated++;
            return;
        }
        seen[key] = change;
        if (after.isNull()) return;
        long at = after.at("/at/data").asLong();
        delays.add(timestamp - at);
        long offset = Instant.parse(event.at("/source/creation_time").asText()).toEpochMilli() - at;
        earliest = Math.min(earliest, offset);
        latest = Math.max(latest, offset);
    }

    private static void requirePad(JsonNode image, int key, long change, String where) {
        if (image.isNull()) return;
        int expected = TestWriter.large(key, change) ? TestWriter.PAD : 0;
        require(image.at("/pad/data").asText().length() == expected, "damaged large item: " + where);
    }

    private static long sequence(JsonNode image) { return image.at("/seq/data").asLong(); }

    private static void require(boolean condition, String message) {
        if (!condition) throw new IllegalStateException(message);
    }
}
