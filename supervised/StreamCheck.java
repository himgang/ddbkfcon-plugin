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

import io.github.himgang.ddbkfcon.connector.StreamsPageDecoder.ShardDescriptor;
import java.math.BigInteger;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.TreeMap;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.Record;
import software.amazon.awssdk.services.dynamodb.model.ShardIteratorType;
import software.amazon.awssdk.services.dynamodb.streams.DynamoDbStreamsClient;

/** Read-only check of what the connector assumes about a real stream. It uses no Kafka and writes nothing.
 * Run {@code read} after {@link TestWriter} has stopped and while no connector reads the stream. {@code watch}
 * only lists shards, so it can run beside the connector. */
public final class StreamCheck {
    /** Creation times may be rounded. The connector's age bound allows far more than this. */
    private static final Duration ROUNDING = Duration.ofMinutes(1);
    private static final int MAX_CALLS = 20_000;
    private static final int IDLE_PAGES = 10;

    private final DynamoDbStreamsClient client;
    private final String stream;
    private final Map<String, Long> changes = new HashMap<>();
    private final Map<String, Instant> newest = new HashMap<>();
    private Duration backwards = Duration.ZERO;
    private int calls;
    private long records;

    private StreamCheck(DynamoDbStreamsClient client, String stream) {
        this.client = client;
        this.stream = stream;
    }

    public static void main(String[] args) throws InterruptedException {
        boolean read = args.length == 2 && args[1].equals("read");
        if (!read && !(args.length == 3 && args[1].equals("watch"))) {
            System.err.println("Usage: StreamCheck <stream ARN> read | watch <minutes>");
            System.exit(2);
        }
        try (var client = SupervisedSource.testTableClient(args[0])) {
            var check = new StreamCheck(client, args[0]);
            if (read) check.read(); else check.watch(Duration.ofMinutes(Long.parseLong(args[2])));
        } catch (IllegalStateException contradiction) {
            System.out.println("FAILED: " + contradiction.getMessage());
            System.exit(1);
        }
    }

    private Map<String, ShardDescriptor> list() {
        var result = new TreeMap<String, ShardDescriptor>();
        ShardDiscovery.list(client, stream).shards().forEach(shard -> result.put(shard.shardId(), shard));
        return result;
    }

    private void read() throws InterruptedException {
        var listed = list();
        var ended = new LinkedHashMap<String, Boolean>();
        for (var shard : listed.values()) read(shard, listed, ended);
        var after = list();
        ended.forEach((shard, end) -> require(!end || !after.containsKey(shard) || after.get(shard).closed(),
                "a shard that was read to its end is still listed as open: " + shard));
        long children = listed.values().stream().filter(shard -> shard.parentShardId() != null
                && listed.containsKey(shard.parentShardId())).count();
        long orphans = listed.values().stream()
                .filter(shard -> shard.parentShardId() != null && !listed.containsKey(shard.parentShardId())).count();
        System.out.println(listed.size() + " shards, " + ended.values().stream().filter(end -> end).count() + " read to their end, "
                + children + " with a listed parent, " + orphans + " whose parent is gone");
        System.out.println("Largest step back in creation time within a shard: " + backwards);
        if (children == 0) System.out.println("NOT OBSERVED: a child shard, so its order after the parent is unchecked");
        require(records > 0, "the stream holds no records, so nothing was checked");
        System.out.println("PASS: " + records + " records of " + changes.size() + " keys, in order");
    }

    /** Parents first, so that each key's changes must simply continue. */
    private void read(ShardDescriptor shard, Map<String, ShardDescriptor> listed, Map<String, Boolean> ended)
            throws InterruptedException {
        if (ended.containsKey(shard.shardId())) return;
        var parent = shard.parentShardId();
        if (parent != null && listed.containsKey(parent)) read(listed.get(parent), listed, ended);
        var iterator = client.getShardIterator(r -> r.streamArn(stream).shardId(shard.shardId())
                .shardIteratorType(ShardIteratorType.TRIM_HORIZON)).shardIterator();
        BigInteger last = null;
        Instant high = null;
        int idle = 0;
        while (iterator != null && (shard.closed() || idle < IDLE_PAGES)) {
            require(++calls <= MAX_CALLS, "gave up after " + MAX_CALLS + " reads");
            var current = iterator;
            var page = StreamsPageDecoder.records(client.getRecords(r -> r.shardIterator(current)));
            for (var record : page.records()) {
                var sequence = new BigInteger(record.dynamodb().sequenceNumber());
                require(last == null || sequence.compareTo(last) > 0, "sequence numbers do not increase in " + shard.shardId());
                last = sequence;
                var created = record.dynamodb().approximateCreationDateTime();
                require(created != null, "a record has no creation time in " + shard.shardId());
                if (high != null && created.isBefore(high)) {
                    var step = Duration.between(created, high);
                    if (step.compareTo(backwards) > 0) backwards = step;
                    require(step.compareTo(ROUNDING) <= 0, "creation times go back by " + step + " in " + shard.shardId());
                } else {
                    high = created;
                }
                var closed = parent == null ? null : newest.get(parent);
                require(closed == null || created.isAfter(closed.minus(ROUNDING)),
                        "a change in " + shard.shardId() + " is older than its parent's last");
                accept(record);
            }
            idle = page.records().isEmpty() ? idle + 1 : 0;
            iterator = page.nextIterator();
            // Stay well below the per-shard read rate.
            Thread.sleep(250);
        }
        if (high != null) newest.put(shard.shardId(), high);
        ended.put(shard.shardId(), iterator == null);
    }

    private void accept(Record record) {
        records++;
        var data = record.dynamodb();
        boolean removed = !data.hasNewImage();
        require(data.hasNewImage() || data.hasOldImage(), "a record has no image; the stream needs new and old images");
        long change = removed ? sequence(data.oldImage()) + 1 : sequence(data.newImage());
        var id = data.keys().get("id").s();
        var before = changes.put(id, change);
        // The first record seen for a key can be any: older ones may have expired.
        require(before == null || change == before + 1, "changes of " + id + " jump from " + before + " to " + change);
    }

    private static long sequence(Map<String, AttributeValue> image) {
        require(image.containsKey("seq"), "the table holds items TestWriter did not write");
        return Long.parseLong(image.get("seq").n());
    }

    /** Prints when each shard first appears, is first listed as closed, and disappears. */
    private void watch(Duration duration) throws InterruptedException {
        long end = System.nanoTime() + duration.toNanos();
        Map<String, ShardDescriptor> before = Map.of();
        while (true) {
            var now = list();
            for (var shard : now.values()) {
                var known = before.get(shard.shardId());
                if (known != null && known.closed() == shard.closed()) continue;
                require(known == null || shard.closed(), "a closed shard is listed as open again: " + shard.shardId());
                System.out.println(Instant.now() + (known == null ? " new " : " changed ") + shard.shardId()
                        + (shard.closed() ? " closed" : " open") + " parent " + shard.parentShardId());
            }
            for (var shard : before.keySet()) if (!now.containsKey(shard)) System.out.println(Instant.now() + " gone " + shard);
            before = now;
            if (System.nanoTime() + Duration.ofMinutes(1).toNanos() > end) return;
            Thread.sleep(Duration.ofMinutes(1).toMillis());
        }
    }

    private static void require(boolean condition, String message) {
        if (!condition) throw new IllegalStateException(message);
    }
}
