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

import io.github.himgang.ddbkfcon.coordination.CheckpointReconciler.Shard;
import io.github.himgang.ddbkfcon.coordination.CheckpointBatchBuilder.Limits;
import io.github.himgang.ddbkfcon.coordination.CheckpointWireCodec;
import io.github.himgang.ddbkfcon.coordination.ShardLedger;
import io.github.himgang.ddbkfcon.coordination.ShardLedger.*;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.errors.RetriableException;
import org.apache.kafka.connect.source.SourceRecord;
import org.apache.kafka.connect.storage.OffsetStorageReader;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;
import software.amazon.awssdk.services.dynamodb.model.*;
import software.amazon.awssdk.services.dynamodb.model.Record;
import software.amazon.awssdk.services.dynamodb.streams.DynamoDbStreamsClient;

import static org.testng.Assert.*;

public class AtLeastOnceSlotTest {
    private static final String ARN = SyntheticLifecycleTest.STREAM;
    private static final Shard SHARD = new Shard(ARN, SyntheticLifecycleTest.SHARD);
    private static final CheckpointWireCodec.Shard WIRE = new CheckpointWireCodec.Shard(ARN, SHARD.shardId());
    private static final Instant T0 = Instant.parse("2026-01-01T00:00:00Z");
    private static final Init INIT = new Init("ledger", new Binding("cluster", "ddb", ARN, 1, "o", "w", "l", "data",
            Delivery.AT_LEAST_ONCE), T0);
    private static final Entry PLANNED = ShardLedger.plan(INIT, Map.of(), WIRE, 0, null, TrimHorizon.INSTANCE, T0, 1);
    private static final int RECORDS = 7;

    private Stream stream;
    private Map<Map<String, String>, Map<String, Object>> saved;
    private Instant now;

    @BeforeMethod
    public void setUp() {
        stream = new Stream();
        saved = new HashMap<>();
        now = T0.plus(Duration.ofHours(10));
    }

    /** Connect may save any record's offset once it is delivered, so a crash can land after each one. */
    @Test
    public void aCrashAfterAnyRecordSkipsNothing() {
        var all = drain(slot(PLANNED));
        assertEquals(numbers(all), List.of(1, 2, 3, 4, 5, 6, 7));
        for (int delivered = 0; delivered <= all.size(); delivered++) {
            saved.clear();
            if (delivered > 0) save(all.get(delivered - 1));
            // The ledger may or may not have seen that offset yet.
            for (var entry : delivered == 0 ? List.of(PLANNED) : List.of(PLANNED, started())) {
                var covered = new TreeSet<>(numbers(all.subList(0, delivered)));
                var replay = drain(slot(entry));
                covered.addAll(numbers(replay));
                assertEquals(covered.size(), RECORDS, "skipped a change after " + delivered);
                // Exactly the undelivered rest is read, so a saved offset is never behind its own record either.
                assertEquals(numbers(replay), numbers(all.subList(delivered, all.size())));
            }
        }
        // The last saved offset is the shard's end, which nothing reads again.
        save(all.get(all.size() - 1));
        int reads = stream.reads;
        assertTrue(slot(started()).poll().isEmpty());
        assertEquals(stream.reads, reads);
    }

    @Test
    public void readsOnWithoutWaitingAndMarksOnlyTheEnd() {
        var slot = slot(PLANNED);
        var batches = new ArrayList<List<SourceRecord>>();
        for (int i = 0; i < 20 && numbers(batches.stream().flatMap(List::stream).toList()).size() < RECORDS; i++) batches.add(slot.poll());
        var records = batches.stream().flatMap(List::stream).toList();
        assertTrue(saved.isEmpty());
        assertEquals(records.stream().filter(record -> record.topic().equals("witness")).count(), 1);
        assertEquals(records.get(records.size() - 1).topic(), "witness");
        assertEquals(new TreeSet<>(records.stream().map(record -> record.sourceOffset().toString()).toList()).size(), RECORDS + 1);
    }

    @Test
    public void savedOffsetsMoveTheLedgerOnce() {
        var all = drain(slot(PLANNED));
        assertEquals(progress(PLANNED), List.of());
        save(all.get(0));
        var started = progress(PLANNED).get(0);
        assertEquals(started.status(), Status.STARTED);
        // Later progress, and a saved offset that moved back, change nothing.
        save(all.get(3));
        assertEquals(progress(started), List.of());
        save(all.get(0));
        assertEquals(progress(started), List.of());
        save(all.get(all.size() - 1));
        assertEquals(progress(started).get(0).status(), Status.FINISHED);
        assertEquals(progress(PLANNED).get(0).status(), Status.FINISHED);
        assertEquals(progress(progress(started).get(0)), List.of(), "a finished shard is not looked up again");
    }

    @Test
    public void lostOrForeignOffsetsHalt() {
        var all = drain(slot(PLANNED));
        for (Runnable use : List.<Runnable>of(() -> slot(started(all)), () -> progress(started(all)))) {
            saved.clear();
            assertHalts("saved offset was lost", use);
            put(Map.of("checkpoint", all.get(0).sourceOffset().get("checkpoint")));
            assertHalts("not an at-least-once offset", use);
            put(Map.of("checkpoint", "x", "unread.since", "1"));
            assertHalts("damaged", use);
        }
        save(all.get(0));
        var later = ShardLedger.plan(INIT, Map.of(), WIRE, 0, null, TrimHorizon.INSTANCE, T0, 9);
        assertHalts("predates the plan", () -> slot(later));
        var broken = new Offsets() {
            @Override public <T> Map<Map<String, T>, Map<String, Object>> offsets(Collection<Map<String, T>> partitions) {
                throw new ConnectException("unavailable");
            }
        };
        assertThrows(RetriableException.class, () -> AtLeastOnceSlot.progress(broken, Map.of(WIRE, PLANNED)));
    }

    @Test
    public void stopsBeforeUnreadChangesCanExpire() {
        var running = slot(PLANNED);
        var first = running.poll();
        assertFalse(first.isEmpty());
        // Changes were made at T0 plus their number in hours, and the time is saved with the position.
        save(first.get(first.size() - 1));
        int last = numbers(first).get(numbers(first).size() - 1);
        now = T0.plus(Duration.ofHours(last + 23)).minusSeconds(1);
        slot(PLANNED);
        assertFalse(slot(PLANNED).poll().isEmpty());
        now = now.plusSeconds(1);
        int reads = stream.reads;
        assertHalts("DynamoDB can delete them after 24 hours", () -> slot(PLANNED).poll());
        assertHalts("DynamoDB can delete them after 24 hours", running::poll);
        assertEquals(stream.reads, reads);
    }

    @Test
    public void recordsReadWhileTheProcessWasSuspendedAreDiscarded() {
        var slot = slot(PLANNED);
        stream.whileReading = () -> now = T0.plus(Duration.ofHours(23));
        assertHalts("DynamoDB can delete them after 24 hours", slot::poll);
    }

    private static Entry started() {
        return ShardLedger.advance(PLANNED, new Mark(0, 0, new CheckpointWireCodec.Checkpoint(1, WIRE,
                new CheckpointWireCodec.Sequence(Stream.sequence(1)), "progress-" + Stream.sequence(1), 1,
                CheckpointWireCodec.Kind.PROGRESS), T0));
    }

    private static Entry started(List<SourceRecord> ignored) { return started(); }

    private AtLeastOnceSlot slot(Entry entry) {
        var timer = new SdkFixedSlotReader.Timer() {
            private long time;
            @Override public long nanoTime() { return time; }
            @Override public void sleep(long nanos) { time += nanos; }
        };
        return new AtLeastOnceSlot(3, Map.of(SHARD, entry), new Offsets(), new Clock() {
            @Override public java.time.ZoneId getZone() { return ZoneOffset.UTC; }
            @Override public Clock withZone(java.time.ZoneId zone) { return this; }
            @Override public Instant instant() { return now; }
        }, new SdkFixedSlotReader(stream, "data", "witness", new Limits(3, 1 << 20, Duration.ofMinutes(1).toNanos()), timer, true));
    }

    private List<Entry> progress(Entry entry) { return AtLeastOnceSlot.progress(new Offsets(), Map.of(WIRE, entry)); }

    private static List<SourceRecord> drain(AtLeastOnceSlot slot) {
        var result = new ArrayList<SourceRecord>();
        for (int i = 0; i < 40; i++) result.addAll(slot.poll());
        return result;
    }

    private void save(SourceRecord record) { put(new HashMap<>(record.sourceOffset())); }

    private void put(Map<String, ?> offset) {
        saved.put(SourcePositionCodec.encodePartition(new SourcePositionCodec.Partition(ARN, SHARD.shardId())), new HashMap<>(offset));
    }

    private static List<Integer> numbers(List<SourceRecord> records) {
        return records.stream().filter(record -> record.topic().equals("data"))
                .map(record -> new String((byte[]) record.value(), java.nio.charset.StandardCharsets.UTF_8))
                .map(json -> Integer.parseInt(json.replaceAll("(?s).*\"event-(\\d+)\".*", "$1"))).toList();
    }

    private static void assertHalts(String reason, Runnable action) {
        var failure = expectThrows(ConnectException.class, action::run);
        assertTrue(failure.getMessage().contains(reason), failure.getMessage());
    }

    private class Offsets implements OffsetStorageReader {
        @Override public <T> Map<String, Object> offset(Map<String, T> partition) { return saved.get(partition); }
        @Override public <T> Map<Map<String, T>, Map<String, Object>> offsets(Collection<Map<String, T>> partitions) {
            var result = new HashMap<Map<String, T>, Map<String, Object>>();
            partitions.forEach(partition -> result.put(partition, saved.get(partition)));
            return result;
        }
    }

    /** One closed shard that can be read from any position. */
    private static final class Stream implements DynamoDbStreamsClient {
        private int reads;
        private Runnable whileReading = () -> { };

        static String sequence(int number) { return "%021d".formatted(number); }

        @Override public GetShardIteratorResponse getShardIterator(GetShardIteratorRequest request) {
            int next = request.shardIteratorType() == ShardIteratorType.TRIM_HORIZON ? 1
                    : Integer.parseInt(request.sequenceNumber()) + 1;
            return GetShardIteratorResponse.builder().shardIterator(Integer.toString(next)).build();
        }

        @Override public GetRecordsResponse getRecords(GetRecordsRequest request) {
            reads++;
            whileReading.run();
            int next = Integer.parseInt(request.shardIterator());
            var records = new ArrayList<Record>();
            while (records.size() < 3 && next <= RECORDS) {
                records.add(SdkFixedSlotReaderTest.record(sequence(next)).toBuilder().eventID("event-" + next).build());
                int hours = next++;
                records.set(records.size() - 1, records.get(records.size() - 1).copy(record -> record.dynamodb(
                        record.build().dynamodb().copy(data -> data.approximateCreationDateTime(T0.plus(Duration.ofHours(hours)))))));
            }
            return GetRecordsResponse.builder().records(records).nextShardIterator(next > RECORDS ? null : Integer.toString(next)).build();
        }

        @Override public String serviceName() { return "DynamoDbStreams"; }
        @Override public void close() { }
    }
}
