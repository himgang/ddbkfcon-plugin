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
package io.github.himgang.ddbkfcon.coordination;

import static org.testng.Assert.*;

import io.github.himgang.ddbkfcon.connector.SourcePositionCodec;
import io.github.himgang.ddbkfcon.coordination.CheckpointReconciler.Shard;
import io.github.himgang.ddbkfcon.coordination.CheckpointRecoveryAdapter.NonValue;
import io.github.himgang.ddbkfcon.coordination.CheckpointWireCodec.*;
import java.time.Duration;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.connect.storage.OffsetStorageReader;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class StoredCheckpointReaderTest {
    private static final Shard A = new Shard("stream", "a");
    private static final Shard B = new Shard("stream", "b");
    private static final TopicPartition P0 = new TopicPartition("witness", 0);
    private static final TopicPartition P1 = new TopicPartition("witness", 1);
    private static final Duration SHORT = Duration.ofMillis(200);

    private MockConsumer<byte[], byte[]> committed;
    private MockConsumer<byte[], byte[]> uncommitted;
    private final AtomicInteger seeks = new AtomicInteger();
    private Offsets offsets;
    private StoredCheckpointReader reader;

    @BeforeMethod
    public void setUp() {
        committed = log();
        seeks.set(0);
        uncommitted = new MockConsumer<>(OffsetResetStrategy.NONE) {
            @Override public synchronized void seek(TopicPartition partition, long offset) {
                seeks.incrementAndGet();
                super.seek(partition, offset);
            }
        };
        empty(uncommitted);
        offsets = new Offsets();
        reader = new StoredCheckpointReader(committed, uncommitted, List.of(P0, P1), Set.of(A, B), offsets);
    }

    @Test
    public void emptyCompleteLogIsAbsent() {
        for (var reads : reader.observe(SHORT).values()) {
            assertEquals(reads.offset(), NonValue.ABSENT);
            assertEquals(reads.witness(), NonValue.ABSENT);
        }
    }

    @Test
    public void hiddenWitnessIsUnavailableNeverAbsentAndDoesNotAffectOtherShards() {
        // The offsets store is equally blocked, so both committed views look like a first start.
        uncommitted.addRecord(record(P0, 0, A, witness(A, "1", null)));
        end(uncommitted, P0, 1);
        var reads = reader.observe(SHORT);
        assertEquals(reads.get(A).offset(), NonValue.ABSENT);
        assertEquals(reads.get(A).witness(), NonValue.UNAVAILABLE);
        assertEquals(reads.get(B).witness(), NonValue.ABSENT);
    }

    @Test
    public void newerHiddenWitnessMakesAKnownHeadUnavailable() {
        commit(P0, 0, A, witness(A, "1", null));
        offsets.put(A, checkpoint(A, "1"));
        assertHead(A, "1");
        uncommitted.addRecord(record(P0, 1, A, witness(A, "2", "1")));
        end(uncommitted, P0, 2);
        assertEquals(reader.observe(SHORT).get(A).witness(), NonValue.UNAVAILABLE);
        // The transaction then commits.
        committed.addRecord(record(P0, 1, A, witness(A, "2", "1")));
        end(committed, P0, 2);
        offsets.put(A, checkpoint(A, "2"));
        assertHead(A, "2");
    }

    @Test
    public void waitsForALaggingOffsetThenReportsTheDisagreement() {
        commit(P0, 0, A, witness(A, "1", null));
        long started = System.nanoTime();
        var reads = reader.observe(SHORT).get(A);
        assertTrue(System.nanoTime() - started >= SHORT.toNanos());
        assertEquals(reads.offset(), NonValue.ABSENT);
        assertNotNull(CheckpointRecoveryAdapter.witness(reads.witness(), A));
        offsets.afterCalls = 6; // Two shards per round: becomes visible on a later round of one observation.
        offsets.late = Map.entry(key(A), CheckpointRecoveryAdapter.connectOffset(checkpoint(A, "1")));
        assertHead(A, "1");
    }

    @Test
    public void aDisagreementEndsBeforeTheTimeLimitForReadingTheTopic() {
        commit(P0, 0, A, witness(A, "1", null));
        long started = System.nanoTime();
        var reads = reader.observe(Duration.ofSeconds(30), SHORT).get(A);
        long waited = System.nanoTime() - started;
        assertTrue(waited >= SHORT.toNanos() && waited < Duration.ofSeconds(10).toNanos());
        assertEquals(reads.offset(), NonValue.ABSENT);
    }

    /** Progress that cannot be read is not progress that is gone. */
    @Test
    public void waitsOutAKafkaOutage() {
        committed = org.mockito.Mockito.spy(committed);
        var down = new org.apache.kafka.common.errors.TimeoutException("no broker");
        org.mockito.Mockito.doThrow(down, down, down, down, down, down, down, down).doCallRealMethod()
                .when(committed).endOffsets(org.mockito.ArgumentMatchers.anyCollection());
        reader = new StoredCheckpointReader(committed, uncommitted, List.of(P0, P1), Set.of(A, B), offsets);
        commit(P0, 0, A, witness(A, "1", null));
        offsets.put(A, checkpoint(A, "1"));
        var reads = reader.observe(Duration.ofSeconds(10), SHORT).get(A);
        assertNotNull(CheckpointRecoveryAdapter.witness(reads.witness(), A));
        org.mockito.Mockito.verify(committed, org.mockito.Mockito.atLeast(9)).endOffsets(org.mockito.ArgumentMatchers.anyCollection());
    }

    @Test
    public void anOpenTransactionGetsTheWholeTimeLimit() {
        uncommitted.addRecord(record(P0, 0, A, witness(A, "1", null)));
        end(uncommitted, P0, 1);
        var limit = Duration.ofSeconds(1);
        long started = System.nanoTime();
        assertEquals(reader.observe(limit, Duration.ofMillis(100)).get(A).witness(), NonValue.UNAVAILABLE);
        assertTrue(System.nanoTime() - started >= limit.toNanos());
    }

    @Test
    public void seeksOnlyWhenSomethingIsUncommitted() {
        commit(P0, 0, A, witness(A, "1", null));
        offsets.put(A, checkpoint(A, "1"));
        assertHead(A, "1");
        assertHead(A, "1");
        assertEquals(seeks.get(), 0);
        uncommitted.addRecord(record(P0, 1, A, witness(A, "2", "1")));
        end(uncommitted, P0, 2);
        assertEquals(reader.observe(SHORT).get(A).witness(), NonValue.UNAVAILABLE);
        assertTrue(seeks.get() > 0);
    }

    @Test
    public void brokenChainStaysInvalid() {
        commit(P0, 0, A, witness(A, "1", null));
        commit(P0, 1, A, witness(A, "3", "2"));
        assertEquals(reader.observe(SHORT).get(A).witness(), NonValue.INVALID);
        commit(P0, 2, A, witness(A, "4", "3"));
        assertEquals(reader.observe(SHORT).get(A).witness(), NonValue.INVALID);
    }

    @Test
    public void restartedChainDuplicateAndSecondPartitionAreInvalid() {
        commit(P0, 0, A, witness(A, "1", null));
        commit(P0, 1, A, witness(A, "2", null));
        commit(P0, 2, B, witness(B, "1", null));
        commit(P1, 0, B, witness(B, "2", "1"));
        var reads = reader.observe(SHORT);
        assertEquals(reads.get(A).witness(), NonValue.INVALID);
        assertEquals(reads.get(B).witness(), NonValue.INVALID);
    }

    @Test
    public void compactedFirstWitnessMayHaveAnUnseenPredecessor() {
        commit(P0, 7, A, witness(A, "3", "2"));
        offsets.put(A, checkpoint(A, "3"));
        assertHead(A, "3");
        var observed = reader.observe(SHORT);
        assertEquals(observed.get(A).position(), new ShardLedger.WitnessOffset(0, 7));
        assertNull(observed.get(B).position());
    }

    @Test
    public void tombstoneAndMalformedValuesAreNotAbsent() {
        commit(P0, 0, A, null);
        commit(P0, 1, B, new byte[]{1});
        var reads = reader.observe(SHORT);
        assertEquals(reads.get(A).witness(), NonValue.TOMBSTONE);
        assertEquals(reads.get(B).witness(), NonValue.INVALID);
    }

    @Test
    public void trimmedLogCannotProveAbsence() {
        for (var log : List.of(committed, uncommitted)) {
            log.updateBeginningOffsets(Map.of(P0, 5L));
            end(log, P0, 5);
        }
        assertEquals(reader.observe(SHORT).get(A).witness(), NonValue.UNAVAILABLE);
    }

    @Test
    public void logShorterThanAlreadyReadIsUnavailable() {
        commit(P0, 0, A, witness(A, "1", null));
        offsets.put(A, checkpoint(A, "1"));
        assertHead(A, "1");
        end(committed, P0, 0);
        end(uncommitted, P0, 0);
        assertEquals(reader.observe(SHORT).get(A).witness(), NonValue.UNAVAILABLE);
    }

    private void assertHead(Shard shard, String batch) {
        var reads = reader.observe(Duration.ofSeconds(5)).get(shard);
        assertEquals(CheckpointRecoveryAdapter.checkpoint(reads.offset(), wire(shard)), checkpoint(shard, batch));
        assertEquals(CheckpointRecoveryAdapter.toWire(CheckpointRecoveryAdapter.witness(reads.witness(), shard).checkpoint()),
                checkpoint(shard, batch));
    }

    /** Visible to both isolation levels. */
    private void commit(TopicPartition partition, long offset, Shard shard, byte[] value) {
        for (var log : List.of(committed, uncommitted)) {
            log.addRecord(record(partition, offset, shard, value));
            end(log, partition, offset + 1);
        }
    }

    private static MockConsumer<byte[], byte[]> log() {
        var log = new MockConsumer<byte[], byte[]>(OffsetResetStrategy.NONE);
        empty(log);
        return log;
    }

    private static void empty(MockConsumer<byte[], byte[]> log) {
        log.updateBeginningOffsets(Map.of(P0, 0L, P1, 0L));
        log.updateEndOffsets(Map.of(P0, 0L, P1, 0L));
    }

    private static void end(MockConsumer<byte[], byte[]> log, TopicPartition partition, long offset) {
        log.updateEndOffsets(Map.of(partition, offset));
    }

    private static ConsumerRecord<byte[], byte[]> record(TopicPartition partition, long offset, Shard shard, byte[] value) {
        return new ConsumerRecord<>(partition.topic(), partition.partition(), offset,
                CheckpointWireCodec.encodeKey(wire(shard)), value);
    }

    private static CheckpointWireCodec.Shard wire(Shard shard) {
        return new CheckpointWireCodec.Shard(shard.streamIncarnation(), shard.shardId());
    }

    private static Checkpoint checkpoint(Shard shard, String batch) {
        return new Checkpoint(1, wire(shard), new Sequence("sequence-" + batch), batch, 1, Kind.PROGRESS);
    }

    private static byte[] witness(Shard shard, String batch, String predecessor) {
        return CheckpointWireCodec.encodeWitness(new Witness(checkpoint(shard, batch), predecessor == null
                ? Initial.INSTANCE : new Linked(checkpoint(shard, predecessor))));
    }

    private static Map<String, String> key(Shard shard) {
        return SourcePositionCodec.encodePartition(new SourcePositionCodec.Partition(shard.streamIncarnation(), shard.shardId()));
    }

    private static final class Offsets implements OffsetStorageReader {
        private final Map<Object, Map<String, String>> stored = new HashMap<>();
        private int afterCalls = Integer.MAX_VALUE;
        private Map.Entry<Map<String, String>, Map<String, String>> late;

        void put(Shard shard, Checkpoint checkpoint) {
            stored.put(key(shard), CheckpointRecoveryAdapter.connectOffset(checkpoint));
        }

        @Override @SuppressWarnings("unchecked") public <T> Map<String, Object> offset(Map<String, T> partition) {
            if (late != null && --afterCalls <= 0) stored.put(late.getKey(), late.getValue());
            return (Map<String, Object>) (Map<?, ?>) stored.get(partition);
        }

        @Override public <T> Map<Map<String, T>, Map<String, Object>> offsets(Collection<Map<String, T>> partitions) {
            throw new UnsupportedOperationException();
        }
    }
}
