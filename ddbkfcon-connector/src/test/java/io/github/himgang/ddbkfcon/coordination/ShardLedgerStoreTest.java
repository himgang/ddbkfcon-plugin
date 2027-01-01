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

import static io.github.himgang.ddbkfcon.coordination.ShardLedger.advance;
import static io.github.himgang.ddbkfcon.coordination.ShardLedger.plan;
import static org.testng.Assert.*;

import io.github.himgang.ddbkfcon.coordination.CheckpointWireCodec.*;
import io.github.himgang.ddbkfcon.coordination.ShardLedger.*;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.connect.errors.ConnectException;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class ShardLedgerStoreTest {
    private static final String TOPIC = "ledger";
    private static final TopicPartition P0 = new TopicPartition(TOPIC, 0);
    private static final Duration SHORT = Duration.ofMillis(300);
    private static final Shard SHARD = new Shard("stream", "shard");
    private static final Shard CHILD = new Shard("stream", "child");
    private static final Binding BINDING = new Binding("cluster", "ddb", "stream", 2, "o", "w", "l", "data");
    private static final Instant T0 = Instant.EPOCH;
    private static final Init INIT = new Init("ledger-1", BINDING, T0);
    private static final Entry PLANNED = plan(INIT, Map.of(), SHARD, 1, null, TrimHorizon.INSTANCE, T0, 1);
    private static final Entry STARTED = advance(PLANNED, mark(5, "1", Kind.PROGRESS));
    private static final Entry FINISHED = advance(STARTED, mark(9, "2", Kind.SHARD_END));

    private MockConsumer<byte[], byte[]> committed;
    private MockConsumer<byte[], byte[]> uncommitted;
    private MockProducer<byte[], byte[]> producer;
    private long next;

    @BeforeMethod
    public void setUp() {
        committed = log(1);
        uncommitted = log(1);
        producer = new MockProducer<>(true, new ByteArraySerializer(), new ByteArraySerializer());
        next = 0;
    }

    @Test
    public void initWritesOnceAndOnlyToANeverUsedTopic() {
        ShardLedgerStore.initialize(producer, committed, uncommitted, TOPIC, INIT, SHORT);
        assertEquals(producer.history().size(), 1);
        assertEquals(ShardLedgerCodec.decodeInit(producer.history().getFirst().value()), INIT);
        // Even an aborted record means the topic was used.
        uncommitted.updateEndOffsets(Map.of(P0, 1L));
        var second = new MockProducer<>(true, new ByteArraySerializer(), new ByteArraySerializer());
        assertRejected("used before", () -> ShardLedgerStore.initialize(second, committed, uncommitted, TOPIC, INIT, SHORT));
        assertTrue(second.history().isEmpty());
    }

    @Test
    public void onlyALedgerWithoutCommittedRecordsAsksForAFirstStart() {
        // An aborted first attempt leaves offsets behind, but nothing committed.
        committed.updateEndOffsets(Map.of(P0, 0L));
        try (var store = ShardLedgerStore.openOrInitialize(producer, committed, uncommitted, TOPIC, BINDING, () -> INIT, SHORT)) {
            assertEquals(store.init(), INIT);
            assertEquals(store.entries(), Map.of());
        }
        assertEquals(ShardLedgerCodec.decodeInit(producer.history().getFirst().value()), INIT);

        setUp();
        append(INIT);
        append(STARTED);
        var existing = ShardLedgerStore.openOrInitialize(producer, committed, uncommitted, TOPIC, BINDING,
                () -> { throw new AssertionError("not a first start"); }, SHORT);
        assertEquals(existing.entries(), Map.of(SHARD, STARTED));
        assertTrue(producer.history().isEmpty());

        // A refusal writes nothing.
        setUp();
        assertRejected("refused", () -> ShardLedgerStore.openOrInitialize(producer, committed, uncommitted, TOPIC, BINDING,
                () -> { throw new IllegalArgumentException("refused"); }, SHORT));
        assertTrue(producer.history().isEmpty());
    }

    @Test
    public void openReturnsTheLatestEntries() {
        append(INIT);
        append(PLANNED);
        append(STARTED);
        assertEquals(open().entries(), Map.of(SHARD, STARTED));
    }

    @Test
    public void emptyOrForeignLedgerIsNotAFirstStart() {
        assertRejected("no init record", this::open);
        append(INIT);
        assertRejected("different ledger", () -> ShardLedgerStore.read(committed, uncommitted, TOPIC, "other", BINDING, SHORT));
    }

    @Test
    public void openTransactionMakesTheLedgerUnavailableNotOlder() {
        append(INIT);
        append(PLANNED);
        uncommitted.updateEndOffsets(Map.of(P0, next + 1));
        var failure = expectThrows(ConnectException.class, this::open);
        assertTrue(failure.getMessage().contains("unavailable"), failure.getMessage());
    }

    @Test
    public void compactedHistoryIsAcceptedButBackwardsHistoryIsNot() {
        append(INIT);
        next = 7;
        append(STARTED);
        assertEquals(open().entries(), Map.of(SHARD, STARTED));
        setUp();
        append(INIT);
        append(FINISHED);
        append(STARTED);
        assertRejected("finished", this::open);
        setUp();
        append(INIT);
        append(STARTED);
        append(PLANNED);
        assertRejected("moved backwards", this::open);
    }

    @Test
    public void damagedLedgersAreRejected() {
        append(PLANNED);
        assertRejected("no init record", this::open);
        setUp();
        append(INIT);
        append(INIT);
        assertRejected("second init", this::open);
        setUp();
        append(INIT);
        append(CheckpointWireCodec.encodeKey(SHARD), null);
        assertRejected("deleted", this::open);
        setUp();
        append(INIT);
        append(CheckpointWireCodec.encodeKey(CHILD), ShardLedgerCodec.encodeEntry(PLANNED));
        assertRejected("wrong stream or shard", this::open);
        setUp();
        append(INIT);
        append(null, ShardLedgerCodec.encodeEntry(PLANNED));
        assertRejected("no key", this::open);
        setUp();
        append(INIT);
        append(new Entry(SHARD, 2, null, TrimHorizon.INSTANCE, T0, 1, Status.PLANNED, null));
        assertRejected("outside this deployment", this::open);
        setUp();
        committed.updateBeginningOffsets(Map.of(P0, 1L));
        assertRejected("trimmed", this::open);
        committed = log(2);
        assertRejected("exactly one partition", this::open);
    }

    @Test
    public void commitWritesValidChangesAtomicallyAndUpdatesTheView() {
        append(INIT);
        var store = open();
        store.commit(List.of(PLANNED));
        store.commit(List.of(FINISHED));
        var child = plan(INIT, store.entries(), CHILD, 0, "shard", TrimHorizon.INSTANCE, T0, 1);
        store.commit(List.of(child));
        assertEquals(store.entries(), Map.of(SHARD, FINISHED, CHILD, child));
        assertEquals(producer.history().size(), 3);
        assertTrue(producer.transactionCommitted());
    }

    @Test
    public void invalidChangesAreRejectedBeforeAnyWrite() {
        append(INIT);
        append(STARTED);
        var store = open();
        assertRejected("invalid ledger change", () -> store.commit(List.of(PLANNED)));
        assertRejected("not finished", () -> store.commit(List.of(
                new Entry(CHILD, 0, "shard", TrimHorizon.INSTANCE, T0, 1, Status.PLANNED, null))));
        assertRejected("changed twice", () -> store.commit(List.of(FINISHED, FINISHED)));
        var moved = new Entry(SHARD, 0, null, TrimHorizon.INSTANCE, T0, 1, Status.FINISHED, FINISHED.mark());
        assertRejected("invalid ledger change", () -> store.commit(List.of(moved)));
        assertTrue(producer.history().isEmpty());
        store.commit(List.of(FINISHED));
        assertEquals(store.entries(), Map.of(SHARD, FINISHED));
    }

    @Test
    public void fencedWriterFailsAndStaysUnusable() {
        append(INIT);
        var store = open();
        producer.fenceProducer();
        assertThrows(ConnectException.class, () -> store.commit(List.of(PLANNED)));
        assertEquals(store.entries(), Map.of());
        var again = expectThrows(ConnectException.class, () -> store.commit(List.of(PLANNED)));
        assertTrue(again.getMessage().contains("reopened"), again.getMessage());
    }

    private ShardLedgerStore open() {
        if (!producer.transactionInitialized()) return ShardLedgerStore.open(producer, committed, uncommitted, TOPIC,
                "ledger-1", BINDING, SHORT);
        producer = new MockProducer<>(true, new ByteArraySerializer(), new ByteArraySerializer());
        return open();
    }

    private void append(Init init) {
        append(ShardLedgerCodec.initKey(), ShardLedgerCodec.encodeInit(init));
    }

    private void append(Entry entry) {
        append(CheckpointWireCodec.encodeKey(entry.shard()), ShardLedgerCodec.encodeEntry(entry));
    }

    private void append(byte[] key, byte[] value) {
        committed.assign(List.of(P0));
        committed.addRecord(new ConsumerRecord<>(TOPIC, 0, next++, key, value));
        for (var log : List.of(committed, uncommitted)) log.updateEndOffsets(Map.of(P0, next));
    }

    private static MockConsumer<byte[], byte[]> log(int partitions) {
        var log = new MockConsumer<byte[], byte[]>(OffsetResetStrategy.NONE);
        var node = new Node(1, "localhost", 1);
        log.updatePartitions(TOPIC, java.util.stream.IntStream.range(0, partitions)
                .mapToObj(p -> new PartitionInfo(TOPIC, p, node, new Node[]{node}, new Node[]{node})).toList());
        log.updateBeginningOffsets(Map.of(P0, 0L));
        log.updateEndOffsets(Map.of(P0, 0L));
        return log;
    }

    private static Mark mark(long offset, String batch, Kind kind) {
        return new Mark(0, offset, new Checkpoint(1, SHARD, new Sequence("sequence-" + batch), batch, 1, kind));
    }

    private static void assertRejected(String reason, ThrowingRunnable action) {
        var failure = expectThrows(IllegalArgumentException.class, action);
        assertTrue(failure.getMessage().contains(reason), failure.getMessage());
    }
}
