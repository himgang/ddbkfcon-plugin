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

import io.github.himgang.ddbkfcon.coordination.CheckpointWireCodec.*;
import io.github.himgang.ddbkfcon.coordination.ShardLedger.Mark;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.TimeoutException;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class WitnessTailTest {
    private static final TopicPartition P0 = new TopicPartition("witness", 0);
    private static final TopicPartition P1 = new TopicPartition("witness", 1);
    private static final Instant SINCE = Instant.ofEpochMilli(1234);
    private static final Duration SHORT = Duration.ofMillis(300);
    private static final Shard A = new Shard("stream", "a");
    private static final Shard B = new Shard("stream", "b");

    private MockConsumer<byte[], byte[]> log;
    private WitnessTail tail;

    @BeforeMethod
    public void setUp() {
        log = new MockConsumer<>(OffsetResetStrategy.NONE);
        log.updateBeginningOffsets(Map.of(P0, 0L, P1, 0L));
        log.updateEndOffsets(Map.of(P0, 0L, P1, 0L));
        tail = new WitnessTail(log, List.of(P0, P1));
    }

    @Test
    public void followsTheNewestWitnessOfEveryShardAcrossCalls() {
        assertEquals(tail.latest(SHORT), Map.of());
        add(P0, 0, A, "2", "1");
        add(P1, 4, B, "1", null);
        assertEquals(tail.latest(SHORT), Map.of(A, new Mark(0, 0, checkpoint(A, "2"), SINCE), B, new Mark(1, 4, checkpoint(B, "1"), SINCE)));
        add(P0, 3, A, "3", "2");
        assertEquals(tail.latest(SHORT).get(A), new Mark(0, 3, checkpoint(A, "3"), SINCE));
    }

    @Test
    public void unreadableEndIsATimeoutNotAnOlderAnswer() {
        add(P0, 0, A, "1", null);
        log.updateEndOffsets(Map.of(P0, 5L));
        assertThrows(TimeoutException.class, () -> tail.latest(SHORT));
    }

    @Test
    public void brokenChainsMovedShardsAndDeletionsAreRejected() {
        add(P0, 0, A, "1", null);
        add(P0, 1, A, "3", "2");
        assertThrows(IllegalArgumentException.class, () -> tail.latest(SHORT));
        setUp();
        add(P0, 0, A, "1", null);
        add(P1, 0, A, "2", "1");
        assertThrows(IllegalArgumentException.class, () -> tail.latest(SHORT));
        setUp();
        log.addRecord(new ConsumerRecord<>("witness", 0, 0, CheckpointWireCodec.encodeKey(A), null));
        log.updateEndOffsets(Map.of(P0, 1L));
        assertThrows(IllegalArgumentException.class, () -> tail.latest(SHORT));
    }

    private void add(TopicPartition partition, long offset, Shard shard, String batch, String predecessor) {
        log.addRecord(new ConsumerRecord<>("witness", partition.partition(), offset, CheckpointWireCodec.encodeKey(shard),
                CheckpointWireCodec.encodeWitness(new Witness(checkpoint(shard, batch), predecessor == null
                        ? Initial.INSTANCE : new Linked(checkpoint(shard, predecessor)), SINCE))));
        log.updateEndOffsets(Map.of(partition, offset + 1));
    }

    private static Checkpoint checkpoint(Shard shard, String batch) {
        return new Checkpoint(1, shard, new Sequence("sequence-" + batch), batch, 1, Kind.PROGRESS);
    }
}
