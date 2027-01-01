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

import static io.github.himgang.ddbkfcon.coordination.CheckpointWireCodec.require;

import io.github.himgang.ddbkfcon.coordination.CheckpointWireCodec.Linked;
import io.github.himgang.ddbkfcon.coordination.CheckpointWireCodec.Shard;
import io.github.himgang.ddbkfcon.coordination.ShardLedger.Mark;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.TimeoutException;

/** Follows the newest committed witness of every shard, for recording progress in the ledger.
 *
 * <p>An open transaction can hide newer witnesses, so the result may lag. It never shows less than an earlier
 * result did, and it is not evidence that a shard has no state. Not thread-safe. */
public final class WitnessTail implements AutoCloseable {
    private static final Duration POLL = Duration.ofMillis(100);

    private final Consumer<byte[], byte[]> committed;
    private final List<TopicPartition> partitions;
    private final Map<Shard, Mark> latest = new HashMap<>();

    public static WitnessTail open(Map<String, ?> clientSettings, String witnessTopic) {
        var consumer = StoredCheckpointReader.consumer(clientSettings, "read_committed");
        try {
            return new WitnessTail(consumer, consumer.partitionsFor(witnessTopic).stream()
                    .map(info -> new TopicPartition(info.topic(), info.partition())).toList());
        } catch (RuntimeException failure) {
            consumer.close(Duration.ZERO);
            throw failure;
        }
    }

    WitnessTail(Consumer<byte[], byte[]> committed, List<TopicPartition> partitions) {
        require(!partitions.isEmpty(), "witness topic has no partitions");
        this.committed = committed;
        this.partitions = partitions;
        committed.assign(partitions);
        committed.seekToBeginning(partitions);
    }

    /** Throws a retriable timeout if the committed log cannot be read to its current end in time, and an
     * IllegalArgumentException for a witness that is deleted, malformed or does not follow the one before. */
    public Map<Shard, Mark> latest(Duration timeout) {
        long deadline = System.nanoTime() + timeout.toNanos();
        var stable = committed.endOffsets(partitions);
        while (partitions.stream().anyMatch(p -> committed.position(p) < stable.get(p))) {
            if (System.nanoTime() - deadline >= 0) throw new TimeoutException("Could not read all committed witnesses");
            for (var record : committed.poll(POLL)) accept(record);
        }
        return Map.copyOf(latest);
    }

    private void accept(ConsumerRecord<byte[], byte[]> record) {
        var shard = CheckpointWireCodec.decodeKey(record.key());
        require(record.value() != null, "a witness was deleted");
        var witness = CheckpointWireCodec.decodeWitness(record.value(), shard);
        var prior = latest.get(shard);
        // Compaction may have removed what the first witness seen links to.
        require(prior == null || prior.partition() == record.partition() && witness.link() instanceof Linked linked
                && linked.predecessor().equals(prior.checkpoint()), "witness chain is broken for " + shard.shardId());
        latest.put(shard, new Mark(record.partition(), record.offset(), witness.checkpoint(),
                witness.unreadSince()));
    }

    @Override public void close() {
        committed.close(Duration.ofSeconds(2));
    }
}
