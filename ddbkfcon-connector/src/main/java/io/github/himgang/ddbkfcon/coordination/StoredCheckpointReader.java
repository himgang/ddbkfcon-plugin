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

import io.github.himgang.ddbkfcon.connector.SourcePositionCodec;
import io.github.himgang.ddbkfcon.coordination.CheckpointReconciler.Shard;
import io.github.himgang.ddbkfcon.coordination.CheckpointRecoveryAdapter.NonValue;
import io.github.himgang.ddbkfcon.coordination.CheckpointRecoveryAdapter.Read;
import io.github.himgang.ddbkfcon.coordination.CheckpointRecoveryAdapter.Reads;
import io.github.himgang.ddbkfcon.coordination.ShardLedger.WitnessOffset;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.InvalidOffsetException;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.RetriableException;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.storage.OffsetStorageReader;

/** Observes the stored Connect offset and committed witness head for a fixed set of shards.
 *
 * <p>A read-committed consumer stops at the oldest open transaction of <em>any</em> producer, so a committed
 * witness can be hidden. A second, uncommitted scan of the rest of the log finds the shards that affects:
 * they are reported UNAVAILABLE at the deadline, never ABSENT, while other shards are unaffected.
 *
 * <p>ABSENT means no witness for the shard existed in a log that still starts at offset zero. It is not
 * freshness: it cannot rule out a recreated topic, or a tombstone removed by compaction. These are
 * observations for {@link CheckpointRecoveryAdapter}; the head, ownership and freshness attestations must
 * come from elsewhere. Not thread-safe. */
public final class StoredCheckpointReader implements AutoCloseable {
    private static final Duration POLL = Duration.ofMillis(100);
    private static final long RETRY_MILLIS = 50;
    private static final Duration SETTLE = Duration.ofSeconds(30);

    /** One shard's reads, and where its witness sits. The position is null unless a valid witness was read. */
    public record Observation(Reads reads, WitnessOffset position) {
        public Read offset() { return reads.offset(); }
        public Read witness() { return reads.witness(); }
    }

    private record Head(Read read, CheckpointWireCodec.Checkpoint checkpoint, TopicPartition partition, long offset) { }
    private static final Head NONE = new Head(NonValue.ABSENT, null, null, -1);

    private final Consumer<byte[], byte[]> committed;
    private final Consumer<byte[], byte[]> uncommitted;
    private final OffsetStorageReader offsets;
    private final List<TopicPartition> partitions;
    private final Map<Bytes, Shard> tracked = new HashMap<>();
    private final Map<Shard, Head> heads = new HashMap<>();
    private boolean historyLost;

    /** The client settings supply connectivity and security only; read semantics are fixed here. */
    public static StoredCheckpointReader open(Map<String, ?> clientSettings, String witnessTopic, Set<Shard> shards,
                                              OffsetStorageReader offsets) {
        var committed = consumer(clientSettings, "read_committed");
        Consumer<byte[], byte[]> uncommitted = null;
        try {
            uncommitted = consumer(clientSettings, "read_uncommitted");
            var partitions = committed.partitionsFor(witnessTopic).stream()
                    .map(info -> new TopicPartition(info.topic(), info.partition())).toList();
            return new StoredCheckpointReader(committed, uncommitted, partitions, shards, offsets);
        } catch (RuntimeException failure) {
            committed.close(Duration.ZERO);
            if (uncommitted != null) uncommitted.close(Duration.ZERO);
            throw failure;
        }
    }

    static Consumer<byte[], byte[]> consumer(Map<String, ?> settings, String isolation) {
        var config = new HashMap<String, Object>(settings);
        config.remove("group.id");
        config.put("isolation.level", isolation);
        config.put("enable.auto.commit", false);
        config.put("auto.offset.reset", "none");
        config.put("allow.auto.create.topics", false);
        return new KafkaConsumer<>(config, new ByteArrayDeserializer(), new ByteArrayDeserializer());
    }

    StoredCheckpointReader(Consumer<byte[], byte[]> committed, Consumer<byte[], byte[]> uncommitted,
                           List<TopicPartition> partitions, Set<Shard> shards, OffsetStorageReader offsets) {
        this.committed = Objects.requireNonNull(committed);
        this.uncommitted = Objects.requireNonNull(uncommitted);
        this.offsets = Objects.requireNonNull(offsets);
        this.partitions = List.copyOf(partitions);
        if (partitions.isEmpty()) throw new ConnectException("Witness topic has no partitions");
        for (var shard : shards) {
            tracked.put(Bytes.wrap(CheckpointWireCodec.encodeKey(wire(shard))), shard);
            heads.put(shard, NONE);
        }
        committed.assign(partitions);
        uncommitted.assign(partitions);
        committed.seekToBeginning(partitions);
    }

    /** Waits up to the timeout for each shard's pair to settle, for example while the topic is read for the first
     * time. Afterwards a disagreeing pair is returned as observed, and reconciliation halts on it. A pair that
     * still disagrees after 30 seconds with the whole topic read and no transaction open is returned then. If the last attempt is cut short, the previous complete
     * observation stands. Include every required parent in the tracked shards. */
    public Map<Shard, Observation> observe(Duration timeout) { return observe(timeout, SETTLE); }

    Map<Shard, Observation> observe(Duration timeout, Duration settle) {
        long deadline = System.nanoTime() + timeout.toNanos();
        Long disagreedSince = null;
        Map<Shard, Observation> complete = null;
        while (true) {
            // Offset first: the later witness read then covers any transaction that stored this offset.
            var stored = readOffsets();
            Set<Shard> pending = null;
            boolean fromStart = false;
            try {
                if (!historyLost) {
                    pending = readWitnesses(deadline);
                    fromStart = committed.beginningOffsets(partitions).values().stream().allMatch(start -> start == 0);
                }
            } catch (InvalidOffsetException lost) {
                historyLost = true;
            } catch (RetriableException unavailable) {
                pending = null;
            }
            if (historyLost) return unavailable(stored);
            if (pending != null) {
                var result = new HashMap<Shard, Observation>();
                boolean settled = true;
                for (var entry : heads.entrySet()) {
                    var shard = entry.getKey();
                    var head = entry.getValue();
                    var witness = pending.contains(shard) || (head == NONE && !fromStart)
                            ? NonValue.UNAVAILABLE : head.read();
                    var offset = stored.get(shard);
                    settled &= !pending.contains(shard) && (agrees(shard, offset, head)
                            || witness == NonValue.INVALID || witness == NonValue.TOMBSTONE || offset == NonValue.INVALID);
                    result.put(shard, new Observation(new Reads(offset, witness), witness != head.read()
                            || head.checkpoint() == null ? null
                            : new WitnessOffset(head.partition().partition(), head.offset())));
                }
                complete = Map.copyOf(result);
                if (settled) return complete;
            }
            if (pending == null || !pending.isEmpty()) {
                disagreedSince = null;
            } else if (disagreedSince == null) {
                disagreedSince = System.nanoTime();
            } else if (System.nanoTime() - disagreedSince >= settle.toNanos()) {
                return complete;
            }
            if (System.nanoTime() - deadline >= 0) return complete == null ? unavailable(stored) : complete;
            pause();
        }
    }

    private static Map<Shard, Observation> unavailable(Map<Shard, Read> stored) {
        var result = new HashMap<Shard, Observation>();
        stored.forEach((shard, offset) -> result.put(shard,
                new Observation(new Reads(offset, NonValue.UNAVAILABLE), null)));
        return Map.copyOf(result);
    }

    private Map<Shard, Read> readOffsets() {
        var result = new HashMap<Shard, Read>();
        for (var shard : heads.keySet()) {
            result.put(shard, CheckpointRecoveryAdapter.offsetRead(offsets.offset(SourcePositionCodec.encodePartition(
                    new SourcePositionCodec.Partition(shard.streamIncarnation(), shard.shardId())))));
        }
        return result;
    }

    /** Advances every head through the committed log. Returns the shards whose latest state is unresolved,
     * or null if the scan could not cover the whole log. */
    private Set<Shard> readWitnesses(long deadline) {
        var stable = committed.endOffsets(partitions);
        while (partitions.stream().anyMatch(p -> committed.position(p) < stable.get(p))) {
            if (System.nanoTime() - deadline >= 0) return null;
            for (var record : committed.poll(POLL)) {
                var shard = record.key() == null ? null : tracked.get(Bytes.wrap(record.key()));
                if (shard != null) {
                    var partition = new TopicPartition(record.topic(), record.partition());
                    heads.compute(shard, (key, head) -> advance(key, head, partition, record.offset(), record.value()));
                }
            }
        }
        // Captured after the committed read, so [position, end) is everything that read could not show.
        var end = uncommitted.endOffsets(partitions);
        var behind = new ArrayList<TopicPartition>();
        for (var partition : partitions) {
            long position = committed.position(partition);
            // A log shorter than what was already read is a stale leader or a replaced topic.
            if (end.get(partition) < position) return null;
            if (position < end.get(partition)) behind.add(partition);
        }
        // All or none, because a poll returns records of every partition. The client logs each seek at INFO.
        if (!behind.isEmpty()) partitions.forEach(p -> uncommitted.seek(p, committed.position(p)));
        var pending = new HashSet<Shard>();
        while (behind.stream().anyMatch(p -> uncommitted.position(p) < end.get(p))) {
            if (System.nanoTime() - deadline >= 0) return null;
            for (var record : uncommitted.poll(POLL)) {
                var shard = record.key() == null ? null : tracked.get(Bytes.wrap(record.key()));
                if (shard != null) pending.add(shard);
            }
        }
        return pending;
    }

    /** Compaction can remove predecessors of the first witness seen, but never leaves a later gap, so every
     * later witness must link to the one before it. Any violation is permanent for this reader. */
    private static Head advance(Shard shard, Head head, TopicPartition partition, long offset, byte[] value) {
        var invalid = new Head(NonValue.INVALID, null, partition, offset);
        if (head != NONE && (head.checkpoint() == null || !head.partition().equals(partition))) return invalid;
        if (value == null) return new Head(NonValue.TOMBSTONE, null, partition, offset);
        try {
            var witness = CheckpointWireCodec.decodeWitness(value, wire(shard));
            if (head != NONE && !(witness.link() instanceof CheckpointWireCodec.Linked linked
                    && linked.predecessor().equals(head.checkpoint()))) return invalid;
            return new Head(CheckpointRecoveryAdapter.present(value), witness.checkpoint(), partition, offset);
        } catch (IllegalArgumentException malformed) {
            return invalid;
        }
    }

    private static boolean agrees(Shard shard, Read offset, Head head) {
        return head.checkpoint() == null ? head == NONE && offset == NonValue.ABSENT
                : head.checkpoint().equals(CheckpointRecoveryAdapter.checkpoint(offset, wire(shard)));
    }

    private static CheckpointWireCodec.Shard wire(Shard shard) {
        return new CheckpointWireCodec.Shard(shard.streamIncarnation(), shard.shardId());
    }

    private static void pause() {
        try {
            Thread.sleep(RETRY_MILLIS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new ConnectException("Interrupted while reading stored checkpoints", e);
        }
    }

    @Override public void close() {
        try {
            committed.close(Duration.ofSeconds(2));
        } finally {
            uncommitted.close(Duration.ofSeconds(2));
        }
    }
}
