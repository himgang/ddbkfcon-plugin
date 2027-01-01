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

import io.github.himgang.ddbkfcon.connector.StartingPositionVerifier.Cut;
import io.github.himgang.ddbkfcon.connector.StartingPositionVerifier.Recovery;
import io.github.himgang.ddbkfcon.connector.StartingPositionVerifier.StartPosition;
import io.github.himgang.ddbkfcon.coordination.CheckpointReconciler.Kind;
import io.github.himgang.ddbkfcon.coordination.CheckpointReconciler.Shard;
import io.github.himgang.ddbkfcon.coordination.CheckpointRecoveryAdapter;
import io.github.himgang.ddbkfcon.coordination.SavedOffset;
import io.github.himgang.ddbkfcon.coordination.ShardLedger;
import io.github.himgang.ddbkfcon.coordination.ShardLedger.Entry;
import io.github.himgang.ddbkfcon.coordination.ShardLedger.Mark;
import io.github.himgang.ddbkfcon.coordination.ShardLedger.Status;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.errors.RetriableException;
import org.apache.kafka.connect.source.SourceRecord;
import org.apache.kafka.connect.storage.OffsetStorageReader;

/** At-least-once delivery for one task. It reads the saved offsets once and then reads on without waiting for
 * them to be saved again. A replacement resumes from the saved offset, which can be behind what was delivered but
 * never ahead of it, so changes can repeat but not be skipped.
 *
 * <p>An old task that is still running needs no fencing for that: whatever offset it saves, it delivered everything
 * before it. */
final class AtLeastOnceSlot {
    private record Reading(Cut cut, Instant unreadSince) { }

    private final Map<Shard, Reading> reading = new HashMap<>();
    private final long generation;
    private final Clock clock;
    private final SdkFixedSlotReader reader;
    private final UnreadAge age = new UnreadAge();

    AtLeastOnceSlot(long generation, Map<Shard, Entry> assigned, OffsetStorageReader offsets, Clock clock,
                    SdkFixedSlotReader reader) {
        this.generation = generation;
        this.clock = clock;
        this.reader = reader;
        var saved = read(offsets, assigned.keySet());
        assigned.forEach((shard, entry) -> {
            var offset = accept(shard, entry, saved.get(shard));
            if (offset == null) {
                reading.put(shard, new Reading(cut(shard, LedgerSlot.start(entry)), entry.nothingUnreadBefore()));
            } else if (offset.checkpoint().kind() != Kind.SHARD_END) {
                reading.put(shard, new Reading(cut(shard, new Recovery(offset.checkpoint())),
                        later(entry.nothingUnreadBefore(), offset.unreadSince())));
            }
        });
    }

    List<SourceRecord> poll() {
        checkAges();
        // Sorted, so that the reader's rotation between shards is fair.
        var ordered = new TreeMap<String, Reading>();
        reading.forEach((shard, value) -> ordered.put(shard.shardId(), value));
        var since = new HashMap<Shard, Instant>();
        reading.forEach((shard, value) -> since.put(shard, value.unreadSince()));
        var records = reader.pollExact(new SyntheticFixedSlotRuntime.AdmittedCuts(
                ordered.values().stream().map(Reading::cut).toList(), generation, since));
        if (records.isEmpty()) return records;
        // The process may have been suspended between the check above and the read.
        checkAges();
        var last = records.get(records.size() - 1);
        var shard = reading.keySet().stream().filter(known -> partition(known).equals(last.sourcePartition()))
                .findFirst().orElseThrow();
        // What a replacement would resume from once all of this is saved.
        var next = SavedOffset.decode(last.sourceOffset(), shard);
        if (next.checkpoint().kind() == Kind.SHARD_END) {
            reading.remove(shard);
        } else {
            reading.put(shard, new Reading(cut(shard, new Recovery(next.checkpoint())), next.unreadSince()));
        }
        return records;
    }

    private void checkAges() {
        var now = clock.instant();
        reading.forEach((shard, value) -> age.check(shard, value.unreadSince(), now));
    }

    /** The ledger changes that the saved offsets show: a shard's first saved offset starts it, and its end finishes
     * it. Later progress is not recorded, because a saved offset may move back. */
    static List<Entry> progress(OffsetStorageReader offsets, Map<?, Entry> ledger) {
        var unfinished = new HashMap<Shard, Entry>();
        for (var entry : ledger.values()) {
            if (entry.status() != Status.FINISHED) {
                unfinished.put(new Shard(entry.shard().streamIncarnation(), entry.shard().shardId()), entry);
            }
        }
        var saved = read(offsets, unfinished.keySet());
        var changes = new ArrayList<Entry>();
        unfinished.forEach((shard, entry) -> {
            var offset = accept(shard, entry, saved.get(shard));
            if (offset == null) return;
            boolean finished = offset.checkpoint().kind() == Kind.SHARD_END;
            if (!finished && entry.status() == Status.STARTED) return;
            // There is no witness to point at, so the mark's place is only its order: started, then finished.
            changes.add(ShardLedger.advance(entry, new Mark(0, finished ? 1 : 0,
                    CheckpointRecoveryAdapter.toWire(offset.checkpoint()), offset.unreadSince())));
        });
        return changes;
    }

    /** The saved offset, or null for a shard that may start from the beginning. */
    private static SavedOffset accept(Shard shard, Entry entry, Map<String, Object> saved) {
        final SavedOffset offset;
        try {
            offset = SavedOffset.decode(saved, shard);
        } catch (IllegalArgumentException invalid) {
            throw new ConnectException("Cannot continue shard " + shard.shardId() + ": " + invalid.getMessage(), invalid);
        }
        if (offset == null) {
            if (entry.status() == Status.PLANNED) return null;
            throw new ConnectException("Cannot continue shard " + shard.shardId() + ": its saved offset was lost");
        }
        if (offset.checkpoint().assignmentGeneration() < entry.generation()) {
            throw new ConnectException("Cannot continue shard " + shard.shardId() + ": its saved offset predates the plan");
        }
        return offset;
    }

    private static Map<Shard, Map<String, Object>> read(OffsetStorageReader offsets, Collection<Shard> shards) {
        final Map<Map<String, String>, Map<String, Object>> found;
        try {
            found = offsets.offsets(shards.stream().map(AtLeastOnceSlot::partition).toList());
        } catch (ConnectException unavailable) {
            throw new RetriableException("Could not read the saved offsets", unavailable);
        }
        var result = new HashMap<Shard, Map<String, Object>>();
        for (var shard : shards) result.put(shard, found.get(partition(shard)));
        return result;
    }

    private static Map<String, String> partition(Shard shard) {
        return SourcePositionCodec.encodePartition(new SourcePositionCodec.Partition(shard.streamIncarnation(), shard.shardId()));
    }

    private static Cut cut(Shard shard, StartPosition position) {
        return new Cut(shard, UUID.randomUUID().toString(), position);
    }

    private static Instant later(Instant one, Instant other) { return one.isAfter(other) ? one : other; }
}
