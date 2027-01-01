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

import io.github.himgang.ddbkfcon.coordination.CheckpointReconciler.Action;
import io.github.himgang.ddbkfcon.coordination.CheckpointReconciler.Anchor;
import io.github.himgang.ddbkfcon.coordination.CheckpointReconciler.Fresh;
import io.github.himgang.ddbkfcon.coordination.CheckpointReconciler.Head;
import io.github.himgang.ddbkfcon.coordination.CheckpointRecoveryAdapter.NonValue;
import io.github.himgang.ddbkfcon.coordination.CheckpointRecoveryAdapter.Reads;
import io.github.himgang.ddbkfcon.coordination.CheckpointWireCodec.Checkpoint;
import io.github.himgang.ddbkfcon.coordination.CheckpointWireCodec.Kind;
import io.github.himgang.ddbkfcon.coordination.CheckpointWireCodec.Shard;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Map;

/** Record types, transitions and recovery rules for the shard ledger. Pure: no Kafka access, and nothing
 * here establishes that a supplied record is the current one or that its writer was fenced.
 *
 * <p>The ledger exists because absent offsets and witnesses look the same for a new shard and for lost
 * state. A shard may start only from a PLANNED entry, and a ledger is valid only with its {@link Init}
 * record, which is written once, at the first start. */
public final class ShardLedger {
    private ShardLedger() { }

    /** What the ledger was created for. Topic IDs distinguish a recreated topic from the original. The offset
     * topic ID is "unknown" when the connector was started from its configuration, because Connect does not tell a
     * plugin which topic it uses. */
    public record Binding(String kafkaClusterId, String connector, String streamIncarnation, int slotCount,
                          String offsetTopicId, String witnessTopicId, String ledgerTopicId, String dataTopic,
                          Delivery delivery) {
        public Binding(String kafkaClusterId, String connector, String streamIncarnation, int slotCount,
                       String offsetTopicId, String witnessTopicId, String ledgerTopicId, String dataTopic) {
            this(kafkaClusterId, connector, streamIncarnation, slotCount, offsetTopicId, witnessTopicId, ledgerTopicId,
                    dataTopic, Delivery.EXACTLY_ONCE);
        }

        public Binding {
            require(delivery != null, "missing delivery guarantee");
            require(slotCount >= 1, "at least one slot is required");
            require(List.of(kafkaClusterId, connector, streamIncarnation, offsetTopicId, witnessTopicId, ledgerTopicId,
                    dataTopic).stream().noneMatch(String::isBlank), "blank identity in the ledger binding");
        }
    }

    /** The two recover from different saved state, so a deployment keeps the one it started with. */
    public enum Delivery { AT_LEAST_ONCE, EXACTLY_ONCE }

    public enum InitialPosition { TRIM_HORIZON, LATEST }

    /** Written once, at the first start. Changes created after {@code createdAt} must all be delivered. Older
     * ones are read if still retained, or skipped if the initial position is LATEST. */
    public record Init(String ledgerId, Binding binding, Instant createdAt, InitialPosition initialPosition) {
        /** Worker and DynamoDB clocks may differ by this much without a change being skipped by mistake. */
        static final Duration LATEST_MARGIN = Duration.ofMinutes(5);

        public Init {
            require(ledgerId != null && !ledgerId.isBlank() && binding != null && createdAt != null
                    && initialPosition != null, "incomplete init record");
            createdAt = createdAt.truncatedTo(ChronoUnit.MILLIS);
        }

        public Init(String ledgerId, Binding binding, Instant createdAt) {
            this(ledgerId, binding, createdAt, InitialPosition.TRIM_HORIZON);
        }

        /** Where every shard of this deployment starts. */
        public Start start() {
            return initialPosition == InitialPosition.LATEST ? new CreatedSince(createdAt.minus(LATEST_MARGIN))
                    : TrimHorizon.INSTANCE;
        }
    }

    public sealed interface Start permits TrimHorizon, CreatedSince, ExactSequence { }
    /** Like {@link TrimHorizon}, but the shard's leading changes from before this time are skipped. */
    public record CreatedSince(Instant time) implements Start {
        public CreatedSince {
            time = time.truncatedTo(ChronoUnit.MILLIS);
        }
    }
    /** Everything DynamoDB still retains when the shard is first read. Older changes are not covered. */
    public enum TrimHorizon implements Start { INSTANCE }
    /** Inclusive. */
    public record ExactSequence(String sequence) implements Start { }

    public enum Status { PLANNED, STARTED, FINISHED }

    /** A committed witness the connector has seen, where, and its unread-since time if it had one. */
    public record Mark(int partition, long offset, Checkpoint checkpoint, Instant unreadSince) {
        public Mark {
            require(partition >= 0 && offset >= 0 && checkpoint != null, "invalid mark");
        }

        public Mark(int partition, long offset, Checkpoint checkpoint) {
            this(partition, offset, checkpoint, null);
        }
    }

    /** One shard. The parent is null when it has none that must be read first. The mark is null exactly
     * while PLANNED. No change that must be delivered from this shard was created before {@code unreadSince}. */
    public record Entry(Shard shard, int slot, String parentShardId, Start start, Instant unreadSince,
                        long generation, Status status, Mark mark) {
        public Entry {
            require(shard != null && slot >= 0 && start != null && unreadSince != null && generation >= 0
                    && status != null, "incomplete ledger entry");
            unreadSince = unreadSince.truncatedTo(ChronoUnit.MILLIS);
            require(!shard.shardId().equals(parentShardId), "shard is its own parent");
            require((status == Status.PLANNED) == (mark == null), "mark does not match status");
            if (mark != null) {
                require(mark.checkpoint().shard().equals(shard)
                        && mark.checkpoint().assignmentGeneration() >= generation
                        && (status == Status.FINISHED) == (mark.checkpoint().kind() == Kind.SHARD_END),
                        "mark does not belong to this entry");
            }
        }

        /** The latest time before which nothing that must be delivered is unread, as far as the ledger knows. */
        public Instant nothingUnreadBefore() {
            return mark == null ? unreadSince : later(unreadSince, mark.unreadSince());
        }
    }

    /** Throws unless the ledger was initialized for exactly this deployment. A missing record is an error
     * here; deciding that it is a first start needs other evidence. */
    public static void admit(Init init, String configuredLedgerId, Binding actual) {
        require(init != null, "ledger has no init record");
        require(init.ledgerId().equals(configuredLedgerId), "connector is configured for a different ledger");
        admit(init, actual);
    }

    /** As above, for a connector configuration that does not name a ledger. */
    public static void admit(Init init, Binding actual) {
        require(init != null, "ledger has no init record");
        var expected = init.binding();
        require(actual != null && expected.kafkaClusterId().equals(actual.kafkaClusterId()), "Kafka cluster changed");
        require(expected.connector().equals(actual.connector()), "connector name changed");
        require(expected.streamIncarnation().equals(actual.streamIncarnation()), "DynamoDB stream changed");
        require(expected.slotCount() == actual.slotCount(), "slot count changed");
        require(expected.offsetTopicId().equals(actual.offsetTopicId()), "offset topic was recreated");
        require(expected.witnessTopicId().equals(actual.witnessTopicId()), "witness topic was recreated");
        require(expected.ledgerTopicId().equals(actual.ledgerTopicId()), "ledger topic was recreated");
        require(expected.dataTopic().equals(actual.dataTopic()), "output topic changed");
        require(expected.delivery() == actual.delivery(), "delivery guarantee changed (exactly.once.support)");
    }

    static Instant later(Instant known, Instant other) {
        return other != null && other.isAfter(known) ? other : known;
    }

    /** A new PLANNED entry. A parent must already be FINISHED. Entries never move or restart.
     * A shard without a parent is covered from the init record onwards; a child's changes are never older
     * than what its parent still had unread. */
    public static Entry plan(Init init, Map<Shard, Entry> current, Shard shard, int slot, String parentShardId,
                             Start start, Instant unreadSince, long generation) {
        require(init != null && shard != null
                && init.binding().streamIncarnation().equals(shard.streamIncarnation()), "shard is from another stream");
        require(slot < init.binding().slotCount(), "slot outside the fixed range");
        require(!current.containsKey(shard), "shard is already planned");
        if (parentShardId != null) {
            var parent = current.get(new Shard(shard.streamIncarnation(), parentShardId));
            require(parent != null && parent.status() == Status.FINISHED, "parent shard is not finished");
            require(!unreadSince.isBefore(parent.nothingUnreadBefore()), "child would be covered from before its parent");
        } else {
            require(unreadSince.equals(init.createdAt()), "a shard without a parent is covered from the init record");
        }
        return new Entry(shard, slot, parentShardId, start, unreadSince, generation, Status.PLANNED, null);
    }

    /** Records a later committed witness: STARTED for progress, FINISHED for the shard's end. */
    public static Entry advance(Entry entry, Mark seen) {
        if (seen.equals(entry.mark())) return entry;
        require(entry.status() != Status.FINISHED, "shard is already finished");
        if (entry.mark() != null) {
            require(seen.partition() == entry.mark().partition() && seen.offset() > entry.mark().offset()
                    && !seen.checkpoint().equals(entry.mark().checkpoint()), "mark does not move forward");
        }
        return new Entry(entry.shard(), entry.slot(), entry.parentShardId(), entry.start(), entry.unreadSince(), entry.generation(),
                seen.checkpoint().kind() == Kind.SHARD_END ? Status.FINISHED : Status.STARTED, seen);
    }

    /** Where the observed witness sits in the witness topic. */
    public record WitnessOffset(int partition, long offset) { }

    /** The anchor is null exactly when halting. It is input for {@link CheckpointRecoveryAdapter#recover},
     * which still applies the ownership, visibility, lineage and retention checks. */
    public record Outcome(Action action, Anchor anchor, String reason) { }

    /** Compares one ledger entry with the stored offset and witness. The position is null when no witness
     * was observed. A rewind that stops at or after the mark is not detectable here. */
    public static Outcome decide(Shard shard, Entry entry, Reads reads, WitnessOffset position) {
        if (entry == null) return halt("shard is not in the ledger");
        if (!entry.shard().equals(shard)) return halt("ledger entry is for another shard");
        var model = new CheckpointReconciler.Shard(shard.streamIncarnation(), shard.shardId());
        if (reads.offset() == NonValue.ABSENT && reads.witness() == NonValue.ABSENT) {
            return entry.status() == Status.PLANNED
                    ? new Outcome(Action.START, new Fresh(model), "planned shard with no stored state")
                    : halt("stored state was lost");
        }
        var offset = CheckpointRecoveryAdapter.checkpoint(reads.offset(), shard);
        var witness = CheckpointRecoveryAdapter.witness(reads.witness(), model);
        if (offset == null || witness == null || position == null) {
            return halt("stored offset or witness is missing, unavailable or invalid");
        }
        var checkpoint = CheckpointRecoveryAdapter.toWire(witness.checkpoint());
        if (!checkpoint.equals(offset)) return halt("stored offset and witness disagree");
        if (checkpoint.assignmentGeneration() < entry.generation()) return halt("stored state predates the plan");
        var mark = entry.mark();
        if (mark != null) {
            if (position.partition() != mark.partition()) return halt("witness moved to another partition");
            if (position.offset() < mark.offset()) return halt("stored state was rewound");
            if ((position.offset() == mark.offset()) != checkpoint.equals(mark.checkpoint())) {
                return halt("witness history was rewritten");
            }
            if (entry.status() == Status.FINISHED && position.offset() != mark.offset()) {
                return halt("finished shard has later state");
            }
        }
        return new Outcome(checkpoint.kind() == Kind.SHARD_END ? Action.COMPLETE : Action.RESUME, new Head(witness),
                "stored state agrees with the ledger");
    }

    private static Outcome halt(String reason) {
        return new Outcome(Action.HALT, null, reason);
    }
}
