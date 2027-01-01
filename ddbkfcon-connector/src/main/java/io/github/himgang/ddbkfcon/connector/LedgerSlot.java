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

import io.github.himgang.ddbkfcon.connector.StartingPositionVerifier.Baseline;
import io.github.himgang.ddbkfcon.connector.StartingPositionVerifier.BoundEvidence;
import io.github.himgang.ddbkfcon.connector.StartingPositionVerifier.Cut;
import io.github.himgang.ddbkfcon.connector.StartingPositionVerifier.Horizon;
import io.github.himgang.ddbkfcon.connector.StartingPositionVerifier.Recovery;
import io.github.himgang.ddbkfcon.connector.StartingPositionVerifier.StartPosition;
import io.github.himgang.ddbkfcon.coordination.CheckpointReconciler.Action;
import io.github.himgang.ddbkfcon.coordination.CheckpointReconciler.Head;
import io.github.himgang.ddbkfcon.coordination.CheckpointReconciler.NoAttempt;
import io.github.himgang.ddbkfcon.coordination.CheckpointReconciler.Preconditions;
import io.github.himgang.ddbkfcon.coordination.CheckpointReconciler.Shard;
import io.github.himgang.ddbkfcon.coordination.CheckpointRecoveryAdapter;
import io.github.himgang.ddbkfcon.coordination.CheckpointRecoveryAdapter.Attestation;
import io.github.himgang.ddbkfcon.coordination.CheckpointRecoveryAdapter.Authority;
import io.github.himgang.ddbkfcon.coordination.CheckpointWireCodec;
import io.github.himgang.ddbkfcon.coordination.FixedSlotOwnershipValidator.Deployment;
import io.github.himgang.ddbkfcon.coordination.FixedSlotOwnershipValidator.Manifest;
import io.github.himgang.ddbkfcon.coordination.FixedSlotOwnershipValidator.Slot;
import io.github.himgang.ddbkfcon.coordination.ShardLedger;
import io.github.himgang.ddbkfcon.coordination.ShardLedger.Entry;
import io.github.himgang.ddbkfcon.coordination.ShardLedger.ExactSequence;
import io.github.himgang.ddbkfcon.coordination.StoredCheckpointReader.Observation;
import java.time.Clock;
import java.time.Duration;
import java.util.Arrays;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.apache.kafka.connect.errors.ConnectException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** A task's side of the shard ledger: checks its assignment against the ledger once, then decides every
 * shard's starting point from the ledger and the stored state on each poll.
 *
 * <p>The ledger copy is read at task start and only ages. That is safe because entries never move or restart,
 * and an old mark only makes rewind detection less precise. */
final class LedgerSlot implements SyntheticFixedSlotRuntime.ExactEvidence {
    private static final Duration TIMEOUT = Duration.ofSeconds(30);
    /** The first observation reads the whole witness topic; later ones only what is new. */
    static final Duration FIRST_TIMEOUT = Duration.ofMinutes(5);
    private static final Logger LOG = LoggerFactory.getLogger(LedgerSlot.class);
    /** DynamoDB may trim a record at 24 hours. The last hour covers clock differences, rounded creation times,
     * a listing that reports a closed shard as open, and the time a read takes. */
    static final Duration STOP = Duration.ofHours(23);
    static final Duration WARN = Duration.ofHours(12);
    static final Duration MAX_CLOCK_LAG = Duration.ofMinutes(5);
    private static final RetentionAdmissionGate.StopEnvelope ENVELOPE = new RetentionAdmissionGate.StopEnvelope(
            Duration.ofHours(24), STOP, Duration.ofHours(1));
    /** Longer than any one read; the age keeps counting while the evidence is valid. */
    private static final Duration VALID = Duration.ofMinutes(10);

    /** {@link io.github.himgang.ddbkfcon.coordination.StoredCheckpointReader#observe}. */
    @FunctionalInterface
    interface Stored {
        Map<Shard, Observation> observe(Duration timeout);
    }

    private final Manifest manifest;
    private final Map<Shard, Entry> entries;
    private final Stored stored;
    private final Clock clock;
    private boolean caughtUp;
    private final Set<Shard> warned = new HashSet<>();

    LedgerSlot(Manifest manifest, Map<Shard, Entry> entries, Stored stored, Clock clock) {
        this.manifest = manifest;
        this.entries = Map.copyOf(entries);
        this.stored = stored;
        this.clock = clock;
    }

    /** The ledger entries for the shards in a task config. Rejects any shard the ledger gives to another slot. */
    static Map<Shard, Entry> assigned(Map<String, String> config, int slot, String stream,
                                      Map<CheckpointWireCodec.Shard, Entry> ledger) {
        long generation = Long.parseLong(config.get(FixedSlotAlphaBoundary.GENERATION));
        var result = new HashMap<Shard, Entry>();
        Arrays.stream(config.get(FixedSlotAlphaBoundary.SHARDS).split(",")).filter(id -> !id.isEmpty()).forEach(id -> {
            var entry = ledger.get(new CheckpointWireCodec.Shard(stream, id));
            if (entry == null || entry.slot() != slot || entry.generation() > generation) {
                throw new ConnectException("The ledger does not assign " + id + " to slot " + slot);
            }
            result.put(new Shard(stream, id), entry);
        });
        return result;
    }

    /** The published manifest as far as this task can check it. Other slots are left empty: a newer ledger may
     * already differ from the configs they are running. */
    static Manifest manifest(Map<String, String> config, Deployment deployment, int slot, int slots,
                             Set<Shard> assigned) {
        long generation = Long.parseLong(config.get(FixedSlotAlphaBoundary.GENERATION));
        var mine = assigned.stream().map(Shard::shardId).sorted().toList();
        return new Manifest(deployment, generation, IntStream.range(0, slots).mapToObj(i ->
                new Slot(Integer.toString(i), generation, i == slot ? mine : List.<String>of())).toList());
    }

    @Override public SyntheticFixedSlotRuntime.ExactReadCut current() {
        var observed = stored.observe(caughtUp ? TIMEOUT : FIRST_TIMEOUT);
        caughtUp = true;
        return new SyntheticFixedSlotRuntime.ExactReadCut(manifest, entries.entrySet().stream().collect(
                Collectors.toMap(Map.Entry::getKey, e -> shard(e.getKey(), e.getValue(), observed.get(e.getKey())))));
    }

    private SyntheticFixedSlotRuntime.ExactShard shard(Shard shard, Entry entry, Observation observed) {
        var outcome = ShardLedger.decide(entry.shard(), entry, observed.reads(), observed.position());
        if (outcome.action() == Action.HALT) {
            throw new ConnectException("Cannot continue shard " + shard.shardId() + ": " + outcome.reason());
        }
        StartPosition position = outcome.anchor() instanceof Head head ? new Recovery(head.latest().checkpoint())
                : switch (entry.start()) {
                    case ExactSequence exact -> new Baseline(exact.sequence());
                    case ShardLedger.CreatedSince since -> new StartingPositionVerifier.CreatedSince(since.time());
                    case ShardLedger.TrimHorizon ignored -> Horizon.INSTANCE;
                };
        var cut = new Cut(shard, UUID.randomUUID().toString(), position);
        // Fencing comes from Connect's per-task transactional ID, visibility from the stored-state reader, and
        // lineage from the ledger, which plans a shard only after its parent finished. The age check below
        // covers retained history.
        var checks = new Preconditions(true, true, true, true);
        return new SyntheticFixedSlotRuntime.ExactShard(cut, observed.reads(), Map.of(), new BoundEvidence(cut,
                retention(shard, entry, observed, outcome.action()),
                new Authority(new Attestation(checks, outcome.anchor(), NoAttempt.INSTANCE), Set.of(), Map.of())));
    }

    /** How old the oldest unread change can be, from the committed witness or else the ledger. Never guesses
     * from what a read returns: DynamoDB need not report that records were trimmed. */
    private RetentionAdmissionGate.VerifiedEvidence retention(Shard shard, Entry entry, Observation observed, Action action) {
        var now = clock.instant();
        var age = Duration.ZERO;
        if (action != Action.COMPLETE) {
            var since = entry.nothingUnreadBefore();
            var witnessed = CheckpointRecoveryAdapter.unreadSince(observed.witness(), entry.shard());
            if (witnessed != null && witnessed.isAfter(since)) since = witnessed;
            if (since.isAfter(now.plus(MAX_CLOCK_LAG))) {
                throw new ConnectException("This worker's clock is behind the stream's: shard " + shard.shardId()
                        + " has changes from " + since + " and the clock says " + now);
            }
            if (since.isBefore(now)) age = Duration.between(since, now);
            if (age.compareTo(STOP) >= 0) {
                throw new ConnectException("Shard " + shard.shardId() + " may have unread changes from " + since
                        + ". DynamoDB can delete them after 24 hours, so continuing could skip changes");
            }
            if (age.compareTo(WARN) < 0) {
                warned.remove(shard);
            } else if (warned.add(shard)) {
                LOG.warn("Shard {} may have unread changes from {}; reading stops when they are {} hours old",
                        shard.shardId(), since, STOP.toHours());
            }
        }
        return new RetentionAdmissionGate.VerifiedEvidence(shard.streamIncarnation(), now, now.plus(VALID), age,
                ENVELOPE, EnumSet.allOf(RetentionAdmissionGate.VerifiedCheck.class));
    }
}
