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
package org.example.ddbkfcon.connector;

import java.time.Duration;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.apache.kafka.connect.errors.ConnectException;
import org.example.ddbkfcon.connector.StartingPositionVerifier.Baseline;
import org.example.ddbkfcon.connector.StartingPositionVerifier.BoundEvidence;
import org.example.ddbkfcon.connector.StartingPositionVerifier.Cut;
import org.example.ddbkfcon.connector.StartingPositionVerifier.Horizon;
import org.example.ddbkfcon.connector.StartingPositionVerifier.Recovery;
import org.example.ddbkfcon.connector.StartingPositionVerifier.StartPosition;
import org.example.ddbkfcon.coordination.CheckpointReconciler.Action;
import org.example.ddbkfcon.coordination.CheckpointReconciler.Head;
import org.example.ddbkfcon.coordination.CheckpointReconciler.NoAttempt;
import org.example.ddbkfcon.coordination.CheckpointReconciler.Preconditions;
import org.example.ddbkfcon.coordination.CheckpointReconciler.Shard;
import org.example.ddbkfcon.coordination.CheckpointRecoveryAdapter.Attestation;
import org.example.ddbkfcon.coordination.CheckpointRecoveryAdapter.Authority;
import org.example.ddbkfcon.coordination.CheckpointWireCodec;
import org.example.ddbkfcon.coordination.FixedSlotOwnershipValidator.Deployment;
import org.example.ddbkfcon.coordination.FixedSlotOwnershipValidator.Manifest;
import org.example.ddbkfcon.coordination.FixedSlotOwnershipValidator.Slot;
import org.example.ddbkfcon.coordination.ShardLedger;
import org.example.ddbkfcon.coordination.ShardLedger.Entry;
import org.example.ddbkfcon.coordination.ShardLedger.ExactSequence;
import org.example.ddbkfcon.coordination.StoredCheckpointReader.Observation;

/** A task's side of the shard ledger: checks its assignment against the ledger once, then decides every
 * shard's starting point from the ledger and the stored state on each poll.
 *
 * <p>The ledger copy is read at task start and only ages. That is safe because entries never move or restart,
 * and an old mark only makes rewind detection less precise. */
final class LedgerSlot implements SyntheticFixedSlotRuntime.ExactEvidence {
    private static final Duration TIMEOUT = Duration.ofSeconds(30);

    /** {@link org.example.ddbkfcon.coordination.StoredCheckpointReader#observe}. */
    @FunctionalInterface
    interface Stored {
        Map<Shard, Observation> observe(Duration timeout);
    }

    private final Manifest manifest;
    private final Map<Shard, Entry> entries;
    private final Stored stored;
    private final Supplier<RetentionAdmissionGate.VerifiedEvidence> retention;

    LedgerSlot(Manifest manifest, Map<Shard, Entry> entries, Stored stored,
               Supplier<RetentionAdmissionGate.VerifiedEvidence> retention) {
        this.manifest = manifest;
        this.entries = Map.copyOf(entries);
        this.stored = stored;
        this.retention = retention;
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
        var observed = stored.observe(TIMEOUT);
        var evidence = retention.get();
        return new SyntheticFixedSlotRuntime.ExactReadCut(manifest, entries.entrySet().stream().collect(
                Collectors.toMap(Map.Entry::getKey, e -> shard(e.getKey(), e.getValue(), observed.get(e.getKey()), evidence))));
    }

    private static SyntheticFixedSlotRuntime.ExactShard shard(Shard shard, Entry entry, Observation observed,
            RetentionAdmissionGate.VerifiedEvidence retention) {
        var outcome = ShardLedger.decide(entry.shard(), entry, observed.reads(), observed.position());
        if (outcome.action() == Action.HALT) {
            throw new ConnectException("Cannot continue shard " + shard.shardId() + ": " + outcome.reason());
        }
        StartPosition position = outcome.anchor() instanceof Head head ? new Recovery(head.latest().checkpoint())
                : entry.start() instanceof ExactSequence exact ? new Baseline(exact.sequence()) : Horizon.INSTANCE;
        var cut = new Cut(shard, UUID.randomUUID().toString(), position);
        // Fencing comes from Connect's per-task transactional ID, visibility from the stored-state reader, and
        // lineage from the ledger, which plans a shard only after its parent finished. Retained history is
        // decided separately by the retention evidence.
        var checks = new Preconditions(true, true, true, true);
        return new SyntheticFixedSlotRuntime.ExactShard(cut, observed.reads(), Map.of(), new BoundEvidence(cut, retention,
                new Authority(new Attestation(checks, outcome.anchor(), NoAttempt.INSTANCE), Set.of(), Map.of())));
    }
}
