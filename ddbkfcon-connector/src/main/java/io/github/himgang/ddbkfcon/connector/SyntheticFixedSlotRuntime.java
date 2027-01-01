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

import io.github.himgang.ddbkfcon.connector.StartingPositionVerifier.BoundEvidence;
import io.github.himgang.ddbkfcon.connector.StartingPositionVerifier.Cut;
import io.github.himgang.ddbkfcon.coordination.CheckpointReconciler.Action;
import io.github.himgang.ddbkfcon.coordination.CheckpointReconciler.Checkpoint;
import io.github.himgang.ddbkfcon.coordination.CheckpointReconciler.Shard;
import io.github.himgang.ddbkfcon.coordination.CheckpointRecoveryAdapter;
import io.github.himgang.ddbkfcon.coordination.CheckpointRecoveryAdapter.Authority;
import io.github.himgang.ddbkfcon.coordination.CheckpointRecoveryAdapter.Reads;
import io.github.himgang.ddbkfcon.coordination.FixedSlotOwnershipValidator.Manifest;
import java.io.IOException;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.source.SourceRecord;

/** Internal read seam, never built from Connect settings. Supplies no writer, fencing,
 * or atomicity across evidence acquisition and polling. */
final class SyntheticFixedSlotRuntime {
    private final int assignedSlot;
    private final DeploymentEvidence deployment;
    private final PrepareRead prepare;

    private SyntheticFixedSlotRuntime(int assignedSlot, DeploymentEvidence deployment, PrepareRead prepare) {
        this.assignedSlot = assignedSlot;
        this.deployment = Objects.requireNonNull(deployment);
        this.prepare = prepare;
    }

    SyntheticFixedSlotRuntime(int assignedSlot, DeploymentEvidence deployment, RecoveryEvidence recovery,
                              Clock clock, SyntheticSource source) {
        this(assignedSlot, deployment, (manifest, shards) -> {
            var checkpoints = resume(manifest, shards, recovery, clock);
            return checkpoints.isEmpty() ? List::of : () -> source.poll(checkpoints);
        });
        Objects.requireNonNull(recovery);
        Objects.requireNonNull(clock);
        Objects.requireNonNull(source);
    }

    int assignedSlot() { return assignedSlot; }
    DeploymentEvidence deployment() { return deployment; }

    static SyntheticFixedSlotRuntime withSdk(int assignedSlot, DeploymentEvidence deployment,
            ExactEvidence evidence, Clock clock, SdkFixedSlotReader reader) {
        Objects.requireNonNull(evidence);
        Objects.requireNonNull(clock);
        Objects.requireNonNull(reader);
        return new SyntheticFixedSlotRuntime(assignedSlot, deployment, (manifest, shards) -> {
            var readCut = evidence.current();
            if (readCut == null || !manifest.equals(readCut.manifest())
                    || !readCut.shards().keySet().equals(Set.copyOf(shards))) {
                throw new ConnectException("Exact read cut does not match the admitted manifest and assigned shards");
            }
            var now = clock.instant();
            var cuts = new ArrayList<Cut>(shards.size());
            var unreadSince = new HashMap<Shard, Instant>();
            for (var shard : shards) {
                var input = readCut.shards().get(shard);
                var cut = input.requested();
                if (cut == null || !shard.equals(cut.shard())) {
                    throw new ConnectException("Exact read cut targets the wrong shard: " + shard);
                }
                var action = StartingPositionVerifier.verify(cut, now, input.reads(), input.parentReads(),
                        input.evidence());
                boolean completed = StartingPositionVerifier.completed(cut, now, input.reads(),
                        input.parentReads(), input.evidence());
                if (action != Action.START && action != Action.RESUME && !completed) {
                    throw new ConnectException("No admitted exact start or resume for " + shard);
                }
                if (cut.position() instanceof StartingPositionVerifier.Recovery resume
                        && resume.checkpoint().assignmentGeneration() > manifest.generation()) {
                    throw new ConnectException("Checkpoint belongs to a future assignment for " + shard);
                }
                // A durably finished shard needs no reads, but the slot's other shards carry on.
                if (!completed) {
                    cuts.add(cut);
                    var retention = input.evidence().retention();
                    unreadSince.put(shard, retention.observedAt().minus(retention.oldestPotentiallyUnreadAge()));
                }
            }
            var admitted = new AdmittedCuts(cuts, manifest.generation(), unreadSince);
            return () -> {
                var records = reader.pollExact(admitted);
                // The process may have been suspended between the check above and the read.
                if (!records.isEmpty() && cuts.stream().anyMatch(cut -> RetentionAdmissionGate.evaluate(
                        cut.shard().streamIncarnation(), clock.instant(), readCut.shards().get(cut.shard()).evidence().retention())
                        != RetentionAdmissionGate.Decision.ADMIT)) {
                    throw new ConnectException("Retention evidence expired during the read; its records were discarded");
                }
                return records;
            };
        });
    }

    static final class AdmittedCuts {
        private final List<Cut> cuts;
        private final long generation;
        private final Map<Shard, Instant> unreadSince;
        private AdmittedCuts(List<Cut> cuts, long generation, Map<Shard, Instant> unreadSince) {
            this.cuts = List.copyOf(cuts);
            this.generation = generation;
            this.unreadSince = Map.copyOf(unreadSince);
        }
        List<Cut> cuts() { return cuts; }
        long generation() { return generation; }
        /** From the retention evidence that admitted the cut. */
        Instant unreadSince(Shard shard) { return unreadSince.get(shard); }
    }

    @FunctionalInterface
    interface ExactEvidence {
        ExactReadCut current() throws IOException;
    }

    /** Provider supplies observations and independently established bound evidence for this head. */
    record ExactReadCut(Manifest manifest, Map<Shard, ExactShard> shards) {
        ExactReadCut { shards = Map.copyOf(shards); }
    }

    record ExactShard(Cut requested, Reads reads, Map<Shard, Reads> parentReads, BoundEvidence evidence) {
        ExactShard { parentReads = Map.copyOf(parentReads); }
    }

    @FunctionalInterface
    private interface PrepareRead {
        PreparedRead prepare(Manifest manifest, List<Shard> shards) throws IOException;
    }

    @FunctionalInterface
    interface PreparedRead {
        List<SourceRecord> poll();
    }

    @FunctionalInterface
    interface DeploymentEvidence {
        /** Read the independently established published head, not a proposed successor. */
        FixedSlotAlphaBoundary.Evidence current() throws IOException;
    }

    @FunctionalInterface
    interface RecoveryEvidence {
        ReadCut current() throws IOException;
    }

    @FunctionalInterface
    interface SyntheticSource {
        List<SourceRecord> poll(List<Checkpoint> checkpoints);
    }

    /** Recovery evidence identifies the complete head under which the cut was collected. */
    record ReadCut(Manifest manifest, RetentionAdmissionGate.VerifiedEvidence retention,
                   Map<Shard, Recovery> shards) {
        ReadCut { shards = Map.copyOf(shards); }
    }

    record Recovery(Reads reads, Map<Shard, Reads> parentReads, Authority authority) {
        Recovery { parentReads = Map.copyOf(parentReads); }
    }

    PreparedRead prepare(Manifest manifest) throws IOException {
        var stream = manifest.deployment().streamId();
        var slot = manifest.slots().stream().filter(s -> s.id().equals(Integer.toString(assignedSlot)))
                .findFirst().orElseThrow();
        var shards = slot.shards().stream().sorted().map(id -> new Shard(stream, id)).toList();
        return prepare.prepare(manifest, shards);
    }

    private static List<Checkpoint> resume(Manifest manifest, List<Shard> shards, RecoveryEvidence recovery,
            Clock clock) throws IOException {
        var cut = recovery.current();
        if (cut == null || !manifest.equals(cut.manifest())) {
            throw new ConnectException("Synthetic recovery cut does not match the admitted manifest");
        }
        if (!cut.shards().keySet().equals(Set.copyOf(shards))) {
            throw new ConnectException("Synthetic recovery cut does not match the assigned shards");
        }
        var checkpoints = new ArrayList<Checkpoint>(shards.size());
        for (var shard : shards) {
            var evidence = cut.shards().get(shard);
            var decision = CheckpointRecoveryAdapter.recover(shard, evidence.reads(), evidence.parentReads(),
                    evidence.authority());
            if (decision.action() != Action.RESUME
                    || decision.checkpoint().assignmentGeneration() > manifest.generation()) {
                throw new ConnectException("No exact synthetic resume for " + shard);
            }
            checkpoints.add(decision.checkpoint());
        }
        var retention = RetentionAdmissionGate.evaluate(manifest.deployment().streamId(), clock.instant(), cut.retention());
        if (retention != RetentionAdmissionGate.Decision.ADMIT) {
            throw new ConnectException("Synthetic retention admission rejected: " + retention);
        }
        return List.copyOf(checkpoints);
    }

    @FunctionalInterface
    interface EvidenceOperation<T> {
        T run() throws IOException;
    }

    static <T> T checked(EvidenceOperation<T> operation) {
        try {
            return operation.run();
        } catch (IOException | IllegalArgumentException e) {
            throw new ConnectException("Synthetic fixed-slot evidence rejected", e);
        }
    }
}
