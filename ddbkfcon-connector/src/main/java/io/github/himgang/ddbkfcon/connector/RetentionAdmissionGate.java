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

import java.time.Duration;
import java.time.Instant;
import java.util.Set;

/** Pure, point-in-time check of supplied retention evidence; not a continuity verifier or release approval. */
public final class RetentionAdmissionGate {
    private RetentionAdmissionGate() { }

    public enum Decision { ADMIT, UNVERIFIED, INVALID_STOP_ENVELOPE, STOP_THRESHOLD_REACHED }

    public enum VerifiedCheck {
        BASELINE_AND_PRE_BOUNDARY_DISPOSITION,
        CONTIGUOUS_DURABLE_PROGRESS_AND_REQUIRED_ANCESTRY,
        OWNERSHIP_FENCED,
        NO_UNRESOLVED_GAP,
        CONSERVATIVE_AGE_BOUND_AND_TIME_SEMANTICS,
        STOP_MARGIN_AND_MONITORING_EFFECTIVE
    }

    /** No defaults: the verifier must justify the horizon, threshold and required positive stop margin. */
    public record StopEnvelope(Duration retentionLimit, Duration stopThreshold, Duration requiredStopMargin) { }

    /**
     * Trust boundary: only an independent verifier may supply positive checks. The gate cannot establish
     * their provenance or truth. The age bound at observedAt covers the oldest potentially unread required
     * record across all shards, including discovery/recovery backlog and time uncertainty. The verifier
     * must justify aging that bound by elapsed evaluation time and a freshness deadline for every check.
     * It must withdraw evidence on monitoring failure, loss of ownership or a possible gap; successful
     * iterator operations, reset, and newer offsets alone cannot reestablish evidence.
     */
    public record VerifiedEvidence(String streamArn, Instant observedAt, Instant validUntil,
                                   Duration oldestPotentiallyUnreadAge, StopEnvelope envelope,
                                   Set<VerifiedCheck> checks) {
        public VerifiedEvidence {
            checks = checks == null ? Set.of() : Set.copyOf(checks);
        }
    }

    /** ADMIT only clears this check at now; callers still need the checkpoint and ownership protocols. */
    public static Decision evaluate(String expectedStreamArn, Instant now, VerifiedEvidence evidence) {
        if (expectedStreamArn == null || expectedStreamArn.isBlank() || evidence == null
                || !expectedStreamArn.equals(evidence.streamArn()) || now == null
                || evidence.observedAt() == null || evidence.validUntil() == null
                || now.isBefore(evidence.observedAt()) || !now.isBefore(evidence.validUntil())
                || evidence.oldestPotentiallyUnreadAge() == null || evidence.oldestPotentiallyUnreadAge().isNegative()
                || evidence.checks().size() != VerifiedCheck.values().length) {
            return Decision.UNVERIFIED;
        }
        var envelope = evidence.envelope();
        if (envelope == null || !positive(envelope.retentionLimit()) || !positive(envelope.stopThreshold())
                || !positive(envelope.requiredStopMargin())
                || envelope.stopThreshold().compareTo(envelope.retentionLimit()) >= 0
                || envelope.retentionLimit().minus(envelope.stopThreshold()).compareTo(envelope.requiredStopMargin()) < 0) {
            return Decision.INVALID_STOP_ENVELOPE;
        }
        // Compare remaining headroom to elapsed time rather than adding to a potentially huge age bound.
        var headroom = envelope.stopThreshold().minus(evidence.oldestPotentiallyUnreadAge());
        return Duration.between(evidence.observedAt(), now).compareTo(headroom) < 0
                ? Decision.ADMIT : Decision.STOP_THRESHOLD_REACHED;
    }

    private static boolean positive(Duration duration) {
        return duration != null && duration.compareTo(Duration.ZERO) > 0;
    }
}
