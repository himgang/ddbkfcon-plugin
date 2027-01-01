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
import java.util.EnumSet;
import java.util.Set;
import org.testng.annotations.Test;

import static io.github.himgang.ddbkfcon.connector.RetentionAdmissionGate.*;
import static org.testng.Assert.assertEquals;

public class RetentionAdmissionGateTest {
    private static final String STREAM = "synthetic-stream-incarnation";
    private static final Instant AS_OF = Instant.parse("2000-01-01T00:00:00Z");
    private static final StopEnvelope ENVELOPE = new StopEnvelope(
            Duration.ofMinutes(10), Duration.ofMinutes(8), Duration.ofMinutes(2));

    @Test
    public void admitsOnlyInsideAnIndependentlyAttestedEnvelope() {
        assertEquals(evaluate(STREAM, AS_OF, evidence(Duration.ofMinutes(7), ENVELOPE, allChecks())), Decision.ADMIT);
    }

    @Test
    public void everyPositiveCheckIsRequired() {
        for (var check : VerifiedCheck.values()) {
            var checks = allChecks();
            checks.remove(check);
            assertEquals(evaluate(STREAM, AS_OF, evidence(Duration.ZERO, ENVELOPE, checks)),
                    Decision.UNVERIFIED, check.name());
        }
        var checks = allChecks();
        var snapshot = evidence(Duration.ZERO, ENVELOPE, checks);
        checks.clear();
        assertEquals(evaluate(STREAM, AS_OF, snapshot), Decision.ADMIT);
    }

    @Test
    public void rejectsUnknownStaleFutureAndWrongIncarnationEvidence() {
        var valid = evidence(Duration.ZERO, ENVELOPE, allChecks());
        assertEquals(evaluate(STREAM, AS_OF, null), Decision.UNVERIFIED);
        assertEquals(evaluate(STREAM + "-recreated", AS_OF, valid), Decision.UNVERIFIED);
        assertEquals(evaluate(STREAM, AS_OF.minusNanos(1), valid), Decision.UNVERIFIED);
        assertEquals(evaluate(STREAM, AS_OF.plusSeconds(30), valid), Decision.UNVERIFIED);
        assertEquals(evaluate(STREAM, AS_OF, evidence(null, ENVELOPE, allChecks())), Decision.UNVERIFIED);
        assertEquals(evaluate(STREAM, AS_OF, evidence(Duration.ofNanos(-1), ENVELOPE, allChecks())),
                Decision.UNVERIFIED);
    }

    @Test
    public void requiresARealStopMarginWithinTheRetentionLimit() {
        assertInvalid(new StopEnvelope(Duration.ofMinutes(10), Duration.ofMinutes(8), Duration.ZERO));
        assertInvalid(new StopEnvelope(Duration.ofMinutes(10), Duration.ofMinutes(8), Duration.ofMinutes(3)));
        assertInvalid(new StopEnvelope(Duration.ofMinutes(10), Duration.ofMinutes(10), Duration.ofNanos(1)));
        assertInvalid(new StopEnvelope(Duration.ofMinutes(10), Duration.ZERO, Duration.ofNanos(1)));
        assertInvalid(null);
    }

    @Test
    public void stopsAtTheThresholdEvenWithoutANewObservation() {
        var nearlyExpired = evidence(Duration.ofMinutes(8).minusSeconds(5), ENVELOPE, allChecks());
        assertEquals(evaluate(STREAM, AS_OF.plusSeconds(5).minusNanos(1), nearlyExpired), Decision.ADMIT);
        assertEquals(evaluate(STREAM, AS_OF.plusSeconds(5), nearlyExpired), Decision.STOP_THRESHOLD_REACHED);
        assertEquals(evaluate(STREAM, AS_OF.plusSeconds(6), nearlyExpired), Decision.STOP_THRESHOLD_REACHED);
        assertEquals(evaluate(STREAM, AS_OF, evidence(Duration.ofSeconds(Long.MAX_VALUE, 999_999_999),
                ENVELOPE, allChecks())), Decision.STOP_THRESHOLD_REACHED);
    }

    private static void assertInvalid(StopEnvelope envelope) {
        assertEquals(evaluate(STREAM, AS_OF, evidence(Duration.ZERO, envelope, allChecks())),
                Decision.INVALID_STOP_ENVELOPE);
    }

    private static Set<VerifiedCheck> allChecks() {
        return EnumSet.allOf(VerifiedCheck.class);
    }

    private static VerifiedEvidence evidence(Duration age, StopEnvelope envelope, Set<VerifiedCheck> checks) {
        return new VerifiedEvidence(STREAM, AS_OF, AS_OF.plusSeconds(30), age, envelope, checks);
    }
}
