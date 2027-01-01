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

import static io.github.himgang.ddbkfcon.coordination.ShardLedger.*;
import static org.testng.Assert.*;

import io.github.himgang.ddbkfcon.coordination.CheckpointReconciler.Action;
import io.github.himgang.ddbkfcon.coordination.CheckpointRecoveryAdapter.NonValue;
import io.github.himgang.ddbkfcon.coordination.CheckpointRecoveryAdapter.Read;
import io.github.himgang.ddbkfcon.coordination.CheckpointRecoveryAdapter.Reads;
import io.github.himgang.ddbkfcon.coordination.CheckpointWireCodec.*;
import java.time.Instant;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class ShardLedgerTest {
    private static final Shard SHARD = new Shard("stream", "shard");
    private static final Shard CHILD = new Shard("stream", "child");
    private static final Binding BINDING = new Binding("cluster", "ddb", "stream", 2, "offsets-id", "witness-id", "ledger-id", "data");
    private static final Instant T0 = Instant.EPOCH;
    private static final Init INIT = new Init("ledger-1", BINDING, T0);

    private static final Checkpoint ONE = checkpoint("1", Kind.PROGRESS);
    private static final Checkpoint TWO = checkpoint("2", Kind.PROGRESS);
    private static final Checkpoint THREE = checkpoint("3", Kind.PROGRESS);
    private static final Checkpoint END = checkpoint("4", Kind.SHARD_END);

    private static final Entry PLANNED = plan(INIT, Map.of(), SHARD, 1, null, TrimHorizon.INSTANCE, T0, 1);
    private static final Entry STARTED = advance(PLANNED, new Mark(0, 20, TWO));
    private static final Entry FINISHED = advance(STARTED, new Mark(0, 40, END));

    @DataProvider
    public Object[][] recoveryRules() {
        Read none = NonValue.ABSENT;
        return new Object[][] {
            // Ledger entry, stored offset, stored witness, witness position, action, reason
            {null, none, none, null, Action.HALT, "not in the ledger"},
            {null, offset(ONE), witness(ONE), at(10), Action.HALT, "not in the ledger"},
            {PLANNED, none, none, null, Action.START, "planned"},
            {PLANNED, offset(ONE), witness(ONE), at(10), Action.RESUME, "agrees"},
            {PLANNED, offset(END), witness(END), at(10), Action.COMPLETE, "agrees"},
            {STARTED, none, none, null, Action.HALT, "lost"},
            {STARTED, offset(TWO), witness(TWO), at(20), Action.RESUME, "agrees"},
            {STARTED, offset(THREE), witness(THREE), at(30), Action.RESUME, "agrees"},
            {STARTED, offset(END), witness(END), at(40), Action.COMPLETE, "agrees"},
            {STARTED, offset(ONE), witness(ONE), at(10), Action.HALT, "rewound"},
            {STARTED, offset(THREE), witness(THREE), at(20), Action.HALT, "rewritten"},
            {STARTED, offset(TWO), witness(TWO), at(30), Action.HALT, "rewritten"},
            {STARTED, offset(THREE), witness(THREE), new WitnessOffset(1, 30), Action.HALT, "another partition"},
            {FINISHED, offset(END), witness(END), at(40), Action.COMPLETE, "agrees"},
            {FINISHED, none, none, null, Action.HALT, "lost"},
            {FINISHED, offset(TWO), witness(TWO), at(20), Action.HALT, "rewound"},
            {FINISHED, offset(THREE), witness(THREE), at(50), Action.HALT, "later state"},
            {PLANNED, offset(ONE), witness(TWO), at(20), Action.HALT, "disagree"},
            {STARTED, offset(TWO), witness(THREE), at(30), Action.HALT, "disagree"},
        };
    }

    @Test(dataProvider = "recoveryRules")
    public void recoveryRule(Entry entry, Read offset, Read witness, WitnessOffset position, Action action, String reason) {
        var reads = new Reads(offset, witness);
        var outcome = decide(SHARD, entry, reads, position);
        assertEquals(outcome.action(), action, outcome.reason());
        assertTrue(outcome.reason().contains(reason), outcome.reason());
        assertEquals(outcome.anchor() == null, action == Action.HALT);
        if (action != Action.HALT) {
            // The existing reconciler must reach the same decision from the ledger's anchor.
            var checks = new CheckpointReconciler.Preconditions(true, true, true, true);
            var authority = new CheckpointRecoveryAdapter.Authority(new CheckpointRecoveryAdapter.Attestation(
                    checks, outcome.anchor(), CheckpointReconciler.NoAttempt.INSTANCE), Set.of(), Map.of());
            assertEquals(CheckpointRecoveryAdapter.recover(new CheckpointReconciler.Shard("stream", "shard"), reads,
                    Map.of(), authority).action(), action);
        }
    }

    @Test
    public void anyUnusableOrOneSidedReadHaltsInEveryState() {
        for (var entry : List.of(PLANNED, STARTED, FINISHED)) {
            for (var bad : NonValue.values()) {
                assertEquals(decide(SHARD, entry, new Reads(offset(TWO), bad), null).action(), Action.HALT);
                assertEquals(decide(SHARD, entry, new Reads(bad, witness(TWO)), at(20)).action(), Action.HALT);
                if (bad != NonValue.ABSENT) {
                    assertEquals(decide(SHARD, entry, new Reads(NonValue.ABSENT, bad), null).action(), Action.HALT);
                    assertEquals(decide(SHARD, entry, new Reads(bad, NonValue.ABSENT), null).action(), Action.HALT);
                }
            }
        }
    }

    @Test
    public void entryForAnotherShardOrOlderPlanHalts() {
        assertEquals(decide(CHILD, PLANNED, new Reads(NonValue.ABSENT, NonValue.ABSENT), null).action(), Action.HALT);
        var replanned = plan(INIT, Map.of(), SHARD, 1, null, TrimHorizon.INSTANCE, T0, 2);
        assertEquals(decide(SHARD, replanned, new Reads(offset(ONE), witness(ONE)), at(10)).reason(),
                "stored state predates the plan");
    }

    @Test
    public void startupRequiresTheExactInitRecord() {
        admit(INIT, "ledger-1", BINDING);
        assertRejected("no init record", () -> admit(null, "ledger-1", BINDING));
        assertRejected("different ledger", () -> admit(INIT, "ledger-2", BINDING));
        assertRejected("different ledger", () -> admit(INIT, null, BINDING));
        assertRejected("cluster", () -> admit(INIT, "ledger-1", new Binding("x", "ddb", "stream", 2, "offsets-id", "witness-id", "ledger-id", "data")));
        assertRejected("connector name", () -> admit(INIT, "ledger-1", new Binding("cluster", "x", "stream", 2, "offsets-id", "witness-id", "ledger-id", "data")));
        assertRejected("stream", () -> admit(INIT, "ledger-1", new Binding("cluster", "ddb", "x", 2, "offsets-id", "witness-id", "ledger-id", "data")));
        assertRejected("slot count", () -> admit(INIT, "ledger-1", new Binding("cluster", "ddb", "stream", 3, "offsets-id", "witness-id", "ledger-id", "data")));
        assertRejected("offset topic", () -> admit(INIT, "ledger-1", new Binding("cluster", "ddb", "stream", 2, "x", "witness-id", "ledger-id", "data")));
        assertRejected("witness topic", () -> admit(INIT, "ledger-1", new Binding("cluster", "ddb", "stream", 2, "offsets-id", "x", "ledger-id", "data")));
        assertRejected("ledger topic", () -> admit(INIT, "ledger-1", new Binding("cluster", "ddb", "stream", 2, "offsets-id", "witness-id", "x", "data")));
        assertRejected("output topic", () -> admit(INIT, "ledger-1", new Binding("cluster", "ddb", "stream", 2, "offsets-id", "witness-id", "ledger-id", "x")));
        assertRejected("blank identity", () -> new Binding("cluster", "ddb", "stream", 2, "", "witness-id", "ledger-id", "data"));
        var repeating = new Binding("cluster", "ddb", "stream", 2, "offsets-id", "witness-id", "ledger-id", "data", Delivery.AT_LEAST_ONCE);
        assertRejected("delivery guarantee", () -> admit(INIT, "ledger-1", repeating));
        var other = new Init("ledger-1", repeating, T0);
        assertEquals(ShardLedgerCodec.decodeInit(ShardLedgerCodec.encodeInit(other)), other);
        // A configuration without a ledger ID is checked for everything else.
        admit(INIT, BINDING);
        assertRejected("no init record", () -> admit(null, BINDING));
        assertRejected("slot count", () -> admit(INIT, new Binding("cluster", "ddb", "stream", 1, "offsets-id", "witness-id", "ledger-id", "data")));
    }

    @Test
    public void childIsPlannedOnlyAfterItsParentFinishes() {
        for (var parent : List.of(PLANNED, STARTED)) {
            assertRejected("not finished", () -> plan(INIT, Map.of(SHARD, parent), CHILD, 0, "shard", TrimHorizon.INSTANCE, T0, 1));
        }
        assertRejected("not finished", () -> plan(INIT, Map.of(), CHILD, 0, "shard", TrimHorizon.INSTANCE, T0, 1));
        var child = plan(INIT, Map.of(SHARD, FINISHED), CHILD, 0, "shard", TrimHorizon.INSTANCE, T0, 1);
        assertEquals(child.status(), Status.PLANNED);
        assertRejected("already planned", () -> plan(INIT, Map.of(SHARD, FINISHED), SHARD, 1, null, TrimHorizon.INSTANCE, T0, 2));
        assertRejected("slot outside", () -> plan(INIT, Map.of(), SHARD, 2, null, TrimHorizon.INSTANCE, T0, 1));
        assertRejected("another stream", () -> plan(INIT, Map.of(), new Shard("other", "shard"), 0, null, TrimHorizon.INSTANCE, T0, 1));
        assertRejected("own parent", () -> new Entry(SHARD, 0, "shard", TrimHorizon.INSTANCE, T0, 1, Status.PLANNED, null));
    }

    @Test
    public void marksOnlyMoveForward() {
        assertSame(advance(STARTED, STARTED.mark()), STARTED);
        assertEquals(advance(STARTED, new Mark(0, 30, THREE)).mark().offset(), 30);
        assertRejected("forward", () -> advance(STARTED, new Mark(0, 10, ONE)));
        assertRejected("forward", () -> advance(STARTED, new Mark(0, 20, THREE)));
        assertRejected("forward", () -> advance(STARTED, new Mark(1, 30, THREE)));
        assertRejected("forward", () -> advance(STARTED, new Mark(0, 30, TWO)));
        assertRejected("already finished", () -> advance(FINISHED, new Mark(0, 50, THREE)));
        assertRejected("does not belong", () -> advance(PLANNED, new Mark(0, 1,
                new Checkpoint(1, CHILD, new Sequence("s"), "b", 1, Kind.PROGRESS))));
        assertRejected("mark does not match", () -> new Entry(SHARD, 0, null, TrimHorizon.INSTANCE, T0, 1, Status.STARTED, null));
        assertRejected("does not belong", () -> new Entry(SHARD, 0, null, TrimHorizon.INSTANCE, T0, 1, Status.FINISHED, STARTED.mark()));
    }

    @Test
    public void recordsRoundTrip() {
        assertEquals(ShardLedgerCodec.decodeInit(ShardLedgerCodec.encodeInit(INIT)), INIT);
        var latest = new Init("ledger-1", BINDING, T0, InitialPosition.LATEST);
        assertEquals(ShardLedgerCodec.decodeInit(ShardLedgerCodec.encodeInit(latest)), latest);
        var since = plan(latest, Map.of(), SHARD, 1, null, latest.start(), T0, 1);
        assertEquals(since.start(), new CreatedSince(T0.minus(Init.LATEST_MARGIN)));
        assertEquals(ShardLedgerCodec.decodeEntry(ShardLedgerCodec.encodeEntry(since), SHARD), since);
        var exactChild = plan(INIT, Map.of(SHARD, FINISHED), CHILD, 0, "shard", new ExactSequence("seq-9"), T0, 7);
        for (var entry : List.of(PLANNED, STARTED, FINISHED, exactChild)) {
            assertEquals(ShardLedgerCodec.decodeEntry(ShardLedgerCodec.encodeEntry(entry), entry.shard()), entry);
        }
        assertEquals(HexFormat.of().formatHex(ShardLedgerCodec.encodeEntry(PLANNED)),
                "4c01" + "0000000673747265616d" + "000000057368617264" + "00000001" + "01" + "01" + "0000000000000000" + "0000000000000001" + "01");
    }

    @Test
    public void malformedRecordsAreRejected() {
        var init = ShardLedgerCodec.encodeInit(INIT);
        var entry = ShardLedgerCodec.encodeEntry(FINISHED);
        for (int length = 0; length < init.length; length++) {
            var cut = Arrays.copyOf(init, length);
            assertThrows(IllegalArgumentException.class, () -> ShardLedgerCodec.decodeInit(cut));
        }
        for (int length = 0; length < entry.length; length++) {
            var cut = Arrays.copyOf(entry, length);
            assertThrows(IllegalArgumentException.class, () -> ShardLedgerCodec.decodeEntry(cut, SHARD));
        }
        assertRejected("trailing", () -> ShardLedgerCodec.decodeEntry(Arrays.copyOf(entry, entry.length + 1), SHARD));
        assertRejected("wrong stream", () -> ShardLedgerCodec.decodeEntry(entry, CHILD));
        assertRejected("not an init", () -> ShardLedgerCodec.decodeInit(entry));
        assertRejected("not a ledger entry", () -> ShardLedgerCodec.decodeEntry(init, SHARD));
        var version = entry.clone();
        version[1] = 2;
        assertRejected("unsupported", () -> ShardLedgerCodec.decodeEntry(version, SHARD));
    }

    private static void assertRejected(String reason, org.testng.Assert.ThrowingRunnable action) {
        var failure = expectThrows(IllegalArgumentException.class, action);
        assertTrue(failure.getMessage().contains(reason), failure.getMessage());
    }

    private static Checkpoint checkpoint(String batch, Kind kind) {
        return new Checkpoint(1, SHARD, new Sequence("sequence-" + batch), batch, 1, kind);
    }

    private static WitnessOffset at(long offset) {
        return new WitnessOffset(0, offset);
    }

    private static Read offset(Checkpoint checkpoint) {
        return CheckpointRecoveryAdapter.offsetRead(CheckpointRecoveryAdapter.connectOffset(checkpoint));
    }

    private static Read witness(Checkpoint checkpoint) {
        return CheckpointRecoveryAdapter.present(CheckpointWireCodec.encodeWitness(
                new Witness(checkpoint, Initial.INSTANCE)));
    }
}
