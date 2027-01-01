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

import static org.testng.Assert.*;

import io.github.himgang.ddbkfcon.connector.StreamDiscoveryAccumulator.PageEvidence;
import io.github.himgang.ddbkfcon.connector.StreamDiscoveryAccumulator.Result;
import io.github.himgang.ddbkfcon.connector.StreamsPageDecoder.ShardDescriptor;
import io.github.himgang.ddbkfcon.coordination.CheckpointReconciler;
import io.github.himgang.ddbkfcon.coordination.CheckpointRecoveryAdapter;
import io.github.himgang.ddbkfcon.coordination.CheckpointRecoveryAdapter.NonValue;
import io.github.himgang.ddbkfcon.coordination.CheckpointRecoveryAdapter.Reads;
import io.github.himgang.ddbkfcon.coordination.CheckpointWireCodec;
import io.github.himgang.ddbkfcon.coordination.CheckpointWireCodec.*;
import io.github.himgang.ddbkfcon.coordination.FixedSlotOwnershipValidator.Deployment;
import io.github.himgang.ddbkfcon.coordination.FixedSlotOwnershipValidator.Slot;
import io.github.himgang.ddbkfcon.coordination.ShardLedger;
import io.github.himgang.ddbkfcon.coordination.ShardLedger.*;
import io.github.himgang.ddbkfcon.coordination.StoredCheckpointReader.Observation;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.connect.errors.ConnectException;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class LedgerCoordinatorTest {
    private static final Init INIT = new Init("ledger", new Binding("cluster", "ddb", "stream", 2, "o", "w", "l", "data"),
            Instant.parse("2026-01-01T00:00:00Z"));
    private static final Deployment DEPLOYMENT = new Deployment("group", "ddb", "offsets", "stream");

    private Map<Shard, Entry> ledger;
    private Map<Shard, Mark> witnesses;
    private ArrayDeque<Object> listings;
    private List<ShardDescriptor> stream;
    private RuntimeException witnessFailure;
    private RuntimeException commitFailure;
    private int reconfigurations;
    private int epoch;
    private LedgerCoordinator coordinator;
    private Instant now;

    @BeforeMethod
    public void setUp() {
        ledger = new HashMap<>();
        witnesses = new HashMap<>();
        listings = new ArrayDeque<>();
        stream = List.of(shard("a", null), shard("b", null), shard("c", "a"));
        witnessFailure = null;
        commitFailure = null;
        reconfigurations = 0;
        now = INIT.createdAt();
        coordinator = open();
    }

    private LedgerCoordinator open() {
        return new LedgerCoordinator(new LedgerCoordinator.Ledger() {
            @Override public Init init() { return INIT; }
            @Override public Map<Shard, Entry> entries() { return Map.copyOf(ledger); }
            @Override public void commit(Collection<Entry> changes) {
                if (commitFailure != null) throw commitFailure;
                changes.forEach(entry -> ledger.put(entry.shard(), entry));
            }
        }, () -> {
            if (witnessFailure != null) throw witnessFailure;
            return Map.copyOf(witnesses);
        }, () -> {
            if (listings.poll() instanceof RuntimeException failure) throw failure;
            return new Result("stream", "epoch-" + epoch++, stream, List.of(new PageEvidence(true, true, "ENABLED")));
        }, () -> reconfigurations++, () -> { }, new TestClock());
    }

    @Test
    public void plansAfterTwoListingsThenReleasesChildrenWhenTheParentFinishes() {
        coordinator.tick();
        assertEquals(reconfigurations, 0);
        assertEquals(shards(), List.of(List.of(), List.of()));
        coordinator.tick();
        assertEquals(reconfigurations, 1);
        assertEquals(shards(), List.of(List.of("a"), List.of("b")));
        assertEquals(coordinator.manifest(DEPLOYMENT).generation(), 1);

        witness("a", 3, "1", Kind.PROGRESS);
        coordinator.tick();
        assertEquals(entry("a").status(), Status.STARTED);
        assertEquals(reconfigurations, 1, "progress alone must not restart tasks");

        // Even if the parent has left the listing, its finished entry releases the child in the same pass.
        stream = List.of(shard("b", null), shard("c", "a"));
        witness("a", 8, "2", Kind.SHARD_END);
        coordinator.tick();
        assertEquals(entry("a").status(), Status.FINISHED);
        assertEquals(entry("c").parentShardId(), "a");
        assertEquals(reconfigurations, 2);
        assertEquals(shards(), List.of(List.of("c"), List.of("b")));
        assertEquals(coordinator.manifest(DEPLOYMENT).generation(), 2);
        coordinator.tick();
        assertEquals(reconfigurations, 2);
    }

    @Test
    public void restartedCoordinatorPublishesTheLedgerWithoutListing() {
        coordinator.tick();
        coordinator.tick();
        var before = coordinator.manifest(DEPLOYMENT);
        assertEquals(open().manifest(DEPLOYMENT), before);
    }

    @Test
    public void lostRewoundOrRewrittenWitnessesStopIt() {
        coordinator.tick();
        coordinator.tick();
        witness("a", 5, "1", Kind.PROGRESS);
        coordinator.tick();
        witnesses.clear();
        assertStops("lost or rewound");
        witness("a", 4, "0", Kind.PROGRESS);
        assertStops("lost or rewound");
        witness("a", 5, "other", Kind.PROGRESS);
        assertThrows(IllegalArgumentException.class, coordinator::tick);
    }

    @Test
    public void missedShardsAndLedgerFailuresStopIt() {
        coordinator.tick();
        coordinator.tick();
        stream = List.of(shard("a", null), shard("z", "never-seen"));
        // One listing without the parent is not enough.
        listings.add("ok");
        coordinator.tick();
        assertStops("missed");

        setUp();
        coordinator.tick();
        commitFailure = new ConnectException("another instance took over");
        assertStops("took over");
        assertEquals(reconfigurations, 0, "unrecorded shards must not be published");
    }

    @Test
    public void temporaryFailuresAreRetriedButNotForever() {
        coordinator.tick();
        for (int i = 0; i < 100; i++) {
            listings.add(new ConnectException("throttled"));
            coordinator.tick();
        }
        coordinator.tick();
        assertEquals(reconfigurations, 1);
        witnessFailure = new TimeoutException("slow");
        coordinator.tick();
        now = now.plus(LedgerCoordinator.MAX_OUTAGE).minusMillis(1);
        coordinator.tick();
        now = now.plusMillis(1);
        assertStops("has failed since");
    }

    @Test(timeOut = 20_000)
    public void closeStopsTheLoopEvenIfAClientSwallowsTheInterrupt() throws Exception {
        var listing = new java.util.concurrent.CountDownLatch(1);
        var released = new java.util.concurrent.CountDownLatch(1);
        var errors = new java.util.concurrent.atomic.AtomicInteger();
        var stuck = new LedgerCoordinator(new LedgerCoordinator.Ledger() {
            @Override public Init init() { return INIT; }
            @Override public Map<Shard, Entry> entries() { return Map.of(); }
            @Override public void commit(Collection<Entry> changes) { }
        }, Map::of, () -> {
            listing.countDown();
            try {
                Thread.sleep(60_000);
            } catch (InterruptedException swallowed) {
                // Deliberately does not restore the flag.
            }
            throw new ConnectException("aborted");
        }, () -> { }, released::countDown, new TestClock());
        stuck.start(Duration.ofMillis(1), new org.apache.kafka.connect.connector.ConnectorContext() {
            @Override public void requestTaskReconfiguration() { }
            @Override public void raiseError(Exception error) { errors.incrementAndGet(); }
        });
        listing.await();
        stuck.close();
        assertEquals(released.getCount(), 0);
        assertEquals(errors.get(), 0);
    }

    @Test
    public void everyObservationCanWaitOutAnOutage() {
        coordinator.tick();
        coordinator.tick();
        var assigned = LedgerSlot.assigned(config("a", 1), 0, "stream", ledger);
        var timeouts = new ArrayList<Duration>();
        var slot = new LedgerSlot(LedgerSlot.manifest(config("a", 1), DEPLOYMENT, 0, 2, assigned.keySet()), assigned, timeout -> {
            timeouts.add(timeout);
            return Map.of(model("a"), new Observation(new Reads(NonValue.ABSENT, NonValue.ABSENT), null));
        }, new TestClock());
        slot.current();
        slot.current();
        assertEquals(timeouts, List.of(LedgerCoordinator.MAX_OUTAGE, LedgerCoordinator.MAX_OUTAGE));
    }

    @Test
    public void taskAcceptsOnlyShardsTheLedgerGivesItsSlot() {
        coordinator.tick();
        coordinator.tick();
        var assigned = LedgerSlot.assigned(config("a", 1), 0, "stream", ledger);
        assertEquals(assigned.keySet(), java.util.Set.of(model("a")));
        assertEquals(LedgerSlot.assigned(config("", 1), 0, "stream", ledger), Map.of());
        for (var bad : List.of(config("b", 1), config("a,b", 1), config("unknown", 1), config("a", 0))) {
            assertThrows(ConnectException.class, () -> LedgerSlot.assigned(bad, 0, "stream", ledger));
        }
        assertEquals(LedgerSlot.manifest(config("a", 1), DEPLOYMENT, 0, 2, assigned.keySet()).slots(),
                List.of(new Slot("0", 1, List.of("a")), new Slot("1", 1, List.of())));
    }

    @Test
    public void taskStartsPlannedShardsAndHaltsWhenStartedStateIsGone() {
        coordinator.tick();
        coordinator.tick();
        var absent = new Observation(new Reads(NonValue.ABSENT, NonValue.ABSENT), null);
        assertEquals(slot(absent).current().shards().get(model("a")).requested().position(),
                StartingPositionVerifier.Horizon.INSTANCE);
        var hidden = new Observation(new Reads(NonValue.ABSENT, NonValue.UNAVAILABLE), null);
        assertThrows(ConnectException.class, () -> slot(hidden).current());
        witness("a", 5, "1", Kind.PROGRESS);
        coordinator.tick();
        var failure = expectThrows(ConnectException.class, () -> slot(absent).current());
        assertTrue(failure.getMessage().contains("lost"), failure.getMessage());
    }

    @Test
    public void idleParentsLastOpenSightingCoversItsChild() {
        coordinator.tick();
        coordinator.tick();
        now = INIT.createdAt().plus(Duration.ofHours(30));
        coordinator.tick();
        var lastOpen = now;
        now = now.plus(Duration.ofHours(1));
        stream = List.of(new ShardDescriptor("a", null, true), shard("b", null), shard("c", "a"));
        witness("a", 3, "1", Kind.SHARD_END);
        coordinator.tick();
        assertEquals(entry("c").unreadSince(), lastOpen);
        // Shard b was planned 31 hours ago and has no recorded progress.
        assertEquals(entry("b").nothingUnreadBefore(), INIT.createdAt());
    }

    @Test
    public void taskStopsBeforeUnreadChangesCanExpire() {
        coordinator.tick();
        coordinator.tick();
        var absent = new Observation(new Reads(NonValue.ABSENT, NonValue.ABSENT), null);
        now = INIT.createdAt().plus(LedgerSlot.STOP).minusSeconds(1);
        assertEquals(age(slot(absent)), LedgerSlot.STOP.minusSeconds(1));
        now = now.plusSeconds(1);
        assertHalts(slot(absent), "24 hours");

        // Committed progress moves the bound with it.
        var read = now.minus(Duration.ofHours(2));
        assertEquals(age(slot(stored(Kind.PROGRESS, read))), Duration.ofHours(2));
        assertHalts(slot(stored(Kind.PROGRESS, null)), "24 hours");
        now = read.plus(LedgerSlot.STOP);
        assertHalts(slot(stored(Kind.PROGRESS, read)), "24 hours");
        // A finished shard has nothing left to lose.
        assertEquals(age(slot(stored(Kind.SHARD_END, read))), Duration.ZERO);
    }

    @Test
    public void slightlyFutureChangesAreFreshButASlowClockHalts() {
        coordinator.tick();
        coordinator.tick();
        assertEquals(age(slot(stored(Kind.PROGRESS, now.plus(LedgerSlot.MAX_CLOCK_LAG)))), Duration.ZERO);
        assertHalts(slot(stored(Kind.PROGRESS, now.plus(LedgerSlot.MAX_CLOCK_LAG).plusMillis(1))), "clock");
    }

    private Duration age(LedgerSlot slot) {
        return slot.current().shards().get(model("a")).evidence().retention().oldestPotentiallyUnreadAge();
    }

    private static void assertHalts(LedgerSlot slot, String reason) {
        var failure = expectThrows(ConnectException.class, slot::current);
        assertTrue(failure.getMessage().contains(reason), failure.getMessage());
    }

    private static Observation stored(Kind kind, Instant unreadSince) {
        var checkpoint = new Checkpoint(1, new Shard("stream", "a"), new Sequence("s"), "b", 1, kind);
        return new Observation(new Reads(CheckpointRecoveryAdapter.present(CheckpointWireCodec.encodeCheckpoint(checkpoint)),
                CheckpointRecoveryAdapter.present(CheckpointWireCodec.encodeWitness(
                        new Witness(checkpoint, Initial.INSTANCE, unreadSince)))), new ShardLedger.WitnessOffset(0, 9));
    }

    private final class TestClock extends Clock {
        @Override public Instant instant() { return now; }
        @Override public ZoneId getZone() { return ZoneOffset.UTC; }
        @Override public Clock withZone(ZoneId zone) { return this; }
    }

    private LedgerSlot slot(Observation observation) {
        var assigned = LedgerSlot.assigned(config("a", 1), 0, "stream", ledger);
        return new LedgerSlot(LedgerSlot.manifest(config("a", 1), DEPLOYMENT, 0, 2, assigned.keySet()), assigned,
                timeout -> Map.of(model("a"), observation), new TestClock());
    }

    private void assertStops(String reason) {
        var failure = expectThrows(ConnectException.class, coordinator::tick);
        assertTrue(failure.getMessage().contains(reason), failure.getMessage());
    }

    private List<List<String>> shards() {
        var result = new ArrayList<List<String>>();
        coordinator.manifest(DEPLOYMENT).slots().forEach(slot -> result.add(slot.shards()));
        return result;
    }

    private Entry entry(String id) {
        return ledger.get(new Shard("stream", id));
    }

    private void witness(String id, long offset, String batch, Kind kind) {
        var shard = new Shard("stream", id);
        witnesses.put(shard, new Mark(0, offset, new Checkpoint(1, shard, new Sequence("s" + batch), batch, 1, kind)));
    }

    private static Map<String, String> config(String shards, long generation) {
        return Map.of("assigned.shards", shards, "alpha.generation", Long.toString(generation));
    }

    private static CheckpointReconciler.Shard model(String id) {
        return new CheckpointReconciler.Shard("stream", id);
    }

    private static ShardDescriptor shard(String id, String parent) {
        return new ShardDescriptor(id, parent, false);
    }
}
