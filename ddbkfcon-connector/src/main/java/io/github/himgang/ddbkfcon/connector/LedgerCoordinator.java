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

import io.github.himgang.ddbkfcon.coordination.CheckpointWireCodec.Shard;
import io.github.himgang.ddbkfcon.coordination.FixedSlotOwnershipValidator.Deployment;
import io.github.himgang.ddbkfcon.coordination.FixedSlotOwnershipValidator.Manifest;
import io.github.himgang.ddbkfcon.coordination.FixedSlotOwnershipValidator.Slot;
import io.github.himgang.ddbkfcon.coordination.LedgerDeployment;
import io.github.himgang.ddbkfcon.coordination.ShardLedger;
import io.github.himgang.ddbkfcon.coordination.ShardLedger.Entry;
import io.github.himgang.ddbkfcon.coordination.ShardLedger.Init;
import io.github.himgang.ddbkfcon.coordination.ShardLedger.Mark;
import io.github.himgang.ddbkfcon.coordination.ShardLedger.Status;
import io.github.himgang.ddbkfcon.coordination.ShardLedgerStore;
import io.github.himgang.ddbkfcon.coordination.WitnessTail;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;
import java.util.stream.IntStream;
import org.apache.kafka.common.errors.RetriableException;
import org.apache.kafka.connect.connector.ConnectorContext;
import org.apache.kafka.connect.errors.ConnectException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.services.dynamodb.streams.DynamoDbStreamsClient;

/** The connector's side of the shard ledger: records committed progress, adds newly discovered shards, and
 * asks Connect to republish task configs when there are some. It owns the ledger writer and runs on one thread.
 *
 * <p>Losing the ledger to another instance, lost or rewound witnesses, and missed shards all stop it and fail
 * the connector. It never reopens the ledger itself. Running tasks are not stopped by that failure. */
final class LedgerCoordinator implements AutoCloseable {
    /** Longer than a brief AWS or Kafka outage. New shards wait meanwhile; running tasks do not. */
    static final Duration MAX_OUTAGE = Duration.ofMinutes(15);
    private static final Logger LOG = LoggerFactory.getLogger(LedgerCoordinator.class);
    private static final Duration TIMEOUT = Duration.ofSeconds(30);

    /** The parts of {@link ShardLedgerStore} used here. */
    interface Ledger {
        Init init();
        Map<Shard, Entry> entries();
        void commit(Collection<Entry> changes);
    }

    /** The ledger entries that saved progress has moved on. Throws a retriable error if it cannot be read now, and
     * any other if it was lost. */
    @FunctionalInterface
    interface Progress {
        List<Entry> changes(Map<Shard, Entry> ledger);
    }

    private final Ledger ledger;
    private final Progress progress;
    private final Supplier<StreamDiscoveryAccumulator.Result> listing;
    private final Runnable shardsAdded;
    private final Runnable release;
    private final Clock clock;
    private final Map<String, Instant> seenOpen = new HashMap<>();
    private StreamDiscoveryAccumulator.Result previous;
    private Instant progressFailedSince;
    private Instant listingFailedSince;
    private volatile boolean closing;
    private volatile Map<Shard, Entry> published;
    private Thread thread;

    /** Takes over the ledger and records progress made since it was last open, before any task is configured. */
    static LedgerCoordinator open(Map<String, ?> clientSettings, LedgerDeployment.Settings settings, String ledgerId,
                                  DynamoDbStreamsClient streams, ConnectorContext context) {
        return open(clientSettings, settings, () -> LedgerDeployment.open(clientSettings, settings, ledgerId, TIMEOUT),
                streams, context);
    }

    static LedgerCoordinator open(Map<String, ?> clientSettings, LedgerDeployment.Settings settings,
                                  Supplier<ShardLedgerStore> takeover, DynamoDbStreamsClient streams,
                                  ConnectorContext context) {
        var tail = WitnessTail.open(clientSettings, settings.witnessTopic());
        return open(takeover, witnessed(() -> tail.latest(TIMEOUT)), tail::close, settings.streamIncarnation(), streams,
                context);
    }

    /** {@code release} runs once, when the coordinator stops or cannot start. */
    static LedgerCoordinator open(Supplier<ShardLedgerStore> takeover, Progress progress, Runnable release, String stream,
                                  DynamoDbStreamsClient streams, ConnectorContext context) {
        ShardLedgerStore store = null;
        try {
            store = takeover.get();
            var opened = store;
            var coordinator = new LedgerCoordinator(new Ledger() {
                @Override public Init init() { return opened.init(); }
                @Override public Map<Shard, Entry> entries() { return opened.entries(); }
                @Override public void commit(Collection<Entry> changes) { opened.commit(changes); }
            }, progress, () -> ShardDiscovery.list(streams, stream),
                    context::requestTaskReconfiguration, () -> {
                        release.run();
                        opened.close();
                    }, Clock.systemUTC());
            coordinator.recordProgress();
            return coordinator;
        } catch (RuntimeException failure) {
            release.run();
            if (store != null) store.close();
            throw failure;
        }
    }

    LedgerCoordinator(Ledger ledger, Supplier<Map<Shard, Mark>> witnesses,
                      Supplier<StreamDiscoveryAccumulator.Result> listing, Runnable shardsAdded, Runnable release,
                      Clock clock) {
        this(ledger, witnessed(witnesses), listing, shardsAdded, release, clock);
    }

    LedgerCoordinator(Ledger ledger, Progress progress, Supplier<StreamDiscoveryAccumulator.Result> listing,
                      Runnable shardsAdded, Runnable release, Clock clock) {
        this.ledger = ledger;
        this.progress = progress;
        this.listing = listing;
        this.shardsAdded = shardsAdded;
        this.release = release;
        this.clock = clock;
        published = ledger.entries();
    }

    void start(Duration interval, ConnectorContext context) {
        thread = new Thread(() -> {
            try {
                while (!closing) {
                    tick();
                    Thread.sleep(interval.toMillis());
                }
            } catch (InterruptedException | org.apache.kafka.common.errors.InterruptException stopped) {
                // close() asked for this.
            } catch (RuntimeException failure) {
                if (!closing) {
                    LOG.error("Shard coordination stopped", failure);
                    context.raiseError(failure);
                }
            } finally {
                // The interrupt flag would make the Kafka clients' own close fail.
                Thread.interrupted();
                release.run();
            }
        }, "ddbkfcon-ledger-coordinator");
        thread.setDaemon(true);
        thread.start();
    }

    void tick() {
        recordProgress();
        discover();
    }

    private void recordProgress() {
        final List<Entry> changes;
        try {
            changes = progress.changes(ledger.entries());
            progressFailedSince = null;
        } catch (RetriableException unavailable) {
            progressFailedSince = retry(progressFailedSince, unavailable);
            return;
        }
        commit(changes);
    }

    /** Exactly-once progress. Witnesses only move forward, so the ledger follows each one. */
    private static Progress witnessed(Supplier<Map<Shard, Mark>> witnesses) {
        return ledger -> {
            var seen = witnesses.get();
            var changes = new ArrayList<Entry>();
            ledger.forEach((shard, entry) -> {
                var mark = seen.get(shard);
                if (entry.mark() != null && (mark == null || mark.offset() < entry.mark().offset())) {
                    throw new ConnectException("Committed witnesses were lost or rewound for " + shard.shardId());
                }
                if (mark == null) return;
                var next = ShardLedger.advance(entry, mark);
                if (!next.equals(entry)) changes.add(next);
            });
            return changes;
        };
    }

    private void discover() {
        final StreamDiscoveryAccumulator.Result latest;
        // Taken before the request: a shard listed as open was still open at this time.
        var asked = clock.instant();
        try {
            latest = listing.get();
            listingFailedSince = null;
        } catch (ConnectException unavailable) {
            listingFailedSince = retry(listingFailedSince, unavailable);
            return;
        }
        for (var shard : latest.shards()) if (!shard.closed()) seenOpen.put(shard.shardId(), asked);
        seenOpen.keySet().retainAll(latest.shards().stream().map(StreamsPageDecoder.ShardDescriptor::shardId).toList());
        var earlier = previous;
        previous = latest;
        if (earlier == null) return;
        var entries = ledger.entries();
        var plan = ShardDiscovery.plan(ledger.init(), entries, earlier, latest, seenOpen,
                generation(entries) + 1);
        if (!plan.missed().isEmpty()) {
            throw new ConnectException("Shards were missed: their parents expired before they were read: " + plan.missed());
        }
        if (plan.ready().isEmpty()) return;
        commit(plan.ready());
        // If this request is lost in a crash, the restarted connector publishes configs from the ledger anyway.
        shardsAdded.run();
    }

    private void commit(Collection<Entry> changes) {
        if (changes.isEmpty()) return;
        ledger.commit(changes);
        published = ledger.entries();
    }

    private Instant retry(Instant failedSince, RuntimeException cause) {
        var now = clock.instant();
        if (failedSince == null) failedSince = now;
        if (Duration.between(failedSince, now).compareTo(MAX_OUTAGE) >= 0) {
            throw new ConnectException("Shard coordination has failed since " + failedSince, cause);
        }
        LOG.warn("Shard coordination will retry: {}", cause.toString());
        return failedSince;
    }

    /** The current assignment of every unfinished shard. Safe to call from Connect's threads. */
    Manifest manifest(Deployment deployment) {
        var entries = published;
        long generation = generation(entries);
        return new Manifest(deployment, generation, IntStream.range(0, ledger.init().binding().slotCount())
                .mapToObj(slot -> new Slot(Integer.toString(slot), generation, entries.values().stream()
                        .filter(entry -> entry.slot() == slot && entry.status() != Status.FINISHED)
                        .map(entry -> entry.shard().shardId()).sorted().toList())).toList());
    }

    private static long generation(Map<Shard, Entry> entries) {
        return entries.values().stream().mapToLong(Entry::generation).max().orElse(0);
    }

    @Override public void close() {
        // A client library may swallow the interrupt, so the loop does not rely on it.
        closing = true;
        if (thread == null) {
            release.run();
            return;
        }
        thread.interrupt();
        try {
            thread.join(TIMEOUT.toMillis());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
