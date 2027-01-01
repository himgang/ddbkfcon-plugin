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
import io.github.himgang.ddbkfcon.coordination.CheckpointWireCodec.*;
import io.github.himgang.ddbkfcon.coordination.ShardLedger;
import io.github.himgang.ddbkfcon.coordination.ShardLedger.Binding;
import io.github.himgang.ddbkfcon.coordination.ShardLedger.Entry;
import io.github.himgang.ddbkfcon.coordination.ShardLedger.Init;
import io.github.himgang.ddbkfcon.coordination.ShardLedger.Mark;
import io.github.himgang.ddbkfcon.coordination.ShardLedger.Status;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.kafka.connect.errors.ConnectException;
import org.testng.annotations.Test;
import software.amazon.awssdk.services.dynamodb.model.DescribeStreamRequest;
import software.amazon.awssdk.services.dynamodb.model.DescribeStreamResponse;
import software.amazon.awssdk.services.dynamodb.model.SequenceNumberRange;
import software.amazon.awssdk.services.dynamodb.model.StreamDescription;
import software.amazon.awssdk.services.dynamodb.model.ThrottlingException;
import software.amazon.awssdk.services.dynamodb.streams.DynamoDbStreamsClient;

public class ShardDiscoveryTest {
    private static final Init INIT = new Init("ledger", new Binding("cluster", "ddb", "stream", 2, "o", "w", "l", "data"),
            Instant.parse("2026-01-01T00:00:00Z"));
    private int epoch;

    @Test
    public void firstDiscoveryPlansRootsAndHoldsChildrenOfListedParents() {
        var listing = List.of(shard("a", null), shard("b", "expired"), shard("c", "a"), shard("d", "c"));
        var plan = plan(Map.of(), listing, listing);
        assertEquals(ids(plan.ready()), List.of("a", "b"));
        assertTrue(plan.ready().stream().allMatch(entry -> entry.parentShardId() == null
                && entry.start() == ShardLedger.TrimHorizon.INSTANCE && entry.generation() == 4));
        assertEquals(plan.ready().stream().map(Entry::slot).toList(), List.of(0, 1));
        assertEquals(plan.waiting(), Set.of("c", "d"));
        assertTrue(plan.missed().isEmpty());
    }

    @Test
    public void parentSeenInEitherListingIsNeverTreatedAsExpired() {
        var stale = List.of(shard("child", "parent"));
        var full = List.of(shard("parent", null), shard("child", "parent"));
        assertEquals(plan(Map.of(), full, stale).waiting(), Set.of("child"));
        assertEquals(plan(Map.of(), full, stale).ready(), List.of());
        assertEquals(ids(plan(Map.of(), stale, full).ready()), List.of("parent"));
        // A listing from before the child existed does not confirm that its parent is gone.
        assertEquals(plan(Map.of(), List.of(), stale).waiting(), Set.of("child"));
        assertEquals(plan(Map.of(), List.of(), stale).ready(), List.of());
        var listing = listing(full);
        assertThrows(IllegalArgumentException.class, () -> ShardDiscovery.plan(INIT, Map.of(), listing, listing, Map.of(), 4));
    }

    @Test
    public void childFollowsOnlyAFinishedParentAndKeepsItsLink() {
        var ledger = new HashMap<Shard, Entry>();
        var listing = List.of(shard("a", null), shard("c", "a"));
        put(ledger, plan(Map.of(), listing, listing).ready());
        assertEquals(plan(ledger, listing, listing).waiting(), Set.of("c"));
        finish(ledger, "a");
        // The parent's own listing entry may have expired by now.
        var later = List.of(shard("c", "a"));
        var ready = plan(ledger, later, later).ready();
        assertEquals(ids(ready), List.of("c"));
        assertEquals(ready.getFirst().parentShardId(), "a");
    }

    @Test
    public void childIsCoveredFromItsParentsLastChangeOrLastOpenSighting() {
        var ledger = new HashMap<Shard, Entry>();
        var listing = List.of(shard("a", null), shard("c", "a"));
        put(ledger, plan(Map.of(), listing, listing).ready());
        var created = INIT.createdAt();
        assertEquals(ledger.get(new Shard("stream", "a")).nothingUnreadBefore(), created);
        var end = new Checkpoint(1, new Shard("stream", "a"), EmptyPrefix.INSTANCE, "end-empty", 4, Kind.SHARD_END);
        ledger.computeIfPresent(end.shard(), (shard, entry) ->
                ShardLedger.advance(entry, new Mark(0, 1, end, created.plusSeconds(60))));
        for (var expected : Map.of(30, 60, 90, 90).entrySet()) {
            var child = ShardDiscovery.plan(INIT, ledger, listing(listing), listing(listing),
                    Map.of("a", created.plusSeconds(expected.getKey())), 5).ready().getFirst();
            assertEquals(child.unreadSince(), created.plusSeconds(expected.getValue()));
        }
        assertEquals(plan(ledger, listing, listing).ready().getFirst().unreadSince(), created.plusSeconds(60));
    }

    @Test
    public void unknownExpiredParentAfterTheFirstDiscoveryIsMissedHistory() {
        var ledger = new HashMap<Shard, Entry>();
        put(ledger, plan(Map.of(), List.of(shard("a", null)), List.of(shard("a", null))).ready());
        var listing = List.of(shard("a", null), shard("z", "never-seen"));
        var plan = plan(ledger, listing, listing);
        assertEquals(plan.missed(), Set.of("z"));
        assertTrue(plan.ready().isEmpty());
    }

    @Test
    public void newShardsGoToTheLeastLoadedSlot() {
        var ledger = new HashMap<Shard, Entry>();
        var listing = List.of(shard("a", null), shard("b", null), shard("c", null));
        put(ledger, plan(Map.of(), listing, listing).ready());
        finish(ledger, "a");
        finish(ledger, "c");
        // Slot 0 has only finished shards, slot 1 still has "b".
        var next = List.of(shard("d", "a"), shard("e", "c"));
        assertEquals(plan(ledger, next, next).ready().stream().map(Entry::slot).toList(), List.of(0, 0));
    }

    @Test
    public void incompleteOrForeignListingsAreRejected() {
        var good = listing(List.of(shard("a", null)));
        var foreign = new Result("other", "x", List.of(), List.of(new PageEvidence(true, true, "ENABLED")));
        var omitted = new Result("stream", "x", List.of(), List.of(new PageEvidence(true, false, "ENABLED")));
        var unverified = new Result("stream", "x", List.of(), List.of(new PageEvidence(false, true, "ENABLED")));
        for (var bad : List.of(foreign, omitted, unverified)) {
            assertThrows(IllegalArgumentException.class, () -> ShardDiscovery.plan(INIT, Map.of(), good, bad, Map.of(), 4));
            assertThrows(IllegalArgumentException.class, () -> ShardDiscovery.plan(INIT, Map.of(), bad, good, Map.of(), 4));
        }
    }

    /** Shards split, finish and expire at random. Every shard must be planned exactly once, after its parent. */
    @Test
    public void everyShardIsPlannedOnceAfterItsParentAcrossRandomLineages() {
        for (int seed = 0; seed < 300; seed++) {
            var random = new Random(seed);
            var stream = new HashMap<String, ShardDescriptor>();
            var parents = new HashMap<String, String>();
            var ledger = new HashMap<Shard, Entry>();
            var open = new ArrayList<>(List.of("s000", "s001"));
            open.forEach(id -> stream.put(id, shard(id, null)));
            var previous = List.copyOf(stream.values());
            for (int step = 0; step < 200; step++) {
                if (parents.size() < 20 && random.nextInt(3) == 0) {
                    var parent = open.remove(random.nextInt(open.size()));
                    for (int i = 0; i <= random.nextInt(2); i++) {
                        var child = "s%03d".formatted(parents.size() + 2);
                        parents.put(child, parent);
                        stream.put(child, shard(child, parent));
                        open.add(child);
                    }
                }
                var latest = List.copyOf(stream.values());
                var plan = plan(ledger, previous, latest);
                assertTrue(plan.missed().isEmpty(), "seed " + seed + " missed " + plan.missed());
                for (var entry : plan.ready()) {
                    var parent = parents.get(entry.shard().shardId());
                    assertEquals(entry.parentShardId(), parent);
                    if (parent != null) assertEquals(ledger.get(new Shard("stream", parent)).status(), Status.FINISHED);
                    assertNull(ledger.put(entry.shard(), entry), "planned twice");
                }
                previous = latest;
                for (var entry : List.copyOf(ledger.values())) {
                    var id = entry.shard().shardId();
                    if (entry.status() == Status.PLANNED && !open.contains(id) && random.nextInt(4) == 0) finish(ledger, id);
                    else if (entry.status() == Status.FINISHED && random.nextInt(6) == 0) stream.remove(id);
                }
            }
            var planned = ledger.keySet().stream().map(Shard::shardId).collect(Collectors.toSet());
            assertEquals(planned.size(), parents.size() + 2, "seed " + seed);
        }
    }

    @Test
    public void listingFollowsEveryPageAndFailsAsAWhole() {
        var client = new Pages(page("b", "a"), page(null, "c"));
        var result = ShardDiscovery.list(client, "stream");
        assertEquals(result.shards().stream().map(ShardDescriptor::shardId).toList(), List.of("a", "c"));
        assertEquals(client.tokens, java.util.Arrays.asList(null, "b"));
        assertNotEquals(ShardDiscovery.list(new Pages(page(null, "a")), "stream").epoch(), result.epoch());
        for (var second : List.of(ThrottlingException.builder().statusCode(400).build(), page(null, "a"), page("b", "c"))) {
            assertThrows(ConnectException.class, () -> ShardDiscovery.list(new Pages(page("b", "a"), second), "stream"));
        }
    }

    private static final class Pages implements DynamoDbStreamsClient {
        private final ArrayDeque<Object> pages;
        private final List<String> tokens = new ArrayList<>();

        Pages(Object... pages) { this.pages = new ArrayDeque<>(List.of(pages)); }

        @Override public DescribeStreamResponse describeStream(DescribeStreamRequest request) {
            assertEquals(request.streamArn(), "stream");
            tokens.add(request.exclusiveStartShardId());
            if (pages.remove() instanceof DescribeStreamResponse response) return response;
            throw ThrottlingException.builder().statusCode(400).build();
        }

        @Override public String serviceName() { return "DynamoDbStreams"; }
        @Override public void close() { }
    }

    private static DescribeStreamResponse page(String next, String id) {
        return DescribeStreamResponse.builder().streamDescription(StreamDescription.builder().streamArn("stream")
                .lastEvaluatedShardId(next).shards(software.amazon.awssdk.services.dynamodb.model.Shard.builder()
                        .shardId(id).sequenceNumberRange(SequenceNumberRange.builder().startingSequenceNumber("1").build())
                        .build()).build()).build();
    }

    private ShardDiscovery.Plan plan(Map<Shard, Entry> ledger, List<ShardDescriptor> earlier, List<ShardDescriptor> latest) {
        return ShardDiscovery.plan(INIT, ledger, listing(earlier), listing(latest), Map.of(), 4);
    }

    private Result listing(List<ShardDescriptor> shards) {
        return new Result("stream", "epoch-" + epoch++, shards, List.of(new PageEvidence(true, true, "ENABLED")));
    }

    private static ShardDescriptor shard(String id, String parent) {
        return new ShardDescriptor(id, parent, false);
    }

    private static List<String> ids(List<Entry> entries) {
        return entries.stream().map(entry -> entry.shard().shardId()).toList();
    }

    private static void put(Map<Shard, Entry> ledger, List<Entry> entries) {
        entries.forEach(entry -> ledger.put(entry.shard(), entry));
    }

    private static void finish(Map<Shard, Entry> ledger, String id) {
        ledger.computeIfPresent(new Shard("stream", id), (shard, entry) -> ShardLedger.advance(entry,
                new Mark(0, 1, new Checkpoint(1, shard, EmptyPrefix.INSTANCE, "end-empty", 4, Kind.SHARD_END))));
    }
}
