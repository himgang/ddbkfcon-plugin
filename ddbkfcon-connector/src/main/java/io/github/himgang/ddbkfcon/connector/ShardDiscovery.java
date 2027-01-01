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
import io.github.himgang.ddbkfcon.coordination.ShardLedger;
import io.github.himgang.ddbkfcon.coordination.ShardLedger.Entry;
import io.github.himgang.ddbkfcon.coordination.ShardLedger.Init;
import io.github.himgang.ddbkfcon.coordination.ShardLedger.Status;
import io.github.himgang.ddbkfcon.coordination.ShardLedger.TrimHorizon;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import java.util.stream.Collectors;
import org.apache.kafka.connect.errors.ConnectException;
import software.amazon.awssdk.core.exception.SdkException;
import software.amazon.awssdk.services.dynamodb.model.DescribeStreamRequest;
import software.amazon.awssdk.services.dynamodb.streams.DynamoDbStreamsClient;

/** Lists a stream's shards and decides which may be added to the ledger. */
public final class ShardDiscovery {
    private static final int MAX_PAGES = 1000;
    private static final int MAX_SHARDS = 100_000;

    private ShardDiscovery() { }

    /** One complete listing under a new epoch. Any failed or inconsistent page fails the whole listing. */
    public static StreamDiscoveryAccumulator.Result list(DynamoDbStreamsClient client, String streamArn) {
        var epoch = UUID.randomUUID().toString();
        var pages = new StreamDiscoveryAccumulator(streamArn, epoch, MAX_PAGES, MAX_SHARDS);
        String token = null;
        try {
            while (true) {
                var response = client.describeStream(DescribeStreamRequest.builder().streamArn(streamArn)
                        .exclusiveStartShardId(token).build());
                pages.accept(epoch, token, response);
                var result = pages.result();
                if (result.isPresent()) return result.get();
                token = response.streamDescription().lastEvaluatedShardId();
            }
        } catch (SdkException | IllegalArgumentException | NullPointerException failure) {
            throw new ConnectException("Could not list the stream's shards", failure);
        }
    }

    /** Ready entries must be committed together, so that an empty ledger always means the first discovery.
     * Waiting shards have an unfinished parent, or one whose absence needs another listing. Missed shards name a parent that was never planned and is
     * gone: its records may be lost, so the caller must halt. */
    public record Plan(List<Entry> ready, Set<String> waiting, Set<String> missed) { }

    /** Plans shards that the ledger lacks, each on the least loaded slot. A parent counts as gone only if both
     * listings show the child and lack the parent, because a single stale listing would otherwise turn its child into a new root and skip
     * the parent's records. Two listings reduce that risk; they do not prove absence.
     *
     * <p>{@code seenOpen} holds when a shard was last known to be open. Its children cannot hold older changes,
     * which keeps the bound current while a table is idle. */
    public static Plan plan(Init init, Map<Shard, Entry> ledger, StreamDiscoveryAccumulator.Result earlier,
                            StreamDiscoveryAccumulator.Result latest, Map<String, Instant> seenOpen, long generation) {
        var stream = init.binding().streamIncarnation();
        requireComplete(earlier, stream);
        requireComplete(latest, stream);
        if (earlier.epoch().equals(latest.epoch())) throw new IllegalArgumentException("two separate listings required");
        var before = earlier.shards().stream().map(StreamsPageDecoder.ShardDescriptor::shardId)
                .collect(Collectors.toSet());
        var listed = new HashSet<>(before);
        latest.shards().forEach(shard -> listed.add(shard.shardId()));

        var load = new int[init.binding().slotCount()];
        ledger.values().stream().filter(entry -> entry.status() != Status.FINISHED).forEach(entry -> load[entry.slot()]++);
        var ready = new ArrayList<Entry>();
        var waiting = new TreeSet<String>();
        var missed = new TreeSet<String>();
        for (var found : latest.shards().stream()
                .sorted(Comparator.comparing(StreamsPageDecoder.ShardDescriptor::shardId)).toList()) {
            var shard = new Shard(stream, found.shardId());
            if (ledger.containsKey(shard)) continue;
            var parentId = found.parentShardId();
            var unreadSince = init.createdAt();
            if (parentId != null) {
                var parent = ledger.get(new Shard(stream, parentId));
                if (parent == null && !listed.contains(parentId)) {
                    // The earlier listing may simply predate both shards, so it says nothing about the parent.
                    if (!before.contains(found.shardId())) {
                        waiting.add(found.shardId());
                        continue;
                    }
                    if (!ledger.isEmpty()) {
                        missed.add(found.shardId());
                        continue;
                    }
                    // First start: the parent expired before this deployment existed.
                    parentId = null;
                } else if (parent == null || parent.status() != Status.FINISHED) {
                    waiting.add(found.shardId());
                    continue;
                } else {
                    unreadSince = parent.nothingUnreadBefore();
                    var open = seenOpen.get(parentId);
                    if (open != null && open.isAfter(unreadSince)) unreadSince = open;
                }
            }
            int slot = 0;
            for (int i = 1; i < load.length; i++) if (load[i] < load[slot]) slot = i;
            load[slot]++;
            ready.add(ShardLedger.plan(init, ledger, shard, slot, parentId, TrimHorizon.INSTANCE,
                    unreadSince, generation));
        }
        return new Plan(List.copyOf(ready), Set.copyOf(waiting), Set.copyOf(missed));
    }

    private static void requireComplete(StreamDiscoveryAccumulator.Result listing, String stream) {
        if (!stream.equals(listing.streamArn())) throw new IllegalArgumentException("listing is for another stream");
        if (!listing.pages().stream().allMatch(page -> page.identityVerified() && page.shardsPresent())) {
            throw new IllegalArgumentException("listing omitted the stream identity or its shards");
        }
    }
}
