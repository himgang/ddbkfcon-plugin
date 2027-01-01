package io.github.himgang.ddbkfcon.connector;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import software.amazon.awssdk.services.dynamodb.model.DescribeStreamResponse;

/** Unwired traversal validator, not a snapshot, topology, ownership, or retention guarantee.
 * One instance belongs to one caller-managed epoch and must not be shared concurrently. Any
 * rejected page before completion permanently invalidates it; a page submitted after completion
 * is rejected without invalidating the result. The caller must bind responses to actual requests;
 * the supplied request token and epoch are assertions, not independently authenticated facts.
 */
public final class StreamDiscoveryAccumulator {
    public record PageEvidence(boolean identityVerified, boolean shardsPresent, String streamStatus) {}
    public record Result(String streamArn, String epoch, List<StreamsPageDecoder.ShardDescriptor> shards,
                         List<PageEvidence> pages) {
        public Result { shards = List.copyOf(shards); pages = List.copyOf(pages); }
    }

    private final String arn;
    private final String epoch;
    private final int maxPages;
    private final int maxShards;
    private final List<StreamsPageDecoder.ShardDescriptor> shards = new ArrayList<>();
    private final List<PageEvidence> evidence = new ArrayList<>();
    private final Set<String> ids = new HashSet<>();
    private final Set<String> tokens = new HashSet<>();
    private String expectedToken;
    private boolean terminal;
    private boolean failed;

    public StreamDiscoveryAccumulator(String streamArn, String epoch, int maxPages, int maxShards) {
        if (streamArn == null || streamArn.isBlank() || epoch == null || epoch.isBlank() || maxPages < 1 || maxShards < 1)
            throw new IllegalArgumentException("stream ARN, epoch and positive page and shard bounds required");
        this.arn = streamArn;
        this.epoch = epoch;
        this.maxPages = maxPages;
        this.maxShards = maxShards;
    }

    /** Accept exactly the next request's response; all duplicate shard IDs are rejected. */
    public void accept(String responseEpoch, String requestToken, DescribeStreamResponse response) {
        if (failed || terminal) throw new IllegalStateException("traversal is no longer accepting pages");
        try {
            if (!epoch.equals(responseEpoch) || !Objects.equals(expectedToken, requestToken))
                throw new IllegalArgumentException("epoch or request token mismatch");
            var description = Objects.requireNonNull(Objects.requireNonNull(response, "response").streamDescription(), "stream description");
            if (description.hasShards() && description.shards().size() > maxShards - shards.size())
                throw new IllegalArgumentException("shard limit exceeded");
            var page = StreamsPageDecoder.describe(response, arn, requestToken);
            if (page.nextShardId() != null && (tokens.contains(page.nextShardId()) || evidence.size() + 1 >= maxPages))
                throw new IllegalArgumentException("repeated token or page limit reached");
            var newIds = new HashSet<String>();
            for (var shard : page.shards())
                if (ids.contains(shard.shardId()) || !newIds.add(shard.shardId()))
                    throw new IllegalArgumentException("duplicate shard ID");
            ids.addAll(newIds);
            shards.addAll(page.shards());
            evidence.add(new PageEvidence(page.identityVerified(), page.shardsPresent(), page.streamStatus()));
            expectedToken = page.nextShardId();
            terminal = expectedToken == null;
            if (!terminal) tokens.add(expectedToken);
        } catch (RuntimeException error) {
            failed = true;
            throw error;
        }
    }

    /** Empty until terminal; evidence preserves omitted fields and raw unknown statuses. */
    public Optional<Result> result() {
        if (!terminal || failed) return Optional.empty();
        return Optional.of(new Result(arn, epoch, shards, evidence));
    }
}
