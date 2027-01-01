package io.github.himgang.ddbkfcon.connector;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import software.amazon.awssdk.services.dynamodb.model.DescribeStreamResponse;
import software.amazon.awssdk.services.dynamodb.model.GetRecordsResponse;
import software.amazon.awssdk.services.dynamodb.model.Record;

/** Pure, single-page SDK model decoding; does not fetch, checkpoint, or schedule. */
public final class StreamsPageDecoder {
    private StreamsPageDecoder() {}

    public record ShardDescriptor(String shardId, String parentShardId, boolean closed) {}
    public record ShardPage(List<ShardDescriptor> shards, String nextShardId, boolean shardsPresent,
                            boolean identityVerified, String streamStatus) {
        public ShardPage { shards = List.copyOf(shards); }
    }
    public record RecordsPage(List<Record> records, String nextIterator, boolean recordsPresent) {
        public RecordsPage { records = List.copyOf(records); }
    }

    /** The request token is needed only to detect an immediately repeated continuation. */
    public static ShardPage describe(DescribeStreamResponse response, String expectedStreamArn,
                                     String requestStartShardId) {
        required(expectedStreamArn, "expected stream ARN");
        optional(requestStartShardId, "request start shard ID");
        Objects.requireNonNull(response, "response");
        var description = Objects.requireNonNull(response.streamDescription(), "stream description");
        String actualArn = description.streamArn();
        optional(actualArn, "response stream ARN");
        if (actualArn != null && !actualArn.equals(expectedStreamArn)) {
            throw new IllegalArgumentException("response stream ARN does not match request");
        }
        String next = description.lastEvaluatedShardId();
        if ("".equals(next)) next = null;
        optional(next, "continuation shard ID");
        if (next != null && next.equals(requestStartShardId)) {
            throw new IllegalArgumentException("repeated continuation shard ID");
        }
        var result = new ArrayList<ShardDescriptor>();
        var ids = new HashSet<String>();
        for (var shard : description.shards()) {
            Objects.requireNonNull(shard, "shard");
            String id = required(shard.shardId(), "shard ID");
            String parent = shard.parentShardId();
            optional(parent, "parent shard ID");
            if (id.equals(parent) || !ids.add(id)) throw new IllegalArgumentException("invalid or duplicate shard ID");
            var range = Objects.requireNonNull(shard.sequenceNumberRange(), "sequence number range");
            required(range.startingSequenceNumber(), "starting sequence number");
            optional(range.endingSequenceNumber(), "ending sequence number");
            result.add(new ShardDescriptor(id, parent, range.endingSequenceNumber() != null));
        }
        return new ShardPage(result, next, description.hasShards(), actualArn != null,
                description.streamStatusAsString());
    }

    /** A null iterator only describes this response, not durable completion. */
    public static RecordsPage records(GetRecordsResponse response) {
        Objects.requireNonNull(response, "response");
        optional(response.nextShardIterator(), "next shard iterator");
        return new RecordsPage(response.records(), response.nextShardIterator(), response.hasRecords());
    }

    private static String required(String value, String name) {
        if (value == null || value.isBlank()) throw new IllegalArgumentException(name + " is missing or blank");
        return value;
    }
    private static void optional(String value, String name) {
        if (value != null && value.isBlank()) throw new IllegalArgumentException(name + " is blank");
    }
}
