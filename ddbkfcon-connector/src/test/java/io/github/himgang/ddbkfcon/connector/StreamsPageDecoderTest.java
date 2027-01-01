package io.github.himgang.ddbkfcon.connector;

import static org.testng.Assert.*;

import java.util.List;
import org.testng.annotations.Test;
import software.amazon.awssdk.services.dynamodb.model.*;

public class StreamsPageDecoderTest {
    private static final String ARN = "arn:stream";
    private static Shard shard(String id, String parent, String end) {
        return Shard.builder().shardId(id).parentShardId(parent).sequenceNumberRange(
                SequenceNumberRange.builder().startingSequenceNumber("1").endingSequenceNumber(end).build()).build();
    }
    private static DescribeStreamResponse describe(String arn, List<Shard> shards, String next) {
        return DescribeStreamResponse.builder().streamDescription(StreamDescription.builder()
                .streamArn(arn).shards(shards).lastEvaluatedShardId(next).build()).build();
    }
    @Test public void mapsLineageStateAndContinuationImmutably() {
        var page = StreamsPageDecoder.describe(describe(ARN, List.of(shard("a", null, "2"), shard("b", "a", null)), "b"), ARN, null);
        assertEquals(page.shards(), List.of(new StreamsPageDecoder.ShardDescriptor("a", null, true),
                new StreamsPageDecoder.ShardDescriptor("b", "a", false)));
        assertEquals(page.nextShardId(), "b");
        assertTrue(page.shardsPresent());
        assertTrue(page.identityVerified());
        expectThrows(UnsupportedOperationException.class, () -> page.shards().clear());
    }
    @Test public void emptyPageContinuesAndMissingArnIsAllowed() {
        var page = StreamsPageDecoder.describe(describe(null, List.of(), "next"), ARN, "previous");
        assertTrue(page.shards().isEmpty());
        assertEquals(page.nextShardId(), "next");
        assertFalse(page.identityVerified());
    }
    @Test public void retainsFinalRecordsAndEmptyContinuingPage() {
        var record = software.amazon.awssdk.services.dynamodb.model.Record.builder().eventID("last").build();
        var finalPage = StreamsPageDecoder.records(GetRecordsResponse.builder().records(record).build());
        assertEquals(finalPage.records(), List.of(record));
        assertNull(finalPage.nextIterator());
        expectThrows(UnsupportedOperationException.class, () -> finalPage.records().clear());
        var continuing = StreamsPageDecoder.records(GetRecordsResponse.builder().records(List.of()).nextShardIterator("next").build());
        assertTrue(continuing.records().isEmpty());
        assertTrue(continuing.recordsPresent());
        assertEquals(continuing.nextIterator(), "next");
    }
    @Test public void preservesPresenceStatusAndEmptyTerminalToken() {
        var absent = StreamsPageDecoder.describe(DescribeStreamResponse.builder().streamDescription(
                StreamDescription.builder().streamStatus("FUTURE_STATUS").lastEvaluatedShardId("").build()).build(), ARN, null);
        assertFalse(absent.shardsPresent());
        assertFalse(absent.identityVerified());
        assertEquals(absent.streamStatus(), "FUTURE_STATUS");
        assertNull(absent.nextShardId());
        var present = StreamsPageDecoder.describe(describe(ARN, List.of(), ""), ARN, null);
        assertTrue(present.shardsPresent());
        assertNull(present.nextShardId());
        assertFalse(StreamsPageDecoder.records(GetRecordsResponse.builder().build()).recordsPresent());
        assertTrue(StreamsPageDecoder.records(GetRecordsResponse.builder().records(List.of()).build()).recordsPresent());
    }
    @Test public void rejectsMalformedDescriptions() {
        expectThrows(NullPointerException.class, () -> StreamsPageDecoder.describe(null, ARN, null));
        expectThrows(NullPointerException.class, () -> StreamsPageDecoder.describe(DescribeStreamResponse.builder().build(), ARN, null));
        expectThrows(IllegalArgumentException.class, () -> StreamsPageDecoder.describe(describe("other", List.of(), null), ARN, null));
        expectThrows(IllegalArgumentException.class, () -> StreamsPageDecoder.describe(describe(" ", List.of(), null), ARN, null));
        expectThrows(IllegalArgumentException.class, () -> StreamsPageDecoder.describe(describe(ARN, List.of(), "same"), ARN, "same"));
        expectThrows(IllegalArgumentException.class, () -> StreamsPageDecoder.describe(describe(ARN, List.of(), " "), ARN, null));
        expectThrows(IllegalArgumentException.class, () -> StreamsPageDecoder.describe(describe(ARN, List.of(shard("", null, null)), null), ARN, null));
        expectThrows(NullPointerException.class, () -> StreamsPageDecoder.describe(describe(ARN, List.of(Shard.builder().shardId("a").build()), null), ARN, null));
        expectThrows(IllegalArgumentException.class, () -> StreamsPageDecoder.describe(describe(ARN, List.of(shard("a", "a", null)), null), ARN, null));
        expectThrows(IllegalArgumentException.class, () -> StreamsPageDecoder.describe(describe(ARN, List.of(shard("a", null, null), shard("a", null, null)), null), ARN, null));
        expectThrows(IllegalArgumentException.class, () -> StreamsPageDecoder.describe(describe(ARN, List.of(), null), " ", null));
        expectThrows(NullPointerException.class, () -> StreamsPageDecoder.records(null));
        expectThrows(IllegalArgumentException.class, () -> StreamsPageDecoder.records(GetRecordsResponse.builder().nextShardIterator(" ").build()));
    }
}
