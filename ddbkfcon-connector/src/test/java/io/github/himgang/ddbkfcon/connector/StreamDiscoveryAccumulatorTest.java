package io.github.himgang.ddbkfcon.connector;

import static org.testng.Assert.*;
import java.util.List;
import org.testng.annotations.Test;
import software.amazon.awssdk.services.dynamodb.model.*;

public class StreamDiscoveryAccumulatorTest {
    private static DescribeStreamResponse page(String arn, List<Shard> shards, String next, String status) {
        var b = StreamDescription.builder().streamArn(arn).lastEvaluatedShardId(next).streamStatus(status);
        if (shards != null) b.shards(shards);
        return DescribeStreamResponse.builder().streamDescription(b.build()).build();
    }
    private static Shard shard(String id, String parent, boolean closed) {
        return Shard.builder().shardId(id).parentShardId(parent).sequenceNumberRange(SequenceNumberRange.builder()
                .startingSequenceNumber("1").endingSequenceNumber(closed ? "2" : null).build()).build();
    }
    @Test public void terminalEvidenceAndImmutability() {
        var a = new StreamDiscoveryAccumulator("arn", "epoch", 3, 10);
        assertTrue(a.result().isEmpty());
        a.accept("epoch", null, page("arn", List.of(shard("a", null, true)), "x", "ENABLED"));
        a.accept("epoch", "x", page(null, null, "y", "FUTURE"));
        assertTrue(a.result().isEmpty());
        a.accept("epoch", "y", page("arn", List.of(), "", null));
        var r = a.result().orElseThrow();
        assertEquals(r.shards().size(), 1);
        assertEquals(r.pages().size(), 3);
        assertFalse(r.pages().get(1).identityVerified());
        assertFalse(r.pages().get(1).shardsPresent());
        assertEquals(r.pages().get(1).streamStatus(), "FUTURE");
        assertNull(r.pages().get(2).streamStatus());
        assertTrue(r.pages().get(2).shardsPresent());
        expectThrows(UnsupportedOperationException.class, () -> r.shards().clear());
        expectThrows(UnsupportedOperationException.class, () -> r.pages().clear());
        expectThrows(IllegalStateException.class, () -> a.accept("epoch", null, page("arn", List.of(), null, null)));
        assertEquals(a.result().orElseThrow(), r);
    }
    @Test public void rejectsCyclesAndPoisons() {
        var a = new StreamDiscoveryAccumulator("arn", "epoch", 5, 10);
        a.accept("epoch", null, page("arn", List.of(), "x", null));
        a.accept("epoch", "x", page("arn", List.of(), "y", null));
        expectThrows(IllegalArgumentException.class, () -> a.accept("epoch", "y", page("arn", List.of(), "x", null)));
        assertTrue(a.result().isEmpty());
        expectThrows(IllegalStateException.class, () -> a.accept("epoch", "y", page("arn", List.of(), null, null)));
    }
    @Test public void duplicateEvenWhenChangedOrIdentical() {
        for (var duplicate : List.of(shard("a", null, false), shard("a", "parent", false), shard("a", null, true))) {
            var a = new StreamDiscoveryAccumulator("arn", "epoch", 2, 10);
            a.accept("epoch", null, page("arn", List.of(shard("a", null, false)), "x", null));
            expectThrows(IllegalArgumentException.class, () -> a.accept("epoch", "x", page("arn", List.of(duplicate), null, null)));
            assertTrue(a.result().isEmpty());
        }
    }
    @Test public void orderEpochIdentityAndBounds() {
        expectThrows(IllegalArgumentException.class, () -> new StreamDiscoveryAccumulator("arn", "epoch", 0, 10));
        var limited = new StreamDiscoveryAccumulator("arn", "e", 1, 10);
        expectThrows(IllegalArgumentException.class, () -> limited.accept("e", null, page("arn", List.of(), "x", null)));
        assertTrue(limited.result().isEmpty());
        var terminal = new StreamDiscoveryAccumulator("arn", "e", 1, 10);
        terminal.accept("e", null, page("arn", List.of(), null, null));
        assertTrue(terminal.result().isPresent());
        for (int scenario = 0; scenario < 3; scenario++) {
            var a = new StreamDiscoveryAccumulator("arn", "e", 3, 10);
            a.accept("e", null, page("arn", List.of(), "x", null));
            final int s = scenario;
            expectThrows(IllegalArgumentException.class, () -> a.accept(s == 0 ? "old" : "e", s == 1 ? null : "x", page(s == 2 ? "other" : "arn", List.of(), null, null)));
            assertTrue(a.result().isEmpty());
        }
    }
    @Test public void shardLimitsAndAtomicDuplicateRejection() throws Exception {
        expectThrows(IllegalArgumentException.class, () -> new StreamDiscoveryAccumulator("arn", "e", 1, 0));
        var exact = new StreamDiscoveryAccumulator("arn", "e", 2, 2);
        exact.accept("e", null, page("arn", List.of(shard("a", null, false)), "x", null));
        exact.accept("e", "x", page("arn", List.of(shard("b", null, false)), null, null));
        assertEquals(exact.result().orElseThrow().shards().size(), 2);
        var over = new StreamDiscoveryAccumulator("arn", "e", 2, 2);
        over.accept("e", null, page("arn", List.of(shard("a", null, false)), "x", null));
        expectThrows(IllegalArgumentException.class, () -> over.accept("e", "x", page("arn", List.of(shard("b", null, false), shard("c", null, false)), null, null)));
        assertTrue(over.result().isEmpty());
        expectThrows(IllegalStateException.class, () -> over.accept("e", "x", page("arn", List.of(), null, null)));
        var firstPageOver = new StreamDiscoveryAccumulator("arn", "e", 1, 1);
        expectThrows(IllegalArgumentException.class, () -> firstPageOver.accept("e", null, page("arn", List.of(shard("a", null, false), shard("b", null, false)), null, null)));
        var duplicate = new StreamDiscoveryAccumulator("arn", "e", 3, 10);
        duplicate.accept("e", null, page("arn", List.of(shard("a", null, false)), "x", null));
        var bad = page("arn", List.of(shard("b", null, false), shard("a", null, false)), null, null);
        expectThrows(IllegalArgumentException.class, () -> duplicate.accept("e", "x", bad));
        var ids = StreamDiscoveryAccumulator.class.getDeclaredField("ids");
        ids.setAccessible(true);
        assertEquals(ids.get(duplicate), java.util.Set.of("a"));
        expectThrows(IllegalStateException.class, () -> duplicate.accept("e", "x", bad));
        assertEquals(ids.get(duplicate), java.util.Set.of("a"));
        assertTrue(duplicate.result().isEmpty());
    }
}
