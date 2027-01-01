package io.github.himgang.ddbkfcon.research;

import static org.testng.Assert.*;

import java.util.*;
import org.testng.annotations.Test;
import software.amazon.awssdk.services.dynamodb.model.*;

/** Synthetic SDK-model boundary experiment; not a service emulator or runtime reader. */
public class DirectStreamsModelBoundaryTest {
    @Test public void discoveryContinuesAcrossEmptyPageAndPreservesSingularParent() {
        var fake = new FakeStreams();
        fake.describes.add(describe(List.of(shard("parent", null)), "parent"));
        fake.describes.add(describe(List.of(), "empty-page-marker"));
        fake.describes.add(describe(List.of(shard("child", "parent")), null));
        var shards = new ResearchStreamsReader(fake).discover("stream");
        assertEquals(shards.stream().map(Shard::shardId).toList(), List.of("parent", "child"));
        assertNull(shards.get(0).parentShardId());
        assertEquals(shards.get(1).parentShardId(), "parent");
        assertEquals(fake.describeStarts, Arrays.asList(null, "parent", "empty-page-marker"));
        assertEquals(fake.streamArns, List.of("stream", "stream", "stream"));
    }

    @Test public void discoveryRejectsRepeatedContinuationIncludingNonAdjacentCycle() {
        var fake = new FakeStreams();
        fake.describes.add(describe(List.of(), "a"));
        fake.describes.add(describe(List.of(), "b"));
        fake.describes.add(describe(List.of(), "a"));
        expectThrows(IllegalStateException.class, () -> new ResearchStreamsReader(fake).discover("stream"));
        assertEquals(fake.describeStarts, Arrays.asList(null, "a", "b"));
    }

    @Test public void recordsOnTerminalPageAreDeliveredBeforeTerminalState() {
        var fake = new FakeStreams();
        var record = software.amazon.awssdk.services.dynamodb.model.Record.builder().eventID("last").build();
        fake.reads.add(GetRecordsResponse.builder().records(record).build());
        var observed = new ArrayList<String>();
        var result = new ResearchStreamsReader(fake).readPage("it", r -> observed.add(r.eventID()));
        assertEquals(observed, List.of("last"));
        assertTrue(result.terminal());
        assertNull(result.nextIterator());
        assertEquals(fake.iterators, List.of("it"));
    }

    @Test public void emptyRecordsWithContinuationIsNotTerminal() {
        var fake = new FakeStreams();
        fake.reads.add(GetRecordsResponse.builder().records(List.of()).nextShardIterator("next").build());
        var observed = new ArrayList<String>();
        var result = new ResearchStreamsReader(fake).readPage("it", r -> observed.add(r.eventID()));
        assertTrue(observed.isEmpty());
        assertFalse(result.terminal());
        assertEquals(result.nextIterator(), "next");
    }

    @Test public void sdkErrorsPropagateAndCanBeDistinguishedWithoutRecoveryPolicy() {
        var expired = ExpiredIteratorException.builder().message("expired").build();
        var trimmed = TrimmedDataAccessException.builder().message("trimmed").build();
        for (RuntimeException error : List.<RuntimeException>of(expired, trimmed)) {
            var fake = new FakeStreams();
            fake.failure = error;
            var thrown = expectThrows(error.getClass(), () -> new ResearchStreamsReader(fake).readPage("it", r -> fail("unexpected record")));
            assertSame(thrown, error);
            assertEquals(ResearchStreamsReader.classify(thrown), error == expired ? ResearchStreamsReader.ErrorKind.EXPIRED : ResearchStreamsReader.ErrorKind.TRIMMED);
        }
        assertEquals(ResearchStreamsReader.classify(new IllegalStateException()), ResearchStreamsReader.ErrorKind.OTHER);
    }

    private static Shard shard(String id, String parent) {
        return Shard.builder().shardId(id).parentShardId(parent).build();
    }
    private static DescribeStreamResponse describe(List<Shard> shards, String next) {
        return DescribeStreamResponse.builder().streamDescription(StreamDescription.builder().shards(shards).lastEvaluatedShardId(next).build()).build();
    }

    /** Deterministic script, not a mock network, SDK client, or implementation of AWS behavior. */
    private static final class FakeStreams implements ResearchStreamsReader.Service {
        final Queue<DescribeStreamResponse> describes = new ArrayDeque<>();
        final Queue<GetRecordsResponse> reads = new ArrayDeque<>();
        final List<String> describeStarts = new ArrayList<>();
        final List<String> streamArns = new ArrayList<>();
        final List<String> iterators = new ArrayList<>();
        RuntimeException failure;
        public DescribeStreamResponse describe(DescribeStreamRequest request) {
            streamArns.add(request.streamArn());
            describeStarts.add(request.exclusiveStartShardId());
            return Objects.requireNonNull(describes.poll(), "unscripted DescribeStream");
        }
        public GetRecordsResponse getRecords(GetRecordsRequest request) {
            iterators.add(request.shardIterator());
            if (failure != null) throw failure;
            return Objects.requireNonNull(reads.poll(), "unscripted GetRecords");
        }
    }
}

/** Deliberately minimal test-only consumer of SDK model values; no retries or durable state. */
final class ResearchStreamsReader {
    interface Service {
        DescribeStreamResponse describe(DescribeStreamRequest request);
        GetRecordsResponse getRecords(GetRecordsRequest request);
    }
    enum ErrorKind { EXPIRED, TRIMMED, OTHER }
    record PageResult(String nextIterator) { boolean terminal() { return nextIterator == null; } }
    private final Service service;
    ResearchStreamsReader(Service service) { this.service = service; }

    List<Shard> discover(String streamArn) {
        var shards = new ArrayList<Shard>();
        var seen = new HashSet<String>();
        String token = null;
        do {
            var response = service.describe(DescribeStreamRequest.builder().streamArn(streamArn).exclusiveStartShardId(token).build());
            var description = Objects.requireNonNull(response.streamDescription(), "missing stream description");
            shards.addAll(description.shards());
            token = description.lastEvaluatedShardId();
            if (token != null && !seen.add(token)) throw new IllegalStateException("repeated continuation token: " + token);
        } while (token != null);
        return List.copyOf(shards);
    }

    PageResult readPage(String iterator, java.util.function.Consumer<software.amazon.awssdk.services.dynamodb.model.Record> consumer) {
        var response = service.getRecords(GetRecordsRequest.builder().shardIterator(iterator).build());
        response.records().forEach(consumer);
        return new PageResult(response.nextShardIterator());
    }

    static ErrorKind classify(Throwable error) {
        if (error instanceof ExpiredIteratorException) return ErrorKind.EXPIRED;
        if (error instanceof TrimmedDataAccessException) return ErrorKind.TRIMMED;
        return ErrorKind.OTHER;
    }
}
