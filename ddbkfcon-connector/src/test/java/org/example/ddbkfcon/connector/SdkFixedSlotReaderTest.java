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
package org.example.ddbkfcon.connector;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.time.Clock;
import java.time.Instant;
import java.time.Duration;
import java.time.ZoneOffset;
import java.util.EnumSet;
import java.util.Map;
import java.util.Set;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.source.SourceRecord;
import org.example.ddbkfcon.coordination.CheckpointRecoveryAdapter;
import org.example.ddbkfcon.coordination.CheckpointWireCodec;
import org.example.ddbkfcon.coordination.CheckpointReconciler.Checkpoint;
import org.example.ddbkfcon.coordination.CheckpointReconciler.Kind;
import org.example.ddbkfcon.coordination.CheckpointReconciler.Sequence;
import org.example.ddbkfcon.coordination.CheckpointReconciler.Shard;
import org.example.ddbkfcon.connector.StartingPositionVerifier.Baseline;
import org.example.ddbkfcon.connector.StartingPositionVerifier.BoundEvidence;
import org.example.ddbkfcon.connector.StartingPositionVerifier.Cut;
import org.example.ddbkfcon.coordination.CheckpointRecoveryAdapter.*;
import org.example.ddbkfcon.coordination.CheckpointReconciler.Fresh;
import org.example.ddbkfcon.coordination.CheckpointReconciler.Head;
import org.example.ddbkfcon.coordination.CheckpointReconciler.NoAttempt;
import org.example.ddbkfcon.coordination.CheckpointReconciler.Preconditions;
import org.example.ddbkfcon.coordination.CheckpointReconciler.Witness;
import org.testng.annotations.Test;
import software.amazon.awssdk.services.dynamodb.streams.DynamoDbStreamsClient;
import software.amazon.awssdk.services.dynamodb.model.*;
import software.amazon.awssdk.services.dynamodb.model.Record;

import static org.testng.Assert.*;

public final class SdkFixedSlotReaderTest {
    private static final String ARN = SyntheticLifecycleTest.STREAM;
    private static final Shard SHARD = new Shard(ARN, SyntheticLifecycleTest.SHARD);
    private static final String FIRST = "000000000000000000001";
    private static final String SECOND = "000000000000000000002";

    @Test
    public void startsAfterExactAdmittedCheckpointAndRestartsFromNextDurableCheckpoint() {
        var sdk = new FakeSdk();
        sdk.pages.add(page("ignored-on-nonempty", record(SECOND)));
        sdk.pages.add(page("next"));
        var reader = new SdkFixedSlotReader(sdk, "changes");
        var output = resume(reader, FIRST).getFirst();
        assertEquals(output.topic(), "changes");
        assertEquals(output.sourcePartition(),
                SourcePositionCodec.encodePartition(new SourcePositionCodec.Partition(ARN, SHARD.shardId())));
        assertEquals(output.sourceOffset(), SourcePositionCodec.encodeOffset(new SourcePositionCodec.Offset(SECOND)));
        resume(reader, SECOND);
        assertEquals(sdk.opens, List.of(exactRequest(FIRST), exactRequest(SECOND)));
        assertEquals(sdk.reads, List.of("open-1", "open-2"));
    }

    @Test
    public void expiredEmptyPageContinuationRenewsOnceAtDurableBoundary() {
        var sdk = new FakeSdk();
        sdk.pages.add(page("empty-continuation"));
        sdk.pages.add(ExpiredIteratorException.builder().statusCode(400).build());
        sdk.pages.add(page(null, record(SECOND)));
        var reader = new SdkFixedSlotReader(sdk, "changes");
        assertTrue(resume(reader, FIRST).isEmpty());
        assertEquals(resume(reader, FIRST).size(), 1);
        assertEquals(sdk.opens, List.of(exactRequest(FIRST), exactRequest(FIRST)));
        assertEquals(sdk.reads, List.of("open-1", "empty-continuation", "open-2"));
    }

    @Test
    public void trimmedHistoryDuringRenewalLatchesReaderWithoutFallback() {
        var sdk = new FakeSdk();
        sdk.pages.add(ExpiredIteratorException.builder().statusCode(400).build());
        sdk.pages.add(TrimmedDataAccessException.builder().statusCode(400).build());
        var reader = new SdkFixedSlotReader(sdk, "changes");
        expectThrows(ConnectException.class, () -> resume(reader, FIRST));
        expectThrows(ConnectException.class, () -> resume(reader, SECOND));
        assertEquals(sdk.opens, List.of(exactRequest(FIRST), exactRequest(FIRST)));
        assertEquals(sdk.reads, List.of("open-1", "open-2"));
    }

    @Test
    public void freshStartRequiresLiveEvidenceAndRequestsExactInclusiveSequence() {
        var sdk = new FakeSdk();
        var reader = new SdkFixedSlotReader(sdk, "changes");
        var now = Instant.parse("2026-01-01T01:00:00Z");
        var cut = new Cut(SHARD, "fresh-cut", new Baseline(FIRST));
        var evidence = freshEvidence(now, cut);
        var reads = new Reads(NonValue.ABSENT, NonValue.ABSENT);
        expectThrows(ConnectException.class, () -> poll(reader, cut, now.plusSeconds(61), reads, evidence));
        assertTrue(sdk.opens.isEmpty());
        sdk.pages.add(page("empty-start"));
        sdk.pages.add(page("after-data", record(FIRST)));
        assertTrue(poll(reader, cut, now, reads, evidence).isEmpty());
        expectThrows(ConnectException.class, () -> poll(reader, cut, now.plusSeconds(60), reads, evidence));
        assertEquals(sdk.reads, List.of("open-1"), "expired evidence cannot use a cached iterator");
        var first = poll(reader, cut, now, reads, evidence).getFirst();
        assertEquals(first.sourceOffset(), SourcePositionCodec.encodeOffset(new SourcePositionCodec.Offset(FIRST)));
        assertEquals(sdk.opens, List.of(exactRequest(FIRST).toBuilder()
                .shardIteratorType(ShardIteratorType.AT_SEQUENCE_NUMBER).build()));
        assertEquals(sdk.reads, List.of("open-1", "empty-start"));
    }

    @Test
    public void successfulReadSkippingExactBaselineStillFailsClosed() {
        var sdk = new FakeSdk();
        var reader = new SdkFixedSlotReader(sdk, "changes");
        var now = Instant.parse("2026-01-01T01:00:00Z");
        var cut = new Cut(SHARD, "fresh-cut", new Baseline(FIRST));
        sdk.pages.add(page("next", record(SECOND)));
        expectThrows(ConnectException.class, () -> poll(reader, cut, now,
                new Reads(NonValue.ABSENT, NonValue.ABSENT), freshEvidence(now, cut)));
        expectThrows(ConnectException.class, () -> resume(reader, SECOND));
        assertEquals(sdk.opens.size(), 1);
    }

    @Test
    public void unchangedDurableCheckpointReplaysUncommittedDataRatherThanAdvancing() {
        var sdk = new FakeSdk();
        sdk.pages.add(page("must-not-use", record(SECOND)));
        sdk.pages.add(page("must-not-use", record(SECOND)));
        var reader = new SdkFixedSlotReader(sdk, "changes");
        assertEquals(resume(reader, FIRST).getFirst().sourceOffset(), resume(reader, FIRST).getFirst().sourceOffset());
        assertEquals(sdk.opens, List.of(exactRequest(FIRST), exactRequest(FIRST)));
        assertEquals(sdk.reads, List.of("open-1", "open-2"));
    }

    @Test
    public void missingRecordsFieldIsNotAnEmptyPage() {
        var sdk = new FakeSdk();
        sdk.pages.add(GetRecordsResponse.builder().nextShardIterator("must-not-use").build());
        sdk.pages.add(page("next"));
        var reader = new SdkFixedSlotReader(sdk, "changes");
        expectThrows(ConnectException.class, () -> resume(reader, FIRST));
        assertTrue(resume(reader, FIRST).isEmpty());
        assertEquals(sdk.opens, List.of(exactRequest(FIRST), exactRequest(FIRST)));
        assertEquals(sdk.reads, List.of("open-1", "open-2"));
    }

    private static BoundEvidence freshEvidence(Instant now, Cut cut) {
        return new BoundEvidence(cut, retention(now), new Authority(new Attestation(
                new Preconditions(true, true, true, true), new Fresh(SHARD), NoAttempt.INSTANCE), Set.of(), Map.of()));
    }

    private static RetentionAdmissionGate.VerifiedEvidence retention(Instant now) {
        return new RetentionAdmissionGate.VerifiedEvidence(ARN, now, now.plusSeconds(60),
                Duration.ofHours(1), new RetentionAdmissionGate.StopEnvelope(Duration.ofHours(24),
                Duration.ofHours(20), Duration.ofHours(4)),
                EnumSet.allOf(RetentionAdmissionGate.VerifiedCheck.class));
    }

    private static List<SourceRecord> resume(SdkFixedSlotReader reader, String sequence) {
        var checkpoint = checkpoint(sequence);
        var cut = new Cut(SHARD, "resume-" + sequence, new StartingPositionVerifier.Recovery(checkpoint));
        var wire = new CheckpointWireCodec.Checkpoint(1, new CheckpointWireCodec.Shard(ARN, SHARD.shardId()),
                new CheckpointWireCodec.Sequence(sequence), checkpoint.batchId(), 1, CheckpointWireCodec.Kind.PROGRESS);
        var reads = new Reads(CheckpointRecoveryAdapter.present(CheckpointWireCodec.encodeCheckpoint(wire)),
                CheckpointRecoveryAdapter.present(CheckpointWireCodec.encodeWitness(
                        new CheckpointWireCodec.Witness(wire, CheckpointWireCodec.Initial.INSTANCE))));
        var authority = new Authority(new Attestation(new Preconditions(true, true, true, true),
                new Head(new Witness(checkpoint, null)), NoAttempt.INSTANCE), Set.of(), Map.of());
        var now = Instant.parse("2026-01-01T01:00:00Z");
        return poll(reader, cut, now, reads, new BoundEvidence(cut, retention(now), authority));
    }

    private static List<SourceRecord> poll(SdkFixedSlotReader reader, Cut cut, Instant now, Reads reads,
            BoundEvidence evidence) {
        return SyntheticLifecycleTest.sdkTask(reader, Clock.fixed(now, ZoneOffset.UTC),
                () -> SyntheticLifecycleTest.exactCut(cut, reads, evidence)).poll();
    }

    private static GetShardIteratorRequest exactRequest(String sequence) {
        return GetShardIteratorRequest.builder().streamArn(ARN).shardId(SHARD.shardId())
                .shardIteratorType(ShardIteratorType.AFTER_SEQUENCE_NUMBER).sequenceNumber(sequence).build();
    }

    private static Checkpoint checkpoint(String sequence) {
        return new Checkpoint(1, SHARD, new Sequence(sequence), "batch-" + sequence, 1, Kind.PROGRESS);
    }

    static Record record(String sequence) {
        return Record.builder().eventID(sequence).eventName(OperationType.INSERT).dynamodb(StreamRecord.builder()
                .sequenceNumber(sequence).keys(java.util.Map.of("id", AttributeValue.fromS("id")))
                .newImage(java.util.Map.of("id", AttributeValue.fromS("id"))).build()).build();
    }

    static GetRecordsResponse page(String next, Record... records) {
        return GetRecordsResponse.builder().records(records).nextShardIterator(next).build();
    }

    static final class FakeSdk implements DynamoDbStreamsClient {
        final List<GetShardIteratorRequest> opens = new ArrayList<>();
        final List<String> reads = new ArrayList<>();
        final ArrayDeque<Object> pages = new ArrayDeque<>();

        @Override public GetShardIteratorResponse getShardIterator(GetShardIteratorRequest request) {
            opens.add(request);
            return GetShardIteratorResponse.builder().shardIterator("open-" + opens.size()).build();
        }

        @Override public GetRecordsResponse getRecords(GetRecordsRequest request) {
            reads.add(request.shardIterator());
            var result = pages.remove();
            if (result instanceof RuntimeException failure) throw failure;
            return (GetRecordsResponse) result;
        }

        @Override public String serviceName() { return "DynamoDbStreams"; }
        @Override public void close() { }
    }
}