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

import io.github.himgang.ddbkfcon.connector.StartingPositionVerifier.Baseline;
import io.github.himgang.ddbkfcon.connector.StartingPositionVerifier.BoundEvidence;
import io.github.himgang.ddbkfcon.connector.StartingPositionVerifier.Cut;
import io.github.himgang.ddbkfcon.connector.StartingPositionVerifier.Horizon;
import io.github.himgang.ddbkfcon.coordination.CheckpointBatchBuilder.Limits;
import io.github.himgang.ddbkfcon.coordination.CheckpointReconciler.Checkpoint;
import io.github.himgang.ddbkfcon.coordination.CheckpointReconciler.EmptyPrefix;
import io.github.himgang.ddbkfcon.coordination.CheckpointReconciler.Fresh;
import io.github.himgang.ddbkfcon.coordination.CheckpointReconciler.Head;
import io.github.himgang.ddbkfcon.coordination.CheckpointReconciler.Kind;
import io.github.himgang.ddbkfcon.coordination.CheckpointReconciler.NoAttempt;
import io.github.himgang.ddbkfcon.coordination.CheckpointReconciler.Preconditions;
import io.github.himgang.ddbkfcon.coordination.CheckpointReconciler.Sequence;
import io.github.himgang.ddbkfcon.coordination.CheckpointReconciler.Shard;
import io.github.himgang.ddbkfcon.coordination.CheckpointReconciler.Witness;
import io.github.himgang.ddbkfcon.coordination.CheckpointRecoveryAdapter;
import io.github.himgang.ddbkfcon.coordination.CheckpointRecoveryAdapter.*;
import io.github.himgang.ddbkfcon.coordination.CheckpointWireCodec;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Base64;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.json.JsonConverter;
import org.apache.kafka.connect.source.SourceRecord;
import org.testng.annotations.Test;
import software.amazon.awssdk.core.exception.ApiCallTimeoutException;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.services.dynamodb.model.*;
import software.amazon.awssdk.services.dynamodb.model.Record;
import software.amazon.awssdk.services.dynamodb.streams.DynamoDbStreamsClient;

import static org.testng.Assert.*;

public final class SdkFixedSlotReaderTest {
    private static final String ARN = SyntheticLifecycleTest.STREAM;
    private static final Shard SHARD = new Shard(ARN, SyntheticLifecycleTest.SHARD);
    private static final String FIRST = "000000000000000000001";
    private static final String SECOND = "000000000000000000002";
    private static final String THIRD = "000000000000000000003";
    private static final Instant NOW = Instant.parse("2026-01-01T01:00:00Z");

    @Test
    public void emittedBatchIsExactlyWhatRecoveryAdmitsThroughShardEnd() {
        var sdk = new FakeSdk();
        sdk.pages.add(page("more", record(FIRST), record(SECOND)));
        var original = reader(sdk).pollFresh();
        assertEquals(original.size(), 3);
        assertEquals(original.stream().map(SourceRecord::topic).toList(), List.of("changes", "changes", "witness"));
        assertEquals(Set.copyOf(original.stream().map(SourceRecord::sourceOffset).toList()).size(), 1);
        assertEquals(original.get(0).sourcePartition(),
                SourcePositionCodec.encodePartition(new SourcePositionCodec.Partition(ARN, SHARD.shardId())));

        // Crash before commit: a replacement with no durable state replays the identical batch.
        sdk.pages.add(page("more", record(FIRST), record(SECOND)));
        assertSameRecords(reader(sdk).pollFresh(), original);

        // Crash after commit: only the stored offset and witness carry over to the replacement.
        var head = Durable.commit(original, null);
        assertEquals(head.checkpoint().position(), new Sequence(SECOND));
        sdk.pages.add(page(null, record(THIRD)));
        var replacement = reader(sdk);
        var terminal = replacement.poll(head);
        assertEquals(terminal.size(), 2);
        var end = Durable.commit(terminal, head.checkpoint());
        assertEquals(end.checkpoint().kind(), Kind.SHARD_END);
        assertEquals(end.checkpoint().position(), new Sequence(THIRD));
        assertEquals(sdk.opens.get(sdk.opens.size() - 1), exactRequest(SECOND));

        // A finished shard stays quiet without another source request or a task failure.
        int reads = sdk.reads.size();
        assertTrue(replacement.poll(end).isEmpty());
        assertTrue(reader(sdk).poll(end).isEmpty());
        assertEquals(sdk.reads.size(), reads);
    }

    @Test
    public void bareSequenceOffsetIsInvalidEvidenceRatherThanAFreshStart() {
        var old = SourcePositionCodec.encodeOffset(new SourcePositionCodec.Offset(FIRST));
        assertEquals(CheckpointRecoveryAdapter.offsetRead(old), NonValue.INVALID);
        assertEquals(CheckpointRecoveryAdapter.offsetRead(Map.of("checkpoint", "not base64!")), NonValue.INVALID);
        assertEquals(CheckpointRecoveryAdapter.offsetRead(Map.of("checkpoint", 7)), NonValue.INVALID);
        assertEquals(CheckpointRecoveryAdapter.offsetRead(null), NonValue.ABSENT);
    }

    @Test
    public void emptyFinalPageCommitsMarkerOnlyEndAtTheHandledPosition() {
        var sdk = new FakeSdk();
        sdk.pages.add(page(null));
        var head = seed(FIRST);
        var end = Durable.commit(reader(sdk).poll(head), head.checkpoint());
        assertEquals(end.checkpoint().kind(), Kind.SHARD_END);
        assertEquals(end.checkpoint().position(), new Sequence(FIRST));
    }

    @Test
    public void horizonStartReadsWhateverIsOldestAndResumesFromItsCheckpoint() {
        var sdk = new FakeSdk();
        sdk.pages.add(page("empty"));
        sdk.pages.add(page("more", record(SECOND)));
        var reader = reader(sdk);
        assertTrue(reader.pollFresh(Horizon.INSTANCE).isEmpty());
        var batch = reader.pollFresh(Horizon.INSTANCE);
        assertEquals(sdk.opens, List.of(horizonRequest()));
        sdk.pages.add(page("more", record(SECOND)));
        assertSameRecords(reader(sdk).pollFresh(Horizon.INSTANCE), batch);
        var head = Durable.commit(batch, null);
        assertEquals(head.checkpoint().position(), new Sequence(SECOND));
        sdk.pages.add(page("next"));
        assertTrue(reader.poll(head).isEmpty());
        assertEquals(sdk.opens.get(sdk.opens.size() - 1), exactRequest(SECOND));
    }

    @Test
    public void latestSkipsOnlyLeadingOldChangesAndThenResumesNormally() {
        var sdk = new FakeSdk();
        var since = new StartingPositionVerifier.CreatedSince(NOW);
        sdk.pages.add(page("more", record(FIRST, NOW.minusSeconds(9))));
        // Once one change is new enough, a later one with an older or missing time is still delivered.
        sdk.pages.add(page("more", record(FIRST, NOW.minusSeconds(1)), record(SECOND, NOW), record(THIRD, NOW.minusSeconds(5))));
        var reader = reader(sdk);
        assertTrue(reader.pollFresh(since).isEmpty());
        var batch = reader.pollFresh(since);
        assertEquals(batch.size(), 3);
        assertEquals(sdk.opens, List.of(horizonRequest()));
        assertEquals(Durable.commit(batch, null).checkpoint().position(), new Sequence(THIRD));
        // Without a creation time, a change is delivered rather than skipped.
        sdk.pages.add(page("more", record(FIRST)));
        assertEquals(reader(sdk).pollFresh(since).size(), 2);
        // A closed shard with only old changes finishes without output.
        sdk.pages.add(page(null, record(FIRST, NOW.minusSeconds(9))));
        var end = Durable.commit(reader(sdk).pollFresh(since), null);
        assertEquals(end.checkpoint().kind(), Kind.SHARD_END);
    }

    @Test
    public void witnessRecordsTheNewestIncludedChangeAndNeverMovesBack() {
        var sdk = new FakeSdk();
        var bound = NOW.minus(Duration.ofHours(1));
        sdk.pages.add(page("next", record(FIRST, bound.minusSeconds(5)), record(SECOND, bound.plusSeconds(5))));
        assertEquals(unreadSince(reader(sdk).pollFresh()), bound.plusSeconds(5));
        // Older or missing creation times, and an empty end, keep the bound that admitted the read.
        sdk.pages.add(page("next", record(FIRST, bound.minusSeconds(5)), record(SECOND)));
        assertEquals(unreadSince(reader(sdk).pollFresh()), bound);
        sdk.pages.add(page(null));
        assertEquals(unreadSince(reader(sdk).pollFresh(Horizon.INSTANCE)), bound);
        // Only the included prefix counts: the rest is still unread.
        var limits = new Limits(2, SdkFixedSlotReader.DEFAULT_LIMITS.maxPayloadBytes(), Duration.ofSeconds(30).toNanos());
        sdk.pages.add(page("next", record(FIRST, bound.plusSeconds(1)), record(SECOND, bound.plusSeconds(9))));
        assertEquals(unreadSince(reader(sdk, limits).pollFresh()), bound.plusSeconds(1));
    }

    @Test
    public void recordsReadAfterTheEvidenceExpiredAreDiscarded() {
        var sdk = new FakeSdk();
        sdk.pages.add(page("next", record(FIRST)));
        var cut = new Cut(SHARD, "fresh", new Baseline(FIRST));
        // The process sleeps between the check and the read.
        var instants = new ArrayDeque<>(List.of(NOW, NOW.plus(Duration.ofHours(20))));
        var clock = org.mockito.Mockito.mock(Clock.class);
        org.mockito.Mockito.when(clock.instant()).thenAnswer(call -> instants.remove());
        var task = SyntheticLifecycleTest.sdkTask(reader(sdk).sdk(), clock, () -> SyntheticLifecycleTest.exactCut(cut,
                new Reads(NonValue.ABSENT, NonValue.ABSENT), freshEvidence(NOW, cut)));
        var failure = expectThrows(ConnectException.class, task::poll);
        assertTrue(failure.getMessage().contains("expired during the read"), failure.getMessage());
    }

    private static Instant unreadSince(List<SourceRecord> batch) {
        return CheckpointWireCodec.decodeWitness((byte[]) batch.get(batch.size() - 1).value(),
                new CheckpointWireCodec.Shard(ARN, SHARD.shardId())).unreadSince();
    }

    private static Record record(String sequence, Instant created) {
        var record = record(sequence);
        return record.toBuilder().dynamodb(record.dynamodb().toBuilder().approximateCreationDateTime(created).build()).build();
    }

    @Test
    public void closedShardWithNoRecordsFinishesOnlyFromTheHorizon() {
        var sdk = new FakeSdk();
        sdk.pages.add(page(null));
        var reader = reader(sdk);
        var batch = reader.pollFresh(Horizon.INSTANCE);
        assertEquals(batch.size(), 1);
        var end = Durable.commit(batch, null);
        assertEquals(end.checkpoint().kind(), Kind.SHARD_END);
        assertEquals(end.checkpoint().position(), EmptyPrefix.INSTANCE);
        assertTrue(reader.poll(end).isEmpty());
        assertTrue(reader(sdk).poll(end).isEmpty());
        assertEquals(sdk.reads.size(), 1);

        sdk.pages.add(page(null));
        expectThrows(ConnectException.class, () -> reader(sdk).pollFresh());
    }

    @Test
    public void emittedBatchIsHeldUntilItsExactCheckpointIsTheHead() {
        var sdk = new FakeSdk();
        sdk.pages.add(page("must-not-use", record(SECOND)));
        var reader = reader(sdk);
        var head = seed(FIRST);
        var batch = reader.poll(head);
        assertTrue(reader.poll(head).isEmpty(), "an unchanged head must not duplicate the batch");
        assertEquals(sdk.reads.size(), 1);
        expectThrows(ConnectException.class, () -> reader.poll(seed(SECOND)));
        sdk.pages.add(page("next"));
        assertTrue(reader.poll(Durable.commit(batch, head.checkpoint())).isEmpty());
        assertEquals(sdk.opens, List.of(exactRequest(FIRST), exactRequest(SECOND)));
    }

    @Test
    public void batchThatNeverBecomesDurableFailsTheTask() {
        var sdk = new FakeSdk();
        sdk.pages.add(page("next", record(SECOND)));
        var reader = reader(sdk);
        reader.poll(seed(FIRST));
        reader.timer.now += SdkFixedSlotReader.COMMIT_VISIBILITY_NANOS + 1;
        var error = expectThrows(ConnectException.class, () -> reader.poll(seed(FIRST)));
        assertTrue(error.getMessage().contains("durable head"), error.getMessage());
    }

    @Test
    public void truncatedFinalPageIsProgressAndTheRestIsReadAgain() {
        var sdk = new FakeSdk();
        sdk.pages.add(page(null, record(SECOND), record(THIRD)));
        sdk.pages.add(page(null, record(THIRD)));
        var limits = new Limits(1001, SdkFixedSlotReader.WITNESS_RESERVE_BYTES + 700, Duration.ofSeconds(30).toNanos());
        var reader = reader(sdk, limits);
        var head = seed(FIRST);
        var first = Durable.commit(reader.poll(head), head.checkpoint());
        assertEquals(first.checkpoint().kind(), Kind.PROGRESS);
        assertEquals(first.checkpoint().position(), new Sequence(SECOND));
        var last = Durable.commit(reader.poll(first), first.checkpoint());
        assertEquals(last.checkpoint().kind(), Kind.SHARD_END);
        assertEquals(last.checkpoint().position(), new Sequence(THIRD));
    }

    @Test
    public void oversizedSingleRecordFailsInsteadOfBeingSkipped() {
        var sdk = new FakeSdk();
        var limits = new Limits(1001, SdkFixedSlotReader.WITNESS_RESERVE_BYTES + 1, Duration.ofSeconds(30).toNanos());
        sdk.pages.add(page("next", record(SECOND).toBuilder().eventID("x".repeat(60_000)).build()));
        expectThrows(ConnectException.class, () -> reader(sdk, limits).poll(seed(FIRST)));
    }

    @Test
    public void transientFailuresBackOffWithoutChangingPositionThenFail() {
        var failures = List.<RuntimeException>of(ThrottlingException.builder().statusCode(400).build(),
                LimitExceededException.builder().statusCode(400).build(),
                InternalServerErrorException.builder().statusCode(500).build(),
                SdkClientException.create("connection", new java.io.IOException("reset")),
                ApiCallTimeoutException.create(1));
        for (var failure : failures) {
            var sdk = new FakeSdk();
            sdk.pages.add(failure);
            sdk.pages.add(page("next", record(SECOND)));
            var reader = reader(sdk);
            assertTrue(reader.poll(seed(FIRST)).isEmpty());
            assertTrue(reader.timer.slept > 0, "a failed read must not spin");
            assertEquals(reader.poll(seed(FIRST)).size(), 2);
            assertEquals(sdk.opens, List.of(exactRequest(FIRST), exactRequest(FIRST)));
        }
        var sdk = new FakeSdk();
        var reader = reader(sdk);
        // A success in between starts the time again, so two long outages are not added up.
        for (int outage = 0; outage < 2; outage++) {
            long end = reader.timer.now + SdkFixedSlotReader.MAX_OUTAGE_NANOS - TimeUnit.SECONDS.toNanos(10);
            while (reader.timer.now < end) {
                if (sdk.pages.isEmpty()) sdk.pages.add(failures.get(0));
                assertTrue(reader.poll(seed(FIRST)).isEmpty());
            }
            sdk.pages.clear();
            sdk.pages.add(page("next"));
            while (!sdk.pages.isEmpty()) assertTrue(reader.poll(seed(FIRST)).isEmpty());
        }
        long start = reader.timer.now;
        ConnectException exhausted = null;
        while (exhausted == null && reader.timer.now < start + 2 * SdkFixedSlotReader.MAX_OUTAGE_NANOS) {
            if (sdk.pages.isEmpty()) sdk.pages.add(failures.get(0));
            try {
                assertTrue(reader.poll(seed(FIRST)).isEmpty());
            } catch (ConnectException e) {
                exhausted = e;
            }
        }
        assertNotNull(exhausted);
        assertTrue(reader.timer.now >= start + SdkFixedSlotReader.MAX_OUTAGE_NANOS);
        assertEquals(exhausted.getCause(), failures.get(0));
    }

    @Test
    public void nonTransientClientFailureStopsImmediately() {
        var sdk = new FakeSdk();
        sdk.pages.add(SdkClientException.create("Unable to load credentials"));
        expectThrows(ConnectException.class, () -> reader(sdk).poll(seed(FIRST)));
        assertEquals(sdk.reads.size(), 1);
    }

    @Test
    public void idleShardPausesBetweenReads() {
        var sdk = new FakeSdk();
        sdk.pages.add(page("a"));
        sdk.pages.add(page("b"));
        var reader = reader(sdk);
        reader.poll(seed(FIRST));
        reader.poll(seed(FIRST));
        assertTrue(reader.timer.slept >= Duration.ofMillis(900).toNanos());
        assertEquals(sdk.reads, List.of("open-1", "a"));
    }

    @Test
    public void expiredEmptyPageContinuationRenewsOnceAtDurableBoundary() {
        var sdk = new FakeSdk();
        sdk.pages.add(page("empty-continuation"));
        sdk.pages.add(ExpiredIteratorException.builder().statusCode(400).build());
        sdk.pages.add(page("next", record(SECOND)));
        var reader = reader(sdk);
        assertTrue(reader.poll(seed(FIRST)).isEmpty());
        assertEquals(reader.poll(seed(FIRST)).size(), 2);
        assertEquals(sdk.opens, List.of(exactRequest(FIRST), exactRequest(FIRST)));
        assertEquals(sdk.reads, List.of("open-1", "empty-continuation", "open-2"));
    }

    @Test
    public void trimmedHistoryDuringRenewalLatchesReaderWithoutFallback() {
        var sdk = new FakeSdk();
        sdk.pages.add(ExpiredIteratorException.builder().statusCode(400).build());
        sdk.pages.add(TrimmedDataAccessException.builder().statusCode(400).build());
        var reader = reader(sdk);
        expectThrows(ConnectException.class, () -> reader.poll(seed(FIRST)));
        expectThrows(ConnectException.class, () -> reader.poll(seed(SECOND)));
        assertEquals(sdk.opens, List.of(exactRequest(FIRST), exactRequest(FIRST)));
        assertEquals(sdk.reads, List.of("open-1", "open-2"));
    }

    @Test
    public void freshStartRequiresLiveEvidenceAndRequestsExactInclusiveSequence() {
        var sdk = new FakeSdk();
        var reader = reader(sdk).sdk;
        var cut = new Cut(SHARD, "fresh-cut", new Baseline(FIRST));
        var evidence = freshEvidence(NOW, cut);
        var reads = new Reads(NonValue.ABSENT, NonValue.ABSENT);
        expectThrows(ConnectException.class, () -> poll(reader, cut, NOW.plusSeconds(61), reads, evidence));
        assertTrue(sdk.opens.isEmpty());
        sdk.pages.add(page("empty-start"));
        sdk.pages.add(page("after-data", record(FIRST)));
        assertTrue(poll(reader, cut, NOW, reads, evidence).isEmpty());
        expectThrows(ConnectException.class, () -> poll(reader, cut, NOW.plusSeconds(60), reads, evidence));
        assertEquals(sdk.reads, List.of("open-1"), "expired evidence cannot use a cached iterator");
        var first = poll(reader, cut, NOW, reads, evidence).get(0);
        assertEquals(first.sourceOffset(), offset(SHARD, FIRST, "progress-" + FIRST));
        assertEquals(sdk.opens, List.of(exactRequest(FIRST).toBuilder()
                .shardIteratorType(ShardIteratorType.AT_SEQUENCE_NUMBER).build()));
        assertEquals(sdk.reads, List.of("open-1", "empty-start"));
    }

    @Test
    public void successfulReadSkippingExactBaselineStillFailsClosed() {
        var sdk = new FakeSdk();
        var reader = reader(sdk);
        sdk.pages.add(page("next", record(SECOND)));
        expectThrows(ConnectException.class, reader::pollFresh);
        expectThrows(ConnectException.class, () -> reader.poll(seed(SECOND)));
        assertEquals(sdk.opens.size(), 1);
    }

    @Test
    public void missingRecordsFieldIsNotAnEmptyPage() {
        var sdk = new FakeSdk();
        sdk.pages.add(GetRecordsResponse.builder().nextShardIterator("must-not-use").build());
        sdk.pages.add(page("next"));
        var reader = reader(sdk);
        expectThrows(ConnectException.class, () -> reader.poll(seed(FIRST)));
        assertTrue(reader.poll(seed(FIRST)).isEmpty());
        assertEquals(sdk.reads, List.of("open-1", "open-2"));
    }

    static Map<String, String> offset(Shard shard, String sequence, String batchId) {
        return Map.of("checkpoint", Base64.getUrlEncoder().withoutPadding().encodeToString(
                CheckpointWireCodec.encodeCheckpoint(new CheckpointWireCodec.Checkpoint(1,
                        new CheckpointWireCodec.Shard(shard.streamIncarnation(), shard.shardId()),
                        new CheckpointWireCodec.Sequence(sequence), batchId, 1, CheckpointWireCodec.Kind.PROGRESS))));
    }

    /** Only what Kafka would hold for this shard after a commit, plus the independent head attestation. */
    private record Durable(Checkpoint checkpoint, Checkpoint predecessor, Map<String, ?> offset, byte[] witness) {
        static Durable commit(List<SourceRecord> batch, Checkpoint predecessor) {
            var marker = batch.get(batch.size() - 1);
            assertEquals(marker.topic(), "witness");
            var shard = new CheckpointWireCodec.Shard(ARN, SHARD.shardId());
            var wire = CheckpointWireCodec.decodeWitness((byte[]) marker.value(), shard);
            var position = wire.checkpoint().position() instanceof CheckpointWireCodec.Sequence sequence
                    ? new Sequence(sequence.exact()) : EmptyPrefix.INSTANCE;
            var checkpoint = new Checkpoint(1, SHARD, position, wire.checkpoint().batchId(),
                    wire.checkpoint().assignmentGeneration(), Kind.valueOf(wire.checkpoint().kind().name()));
            return new Durable(checkpoint, predecessor, throughConnect(marker.sourceOffset()), (byte[]) marker.value());
        }

        @SuppressWarnings("unchecked")
        private static Map<String, ?> throughConnect(Map<String, ?> offset) {
            try (var converter = new JsonConverter()) {
                converter.configure(Map.of("schemas.enable", "false"), false);
                return (Map<String, ?>) converter.toConnectData("offsets",
                        converter.fromConnectData("offsets", null, offset)).value();
            }
        }
    }

    private static Durable seed(String sequence) {
        var wire = new CheckpointWireCodec.Checkpoint(1, new CheckpointWireCodec.Shard(ARN, SHARD.shardId()),
                new CheckpointWireCodec.Sequence(sequence), "batch-" + sequence, 1, CheckpointWireCodec.Kind.PROGRESS);
        return new Durable(new Checkpoint(1, SHARD, new Sequence(sequence), "batch-" + sequence, 1, Kind.PROGRESS), null,
                offset(SHARD, sequence, "batch-" + sequence), CheckpointWireCodec.encodeWitness(
                        new CheckpointWireCodec.Witness(wire, CheckpointWireCodec.Initial.INSTANCE)));
    }

    private static final class FakeTimer implements SdkFixedSlotReader.Timer {
        long now;
        long slept;
        @Override public long nanoTime() { return now; }
        @Override public void sleep(long nanos) { now += nanos; slept += nanos; }
    }

    private record Harness(SdkFixedSlotReader sdk, FakeTimer timer) {
        List<SourceRecord> pollFresh() {
            return pollFresh(new Baseline(FIRST));
        }

        List<SourceRecord> pollFresh(StartingPositionVerifier.StartPosition start) {
            var cut = new Cut(SHARD, "fresh", start);
            return SdkFixedSlotReaderTest.poll(sdk, cut, NOW, new Reads(NonValue.ABSENT, NonValue.ABSENT),
                    freshEvidence(NOW, cut));
        }

        List<SourceRecord> poll(Durable head) {
            // A new observation gets a new cut ID; it must not lose or repeat the reader's progress.
            var cut = new Cut(SHARD, "cut-" + timer.now, new StartingPositionVerifier.Recovery(head.checkpoint()));
            var authority = new Authority(new Attestation(new Preconditions(true, true, true, true),
                    new Head(new Witness(head.checkpoint(), head.predecessor())), NoAttempt.INSTANCE), Set.of(), Map.of());
            return SdkFixedSlotReaderTest.poll(sdk, cut, NOW, new Reads(CheckpointRecoveryAdapter.offsetRead(head.offset()),
                    CheckpointRecoveryAdapter.present(head.witness())), new BoundEvidence(cut, retention(NOW), authority));
        }
    }

    private static Harness reader(FakeSdk sdk) {
        return reader(sdk, SdkFixedSlotReader.DEFAULT_LIMITS);
    }

    private static Harness reader(FakeSdk sdk, Limits limits) {
        var timer = new FakeTimer();
        return new Harness(new SdkFixedSlotReader(sdk, "changes", "witness", limits, timer), timer);
    }

    private static void assertSameRecords(List<SourceRecord> actual, List<SourceRecord> expected) {
        assertEquals(actual.size(), expected.size());
        for (int i = 0; i < actual.size(); i++) {
            assertEquals(actual.get(i).topic(), expected.get(i).topic());
            assertEquals(actual.get(i).sourceOffset(), expected.get(i).sourceOffset());
            assertEquals((byte[]) actual.get(i).key(), (byte[]) expected.get(i).key());
            assertEquals((byte[]) actual.get(i).value(), (byte[]) expected.get(i).value());
        }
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

    private static List<SourceRecord> poll(SdkFixedSlotReader reader, Cut cut, Instant now, Reads reads,
            BoundEvidence evidence) {
        return SyntheticLifecycleTest.sdkTask(reader, Clock.fixed(now, ZoneOffset.UTC),
                () -> SyntheticLifecycleTest.exactCut(cut, reads, evidence)).poll();
    }

    private static GetShardIteratorRequest exactRequest(String sequence) {
        return GetShardIteratorRequest.builder().streamArn(ARN).shardId(SHARD.shardId())
                .shardIteratorType(ShardIteratorType.AFTER_SEQUENCE_NUMBER).sequenceNumber(sequence).build();
    }

    private static GetShardIteratorRequest horizonRequest() {
        return GetShardIteratorRequest.builder().streamArn(ARN).shardId(SHARD.shardId())
                .shardIteratorType(ShardIteratorType.TRIM_HORIZON).build();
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