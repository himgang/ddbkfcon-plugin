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

import io.github.himgang.ddbkfcon.ConnectSourceRecordFactory;
import io.github.himgang.ddbkfcon.EventJson;
import io.github.himgang.ddbkfcon.connector.StartingPositionVerifier.Baseline;
import io.github.himgang.ddbkfcon.connector.StartingPositionVerifier.CreatedSince;
import io.github.himgang.ddbkfcon.connector.StartingPositionVerifier.Cut;
import io.github.himgang.ddbkfcon.connector.StartingPositionVerifier.Horizon;
import io.github.himgang.ddbkfcon.connector.StartingPositionVerifier.Recovery;
import io.github.himgang.ddbkfcon.connector.StartingPositionVerifier.StartPosition;
import io.github.himgang.ddbkfcon.connector.StreamsFailureClassifier.Operation;
import io.github.himgang.ddbkfcon.connector.StreamsFailureClassifier.Signal;
import io.github.himgang.ddbkfcon.coordination.CheckpointBatchBuilder;
import io.github.himgang.ddbkfcon.coordination.CheckpointBatchBuilder.Limits;
import io.github.himgang.ddbkfcon.coordination.CheckpointBatchBuilder.Output;
import io.github.himgang.ddbkfcon.coordination.CheckpointReconciler.Checkpoint;
import io.github.himgang.ddbkfcon.coordination.CheckpointReconciler.EmptyPrefix;
import io.github.himgang.ddbkfcon.coordination.CheckpointReconciler.Kind;
import io.github.himgang.ddbkfcon.coordination.CheckpointReconciler.Position;
import io.github.himgang.ddbkfcon.coordination.CheckpointReconciler.Sequence;
import io.github.himgang.ddbkfcon.coordination.CheckpointReconciler.Shard;
import io.github.himgang.ddbkfcon.coordination.CheckpointRecoveryAdapter;
import io.github.himgang.ddbkfcon.coordination.CheckpointWireCodec;
import io.github.himgang.ddbkfcon.coordination.LedgerDeployment;
import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.source.SourceRecord;
import software.amazon.awssdk.core.exception.ApiCallAttemptTimeoutException;
import software.amazon.awssdk.core.exception.ApiCallTimeoutException;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.services.dynamodb.model.DynamoDbException;
import software.amazon.awssdk.services.dynamodb.model.GetRecordsRequest;
import software.amazon.awssdk.services.dynamodb.model.GetShardIteratorRequest;
import software.amazon.awssdk.services.dynamodb.model.GetShardIteratorResponse;
import software.amazon.awssdk.services.dynamodb.streams.DynamoDbStreamsClient;

/** Injected transport for a validated fixed-slot runtime. The caller supplies the client and owns
 * its lifetime. Neither SDK success nor this reader establishes continuity or durable progress.
 *
 * <p>Each poll returns at most one shard's checkpoint batch: its data, then the witness, all carrying the
 * same checkpoint offset. The shard is not read again by this instance until the admitted position is
 * exactly the emitted checkpoint. Use one instance per task incarnation; a replacement replays from the
 * last durable head.
 *
 * <p>With {@code ownOffsets}, for at-least-once delivery, each record carries its own offset instead, and the
 * caller moves the position on itself as soon as a batch is returned. */
final class SdkFixedSlotReader {
    static final Limits DEFAULT_LIMITS = new Limits(1001, LedgerDeployment.MAX_MESSAGE_BYTES, TimeUnit.SECONDS.toNanos(30));
    /** As long as the coordinator, so that one outage does not stop the tasks and leave the connector running. */
    static final long MAX_OUTAGE_NANOS = LedgerCoordinator.MAX_OUTAGE.toNanos();
    static final long COMMIT_VISIBILITY_NANOS = TimeUnit.SECONDS.toNanos(60);
    private static final long IDLE_NANOS = TimeUnit.MILLISECONDS.toNanos(500);
    private static final long PENDING_NANOS = TimeUnit.MILLISECONDS.toNanos(50);
    private static final long FIRST_BACKOFF_NANOS = TimeUnit.MILLISECONDS.toNanos(200);
    private static final long MAX_BACKOFF_NANOS = TimeUnit.SECONDS.toNanos(5);
    private static final long MAX_SLEEP_NANOS = TimeUnit.SECONDS.toNanos(1);
    /** Covers the largest witness and its key, so a full data page still leaves room for both. */
    static final int WITNESS_RESERVE_BYTES = 48 << 10;

    interface Timer {
        long nanoTime();
        void sleep(long nanos) throws InterruptedException;
    }

    private static final Timer SYSTEM = new Timer() {
        @Override public long nanoTime() { return System.nanoTime(); }
        @Override public void sleep(long nanos) throws InterruptedException { TimeUnit.NANOSECONDS.sleep(nanos); }
    };

    /** Volatile progress from one admitted position. */
    private static final class ShardState {
        private final StartPosition position;
        private String continuation;
        private Checkpoint emitted;
        private long emittedAt;
        private long due;
        private int failures;
        private long failingSince;

        private ShardState(StartPosition position, long now) {
            this.position = position;
            this.due = now;
        }
    }

    /** A read that changed nothing and may be repeated from the same position. */
    private static final class TransientFailure extends RuntimeException {
        private TransientFailure(Throwable cause) { super(cause); }
    }

    private final DynamoDbStreamsClient client;
    private final String topic;
    private final String witnessTopic;
    private final Limits limits;
    private final Timer timer;
    private final boolean ownOffsets;
    private final ConnectSourceRecordFactory factory = new ConnectSourceRecordFactory();
    private final Map<Shard, ShardState> states = new HashMap<>();
    private int nextCut;
    private ConnectException unsafeHistory;

    SdkFixedSlotReader(DynamoDbStreamsClient client, String topic, String witnessTopic) {
        this(client, topic, witnessTopic, false);
    }

    SdkFixedSlotReader(DynamoDbStreamsClient client, String topic, String witnessTopic, boolean ownOffsets) {
        this(client, topic, witnessTopic, DEFAULT_LIMITS, SYSTEM, ownOffsets);
    }

    SdkFixedSlotReader(DynamoDbStreamsClient client, String topic, String witnessTopic, Limits limits, Timer timer) {
        this(client, topic, witnessTopic, limits, timer, false);
    }

    SdkFixedSlotReader(DynamoDbStreamsClient client, String topic, String witnessTopic, Limits limits, Timer timer,
                       boolean ownOffsets) {
        this.ownOffsets = ownOffsets;
        this.client = Objects.requireNonNull(client);
        this.topic = Objects.requireNonNull(topic);
        this.witnessTopic = Objects.requireNonNull(witnessTopic);
        this.limits = Objects.requireNonNull(limits);
        this.timer = Objects.requireNonNull(timer);
        if (limits.maxRecords() < 2 || limits.maxPayloadBytes() <= WITNESS_RESERVE_BYTES) {
            throw new IllegalArgumentException("limits must leave room for data and its witness");
        }
    }

    synchronized List<SourceRecord> pollExact(SyntheticFixedSlotRuntime.AdmittedCuts admitted) {
        if (unsafeHistory != null) throw unsafeHistory;
        var cuts = admitted.cuts();
        var requests = new ArrayList<GetShardIteratorRequest>(cuts.size());
        var shards = new HashSet<Shard>();
        for (var cut : cuts) {
            if (!shards.add(cut.shard())) {
                throw new ConnectException("Expected one admitted exact position per shard");
            }
            requests.add(requestFor(cut));
        }
        long wait = cuts.isEmpty() ? IDLE_NANOS : MAX_SLEEP_NANOS;
        // Rotate the first shard so one busy shard cannot starve the rest of its slot.
        int first = cuts.isEmpty() ? 0 : nextCut % cuts.size();
        for (int i = 0; i < cuts.size(); i++) {
            int index = (first + i) % cuts.size();
            var cut = cuts.get(index);
            var state = stateFor(cut);
            if (state.emitted == null && timer.nanoTime() - state.due >= 0) {
                var batch = read(cut, requests.get(index), admitted.generation(),
                        admitted.unreadSince(cut.shard()), state);
                if (!batch.isEmpty()) {
                    nextCut = index + 1;
                    return batch;
                }
            }
            wait = Math.min(wait, state.emitted != null ? PENDING_NANOS : state.due - timer.nanoTime());
        }
        pause(wait);
        return List.of();
    }

    private ShardState stateFor(Cut cut) {
        long now = timer.nanoTime();
        var state = states.get(cut.shard());
        if (state == null || !state.position.equals(cut.position())) {
            if (state != null && state.emitted != null && !(cut.position() instanceof Recovery recovery
                    && recovery.checkpoint().equals(state.emitted))) {
                throw new ConnectException("Admitted head is not the checkpoint this task emitted for " + cut.shard());
            }
            state = new ShardState(cut.position(), now);
            states.put(cut.shard(), state);
        }
        // An unchanged head means the emitted batch is not yet visible, not that it may be sent again.
        if (state.emitted != null && now - state.emittedAt > COMMIT_VISIBILITY_NANOS) {
            throw new ConnectException("Emitted checkpoint did not become the durable head for " + cut.shard());
        }
        return state;
    }

    private List<SourceRecord> read(Cut cut, GetShardIteratorRequest request, long generation, Instant unreadSince,
            ShardState state) {
        StreamsPageDecoder.RecordsPage page;
        try {
            page = readWithRenewal(request, state.continuation);
        } catch (TransientFailure failure) {
            long now = timer.nanoTime();
            if (state.failures++ == 0) state.failingSince = now;
            if (now - state.failingSince >= MAX_OUTAGE_NANOS) {
                throw new ConnectException("Streams reads kept failing for " + cut.shard(), failure.getCause());
            }
            state.due = now + Math.min(MAX_BACKOFF_NANOS, FIRST_BACKOFF_NANOS << Math.min(state.failures - 1, 10));
            return List.of();
        }
        state.failures = 0;
        if (!page.recordsPresent()) throw new ConnectException("Streams response omitted records");
        if (cut.position() instanceof Baseline baseline) {
            if (page.records().isEmpty()) {
                if (page.nextIterator() == null) throw missingHistory(null);
            } else {
                var data = page.records().get(0).dynamodb();
                if (data == null || !baseline.inclusiveSequence().equals(data.sequenceNumber())) {
                    throw missingHistory(null);
                }
            }
        }
        if (cut.position() instanceof CreatedSince since && !page.records().isEmpty()) {
            int old = 0;
            // Only leading changes: once one is new enough, nothing after it is skipped.
            while (old < page.records().size() && createdBefore(page.records().get(old), since.time())) old++;
            page = new StreamsPageDecoder.RecordsPage(page.records().subList(old, page.records().size()),
                    page.nextIterator(), page.recordsPresent());
            if (page.records().isEmpty() && page.nextIterator() != null) {
                state.continuation = page.nextIterator();
                state.due = timer.nanoTime();
                return List.of();
            }
        }
        if (page.records().isEmpty() && page.nextIterator() != null) {
            // Only an empty page can advance a volatile token without skipping provisional data.
            state.continuation = page.nextIterator();
            state.due = timer.nanoTime() + IDLE_NANOS;
            return List.of();
        }
        try {
            return batch(cut, request, generation, unreadSince, page, state);
        } catch (IllegalArgumentException invalid) {
            throw new ConnectException("Cannot assemble a checkpoint batch for " + cut.shard(), invalid);
        }
    }

    private List<SourceRecord> batch(Cut cut, GetShardIteratorRequest request, long generation, Instant unreadSince,
            StreamsPageDecoder.RecordsPage page, ShardState state) {
        long started = System.nanoTime();
        var shard = new CheckpointWireCodec.Shard(cut.shard().streamIncarnation(), cut.shard().shardId());
        var outputs = new ArrayList<Output>(page.records().size());
        var outputsUnreadSince = new ArrayList<Instant>(page.records().size());
        long remaining = limits.maxPayloadBytes() - WITNESS_RESERVE_BYTES;
        for (var record : page.records()) {
            var event = factory.create(topic, request.streamArn(), request.shardId(), record);
            var key = EventJson.encode(event.key());
            var value = EventJson.encode(event.value());
            remaining -= (long) key.length + value.length;
            // The rest of the page is read again after this prefix commits. One oversized record must fail.
            if (!outputs.isEmpty() && (remaining < 0 || outputs.size() + 1 >= limits.maxRecords())) break;
            // Later changes in the shard were written after this one.
            var created = record.dynamodb().approximateCreationDateTime();
            if (created != null && created.isAfter(unreadSince)) unreadSince = created;
            outputsUnreadSince.add(unreadSince);
            outputs.add(new Output(shard, new CheckpointWireCodec.Sequence(record.dynamodb().sequenceNumber()), key, value));
        }
        // A null next iterator is the documented end of a closed shard, but only once its whole page is included.
        boolean exhausted = page.nextIterator() == null && outputs.size() == page.records().size();
        var predecessor = cut.position() instanceof Recovery recovery ? recovery.checkpoint() : null;
        // Only a start at the horizon can end without any record; an exact baseline requires its record.
        Position position = outputs.isEmpty() ? predecessor == null ? EmptyPrefix.INSTANCE : predecessor.position()
                : new Sequence(page.records().get(outputs.size() - 1).dynamodb().sequenceNumber());
        var kind = exhausted ? Kind.SHARD_END : Kind.PROGRESS;
        // Deterministic for a given predecessor and prefix, so an uncommitted attempt replays identically.
        var batchId = (exhausted ? "end-" : "progress-")
                + (position instanceof Sequence sequence ? sequence.exact() : "empty");
        var records = CheckpointBatchBuilder.build(topic, witnessTopic, shard, batchId, generation,
                predecessor == null ? CheckpointWireCodec.Initial.INSTANCE
                        : new CheckpointWireCodec.Linked(CheckpointRecoveryAdapter.toWire(predecessor)),
                exhausted, outputs, unreadSince, limits, started);
        state.emitted = new Checkpoint(CheckpointWireCodec.VERSION, cut.shard(), position, batchId, generation, kind);
        state.emittedAt = timer.nanoTime();
        if (ownOffsets) {
            return CheckpointBatchBuilder.withOwnOffsets(records, outputs, outputsUnreadSince,
                    CheckpointRecoveryAdapter.toWire(state.emitted), unreadSince);
        }
        return records;
    }

    private static boolean createdBefore(software.amazon.awssdk.services.dynamodb.model.Record record, Instant time) {
        var created = record.dynamodb() == null ? null : record.dynamodb().approximateCreationDateTime();
        return created != null && created.isBefore(time);
    }

    private void pause(long nanos) {
        try {
            timer.sleep(Math.min(Math.max(nanos, TimeUnit.MILLISECONDS.toNanos(1)), MAX_SLEEP_NANOS));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static GetShardIteratorRequest requestFor(Cut cut) {
        var shard = cut.shard();
        var partition = new SourcePositionCodec.Partition(shard.streamIncarnation(), shard.shardId());
        if (cut.position() instanceof Baseline baseline) {
            return ShardIteratorRequestFactory.startAtExactSequence(partition, baseline.inclusiveSequence());
        }
        if (cut.position() == Horizon.INSTANCE || cut.position() instanceof CreatedSince) return ShardIteratorRequestFactory.startAtTrimHorizon(partition);
        if (cut.position() instanceof Recovery recovery && recovery.checkpoint().kind() == Kind.PROGRESS
                && recovery.checkpoint().position() instanceof Sequence sequence) {
            return ShardIteratorRequestFactory.resumeAfter(partition, new SourcePositionCodec.Offset(sequence.exact()));
        }
        throw new ConnectException("Expected an exact starting position or progress checkpoint");
    }

    private String open(GetShardIteratorRequest request) {
        final GetShardIteratorResponse result;
        try {
            result = client.getShardIterator(request);
        } catch (DynamoDbException failure) {
            throw rejected(Operation.GET_SHARD_ITERATOR, failure);
        } catch (SdkClientException failure) {
            throw rejected(failure);
        }
        var iterator = result == null ? null : result.shardIterator();
        if (iterator == null || iterator.isBlank()) throw new ConnectException("Streams response omitted iterator");
        return iterator;
    }

    private StreamsPageDecoder.RecordsPage readWithRenewal(GetShardIteratorRequest request, String continuation) {
        var iterator = continuation == null ? open(request) : continuation;
        try {
            return read(iterator);
        } catch (DynamoDbException failure) {
            if (StreamsFailureClassifier.classify(Operation.GET_RECORDS, failure) != Signal.EXPIRED_ITERATOR) {
                throw rejected(Operation.GET_RECORDS, failure);
            }
        }
        // One bounded retry from the original position, never from a record just returned by Streams.
        var renewed = open(request);
        try {
            return read(renewed);
        } catch (DynamoDbException failure) {
            throw rejected(Operation.GET_RECORDS, failure);
        }
    }

    private RuntimeException rejected(Operation operation, DynamoDbException failure) {
        var signal = StreamsFailureClassifier.classify(operation, failure);
        if (signal == Signal.TRIMMED_DATA || signal == Signal.RESOURCE_NOT_FOUND) {
            return missingHistory(failure);
        }
        if (signal == Signal.THROTTLED || signal == Signal.LIMIT_EXCEEDED || failure.isThrottlingException()
                || failure.statusCode() >= 500) {
            return new TransientFailure(failure);
        }
        return new ConnectException("Streams reader rejected " + operation + ": " + signal, failure);
    }

    /** Only connectivity and timeouts repeat; missing credentials or bad client settings fail at once. */
    private static RuntimeException rejected(SdkClientException failure) {
        if (failure instanceof ApiCallTimeoutException || failure instanceof ApiCallAttemptTimeoutException) {
            return new TransientFailure(failure);
        }
        for (Throwable cause = failure.getCause(); cause != null; cause = cause.getCause()) {
            if (cause instanceof IOException) return new TransientFailure(failure);
        }
        return new ConnectException("Streams client failed", failure);
    }

    private ConnectException missingHistory(Throwable cause) {
        states.clear();
        unsafeHistory = new ConnectException("Required Streams history is missing or cannot be verified", cause);
        return unsafeHistory;
    }

    private StreamsPageDecoder.RecordsPage read(String iterator) {
        try {
            return StreamsPageDecoder.records(client.getRecords(GetRecordsRequest.builder().shardIterator(iterator)
                    .limit(Math.min(1000, limits.maxRecords() - 1)).build()));
        } catch (SdkClientException failure) {
            throw rejected(failure);
        }
    }
}
