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

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.source.SourceRecord;
import org.example.ddbkfcon.ConnectSourceRecordFactory;
import org.example.ddbkfcon.connector.StartingPositionVerifier.Baseline;
import org.example.ddbkfcon.connector.StartingPositionVerifier.Cut;
import org.example.ddbkfcon.connector.StartingPositionVerifier.Recovery;
import org.example.ddbkfcon.coordination.CheckpointReconciler.Kind;
import org.example.ddbkfcon.coordination.CheckpointReconciler.Sequence;
import org.example.ddbkfcon.coordination.CheckpointReconciler.Shard;
import org.example.ddbkfcon.connector.StreamsFailureClassifier.Operation;
import org.example.ddbkfcon.connector.StreamsFailureClassifier.Signal;
import software.amazon.awssdk.services.dynamodb.model.DynamoDbException;
import software.amazon.awssdk.services.dynamodb.model.GetRecordsRequest;
import software.amazon.awssdk.services.dynamodb.model.GetShardIteratorRequest;
import software.amazon.awssdk.services.dynamodb.model.GetShardIteratorResponse;
import software.amazon.awssdk.services.dynamodb.streams.DynamoDbStreamsClient;

/** Injected transport for a validated fixed-slot runtime. The caller supplies the client and owns
 * its lifetime. Neither SDK success nor this reader establishes continuity or durable progress. */
final class SdkFixedSlotReader {
    private final DynamoDbStreamsClient client;
    private final String topic;
    private final ConnectSourceRecordFactory factory = new ConnectSourceRecordFactory();
    private Map<Cut, String> emptyPageContinuations = Map.of();
    private ConnectException unsafeHistory;

    SdkFixedSlotReader(DynamoDbStreamsClient client, String topic) {
        this.client = Objects.requireNonNull(client);
        this.topic = Objects.requireNonNull(topic);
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
        var next = new HashMap<Cut, String>();
        var records = new ArrayList<SourceRecord>();
        for (int i = 0; i < requests.size(); i++) {
            var cut = cuts.get(i);
            var request = requests.get(i);
            var iterator = emptyPageContinuations.get(cut);
            var page = readWithRenewal(request, iterator);
            if (!page.recordsPresent()) throw new ConnectException("Streams response omitted records");
            if (cut.position() instanceof Baseline baseline) {
                if (page.records().isEmpty()) {
                    if (page.nextIterator() == null) throw missingHistory(null);
                } else {
                    var first = page.records().getFirst().dynamodb();
                    if (first == null || !baseline.inclusiveSequence().equals(first.sequenceNumber())) {
                        throw missingHistory(null);
                    }
                }
            }
            for (var record : page.records()) {
                records.add(factory.create(topic, request.streamArn(), request.shardId(), record));
            }
            // Only an empty page can advance a volatile token without skipping provisional data.
            // A missing next token never proves durable completion.
            if (page.records().isEmpty() && page.nextIterator() != null) {
                next.put(cut, page.nextIterator());
            }
        }
        emptyPageContinuations = Map.copyOf(next);
        return List.copyOf(records);
    }

    private static GetShardIteratorRequest requestFor(Cut cut) {
        var shard = cut.shard();
        var partition = new SourcePositionCodec.Partition(shard.streamIncarnation(), shard.shardId());
        if (cut.position() instanceof Baseline baseline) {
            return ShardIteratorRequestFactory.startAtExactSequence(partition, baseline.inclusiveSequence());
        }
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

    private ConnectException rejected(Operation operation, DynamoDbException failure) {
        var signal = StreamsFailureClassifier.classify(operation, failure);
        if (signal == Signal.TRIMMED_DATA || signal == Signal.RESOURCE_NOT_FOUND) {
            return missingHistory(failure);
        }
        return new ConnectException("Streams reader rejected " + operation + ": " + signal, failure);
    }

    private ConnectException missingHistory(Throwable cause) {
        emptyPageContinuations = Map.of();
        unsafeHistory = new ConnectException("Required Streams history is missing or cannot be verified", cause);
        return unsafeHistory;
    }

    private StreamsPageDecoder.RecordsPage read(String iterator) {
        return StreamsPageDecoder.records(client.getRecords(GetRecordsRequest.builder().shardIterator(iterator).build()));
    }
}