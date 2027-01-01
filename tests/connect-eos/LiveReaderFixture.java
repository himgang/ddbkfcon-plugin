package io.github.himgang.ddbkfcon.connector;

import io.github.himgang.ddbkfcon.connector.StartingPositionVerifier.*;
import io.github.himgang.ddbkfcon.coordination.CheckpointReconciler;
import io.github.himgang.ddbkfcon.coordination.CheckpointRecoveryAdapter;
import io.github.himgang.ddbkfcon.coordination.FixedSlotOwnershipValidator.*;
import io.github.himgang.ddbkfcon.coordination.SealedAlphaProfileValidator;
import io.github.himgang.ddbkfcon.coordination.SealedAlphaProfileValidator.*;
import io.github.himgang.ddbkfcon.coordination.StoredCheckpointReader;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.connect.connector.Task;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.source.ConnectorTransactionBoundaries;
import org.apache.kafka.connect.source.ExactlyOnceSupport;
import org.apache.kafka.connect.source.SourceConnector;
import org.apache.kafka.connect.source.SourceRecord;
import org.apache.kafka.connect.source.SourceTask;
import software.amazon.awssdk.services.dynamodb.model.*;
import software.amazon.awssdk.services.dynamodb.model.Record;
import software.amazon.awssdk.services.dynamodb.streams.DynamoDbStreamsClient;

/** Test-only plugin running the production SDK reader in a live worker with an in-memory Streams client.
 *
 * <p>Real: the reader, batches, worker transactions, Connect's stored offset and the committed witnesses.
 * Synthetic: source data, worker pins, ownership, freshness, retention, and the head attestation, which is
 * built from the same observations it approves and is therefore no evidence for a production authority. */
public final class LiveReaderFixture extends SourceConnector {
    private static final String STREAM =
            "arn:aws:dynamodb:us-east-1:000000000000:table/synthetic/stream/2026-01-01T00:00:00.000";
    private static final List<String> SHARDS = List.of("shardId-00000000000000000001-0000000a",
            "shardId-00000000000000000002-0000000b");
    private static final String TOPIC = "live-reader-output";
    private static final String WITNESS = "live-reader-witness";
    private static final int RECORDS = 5;
    private static final int PAGE = 2;
    private static final Map<String, String> CONNECTOR = Map.of(
            "name", "live-reader", "connector.class", DdbSourceConnector.class.getName(), "tasks.max", "2",
            "transforms", "", "errors.tolerance", "none", "exactly.once.support", "required",
            "transaction.boundary", "poll", "stream.arn", STREAM, "topic", TOPIC, "witness.topic", WITNESS);
    private static final Map<String, String> SYNTHETIC_WORKER = Map.of(
            "bootstrap.servers", "127.0.0.1:1", "group.id", "synthetic-group",
            "config.storage.topic", "synthetic-config", "offset.storage.topic", "synthetic-offset",
            "status.storage.topic", "synthetic-status", "key.converter", "synthetic-key",
            "value.converter", "synthetic-value", "header.converter", "synthetic-header",
            "config.providers", "", "exactly.once.source.support", "enabled");
    private final FixedSlotConnector delegate = new FixedSlotConnector(LiveReaderFixture::evidence);

    private static String env(String name) { return System.getenv("DDBKFCON_LIVE_" + name); }

    /** Present only in the pre-commit case, where the outer task holds each transaction open. */
    private static Path commitGate() {
        return env("COMMIT_GATE") == null ? null : Path.of(env("COMMIT_GATE"));
    }

    /** The delegate keeps its sealed profile; only the outer plugin differs. */
    private static Map<String, String> inner(Map<String, String> properties) {
        var config = new HashMap<>(properties);
        config.remove("task.class");
        if (!LiveReaderFixture.class.getName().equals(config.replace("connector.class", DdbSourceConnector.class.getName()))
                || !(commitGate() == null ? "poll" : "connector").equals(config.replace("transaction.boundary", "poll"))) {
            throw new ConnectException("Unexpected live reader fixture config");
        }
        return config;
    }

    @Override public void start(Map<String, String> properties) { delegate.start(inner(properties)); }
    @Override public Class<? extends Task> taskClass() { return FixtureTask.class; }
    @Override public List<Map<String, String>> taskConfigs(int maxTasks) {
        return delegate.taskConfigs(maxTasks).stream().map(config -> {
            var published = new HashMap<>(config);
            published.put("connector.class", getClass().getName());
            published.put("transaction.boundary", commitGate() == null ? "poll" : "connector");
            return Map.copyOf(published);
        }).toList();
    }
    @Override public void stop() { delegate.stop(); }
    @Override public ConfigDef config() { return new ConfigDef(); }
    @Override public String version() { return new DdbSourceConnector().version(); }
    // Asks the injected production connector, so this also covers its own exactly-once declaration.
    @Override public ExactlyOnceSupport exactlyOnceSupport(Map<String, String> properties) {
        return delegate.exactlyOnceSupport(properties);
    }
    @Override public ConnectorTransactionBoundaries canDefineTransactionBoundaries(Map<String, String> properties) {
        return ConnectorTransactionBoundaries.SUPPORTED;
    }

    private static Manifest manifest() {
        return new Manifest(new Deployment("synthetic-group", "live-reader", "synthetic-offset", STREAM), 1,
                List.of(new Slot("0", 1, List.of(SHARDS.get(0))), new Slot("1", 1, List.of(SHARDS.get(1)))));
    }

    private static FixedSlotAlphaBoundary.Evidence evidence() {
        var digests = Map.of("synthetic-artifact", "0".repeat(64));
        var worker = FixedSlotAlphaBoundary.properties(SYNTHETIC_WORKER);
        var seal = SealedAlphaProfileValidator.seal(new Pins("synthetic-profile", "synthetic-cluster", STREAM,
                2, TOPIC, WITNESS, digests), worker, FixedSlotAlphaBoundary.properties(CONNECTOR));
        return new FixedSlotAlphaBoundary.Evidence(seal,
                new FixedSlotAlphaBoundary.WorkerLaunch(worker, worker, "3.9.1", "synthetic-cluster", digests),
                new VerifiedFresh(seal), manifest(), new PublishedHead(manifest()), Set.copyOf(SHARDS));
    }

    private static String sequence(int slot, int index) {
        return (slot + 1) + "%020d".formatted(index);
    }

    public static final class FixtureTask extends SourceTask {
        private FixedSlotTask delegate;
        private StoredEvidence stored;
        private boolean commitPending;

        @Override public void start(Map<String, String> properties) {
            var config = inner(properties);
            // Fixture routing label only; the runner checks it against the REST task index.
            int slot = Integer.parseInt(config.get("alpha.slot"));
            stored = new StoredEvidence(slot);
            var client = new InMemoryStreams(slot, UUID.randomUUID().toString());
            delegate = new FixedSlotTask(SyntheticFixedSlotRuntime.withSdk(slot, LiveReaderFixture::evidence, stored,
                    Clock.systemUTC(), new SdkFixedSlotReader(client, TOPIC, WITNESS)));
            delegate.start(config);
        }

        @Override public List<SourceRecord> poll() throws InterruptedException {
            if (commitPending) {
                if (Files.exists(commitGate())) {
                    context.transactionContext().commitTransaction();
                    commitPending = false;
                }
                Thread.sleep(100);
                return List.of();
            }
            var records = delegate.poll();
            commitPending = commitGate() != null && !records.isEmpty();
            return records;
        }

        @Override public void stop() {
            if (delegate != null) delegate.stop();
            if (stored != null) stored.reader.close();
        }
        @Override public String version() { return new DdbSourceConnector().version(); }

        /** Rebuilds the exact read cut from Kafka on every poll; keeps nothing the task itself emitted. */
        private final class StoredEvidence implements SyntheticFixedSlotRuntime.ExactEvidence {
            private final int slot;
            private final CheckpointReconciler.Shard shard;
            private final StoredCheckpointReader reader;

            StoredEvidence(int slot) {
                this.slot = slot;
                shard = new CheckpointReconciler.Shard(STREAM, SHARDS.get(slot));
                reader = StoredCheckpointReader.open(Map.of("bootstrap.servers", env("BOOTSTRAP")), WITNESS,
                        Set.of(shard), context.offsetStorageReader());
            }

            @Override public SyntheticFixedSlotRuntime.ExactReadCut current() {
                var reads = reader.observe(Duration.ofSeconds(30)).get(shard).reads();
                CheckpointReconciler.Anchor anchor;
                StartPosition position;
                if (reads.witness() == CheckpointRecoveryAdapter.NonValue.ABSENT) {
                    // Freshness is a fixture assertion, not something this observation establishes.
                    anchor = new CheckpointReconciler.Fresh(shard);
                    // One slot covers each kind of start.
                    position = slot == 0 ? new Baseline(sequence(slot, 1)) : StartingPositionVerifier.Horizon.INSTANCE;
                } else {
                    var decoded = CheckpointRecoveryAdapter.witness(reads.witness(), shard);
                    if (decoded == null) throw new ConnectException("No usable committed witness: " + reads);
                    anchor = new CheckpointReconciler.Head(decoded);
                    position = new Recovery(decoded.checkpoint());
                }
                var authority = new CheckpointRecoveryAdapter.Authority(new CheckpointRecoveryAdapter.Attestation(
                        new CheckpointReconciler.Preconditions(true, true, true, true), anchor,
                        CheckpointReconciler.NoAttempt.INSTANCE), Set.of(), Map.of());
                var now = Clock.systemUTC().instant();
                var cut = new Cut(shard, UUID.randomUUID().toString(), position);
                var retention = new RetentionAdmissionGate.VerifiedEvidence(STREAM, now, now.plusSeconds(60),
                        Duration.between(Instant.ofEpochMilli(Long.parseLong(env("SINCE"))), now), new RetentionAdmissionGate.StopEnvelope(Duration.ofHours(24),
                        Duration.ofHours(20), Duration.ofHours(4)), EnumSet.allOf(RetentionAdmissionGate.VerifiedCheck.class));
                return new SyntheticFixedSlotRuntime.ExactReadCut(manifest(), Map.of(shard,
                        new SyntheticFixedSlotRuntime.ExactShard(cut, reads, Map.of(), new BoundEvidence(cut, retention, authority))));
            }
        }
    }

    /** One closed shard per slot. Records after the first page stay invisible until the data gate opens. */
    private static final class InMemoryStreams implements DynamoDbStreamsClient {
        private final int slot;
        private final String instance;
        private boolean throttled;

        InMemoryStreams(int slot, String instance) {
            this.slot = slot;
            this.instance = instance;
        }

        @Override public GetShardIteratorResponse getShardIterator(GetShardIteratorRequest request) {
            if (!STREAM.equals(request.streamArn()) || !SHARDS.get(slot).equals(request.shardId())) {
                throw ResourceNotFoundException.builder().statusCode(400).build();
            }
            int index = 1;
            while (request.shardIteratorType() != ShardIteratorType.TRIM_HORIZON && index <= RECORDS
                    && !sequence(slot, index).equals(request.sequenceNumber())) index++;
            if (index > RECORDS) throw TrimmedDataAccessException.builder().statusCode(400).build();
            event(request.shardIteratorTypeAsString() + " " + index);
            if (request.shardIteratorType() == ShardIteratorType.AFTER_SEQUENCE_NUMBER) index++;
            return GetShardIteratorResponse.builder().shardIterator(Integer.toString(index)).build();
        }

        @Override public GetRecordsResponse getRecords(GetRecordsRequest request) {
            if (!throttled) {
                throttled = true;
                event("THROTTLED 0");
                throw ThrottlingException.builder().statusCode(400).build();
            }
            int index = Integer.parseInt(request.shardIterator());
            int visible = Files.exists(Path.of(env("DATA_GATE"))) ? RECORDS : PAGE;
            var records = new ArrayList<Record>();
            while (records.size() < Math.min(PAGE, request.limit()) && index <= visible) records.add(record(index++));
            return GetRecordsResponse.builder().records(records)
                    .nextShardIterator(index > RECORDS ? null : Integer.toString(index)).build();
        }

        private Record record(int index) {
            var id = Map.of("id", AttributeValue.fromS(slot + "-" + index));
            return Record.builder().eventID(slot + "-" + index).eventName(OperationType.INSERT).dynamodb(
                    StreamRecord.builder().sequenceNumber(sequence(slot, index)).keys(id).newImage(id).build()).build();
        }

        private void event(String text) {
            try {
                Files.writeString(Path.of(env("EVENTS")), slot + " " + instance + " " + text + "\n",
                        StandardOpenOption.CREATE, StandardOpenOption.APPEND);
            } catch (IOException e) {
                throw new ConnectException(e);
            }
        }

        @Override public String serviceName() { return "DynamoDbStreams"; }
        @Override public void close() { }
    }
}
