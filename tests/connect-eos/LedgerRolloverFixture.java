package org.example.ddbkfcon.connector;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.stream.Collectors;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.utils.AppInfoParser;
import org.apache.kafka.connect.connector.ConnectorContext;
import org.apache.kafka.connect.connector.Task;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.source.ExactlyOnceSupport;
import org.apache.kafka.connect.source.SourceConnector;
import org.apache.kafka.connect.source.SourceRecord;
import org.apache.kafka.connect.source.SourceTask;
import org.example.ddbkfcon.coordination.FixedSlotOwnershipValidator.*;
import org.example.ddbkfcon.coordination.LedgerDeployment;
import org.example.ddbkfcon.coordination.SealedAlphaProfileValidator;
import org.example.ddbkfcon.coordination.SealedAlphaProfileValidator.*;
import org.example.ddbkfcon.coordination.ShardLedger.Entry;
import org.example.ddbkfcon.coordination.StoredCheckpointReader;
import software.amazon.awssdk.services.dynamodb.model.*;
import software.amazon.awssdk.services.dynamodb.model.Record;
import software.amazon.awssdk.services.dynamodb.streams.DynamoDbStreamsClient;

/** Test-only plugin joining the ledger coordinator, shard discovery and SDK reader in a live worker.
 *
 * <p>Real: the ledger and its init record, topic identities, stored offsets, witnesses, task publication,
 * fencing, the age bound on unread changes, and the sealed worker, connector and ledger settings, checked
 * against the running worker's settings file and JAR files. Synthetic: the stream. */
public final class LedgerRolloverFixture extends SourceConnector {
    private static final String NAME = "ledger-rollover";
    private static final String STREAM =
            "arn:aws:dynamodb:us-east-1:000000000000:table/synthetic/stream/2026-01-01T00:00:00.000";
    private static final String TOPIC = NAME + "-output";
    private static final String WITNESS = NAME + "-witness";
    private static final String LEDGER = NAME + "-ledger";
    private static final LedgerDeployment.Settings SETTINGS = new LedgerDeployment.Settings(
            NAME, STREAM, 2, TOPIC, NAME + "-offsets", WITNESS, LEDGER);
    private static final Duration TIMEOUT = Duration.ofSeconds(30);
    private static final Instant CREATED = System.getenv("DDBKFCON_LIVE_CREATED") == null ? null
            : Instant.ofEpochMilli(Long.parseLong(System.getenv("DDBKFCON_LIVE_CREATED")));
    private static final int RECORDS = 3;
    private static final int PAGE = 2;
    private static final int LARGE = 400_000;
    /** Child to parent. The children of a root appear, and the root closes, when its gate file exists. */
    private static final Map<String, String> PARENTS = Map.of("shardId-00000000000000000000-c", "shardId-00000000000000000000-a", "shardId-00000000000000000000-d", "shardId-00000000000000000000-a", "shardId-00000000000000000000-e", "shardId-00000000000000000000-b");
    /** The ledger ID is added from the runner's pin. */
    private static final Map<String, String> CONNECTOR = Map.ofEntries(
            Map.entry("name", NAME),
            Map.entry("connector.class", DdbSourceConnector.class.getName()),
            Map.entry("tasks.max", "2"),
            Map.entry("transforms", ""),
            Map.entry("errors.tolerance", "none"),
            Map.entry("exactly.once.support", "required"),
            Map.entry("transaction.boundary", "poll"),
            Map.entry("stream.arn", STREAM),
            Map.entry("topic", TOPIC),
            Map.entry("witness.topic", WITNESS),
            Map.entry("ledger.topic", LEDGER));

    private LedgerCoordinator coordinator;
    private DdbSourceConnector delegate;

    private static Map<String, String> client(String bootstrap) { return Map.of("bootstrap.servers", bootstrap); }
    private static Map<String, String> client() { return client(System.getenv("DDBKFCON_LIVE_BOOTSTRAP")); }
    private static Path file(String name) { return Path.of(System.getenv("DDBKFCON_LIVE_DIR"), name); }

    private static void event(String text) {
        try {
            Files.writeString(file("events"), text + "\n", StandardOpenOption.CREATE, StandardOpenOption.APPEND);
        } catch (IOException e) {
            throw new ConnectException(e);
        }
    }

    private static Deployment deployment() {
        var worker = RunningWorker.current().settings();
        return new Deployment(worker.get("group.id"), NAME, worker.get("offset.storage.topic"), STREAM);
    }

    /** Only the plugin class differs from the sealed connector settings. */
    private static Map<String, String> inner(Map<String, String> properties) {
        var config = new HashMap<>(properties);
        config.remove("task.class");
        if (!LedgerRolloverFixture.class.getName().equals(config.replace("connector.class", DdbSourceConnector.class.getName()))) {
            throw new ConnectException("Unexpected ledger fixture config");
        }
        return config;
    }

    @Override public void start(Map<String, String> properties) {
        // The production client must load inside a plugin class loader. Building it contacts nothing.
        StreamsClients.create(STREAM).close();
        var connect = context();
        var observed = new ConnectorContext() {
            @Override public void requestTaskReconfiguration() {
                // The ledger already holds the new shards here, and Connect has not heard of them.
                if (Files.exists(file("crash-on-plan"))) {
                    try {
                        Files.delete(file("crash-on-plan"));
                    } catch (IOException e) {
                        throw new ConnectException(e);
                    }
                    Runtime.getRuntime().halt(137);
                }
                connect.requestTaskReconfiguration();
            }
            @Override public void raiseError(Exception error) { connect.raiseError(error); }
        };
        coordinator = LedgerCoordinator.open(client(), SETTINGS, properties.get("ledger.id"), new InMemoryStreams("connector"), observed);
        delegate = new DdbSourceConnector(() -> evidence(coordinator.manifest(deployment())));
        delegate.start(inner(properties));
        coordinator.start(Duration.ofMillis(500), observed);
    }

    @Override public Class<? extends Task> taskClass() { return FixtureTask.class; }
    @Override public List<Map<String, String>> taskConfigs(int maxTasks) {
        return delegate.taskConfigs(maxTasks).stream().map(config -> {
            var published = new HashMap<>(config);
            published.put("connector.class", getClass().getName());
            return Map.copyOf(published);
        }).toList();
    }
    @Override public void stop() {
        if (delegate != null) delegate.stop();
        if (coordinator != null) coordinator.close();
    }
    @Override public ConfigDef config() { return new ConfigDef(); }
    @Override public String version() { return "0.1.0-SNAPSHOT"; }
    @Override public ExactlyOnceSupport exactlyOnceSupport(Map<String, String> properties) {
        return ExactlyOnceSupport.SUPPORTED;
    }

    private static FixedSlotAlphaBoundary.Evidence evidence(Manifest manifest) {
        var running = RunningWorker.current();
        // Pinned by the runner, which computed it with the operator command.
        var fingerprint = System.getenv("DDBKFCON_LIVE_FINGERPRINT");
        var worker = FixedSlotAlphaBoundary.properties(running.settings());
        var cluster = System.getenv("DDBKFCON_LIVE_CLUSTER");
        // Pinned by the runner, not taken from the submitted config.
        var ledger = new Ledger(LEDGER, System.getenv("DDBKFCON_LIVE_LEDGER_ID"));
        var connector = new HashMap<>(CONNECTOR);
        connector.put("ledger.id", ledger.ledgerId());
        connector.put("worker.fingerprint", fingerprint);
        var seal = SealedAlphaProfileValidator.seal(new Pins("synthetic-profile", cluster, STREAM, 2, TOPIC, WITNESS,
                Map.of("worker", fingerprint), ledger), worker, FixedSlotAlphaBoundary.properties(connector));
        return new FixedSlotAlphaBoundary.Evidence(seal, new FixedSlotAlphaBoundary.WorkerLaunch(worker, worker,
                AppInfoParser.getVersion(), cluster, Map.of("worker", running.fingerprint())),
                new VerifiedFresh(seal), manifest, new PublishedHead(manifest),
                manifest.slots().stream().flatMap(slot -> slot.shards().stream()).collect(Collectors.toSet()));
    }

    public static final class FixtureTask extends SourceTask {
        private DdbSourceTask delegate;
        private StoredCheckpointReader stored;

        @Override public void start(Map<String, String> properties) {
            var config = inner(properties);
            int slot = Integer.parseInt(config.get("alpha.slot"));
            var assigned = LedgerSlot.assigned(config, slot, STREAM,
                    LedgerDeployment.read(client(), SETTINGS, properties.get("ledger.id"), TIMEOUT));
            var manifest = LedgerSlot.manifest(config, deployment(), slot, 2, assigned.keySet());
            stored = StoredCheckpointReader.open(client(), WITNESS, assigned.keySet(), context.offsetStorageReader());
            // The worker's clock appears to have moved on while it was stopped.
            var clock = Files.exists(file("day-later")) ? Clock.offset(Clock.systemUTC(), Duration.ofHours(24)) : Clock.systemUTC();
            var evidence = new LedgerSlot(manifest, assigned, stored::observe, clock);
            delegate = new DdbSourceTask(SyntheticFixedSlotRuntime.withSdk(slot, () -> evidence(manifest), evidence,
                    clock, new SdkFixedSlotReader(new InMemoryStreams(UUID.randomUUID().toString()), TOPIC, WITNESS)));
            delegate.start(config);
        }

        @Override public List<SourceRecord> poll() { return delegate.poll(); }
        @Override public void stop() {
            if (delegate != null) delegate.stop();
            if (stored != null) stored.close();
        }
        @Override public String version() { return "0.1.0-SNAPSHOT"; }
    }

    private static final class InMemoryStreams implements DynamoDbStreamsClient {
        private final String instance;

        InMemoryStreams(String instance) { this.instance = instance; }

        private static boolean closed(String shard) { return Files.exists(file("split-" + shard)); }

        @Override public DescribeStreamResponse describeStream(DescribeStreamRequest request) {
            if (Files.exists(file("hold-listing"))) {
                event("HELD");
                try {
                    while (Files.exists(file("hold-listing"))) Thread.sleep(100);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw software.amazon.awssdk.core.exception.AbortedException.create("stopped", e);
                }
            }
            var shards = new ArrayList<>(List.of(shard("shardId-00000000000000000000-a", null), shard("shardId-00000000000000000000-b", null)));
            PARENTS.forEach((child, parent) -> { if (closed(parent)) shards.add(shard(child, parent)); });
            return DescribeStreamResponse.builder().streamDescription(StreamDescription.builder().streamArn(STREAM)
                    .streamStatus("ENABLED").shards(shards).build()).build();
        }

        private static Shard shard(String id, String parent) {
            return Shard.builder().shardId(id).parentShardId(parent).sequenceNumberRange(SequenceNumberRange.builder()
                    .startingSequenceNumber("1").endingSequenceNumber(closed(id) ? "9" : null).build()).build();
        }

        private static String sequence(String shard, int index) {
            return (shard.charAt(shard.length() - 1) - 'a' + 1) + "%020d".formatted(index);
        }

        @Override public GetShardIteratorResponse getShardIterator(GetShardIteratorRequest request) {
            var shard = request.shardId();
            if (!STREAM.equals(request.streamArn()) || PARENTS.containsKey(shard) && !closed(PARENTS.get(shard))) {
                throw ResourceNotFoundException.builder().statusCode(400).build();
            }
            int index = 1;
            if (request.shardIteratorType() != ShardIteratorType.TRIM_HORIZON) {
                while (index <= RECORDS && !sequence(shard, index).equals(request.sequenceNumber())) index++;
                if (index > RECORDS) throw TrimmedDataAccessException.builder().statusCode(400).build();
                if (request.shardIteratorType() == ShardIteratorType.AFTER_SEQUENCE_NUMBER) index++;
            }
            event(shard + " " + instance + " " + request.shardIteratorTypeAsString() + " " + index);
            return GetShardIteratorResponse.builder().shardIterator(shard + ":" + index).build();
        }

        @Override public GetRecordsResponse getRecords(GetRecordsRequest request) {
            var parts = request.shardIterator().split(":");
            var shard = parts[0];
            int index = Integer.parseInt(parts[1]);
            if (shard.equals("shardId-00000000000000000000-a") && Files.exists(file("hold-read"))) {
                // An AWS call in flight: whatever it returns arrives after the hold, however long that is.
                event("READING " + instance);
                try {
                    while (Files.exists(file("hold-read"))) Thread.sleep(50);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw software.amazon.awssdk.core.exception.AbortedException.create("stopped", e);
                }
                event("RETURNED " + instance);
            }
            boolean closed = closed(shard);
            // A root keeps its last record back until it closes.
            int visible = PARENTS.containsKey(shard) || closed ? RECORDS : PAGE;
            var records = new ArrayList<Record>();
            while (records.size() < Math.min(PAGE, request.limit()) && index <= visible) records.add(record(shard, index++));
            return GetRecordsResponse.builder().records(records)
                    .nextShardIterator(closed && index > RECORDS ? null : shard + ":" + index).build();
        }

        private static Record record(String shard, int index) {
            var id = Map.of("id", AttributeValue.fromS(shard + "/" + index));
            // Two images near DynamoDB's 400 KB item limit. JSON escaping makes each six times larger.
            if (shard.equals("shardId-00000000000000000000-b") && index == 2) {
                var large = Map.of("id", id.get("id"), "pad", AttributeValue.fromS("\u0001".repeat(LARGE)));
                return Record.builder().eventID(shard + "/" + index).eventName(OperationType.MODIFY).dynamodb(
                        StreamRecord.builder().sequenceNumber(sequence(shard, index)).approximateCreationDateTime(CREATED).keys(id)
                                .oldImage(large).newImage(large).build()).build();
            }
            return Record.builder().eventID(shard + "/" + index).eventName(OperationType.INSERT).dynamodb(
                    StreamRecord.builder().sequenceNumber(sequence(shard, index)).approximateCreationDateTime(CREATED).keys(id).newImage(id).build()).build();
        }

        @Override public String serviceName() { return "DynamoDbStreams"; }
        @Override public void close() { }
    }

    /** Runner helper: "read" prints the ledger without disturbing its writer; "take" fences that writer. */
    public static final class Tool {
        public static void main(String[] args) {
            Map<org.example.ddbkfcon.coordination.CheckpointWireCodec.Shard, Entry> entries;
            if (args[2].equals("take")) {
                try (var store = LedgerDeployment.open(client(args[0]), SETTINGS, args[1], TIMEOUT)) {
                    entries = store.entries();
                }
            } else {
                entries = LedgerDeployment.read(client(args[0]), SETTINGS, args[1], TIMEOUT);
            }
            entries.values().stream().sorted(Comparator.comparing(entry -> entry.shard().shardId())).forEach(entry ->
                    System.out.println("ENTRY " + String.join(" ", entry.shard().shardId(), Integer.toString(entry.slot()),
                            entry.status().name(), Long.toString(entry.generation()), String.valueOf(entry.parentShardId()))));
        }
    }
}
