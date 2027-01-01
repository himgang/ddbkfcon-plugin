package io.github.himgang.ddbkfcon.connector;

import io.github.himgang.ddbkfcon.coordination.FixedSlotOwnershipValidator.*;
import io.github.himgang.ddbkfcon.coordination.LedgerDeployment;
import io.github.himgang.ddbkfcon.coordination.SealedAlphaProfileValidator;
import io.github.himgang.ddbkfcon.coordination.SealedAlphaProfileValidator.*;
import io.github.himgang.ddbkfcon.coordination.ShardLedger;
import io.github.himgang.ddbkfcon.coordination.ShardLedger.Entry;
import io.github.himgang.ddbkfcon.coordination.StoredCheckpointReader;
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
import software.amazon.awssdk.services.dynamodb.model.*;
import software.amazon.awssdk.services.dynamodb.model.Record;
import software.amazon.awssdk.services.dynamodb.streams.DynamoDbStreamsClient;

/** Runs the supervised plugin against an in-memory stream, with gates that hold or crash it at chosen points.
 * Everything else is what the supervised plugin itself does. */
public final class LedgerRolloverFixture extends SupervisedSource {
    private static final String NAME = "ledger-rollover";
    private static final String STREAM =
            "arn:aws:dynamodb:us-east-1:000000000000:table/synthetic/stream/2026-01-01T00:00:00.000";
    private static final LedgerDeployment.Settings SETTINGS = new LedgerDeployment.Settings(
            NAME, STREAM, 2, NAME + "-output", NAME + "-offsets", NAME + "-witness", NAME + "-ledger");
    /** Started from its configuration alone, with no init command or approval file. */
    private static LedgerDeployment.Settings configured(ShardLedger.Delivery delivery) {
        return new LedgerDeployment.Settings(NAME, STREAM, 2, NAME + "-output", null, NAME + "-ddbkfcon-witness",
                NAME + "-ddbkfcon-ledger", Integer.toString(LedgerDeployment.MAX_MESSAGE_BYTES), delivery);
    }
    private static final Duration TIMEOUT = Duration.ofSeconds(30);
    private static final Instant CREATED = System.getenv("DDBKFCON_LIVE_CREATED") == null ? null
            : Instant.ofEpochMilli(Long.parseLong(System.getenv("DDBKFCON_LIVE_CREATED")));
    private static final int RECORDS = 3;
    private static final int PAGE = 2;
    private static final int LARGE = 400_000;
    /** Child to parent. The children of a root appear, and the root closes, when its gate file exists. */
    private static final Map<String, String> PARENTS = Map.of("shardId-00000000000000000000-c", "shardId-00000000000000000000-a", "shardId-00000000000000000000-d", "shardId-00000000000000000000-a", "shardId-00000000000000000000-e", "shardId-00000000000000000000-b");

    private static Map<String, String> client(String bootstrap) { return Map.of("bootstrap.servers", bootstrap); }
    private static Path file(String name) { return Path.of(System.getenv("DDBKFCON_LIVE_DIR"), name); }

    private static void event(String text) {
        try {
            Files.writeString(file("events"), text + "\n", StandardOpenOption.CREATE, StandardOpenOption.APPEND);
        } catch (IOException e) {
            throw new ConnectException(e);
        }
    }

    @Override DynamoDbStreamsClient streams(String streamArn) { return new InMemoryStreams("connector"); }
    @Override Duration interval() { return Duration.ofMillis(500); }
    @Override public Class<? extends Task> taskClass() { return FixtureTask.class; }

    @Override ConnectorContext observed(ConnectorContext connect) { return crashing(connect); }

    private static ConnectorContext crashing(ConnectorContext connect) {
        return new ConnectorContext() {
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
    }

    public static final class FixtureTask extends SupervisedTask {
        @Override DynamoDbStreamsClient streams(String streamArn) { return new InMemoryStreams(UUID.randomUUID().toString()); }
        @Override Class<? extends SupervisedSource> plugin() { return LedgerRolloverFixture.class; }
        @Override Clock clock() { return fixtureClock(); }
    }

    /** The worker's clock appears to have moved on while it was stopped. */
    private static Clock fixtureClock() {
        return Files.exists(file("day-later")) ? Clock.offset(Clock.systemUTC(), Duration.ofHours(24)) : Clock.systemUTC();
    }

    /** The startup that the public connector will use. */
    public static final class Configured extends ConfiguredSource {
        @Override DynamoDbStreamsClient streams(String streamArn) { return new InMemoryStreams("connector"); }
        @Override ConnectorContext observed(ConnectorContext connect) { return crashing(connect); }
        @Override Duration interval() { return Duration.ofMillis(500); }
        @Override public Class<? extends Task> taskClass() { return Work.class; }

        public static final class Work extends ConfiguredTask {
            @Override DynamoDbStreamsClient streams(String streamArn) { return new InMemoryStreams(UUID.randomUUID().toString()); }
            @Override Clock clock() { return fixtureClock(); }
        }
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
            // Made an hour before the rest, so a start at LATEST must skip it.
            var created = index == 1 && Files.exists(file("old-first")) ? CREATED.minus(Duration.ofHours(1)) : CREATED;
            var id = Map.of("id", AttributeValue.fromS(shard + "/" + index));
            // Two images near DynamoDB's 400 KB item limit. JSON escaping makes each six times larger.
            if (shard.equals("shardId-00000000000000000000-b") && index == 2) {
                var large = Map.of("id", id.get("id"), "pad", AttributeValue.fromS("\u0001".repeat(LARGE)));
                return Record.builder().eventID(shard + "/" + index).eventName(OperationType.MODIFY).dynamodb(
                        StreamRecord.builder().sequenceNumber(sequence(shard, index)).approximateCreationDateTime(created).keys(id)
                                .oldImage(large).newImage(large).build()).build();
            }
            return Record.builder().eventID(shard + "/" + index).eventName(OperationType.INSERT).dynamodb(
                    StreamRecord.builder().sequenceNumber(sequence(shard, index)).approximateCreationDateTime(created).keys(id).newImage(id).build()).build();
        }

        @Override public String serviceName() { return "DynamoDbStreams"; }
        @Override public void close() { }
    }

    /** Runner helper: "read" prints the ledger without disturbing its writer; "take" fences that writer. */
    public static final class Tool {
        public static void main(String[] args) {
            Map<io.github.himgang.ddbkfcon.coordination.CheckpointWireCodec.Shard, Entry> entries;
            if (args[1].equals("at-least-once")) {
                entries = LedgerDeployment.read(client(args[0]), configured(ShardLedger.Delivery.AT_LEAST_ONCE), TIMEOUT);
            } else if (args[1].equals("configured")) {
                if (args[2].equals("take")) {
                    try (var store = LedgerDeployment.openOrInitialize(client(args[0]), configured(ShardLedger.Delivery.EXACTLY_ONCE),
                            binding -> { throw new IllegalStateException("no ledger"); }, TIMEOUT)) {
                        entries = store.entries();
                    }
                } else {
                    entries = LedgerDeployment.read(client(args[0]), configured(ShardLedger.Delivery.EXACTLY_ONCE), TIMEOUT);
                }
            } else if (args[2].equals("take")) {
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
