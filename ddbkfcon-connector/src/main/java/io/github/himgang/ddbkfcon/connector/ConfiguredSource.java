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

import io.github.himgang.ddbkfcon.coordination.FixedSlotOwnershipValidator.Deployment;
import io.github.himgang.ddbkfcon.coordination.FixedSlotOwnershipValidator.Manifest;
import io.github.himgang.ddbkfcon.coordination.InternalTopics;
import io.github.himgang.ddbkfcon.coordination.LedgerDeployment;
import io.github.himgang.ddbkfcon.coordination.ShardLedger.Binding;
import io.github.himgang.ddbkfcon.coordination.ShardLedger.Delivery;
import io.github.himgang.ddbkfcon.coordination.ShardLedger.Init;
import io.github.himgang.ddbkfcon.coordination.ShardLedgerStore;
import io.github.himgang.ddbkfcon.coordination.StoredCheckpointReader;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import java.util.UUID;
import java.util.function.Supplier;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.config.Config;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigValue;
import org.apache.kafka.common.utils.AppInfoParser;
import org.apache.kafka.connect.connector.ConnectorContext;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.source.ExactlyOnceSupport;
import org.apache.kafka.connect.source.SourceConnector;
import org.apache.kafka.connect.source.SourceRecord;
import org.apache.kafka.connect.source.SourceTask;
import org.apache.kafka.connect.storage.OffsetStorageReader;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.services.dynamodb.streams.DynamoDbStreamsClient;

/** The connector started from its configuration alone. See docs/startup-design.md.
 *
 * <p>Abstract, because Connect offers every concrete connector class it finds in a plugin's JAR files. Users get
 * {@link DdbSourceConnector}; tests extend this class with a stream of their own. */
public abstract class ConfiguredSource extends SourceConnector {
    private static final Logger LOG = LoggerFactory.getLogger(ConfiguredSource.class);
    private static final Duration TIMEOUT = Duration.ofSeconds(30);
    static final String TESTED_CONNECT = "3.9.1";
    private static final String VERSION = version("version.properties");

    private Map<String, String> config;
    private StartupConfig startup;
    private DynamoDbStreamsClient streams;
    private LedgerCoordinator coordinator;

    /** Replaced only by tests, as are the next two. */
    DynamoDbStreamsClient streams(String streamArn) { return StreamsClients.create(streamArn); }
    ConnectorContext observed(ConnectorContext context) { return context; }
    Duration interval() { return Duration.ofSeconds(30); }

    /** Written by the build. */
    private static String version(String resource) {
        var written = new Properties();
        try (var input = ConfiguredSource.class.getResourceAsStream(resource)) {
            written.load(input);
        } catch (IOException unreadable) {
            throw new UncheckedIOException(unreadable);
        }
        return written.getProperty("version");
    }

    @Override public void start(Map<String, String> properties) {
        LOG.info("Starting ddbkfcon {} on Kafka Connect {}", VERSION, AppInfoParser.getVersion());
        if (!TESTED_CONNECT.equals(AppInfoParser.getVersion())) {
            LOG.warn("This connector has only been tested on Kafka Connect {}", TESTED_CONNECT);
        }
        config = Map.copyOf(properties);
        startup = StartupConfig.parse(config);
        var deployment = startup.deployment();
        var context = observed(context());
        try {
            streams = streams(deployment.streamIncarnation());
            InternalTopics.prepare(startup.client(), deployment.witnessTopic(), deployment.ledgerTopic(),
                    startup.replication(), TIMEOUT);
            Supplier<ShardLedgerStore> takeover =
                    () -> LedgerDeployment.openOrInitialize(startup.client(), deployment, this::firstStart, TIMEOUT);
            coordinator = exactlyOnce(startup)
                    ? LedgerCoordinator.open(startup.client(), deployment, takeover, streams, context)
                    : LedgerCoordinator.open(takeover,
                            ledger -> AtLeastOnceSlot.progress(context().offsetStorageReader(), ledger), () -> { },
                            deployment.streamIncarnation(), streams, context);
            coordinator.start(interval(), context);
        } catch (IllegalArgumentException | KafkaException failure) {
            stop();
            throw failure instanceof ConnectException known ? known
                    : new ConnectException("Cannot start from the saved progress: " + failure.getMessage(), failure);
        }
    }

    /** Runs only if the ledger and witness topics hold nothing. Saved offsets would still show that this connector
     * has run before. Offsets of shards that DynamoDB no longer lists cannot be found this way. */
    private Init firstStart(Binding binding) {
        // Taken first: everything from here on is covered.
        var now = Instant.now();
        var stream = binding.streamIncarnation();
        var listed = ShardDiscovery.list(streams, stream).shards().stream()
                .map(StreamsPageDecoder.ShardDescriptor::shardId).toList();
        requireNoOffsets(context().offsetStorageReader(), stream, listed);
        LOG.info("First start of {}: no saved progress was found, so it begins at {}", binding.connector(), startup.initialPosition());
        return new Init(UUID.randomUUID().toString(), binding, now, startup.initialPosition());
    }

    private static boolean exactlyOnce(StartupConfig startup) {
        return startup.deployment().delivery() == Delivery.EXACTLY_ONCE;
    }

    static void requireNoOffsets(OffsetStorageReader offsets, String stream, List<String> shards) {
        var partitions = shards.stream().map(shard -> SourcePositionCodec.encodePartition(
                new SourcePositionCodec.Partition(stream, shard))).toList();
        if (offsets.offsets(partitions).values().stream().anyMatch(Objects::nonNull)) {
            throw new ConnectException("Saved progress is incomplete: Connect has offsets for this connector, but its "
                    + "witness and ledger topics are empty. " + InternalTopics.START_OVER);
        }
    }

    @Override public Config validate(Map<String, String> properties) {
        var values = new ArrayList<>(super.validate(properties).configValues());
        StartupConfig.problems(properties).forEach((setting, reason) -> {
            var value = values.stream().filter(known -> known.name().equals(setting)).findFirst().orElseGet(() -> {
                // Connect's own setting. It converts values by its own types, so only the message is given here.
                var added = new ConfigValue(setting, null, List.of(), new ArrayList<>());
                values.add(added);
                return added;
            });
            value.addErrorMessage(setting + " " + reason);
        });
        return new Config(values);
    }

    @Override public List<Map<String, String>> taskConfigs(int maxTasks) {
        int slots = startup.deployment().slotCount();
        if (maxTasks != slots) throw new ConnectException("Connect asked for " + maxTasks + " tasks instead of " + slots);
        return taskConfigs(config, coordinator.manifest(manifestDeployment(startup)));
    }

    static List<Map<String, String>> taskConfigs(Map<String, String> config, Manifest manifest) {
        return manifest.slots().stream().map(slot -> {
            var task = new HashMap<>(config);
            task.put(FixedSlotAlphaBoundary.SLOT, slot.id());
            task.put(FixedSlotAlphaBoundary.GENERATION, Long.toString(manifest.generation()));
            task.put(FixedSlotAlphaBoundary.SHARDS, String.join(",", slot.shards()));
            return Map.copyOf(task);
        }).toList();
    }

    /** Connect does not reveal its group or offsets topic. Nothing compares these names; the ledger identifies the
     * deployment. */
    private static Deployment manifestDeployment(StartupConfig startup) {
        return new Deployment("connect", startup.deployment().connector(), "connect-offsets",
                startup.deployment().streamIncarnation());
    }

    @Override public void stop() {
        if (coordinator != null) coordinator.close();
        if (streams != null) streams.close();
        coordinator = null;
        streams = null;
    }

    @Override public ConfigDef config() { return StartupConfig.definition(); }
    @Override public String version() { return VERSION; }
    @Override public ExactlyOnceSupport exactlyOnceSupport(Map<String, String> properties) {
        return ExactlyOnceSupport.SUPPORTED;
    }

    public abstract static class ConfiguredTask extends SourceTask {
        private DynamoDbStreamsClient streams;
        private StoredCheckpointReader stored;
        private Poll poll;

        private interface Poll { List<SourceRecord> next(); }

        DynamoDbStreamsClient streams(String streamArn) { return StreamsClients.create(streamArn); }
        Clock clock() { return Clock.systemUTC(); }

        @Override public void start(Map<String, String> properties) {
            var startup = StartupConfig.parse(properties);
            var deployment = startup.deployment();
            int slot = Integer.parseInt(properties.get(FixedSlotAlphaBoundary.SLOT));
            try {
                var assigned = LedgerSlot.assigned(properties, slot, deployment.streamIncarnation(),
                        LedgerDeployment.read(startup.client(), deployment, TIMEOUT));
                streams = streams(deployment.streamIncarnation());
                var clock = clock();
                var reader = new SdkFixedSlotReader(streams, deployment.dataTopic(), deployment.witnessTopic(),
                        !exactlyOnce(startup));
                if (!exactlyOnce(startup)) {
                    poll = new AtLeastOnceSlot(Long.parseLong(properties.get(FixedSlotAlphaBoundary.GENERATION)), assigned,
                            context.offsetStorageReader(), clock, reader)::poll;
                    return;
                }
                var manifest = LedgerSlot.manifest(properties, manifestDeployment(startup), slot, deployment.slotCount(),
                        assigned.keySet());
                stored = StoredCheckpointReader.open(startup.client(), deployment.witnessTopic(), assigned.keySet(),
                        context.offsetStorageReader());
                var runtime = SyntheticFixedSlotRuntime.withSdk(slot, () -> { throw new ConnectException("not used"); },
                        new LedgerSlot(manifest, assigned, stored::observe, clock), clock,
                        reader);
                poll = () -> SyntheticFixedSlotRuntime.checked(() -> runtime.prepare(manifest)).poll();
            } catch (IllegalArgumentException | KafkaException failure) {
                stop();
                throw failure instanceof ConnectException known ? known
                        : new ConnectException("Cannot start from the saved progress: " + failure.getMessage(), failure);
            }
        }

        @Override public List<SourceRecord> poll() {
            return poll.next();
        }

        @Override public void stop() {
            if (stored != null) stored.close();
            if (streams != null) streams.close();
            stored = null;
            streams = null;
        }

        @Override public String version() { return VERSION; }
    }
}
