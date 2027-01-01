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
import io.github.himgang.ddbkfcon.coordination.FixedSlotOwnershipValidator.PublishedHead;
import io.github.himgang.ddbkfcon.coordination.LedgerDeployment;
import io.github.himgang.ddbkfcon.coordination.LedgerInit;
import io.github.himgang.ddbkfcon.coordination.SealedAlphaProfileValidator;
import io.github.himgang.ddbkfcon.coordination.SealedAlphaProfileValidator.Ledger;
import io.github.himgang.ddbkfcon.coordination.SealedAlphaProfileValidator.Pins;
import io.github.himgang.ddbkfcon.coordination.SealedAlphaProfileValidator.VerifiedFresh;
import io.github.himgang.ddbkfcon.coordination.StoredCheckpointReader;
import java.io.IOException;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.net.URISyntaxException;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.utils.AppInfoParser;
import org.apache.kafka.connect.connector.ConnectorContext;
import org.apache.kafka.connect.connector.Task;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.source.ExactlyOnceSupport;
import org.apache.kafka.connect.source.SourceConnector;
import org.apache.kafka.connect.source.SourceRecord;
import org.apache.kafka.connect.source.SourceTask;
import software.amazon.awssdk.services.dynamodb.streams.DynamoDbStreamsClient;

/** The complete connector for a supervised test against a disposable table. It is built separately and is
 * never part of the published artifact, whose connector refuses to start.
 *
 * <p>What it may run is approved by a file an operator places beside its JAR, not by the submitted
 * connector config, which must match that file exactly. */
public class SupervisedSource extends SourceConnector {
    static final String APPROVAL = "supervised.properties";
    static final String CLUSTER = "kafka.cluster.id";
    /** A guard against naming a real table by mistake. */
    static final String TABLE_PREFIX = "ddbkfcon-test-";
    private static final Duration TIMEOUT = Duration.ofSeconds(30);
    private static final String BYTES = "org.apache.kafka.connect.converters.ByteArrayConverter";

    private DynamoDbStreamsClient streams;
    private LedgerCoordinator coordinator;
    private DdbSourceConnector delegate;

    /** Replaced only by the local fixture, as are the other package-private methods here. */
    DynamoDbStreamsClient streams(String streamArn) { return testTableClient(streamArn); }
    ConnectorContext observed(ConnectorContext context) { return context; }
    Duration interval() { return Duration.ofSeconds(30); }

    /** The table a stream ARN names. Throws unless it is a test table. */
    static String testTable(String streamArn) {
        StreamsClients.region(streamArn);
        var table = streamArn.split("/")[1];
        if (!table.startsWith(TABLE_PREFIX)) {
            throw new ConnectException("The supervised test uses only tables named " + TABLE_PREFIX + "*");
        }
        return table;
    }

    static DynamoDbStreamsClient testTableClient(String streamArn) {
        testTable(streamArn);
        return counting(StreamsClients.create(streamArn));
    }

    /** Prints how many reads were made, because AWS bills them. The client's own retries are not seen. */
    private static DynamoDbStreamsClient counting(DynamoDbStreamsClient client) {
        var reads = new AtomicLong();
        return (DynamoDbStreamsClient) Proxy.newProxyInstance(DynamoDbStreamsClient.class.getClassLoader(),
                new Class<?>[] {DynamoDbStreamsClient.class}, (proxy, method, arguments) -> {
                    if (method.getName().equals("getRecords") && reads.incrementAndGet() % 1000 == 0) {
                        System.out.println("STREAM READS 1000");
                    }
                    if (method.getName().equals("close")) System.out.println("STREAM READS " + reads.getAndSet(0) % 1000);
                    try {
                        return method.invoke(client, arguments);
                    } catch (InvocationTargetException failure) {
                        throw failure.getCause();
                    }
                });
    }

    @Override public void start(Map<String, String> properties) {
        var approved = Approved.load(getClass());
        // Checked before anything is taken over.
        var config = approved.inner(properties);
        if (!config.equals(approved.connector)) {
            throw new ConnectException("The submitted connector config differs from the approved " + APPROVAL);
        }
        var context = observed(context());
        streams = streams(approved.settings.streamIncarnation());
        coordinator = LedgerCoordinator.open(approved.client, approved.settings, approved.ledgerId(), streams, context);
        delegate = new DdbSourceConnector(() -> approved.evidence(coordinator.manifest(approved.deployment())));
        delegate.start(config);
        coordinator.start(interval(), context);
    }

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
        if (streams != null) streams.close();
    }

    @Override public Class<? extends Task> taskClass() { return SupervisedTask.class; }
    @Override public ConfigDef config() { return SourceConfig.configDef(); }
    @Override public String version() { return "0.1.0-SNAPSHOT"; }
    @Override public ExactlyOnceSupport exactlyOnceSupport(Map<String, String> properties) {
        return ExactlyOnceSupport.SUPPORTED;
    }

    /** The operator's approval together with what this worker and cluster really are. */
    private static final class Approved {
        private final Class<?> plugin;
        private final Map<String, String> connector;
        private final RunningWorker.Launch running = RunningWorker.current();
        private final Map<String, String> client = LedgerInit.clientSettings(running.settings());
        private final LedgerDeployment.Settings settings;
        private final String approvedCluster;
        private final String cluster;

        static Approved load(Class<?> plugin) {
            Path file;
            try {
                file = Path.of(plugin.getProtectionDomain().getCodeSource().getLocation().toURI()).resolveSibling(APPROVAL);
                return new Approved(plugin, new HashMap<>(LedgerInit.load(file)));
            } catch (IOException | URISyntaxException e) {
                throw new ConnectException("Cannot read the operator's approval, " + APPROVAL, e);
            }
        }

        private Approved(Class<?> plugin, Map<String, String> approval) {
            this.plugin = plugin;
            approvedCluster = approval.remove(CLUSTER);
            if (approvedCluster == null) throw new ConnectException(APPROVAL + " must set " + CLUSTER);
            connector = inner(approval);
            settings = LedgerInit.settings(running.settings(), connector);
            for (var converter : List.of("key.converter", "value.converter")) {
                if (!BYTES.equals(running.settings().get(converter))) {
                    throw new ConnectException("The worker's " + converter + " must be " + BYTES);
                }
            }
            try (var admin = Admin.create(new HashMap<>(client))) {
                cluster = admin.describeCluster().clusterId().get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new ConnectException("Interrupted while reading the Kafka cluster ID", e);
            } catch (Exception e) {
                throw new ConnectException("Cannot read the Kafka cluster ID", e);
            }
        }

        /** The boundary seals the production connector class, so only that name is translated. */
        Map<String, String> inner(Map<String, String> properties) {
            var config = new HashMap<>(properties);
            config.remove("task.class");
            if (!plugin.getName().equals(config.replace("connector.class", DdbSourceConnector.class.getName()))) {
                throw new ConnectException("Unexpected connector.class");
            }
            return config;
        }

        String ledgerId() { return connector.get(SourceConfig.LEDGER_ID_CONFIG); }

        Deployment deployment() {
            return new Deployment(running.settings().get("group.id"), settings.connector(), settings.offsetTopic(),
                    settings.streamIncarnation());
        }

        FixedSlotAlphaBoundary.Evidence evidence(Manifest manifest) {
            var worker = FixedSlotAlphaBoundary.properties(running.settings());
            var fingerprint = connector.get(SourceConfig.WORKER_FINGERPRINT_CONFIG);
            var seal = SealedAlphaProfileValidator.seal(new Pins("supervised", approvedCluster,
                    settings.streamIncarnation(), settings.slotCount(), settings.dataTopic(), settings.witnessTopic(),
                    Map.of("worker", fingerprint), new Ledger(settings.ledgerTopic(), ledgerId())),
                    worker, FixedSlotAlphaBoundary.properties(connector));
            return new FixedSlotAlphaBoundary.Evidence(seal, new FixedSlotAlphaBoundary.WorkerLaunch(worker, worker,
                    AppInfoParser.getVersion(), cluster, Map.of("worker", running.fingerprint())),
                    new VerifiedFresh(seal), manifest, new PublishedHead(manifest),
                    manifest.slots().stream().flatMap(slot -> slot.shards().stream()).collect(Collectors.toCollection(HashSet::new)));
        }
    }

    public static class SupervisedTask extends SourceTask {
        private DynamoDbStreamsClient streams;
        private StoredCheckpointReader stored;
        private DdbSourceTask delegate;

        DynamoDbStreamsClient streams(String streamArn) { return testTableClient(streamArn); }
        Clock clock() { return Clock.systemUTC(); }
        Class<? extends SupervisedSource> plugin() { return SupervisedSource.class; }

        @Override public void start(Map<String, String> properties) {
            var approved = Approved.load(plugin());
            var config = approved.inner(properties);
            var settings = approved.settings;
            int slot = Integer.parseInt(config.get(FixedSlotAlphaBoundary.SLOT));
            var assigned = LedgerSlot.assigned(config, slot, settings.streamIncarnation(),
                    LedgerDeployment.read(approved.client, settings, approved.ledgerId(), TIMEOUT));
            var manifest = LedgerSlot.manifest(config, approved.deployment(), slot, settings.slotCount(), assigned.keySet());
            stored = StoredCheckpointReader.open(approved.client, settings.witnessTopic(), assigned.keySet(),
                    context.offsetStorageReader());
            var clock = clock();
            streams = streams(settings.streamIncarnation());
            delegate = new DdbSourceTask(SyntheticFixedSlotRuntime.withSdk(slot, () -> approved.evidence(manifest),
                    new LedgerSlot(manifest, assigned, stored::observe, clock), clock,
                    new SdkFixedSlotReader(streams, settings.dataTopic(), settings.witnessTopic())));
            delegate.start(config);
        }

        @Override public List<SourceRecord> poll() { return delegate.poll(); }

        @Override public void stop() {
            if (delegate != null) delegate.stop();
            if (stored != null) stored.close();
            if (streams != null) streams.close();
        }

        @Override public String version() { return "0.1.0-SNAPSHOT"; }
    }
}
