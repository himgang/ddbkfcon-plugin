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
package io.github.himgang.ddbkfcon.coordination;

import static io.github.himgang.ddbkfcon.coordination.CheckpointWireCodec.require;

import io.github.himgang.ddbkfcon.coordination.CheckpointWireCodec.Shard;
import io.github.himgang.ddbkfcon.coordination.ShardLedger.Binding;
import io.github.himgang.ddbkfcon.coordination.ShardLedger.Delivery;
import io.github.himgang.ddbkfcon.coordination.ShardLedger.Entry;
import io.github.himgang.ddbkfcon.coordination.ShardLedger.Init;
import java.time.Duration;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Function;
import java.util.stream.Stream;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.apache.kafka.connect.errors.ConnectException;

/** Reads the real cluster and topic identities a ledger is bound to, and refuses topics that could lose
 * recovery state on their own. Replication, ACLs and later topic changes are not checked. */
public final class LedgerDeployment {
    /** The largest batch the reader emits, so any event it accepts fits if Kafka allows a message of this size.
     * An item may be 400 KB, and an event can hold two images of it, each growing when written as JSON. */
    public static final int MAX_MESSAGE_BYTES = 8 << 20;

    private LedgerDeployment() { }

    static final String UNKNOWN = "unknown";

    /** The offset topic is null if it is not known. {@code createdMessageBytes} is the message size Connect will
     * give the data topic if it creates it, or null if that topic must exist. */
    public record Settings(String connector, String streamIncarnation, int slotCount, String dataTopic,
                           String offsetTopic, String witnessTopic, String ledgerTopic, String createdMessageBytes,
                           Delivery delivery) {
        public Settings {
            require(Set.of(connector, streamIncarnation).stream().noneMatch(String::isBlank), "blank identity");
            var topics = Stream.of(dataTopic, offsetTopic, witnessTopic, ledgerTopic).filter(Objects::nonNull).toList();
            require(new HashSet<>(topics).size() == topics.size(), "data, offset, witness and ledger topics must differ");
        }

        public Settings(String connector, String streamIncarnation, int slotCount, String dataTopic,
                        String offsetTopic, String witnessTopic, String ledgerTopic) {
            this(connector, streamIncarnation, slotCount, dataTopic, offsetTopic, witnessTopic, ledgerTopic, null,
                    Delivery.EXACTLY_ONCE);
        }

        private List<String> recoveryTopics() {
            return Stream.of(offsetTopic, witnessTopic, ledgerTopic).filter(Objects::nonNull).toList();
        }

        private List<String> topics() {
            return Stream.concat(Stream.of(dataTopic), recoveryTopics().stream()).toList();
        }
    }

    record Topic(String id, int partitions, Map<String, String> config) { }

    /** Normal startup: checks the deployment, takes over the ledger and admits it. Never initializes one. */
    public static ShardLedgerStore open(Map<String, ?> clientSettings, Settings settings, String ledgerId,
                                        Duration timeout) {
        return ShardLedgerStore.open(clientSettings, settings.ledgerTopic(), ledgerId,
                inspect(clientSettings, settings, timeout), timeout);
    }

    /** Startup from the connector configuration: as {@link #open}, or initializes the ledger at a first start. */
    public static ShardLedgerStore openOrInitialize(Map<String, ?> clientSettings, Settings settings,
                                                    Function<Binding, Init> firstStart, Duration timeout) {
        var binding = inspect(clientSettings, settings, timeout);
        return ShardLedgerStore.openOrInitialize(clientSettings, settings.ledgerTopic(), binding,
                () -> firstStart.apply(binding), timeout);
    }

    /** Read-only view for tasks, with the same checks. It takes nothing over. */
    public static Map<Shard, Entry> read(Map<String, ?> clientSettings, Settings settings, String ledgerId,
                                         Duration timeout) {
        return ShardLedgerStore.read(clientSettings, settings.ledgerTopic(), ledgerId,
                inspect(clientSettings, settings, timeout), timeout);
    }

    /** As above, for a connector configuration that does not name a ledger. */
    public static Map<Shard, Entry> read(Map<String, ?> clientSettings, Settings settings, Duration timeout) {
        return ShardLedgerStore.read(clientSettings, settings.ledgerTopic(), inspect(clientSettings, settings, timeout), timeout);
    }

    static Binding inspect(Map<String, ?> clientSettings, Settings settings, Duration timeout) {
        try (var admin = Admin.create(new HashMap<>(clientSettings))) {
            return InternalTopics.whileUnknown(InternalTopics.PROPAGATION, () -> inspect(admin, settings, timeout));
        }
    }

    private static Binding inspect(Admin admin, Settings settings, Duration timeout) {
        var cluster = get(admin.describeCluster().clusterId(), timeout);
        var described = new HashMap<String, TopicDescription>();
        for (var requested : admin.describeTopics(settings.topics()).topicNameValues().entrySet()) {
            try {
                described.put(requested.getKey(), get(requested.getValue(), timeout));
            } catch (ConnectException failure) {
                // Connect creates the data topic with the first change, so it may not exist yet.
                if (settings.createdMessageBytes() == null || !requested.getKey().equals(settings.dataTopic())
                        || !(failure.getCause() instanceof UnknownTopicOrPartitionException)) throw failure;
            }
        }
        var configs = get(admin.describeConfigs(described.keySet().stream()
                .map(name -> new ConfigResource(ConfigResource.Type.TOPIC, name)).toList()).all(), timeout);
        var topics = new HashMap<String, Topic>();
        described.forEach((name, topic) -> {
            var config = new HashMap<String, String>();
            configs.get(new ConfigResource(ConfigResource.Type.TOPIC, name)).entries()
                    .forEach(entry -> config.put(entry.name(), entry.value()));
            topics.put(name, new Topic(topic.topicId().toString(), topic.partitions().size(), config));
        });
        return bind(settings, cluster, topics);
    }

    static Binding bind(Settings settings, String clusterId, Map<String, Topic> topics) {
        // An event too large for its topic would fail the same way on every retry until the shard expired.
        var data = topics.get(settings.dataTopic());
        if (data == null) {
            requireSize(settings.createdMessageBytes(), "connector setting topic.creation.default.max.message.bytes");
        } else {
            requireSize(data.config().get("max.message.bytes"), "topic " + settings.dataTopic() + " max.message.bytes");
        }
        for (var name : settings.recoveryTopics()) {
            var config = topics.get(name).config();
            require("false".equals(config.get("unclean.leader.election.enable")),
                    name + " must set unclean.leader.election.enable=false");
            var compacted = "compact".equals(config.get("cleanup.policy"));
            // An expired witness would look like lost state, so the topic may be uncompacted only if it keeps everything.
            var keepsAll = name.equals(settings.witnessTopic()) && "delete".equals(config.get("cleanup.policy"))
                    && "-1".equals(config.get("retention.ms")) && "-1".equals(config.get("retention.bytes"));
            require(compacted || keepsAll, name + " must set cleanup.policy=compact");
        }
        require(topics.get(settings.ledgerTopic()).partitions() == 1,
                settings.ledgerTopic() + " must have exactly one partition");
        return new Binding(clusterId, settings.connector(), settings.streamIncarnation(), settings.slotCount(),
                settings.offsetTopic() == null ? UNKNOWN : topics.get(settings.offsetTopic()).id(),
                topics.get(settings.witnessTopic()).id(), topics.get(settings.ledgerTopic()).id(), settings.dataTopic(),
                settings.delivery());
    }

    public static void requireSize(String configured, String name) {
        long value;
        try {
            value = configured == null ? 0 : Long.parseLong(configured);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(name + " is not a number", e);
        }
        require(value >= MAX_MESSAGE_BYTES, name + " must be at least " + MAX_MESSAGE_BYTES);
    }

    private static <T> T get(KafkaFuture<T> future, Duration timeout) {
        try {
            return future.get(timeout.toMillis(), TimeUnit.MILLISECONDS);
        } catch (ExecutionException e) {
            throw new ConnectException("Cannot inspect the deployment: " + e.getCause().getMessage(), e.getCause());
        } catch (TimeoutException e) {
            throw new ConnectException("Timed out inspecting the deployment", e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new ConnectException("Interrupted while inspecting the deployment", e);
        }
    }
}
