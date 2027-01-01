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
import io.github.himgang.ddbkfcon.coordination.ShardLedger.Entry;
import java.time.Duration;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.connect.errors.ConnectException;

/** Reads the real cluster and topic identities a ledger is bound to, and refuses topics that could lose
 * recovery state on their own. Replication, ACLs and later topic changes are not checked. */
public final class LedgerDeployment {
    /** The largest batch the reader emits, so any event it accepts fits if Kafka allows a message of this size.
     * An item may be 400 KB, and an event can hold two images of it, each growing when written as JSON. */
    public static final int MAX_MESSAGE_BYTES = 8 << 20;

    private LedgerDeployment() { }

    public record Settings(String connector, String streamIncarnation, int slotCount, String dataTopic,
                           String offsetTopic, String witnessTopic, String ledgerTopic) {
        public Settings {
            require(Set.of(connector, streamIncarnation).stream().noneMatch(String::isBlank), "blank identity");
            require(new HashSet<>(List.of(dataTopic, offsetTopic, witnessTopic, ledgerTopic)).size() == 4,
                    "data, offset, witness and ledger topics must differ");
        }

        private List<String> recoveryTopics() {
            return List.of(offsetTopic, witnessTopic, ledgerTopic);
        }

        private List<String> topics() {
            return List.of(dataTopic, offsetTopic, witnessTopic, ledgerTopic);
        }
    }

    record Topic(String id, int partitions, Map<String, String> config) { }

    /** Normal startup: checks the deployment, takes over the ledger and admits it. Never initializes one. */
    public static ShardLedgerStore open(Map<String, ?> clientSettings, Settings settings, String ledgerId,
                                        Duration timeout) {
        return ShardLedgerStore.open(clientSettings, settings.ledgerTopic(), ledgerId,
                inspect(clientSettings, settings, timeout), timeout);
    }

    /** Read-only view for tasks, with the same checks. It takes nothing over. */
    public static Map<Shard, Entry> read(Map<String, ?> clientSettings, Settings settings, String ledgerId,
                                         Duration timeout) {
        return ShardLedgerStore.read(clientSettings, settings.ledgerTopic(), ledgerId,
                inspect(clientSettings, settings, timeout), timeout);
    }

    static Binding inspect(Map<String, ?> clientSettings, Settings settings, Duration timeout) {
        try (var admin = Admin.create(new HashMap<>(clientSettings))) {
            var cluster = get(admin.describeCluster().clusterId(), timeout);
            var described = get(admin.describeTopics(settings.topics()).allTopicNames(), timeout);
            var configs = get(admin.describeConfigs(settings.topics().stream()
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
    }

    static Binding bind(Settings settings, String clusterId, Map<String, Topic> topics) {
        // An event too large for its topic would fail the same way on every retry until the shard expired.
        requireSize(topics.get(settings.dataTopic()).config().get("max.message.bytes"), settings.dataTopic() + " max.message.bytes");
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
                topics.get(settings.offsetTopic()).id(), topics.get(settings.witnessTopic()).id(),
                topics.get(settings.ledgerTopic()).id());
    }

    static void requireSize(String configured, String name) {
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
