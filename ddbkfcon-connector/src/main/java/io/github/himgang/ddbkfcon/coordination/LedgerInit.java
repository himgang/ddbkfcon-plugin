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

import io.github.himgang.ddbkfcon.coordination.ShardLedger.Init;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;

/** Operator command that approves a first start by writing the ledger's init record. The connector never
 * runs it. It takes the worker and connector properties files the deployment already uses. */
public final class LedgerInit {
    static final String CONFIRM = "--confirm-first-start";
    private static final Duration TIMEOUT = Duration.ofSeconds(30);

    private LedgerInit() { }

    public static void main(String[] args) {
        System.exit(run(args, System.out, System.err));
    }

    /** Returns 0 when the ledger was initialized or a check without the confirm flag passed. */
    static int run(String[] args, PrintStream out, PrintStream err) {
        if (args.length < 2 || args.length > 3 || (args.length == 3 && !args[2].equals(CONFIRM))) {
            err.println("Usage: LedgerInit <worker.properties> <connector.properties> [" + CONFIRM + "]");
            return 2;
        }
        try {
            var worker = load(Path.of(args[0]));
            var settings = settings(worker, load(Path.of(args[1])));
            LedgerDeployment.requireSize(worker.get("producer.max.request.size"), "worker setting producer.max.request.size");
            var client = clientSettings(worker);
            var binding = LedgerDeployment.inspect(client, settings, TIMEOUT);
            requireUnused(client, settings.witnessTopic());
            requireUnused(client, settings.ledgerTopic());
            out.println("Deployment: " + binding);
            if (args.length == 2) {
                out.println("Checks passed; nothing was written. Every shard would start from the oldest change "
                        + "DynamoDB still retains. Add " + CONFIRM + " to approve this first start.");
                return 0;
            }
            var init = new Init(UUID.randomUUID().toString(), binding, Instant.now());
            ShardLedgerStore.initialize(client, settings.ledgerTopic(), init, TIMEOUT);
            out.println("Ledger initialized. Changes from now on are covered, so start the connector within hours: it "
                    + "halts once they could expire unread. Add this line to the connector configuration:");
            out.println("ledger.id=" + init.ledgerId());
            return 0;
        } catch (IOException | IllegalArgumentException | KafkaException failure) {
            err.println("Ledger was not confirmed as initialized: " + failure.getMessage());
            return 1;
        }
    }

    public static LedgerDeployment.Settings settings(Map<String, String> worker, Map<String, String> connector) {
        int slots;
        try {
            slots = Integer.parseInt(value(connector, "tasks.max"));
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("tasks.max is not a number", e);
        }
        require(slots >= 2, "tasks.max must be at least 2");
        require(!connector.containsKey("offsets.storage.topic"), "a connector-specific offsets topic is not supported");
        return new LedgerDeployment.Settings(value(connector, "name"), value(connector, "stream.arn"), slots,
                value(connector, "topic"),
                value(worker, "offset.storage.topic"), value(connector, "witness.topic"), value(connector, "ledger.topic"));
    }

    /** Connection and security settings only, not converters or other worker settings. */
    public static Map<String, String> clientSettings(Map<String, String> worker) {
        value(worker, "bootstrap.servers");
        var result = new HashMap<>(worker);
        result.keySet().retainAll(AdminClientConfig.configNames());
        return result;
    }

    /** Strict: rejects duplicate keys and config provider references. */
    public static Map<String, String> load(Path file) throws IOException {
        var result = new HashMap<String, String>();
        // Properties.load keeps the last of duplicate keys silently.
        var strict = new Properties() {
            @Override public synchronized Object put(Object key, Object value) {
                require(result.putIfAbsent((String) key, ((String) value).trim()) == null, "duplicate setting: " + key);
                require(!((String) value).contains("${"), "config provider references are not supported: " + key);
                return null;
            }
        };
        try (var reader = Files.newBufferedReader(file)) {
            strict.load(reader);
        }
        return result;
    }

    private static String value(Map<String, String> settings, String key) {
        var value = settings.get(key);
        require(value != null && !value.isBlank(), "missing setting: " + key);
        return value;
    }

    /** Any earlier record, even an aborted one, means this is not a first start. */
    private static void requireUnused(Map<String, String> client, String topic) {
        try (var consumer = StoredCheckpointReader.consumer(client, "read_uncommitted")) {
            var partitions = consumer.partitionsFor(topic, TIMEOUT).stream()
                    .map(info -> new TopicPartition(topic, info.partition())).toList();
            require(consumer.endOffsets(partitions, TIMEOUT).values().stream().allMatch(end -> end == 0),
                    topic + " has been used before; a first start needs new witness and ledger topics");
        }
    }
}
