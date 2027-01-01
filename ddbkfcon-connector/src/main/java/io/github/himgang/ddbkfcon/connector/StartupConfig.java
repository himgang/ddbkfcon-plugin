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

import io.github.himgang.ddbkfcon.coordination.LedgerDeployment;
import io.github.himgang.ddbkfcon.coordination.ShardLedger.Delivery;
import io.github.himgang.ddbkfcon.coordination.ShardLedger.InitialPosition;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigDef.Importance;
import org.apache.kafka.common.config.ConfigDef.Type;
import org.apache.kafka.connect.errors.ConnectException;

/** The connector configuration, which alone decides how the connector starts. Only what Kafka Connect has no
 * setting for is defined here; the rest are Connect's own settings, checked for values that would be unsafe. */
record StartupConfig(LedgerDeployment.Settings deployment, InitialPosition initialPosition, Map<String, String> client,
                     Short replication) {
    static final String INITIAL_POSITION = "initial.position";
    static final String KAFKA = "internal.kafka.";
    static final String BOOTSTRAP = KAFKA + "bootstrap.servers";
    static final String CREATED_SIZE = "topic.creation.default.max.message.bytes";
    private static final String CREATED_REPLICATION = "topic.creation.default.replication.factor";
    private static final String REQUEST_SIZE = "producer.override.max.request.size";
    private static final String ACKS = "producer.override.acks";
    private static final String IN_FLIGHT = "producer.override.max.in.flight.requests.per.connection";
    private static final String IDEMPOTENCE = "producer.override.enable.idempotence";
    private static final String BYTES = "org.apache.kafka.connect.converters.ByteArrayConverter";
    private static final String WITNESS = "-ddbkfcon-witness";
    private static final String LEDGER = "-ddbkfcon-ledger";
    private static final int TOPIC_LENGTH = 249;

    StartupConfig {
        client = Map.copyOf(client);
    }

    static ConfigDef definition() {
        return new ConfigDef()
                .define(SourceConfig.STREAM_ARN_CONFIG, Type.STRING, ConfigDef.NO_DEFAULT_VALUE, Importance.HIGH,
                        "ARN of the DynamoDB stream to read. Also selects the AWS region.")
                .define(SourceConfig.TOPIC_CONFIG, Type.STRING, ConfigDef.NO_DEFAULT_VALUE, Importance.HIGH,
                        "Kafka topic for change events.")
                .define(BOOTSTRAP, Type.STRING, ConfigDef.NO_DEFAULT_VALUE, Importance.HIGH,
                        "The Kafka cluster that Connect writes to. Other " + KAFKA + "* settings, such as security.protocol, "
                                + "are passed to the clients the connector uses for its own two topics.")
                .define(INITIAL_POSITION, Type.STRING, InitialPosition.TRIM_HORIZON.name(), Importance.MEDIUM,
                        "Where a first start begins: TRIM_HORIZON for everything DynamoDB still has, or LATEST for changes "
                                + "from about the first start onwards. Ignored once there is saved progress.");
    }

    /** Every setting that prevents a start, with the reason. Missing required settings are left to {@link #definition}. */
    static Map<String, String> problems(Map<String, String> config) {
        var problems = new LinkedHashMap<String, String>();
        var name = config.getOrDefault("name", "");
        if (!topicName(name) || name.length() > TOPIC_LENGTH - WITNESS.length()) {
            problems.put("name", "must be a valid start of a topic name: letters, digits, '.', '_' and '-', at most "
                    + (TOPIC_LENGTH - WITNESS.length()));
        }
        var arn = config.get(SourceConfig.STREAM_ARN_CONFIG);
        if (arn != null) {
            try {
                StreamsClients.region(arn);
            } catch (IllegalArgumentException invalid) {
                problems.put(SourceConfig.STREAM_ARN_CONFIG, "must be a DynamoDB stream ARN");
            }
        }
        var topic = config.get(SourceConfig.TOPIC_CONFIG);
        if (topic != null && (!topicName(topic) || topic.equals(name + WITNESS) || topic.equals(name + LEDGER))) {
            problems.put(SourceConfig.TOPIC_CONFIG, "must be a valid topic name, and not one of the connector's own topics");
        }
        if (config.containsKey(BOOTSTRAP) && config.get(BOOTSTRAP).isBlank()) problems.put(BOOTSTRAP, "must not be blank");
        var position = config.get(INITIAL_POSITION);
        if (position != null && !List.of("TRIM_HORIZON", "LATEST").contains(position)) {
            problems.put(INITIAL_POSITION, "must be TRIM_HORIZON or LATEST");
        }
        if (slots(config) < 1) problems.put("tasks.max", "must be a number of at least 1");
        if (!List.of("required", "requested").contains(support(config))) {
            problems.put("exactly.once.support", "must be requested, for at-least-once delivery, or required, for exactly-once");
        }
        if (exactlyOnce(config) && !"poll".equals(lower(config, "transaction.boundary", "poll"))) {
            problems.put("transaction.boundary", "must be poll, so that each batch commits with its progress");
        }
        for (var converter : List.of("key.converter", "value.converter")) {
            // The worker's converters are invisible here, so the connector must name its own.
            if (!List.of(BYTES, "ByteArrayConverter").contains(config.getOrDefault(converter, ""))) {
                problems.put(converter, "must be " + BYTES + "; the connector writes JSON itself");
            }
        }
        if (!config.getOrDefault("transforms", "").isBlank()) {
            problems.put("transforms", "are not supported, because they could drop or change progress records");
        }
        if (!"none".equals(lower(config, "errors.tolerance", "none"))) {
            problems.put("errors.tolerance", "must be none, because skipping a failed record would lose it");
        }
        // Connect's own defaults are safe. Weaker ones could save progress for a change that Kafka then loses or reorders.
        if (!List.of("all", "-1").contains(lower(config, ACKS, "all"))) problems.put(ACKS, "must be all");
        if (!"1".equals(lower(config, IN_FLIGHT, "1")) && !"true".equals(lower(config, IDEMPOTENCE, "false"))) {
            problems.put(IN_FLIGHT, "must be 1 unless " + IDEMPOTENCE + " is true, to keep changes in order");
        }
        size(problems, config, REQUEST_SIZE, true);
        size(problems, config, CREATED_SIZE, false);
        var replication = config.get(CREATED_REPLICATION);
        if (replication != null && !replication.matches("-1|[1-9][0-9]{0,3}")) {
            problems.put(CREATED_REPLICATION, "must be a replication factor, or -1 for the broker's default");
        }
        return problems;
    }

    /** Throws one error that names every problem. */
    static StartupConfig parse(Map<String, String> config) {
        var problems = problems(config);
        for (var required : List.of(SourceConfig.STREAM_ARN_CONFIG, SourceConfig.TOPIC_CONFIG, BOOTSTRAP)) {
            if (!config.containsKey(required)) problems.put(required, "is required");
        }
        if (!problems.isEmpty()) {
            var text = new StringBuilder("The connector configuration cannot be used:");
            problems.forEach((setting, reason) -> text.append(' ').append(setting).append(' ').append(reason).append('.'));
            throw new ConnectException(text.toString());
        }
        var client = new HashMap<String, String>();
        config.forEach((key, value) -> { if (key.startsWith(KAFKA)) client.put(key.substring(KAFKA.length()), value); });
        var name = config.get("name");
        var replication = config.get(CREATED_REPLICATION);
        return new StartupConfig(new LedgerDeployment.Settings(name, config.get(SourceConfig.STREAM_ARN_CONFIG), slots(config),
                config.get(SourceConfig.TOPIC_CONFIG), null, name + WITNESS, name + LEDGER,
                config.getOrDefault(CREATED_SIZE, "0"), exactlyOnce(config) ? Delivery.EXACTLY_ONCE : Delivery.AT_LEAST_ONCE),
                InitialPosition.valueOf(config.getOrDefault(INITIAL_POSITION, "TRIM_HORIZON")), client,
                replication == null || replication.equals("-1") ? null : Short.valueOf(replication));
    }

    private static void size(Map<String, String> problems, Map<String, String> config, String setting, boolean required) {
        if (!required && !config.containsKey(setting)) return;
        try {
            LedgerDeployment.requireSize(config.get(setting), setting);
        } catch (IllegalArgumentException invalid) {
            problems.put(setting, "must be at least " + LedgerDeployment.MAX_MESSAGE_BYTES + ", the largest possible event");
        }
    }

    private static int slots(Map<String, String> config) {
        try {
            // Connect's own default.
            return Integer.parseInt(config.getOrDefault("tasks.max", "1").trim());
        } catch (NumberFormatException invalid) {
            return 0;
        }
    }

    private static String support(Map<String, String> config) {
        return lower(config, "exactly.once.support", "requested");
    }

    private static boolean exactlyOnce(Map<String, String> config) { return support(config).equals("required"); }

    private static String lower(Map<String, String> config, String key, String otherwise) {
        return config.getOrDefault(key, otherwise).trim().toLowerCase(Locale.ROOT);
    }

    private static boolean topicName(String name) {
        return name.matches("[a-zA-Z0-9._-]{1," + TOPIC_LENGTH + "}") && !name.equals(".") && !name.equals("..");
    }
}
