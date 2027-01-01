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

import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigException;

/** Provisional connector settings. The AWS region comes from the stream ARN. */
public final class SourceConfig {
    public static final String STREAM_ARN_CONFIG = "stream.arn";
    public static final String TOPIC_CONFIG = "topic";
    public static final String WITNESS_TOPIC_CONFIG = "witness.topic";
    public static final String LEDGER_TOPIC_CONFIG = "ledger.topic";
    public static final String LEDGER_ID_CONFIG = "ledger.id";
    public static final String WORKER_FINGERPRINT_CONFIG = "worker.fingerprint";

    private SourceConfig() {}

    /** Returns a fresh definition so callers cannot mutate a shared instance. */
    public static ConfigDef configDef() {
        ConfigDef.Validator nonBlank = (name, value) -> {
            if (!(value instanceof String text)
                    || text.codePoints().allMatch(c -> Character.isWhitespace(c) || Character.isSpaceChar(c))) {
                throw new ConfigException(name, value, "must not be blank");
            }
        };
        ConfigDef.Validator streamArn = (name, value) -> {
            try {
                StreamsClients.region((String) value);
            } catch (IllegalArgumentException invalid) {
                throw new ConfigException(name, value, "must be a DynamoDB stream ARN");
            }
        };
        ConfigDef.Validator fingerprint = (name, value) -> {
            if (!(value instanceof String text) || !text.matches("[0-9a-f]{64}")) {
                throw new ConfigException(name, value, "must be 64 lowercase hexadecimal digits");
            }
        };
        var result = new ConfigDef();
        define(result, STREAM_ARN_CONFIG, streamArn, "Source stream ARN. Also selects the AWS region.");
        define(result, TOPIC_CONFIG, nonBlank, "Kafka topic for change events.");
        define(result, WITNESS_TOPIC_CONFIG, nonBlank, "Kafka topic for checkpoint witnesses.");
        define(result, LEDGER_TOPIC_CONFIG, nonBlank, "Kafka topic for the shard ledger.");
        define(result, LEDGER_ID_CONFIG, nonBlank, "Ledger ID printed by the LedgerInit command.");
        define(result, WORKER_FINGERPRINT_CONFIG, fingerprint, "Value printed by the RunningWorker command.");
        return result;
    }

    private static void define(ConfigDef definition, String name, ConfigDef.Validator validator, String documentation) {
        definition.define(name, ConfigDef.Type.STRING, ConfigDef.NO_DEFAULT_VALUE, validator, ConfigDef.Importance.HIGH,
                documentation);
    }
}
