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
package org.example.ddbkfcon.connector;

import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigException;

/** Provisional configuration definition for a source connector. */
public final class SourceConfig {
    public static final String STREAM_ARN_CONFIG = "stream.arn";
    public static final String AWS_REGION_CONFIG = "aws.region";
    public static final String DESTINATION_TOPIC_CONFIG = "destination.topic";

    private SourceConfig() {}

    /** Returns a fresh definition so callers cannot mutate a shared instance. */
    public static ConfigDef configDef() {
        ConfigDef.Validator nonBlank = (name, value) -> {
            if (!(value instanceof String text)
                    || text.codePoints().allMatch(c -> Character.isWhitespace(c) || Character.isSpaceChar(c))) {
                throw new ConfigException(name, value, "must not be blank");
            }
        };
        return new ConfigDef()
                .define(STREAM_ARN_CONFIG, ConfigDef.Type.STRING, ConfigDef.NO_DEFAULT_VALUE, nonBlank,
                        ConfigDef.Importance.HIGH, "Source stream ARN.")
                .define(AWS_REGION_CONFIG, ConfigDef.Type.STRING, ConfigDef.NO_DEFAULT_VALUE, nonBlank,
                        ConfigDef.Importance.HIGH, "AWS region of the source stream.")
                .define(DESTINATION_TOPIC_CONFIG, ConfigDef.Type.STRING, ConfigDef.NO_DEFAULT_VALUE, nonBlank,
                        ConfigDef.Importance.HIGH, "Destination Kafka topic.");
    }
}
