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

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertThrows;

import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import org.apache.kafka.common.config.ConfigException;
import org.testng.annotations.Test;

public class SourceConfigTest {
    private static Map<String, String> validProperties() {
        return new HashMap<>(Map.of(
                SourceConfig.STREAM_ARN_CONFIG, "arn:example:stream",
                SourceConfig.AWS_REGION_CONFIG, "us-east-1",
                SourceConfig.DESTINATION_TOPIC_CONFIG, "events"));
    }

    @Test
    public void definesExactlyThreeExplicitProperties() {
        assertEquals(Set.of("stream.arn", "aws.region", "destination.topic"),
                SourceConfig.configDef().configKeys().keySet());
    }

    @Test
    public void acceptsValidProperties() {
        assertEquals(validProperties(), SourceConfig.configDef().parse(validProperties()));
    }

    @Test
    public void rejectsEveryMissingOrBlankProperty() {
        for (String key : validProperties().keySet()) {
            Map<String, String> properties = validProperties();
            properties.remove(key);
            assertThrows(ConfigException.class, () -> SourceConfig.configDef().parse(properties));
            for (String invalid : new String[] {"", "   ", "\t\n", "\u2003", "\u00a0"}) {
                properties.put(key, invalid);
                assertThrows(ConfigException.class, () -> SourceConfig.configDef().parse(properties));
            }
            properties.put(key, null);
            assertThrows(ConfigException.class, () -> SourceConfig.configDef().parse(properties));
        }
    }
}
