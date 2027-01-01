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
                SourceConfig.STREAM_ARN_CONFIG, "arn:aws:dynamodb:us-east-1:123456789012:table/t/stream/2026-01-01T00:00:00.000",
                SourceConfig.TOPIC_CONFIG, "events", SourceConfig.WITNESS_TOPIC_CONFIG, "witness",
                SourceConfig.LEDGER_TOPIC_CONFIG, "ledger", SourceConfig.LEDGER_ID_CONFIG, "ledger-1",
                SourceConfig.WORKER_FINGERPRINT_CONFIG, "0a".repeat(32)));
    }

    @Test
    public void definesExactlyTheExplicitProperties() {
        assertEquals(Set.of("stream.arn", "topic", "witness.topic", "ledger.topic", "ledger.id", "worker.fingerprint"),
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

    @Test
    public void rejectsMalformedArnsAndFingerprints() {
        for (var arn : new String[] {"arn:example:stream", "arn:aws:dynamodb:us-east-1:123456789012:table/t",
                "arn:aws:dynamodb::123456789012:table/t/stream/x", "arn:aws:kinesis:us-east-1:123456789012:stream/x",
                "arn:aws:dynamodb:us-east-1:123456789012:table/t/stream/x/y"}) {
            var properties = validProperties();
            properties.put(SourceConfig.STREAM_ARN_CONFIG, arn);
            assertThrows(ConfigException.class, () -> SourceConfig.configDef().parse(properties));
        }
        assertEquals(StreamsClients.region("arn:aws-cn:dynamodb:cn-north-1:123456789012:table/t/stream/x"), "cn-north-1");
        for (var fingerprint : new String[] {"0a", "0A".repeat(32), "0a".repeat(33)}) {
            var properties = validProperties();
            properties.put(SourceConfig.WORKER_FINGERPRINT_CONFIG, fingerprint);
            assertThrows(ConfigException.class, () -> SourceConfig.configDef().parse(properties));
        }
    }
}
