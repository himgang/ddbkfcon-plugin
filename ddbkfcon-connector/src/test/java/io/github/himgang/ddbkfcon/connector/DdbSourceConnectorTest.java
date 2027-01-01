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

import static org.testng.Assert.*;

import java.util.Map;
import java.util.ServiceLoader;
import java.util.Set;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.source.ExactlyOnceSupport;
import org.apache.kafka.connect.source.SourceConnector;
import org.testng.annotations.Test;

public class DdbSourceConnectorTest {
    private static final Map<String, String> VALID = Map.of(
            "stream.arn", "arn:aws:dynamodb:us-east-1:123456789012:table/t/stream/2026-01-01T00:00:00.000",
            "topic", "events", "witness.topic", "witness", "ledger.topic", "ledger", "ledger.id", "ledger-1",
            "worker.fingerprint", "0a".repeat(32));

    private static void failsClosed(Runnable action) {
        ConnectException error = expectThrows(ConnectException.class, action::run);
        assertTrue(error.getMessage().contains("coordination"));
        assertTrue(error.getMessage().contains("checkpointing"));
        assertTrue(error.getMessage().contains("not implemented"));
    }

    @Test
    public void serviceLoaderFindsConnector() {
        assertTrue(ServiceLoader.load(SourceConnector.class).stream()
                .anyMatch(provider -> provider.type().equals(DdbSourceConnector.class)));
    }

    @Test
    public void connectorLifecycleFailsClosed() {
        DdbSourceConnector connector = new DdbSourceConnector();
        assertEquals(connector.version(), "0.1.0-SNAPSHOT");
        assertEquals(connector.taskClass(), DdbSourceTask.class);
        failsClosed(() -> connector.taskConfigs(1));
        failsClosed(() -> connector.start(VALID));
        failsClosed(() -> connector.start(Map.of()));
        failsClosed(() -> connector.taskConfigs(0));
        assertEquals(connector.exactlyOnceSupport(VALID), ExactlyOnceSupport.UNSUPPORTED);
        connector.stop();
        connector.stop();
        failsClosed(() -> connector.start(VALID));
        failsClosed(() -> connector.taskConfigs(1));
    }

    @Test
    public void taskLifecycleFailsClosed() {
        DdbSourceTask task = new DdbSourceTask();
        assertEquals(task.version(), "0.1.0-SNAPSHOT");
        failsClosed(task::poll);
        failsClosed(() -> task.start(VALID));
        failsClosed(task::poll);
        task.stop();
        task.stop();
        failsClosed(task::poll);
    }

    @Test
    public void connectorExposesRealIndependentConfig() {
        DdbSourceConnector connector = new DdbSourceConnector();
        assertEquals(connector.config().configKeys().keySet(),
                Set.of("stream.arn", "topic", "witness.topic", "ledger.topic", "ledger.id", "worker.fingerprint"));
        assertEquals(connector.config().parse(VALID), VALID);
        assertThrows(ConfigException.class, () -> connector.config().parse(Map.of()));
        assertNotSame(connector.config(), connector.config());
    }
}
