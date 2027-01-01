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

import io.github.himgang.ddbkfcon.coordination.LedgerDeployment.Settings;
import io.github.himgang.ddbkfcon.coordination.ShardLedger.Delivery;
import io.github.himgang.ddbkfcon.coordination.ShardLedger.InitialPosition;
import java.lang.reflect.Modifier;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.apache.kafka.common.config.ConfigValue;
import org.apache.kafka.connect.connector.Task;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.storage.OffsetStorageReader;
import org.testng.annotations.Test;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.*;

public class StartupConfigTest {
    private static final String ARN = "arn:aws:dynamodb:us-east-1:000000000000:table/t/stream/2026-01-01T00:00:00.000";
    private static final String BYTES = "org.apache.kafka.connect.converters.ByteArrayConverter";
    private static final Map<String, String> MINIMAL = Map.of("name", "orders", "connector.class", "x", "stream.arn", ARN,
            "topic", "changes", "internal.kafka.bootstrap.servers", "kafka:9092", "exactly.once.support", "required",
            "key.converter", BYTES, "value.converter", BYTES, "producer.override.max.request.size", "8388608");

    @Test
    public void connectDefaultsFillInEverythingElse() {
        assertEquals(StartupConfig.problems(MINIMAL), Map.of());
        var startup = StartupConfig.parse(MINIMAL);
        assertEquals(startup.deployment(), new Settings("orders", ARN, 1, "changes", null, "orders-ddbkfcon-witness",
                "orders-ddbkfcon-ledger", "0", Delivery.EXACTLY_ONCE));
        assertEquals(startup.initialPosition(), InitialPosition.TRIM_HORIZON);
        assertEquals(startup.client(), Map.of("bootstrap.servers", "kafka:9092"));
        assertNull(startup.replication());
    }

    @Test
    public void usesConnectsOwnSettingsAndPassesOnSecurity() {
        var startup = StartupConfig.parse(with(Map.of("tasks.max", "3", "initial.position", "LATEST",
                "internal.kafka.security.protocol", "SSL", "topic.creation.default.replication.factor", "3",
                "topic.creation.default.max.message.bytes", "9000000", "transforms", "", "errors.tolerance", "none",
                "transaction.boundary", "POLL", "value.converter", "ByteArrayConverter")));
        assertEquals(startup.deployment().slotCount(), 3);
        assertEquals(startup.deployment().createdMessageBytes(), "9000000");
        assertEquals(startup.initialPosition(), InitialPosition.LATEST);
        assertEquals(startup.client(), Map.of("bootstrap.servers", "kafka:9092", "security.protocol", "SSL"));
        assertEquals(startup.replication(), Short.valueOf((short) 3));
    }

    @Test
    public void connectsOwnSettingChoosesTheGuarantee() {
        assertEquals(StartupConfig.parse(MINIMAL).deployment().delivery(), Delivery.EXACTLY_ONCE);
        var unset = new HashMap<>(MINIMAL);
        unset.remove("exactly.once.support");
        assertEquals(StartupConfig.parse(unset).deployment().delivery(), Delivery.AT_LEAST_ONCE);
        // Transaction boundaries do not matter to recovery from saved offsets alone.
        assertEquals(StartupConfig.parse(with(Map.of("exactly.once.support", "REQUESTED", "transaction.boundary", "interval",
                "producer.override.max.in.flight.requests.per.connection", "5", "producer.override.enable.idempotence", "true",
                "producer.override.acks", "-1"))).deployment().delivery(), Delivery.AT_LEAST_ONCE);
    }

    @Test
    public void everyUnsafeSettingIsNamed() {
        for (var bad : List.of(Map.of("exactly.once.support", "always"), Map.of("producer.override.acks", "1"),
                Map.of("producer.override.max.in.flight.requests.per.connection", "5"), Map.of("transaction.boundary", "interval"),
                Map.of("key.converter", "org.apache.kafka.connect.json.JsonConverter"), Map.of("transforms", "drop"),
                Map.of("errors.tolerance", "all"), Map.of("producer.override.max.request.size", "1048576"),
                Map.of("topic.creation.default.max.message.bytes", "1"), Map.of("tasks.max", "0"), Map.of("tasks.max", "two"),
                Map.of("initial.position", "latest"), Map.of("stream.arn", "table"), Map.of("topic", "a b"),
                Map.of("topic", "orders-ddbkfcon-ledger"), Map.of("name", "my orders"), Map.of("name", "n".repeat(240)),
                Map.of("internal.kafka.bootstrap.servers", " "), Map.of("topic.creation.default.replication.factor", "0"))) {
            var key = bad.keySet().iterator().next();
            assertEquals(StartupConfig.problems(with(bad)).keySet(), bad.keySet(), bad.toString());
            assertTrue(expectThrows(ConnectException.class, () -> StartupConfig.parse(with(bad))).getMessage().contains(key));
        }
        for (var key : MINIMAL.keySet()) {
            if (List.of("connector.class", "exactly.once.support").contains(key)) continue;
            var missing = new HashMap<>(MINIMAL);
            missing.remove(key);
            assertTrue(expectThrows(ConnectException.class, () -> StartupConfig.parse(missing)).getMessage().contains(key), key);
        }
    }

    @Test
    public void validationReportsProblemsPerSetting() {
        var errors = errors(new Plugin(), with(Map.of("exactly.once.support", "always", "initial.position", "x")));
        assertEquals(errors.keySet(), java.util.Set.of("exactly.once.support", "initial.position"));
        assertEquals(errors(new Plugin(), MINIMAL), Map.of());
        // Connect would fail to convert a text value for its own class and list settings.
        assertTrue(new Plugin().validate(with(Map.of("value.converter", "x", "transforms", "y"))).configValues().stream()
                .filter(value -> List.of("value.converter", "transforms").contains(value.name()))
                .allMatch(value -> value.value() == null && value.errorMessages().size() == 1));
        var missing = new HashMap<>(MINIMAL);
        missing.remove("stream.arn");
        assertEquals(errors(new Plugin(), missing).get("stream.arn").size(), 1);
    }

    /** Connect runs any concrete connector class it finds in the JAR, so this one must never be concrete. */
    @Test
    public void theStartupClassesCannotBeRunFromThePublishedArtifact() {
        assertTrue(Modifier.isAbstract(ConfiguredSource.class.getModifiers()));
        assertTrue(Modifier.isAbstract(ConfiguredSource.ConfiguredTask.class.getModifiers()));
        var failure = expectThrows(ConnectException.class, () -> new DdbSourceConnector().start(MINIMAL));
        assertTrue(failure.getMessage().contains("cannot run safely"), failure.getMessage());
    }

    @Test
    public void aSavedOffsetIsNotAFirstStart() {
        var offsets = mock(OffsetStorageReader.class);
        when(offsets.offsets(any())).thenAnswer(call -> {
            var result = new HashMap<Map<String, String>, Map<String, Object>>();
            List<Map<String, String>> partitions = new ArrayList<>(call.getArgument(0));
            partitions.forEach(partition -> result.put(partition, null));
            if (partitions.size() == 2) result.put(partitions.get(partitions.size() - 1), Map.of("checkpoint", "x"));
            return result;
        });
        ConfiguredSource.requireNoOffsets(offsets, ARN, List.of("one"));
        var failure = expectThrows(ConnectException.class,
                () -> ConfiguredSource.requireNoOffsets(offsets, ARN, List.of("one", "two")));
        assertTrue(failure.getMessage().contains("Saved progress is incomplete"), failure.getMessage());
    }

    private static Map<String, List<String>> errors(ConfiguredSource plugin, Map<String, String> config) {
        return plugin.validate(config).configValues().stream().filter(value -> !value.errorMessages().isEmpty())
                .collect(Collectors.toMap(ConfigValue::name, ConfigValue::errorMessages));
    }

    private static Map<String, String> with(Map<String, String> changes) {
        var result = new HashMap<>(MINIMAL);
        result.putAll(changes);
        return result;
    }

    private static final class Plugin extends ConfiguredSource {
        @Override public Class<? extends Task> taskClass() { return ConfiguredTask.class; }
    }
}
