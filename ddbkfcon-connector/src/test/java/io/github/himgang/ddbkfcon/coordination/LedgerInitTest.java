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

import static org.testng.Assert.*;

import io.github.himgang.ddbkfcon.coordination.LedgerDeployment.Settings;
import io.github.himgang.ddbkfcon.coordination.LedgerDeployment.Topic;
import io.github.himgang.ddbkfcon.coordination.ShardLedger.Binding;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import org.testng.annotations.Test;

public class LedgerInitTest {
    private static final Settings SETTINGS = new Settings("ddb", "stream", 2, "data", "offsets", "witness", "ledger");
    private static final Map<String, String> COMPACT = Map.of("cleanup.policy", "compact",
            "unclean.leader.election.enable", "false");
    private static final Map<String, String> WORKER = Map.of("bootstrap.servers", "localhost:1",
            "offset.storage.topic", "offsets", "security.protocol", "SSL", "group.id", "connect",
            "key.converter", "converter");
    private static final Map<String, String> CONNECTOR = Map.of("name", "ddb", "stream.arn", "stream",
            "tasks.max", "2", "topic", "data", "witness.topic", "witness", "ledger.topic", "ledger");

    @Test
    public void bindsTheRealClusterAndTopicIds() {
        assertEquals(LedgerDeployment.bind(SETTINGS, "cluster", topics()),
                new Binding("cluster", "ddb", "stream", 2, "id-offsets", "id-witness", "id-ledger", "data"));
    }

    @Test
    public void refusesTopicsThatCouldLoseState() {
        for (var name : new String[]{"offsets", "witness", "ledger"}) {
            assertTopicRejected("cleanup.policy", name, 1, with("cleanup.policy", "compact,delete"));
            assertTopicRejected("cleanup.policy", name, 1, with("cleanup.policy", "delete"));
            assertTopicRejected("unclean", name, 1, with("unclean.leader.election.enable", "true"));
        }
        assertTopicRejected("one partition", "ledger", 2, COMPACT);
        var keepsAll = new HashMap<>(COMPACT);
        keepsAll.putAll(Map.of("cleanup.policy", "delete", "retention.ms", "-1", "retention.bytes", "-1"));
        var topics = topics();
        topics.put("witness", new Topic("id-witness", 3, keepsAll));
        LedgerDeployment.bind(SETTINGS, "cluster", topics);
        assertTopicRejected("cleanup.policy", "offsets", 1, keepsAll);
        assertTopicRejected("cleanup.policy", "ledger", 1, keepsAll);
        assertRejected("must differ", () -> new Settings("ddb", "stream", 2, "data", "offsets", "ledger", "ledger"));
    }

    @Test
    public void refusesADataTopicThatCannotHoldTheLargestEvent() {
        var size = Integer.toString(LedgerDeployment.MAX_MESSAGE_BYTES - 1);
        assertTopicRejected("max.message.bytes", "data", 1, Map.of("max.message.bytes", size));
        assertTopicRejected("max.message.bytes", "data", 1, Map.of());
        assertRejected("must differ", () -> new Settings("ddb", "stream", 2, "ledger", "offsets", "witness", "ledger"));
    }

    @Test
    public void takesSettingsFromTheExistingConfigFiles() {
        assertEquals(LedgerInit.settings(WORKER, CONNECTOR), SETTINGS);
        assertEquals(LedgerInit.clientSettings(WORKER),
                Map.of("bootstrap.servers", "localhost:1", "security.protocol", "SSL"));
        for (var key : CONNECTOR.keySet()) {
            var missing = new HashMap<>(CONNECTOR);
            missing.remove(key);
            assertThrows(IllegalArgumentException.class, () -> LedgerInit.settings(WORKER, missing));
        }
        assertRejected("at least 2", () -> LedgerInit.settings(WORKER, changed("tasks.max", "1")));
        assertRejected("not a number", () -> LedgerInit.settings(WORKER, changed("tasks.max", "two")));
        assertRejected("offsets topic", () -> LedgerInit.settings(WORKER, changed("offsets.storage.topic", "own")));
    }

    @Test
    public void rejectsAmbiguousConfigFiles() throws IOException {
        var file = Files.createTempFile(Path.of("target"), "ledger-init", ".properties");
        try {
            Files.writeString(file, "a=1\nb = two \n");
            assertEquals(LedgerInit.load(file), Map.of("a", "1", "b", "two"));
            Files.writeString(file, "a=1\na=2\n");
            assertRejected("duplicate", () -> loaded(file));
            Files.writeString(file, "a=${file:/x:y}\n");
            assertRejected("provider", () -> loaded(file));
        } finally {
            Files.delete(file);
        }
    }

    @Test
    public void wrongArgumentsAndMissingFilesFailWithoutContactingKafka() {
        assertEquals(run(), 2);
        assertEquals(run("a", "b", "--yes"), 2);
        assertEquals(run("target/no-such-worker", "target/no-such-connector", LedgerInit.CONFIRM), 1);
    }

    private static int run(String... args) {
        var sink = new PrintStream(new ByteArrayOutputStream());
        return LedgerInit.run(args, sink, sink);
    }

    private static void loaded(Path file) {
        try {
            LedgerInit.load(file);
        } catch (IOException e) {
            throw new AssertionError(e);
        }
    }

    private static Map<String, String> changed(String key, String value) {
        var result = new HashMap<>(CONNECTOR);
        result.put(key, value);
        return result;
    }

    private static Map<String, String> with(String key, String value) {
        var result = new HashMap<>(COMPACT);
        result.put(key, value);
        return result;
    }

    private static Map<String, Topic> topics() {
        var result = new HashMap<String, Topic>();
        for (var name : new String[]{"offsets", "witness", "ledger"}) result.put(name, new Topic("id-" + name, 1, COMPACT));
        result.put("data", new Topic("id-data", 1, Map.of("max.message.bytes", Integer.toString(LedgerDeployment.MAX_MESSAGE_BYTES))));
        return result;
    }

    private static void assertTopicRejected(String reason, String name, int partitions, Map<String, String> config) {
        var topics = topics();
        topics.put(name, new Topic("id", partitions, config));
        assertRejected(reason, () -> LedgerDeployment.bind(SETTINGS, "cluster", topics));
    }

    private static void assertRejected(String reason, ThrowingRunnable action) {
        var failure = expectThrows(IllegalArgumentException.class, action);
        assertTrue(failure.getMessage().contains(reason), failure.getMessage());
    }
}
