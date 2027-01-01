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

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import org.apache.kafka.connect.errors.ConnectException;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class RunningWorkerTest {
    private static final String MAIN = "org.apache.kafka.connect.cli.ConnectDistributed ";
    private static final Instant STARTED = Instant.parse("2026-01-01T00:00:00Z");
    private Path directory;
    private Path settings;
    private Path worker;
    private Path plugin;

    @BeforeMethod
    public void setUp() throws IOException {
        directory = Files.createTempDirectory(Path.of("target").toAbsolutePath(), "running-worker");
        settings = Files.writeString(directory.resolve("worker.properties"), "group.id=g\n");
        Files.setLastModifiedTime(settings, FileTime.from(STARTED));
        worker = Files.writeString(directory.resolve("worker.jar"), "worker");
        plugin = Files.writeString(directory.resolve("plugin.jar"), "plugin");
    }

    @Test
    public void readsTheLaunchSettingsAndFingerprintsTheJars() throws IOException {
        var launch = inspect(MAIN + settings);
        assertEquals(launch.settings(), Map.of("group.id", "g"));
        assertEquals(launch.fingerprint(), RunningWorker.fingerprint(List.of(worker), List.of(plugin)));

        // Same names and contents elsewhere match; any other change does not.
        var copy = Files.createDirectory(directory.resolve("copy"));
        assertEquals(RunningWorker.fingerprint(List.of(Files.copy(worker, copy.resolve("worker.jar"))), List.of(plugin)),
                launch.fingerprint());
        assertNotEquals(RunningWorker.fingerprint(List.of(plugin), List.of(worker)), launch.fingerprint());
        assertNotEquals(RunningWorker.fingerprint(List.of(worker, plugin), List.of(plugin)), launch.fingerprint());
        Files.writeString(plugin, "patched");
        assertNotEquals(inspect(MAIN + settings).fingerprint(), launch.fingerprint());
    }

    @Test
    public void rejectsLaunchesItCannotAccountFor() throws IOException {
        for (var command : new String[] {null, "", MAIN.trim(), "org.apache.kafka.connect.cli.ConnectStandalone " + settings,
                MAIN + settings + " --override", MAIN + directory.resolve("missing")}) {
            assertThrows(ConnectException.class, () -> inspect(command));
        }
        assertThrows(ConnectException.class, () -> RunningWorker.workerJars(worker + ":" + directory));
        assertEquals(RunningWorker.workerJars(worker + "::" + directory.resolve("missing.jar")), List.of(worker));
        Files.setLastModifiedTime(settings, FileTime.from(STARTED.plusSeconds(3)));
        assertThrows(ConnectException.class, () -> inspect(MAIN + settings));
        // This test does not run inside a worker.
        assertThrows(ConnectException.class, RunningWorker::current);
        assertThrows(ConnectException.class, RunningWorker::current);
    }

    private RunningWorker.Launch inspect(String command) {
        return RunningWorker.inspect(command, STARTED, List.of(worker), List.of(plugin));
    }
}
