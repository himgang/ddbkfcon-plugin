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

import java.lang.reflect.Modifier;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.ServiceLoader;
import java.util.Set;
import org.apache.kafka.connect.connector.Connector;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.source.ExactlyOnceSupport;
import org.apache.kafka.connect.source.SourceConnector;
import org.testng.annotations.Test;

public class DdbSourceConnectorTest {
    private final DdbSourceConnector connector = new DdbSourceConnector();

    @Test public void serviceLoaderFindsConnector() {
        assertTrue(ServiceLoader.load(SourceConnector.class).stream()
                .anyMatch(provider -> provider.type().equals(DdbSourceConnector.class)));
    }

    /** Connect also scans the JAR for classes, and would offer users any other connector it finds. */
    @Test public void noOtherConnectorCanBeFound() throws Exception {
        var root = Path.of(DdbSourceConnector.class.getProtectionDomain().getCodeSource().getLocation().toURI());
        var found = new ArrayList<Class<?>>();
        try (var files = Files.walk(root)) {
            for (var file : files.filter(path -> path.toString().endsWith(".class")).toList()) {
                var name = root.relativize(file).toString().replace('/', '.').replaceAll("\\.class$", "");
                var type = Class.forName(name, false, getClass().getClassLoader());
                if (Connector.class.isAssignableFrom(type) && !Modifier.isAbstract(type.getModifiers())) found.add(type);
            }
        }
        assertEquals(found, List.of(DdbSourceConnector.class));
    }

    @Test public void exposesOnlyItsOwnSettings() {
        assertEquals(connector.config().configKeys().keySet(),
                Set.of("stream.arn", "topic", "initial.position", "internal.kafka.bootstrap.servers"));
        assertEquals(connector.taskClass(), DdbSourceTask.class);
        assertEquals(connector.exactlyOnceSupport(Map.of()), ExactlyOnceSupport.SUPPORTED);
    }

    @Test public void versionComesFromTheBuild() {
        assertTrue(connector.version().matches("[0-9]+\\.[0-9]+\\.[0-9]+(-[A-Za-z0-9.]+)?"), connector.version());
        assertEquals(new DdbSourceTask().version(), connector.version());
    }

    @Test public void anIncompleteConfigurationStartsNothing() {
        for (Runnable start : List.<Runnable>of(() -> connector.start(Map.of()), () -> new DdbSourceTask().start(Map.of()))) {
            var failure = expectThrows(ConnectException.class, start::run);
            assertTrue(failure.getMessage().contains("stream.arn is required"), failure.getMessage());
        }
        connector.stop();
    }
}
