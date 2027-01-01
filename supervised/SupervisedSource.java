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

import java.io.IOException;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.net.URISyntaxException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;
import org.apache.kafka.connect.connector.Task;
import org.apache.kafka.connect.errors.ConnectException;
import software.amazon.awssdk.services.dynamodb.streams.DynamoDbStreamsClient;

/** The connector for a supervised test against a disposable table. It is built separately and is never part of the
 * published artifact, whose connector refuses to start.
 *
 * <p>It starts exactly as {@link ConfiguredSource} does, and adds only two guards: the table's name, and a file an
 * operator places beside its JAR, which the submitted connector config must match exactly. */
public class SupervisedSource extends ConfiguredSource {
    static final String APPROVAL = "supervised.properties";
    /** A guard against naming a real table by mistake. */
    static final String TABLE_PREFIX = "ddbkfcon-test-";

    /** The table a stream ARN names. Throws unless it is a test table. */
    static String testTable(String streamArn) {
        StreamsClients.region(streamArn);
        var table = streamArn.split("/")[1];
        if (!table.startsWith(TABLE_PREFIX)) {
            throw new ConnectException("The supervised test uses only tables named " + TABLE_PREFIX + "*");
        }
        return table;
    }

    static DynamoDbStreamsClient testTableClient(String streamArn) {
        testTable(streamArn);
        return counting(StreamsClients.create(streamArn));
    }

    /** Prints how many reads were made, because AWS bills them. The client's own retries are not seen. */
    private static DynamoDbStreamsClient counting(DynamoDbStreamsClient client) {
        var reads = new AtomicLong();
        return (DynamoDbStreamsClient) Proxy.newProxyInstance(DynamoDbStreamsClient.class.getClassLoader(),
                new Class<?>[] {DynamoDbStreamsClient.class}, (proxy, method, arguments) -> {
                    if (method.getName().equals("getRecords") && reads.incrementAndGet() % 1000 == 0) {
                        System.out.println("STREAM READS 1000");
                    }
                    if (method.getName().equals("close")) System.out.println("STREAM READS " + reads.getAndSet(0) % 1000);
                    try {
                        return method.invoke(client, arguments);
                    } catch (InvocationTargetException failure) {
                        throw failure.getCause();
                    }
                });
    }

    static Map<String, String> load(Path file) throws IOException {
        var settings = new Properties();
        try (var reader = Files.newBufferedReader(file)) {
            settings.load(reader);
        }
        return settings.stringPropertyNames().stream().collect(Collectors.toMap(key -> key, settings::getProperty));
    }

    private static void requireApproved(Map<String, String> config) {
        final Map<String, String> approved;
        try {
            approved = load(Path.of(SupervisedSource.class.getProtectionDomain().getCodeSource().getLocation().toURI())
                    .resolveSibling(APPROVAL));
        } catch (IOException | URISyntaxException e) {
            throw new ConnectException("Cannot read the operator's approval, " + APPROVAL, e);
        }
        if (!config.equals(approved)) {
            throw new ConnectException("The submitted connector config differs from the approved " + APPROVAL);
        }
    }

    @Override public void start(Map<String, String> properties) {
        // Checked before anything is created or taken over.
        requireApproved(properties);
        super.start(properties);
    }

    @Override DynamoDbStreamsClient streams(String streamArn) { return testTableClient(streamArn); }
    @Override public Class<? extends Task> taskClass() { return SupervisedTask.class; }

    public static final class SupervisedTask extends ConfiguredTask {
        @Override public void start(Map<String, String> properties) {
            var config = new HashMap<>(properties);
            // Added by Connect and by the connector.
            config.remove("task.class");
            config.remove(FixedSlotAlphaBoundary.SLOT);
            config.remove(FixedSlotAlphaBoundary.GENERATION);
            config.remove(FixedSlotAlphaBoundary.SHARDS);
            requireApproved(config);
            super.start(properties);
        }

        @Override DynamoDbStreamsClient streams(String streamArn) { return testTableClient(streamArn); }
    }
}
