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
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import software.amazon.awssdk.core.exception.SdkException;
import software.amazon.awssdk.http.apache5.Apache5HttpClient;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.ConditionalCheckFailedException;

/** Writes numbered changes to a disposable test table and journals each one DynamoDB confirmed.
 *
 * <p>Every key gets the changes 1, 2, 3 and so on. Each is conditional on the one before it, so a request that
 * timed out can be repeated without writing twice, and one that arrives late does nothing. The stream must
 * therefore hold every change exactly once, in order for each key. */
public final class TestWriter {
    static final int PAD = 380_000;
    private static final Duration MAX_OUTAGE = Duration.ofMinutes(5);

    private TestWriter() { }

    /** Every tenth change deletes the item. */
    static boolean removes(long change) { return change % 10 == 0; }
    static boolean absentBefore(long change) { return change == 1 || removes(change - 1); }
    /** A few items close to DynamoDB's size limit, in characters that grow when written as JSON. */
    static boolean large(int key, long change) { return key == 0 && change % 100 == 50 + 1; }

    public static void main(String[] args) throws Exception {
        if (args.length != 5) {
            System.err.println("Usage: TestWriter <stream ARN> <new journal file> <keys> <writes per second> <seconds>");
            System.exit(2);
        }
        var table = SupervisedSource.testTable(args[0]);
        int keys = bounded(args[2], 1000);
        int rate = bounded(args[3], 50);
        int seconds = bounded(args[4], 12 * 3600);
        var run = UUID.randomUUID().toString().substring(0, 8);
        try (var client = DynamoDbClient.builder().region(Region.of(StreamsClients.region(args[0])))
                .httpClientBuilder(Apache5HttpClient.builder().connectionTimeout(Duration.ofSeconds(5)))
                // Retries happen below, where an unknown outcome can be told from a conflict.
                .overrideConfiguration(config -> config.apiCallAttemptTimeout(Duration.ofSeconds(10))
                        .apiCallTimeout(Duration.ofSeconds(10)).retryStrategy(retry -> retry.maxAttempts(1))).build();
             var journal = Files.newBufferedWriter(Path.of(args[1]), StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)) {
            journal.write("run " + run + " " + keys + "\n");
            journal.flush();
            var changes = new long[keys];
            long start = System.nanoTime();
            long total = (long) rate * seconds;
            long end = start + Duration.ofSeconds(seconds).toNanos();
            long written = 0;
            for (; written < total && System.nanoTime() < end; written++) {
                long due = start + written * 1_000_000_000L / rate;
                long wait = due - System.nanoTime();
                if (wait > 0) Thread.sleep(Duration.ofNanos(wait).toMillis());
                int key = (int) (written % keys);
                write(client, table, run, key, changes[key] + 1);
                changes[key]++;
                journal.write(key + " " + changes[key] + "\n");
                journal.flush();
            }
            System.out.println("Wrote " + written + " changes to " + keys + " keys of run " + run);
        }
    }

    private static void write(DynamoDbClient client, String table, String run, int key, long change)
            throws InterruptedException, IOException {
        var id = Map.of("id", AttributeValue.fromS(run + "/" + key));
        var absent = absentBefore(change);
        var condition = absent ? "attribute_not_exists(#id)" : "#seq = :before";
        var names = absent ? Map.of("#id", "id") : Map.of("#seq", "seq");
        var values = absent ? null : Map.of(":before", number(change - 1));
        var item = new HashMap<>(id);
        item.put("seq", number(change));
        item.put("at", number(System.currentTimeMillis()));
        if (large(key, change)) item.put("pad", AttributeValue.fromS("\u0001".repeat(PAD)));
        boolean uncertain = false;
        long deadline = System.nanoTime() + MAX_OUTAGE.toNanos();
        for (long pause = 100; ; pause = Math.min(pause * 2, 5_000)) {
            try {
                if (removes(change)) {
                    client.deleteItem(r -> r.tableName(table).key(id).conditionExpression(condition)
                            .expressionAttributeNames(names).expressionAttributeValues(values));
                } else {
                    client.putItem(r -> r.tableName(table).item(item).conditionExpression(condition)
                            .expressionAttributeNames(names).expressionAttributeValues(values));
                }
                return;
            } catch (ConditionalCheckFailedException conflict) {
                // Nothing else writes this run's keys, so an earlier attempt must have succeeded.
                if (uncertain) return;
                throw new IOException("Another writer changed " + id, conflict);
            } catch (SdkException failure) {
                uncertain = true;
                if (System.nanoTime() > deadline) throw failure;
                System.err.println("Retrying change " + change + " of key " + key + ": " + failure.getMessage());
                Thread.sleep(pause);
            }
        }
    }

    private static AttributeValue number(long value) { return AttributeValue.fromN(Long.toString(value)); }

    private static int bounded(String text, int max) {
        int value = Integer.parseInt(text);
        if (value < 1 || value > max) throw new IllegalArgumentException(text + " is not between 1 and " + max);
        return value;
    }
}
