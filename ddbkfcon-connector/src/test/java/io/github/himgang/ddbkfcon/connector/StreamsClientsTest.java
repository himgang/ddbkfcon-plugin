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

import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
import org.testng.annotations.Test;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.services.dynamodb.model.LimitExceededException;

/** The configured client against a loopback server. No AWS endpoint or real credential is used. */
public class StreamsClientsTest {
    private static final String ARN = "arn:aws:dynamodb:eu-west-1:123456789012:table/t/stream/2026-01-01T00:00:00.000";

    @Test
    public void signsForTheStreamsRegionRetriesAndGivesUpOnAStalledServer() throws Exception {
        var authorizations = new CopyOnWriteArrayList<String>();
        var replies = new CopyOnWriteArrayList<>(List.of("limit", "ok", "limit", "limit", "limit"));
        var server = HttpServer.create(new InetSocketAddress(InetAddress.getByName("127.0.0.1"), 0), 0);
        var threads = Executors.newCachedThreadPool();
        server.setExecutor(threads);
        server.createContext("/", exchange -> {
            authorizations.add(exchange.getRequestHeaders().getFirst("Authorization"));
            exchange.getRequestBody().readAllBytes();
            var reply = replies.isEmpty() ? "stall" : replies.removeFirst();
            if (reply.equals("stall")) {
                try {
                    Thread.sleep(5_000);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            byte[] body = (reply.equals("ok") ? "{\"Records\":[],\"NextShardIterator\":\"next\"}"
                    : "{\"__type\":\"LimitExceededException\",\"message\":\"slow down\"}").getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "application/x-amz-json-1.0");
            exchange.sendResponseHeaders(reply.equals("ok") ? 200 : 400, body.length);
            try (var out = exchange.getResponseBody()) { out.write(body); }
        });
        server.start();
        var endpoint = URI.create("http://127.0.0.1:" + server.getAddress().getPort());
        var credentials = StaticCredentialsProvider.create(AwsBasicCredentials.create("fake", "fake"));
        // Only the stalled request may depend on time, so a slow machine cannot use up the scripted replies.
        try (var client = StreamsClients.create(ARN, endpoint, credentials, StreamsClients.ATTEMPT_TIMEOUT,
                StreamsClients.CALL_TIMEOUT);
             var impatient = StreamsClients.create(ARN, endpoint, credentials, Duration.ofMillis(300),
                     Duration.ofSeconds(2))) {
            assertEquals(client.getRecords(r -> r.shardIterator("i")).nextShardIterator(), "next");
            assertEquals(authorizations.size(), 2);
            expectThrows(LimitExceededException.class, () -> client.getRecords(r -> r.shardIterator("i")));
            assertEquals(authorizations.size(), 5);
            // Every later request stalls; the client must return instead of holding the task.
            expectThrows(SdkClientException.class, () -> impatient.getRecords(r -> r.shardIterator("i")));
        } finally {
            server.stop(0);
            threads.shutdownNow();
        }
        assertTrue(authorizations.stream().allMatch(header -> header.contains("/eu-west-1/dynamodb/")), authorizations.toString());
    }

    @Test
    public void aFailedRenewalIsAnOutageButMissingCredentialsAreNot() throws Exception {
        var server = HttpServer.create(new InetSocketAddress(InetAddress.getByName("127.0.0.1"), 0), 0);
        server.createContext("/", exchange -> {
            exchange.getRequestBody().readAllBytes();
            byte[] body = "{\"Records\":[],\"NextShardIterator\":\"next\"}".getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "application/x-amz-json-1.0");
            exchange.sendResponseHeaders(200, body.length);
            try (var out = exchange.getResponseBody()) { out.write(body); }
        });
        server.start();
        var endpoint = URI.create("http://127.0.0.1:" + server.getAddress().getPort());
        // What the SDK's provider for credential_process throws.
        var available = new AtomicBoolean();
        AwsCredentialsProvider credentials = () -> {
            if (!available.get()) throw new IllegalStateException("Failed to refresh process-based credentials.");
            return AwsBasicCredentials.create("fake", "fake");
        };
        try (var client = StreamsClients.create(ARN, endpoint, credentials, StreamsClients.ATTEMPT_TIMEOUT,
                StreamsClients.CALL_TIMEOUT)) {
            var missing = expectThrows(SdkClientException.class, () -> client.getRecords(r -> r.shardIterator("i")));
            assertFalse(missing.getCause() instanceof IOException);
            available.set(true);
            client.getRecords(r -> r.shardIterator("i"));
            available.set(false);
            var outage = expectThrows(SdkClientException.class, () -> client.getRecords(r -> r.shardIterator("i")));
            assertTrue(outage.getCause() instanceof IOException);
            available.set(true);
            assertEquals(client.getRecords(r -> r.shardIterator("i")).nextShardIterator(), "next");
        } finally {
            server.stop(0);
        }
    }
}
