/*
 * Copyright 2026 The ddbkfcon contributors
 * Licensed under the Apache License, Version 2.0.
 * You may obtain a copy at https://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.himgang.ddbkfcon;

import static org.testng.Assert.*;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import io.github.himgang.ddbkfcon.connector.SourcePositionCodec;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.kafka.connect.json.JsonConverter;
import org.testng.annotations.Test;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.http.apache.ApacheHttpClient;
import software.amazon.awssdk.http.apache.ProxyConfiguration;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.dynamodb.model.ShardIteratorType;
import software.amazon.awssdk.services.dynamodb.streams.DynamoDbStreamsClient;

/** SDK wire decoding and factory integration against a synthetic loopback endpoint, not DynamoDB Local. */
public class SourceRecordSdkProtocolTest {
    @Test public void sdkWireRecordsThroughFactory() throws Exception {
        String arn = "arn:aws:dynamodb:us-east-1:123456789012:table/t/stream/2026-01-01T00:00:00.000";
        String shard = "shard-002", parent = "shard-001";
        HttpServer server = null;
        HttpServer proxy = null;
        var proxyHits = new AtomicInteger();
        List<String> requests = new CopyOnWriteArrayList<>();
        List<String> bodies = new CopyOnWriteArrayList<>();
        String oldHost = System.getProperty("http.proxyHost");
        String oldPort = System.getProperty("http.proxyPort");
        String oldNonProxy = System.getProperty("http.nonProxyHosts");
        try {
        server = HttpServer.create(new InetSocketAddress(InetAddress.getByName("127.0.0.1"), 0), 0);
        proxy = HttpServer.create(new InetSocketAddress(InetAddress.getByName("127.0.0.1"), 0), 0);
        proxy.createContext("/", exchange -> { proxyHits.incrementAndGet(); exchange.sendResponseHeaders(502, -1); exchange.close(); });
        proxy.start();
        System.setProperty("http.proxyHost", "127.0.0.1");
        System.setProperty("http.proxyPort", Integer.toString(proxy.getAddress().getPort()));
        System.setProperty("http.nonProxyHosts", "");
        // Positive control: prove the sentinel is reachable and counts proxied requests.
        var probe = (java.net.HttpURLConnection) URI.create("http://127.0.0.1/").toURL().openConnection(
                new java.net.Proxy(java.net.Proxy.Type.HTTP, new InetSocketAddress("127.0.0.1", proxy.getAddress().getPort())));
        probe.setConnectTimeout(2000); probe.setReadTimeout(2000);
        try { assertEquals(probe.getResponseCode(), 502); } finally { probe.disconnect(); }
        assertEquals(proxyHits.getAndSet(0), 1);
        server.createContext("/", exchange -> {
            String target = exchange.getRequestHeaders().getFirst("X-Amz-Target");
            requests.add(target);
            bodies.add(new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
            String body;
            if (target.endsWith("DescribeStream")) {
                body = "{\"StreamDescription\":{\"StreamArn\":\"" + arn + "\",\"StreamStatus\":\"ENABLED\",\"StreamViewType\":\"NEW_AND_OLD_IMAGES\",\"Shards\":[{\"ShardId\":\"" + parent + "\",\"SequenceNumberRange\":{\"StartingSequenceNumber\":\"1\",\"EndingSequenceNumber\":\"9\"}},{\"ShardId\":\"" + shard + "\",\"ParentShardId\":\"" + parent + "\",\"SequenceNumberRange\":{\"StartingSequenceNumber\":\"10\"}}]}}";
            } else if (target.endsWith("GetShardIterator")) {
                body = "{\"ShardIterator\":\"iterator\"}";
            } else if (target.endsWith("GetRecords")) {
                body = "{\"Records\":[" + record("INSERT", "10", null, "one") + "," + record("MODIFY", "11", "one", "two") + "," + record("REMOVE", "12", "two", null) + "],\"NextShardIterator\":\"next\"}";
            } else {
                exchange.sendResponseHeaders(400, -1); exchange.close(); return;
            }
            byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "application/x-amz-json-1.0");
            exchange.sendResponseHeaders(200, bytes.length);
            try (var out = exchange.getResponseBody()) { out.write(bytes); }
        });
        server.start();
        try (var client = DynamoDbStreamsClient.builder().region(Region.US_EAST_1)
                .credentialsProvider(StaticCredentialsProvider.create(AwsBasicCredentials.create("fake", "fake")))
                .endpointOverride(URI.create("http://127.0.0.1:" + server.getAddress().getPort()))
                .httpClientBuilder(ApacheHttpClient.builder()
                        .connectionTimeout(Duration.ofSeconds(2)).socketTimeout(Duration.ofSeconds(2))
                        .connectionAcquisitionTimeout(Duration.ofSeconds(2))
                        .proxyConfiguration(ProxyConfiguration.builder().useSystemPropertyValues(false)
                                .useEnvironmentVariableValues(false).build()))
                .overrideConfiguration(c -> c.apiCallAttemptTimeout(Duration.ofSeconds(3)).apiCallTimeout(Duration.ofSeconds(5)))
                .build()) {
            var description = client.describeStream(r -> r.streamArn(arn)).streamDescription();
            assertEquals(description.shards().get(1).parentShardId(), parent);
            assertEquals(description.shards().get(1).shardId(), shard);
            String iterator = client.getShardIterator(r -> r.streamArn(arn).shardId(shard).shardIteratorType(ShardIteratorType.TRIM_HORIZON)).shardIterator();
            var records = client.getRecords(r -> r.shardIterator(iterator)).records();
            assertEquals(records.size(), 3);
            var factory = new ConnectSourceRecordFactory();
            var keyConverter = new JsonConverter(); keyConverter.configure(Map.of("schemas.enable", false), true);
            var valueConverter = new JsonConverter(); valueConverter.configure(Map.of("schemas.enable", false), false);
            List<String> operations = List.of("c", "u", "d");
            List<String> sequences = List.of("10", "11", "12");
            String[] before = {null, "one", "two"}, after = {"one", "two", null};
            for (int i = 0; i < records.size(); i++) {
                var input = records.get(i);
                var output = factory.create("topic", arn, shard, input);
                assertEquals(SourcePositionCodec.decodePartition(output.sourcePartition()), new SourcePositionCodec.Partition(arn, shard));
                assertEquals(SourcePositionCodec.decodeOffset(output.sourceOffset()), new SourcePositionCodec.Offset(sequences.get(i)));
                var key = (Map<?, ?>) output.key(); var value = (Map<?, ?>) output.value();
                assertEquals(key.get("stream_id"), arn);
                assertEquals(input.eventID(), List.of("id-10", "id-11", "id-12").get(i));
                assertEquals(((Map<?, ?>) value.get("source")).get("event_id"), List.of("id-10", "id-11", "id-12").get(i));
                assertEquals(((Map<?, ?>) value.get("source")).get("sequence_number"), sequences.get(i));
                assertEquals(value.get("op"), operations.get(i));
                checkImage(value.get("before"), before[i]); checkImage(value.get("after"), after[i]);
                assertEquals(keyConverter.toConnectData("topic", keyConverter.fromConnectData("topic", null, key)).value(), key);
                assertEquals(valueConverter.toConnectData("topic", valueConverter.fromConnectData("topic", null, value)).value(), value);
            }
            assertEquals(requests, List.of("DynamoDBStreams_20120810.DescribeStream", "DynamoDBStreams_20120810.GetShardIterator", "DynamoDBStreams_20120810.GetRecords"));
            var json = new ObjectMapper();
            assertEquals(json.readTree(bodies.get(0)), json.readTree("{\"StreamArn\":\"" + arn + "\"}"));
            assertEquals(json.readTree(bodies.get(1)), json.readTree("{\"StreamArn\":\"" + arn + "\",\"ShardId\":\"" + shard + "\",\"ShardIteratorType\":\"TRIM_HORIZON\"}"));
            assertEquals(json.readTree(bodies.get(2)), json.readTree("{\"ShardIterator\":\"iterator\"}"));
            assertEquals(proxyHits.get(), 0, "SDK must not send requests through the sentinel proxy");
        }
        } finally {
            if (server != null) server.stop(0);
            if (proxy != null) proxy.stop(0);
            restoreProperty("http.proxyHost", oldHost);
            restoreProperty("http.proxyPort", oldPort);
            restoreProperty("http.nonProxyHosts", oldNonProxy);
        }
    }
    private static void restoreProperty(String key, String value) {
        if (value == null) System.clearProperty(key); else System.setProperty(key, value);
    }
    private static void checkImage(Object image, String expected) {
        if (expected == null) { assertNull(image); return; }
        var fields = (Map<?, ?>) image;
        assertEquals(((Map<?, ?>) fields.get("pk")).get("data"), "key");
        assertEquals(((Map<?, ?>) fields.get("v")).get("data"), expected);
    }
    private static String record(String op, String seq, String oldValue, String newValue) {
        return "{\"eventID\":\"id-" + seq + "\",\"eventName\":\"" + op + "\",\"eventVersion\":\"1.1\",\"eventSource\":\"aws:dynamodb\",\"awsRegion\":\"us-east-1\",\"dynamodb\":{\"Keys\":{\"pk\":{\"S\":\"key\"}},\"SequenceNumber\":\"" + seq + "\",\"StreamViewType\":\"NEW_AND_OLD_IMAGES\"" + image("OldImage", oldValue) + image("NewImage", newValue) + "}}";
    }
    private static String image(String name, String value) {
        return value == null ? "" : ",\"" + name + "\":{\"pk\":{\"S\":\"key\"},\"v\":{\"S\":\"" + value + "\"}}";
    }
}
