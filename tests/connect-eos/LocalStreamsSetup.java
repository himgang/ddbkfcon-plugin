/* Copyright 2026 The ddbkfcon contributors. Licensed under the Apache License, Version 2.0. */
package fixture;

import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.http.apache5.Apache5HttpClient;
import software.amazon.awssdk.http.apache5.ProxyConfiguration;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.*;
import software.amazon.awssdk.services.dynamodb.streams.DynamoDbStreamsClient;

/** Test-only setup client; invoke only from the isolated runner. */
public final class LocalStreamsSetup {
    private static final String TABLE = "isolated_connect_stream_test";
    private static Apache5HttpClient.Builder http() {
        return Apache5HttpClient.builder().connectionTimeout(Duration.ofSeconds(2)).socketTimeout(Duration.ofSeconds(3))
            .proxyConfiguration(ProxyConfiguration.builder().useEnvironmentVariableValues(false).useSystemPropertyValues(false).build());
    }
    public static void main(String[] args) throws Exception {
        if (args.length != 2 || !(args[0].equals("setup") || args[0].equals("delete")))
            throw new IllegalArgumentException("usage: setup|delete port");
        String outer = System.getenv("OFFSET_IT_OUTSIDE_NETNS");
        String current = Files.readSymbolicLink(Path.of("/proc/self/ns/net")).toString();
        if (outer == null || !outer.matches("net:\\[\\d+\\]") || outer.equals(current)
                || !"yes".equals(System.getenv("LOCAL_STREAMS_ISOLATED")))
            throw new IllegalStateException("Use the isolated test runner");
        var interfaces = Collections.list(java.net.NetworkInterface.getNetworkInterfaces());
        if (interfaces.size() != 1 || !interfaces.get(0).isLoopback())
            throw new IllegalStateException("Expected loopback only");
        int port = Integer.parseInt(args[1]);
        if (port < 1024 || port > 65535) throw new IllegalArgumentException("port");
        URI endpoint = URI.create("http://127.0.0.1:" + port);
        var creds = StaticCredentialsProvider.create(AwsBasicCredentials.create("fake", "fake"));
        try (var db = DynamoDbClient.builder().region(Region.US_EAST_1).credentialsProvider(creds)
                    .endpointOverride(endpoint).httpClientBuilder(http())
                    .overrideConfiguration(c -> c.apiCallTimeout(Duration.ofSeconds(10)).apiCallAttemptTimeout(Duration.ofSeconds(5))).build();
             var streams = DynamoDbStreamsClient.builder().region(Region.US_EAST_1).credentialsProvider(creds)
                    .endpointOverride(endpoint).httpClientBuilder(http())
                    .overrideConfiguration(c -> c.apiCallTimeout(Duration.ofSeconds(10)).apiCallAttemptTimeout(Duration.ofSeconds(5))).build()) {
            if (args[0].equals("delete")) {
                db.deleteItem(r -> r.tableName(TABLE).key(Map.of("pk", AttributeValue.fromS("key"))));
                String arn = db.describeTable(r -> r.tableName(TABLE)).table().latestStreamArn();
                var desc = streams.describeStream(r -> r.streamArn(arn)).streamDescription();
                if (desc.lastEvaluatedShardId() != null || desc.shards().size() != 1) throw new IllegalStateException("Expected one shard");
                String shard = desc.shards().get(0).shardId();
                String it = streams.getShardIterator(r -> r.streamArn(arn).shardId(shard).shardIteratorType(ShardIteratorType.TRIM_HORIZON)).shardIterator();
                var all = new java.util.ArrayList<software.amazon.awssdk.services.dynamodb.model.Record>();
                long until = System.nanoTime() + Duration.ofSeconds(20).toNanos();
                while (all.size() < 3 && System.nanoTime() < until) {
                    var page = streams.getRecords(GetRecordsRequest.builder().shardIterator(it).build());
                    all.addAll(page.records()); it = Objects.requireNonNull(page.nextShardIterator());
                    if (all.size() < 3) Thread.sleep(200);
                }
                if (all.size() != 3 || !all.stream().map(r -> r.eventNameAsString()).toList().equals(List.of("INSERT", "MODIFY", "REMOVE"))) throw new IllegalStateException("Unexpected stream events");
                System.out.println("DELETE\t" + Objects.requireNonNull(all.get(2).dynamodb().sequenceNumber()));
                return;
            }
            db.createTable(r -> r.tableName(TABLE)
                .attributeDefinitions(a -> a.attributeName("pk").attributeType(ScalarAttributeType.S))
                .keySchema(k -> k.attributeName("pk").keyType(KeyType.HASH)).billingMode(BillingMode.PAY_PER_REQUEST)
                .streamSpecification(s -> s.streamEnabled(true).streamViewType(StreamViewType.NEW_AND_OLD_IMAGES)));
            String arn = Objects.requireNonNull(db.describeTable(r -> r.tableName(TABLE)).table().latestStreamArn());
            var description = streams.describeStream(r -> r.streamArn(arn)).streamDescription();
            if (!arn.equals(description.streamArn()) || description.lastEvaluatedShardId() != null
                    || description.shards().size() != 1) throw new IllegalStateException("Expected exactly one shard");
            String shard = description.shards().get(0).shardId();
            db.putItem(r -> r.tableName(TABLE).item(item("one")));
            db.putItem(r -> r.tableName(TABLE).item(item("two")));
            String iterator = streams.getShardIterator(r -> r.streamArn(arn).shardId(shard)
                .shardIteratorType(ShardIteratorType.TRIM_HORIZON)).shardIterator();
            var records = new java.util.ArrayList<software.amazon.awssdk.services.dynamodb.model.Record>();
            long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
            while (records.size() < 2 && System.nanoTime() < deadline) {
                var page = streams.getRecords(GetRecordsRequest.builder().shardIterator(iterator).build());
                records.addAll(page.records()); iterator = Objects.requireNonNull(page.nextShardIterator());
                if (records.size() < 2) Thread.sleep(200);
            }
            if (records.size() != 2 || !records.stream().map(r -> r.eventNameAsString()).toList().equals(List.of("INSERT", "MODIFY")))
                throw new IllegalStateException("Expected exactly INSERT, MODIFY");
            String first = Objects.requireNonNull(records.get(0).dynamodb().sequenceNumber());
            String second = Objects.requireNonNull(records.get(1).dynamodb().sequenceNumber());
            if (first.equals(second)) throw new IllegalStateException("Sequences must be distinct");
            System.out.println("ARN\t" + arn + "\nSHARD\t" + shard + "\nINSERT\t" + first + "\nMODIFY\t" + second);
        }
    }
    private static Map<String, AttributeValue> item(String value) {
        return Map.of("pk", AttributeValue.fromS("key"), "v", AttributeValue.fromS(value));
    }
}
