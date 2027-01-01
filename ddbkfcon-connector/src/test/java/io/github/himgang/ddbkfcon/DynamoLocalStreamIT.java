/* Copyright 2026 The ddbkfcon contributors. Licensed under the Apache License, Version 2.0. */
package io.github.himgang.ddbkfcon;

import static org.testng.Assert.*;
import io.github.himgang.ddbkfcon.connector.ShardIteratorRequestFactory;
import io.github.himgang.ddbkfcon.connector.SourcePositionCodec;
import io.github.himgang.ddbkfcon.connector.StreamsPageDecoder;
import java.net.URI;
import java.time.Duration;
import java.util.*;
import org.apache.kafka.connect.json.JsonConverter;
import org.testng.annotations.Test;
import software.amazon.awssdk.auth.credentials.*;
import software.amazon.awssdk.http.apache.*;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.*;
import software.amazon.awssdk.services.dynamodb.streams.DynamoDbStreamsClient;

/** Opt-in emulator integration; never run against AWS or an existing service. */
public class DynamoLocalStreamIT {
 @Test public void localStreamToConnectJson() throws Exception {
  assertEquals(System.getenv("DDB_ISOLATED_TEST"), "yes", "Use isolated namespace wrapper only");
  String original = System.getenv("DDB_ORIGINAL_NS");
  String current = java.nio.file.Files.readSymbolicLink(java.nio.file.Path.of("/proc/self/ns/net")).toString();
  assertNotNull(original, "Missing original namespace");
  assertNotEquals(current, original, "Refusing original namespace");
  var interfaces = Collections.list(java.net.NetworkInterface.getNetworkInterfaces());
  assertEquals(interfaces.size(), 1, "Expected only loopback");
  assertTrue(interfaces.get(0).isLoopback());
  int port = Integer.parseInt(Objects.requireNonNull(System.getenv("DDB_TEST_PORT")));
  assertTrue(port >= 1024 && port <= 65535);
  URI endpoint = URI.create("http://127.0.0.1:" + port);
  var creds = StaticCredentialsProvider.create(AwsBasicCredentials.create("fake", "fake"));
  var http = ApacheHttpClient.builder().connectionTimeout(Duration.ofSeconds(2)).socketTimeout(Duration.ofSeconds(3))
   .proxyConfiguration(ProxyConfiguration.builder().useEnvironmentVariableValues(false).useSystemPropertyValues(false).build());
  try (var db = DynamoDbClient.builder().region(Region.US_EAST_1).credentialsProvider(creds).endpointOverride(endpoint).httpClientBuilder(http).build();
       var streams = DynamoDbStreamsClient.builder().region(Region.US_EAST_1).credentialsProvider(creds).endpointOverride(endpoint)
        .httpClientBuilder(ApacheHttpClient.builder().connectionTimeout(Duration.ofSeconds(2)).socketTimeout(Duration.ofSeconds(3))
         .proxyConfiguration(ProxyConfiguration.builder().useEnvironmentVariableValues(false).useSystemPropertyValues(false).build())).build()) {
   String table = "isolated_stream_test";
   db.createTable(r -> r.tableName(table).attributeDefinitions(a -> a.attributeName("pk").attributeType(ScalarAttributeType.S))
    .keySchema(k -> k.attributeName("pk").keyType(KeyType.HASH)).billingMode(BillingMode.PAY_PER_REQUEST)
    .streamSpecification(s -> s.streamEnabled(true).streamViewType(StreamViewType.NEW_AND_OLD_IMAGES)));
   String arn = db.describeTable(r -> r.tableName(table)).table().latestStreamArn();
   assertNotNull(arn);
   db.putItem(r -> r.tableName(table).item(item("one")));
   db.putItem(r -> r.tableName(table).item(item("two")));
   db.deleteItem(r -> r.tableName(table).key(Map.of("pk", AttributeValue.fromS("key"))));
   var description = streams.describeStream(r -> r.streamArn(arn));
   var shardPage = StreamsPageDecoder.describe(description, arn, null);
   assertEquals(shardPage.shardsPresent(), description.streamDescription().hasShards());
   assertEquals(shardPage.identityVerified(), description.streamDescription().streamArn() != null);
   assertEquals(shardPage.streamStatus(), description.streamDescription().streamStatusAsString());
   var shards = shardPage.shards();
   assertEquals(shards.size(), 1);
   String shard = shards.get(0).shardId();
   var partition = new SourcePositionCodec.Partition(arn, shard);
   var start = ShardIteratorRequestFactory.startAtTrimHorizon(partition);
   assertEquals(start.streamArn(), arn); assertEquals(start.shardId(), shard);
   assertEquals(start.shardIteratorType(), ShardIteratorType.TRIM_HORIZON);
   assertNull(start.sequenceNumber());
   String iterator = streams.getShardIterator(start).shardIterator();
   List<software.amazon.awssdk.services.dynamodb.model.Record> records = new ArrayList<>();
   long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
   while (records.size() < 3 && System.nanoTime() < deadline) {
    final String next = iterator;
    var response = streams.getRecords(r -> r.shardIterator(next));
    var page = StreamsPageDecoder.records(response);
    assertEquals(page.recordsPresent(), response.hasRecords());
    records.addAll(page.records()); iterator = page.nextIterator();
    if (records.size() < 3) Thread.sleep(200);
   }
   assertEquals(records.size(), 3);
   assertEquals(records.stream().map(r -> r.eventNameAsString()).toList(), List.of("INSERT", "MODIFY", "REMOVE"));
   String firstSequence = Objects.requireNonNull(records.get(0).dynamodb().sequenceNumber());
   var resume = ShardIteratorRequestFactory.resumeAfter(partition, new SourcePositionCodec.Offset(firstSequence));
   assertEquals(resume.streamArn(), arn); assertEquals(resume.shardId(), shard);
   assertEquals(resume.shardIteratorType(), ShardIteratorType.AFTER_SEQUENCE_NUMBER);
   assertEquals(resume.sequenceNumber(), firstSequence);
   String resumedIterator = streams.getShardIterator(resume).shardIterator();
   List<software.amazon.awssdk.services.dynamodb.model.Record> resumed = new ArrayList<>();
   long resumeDeadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
   while (resumed.isEmpty() && System.nanoTime() < resumeDeadline) {
    assertNotNull(resumedIterator, "Resume iterator ended before a record arrived");
    var response = streams.getRecords(GetRecordsRequest.builder().shardIterator(resumedIterator).limit(1).build());
    resumed.addAll(response.records()); resumedIterator = response.nextShardIterator();
    if (resumed.isEmpty()) Thread.sleep(200);
   }
   assertEquals(resumed.size(), 1, "Timed out waiting for resumed record");
   assertEquals(resumed.get(0), records.get(1), "Resume must return the exact observed second record");
   var factory = new ConnectSourceRecordFactory();
   var keyJson = new JsonConverter(); keyJson.configure(Map.of("schemas.enable", false), true);
   var valueJson = new JsonConverter(); valueJson.configure(Map.of("schemas.enable", false), false);
   String[] before = {null,"one","two"}, after = {"one","two",null};
   Set<String> sequences = new HashSet<>();
   for (int i=0; i<3; i++) {
    var in = records.get(i); String seq = in.dynamodb().sequenceNumber();
    assertNotNull(seq); assertTrue(sequences.add(seq));
    var out = factory.create("topic", arn, shard, in);
    assertEquals(SourcePositionCodec.decodePartition(out.sourcePartition()), new SourcePositionCodec.Partition(arn, shard));
    assertEquals(SourcePositionCodec.decodeOffset(out.sourceOffset()), new SourcePositionCodec.Offset(seq));
    var key = (Map<?,?>)out.key(); var value = (Map<?,?>)out.value();
    assertEquals(key.get("stream_id"), arn);
    assertEquals(((Map<?,?>)value.get("source")).get("sequence_number"), seq);
    assertEquals(value.get("op"), List.of("c","u","d").get(i));
    checkImage(value.get("before"), before[i]); checkImage(value.get("after"), after[i]);
    assertEquals(keyJson.toConnectData("topic", keyJson.fromConnectData("topic", null, key)).value(), key);
    assertEquals(valueJson.toConnectData("topic", valueJson.fromConnectData("topic", null, value)).value(), value);
   }
  }
 }
 private static Map<String,AttributeValue> item(String value) { return Map.of("pk",AttributeValue.fromS("key"),"v",AttributeValue.fromS(value)); }
 private static void checkImage(Object image, String expected) {
  if (expected == null) { assertNull(image); return; }
  var fields = (Map<?,?>)image;
  assertEquals(((Map<?,?>)fields.get("pk")).get("data"), "key");
  assertEquals(((Map<?,?>)fields.get("v")).get("data"), expected);
 }
}
