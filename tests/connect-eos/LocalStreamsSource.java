/* Copyright 2026 The ddbkfcon contributors. Licensed under the Apache License, Version 2.0. */
package fixture;

import io.github.himgang.ddbkfcon.ConnectSourceRecordFactory;
import io.github.himgang.ddbkfcon.connector.ShardIteratorRequestFactory;
import io.github.himgang.ddbkfcon.connector.SourcePositionCodec;
import io.github.himgang.ddbkfcon.connector.StreamsPageDecoder;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.connect.connector.Task;
import org.apache.kafka.connect.source.ExactlyOnceSupport;
import org.apache.kafka.connect.source.SourceConnector;
import org.apache.kafka.connect.source.SourceRecord;
import org.apache.kafka.connect.source.SourceTask;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.http.apache5.Apache5HttpClient;
import software.amazon.awssdk.http.apache5.ProxyConfiguration;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.dynamodb.model.GetRecordsRequest;
import software.amazon.awssdk.services.dynamodb.streams.DynamoDbStreamsClient;

/** Experimental test-only one-shard fixture. Not a production connector. */
public final class LocalStreamsSource extends SourceConnector {
    private Map<String, String> props;
    public String version() { return "1"; }
    public void start(Map<String, String> config) { props = Map.copyOf(config); }
    public Class<? extends Task> taskClass() { return LocalStreamsTask.class; }
    public List<Map<String, String>> taskConfigs(int maxTasks) { return List.of(props); }
    public void stop() { }
    public ExactlyOnceSupport exactlyOnceSupport(Map<String, String> config) { return ExactlyOnceSupport.SUPPORTED; }
    public ConfigDef config() {
        ConfigDef def = new ConfigDef();
        for (String key : List.of("topic", "port", "stream.arn", "shard.id", "starts.file"))
            def.define(key, ConfigDef.Type.STRING, ConfigDef.Importance.HIGH, key);
        return def;
    }
    public static final class LocalStreamsTask extends SourceTask {
        private volatile boolean stopped;
        private DynamoDbStreamsClient streams;
        private String iterator, topic, arn, shard;
        private final ConnectSourceRecordFactory factory = new ConnectSourceRecordFactory();
        public String version() { return "1"; }
        public void start(Map<String, String> props) {
            try {
                String outer = System.getenv("OFFSET_IT_OUTSIDE_NETNS");
                String current = Files.readSymbolicLink(Path.of("/proc/self/ns/net")).toString();
                if (outer == null || !outer.matches("net:\\[\\d+\\]") || outer.equals(current)
                        || !"yes".equals(System.getenv("LOCAL_STREAMS_ISOLATED")))
                    throw new IllegalStateException("Use the isolated test runner");
                var interfaces = java.util.Collections.list(java.net.NetworkInterface.getNetworkInterfaces());
                if (interfaces.size() != 1 || !interfaces.get(0).isLoopback())
                    throw new IllegalStateException("Expected loopback only");
                int port = Integer.parseInt(props.get("port"));
                if (port < 1024 || port > 65535) throw new IllegalArgumentException("port");
                arn = props.get("stream.arn"); shard = props.get("shard.id"); topic = props.get("topic");
                var partition = new SourcePositionCodec.Partition(arn, shard);
                var stored = context.offsetStorageReader().offset(SourcePositionCodec.encodePartition(partition));
                var offset = stored == null ? null : SourcePositionCodec.decodeOffset(stored);
                var request = offset == null ? ShardIteratorRequestFactory.startAtTrimHorizon(partition)
                        : ShardIteratorRequestFactory.resumeAfter(partition, offset);
                streams = DynamoDbStreamsClient.builder().region(Region.US_EAST_1)
                    .credentialsProvider(StaticCredentialsProvider.create(AwsBasicCredentials.create("fake", "fake")))
                    .endpointOverride(URI.create("http://127.0.0.1:" + port))
                    .httpClientBuilder(Apache5HttpClient.builder().connectionTimeout(Duration.ofSeconds(2))
                        .socketTimeout(Duration.ofSeconds(3)).proxyConfiguration(ProxyConfiguration.builder()
                        .useEnvironmentVariableValues(false).useSystemPropertyValues(false).build()))
                    .overrideConfiguration(c -> c.apiCallTimeout(Duration.ofSeconds(10)).apiCallAttemptTimeout(Duration.ofSeconds(5)))
                    .build();
                var page = StreamsPageDecoder.describe(streams.describeStream(r -> r.streamArn(arn)), arn, null);
                if (!page.shardsPresent() || page.nextShardId() != null || page.shards().size() != 1
                        || !page.shards().get(0).shardId().equals(shard))
                    throw new IllegalStateException("Expected exactly the selected shard");
                iterator = streams.getShardIterator(request).shardIterator();
                if (iterator == null) throw new IllegalStateException("Missing iterator");
                String sequence = offset == null ? "-" : offset.sequenceNumber();
                Files.writeString(Path.of(props.get("starts.file")), UUID.randomUUID() + "\t"
                    + request.shardIteratorTypeAsString() + "\t" + sequence + "\n",
                    StandardOpenOption.CREATE, StandardOpenOption.APPEND);
            } catch (Exception e) { if (streams != null) streams.close(); throw new IllegalStateException(e); }
        }
        public List<SourceRecord> poll() throws InterruptedException {
            while (!stopped) {
                var response = streams.getRecords(GetRecordsRequest.builder().shardIterator(iterator).limit(1).build());
                var page = StreamsPageDecoder.records(response);
                iterator = page.nextIterator();
                if (iterator == null) throw new IllegalStateException("Unexpected shard end");
                if (!page.records().isEmpty()) return List.of(factory.create(topic, arn, shard, page.records().get(0)));
                Thread.sleep(200);
            }
            return null;
        }
        public void stop() { stopped = true; if (streams != null) streams.close(); }
    }
}
