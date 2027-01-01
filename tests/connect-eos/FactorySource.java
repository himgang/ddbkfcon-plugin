package fixture;

import io.github.himgang.ddbkfcon.ConnectSourceRecordFactory;
import io.github.himgang.ddbkfcon.connector.SourcePositionCodec;
import java.nio.file.*;
import java.time.Instant;
import java.util.*;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.connect.connector.Task;
import org.apache.kafka.connect.source.*;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.Record;
import software.amazon.awssdk.services.dynamodb.model.StreamRecord;

/** Test-only finite source; no SDK client or AWS service is used. */
public class FactorySource extends SourceConnector {
    static final String ARN = "arn:aws:dynamodb:us-east-1:123456789012:table/t/stream/2026-01-01T00:00:00.000";
    static final String SHARD = "shard-1";
    private Map<String,String> config;
    public String version() { return "1"; }
    public void start(Map<String,String> props) { config = Map.copyOf(props); }
    public Class<? extends Task> taskClass() { return FactoryTask.class; }
    public List<Map<String,String>> taskConfigs(int maxTasks) { return List.of(config); }
    public void stop() { }
    public ConfigDef config() { return new ConfigDef().define("topic", ConfigDef.Type.STRING, ConfigDef.Importance.HIGH, "Output topic").define("limit.file", ConfigDef.Type.STRING, ConfigDef.Importance.HIGH, "Control file"); }
    public ExactlyOnceSupport exactlyOnceSupport(Map<String,String> props) { return ExactlyOnceSupport.SUPPORTED; }
    public static class FactoryTask extends SourceTask {
        private volatile boolean stopped;
        private String topic; private Path limit; private int next;
        private final ConnectSourceRecordFactory factory = new ConnectSourceRecordFactory();
        public String version() { return "1"; }
        public void start(Map<String,String> props) {
            topic = props.get("topic"); limit = Path.of(props.get("limit.file"));
            var partition = SourcePositionCodec.encodePartition(new SourcePositionCodec.Partition(ARN, SHARD));
            // Exercise the same one-field identity after an unordered map reconstruction.
            Map<String,Object> offset = context.offsetStorageReader().offset(new HashMap<>(partition));
            if (offset != null && (!offset.keySet().equals(Set.of("version", "sequence_number"))
                    || !"1".equals(offset.get("version")))) {
                throw new IllegalStateException("Unexpected reader offset: " + offset);
            }
            next = offset == null ? 0 : Integer.parseInt(SourcePositionCodec.decodeOffset(offset).sequenceNumber()) + 1;
            if (offset != null && !offset.get("sequence_number").equals(Integer.toString(next - 1))) {
                throw new IllegalStateException("Unexpected reader sequence: " + offset);
            }
            try { Files.writeString(Path.of(limit + ".starts"), next + "\n", StandardOpenOption.CREATE, StandardOpenOption.APPEND); }
            catch (java.io.IOException e) { throw new IllegalStateException(e); }
        }
        public List<SourceRecord> poll() throws InterruptedException {
            while (!stopped) {
                try {
                    if (next < Integer.parseInt(Files.readString(limit).trim())) {
                        String seq = String.valueOf(next++);
                        var record = Record.builder().eventID("id-" + seq).eventName("INSERT")
                            .eventVersion("1.1").eventSource("aws:dynamodb").awsRegion("us-east-1")
                            .dynamodb(StreamRecord.builder().sequenceNumber(seq)
                                .approximateCreationDateTime(Instant.parse("2026-01-01T00:00:00Z"))
                                .keys(Map.of("pk", AttributeValue.fromS("key-" + seq)))
                                .newImage(Map.of("n", AttributeValue.fromN("1.00")))
                                .sizeBytes(42L).streamViewType("NEW_IMAGE").build()).build();
                        return List.of(factory.create(topic, ARN, SHARD, record));
                    }
                } catch (java.io.IOException e) { throw new IllegalStateException(e); }
                Thread.sleep(100);
            }
            return null;
        }
        public void stop() { stopped = true; }
    }
}
