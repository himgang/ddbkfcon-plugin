package fixture;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.connect.connector.Task;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.source.ExactlyOnceSupport;
import org.apache.kafka.connect.source.SourceConnector;
import org.apache.kafka.connect.source.SourceRecord;
import org.apache.kafka.connect.source.SourceTask;

/** Test-only finite source. A local file controls the exclusive sequence limit. */
public class ReassignmentSource extends SourceConnector {
    private Map<String, String> config;
    public String version() { return "1"; }
    public void start(Map<String, String> props) { config = Map.copyOf(props); }
    public Class<? extends Task> taskClass() { return ReassignmentTask.class; }
    public List<Map<String, String>> taskConfigs(int maxTasks) { return List.of(config); }
    public void stop() { }
    public ConfigDef config() { return new ConfigDef().define("topic", ConfigDef.Type.STRING, ConfigDef.Importance.HIGH, "Output topic").define("limit.file", ConfigDef.Type.STRING, ConfigDef.Importance.HIGH, "Local control file"); }
    public ExactlyOnceSupport exactlyOnceSupport(Map<String, String> props) { return ExactlyOnceSupport.SUPPORTED; }

    public static class ReassignmentTask extends SourceTask {
        private static final Map<String, String> PARTITION = Map.of("source", "synthetic");
        private volatile boolean stopped;
        private String topic;
        private Path limit;
        private Path emits;
        private long next;
        private final String instance = java.util.UUID.randomUUID().toString();
        private long attempt;
        private long barrierDeadline;
        public String version() { return "1"; }
        public void start(Map<String, String> props) {
            topic = props.get("topic");
            limit = Path.of(props.get("limit.file"));
            emits = props.containsKey("events.file") ? Path.of(props.get("limit.file") + ".emits") : null;
            Map<String, Object> offset = context.offsetStorageReader().offset(PARTITION);
            next = offset == null ? 0 : ((Number) offset.get("seq")).longValue() + 1;
            barrierDeadline = System.nanoTime() + java.util.concurrent.TimeUnit.MINUTES.toNanos(3);
            try { Files.writeString(Path.of(props.get("limit.file") + ".owners"),
                    System.getenv("FIXTURE_WORKER") + ":" + instance + ":" + next + "\n",
                    java.nio.file.StandardOpenOption.CREATE, java.nio.file.StandardOpenOption.APPEND); }
            catch (java.io.IOException e) { throw new IllegalStateException(e); }
            try {
                Files.writeString(Path.of(props.get("limit.file") + ".starts"), next + "\n",
                        java.nio.file.StandardOpenOption.CREATE, java.nio.file.StandardOpenOption.APPEND);
                if (emits != null) {
                    Files.writeString(Path.of(props.get("limit.file") + ".start-events"), instance + ":" + next + "\n",
                            java.nio.file.StandardOpenOption.CREATE, java.nio.file.StandardOpenOption.APPEND);
                }
            } catch (java.io.IOException e) { throw new IllegalStateException(e); }
        }
        public List<SourceRecord> poll() throws InterruptedException {
            while (!stopped) {
                try {
                    if (System.nanoTime() > barrierDeadline) throw new IllegalStateException("fixture barrier deadline");
                    long max = Long.parseLong(Files.readString(limit).trim());
                    if (next < max) {
                        long seq = next++;
                        SourceRecord record = new SourceRecord(PARTITION, Map.of("seq", seq), topic, null,
                                Schema.STRING_SCHEMA, Long.toString(seq), Schema.INT64_SCHEMA, seq);
                        if (emits != null) {
                            String id = instance + ":" + (++attempt);
                            record.headers().addString("fixture-attempt", id);
                            Files.writeString(emits, id + ":" + seq + "\n", java.nio.file.StandardOpenOption.CREATE, java.nio.file.StandardOpenOption.APPEND);
                        }
                        return List.of(record);
                    }
                } catch (java.io.IOException e) { throw new IllegalStateException(e); }
                Thread.sleep(100);
            }
            return null;
        }
        public void stop() { stopped = true; }
    }
}
