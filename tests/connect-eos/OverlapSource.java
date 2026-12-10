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

/** Two synthetic tasks deliberately claim one identical source partition. */
public class OverlapSource extends SourceConnector {
    private Map<String, String> config;
    public String version() { return "1"; }
    public void start(Map<String, String> props) { config = Map.copyOf(props); }
    public Class<? extends Task> taskClass() { return OverlapTask.class; }
    public List<Map<String, String>> taskConfigs(int maxTasks) {
        if (maxTasks != 2) throw new IllegalArgumentException("exactly two tasks required");
        var a = new java.util.HashMap<>(config); a.put("fixture.task", "0");
        var b = new java.util.HashMap<>(config); b.put("fixture.task", "1");
        return List.of(a, b);
    }
    public void stop() { }
    public ConfigDef config() { return new ConfigDef().define("topic", ConfigDef.Type.STRING, ConfigDef.Importance.HIGH, "topic").define("barrier.dir", ConfigDef.Type.STRING, ConfigDef.Importance.HIGH, "barrier"); }
    public ExactlyOnceSupport exactlyOnceSupport(Map<String, String> props) { return ExactlyOnceSupport.SUPPORTED; }

    public static class OverlapTask extends SourceTask {
        private static final Map<String, String> PARTITION = Map.of("shard", "same");
        private String id, topic;
        private Path dir;
        private volatile boolean stopped;
        private boolean emitted;
        public String version() { return "1"; }
        public void start(Map<String, String> props) {
            id = props.get("fixture.task"); topic = props.get("topic"); dir = Path.of(props.get("barrier.dir"));
            if (!List.of("0", "1").contains(id)) throw new IllegalStateException("bad task identity");
            try {
                // CREATE_NEW makes extra task incarnations a hard failure.
                Files.writeString(dir.resolve("start-" + id), java.util.UUID.randomUUID().toString(), java.nio.file.StandardOpenOption.CREATE_NEW);
            } catch (java.io.IOException e) { throw new IllegalStateException(e); }
        }
        public List<SourceRecord> poll() throws InterruptedException {
            if (emitted) { Thread.sleep(100); return null; }
            try {
                Files.writeString(dir.resolve("arrived-" + id), PARTITION.toString(), java.nio.file.StandardOpenOption.CREATE_NEW);
                long deadline = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(45);
                while (!Files.exists(dir.resolve("arrived-" + (id.equals("0") ? "1" : "0")))) {
                    if (stopped || System.nanoTime() >= deadline) throw new IllegalStateException("barrier timed out or stopped");
                    Thread.sleep(50);
                }
                emitted = true;
                return List.of(new SourceRecord(PARTITION, Map.of("seq", 0L), topic, null,
                    Schema.STRING_SCHEMA, "same", Schema.STRING_SCHEMA, "task-" + id + "-seq-0"));
            } catch (java.io.IOException e) { throw new IllegalStateException(e); }
        }
        public void stop() { stopped = true; }
    }
}
