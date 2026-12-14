package fixture;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.connect.connector.Task;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.source.ExactlyOnceSupport;
import org.apache.kafka.connect.source.SourceConnector;
import org.apache.kafka.connect.source.SourceRecord;
import org.apache.kafka.connect.source.SourceTask;

/** Synthetic experiment only; these offset maps are not project offsets. */
public class MarkerSource extends SourceConnector {
    private Map<String, String> config;
    public String version() { return "1"; }
    public void start(Map<String, String> props) { config = Map.copyOf(props); }
    public Class<? extends Task> taskClass() { return MarkerTask.class; }
    public List<Map<String, String>> taskConfigs(int maxTasks) { return List.of(config); }
    public void stop() { }
    public ConfigDef config() { return new ConfigDef()
        .define("data.topic", ConfigDef.Type.STRING, ConfigDef.Importance.HIGH, "Data")
        .define("control.topic", ConfigDef.Type.STRING, ConfigDef.Importance.HIGH, "Control")
        .define("starts.file", ConfigDef.Type.STRING, ConfigDef.Importance.HIGH, "Observations"); }
    public ExactlyOnceSupport exactlyOnceSupport(Map<String, String> props) { return ExactlyOnceSupport.SUPPORTED; }

    public static class MarkerTask extends SourceTask {
        static final Map<String, String> EMPTY = Map.of("shard", "empty");
        static final Map<String, String> FULL = Map.of("shard", "full");
        static final Map<String, String> CHILD = Map.of("shard", "child");
        static final Map<String, String> EMPTY_DONE = Map.of("kind", "complete", "last", "none");
        static final Map<String, String> FULL_DONE = Map.of("kind", "complete", "last", "1");
        private volatile boolean stopped;
        private List<SourceRecord> batch;
        public String version() { return "1"; }
        public void start(Map<String, String> props) {
            Map<String, Object> empty = context.offsetStorageReader().offset(EMPTY);
            Map<String, Object> full = context.offsetStorageReader().offset(FULL);
            Map<String, Object> child = context.offsetStorageReader().offset(CHILD);
            boolean ready = EMPTY_DONE.equals(empty) && FULL_DONE.equals(full);
            try {
                Files.writeString(Path.of(props.get("starts.file")), (ready ? "ready" : "not-ready") + "\n", StandardOpenOption.CREATE, StandardOpenOption.APPEND);
            } catch (java.io.IOException e) { throw new IllegalStateException(e); }
            batch = new ArrayList<>();
            if (empty == null && full == null) {
                // A single ordered poll batch: all full-parent data precedes both markers.
                for (int i = 0; i < 2; i++) batch.add(record(FULL, Map.of("kind", "data", "last", Integer.toString(i)), props.get("data.topic"), "full-" + i));
                batch.add(record(EMPTY, EMPTY_DONE, props.get("control.topic"), "empty-complete"));
                batch.add(record(FULL, FULL_DONE, props.get("control.topic"), "full-complete"));
            } else if (ready && child == null) {
                batch.add(record(CHILD, Map.of("kind", "child", "last", "0"), props.get("data.topic"), "child-0"));
            } else if (!ready) {
                throw new IllegalStateException("Incomplete or unexpected parent offsets: " + empty + " / " + full);
            }
        }
        private SourceRecord record(Map<String, String> p, Map<String, String> o, String topic, String value) {
            return new SourceRecord(p, o, topic, null, Schema.STRING_SCHEMA, p.get("shard"), Schema.STRING_SCHEMA, value);
        }
        public List<SourceRecord> poll() throws InterruptedException {
            if (batch != null) { List<SourceRecord> result = batch; batch = null; return result; }
            while (!stopped) Thread.sleep(100);
            return null;
        }
        public void stop() { stopped = true; }
    }
}
