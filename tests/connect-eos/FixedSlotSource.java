package fixture;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.connect.connector.Task;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.source.ConnectorTransactionBoundaries;
import org.apache.kafka.connect.source.ExactlyOnceSupport;
import org.apache.kafka.connect.source.SourceConnector;
import org.apache.kafka.connect.source.SourceRecord;
import org.apache.kafka.connect.source.SourceTask;

/** Test-only fixed-slot restart and crash-before-commit replay. */
public class FixedSlotSource extends SourceConnector {
    private Map<String, String> config;
    public String version() { return "1"; }
    public void start(Map<String, String> props) { config = Map.copyOf(props); }
    public Class<? extends Task> taskClass() { return FixedSlotTask.class; }
    public List<Map<String, String>> taskConfigs(int maxTasks) { return List.of(config); }
    public void stop() { }
    public ConfigDef config() { return new ConfigDef()
        .define("topic", ConfigDef.Type.STRING, ConfigDef.Importance.HIGH, "Output")
        .define("barrier.dir", ConfigDef.Type.STRING, ConfigDef.Importance.HIGH, "Test barrier")
        .define("crash.replay", ConfigDef.Type.BOOLEAN, false, ConfigDef.Importance.LOW, "Crash replay fixture mode"); }
    public ExactlyOnceSupport exactlyOnceSupport(Map<String, String> props) { return ExactlyOnceSupport.SUPPORTED; }
    public ConnectorTransactionBoundaries canDefineTransactionBoundaries(Map<String, String> props) {
        return ConnectorTransactionBoundaries.SUPPORTED;
    }

    public static class FixedSlotTask extends SourceTask {
        private static final String PARENT = "test-stream-v1/parent";
        private static final String CHILD = "test-stream-v1/child";
        private final String instance = UUID.randomUUID().toString();
        private volatile boolean stopped;
        private Path barrier;
        private String topic;
        private boolean initial;
        private boolean emitted;
        private boolean crashReplay;
        private boolean replacement;
        private long deadline;

        public String version() { return "1"; }
        public void start(Map<String, String> props) {
            barrier = Path.of(props.get("barrier.dir"));
            topic = props.get("topic");
            crashReplay = Boolean.parseBoolean(props.get("crash.replay"));
            if (crashReplay && !"connector".equals(props.get("transaction.boundary"))) {
                throw new IllegalStateException("Crash replay requires connector-defined transaction boundaries");
            }
            deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(120);
            Map<String, Object> parent = context.offsetStorageReader().offset(partition(PARENT));
            Map<String, Object> child = context.offsetStorageReader().offset(partition(CHILD));
            if (child != null) throw new IllegalStateException("Unexpected child checkpoint");
            initial = parent == null;
            replacement = crashReplay && Files.exists(barrier.resolve("crashed"));
            if (replacement) {
                if (!initial || !Files.exists(barrier.resolve("initial-claimed"))) {
                    throw new IllegalStateException("Replacement must recover an empty parent checkpoint after the crash: " + parent);
                }
                claim("replay-claimed");
                event("replay:" + instance);
            } else if (initial) {
                // Distinguish fresh state from a missing checkpoint on restart.
                claim("initial-claimed");
                event("initial:" + instance);
            } else {
                if (crashReplay) throw new IllegalStateException("Original crash fixture must start from empty state");
                if (!(parent.get("instance") instanceof String old) || !parent.equals(offset("complete", old))) {
                    throw new IllegalStateException("Unexpected parent checkpoint: " + parent);
                }
                UUID.fromString(old);
                event("restored:" + instance + ":" + old);
            }
        }
        public List<SourceRecord> poll() throws InterruptedException {
            while (!stopped) {
                if (Files.exists(barrier.resolve("cancel"))) break;
                if (!emitted && initial) {
                    if (replacement) {
                        // End the replay transaction with this batch, then wait
                        // for an independent committed read before emitting child.
                        context.transactionContext().commitTransaction();
                        initial = false;
                    } else {
                        // The original transaction stays open: never request a boundary.
                        emitted = true;
                    }
                    return List.of(record(PARENT, offset("data", instance), Map.of("kind", "data", "seq", "0", "instance", instance)),
                                   record(PARENT, offset("complete", instance), offset("complete", instance)));
                }
                if (crashReplay && initial && System.nanoTime() > deadline) {
                    throw new IllegalStateException("Original crash barrier timed out");
                }
                if (!emitted && !initial) {
                    if (System.nanoTime() > deadline) throw new IllegalStateException("Child barrier timed out");
                    if (Files.exists(barrier.resolve("release"))) {
                        emitted = true;
                        event("child:" + instance);
                        if (crashReplay) context.transactionContext().commitTransaction();
                        return List.of(record(CHILD, offset("child", instance), Map.of("kind", "child", "seq", "0", "instance", instance)));
                    }
                }
                Thread.sleep(100);
            }
            return null;
        }
        public void stop() { stopped = true; }
        private void claim(String name) {
            try { Files.createFile(barrier.resolve(name)); }
            catch (IOException e) { throw new IllegalStateException("Cannot claim fixed-slot attempt: " + name, e); }
        }
        private static Map<String, String> partition(String key) { return Map.of("partition", key); }
        private static Map<String, String> offset(String kind, String instance) {
            return Map.of("kind", kind, "last", "0", "instance", instance);
        }
        private SourceRecord record(String key, Map<String, String> offset, Map<String, String> value) {
            return new SourceRecord(partition(key), offset, topic, null, Schema.STRING_SCHEMA, key, null, value);
        }
        private void event(String value) {
            try { Files.writeString(barrier.resolve("trace"), value + "\n", StandardOpenOption.CREATE, StandardOpenOption.APPEND); }
            catch (IOException e) { throw new IllegalStateException(e); }
        }
    }
}
