package fixture;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.connect.connector.Task;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.source.*;

/** Synthetic-only source for explicit connector-defined transaction boundaries. */
public class AbortSource extends SourceConnector {
    private Map<String, String> props;
    public String version() { return "1"; }
    public void start(Map<String, String> p) { props = Map.copyOf(p); }
    public void stop() { }
    public Class<? extends Task> taskClass() { return AbortTask.class; }
    public List<Map<String, String>> taskConfigs(int max) { return List.of(props); }
    public ConfigDef config() { return new ConfigDef().define("topic", ConfigDef.Type.STRING, ConfigDef.Importance.HIGH, "Output").define("events", ConfigDef.Type.STRING, ConfigDef.Importance.HIGH, "Events"); }
    public ExactlyOnceSupport exactlyOnceSupport(Map<String, String> p) { return ExactlyOnceSupport.SUPPORTED; }
    public ConnectorTransactionBoundaries canDefineTransactionBoundaries(Map<String, String> p) { return ConnectorTransactionBoundaries.SUPPORTED; }
    public static class AbortTask extends SourceTask {
        private volatile boolean stopped;
        private String topic, id;
        private boolean pollEntered;
        private Path events;
        private boolean abortDone, controlDone, awaitingAbort;
        private static Map<String,String> part(String name) { return Map.of("shard", name); }
        private void event(String s) { try { Files.writeString(events, id + ":" + s + "\n", StandardOpenOption.CREATE, StandardOpenOption.APPEND); } catch (Exception e) { throw new IllegalStateException(e); } }
        public String version() { return "1"; }
        public void start(Map<String,String> p) {
            topic = p.get("topic"); events = Path.of(p.get("events")); id = UUID.randomUUID().toString();
            Map<String,Object> a = context.offsetStorageReader().offset(part("aborted"));
            Map<String,Object> b = context.offsetStorageReader().offset(part("control"));
            abortDone = a != null; controlDone = b != null;
            if (abortDone && !a.equals(Map.of("completion", "aborted"))) throw new IllegalStateException("bad abort offset " + a);
            if (controlDone && !b.equals(Map.of("completion", "control"))) throw new IllegalStateException("bad control offset " + b);
            event("recovered:" + a + ":" + b);
        }
        public List<SourceRecord> poll() throws InterruptedException {
            if (!pollEntered) { pollEntered = true; event("poll-entered"); }
            if (awaitingAbort) {
                long deadline = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(90);
                while (!stopped && !Files.exists(Path.of(events + ".release"))) {
                    if (System.nanoTime() > deadline) throw new IllegalStateException("abort barrier timeout");
                    Thread.sleep(100);
                }
                if (stopped) return null;
                awaitingAbort = false;
                context.transactionContext().abortTransaction();
                event("request:abort");
                return List.of();
            }
            if (!abortDone) {
                abortDone = true;
                awaitingAbort = true;
                SourceRecord record = record("aborted");
                event("emit:aborted");
                return List.of(record);
            }
            if (!controlDone) {
                controlDone = true;
                SourceRecord record = record("control");
                event("emit:control");
                context.transactionContext().commitTransaction();
                return List.of(record);
            }
            while (!stopped) Thread.sleep(100);
            return null;
        }
        private SourceRecord record(String name) { return new SourceRecord(part(name), Map.of("completion", name), topic, null, Schema.STRING_SCHEMA, name, Schema.STRING_SCHEMA, name + "-marker"); }
        public void stop() { stopped = true; }
    }
}
