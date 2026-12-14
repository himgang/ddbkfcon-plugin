package fixture;

import java.nio.file.*;
import java.util.*;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.connect.connector.Task;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.source.*;

/** Bounded synthetic poll deliberately remains active after stop. */
public class CooperativeSource extends SourceConnector {
    private Map<String,String> config;
    public String version() { return "1"; }
    public void start(Map<String,String> props) { config = Map.copyOf(props); }
    public Class<? extends Task> taskClass() { return ProbeTask.class; }
    public List<Map<String,String>> taskConfigs(int max) { return List.of(config); }
    public void stop() { }
    public ConfigDef config() { return new ConfigDef().define("topic", ConfigDef.Type.STRING, ConfigDef.Importance.HIGH, "topic").define("barrier.dir", ConfigDef.Type.STRING, ConfigDef.Importance.HIGH, "barrier"); }
    public ExactlyOnceSupport exactlyOnceSupport(Map<String,String> props) { return ExactlyOnceSupport.SUPPORTED; }
    public static class ProbeTask extends SourceTask {
        private Path dir; private String id, topic; private boolean first, emitted;
        public String version() { return "1"; }
        private void mark(String name, String value) { try { Files.writeString(dir.resolve(name), value, StandardOpenOption.CREATE_NEW); } catch (java.io.IOException e) { throw new IllegalStateException(e); } }
        public void start(Map<String,String> props) {
            dir = Path.of(props.get("barrier.dir")); topic = props.get("topic"); id = UUID.randomUUID().toString();
            try { Files.writeString(dir.resolve("first"), id, StandardOpenOption.CREATE_NEW); first = true; }
            catch (FileAlreadyExistsException e) { first = false; }
            catch (java.io.IOException e) { throw new IllegalStateException(e); }
            mark("start-" + id, first ? "old" : "replacement");
        }
        public List<SourceRecord> poll() throws InterruptedException {
            if (emitted) { Thread.sleep(100); return null; }
            if (first) {
                mark("poll-" + id, "entered");
                long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(90);
                while (!Files.exists(dir.resolve("release")) && System.nanoTime() < until) {
                    try (DirectoryStream<Path> starts = Files.newDirectoryStream(dir, "start-*")) {
                        for (Path start : starts) {
                            String other = start.getFileName().toString().substring(6);
                            if (!other.equals(id) && !Files.exists(dir.resolve("observed-" + id)))
                                mark("observed-" + id, other);
                        }
                    } catch (java.io.IOException e) { throw new IllegalStateException(e); }
                    try { Thread.sleep(50); } catch (InterruptedException ignored) { /* intentionally cooperative barrier */ }
                }
                if (System.nanoTime() >= until || !Files.exists(dir.resolve("release"))) { mark("timeout-" + id, "deadline reached"); return null; }
                mark("released-" + id, "returning stale record");
            }
            emitted = true;
            return List.of(new SourceRecord(Map.of("shard", "probe"), Map.of("seq", first ? 1 : 2), topic, null,
                    Schema.STRING_SCHEMA, "probe", Schema.STRING_SCHEMA, first ? "stale" : "replacement"));
        }
        public void stop() { mark("stop-" + id, "requested"); }
    }
}
