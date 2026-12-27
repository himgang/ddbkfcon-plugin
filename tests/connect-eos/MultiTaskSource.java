package fixture;

import java.io.IOException;
import java.math.BigInteger;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.connect.connector.Task;
import org.apache.kafka.connect.source.ExactlyOnceSupport;
import org.apache.kafka.connect.source.SourceConnector;
import org.apache.kafka.connect.source.SourceRecord;
import org.apache.kafka.connect.source.SourceTask;

/** Synthetic two-slot baseline, same-slot restart, or orderly config transfer. */
public class MultiTaskSource extends SourceConnector {
    private static final String MANIFEST = "assignment.manifest";
    private static final String SLOT = "fixture.slot";
    private static final String BASELINE = "v1;1;alpha;beta";
    private static final String TRANSFER = "v1;2;;alpha,beta";
    private static final Set<String> SHARDS = Set.of("alpha", "beta");
    private Map<String, String> config;

    @Override public String version() { return "1"; }
    @Override public void start(Map<String, String> props) {
        parse(props.get(MANIFEST));
        config = Map.copyOf(props);
    }
    @Override public Class<? extends Task> taskClass() { return MultiTask.class; }
    @Override public List<Map<String, String>> taskConfigs(int maxTasks) {
        if (maxTasks != 2) throw new IllegalArgumentException("Fixture requires exactly two slots");
        List<Map<String, String>> tasks = new ArrayList<>();
        for (int slot = 0; slot < 2; slot++) {
            var task = new HashMap<>(config);
            task.put(SLOT, Integer.toString(slot));
            tasks.add(Map.copyOf(task));
        }
        return List.copyOf(tasks);
    }
    @Override public void stop() { }
    @Override public ConfigDef config() { return new ConfigDef()
        .define(MANIFEST, ConfigDef.Type.STRING, ConfigDef.Importance.HIGH, "Complete versioned assignment")
        .define("topic", ConfigDef.Type.STRING, ConfigDef.Importance.HIGH, "Output")
        .define("barrier.dir", ConfigDef.Type.STRING, ConfigDef.Importance.HIGH, "Test barrier"); }
    @Override public ExactlyOnceSupport exactlyOnceSupport(Map<String, String> props) {
        return ExactlyOnceSupport.SUPPORTED;
    }

    // v1;<positive generation>;<slot 0 CSV>;<slot 1 CSV>. Empty lists represent idle slots.
    private static List<List<String>> parse(String value) {
        String[] fields = value == null ? new String[0] : value.split(";", -1);
        if (fields.length != 4 || !fields[0].equals("v1") || !fields[1].matches("[1-9][0-9]*")) {
            throw new IllegalArgumentException("Invalid assignment manifest: " + value);
        }
        Set<String> seen = new HashSet<>();
        List<List<String>> slots = new ArrayList<>();
        for (int i = 2; i < fields.length; i++) {
            List<String> shards = fields[i].isEmpty() ? List.of() : List.of(fields[i].split(",", -1));
            for (String shard : shards) {
                if (!SHARDS.contains(shard) || !seen.add(shard)) {
                    throw new IllegalArgumentException("Unknown or duplicate assigned shard: " + shard);
                }
            }
            slots.add(shards);
        }
        if (!seen.equals(SHARDS)) throw new IllegalArgumentException("Incomplete shard assignment: " + value);
        return List.copyOf(slots);
    }

    static List<String> assigned(Map<String, String> props) {
        String slot = props.get(SLOT);
        if (!"0".equals(slot) && !"1".equals(slot)) throw new IllegalArgumentException("Invalid slot: " + slot);
        return parse(props.get(MANIFEST)).get(Integer.parseInt(slot));
    }

    static Map<String, String> partition(String shard) {
        // Preserve serialization order as well as logical key equality across JVMs.
        Map<String, String> key = new LinkedHashMap<>();
        key.put("stream_id", "synthetic-multitask-v1");
        key.put("shard", shard);
        return Collections.unmodifiableMap(key);
    }

    static boolean validPrefix(Map<String, ?> offset, String shard) {
        if (!SHARDS.contains(shard) || offset == null || !(offset.get("instance") instanceof String id)) return false;
        try {
            if (!UUID.fromString(id).toString().equals(id)) return false;
        } catch (IllegalArgumentException invalid) { return false; }
        boolean parent = shard.equals("alpha");
        return offset.equals(Map.of("version", "1", "generation", "1", "slot", parent ? "0" : "1",
                "instance", id, "sequence_number", parent ? "900719925474099301" : "900719925474099302"));
    }

    static boolean childAdmitted(Map<String, ?> observed, Map<String, ?> terminal) {
        return terminal.equals(observed);
    }

    static Map<String, String> resumeCheckpoint(Map<String, ?> prefix, String shard, String instance) {
        if (!validPrefix(prefix, shard) || instance.equals(prefix.get("instance"))) {
            throw new IllegalArgumentException("Restart requires the original exact checkpoint for " + shard);
        }
        String next = new BigInteger((String) prefix.get("sequence_number")).add(BigInteger.ONE).toString();
        return Map.of("version", "1", "generation", "1", "slot", (String) prefix.get("slot"),
                "instance", instance, "sequence_number", next);
    }

    public static class MultiTask extends SourceTask {
        private volatile boolean stopped;
        private boolean emitted;
        private Path barrier;
        private String slot;
        private String shard;
        private String topic;

        private final String instance = UUID.randomUUID().toString();
        private Map<String, String> terminal;
        private Map<String, String> resumed;
        private String arrivalEvidence;
        private boolean transfer;
        private int phase;

        @Override public String version() { return "1"; }
        @Override public void start(Map<String, String> props) {
            List<String> shards = assigned(props);
            transfer = TRANSFER.equals(props.get(MANIFEST));
            if (!transfer && !BASELINE.equals(props.get(MANIFEST))) {
                throw new IllegalArgumentException("Unsupported fixture manifest");
            }
            slot = props.get(SLOT);
            topic = props.get("topic");
            barrier = Path.of(props.get("barrier.dir"));
            if (transfer) {
                if (shards.isEmpty()) {
                    arrive("2-0", "2:idle:" + instance);
                    return;
                }
                var parent = context.offsetStorageReader().offset(partition("alpha"));
                var sibling = context.offsetStorageReader().offset(partition("beta"));
                if (!validPrefix(parent, "alpha") || !validPrefix(sibling, "beta")
                        || context.offsetStorageReader().offset(partition("alpha-child")) != null) {
                    throw new IllegalStateException("Transfer requires both exact generation-1 checkpoints and a fresh child");
                }
                String next = new BigInteger((String) parent.get("sequence_number")).add(BigInteger.ONE).toString();
                terminal = Map.of("version", "1", "generation", "2", "slot", slot, "instance", instance,
                        "sequence_number", next, "terminal", "true");
                arrive("2-1", "2:alpha:" + instance + ":" + parent.get("instance") + ":" + sibling.get("instance"));
                return;
            }
            shard = shards.getFirst();
            var prefix = context.offsetStorageReader().offset(partition(shard));
            arrivalEvidence = "1:" + shard + ":" + instance;
            if (Files.exists(barrier.resolve("restart"))) {
                resumed = resumeCheckpoint(prefix, shard, instance);
                arrivalEvidence += ":" + prefix.get("instance") + ":" + prefix.get("sequence_number");
            } else if (prefix != null) {
                throw new IllegalStateException("Unexpected checkpoint for fresh shard " + shard);
            }
        }
        private void arrive(String label, String evidence) {
            // A retained per-slot claim rejects a second incarnation even before commit.
            try {
                Files.createFile(barrier.resolve("claim-" + label));
                Path pending = Files.createTempFile(barrier, "pending-", ".txt");
                Files.writeString(pending, evidence);
                Files.move(pending, barrier.resolve("arrived-" + label), StandardCopyOption.ATOMIC_MOVE);
            } catch (IOException e) {
                throw new IllegalStateException("Cannot publish arrival for " + label, e);
            }
        }

        private SourceRecord record(String sourceShard, Map<String, String> checkpoint) {
            var key = partition(sourceShard);
            return new SourceRecord(key, checkpoint, topic, null, null, key, null, checkpoint);
        }

        @Override public List<SourceRecord> poll() throws InterruptedException {
            if (stopped || Files.exists(barrier.resolve("cancel"))) return null;
            if (transfer) {
                if (slot.equals("1") && phase == 0 && Files.exists(barrier.resolve("release-terminal"))) {
                    phase = 1;
                    return List.of(record("alpha", terminal));
                }
                if (slot.equals("1") && phase == 1 && Files.exists(barrier.resolve("release-child"))
                        && childAdmitted(context.offsetStorageReader().offset(partition("alpha")), terminal)) {
                    phase = 2;
                    return List.of(record("alpha-child", Map.of("version", "1", "generation", "2", "slot", "1",
                            "instance", instance, "sequence_number", "900719925474099401")));
                }
                Thread.sleep(100);
                return null;
            }
            if (emitted) {
                Thread.sleep(100);
                return null;
            }
            arrive(resumed == null ? slot : "restart-" + slot, arrivalEvidence);
            String release = resumed == null ? "release" : "release-restart";
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(120);
            while (!stopped && !Files.exists(barrier.resolve("cancel"))) {
                if (System.nanoTime() >= deadline) throw new IllegalStateException("Concurrent poll barrier timed out");
                if (Files.exists(barrier.resolve(release))) {
                    emitted = true;
                    if (resumed != null) return List.of(record(shard, resumed));
                    String sequence = shard.equals("alpha") ? "900719925474099301" : "900719925474099302";
                    var checkpoint = Map.of("version", "1", "generation", "1", "slot", slot,
                                            "instance", instance, "sequence_number", sequence);
                    return List.of(record(shard, checkpoint));
                }
                Thread.sleep(50);
            }
            return null;
        }
        @Override public void stop() { stopped = true; }
    }
}
