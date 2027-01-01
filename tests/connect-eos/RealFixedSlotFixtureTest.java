package io.github.himgang.ddbkfcon.connector;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.runtime.isolation.Plugins;
import org.apache.kafka.connect.source.ExactlyOnceSupport;
import org.apache.kafka.connect.source.SourceConnector;
import org.apache.kafka.connect.source.SourceRecord;
import org.apache.kafka.connect.source.SourceTask;

/** Offline worker-shaped lifecycle check; not packaged in the fixture plugin. */
public final class RealFixedSlotFixtureTest {
    public static void main(String[] args) throws Exception {
        var plugins = new Plugins(Map.of("plugin.path", args[0], "plugin.discovery", "service_load"));
        String fixtureClass = "io.github.himgang.ddbkfcon.connector.RealFixedSlotFixture";
        var fixture = (SourceConnector) plugins.newConnector(fixtureClass);
        var loader = fixture.getClass().getClassLoader();
        require(loader != RealFixedSlotFixtureTest.class.getClassLoader());
        var submitted = Map.of("name", "real-fixed-slot", "connector.class", fixtureClass, "tasks.max", "2",
                "transforms", "", "errors.tolerance", "none", "exactly.once.support", "required",
                "transaction.boundary", "poll", "stream.arn", "synthetic-fixed-slot-v1",
                "topic", "real-fixed-slot-output", "witness.topic", "real-fixed-slot-unused-witness");
        require(fixture.exactlyOnceSupport(submitted) == ExactlyOnceSupport.SUPPORTED);
        var bad = new HashMap<>(submitted);
        bad.put("topic", "other");
        rejected(() -> fixture.start(bad));
        fixture.start(submitted);
        var configs = fixture.taskConfigs(2);
        require(configs.size() == 2);
        rejected(() -> fixture.taskConfigs(1));
        for (int slot = 0; slot < 2; slot++) {
            var task = (SourceTask) plugins.newTask(fixture.taskClass());
            require(task.getClass().getClassLoader() == loader);
            var config = new HashMap<>(configs.get(slot));
            String shard = List.of("synthetic-a", "synthetic-b").get(slot);
            require(config.get("alpha.slot").equals(Integer.toString(slot)));
            require(config.get("assigned.shards").equals(shard));
            rejected(() -> task.start(config)); // Connect must inject task.class.
            config.put("task.class", fixture.taskClass().getName());
            var tampered = new HashMap<>(config);
            tampered.put("assigned.shards", "synthetic-forged");
            rejected(() -> task.start(tampered));
            task.start(config);
            var records = task.poll();
            require(records.size() == 1);
            var record = records.getFirst();
            var partition = Map.of("partition", "synthetic-fixed-slot-v1/" + shard);
            var offset = Map.of("sequence_number", "90071992547409930" + (slot + 1));
            require(record.sourcePartition().equals(partition) && record.key().equals(partition));
            require(record.sourceOffset().equals(offset) && record.value().equals(offset));
            require(record.topic().equals("real-fixed-slot-output") && task.poll().isEmpty());
            task.stop();
            rejected(task::poll);
        }
        checkpointBatches(plugins, fixture, configs, false);
        checkpointBatches(plugins, fixture, configs, true);
        pendingReplay(plugins, fixture, submitted);
        restart(plugins, fixture, configs);
        fixture.stop();
        rejected(() -> fixture.taskConfigs(2));
        var production = (SourceConnector) loader.loadClass("io.github.himgang.ddbkfcon.connector.DdbSourceConnector")
                .getConstructor().newInstance();
        require(production.getClass().getClassLoader() == loader);
        rejected(() -> production.start(submitted));
        rejected(() -> plugins.newTask(production.taskClass()).start(configs.getFirst()));
        System.out.println("PASS: offline real fixed-slot fixture lifecycle and exact records");
    }

    private static void checkpointBatches(Plugins plugins, SourceConnector fixture,
                                          List<Map<String, String>> configs, boolean crash) throws Exception {
        var phase = System.getProperty("fixture.test.phase") + (crash ? ".crash" : "");
        var gate = java.nio.file.Path.of(phase + ".terminal");
        System.setProperty("ddbkfcon.fixture.checkpoint.gate", gate.toString());
        String recovery = "ddbkfcon.fixture.checkpoint.recover";
        var tasks = new java.util.ArrayList<SourceTask>();
        var progressOffsets = new java.util.ArrayList<Map<String, ?>>();
        var witnessKeys = new java.util.ArrayList<byte[]>();
        var partitions = new java.util.ArrayList<Map<String, ?>>();
        var rows = new java.util.ArrayList<String>();
        var converter = new org.apache.kafka.connect.json.JsonConverter();
        converter.configure(Map.of("schemas.enable", false), false);
        try {
            for (var published : configs) {
                var task = (SourceTask) plugins.newTask(fixture.taskClass());
                tasks.add(task);
                var config = new HashMap<>(published);
                config.put("task.class", fixture.taskClass().getName());
                task.start(config);
                var progress = task.poll();
                if (progress.size() != 2) throw new AssertionError("Expected output plus checkpoint witness");
                var output = progress.getFirst();
                var marker = progress.getLast();
                require(output.topic().equals("real-fixed-slot-output"));
                require(java.util.Arrays.equals((byte[]) output.key(), new byte[]{(byte) (tasks.size() - 1)}));
                require(java.util.Arrays.equals((byte[]) output.value(), new byte[]{0, (byte) (127 + tasks.size())}));
                require(marker.topic().equals("real-fixed-slot-unused-witness"));
                require(output.sourcePartition().equals(marker.sourcePartition()));
                require(output.sourceOffset().equals(marker.sourceOffset()));
                progress.forEach(record -> rows.add(converted(converter, record)));
                progressOffsets.add(marker.sourceOffset());
                partitions.add(marker.sourcePartition());
                witnessKeys.add((byte[]) marker.key());
                require(task.poll().isEmpty());
            }
            if (crash) {
                tasks.forEach(SourceTask::stop);
                tasks.clear();
                System.setProperty(recovery, "true");
                for (int i = 0; i < configs.size(); i++) {
                    var config = new HashMap<>(configs.get(i));
                    config.put("task.class", fixture.taskClass().getName());
                    var replacement = (SourceTask) plugins.newTask(fixture.taskClass());
                    tasks.add(replacement);
                    var partition = partitions.get(i);
                    var offset = new HashMap<String, Object>(progressOffsets.get(i));
                    var saved = new HashMap<Map<String, ?>, Map<String, Object>>();
                    initOffsetReader(replacement, config, saved);
                    rejected(() -> replacement.start(config));
                    saved.put(partition, Map.of("checkpoint", "not-the-committed-checkpoint"));
                    rejected(() -> replacement.start(config));
                    saved.put(partition, offset);
                    replacement.start(config);
                    require(replacement.poll().isEmpty());
                }
            }
            java.nio.file.Files.createFile(gate);
            for (int i = 0; i < tasks.size(); i++) {
                var terminal = tasks.get(i).poll();
                require(terminal.size() == 1);
                var marker = terminal.getFirst();
                require(marker.topic().equals("real-fixed-slot-unused-witness"));
                require(marker.sourcePartition().equals(partitions.get(i)));
                require(!marker.sourceOffset().equals(progressOffsets.get(i)));
                require(java.util.Arrays.equals((byte[]) marker.key(), witnessKeys.get(i)));
                rows.add(converted(converter, marker));
                require(tasks.get(i).poll().isEmpty());
            }
            java.nio.file.Files.write(java.nio.file.Path.of(phase + ".records"), rows);
        } finally {
            tasks.forEach(SourceTask::stop);
            converter.close();
            System.clearProperty("ddbkfcon.fixture.checkpoint.gate");
            System.clearProperty(recovery);
            java.nio.file.Files.deleteIfExists(gate);
        }
    }

    private static void pendingReplay(Plugins plugins, SourceConnector fixture,
                                      Map<String, String> submitted) throws Exception {
        String phase = System.getProperty("fixture.test.phase") + ".pending";
        String terminalProperty = "ddbkfcon.fixture.checkpoint.gate";
        String commitProperty = "ddbkfcon.fixture.checkpoint.commit.gate";
        var commit = java.nio.file.Path.of(phase + ".commit");
        var terminal = java.nio.file.Path.of(phase + ".terminal");
        System.setProperty(terminalProperty, terminal.toString());
        System.setProperty(commitProperty, commit.toString());
        var config = new HashMap<>(submitted);
        config.put("transaction.boundary", "connector");
        var converter = new org.apache.kafka.connect.json.JsonConverter();
        converter.configure(Map.of("schemas.enable", false), false);
        var first = new java.util.ArrayList<String>();
        var replay = new java.util.ArrayList<String>();
        var replacements = new java.util.ArrayList<SourceTask>();
        var commits = new int[2];
        try {
            fixture.start(config);
            for (var published : fixture.taskConfigs(2)) {
                int slot = Integer.parseInt(published.get("alpha.slot"));
                require("connector".equals(published.get("transaction.boundary")));
                var taskConfig = new HashMap<>(published);
                taskConfig.put("task.class", fixture.taskClass().getName());
                for (boolean replacement : List.of(false, true)) {
                    var task = (SourceTask) plugins.newTask(fixture.taskClass());
                    var saved = new HashMap<Map<String, ?>, Map<String, Object>>();
                    initOffsetReader(task, taskConfig, saved, new org.apache.kafka.connect.source.TransactionContext() {
                        public void commitTransaction() { commits[slot]++; }
                        public void commitTransaction(SourceRecord record) { throw new AssertionError(); }
                        public void abortTransaction() { throw new AssertionError(); }
                        public void abortTransaction(SourceRecord record) { throw new AssertionError(); }
                    });
                    var shard = List.of("c3ludGhldGljLWE", "c3ludGhldGljLWI").get(slot);
                    var partition = Map.of("partition", "1.c3ludGhldGljLWZpeGVkLXNsb3QtdjE." + shard);
                    saved.put(partition, Map.of("checkpoint", "unexpected"));
                    rejected(() -> task.start(taskConfig));
                    saved.clear();
                    task.start(taskConfig);
                    var batch = task.poll();
                    require(batch.size() == 2 && task.poll().isEmpty() && commits[slot] == 0);
                    var rows = replacement ? replay : first;
                    batch.forEach(record -> rows.add(converted(converter, record)));
                    if (replacement) replacements.add(task);
                    else task.stop();
                }
            }
            require(first.equals(replay));
            java.nio.file.Files.createFile(commit);
            for (int slot = 0; slot < 2; slot++) {
                require(replacements.get(slot).poll().isEmpty() && commits[slot] == 1);
                require(replacements.get(slot).poll().isEmpty() && commits[slot] == 1);
            }
            java.nio.file.Files.createFile(terminal);
            for (int slot = 0; slot < 2; slot++) {
                var batch = replacements.get(slot).poll();
                require(batch.size() == 1 && commits[slot] == 1);
                replay.add(converted(converter, batch.getFirst()));
                require(replacements.get(slot).poll().isEmpty() && commits[slot] == 2);
                require(replacements.get(slot).poll().isEmpty() && commits[slot] == 2);
            }
            java.nio.file.Files.write(java.nio.file.Path.of(phase + ".records"), replay);
        } finally {
            replacements.forEach(SourceTask::stop);
            converter.close();
            System.clearProperty(terminalProperty);
            System.clearProperty(commitProperty);
            java.nio.file.Files.deleteIfExists(commit);
            java.nio.file.Files.deleteIfExists(terminal);
        }
    }

    private static String converted(org.apache.kafka.connect.json.JsonConverter converter,
                                    org.apache.kafka.connect.source.SourceRecord record) {
        var utf8 = java.nio.charset.StandardCharsets.UTF_8;
        String topic = record.topic();
        return String.join("\t", topic,
                new String(converter.fromConnectData(topic, record.keySchema(), record.key()), utf8),
                new String(converter.fromConnectData(topic, record.valueSchema(), record.value()), utf8),
                new String(converter.fromConnectData(topic, null, record.sourcePartition()), utf8),
                new String(converter.fromConnectData(topic, null, record.sourceOffset()), utf8));
    }

    private static void restart(Plugins plugins, SourceConnector fixture,
                                List<Map<String, String>> configs) throws Exception {
        var phase = java.nio.file.Path.of(System.getProperty("fixture.test.phase"));
        System.setProperty("ddbkfcon.fixture.restart.phase", phase.toString());
        var saved = new HashMap<Map<String, ?>, Map<String, Object>>();
        var prior = new java.util.ArrayList<Object>();
        var keys = new java.util.ArrayList<Map<String, ?>>();
        for (int pass = 0; pass < 2; pass++) {
            for (int i = 0; i < 2; i++) {
                var task = (SourceTask) plugins.newTask(fixture.taskClass());
                var config = new HashMap<>(configs.get(i));
                config.put("task.class", fixture.taskClass().getName());
                initOffsetReader(task, config, saved);
                if (pass == 1) {
                    var previous = saved.remove(keys.get(i));
                    rejected(() -> task.start(config));
                    saved.put(keys.get(i), Map.of("sequence_number", 42L));
                    rejected(() -> task.start(config));
                    saved.put(keys.get(i), Map.of("sequence_number", "900719925474099399"));
                    rejected(() -> task.start(config));
                    saved.put(keys.get(i), previous);
                }
                task.start(config);
                var record = task.poll().getFirst();
                var value = (Map<?, ?>) record.value();
                var instance = value.get("instance");
                require(instance instanceof String && java.util.UUID.fromString((String) instance).toString().equals(instance));
                String sequence = "90071992547409930" + (i + 1 + 2 * pass);
                require(record.sourceOffset().equals(Map.of("sequence_number", sequence)));
                require(value.equals(Map.of("sequence_number", sequence, "instance", instance,
                        "restored", pass == 0 ? "none" : "90071992547409930" + (i + 1))));
                require(task.poll().isEmpty());
                if (pass == 0) {
                    prior.add(instance);
                    keys.add(record.sourcePartition());
                    saved.put(record.sourcePartition(), new HashMap<>(record.sourceOffset()));
                } else {
                    require(!prior.contains(instance) && record.sourcePartition().equals(keys.get(i)));
                }
                task.stop();
            }
            if (pass == 0) java.nio.file.Files.createFile(phase);
        }
    }

    private static void initOffsetReader(SourceTask task, Map<String, String> config,
                                         Map<Map<String, ?>, Map<String, Object>> saved) {
        initOffsetReader(task, config, saved, null);
    }

    private static void initOffsetReader(SourceTask task, Map<String, String> config,
                                         Map<Map<String, ?>, Map<String, Object>> saved,
                                         org.apache.kafka.connect.source.TransactionContext transaction) {
        task.initialize(new org.apache.kafka.connect.source.SourceTaskContext() {
            public Map<String, String> configs() { return config; }
            public org.apache.kafka.connect.source.TransactionContext transactionContext() { return transaction; }
            public org.apache.kafka.connect.storage.OffsetStorageReader offsetStorageReader() {
                return new org.apache.kafka.connect.storage.OffsetStorageReader() {
                    public <T> Map<String, Object> offset(Map<String, T> key) { return saved.get(key); }
                    public <T> Map<Map<String, T>, Map<String, Object>> offsets(
                            java.util.Collection<Map<String, T>> partitions) {
                        throw new UnsupportedOperationException();
                    }
                };
            }
        });
    }

    @FunctionalInterface
    private interface Action { void run() throws InterruptedException; }

    private static void rejected(Action action) throws InterruptedException {
        try { action.run(); } catch (ConnectException expected) { return; }
        throw new AssertionError("Expected ConnectException");
    }

    private static void require(boolean ok) {
        if (!ok) throw new AssertionError("Fixture lifecycle or record mismatch");
    }
}
