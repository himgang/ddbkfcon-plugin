package io.github.himgang.ddbkfcon.coordination;

import static io.github.himgang.ddbkfcon.coordination.ShardLedger.advance;
import static io.github.himgang.ddbkfcon.coordination.ShardLedger.plan;

import io.github.himgang.ddbkfcon.coordination.CheckpointWireCodec.*;
import io.github.himgang.ddbkfcon.coordination.ShardLedger.*;
import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.file.Files;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ExecutionException;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AlterConfigOp;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.serialization.ByteArraySerializer;

/** Disposable-broker check that competing ledger writers cannot overwrite each other from stale reads. */
public final class ShardLedgerProbe {
    private static final Duration WAIT = Duration.ofSeconds(10);
    private static final Shard ONE = new Shard("stream", "one");
    private static final Shard TWO = new Shard("stream", "two");

    private static Mark mark(Shard shard, long offset) {
        return new Mark(0, offset, new Checkpoint(1, shard, new Sequence("s" + offset), "b" + offset, 1, Kind.PROGRESS));
    }

    private static void require(boolean condition, String message) {
        if (!condition) throw new AssertionError(message);
    }

    private static void rejects(String reason, Runnable action) {
        try {
            action.run();
        } catch (RuntimeException expected) {
            require(String.valueOf(expected.getMessage()).contains(reason), "wrong rejection: " + expected);
            return;
        }
        throw new AssertionError("accepted, expected rejection: " + reason);
    }

    private static String create(Admin admin, String topic) throws Exception {
        // The creation result carries the ID; describing a topic this soon can fail.
        return admin.createTopics(List.of(new NewTopic(topic, Optional.of(1), Optional.of((short) 1))
                .configs(Map.of("cleanup.policy", "compact")))).topicId(topic).get().toString();
    }

    public static void main(String[] args) throws Exception {
        Map<String, Object> client = Map.of("bootstrap.servers", args[0]);
        String topic = args[1];
        try (var admin = Admin.create(client)) {
            var binding = new Binding(admin.describeCluster().clusterId().get(), "ddb", "stream", 2, "o", "w", create(admin, topic), "data");
            var init = new Init("ledger-1", binding, Instant.now());
            rejects("no init record", () -> ShardLedgerStore.open(client, topic, "ledger-1", binding, WAIT));
            ShardLedgerStore.initialize(client, topic, init, WAIT);
            rejects("used before", () -> ShardLedgerStore.initialize(client, topic, init, WAIT));

            var older = ShardLedgerStore.open(client, topic, "ledger-1", binding, WAIT);
            var planned = plan(init, older.entries(), ONE, 0, null, TrimHorizon.INSTANCE, init.createdAt(), 1);
            older.commit(List.of(planned));

            // A newer writer takes over; the older one can no longer write.
            var newer = ShardLedgerStore.open(client, topic, "ledger-1", binding, WAIT);
            var started = advance(planned, mark(ONE, 10));
            newer.commit(List.of(started));
            rejects("another instance", () -> older.commit(List.of(advance(planned, mark(ONE, 5)))));
            require(read(client, topic, binding).equals(Map.of(ONE, started)), "stale writer changed the ledger");

            // An old instance that starts late wins the fence, but must see what the newer one wrote.
            var late = ShardLedgerStore.open(client, topic, "ledger-1", binding, WAIT);
            require(late.entries().equals(Map.of(ONE, started)), "late writer read stale state: " + late.entries());
            rejects("does not move forward", () -> late.commit(List.of(
                    advance(late.entries().get(ONE), mark(ONE, 5)))));
            var second = plan(init, late.entries(), TWO, 1, null, TrimHorizon.INSTANCE, init.createdAt(), 1);
            late.commit(List.of(second));
            rejects("another instance", () -> newer.commit(List.of(advance(started, mark(ONE, 20)))));

            // A writer dies with an open transaction: readers wait or fail, and the next writer discards it.
            var abandoned = advance(started, mark(ONE, 30));
            var dead = new KafkaProducer<>(Map.<String, Object>of("bootstrap.servers", args[0], "transactional.id",
                    "ddbkfcon-ledger-" + topic, "transaction.timeout.ms", 60_000), new ByteArraySerializer(), new ByteArraySerializer());
            dead.initTransactions();
            dead.beginTransaction();
            dead.send(new ProducerRecord<>(topic, 0, CheckpointWireCodec.encodeKey(ONE), ShardLedgerCodec.encodeEntry(abandoned)));
            dead.flush();
            rejects("unavailable", () -> ShardLedgerStore.read(client, topic, "ledger-1", binding, Duration.ofSeconds(2)));
            var next = ShardLedgerStore.open(client, topic, "ledger-1", binding, WAIT);
            var expected = Map.of(ONE, started, TWO, second);
            require(next.entries().equals(expected), "abandoned transaction leaked: " + next.entries());
            require(read(client, topic, binding).equals(expected), "reader and writer disagree");
            for (var store : List.of(older, newer, late, next)) store.close();
            dead.close(Duration.ZERO);

            // A recreated topic is empty and has a new ID; neither may pass as a first start.
            var recreated = recreate(admin, topic);
            require(!recreated.equals(binding.ledgerTopicId()), "recreated topic kept its ID");
            rejects("no init record", () -> ShardLedgerStore.open(client, topic, "ledger-1", binding, WAIT));
        }
        initCommand(client, args[0]);
        System.out.println("PASS: stale, late and dead ledger writers cannot overwrite newer state; "
                + "open transactions and recreated topics are never read as older or fresh state");
    }

    /** The operator command and normal startup, against real cluster and topic identities. */
    private static void initCommand(Map<String, Object> client, String bootstrap) throws Exception {
        var directory = Files.createTempDirectory("ledger-init");
        var worker = Files.writeString(directory.resolve("worker.properties"),
                "bootstrap.servers=" + bootstrap + "\noffset.storage.topic=init-offsets\ngroup.id=connect\n"
                + "producer.max.request.size=" + LedgerDeployment.MAX_MESSAGE_BYTES + "\n").toString();
        var connector = Files.writeString(directory.resolve("connector.properties"), "name=ddb\ntasks.max=2\n"
                + "stream.arn=stream\ntopic=init-data\nwitness.topic=init-witness\nledger.topic=init-ledger\n").toString();
        var settings = new LedgerDeployment.Settings("ddb", "stream", 2, "init-data", "init-offsets", "init-witness", "init-ledger");
        try (var admin = Admin.create(client)) {
            create(admin, "init-offsets");
            create(admin, "init-ledger");
            admin.createTopics(List.of(new NewTopic("init-data", 1, (short) 1))).all().get();
            require(init(1, worker, connector).contains("not confirmed"), "missing witness topic was accepted");
            admin.createTopics(List.of(new NewTopic("init-witness", 1, (short) 1))).all().get();
            require(init(1, worker, connector).contains("max.message.bytes"), "data topic with small messages was accepted");
            admin.incrementalAlterConfigs(Map.of(new ConfigResource(ConfigResource.Type.TOPIC, "init-data"),
                    List.of(new AlterConfigOp(new ConfigEntry("max.message.bytes",
                            Integer.toString(LedgerDeployment.MAX_MESSAGE_BYTES)), AlterConfigOp.OpType.SET)))).all().get();
            for (int i = 0; i < 50 && init(-1, worker, connector).contains("max.message.bytes"); i++) Thread.sleep(100);
            require(init(1, worker, connector).contains("init-witness must set"), "expiring witness topic was accepted");
            recreate(admin, "init-witness");
            require(init(0, worker, connector).contains("nothing was written"), "check did not pass");
            rejects("no init record", () -> LedgerDeployment.open(client, settings, "x", WAIT));
            // The failed open used the ledger only to fence; it must still count as unused.
            var output = init(0, worker, connector, LedgerInit.CONFIRM);
            var id = output.lines().filter(line -> line.startsWith("ledger.id=")).findFirst().orElseThrow().substring(10);
            require(init(1, worker, connector, LedgerInit.CONFIRM).contains("used before"), "second init was accepted");
            LedgerDeployment.open(client, settings, id, WAIT).close();
            rejects("different ledger", () -> LedgerDeployment.open(client, settings, "x", WAIT));

            recreate(admin, "init-witness");
            rejects("witness topic was recreated", () -> LedgerDeployment.open(client, settings, id, WAIT));
        }
        System.out.println("PASS: init needs explicit confirmation and unused, durable topics, runs once, and startup "
                + "rejects a recreated witness topic");
    }

    private static String init(int expected, String... args) {
        var bytes = new ByteArrayOutputStream();
        var output = new PrintStream(bytes, true);
        int status = LedgerInit.run(args, output, output);
        require(expected == -1 || status == expected, "init returned " + status + ": " + bytes);
        return bytes.toString();
    }

    private static String recreate(Admin admin, String topic) throws Exception {
        admin.deleteTopics(List.of(topic)).all().get();
        for (int i = 0; ; i++) {
            try {
                return create(admin, topic);
            } catch (ExecutionException pending) {
                if (i == 50) throw pending;
                Thread.sleep(100);
            }
        }
    }

    private static Map<Shard, Entry> read(Map<String, Object> client, String topic, Binding binding) {
        return ShardLedgerStore.read(client, topic, "ledger-1", binding, WAIT);
    }
}
