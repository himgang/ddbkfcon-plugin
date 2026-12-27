package org.example.ddbkfcon.coordination;

import static org.example.ddbkfcon.coordination.ShardLedger.advance;
import static org.example.ddbkfcon.coordination.ShardLedger.plan;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.example.ddbkfcon.coordination.CheckpointWireCodec.*;
import org.example.ddbkfcon.coordination.ShardLedger.*;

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
        admin.createTopics(List.of(new NewTopic(topic, Optional.of(1), Optional.of((short) 1))
                .configs(Map.of("cleanup.policy", "compact")))).all().get();
        return admin.describeTopics(List.of(topic)).allTopicNames().get().get(topic).topicId().toString();
    }

    public static void main(String[] args) throws Exception {
        Map<String, Object> client = Map.of("bootstrap.servers", args[0]);
        String topic = args[1];
        try (var admin = Admin.create(client)) {
            var binding = new Binding(admin.describeCluster().clusterId().get(), "ddb", "stream", 2, "o", "w", create(admin, topic));
            var init = new Init("ledger-1", binding);
            rejects("no init record", () -> ShardLedgerStore.open(client, topic, "ledger-1", binding, WAIT));
            ShardLedgerStore.initialize(client, topic, init, WAIT);
            rejects("used before", () -> ShardLedgerStore.initialize(client, topic, init, WAIT));

            var older = ShardLedgerStore.open(client, topic, "ledger-1", binding, WAIT);
            var planned = plan(init, older.entries(), ONE, 0, null, TrimHorizon.INSTANCE, 1);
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
            var second = plan(init, late.entries(), TWO, 1, null, TrimHorizon.INSTANCE, 1);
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
            admin.deleteTopics(List.of(topic)).all().get();
            String recreated = null;
            for (int i = 0; recreated == null; i++) {
                try {
                    recreated = create(admin, topic);
                } catch (java.util.concurrent.ExecutionException pending) {
                    if (i == 50) throw pending;
                    Thread.sleep(100);
                }
            }
            require(!recreated.equals(binding.ledgerTopicId()), "recreated topic kept its ID");
            rejects("no init record", () -> ShardLedgerStore.open(client, topic, "ledger-1", binding, WAIT));
        }
        System.out.println("PASS: stale, late and dead ledger writers cannot overwrite newer state; "
                + "open transactions and recreated topics are never read as older or fresh state");
    }

    private static Map<Shard, Entry> read(Map<String, Object> client, String topic, Binding binding) {
        return ShardLedgerStore.read(client, topic, "ledger-1", binding, WAIT);
    }
}
