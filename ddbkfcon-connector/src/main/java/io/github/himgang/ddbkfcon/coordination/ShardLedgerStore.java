/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.github.himgang.ddbkfcon.coordination;

import static io.github.himgang.ddbkfcon.coordination.CheckpointWireCodec.require;

import io.github.himgang.ddbkfcon.coordination.CheckpointWireCodec.Shard;
import io.github.himgang.ddbkfcon.coordination.ShardLedger.Binding;
import io.github.himgang.ddbkfcon.coordination.ShardLedger.Entry;
import io.github.himgang.ddbkfcon.coordination.ShardLedger.Init;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.connect.errors.ConnectException;

/** Reads and writes the single-partition shard ledger topic.
 *
 * <p>A writer first fences every earlier writer of the topic, which also ends their open transactions, and
 * only then reads. Whichever instance opened last therefore holds the complete current ledger, even if it is
 * an old instance that started late, and every other instance's next commit fails. Fencing does not decide
 * which instance <em>should</em> be writing; a fenced instance must stop, not reopen in a loop.
 *
 * <p>The caller supplies the actual {@link Binding}, including topic IDs, and is responsible for the topic
 * being compacted and writable only by the connector and the init command. Not thread-safe. */
public final class ShardLedgerStore implements AutoCloseable {
    private static final Duration POLL = Duration.ofMillis(100);
    private static final Duration CLOSE = Duration.ofSeconds(2);

    private final Producer<byte[], byte[]> producer;
    private final String topic;
    private final Init init;
    private final Map<Shard, Entry> entries;
    private boolean unusable;

    private record Contents(Init init, Map<Shard, Entry> entries) { }

    private ShardLedgerStore(Producer<byte[], byte[]> producer, String topic, Contents contents) {
        this.producer = producer;
        this.topic = topic;
        this.init = contents.init();
        this.entries = contents.entries();
    }

    /** Operator command only. Fails unless the topic has never held a record. */
    public static void initialize(Map<String, ?> clientSettings, String topic, Init init, Duration timeout) {
        try (var producer = producer(clientSettings, topic);
                var committed = StoredCheckpointReader.consumer(clientSettings, "read_committed");
                var uncommitted = StoredCheckpointReader.consumer(clientSettings, "read_uncommitted")) {
            initialize(producer, committed, uncommitted, topic, init, timeout);
        }
    }

    static void initialize(Producer<byte[], byte[]> producer, Consumer<byte[], byte[]> committed,
                           Consumer<byte[], byte[]> uncommitted, String topic, Init init, Duration timeout) {
        producer.initTransactions();
        var partition = partition(committed, topic);
        require(uncommitted.endOffsets(List.of(partition), timeout).get(partition) == 0,
                "ledger topic has been used before; init needs a new topic");
        send(producer, topic, Map.of(ByteBuffer.wrap(ShardLedgerCodec.initKey()), ShardLedgerCodec.encodeInit(init)));
    }

    /** Takes over as the only writer, then reads the ledger and checks it belongs to this deployment. */
    public static ShardLedgerStore open(Map<String, ?> clientSettings, String topic, String ledgerId, Binding actual,
                                        Duration timeout) {
        var producer = producer(clientSettings, topic);
        try (var committed = StoredCheckpointReader.consumer(clientSettings, "read_committed");
                var uncommitted = StoredCheckpointReader.consumer(clientSettings, "read_uncommitted")) {
            return open(producer, committed, uncommitted, topic, ledgerId, actual, timeout);
        } catch (RuntimeException failure) {
            producer.close(CLOSE);
            throw failure;
        }
    }

    static ShardLedgerStore open(Producer<byte[], byte[]> producer, Consumer<byte[], byte[]> committed,
                                 Consumer<byte[], byte[]> uncommitted, String topic, String ledgerId, Binding actual,
                                 Duration timeout) {
        // Order matters: reading first would let another writer commit between the read and the fence.
        producer.initTransactions();
        return new ShardLedgerStore(producer, topic, read(committed, uncommitted, topic, ledgerId, actual, timeout));
    }

    /** Takes over as {@link #open} does. A ledger that never committed a record is initialized with what
     * {@code firstStart} returns; it must throw unless this really is a first start. It runs after every earlier
     * writer was fenced, so two instances cannot both initialize the ledger. */
    public static ShardLedgerStore openOrInitialize(Map<String, ?> clientSettings, String topic, Binding actual,
                                                    Supplier<Init> firstStart, Duration timeout) {
        var producer = producer(clientSettings, topic);
        try (var committed = StoredCheckpointReader.consumer(clientSettings, "read_committed");
                var uncommitted = StoredCheckpointReader.consumer(clientSettings, "read_uncommitted")) {
            return openOrInitialize(producer, committed, uncommitted, topic, actual, firstStart, timeout);
        } catch (RuntimeException failure) {
            producer.close(CLOSE);
            throw failure;
        }
    }

    static ShardLedgerStore openOrInitialize(Producer<byte[], byte[]> producer, Consumer<byte[], byte[]> committed,
                                             Consumer<byte[], byte[]> uncommitted, String topic, Binding actual,
                                             Supplier<Init> firstStart, Duration timeout) {
        producer.initTransactions();
        var found = scan(committed, uncommitted, topic, timeout);
        if (found.init() != null) return new ShardLedgerStore(producer, topic, admit(found, actual));
        var init = firstStart.get();
        send(producer, topic, Map.of(ByteBuffer.wrap(ShardLedgerCodec.initKey()), ShardLedgerCodec.encodeInit(init)));
        return new ShardLedgerStore(producer, topic, admit(new Contents(init, new HashMap<>()), actual));
    }

    /** Read-only view for tasks. Takes nothing over, so it can be superseded as soon as it returns. */
    public static Map<Shard, Entry> read(Map<String, ?> clientSettings, String topic, String ledgerId, Binding actual,
                                         Duration timeout) {
        try (var committed = StoredCheckpointReader.consumer(clientSettings, "read_committed");
                var uncommitted = StoredCheckpointReader.consumer(clientSettings, "read_uncommitted")) {
            return Map.copyOf(read(committed, uncommitted, topic, ledgerId, actual, timeout).entries());
        }
    }

    /** As above, for a connector configuration that does not name a ledger. */
    public static Map<Shard, Entry> read(Map<String, ?> clientSettings, String topic, Binding actual, Duration timeout) {
        try (var committed = StoredCheckpointReader.consumer(clientSettings, "read_committed");
                var uncommitted = StoredCheckpointReader.consumer(clientSettings, "read_uncommitted")) {
            return Map.copyOf(admit(scan(committed, uncommitted, topic, timeout), actual).entries());
        }
    }

    static Contents read(Consumer<byte[], byte[]> committed, Consumer<byte[], byte[]> uncommitted, String topic,
                         String ledgerId, Binding actual, Duration timeout) {
        var found = scan(committed, uncommitted, topic, timeout);
        ShardLedger.admit(found.init(), ledgerId, actual);
        return admit(found, actual);
    }

    private static Contents admit(Contents found, Binding actual) {
        ShardLedger.admit(found.init(), actual);
        found.entries().values().forEach(entry -> checkScope(found.init(), entry));
        return found;
    }

    /** Reads up to the end of the log, including any open transaction, and fails if that transaction does not
     * finish in time. The ledger has one writer with short transactions, so there is no per-shard exception. */
    private static Contents scan(Consumer<byte[], byte[]> committed, Consumer<byte[], byte[]> uncommitted,
                                 String topic, Duration timeout) {
        long deadline = System.nanoTime() + timeout.toNanos();
        var partition = partition(committed, topic);
        var assignment = List.of(partition);
        long end = uncommitted.endOffsets(assignment, timeout).get(partition);
        require(committed.beginningOffsets(assignment, timeout).get(partition) == 0, "ledger topic was trimmed");
        committed.assign(assignment);
        committed.seekToBeginning(assignment);
        Init init = null;
        var entries = new HashMap<Shard, Entry>();
        while (committed.position(partition, timeout) < end) {
            if (System.nanoTime() - deadline >= 0) {
                throw new ConnectException("Ledger is unavailable: unread or uncommitted records remain");
            }
            for (var record : committed.poll(POLL)) {
                if (Arrays.equals(record.key(), ShardLedgerCodec.initKey())) {
                    require(init == null, "ledger has a second init record");
                    init = ShardLedgerCodec.decodeInit(record.value());
                } else {
                    require(init != null, "ledger has no init record before its entries");
                    apply(entries, record);
                }
            }
        }
        return new Contents(init, entries);
    }

    /** Compaction may remove earlier versions of an entry, so only the versions present must move forward. */
    private static void apply(Map<Shard, Entry> entries, ConsumerRecord<byte[], byte[]> record) {
        require(record.value() != null, "ledger entry was deleted");
        var entry = ShardLedgerCodec.decodeRecord(record.key(), record.value());
        var prior = entries.put(entry.shard(), entry);
        require(prior == null || follows(prior, entry), "ledger entry moved backwards: " + entry.shard().shardId());
    }

    private static boolean follows(Entry prior, Entry next) {
        return next.mark() != null && ShardLedger.advance(prior, next.mark()).equals(next);
    }

    private static void checkScope(Init init, Entry entry) {
        require(entry.shard().streamIncarnation().equals(init.binding().streamIncarnation())
                && entry.slot() < init.binding().slotCount(), "ledger entry is outside this deployment");
    }

    public Init init() {
        return init;
    }

    public Map<Shard, Entry> entries() {
        return Map.copyOf(entries);
    }

    /** Commits new plans and advances atomically. Build them with {@link ShardLedger#plan} and
     * {@link ShardLedger#advance}. After any Kafka failure the outcome is unknown and this instance is unusable. */
    public void commit(Collection<Entry> changes) {
        if (unusable) throw new ConnectException("Ledger writer already failed; it must be reopened");
        if (changes.isEmpty()) return;
        var next = new HashMap<Shard, Entry>();
        var values = new HashMap<ByteBuffer, byte[]>();
        for (var entry : changes) {
            var prior = entries.get(entry.shard());
            require(prior != null ? follows(prior, entry) : entry.equals(ShardLedger.plan(init, entries, entry.shard(),
                    entry.slot(), entry.parentShardId(), entry.start(), entry.unreadSince(),
                    entry.generation())), "invalid ledger change");
            require(next.put(entry.shard(), entry) == null, "shard changed twice in one commit");
            values.put(ByteBuffer.wrap(CheckpointWireCodec.encodeKey(entry.shard())), ShardLedgerCodec.encodeEntry(entry));
        }
        unusable = true;
        send(producer, topic, values);
        unusable = false;
        entries.putAll(next);
    }

    private static void send(Producer<byte[], byte[]> producer, String topic, Map<ByteBuffer, byte[]> values) {
        try {
            producer.beginTransaction();
            values.forEach((key, value) -> producer.send(new ProducerRecord<>(topic, 0, key.array(), value)));
            producer.commitTransaction();
        } catch (KafkaException failure) {
            throw new ConnectException("Ledger write failed or another instance took over; its outcome is unknown", failure);
        }
    }

    private static TopicPartition partition(Consumer<byte[], byte[]> consumer, String topic) {
        var found = consumer.partitionsFor(topic);
        require(found != null && found.size() == 1, "ledger topic must exist with exactly one partition");
        return new TopicPartition(topic, 0);
    }

    /** The transactional ID depends only on the topic, so all writers of one ledger fence each other. */
    private static Producer<byte[], byte[]> producer(Map<String, ?> settings, String topic) {
        var config = new HashMap<String, Object>(settings);
        config.put("transactional.id", "ddbkfcon-ledger-" + topic);
        config.put("transaction.timeout.ms", 15_000);
        config.put("max.block.ms", 30_000);
        config.put("enable.idempotence", true);
        config.put("acks", "all");
        return new KafkaProducer<>(config, new ByteArraySerializer(), new ByteArraySerializer());
    }

    @Override public void close() {
        producer.close(CLOSE);
    }
}
