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

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Supplier;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.apache.kafka.connect.errors.ConnectException;

/** Creates the witness and ledger topics if neither holds anything yet. Existing topics are left as they are;
 * {@link LedgerDeployment} checks their settings. */
public final class InternalTopics {
    /** Recovery state must survive a broker failure, and never expire. */
    private static final Map<String, String> LEDGER = Map.of("cleanup.policy", "compact",
            "unclean.leader.election.enable", "false");
    /** Small segments let compaction keep the topic short, because every task start reads all of it. The lag keeps
     * recent history whole for a coordinator that fell behind. */
    private static final Map<String, String> WITNESS = Map.of("cleanup.policy", "compact",
            "unclean.leader.election.enable", "false", "segment.bytes", "16777216", "min.compaction.lag.ms", "3600000");

    /** How long brokers may disagree about a new topic. They normally agree within a second. */
    static final Duration PROPAGATION = Duration.ofSeconds(10);

    private InternalTopics() { }

    /** The replication factor is null for the broker's default. */
    public static void prepare(Map<String, ?> clientSettings, String witness, String ledger, Short replication,
                               Duration timeout) {
        try (var admin = Admin.create(new HashMap<>(clientSettings))) {
            prepare(admin, witness, ledger, replication, timeout);
        }
    }

    static void prepare(Admin admin, String witness, String ledger, Short replication, Duration timeout) {
        try {
            long deadline = System.nanoTime() + timeout.toNanos();
            var sizes = sizes(admin, List.of(witness, ledger), timeout);
            requireConsistent(witness, ledger, sizes.get(witness), sizes.get(ledger));
            var missing = new ArrayList<NewTopic>();
            for (var topic : List.of(witness, ledger)) {
                if (!sizes.containsKey(topic)) {
                    missing.add(new NewTopic(topic, Optional.of(1), Optional.ofNullable(replication))
                            .configs(topic.equals(witness) ? WITNESS : LEDGER));
                }
            }
            for (var created : admin.createTopics(missing).values().entrySet()) {
                try {
                    get(created.getValue(), timeout, "create topic " + created.getKey());
                } catch (ConnectException failure) {
                    if (!(failure.getCause() instanceof TopicExistsException)) throw failure;
                }
            }
            // A new topic can take a moment to become visible on every broker.
            while (sizes(admin, List.of(witness, ledger), timeout).size() < 2) {
                if (System.nanoTime() - deadline >= 0) throw new ConnectException("The internal topics did not become available");
                Thread.sleep(200);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new ConnectException("Interrupted while preparing the internal topics", e);
        }
    }

    /** A size is null for a topic that does not exist. Losing only one of the two must not look like a first start. */
    static void requireConsistent(String witness, String ledger, Long witnessSize, Long ledgerSize) {
        boolean witnessUsed = witnessSize != null && witnessSize > 0;
        boolean ledgerUsed = ledgerSize != null && ledgerSize > 0;
        if (ledgerUsed && witnessSize == null) {
            throw new ConnectException("Saved progress is incomplete: topic " + witness + " is missing, but " + ledger
                    + " has records. " + START_OVER);
        }
        if (witnessUsed && !ledgerUsed) {
            throw new ConnectException("Saved progress is incomplete: topic " + ledger + " is "
                    + (ledgerSize == null ? "missing" : "empty") + ", but " + witness + " has records. " + START_OVER);
        }
    }

    public static final String START_OVER = "Restore it, or use a new connector name to start over; changes that DynamoDB "
            + "has already deleted would then be missed";

    /** Repeats a check for a while if a broker does not know a topic. Each broker learns of a new topic in its own time,
     * so one can deny a topic that another has just described. */
    static <T> T whileUnknown(Duration limit, Supplier<T> check) {
        long deadline = System.nanoTime() + limit.toNanos();
        while (true) {
            try {
                return check.get();
            } catch (ConnectException failure) {
                if (!(failure.getCause() instanceof UnknownTopicOrPartitionException)
                        || System.nanoTime() - deadline >= 0) throw failure;
            }
            try {
                Thread.sleep(200);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new ConnectException("Interrupted while waiting for a topic", e);
            }
        }
    }

    /** A topic's partitions. A consumer gets an empty list, not an error, from a broker that does not know the topic. */
    static List<TopicPartition> partitions(Consumer<?, ?> consumer, String topic) {
        return whileUnknown(PROPAGATION, () -> {
            var found = consumer.partitionsFor(topic);
            if (found == null || found.isEmpty()) {
                throw new ConnectException("Topic " + topic + " has no partitions", new UnknownTopicOrPartitionException());
            }
            return found.stream().map(info -> new TopicPartition(info.topic(), info.partition())).toList();
        });
    }

    private static Map<String, Long> sizes(Admin admin, List<String> topics, Duration timeout) {
        return whileUnknown(PROPAGATION, () -> sizesNow(admin, topics, timeout));
    }

    /** How many records each existing topic has ever held, including aborted ones. */
    private static Map<String, Long> sizesNow(Admin admin, List<String> topics, Duration timeout) {
        var partitions = new HashMap<String, Set<TopicPartition>>();
        for (var requested : admin.describeTopics(topics).topicNameValues().entrySet()) {
            try {
                var found = new HashSet<TopicPartition>();
                get(requested.getValue(), timeout, "describe topic " + requested.getKey()).partitions()
                        .forEach(partition -> found.add(new TopicPartition(requested.getKey(), partition.partition())));
                partitions.put(requested.getKey(), found);
            } catch (ConnectException failure) {
                if (!(failure.getCause() instanceof UnknownTopicOrPartitionException)) throw failure;
            }
        }
        var wanted = new HashMap<TopicPartition, OffsetSpec>();
        partitions.values().forEach(found -> found.forEach(partition -> wanted.put(partition, OffsetSpec.latest())));
        var ends = get(admin.listOffsets(wanted).all(), timeout, "read the end of the internal topics");
        var result = new HashMap<String, Long>();
        partitions.forEach((topic, found) -> result.put(topic,
                found.stream().mapToLong(partition -> ends.get(partition).offset()).sum()));
        return result;
    }

    private static <T> T get(KafkaFuture<T> future, Duration timeout, String action) {
        try {
            return future.get(timeout.toMillis(), TimeUnit.MILLISECONDS);
        } catch (ExecutionException e) {
            throw new ConnectException("Cannot " + action + ": " + e.getCause().getMessage(), e.getCause());
        } catch (TimeoutException e) {
            throw new ConnectException("Timed out trying to " + action, e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new ConnectException("Interrupted while trying to " + action, e);
        }
    }
}
