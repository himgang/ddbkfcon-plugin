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
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.CreateTopicsResult;
import org.apache.kafka.clients.admin.DescribeTopicsResult;
import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.admin.ListOffsetsResult.ListOffsetsResultInfo;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.apache.kafka.common.internals.KafkaFutureImpl;
import org.apache.kafka.connect.errors.ConnectException;
import org.testng.annotations.Test;

import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;
import static org.testng.Assert.*;

public class InternalTopicsTest {
    @Test
    public void losingOneTopicIsNotAFirstStart() {
        // Neither was used, or both still exist.
        for (var sizes : new Long[][]{{null, null}, {0L, null}, {null, 0L}, {0L, 0L}, {5L, 7L}, {0L, 7L}}) {
            InternalTopics.requireConsistent("w", "l", sizes[0], sizes[1]);
        }
        assertRejected("topic w is missing", null, 7L);
        assertRejected("topic l is missing", 5L, null);
        assertRejected("topic l is empty", 5L, 0L);
    }

    /** One broker describes the new topics while another, asked for their sizes, does not know them yet. */
    @Test
    public void waitsForEveryBrokerToLearnOfNewTopics() {
        var admin = mock(Admin.class);
        var unknown = InternalTopicsTest.<TopicDescription>failed();
        var missing = mock(DescribeTopicsResult.class);
        when(missing.topicNameValues()).thenReturn(Map.of("w", unknown, "l", unknown));
        var described = mock(DescribeTopicsResult.class);
        when(described.topicNameValues()).thenReturn(Map.of("w", topic("w"), "l", topic("l")));
        when(admin.describeTopics(anyCollection())).thenReturn(missing, described);
        var created = mock(CreateTopicsResult.class);
        when(created.values()).thenReturn(Map.of("w", KafkaFuture.completedFuture(null), "l", KafkaFuture.completedFuture(null)));
        when(admin.createTopics(anyCollection())).thenReturn(created);
        var none = mock(ListOffsetsResult.class);
        when(none.all()).thenReturn(KafkaFuture.completedFuture(Map.of()));
        var denied = mock(ListOffsetsResult.class);
        when(denied.all()).thenReturn(failed());
        var empty = mock(ListOffsetsResult.class);
        var end = new ListOffsetsResultInfo(0, -1, java.util.Optional.empty());
        when(empty.all()).thenReturn(KafkaFuture.completedFuture(
                Map.of(new TopicPartition("w", 0), end, new TopicPartition("l", 0), end)));
        when(admin.listOffsets(anyMap())).thenReturn(none, denied, denied, empty);

        InternalTopics.prepare(admin, "w", "l", null, Duration.ofSeconds(5));

        verify(admin, times(4)).listOffsets(anyMap());
    }

    @Test
    public void waitsForABrokerThatAnswersWithNoPartitions() {
        Consumer<?, ?> consumer = mock(Consumer.class);
        when(consumer.partitionsFor("w")).thenReturn(List.of(), null, List.of(new PartitionInfo("w", 0, null, null, null)));
        assertEquals(InternalTopics.partitions(consumer, "w"), List.of(new TopicPartition("w", 0)));
        verify(consumer, times(3)).partitionsFor("w");
    }

    @Test
    public void aMissingTopicOrAnotherErrorStillFails() {
        var calls = new AtomicInteger();
        var lost = expectThrows(ConnectException.class, () -> InternalTopics.whileUnknown(Duration.ofMillis(300), () -> {
            calls.incrementAndGet();
            throw new ConnectException("gone", new UnknownTopicOrPartitionException());
        }));
        assertEquals(lost.getMessage(), "gone");
        assertTrue(calls.get() > 1);
        calls.set(0);
        expectThrows(ConnectException.class, () -> InternalTopics.whileUnknown(Duration.ofSeconds(5), () -> {
            calls.incrementAndGet();
            throw new ConnectException("denied", new org.apache.kafka.common.errors.TopicAuthorizationException("w"));
        }));
        assertEquals(calls.get(), 1);
    }

    private static <T> KafkaFuture<T> failed() {
        var future = new KafkaFutureImpl<T>();
        future.completeExceptionally(new UnknownTopicOrPartitionException());
        return future;
    }

    private static KafkaFuture<TopicDescription> topic(String name) {
        var node = new Node(1, "broker", 9092);
        return KafkaFuture.completedFuture(new TopicDescription(name, false,
                List.of(new TopicPartitionInfo(0, node, List.of(node), List.of(node)))));
    }

    private static void assertRejected(String reason, Long witness, Long ledger) {
        var failure = expectThrows(ConnectException.class,
                () -> InternalTopics.requireConsistent("w", "l", witness, ledger));
        assertTrue(failure.getMessage().contains(reason), failure.getMessage());
    }
}
