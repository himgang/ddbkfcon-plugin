package io.github.himgang.ddbkfcon;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.kafka.common.utils.Time;
import org.apache.kafka.connect.source.SourceTask;
import org.apache.kafka.connect.storage.Converter;
import org.apache.kafka.connect.storage.OffsetBackingStore;
import org.apache.kafka.connect.storage.OffsetStorageWriter;
import org.apache.kafka.connect.util.Callback;
import org.testng.annotations.Test;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;
import static org.testng.Assert.*;

/** Kafka Connect 3.9.1 implementation-specific interleaving, not a checkpoint safety proof.
 * The worker is a constructor-bypassing Mockito mock calling real methods; its metrics are
 * stubbed. The offset writer is a real-method spy; task, config, converter and store are mocks.
 * The first commit pauses before an empty beginFlush, while an acknowledged record is moved
 * into the worker snapshot. It then finishes empty; a second commit flushes that snapshot.
 * The mocked store completes immediately and does not establish durable persistence.
 */
public class WorkerCheckpointRaceTest {
    private static void inject(Object target, Class<?> owner, String name, Object value) throws Exception {
        Field field = owner.getDeclaredField(name);
        field.setAccessible(true);
        field.set(target, value);
    }

    private static Class<?> runtimeClass(String name) throws Exception {
        return Class.forName("org.apache.kafka.connect.runtime." + name);
    }

    private static Method method(Class<?> owner, String name, Class<?>... types) throws Exception {
        Method method = owner.getDeclaredMethod(name, types);
        method.setAccessible(true);
        return method;
    }

    @Test
    public void emptyFlushCommitsTaskAndPreservesConcurrentOffset() throws Exception {
        List<String> trace = new CopyOnWriteArrayList<>();
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        Class<?> workerClass = runtimeClass("WorkerSourceTask");
        Class<?> abstractWorkerClass = runtimeClass("AbstractWorkerSourceTask");
        Class<?> workerTaskClass = runtimeClass("WorkerTask");
        Class<?> recordsClass = runtimeClass("SubmittedRecords");
        Class<?> offsetsClass = runtimeClass("SubmittedRecords$CommittableOffsets");
        Object worker = mock(workerClass, CALLS_REAL_METHODS);
        org.apache.kafka.connect.runtime.WorkerConfig config = mock(org.apache.kafka.connect.runtime.WorkerConfig.class);
        SourceTask task = mock(SourceTask.class);
        OffsetBackingStore store = mock(OffsetBackingStore.class);
        Converter converter = mock(Converter.class);
        when(converter.fromConnectData(anyString(), any(), any())).thenReturn(new byte[]{1});
        when(store.set(anyMap(), any())).thenAnswer(call -> {
            trace.add("store.set");
            Callback<Void> callback = call.getArgument(1);
            callback.onCompletion(null, null);
            return CompletableFuture.completedFuture(null);
        });
        OffsetStorageWriter writer = spy(new OffsetStorageWriter(store, "test", converter, converter));
        AtomicInteger flushCount = new AtomicInteger();
        doAnswer(call -> {
            int count = flushCount.incrementAndGet();
            trace.add("beginFlush." + count);
            if (count == 1) {
                entered.countDown();
                if (!release.await(5, TimeUnit.SECONDS)) throw new AssertionError("release timed out");
            }
            boolean flush = (boolean) call.callRealMethod();
            trace.add("beginFlush.result." + flush);
            return flush;
        }).when(writer).beginFlush(anyLong(), any(TimeUnit.class));
        doAnswer(call -> { trace.add("task.commit"); return null; }).when(task).commit();
        when(config.getLong(org.apache.kafka.connect.runtime.WorkerConfig.OFFSET_COMMIT_TIMEOUT_MS_CONFIG)).thenReturn(10000L);
        inject(worker, abstractWorkerClass, "workerConfig", config);
        inject(worker, abstractWorkerClass, "offsetWriter", writer);
        inject(worker, abstractWorkerClass, "task", task);
        inject(worker, workerTaskClass, "time", Time.SYSTEM);
        Field empty = offsetsClass.getDeclaredField("EMPTY");
        empty.setAccessible(true);
        var constructor = recordsClass.getDeclaredConstructor();
        constructor.setAccessible(true);
        Object records = constructor.newInstance();
        inject(worker, workerClass, "committableOffsets", empty.get(null));
        inject(worker, workerClass, "submittedRecords", records);
        Method recordSuccess = method(workerTaskClass, "recordCommitSuccess", long.class);
        recordSuccess.invoke(doNothing().when(worker), anyLong());
        Method commit = method(workerClass, "commitOffsets");
        Method submit = method(recordsClass, "submit", Map.class, Map.class);
        Method update = method(workerClass, "updateCommittableOffsets");
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            Future<Boolean> first = executor.submit(() -> (Boolean) commit.invoke(worker));
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            Map<String, Object> partition = Map.of("p", "one");
            Map<String, Object> offset = Map.of("position", 1);
            Object record = submit.invoke(records, partition, offset);
            method(record.getClass(), "ack").invoke(record);
            update.invoke(worker);
            trace.add("concurrent.snapshot");
            release.countDown();
            assertTrue(first.get(5, TimeUnit.SECONDS));
            verify(store, never()).set(anyMap(), any());
            assertTrue(executor.submit(() -> (Boolean) commit.invoke(worker)).get(5, TimeUnit.SECONDS));
            verify(writer).offset(partition, offset);
            verify(store, times(1)).set(anyMap(), any());
            assertEquals(trace, List.of("beginFlush.1", "concurrent.snapshot", "beginFlush.result.false",
                    "task.commit", "beginFlush.2", "beginFlush.result.true", "store.set", "task.commit"));
        } finally {
            release.countDown();
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS), "commit executor leaked a thread");
        }
    }
}
