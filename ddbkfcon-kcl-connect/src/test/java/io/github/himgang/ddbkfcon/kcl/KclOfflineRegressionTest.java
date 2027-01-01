package io.github.himgang.ddbkfcon.kcl;

import java.lang.reflect.Proxy;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.testng.Assert;
import org.testng.annotations.Test;
import com.amazonaws.services.dynamodbv2.streamsadapter.AmazonDynamoDBStreamsAdapterClient;
import com.amazonaws.services.dynamodbv2.streamsadapter.StreamsSchedulerFactory;
import com.amazonaws.services.dynamodbv2.streamsadapter.polling.DynamoDBStreamsPollingConfig;
import com.amazonaws.services.dynamodbv2.streamsadapter.processor.DynamoDBStreamsShardRecordProcessor;
import com.amazonaws.services.dynamodbv2.streamsadapter.model.DynamoDBStreamsProcessRecordsInput;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.cloudwatch.CloudWatchAsyncClient;
import software.amazon.awssdk.services.dynamodb.DynamoDbAsyncClient;
import software.amazon.awssdk.services.dynamodb.streams.DynamoDbStreamsClient;
import software.amazon.kinesis.common.ConfigsBuilder;
import software.amazon.kinesis.common.InitialPositionInStream;
import software.amazon.kinesis.common.InitialPositionInStreamExtended;
import software.amazon.kinesis.leases.LeaseManagementFactory;
import software.amazon.kinesis.lifecycle.events.*;
import software.amazon.kinesis.metrics.MetricsLevel;
import software.amazon.kinesis.processor.ShardRecordProcessorFactory;

/** Negative startup-path evidence only, not a general fail-closed guarantee. */
public class KclOfflineRegressionTest {
    private static <T> T denyAll(Class<T> type, List<String> calls) {
        return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[]{type}, (p, m, a) -> {
            if (m.getName().equals("close")) return null;
            if (m.getName().equals("serviceName")) return "offline-fake";
            calls.add(type.getSimpleName() + "." + m.getName());
            if (CompletableFuture.class.isAssignableFrom(m.getReturnType())) {
                return CompletableFuture.failedFuture(new IllegalStateException("offline deny: " + m.getName()));
            }
            throw new IllegalStateException("offline deny: " + m.getName());
        }));
    }

    @Test(timeOut = 30000)
    public void adapterReplacesFactoryAndDeniedFirstDescribeStopsScheduler() throws Exception {
        List<String> calls = new CopyOnWriteArrayList<>();
        var dynamo = denyAll(DynamoDbAsyncClient.class, calls);
        var streams = denyAll(DynamoDbStreamsClient.class, calls);
        var cloudwatch = denyAll(CloudWatchAsyncClient.class, calls);
        var adapter = new AmazonDynamoDBStreamsAdapterClient(streams, Region.US_EAST_1);
        var tracker = StreamsSchedulerFactory.createSingleStreamTracker(
                "arn:aws:dynamodb:us-east-1:123456789012:table/offline/stream/2024-01-01T00:00:00.000",
                InitialPositionInStreamExtended.newInitialPosition(InitialPositionInStream.TRIM_HORIZON));
        ShardRecordProcessorFactory processor = () -> new DynamoDBStreamsShardRecordProcessor() {
            public void initialize(InitializationInput input) { throw new AssertionError("unexpected processing"); }
            public void processRecords(DynamoDBStreamsProcessRecordsInput input) { throw new AssertionError("unexpected processing"); }
            public void leaseLost(LeaseLostInput input) { }
            public void shardEnded(ShardEndedInput input) { }
            public void shutdownRequested(ShutdownRequestedInput input) { }
        };
        var b = new ConfigsBuilder(tracker, "offline-test", adapter, dynamo, cloudwatch, "worker", processor);
        var lease = b.leaseManagementConfig();
        var marker = denyAll(LeaseManagementFactory.class, calls);
        lease.leaseManagementFactory(marker);
        Assert.assertSame(lease.leaseManagementFactory(), marker);
        var scheduler = StreamsSchedulerFactory.createScheduler(b.checkpointConfig(),
                b.coordinatorConfig().maxInitializationAttempts(1).schedulerInitializationBackoffTimeMillis(100),
                lease, b.lifecycleConfig(), b.metricsConfig().metricsLevel(MetricsLevel.NONE), b.processorConfig(),
                b.retrievalConfig().retrievalSpecificConfig(new DynamoDBStreamsPollingConfig(adapter)), adapter);
        Assert.assertNotSame(lease.leaseManagementFactory(), marker);
        Assert.assertSame(scheduler.leaseManagementConfig().leaseManagementFactory(), lease.leaseManagementFactory());
        Thread thread = new Thread(scheduler, "offline-kcl-regression");
        thread.setDaemon(true);
        try {
            thread.start();
            thread.join(TimeUnit.SECONDS.toMillis(15));
            Assert.assertFalse(thread.isAlive(), "scheduler did not terminate after denied initialization");
            Assert.assertTrue(scheduler.shutdownComplete(), "scheduler did not complete shutdown");
            Assert.assertFalse(calls.isEmpty(), "no client operation observed");
            Assert.assertEquals(calls.get(0), "DynamoDbAsyncClient.describeTable");
            Assert.assertFalse(calls.stream().anyMatch(c -> c.startsWith("LeaseManagementFactory.")), "marker was called");
        } finally {
            // KCL shutdown can block. Never run it on the TestNG thread; the
            // Surefire fork deadline is the last resort for non-daemon leaks.
            AtomicReference<Throwable> cleanupFailure = new AtomicReference<>();
            Thread cleanup = new Thread(() -> {
                try {
                    scheduler.shutdown();
                } catch (Throwable t) {
                    cleanupFailure.compareAndSet(null, t);
                }
            }, "offline-kcl-shutdown");
            cleanup.setDaemon(true);
            cleanup.start();
            cleanup.join(TimeUnit.SECONDS.toMillis(3));
            Thread resources = new Thread(() -> {
                try {
                    ExecutorService schedulerExecutor = scheduler.executorService();
                    ExecutorService leaseExecutor = lease.executorService();
                    if (schedulerExecutor != null) schedulerExecutor.shutdownNow();
                    if (leaseExecutor != null && leaseExecutor != schedulerExecutor) leaseExecutor.shutdownNow();
                    dynamo.close(); streams.close(); cloudwatch.close();
                } catch (Throwable t) {
                    cleanupFailure.compareAndSet(null, t);
                }
            }, "offline-kcl-resources");
            resources.setDaemon(true);
            resources.start();
            resources.join(TimeUnit.SECONDS.toMillis(3));
            thread.interrupt();
            thread.join(TimeUnit.SECONDS.toMillis(3));
            Assert.assertFalse(cleanup.isAlive(), "scheduler cleanup did not terminate");
            Assert.assertFalse(resources.isAlive(), "resource cleanup did not terminate");
            Assert.assertFalse(thread.isAlive(), "scheduler thread survived cleanup");
            Assert.assertNull(cleanupFailure.get(), "scheduler shutdown failed");
            Assert.assertTrue(scheduler.executorService().awaitTermination(3, TimeUnit.SECONDS),
                    "scheduler executor did not terminate");
            if (lease.executorService() != null) {
                Assert.assertTrue(lease.executorService().awaitTermination(3, TimeUnit.SECONDS),
                        "lease executor did not terminate");
            }
        }
    }
}
