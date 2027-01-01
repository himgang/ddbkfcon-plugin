package io.github.himgang.ddbkfcon.connector;

import static org.testng.Assert.*;
import io.github.himgang.ddbkfcon.connector.FixedSlotAlphaBoundary.Evidence;
import io.github.himgang.ddbkfcon.connector.FixedSlotAlphaBoundary.WorkerLaunch;
import io.github.himgang.ddbkfcon.coordination.FixedSlotOwnershipValidator.*;
import io.github.himgang.ddbkfcon.coordination.SealedAlphaProfileValidator;
import io.github.himgang.ddbkfcon.coordination.SealedAlphaProfileValidator.*;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.kafka.connect.errors.ConnectException;
import org.testng.annotations.Test;

public class FixedSlotAlphaBoundaryTest {
    private static final Map<String, String> WORKER = Map.of(
            "bootstrap.servers", "localhost:9092", "group.id", "group", "config.storage.topic", "cfg",
            "offset.storage.topic", "offsets", "status.storage.topic", "status", "key.converter", "key",
            "value.converter", "value", "header.converter", "header", "config.providers", "",
            "exactly.once.source.support", "enabled");
    private static final Map<String, String> CONNECTOR = Map.of(
            "name", "ddb", "connector.class", DdbSourceConnector.class.getName(), "tasks.max", "2",
            "transforms", "", "errors.tolerance", "none", "exactly.once.support", "required",
            "transaction.boundary", "poll", "stream.arn", "stream", "topic", "data",
            "witness.topic", "witness");
    private static final Map<String, String> DIGESTS = Map.of("plugin", "a".repeat(64));
    private static final Profile SEAL = SealedAlphaProfileValidator.seal(
            new Pins("alpha-v1", "cluster", "stream", 2, "data", "witness", DIGESTS),
            props(WORKER), props(CONNECTOR));
    private static final WorkerLaunch WORKER_LAUNCH = new WorkerLaunch(props(WORKER), props(WORKER),
            "3.9.1", "cluster", DIGESTS);
    private static final Deployment DEPLOYMENT = new Deployment("group", "ddb", "offsets", "stream");
    private static final Set<String> SHARDS = Set.of("shard-a", "shard-b");
    private static final Manifest MANIFEST = manifest(DEPLOYMENT, 3, "1", List.of("shard-b", "shard-a"), List.of());
    private static final FreshStart FRESH = new FreshStart(DEPLOYMENT, Set.of("0", "1"), 3);
    private static final Evidence AUTHORIZED = new Evidence(SEAL, WORKER_LAUNCH, new VerifiedFresh(SEAL),
            MANIFEST, FRESH, SHARDS);
    private static final Evidence PUBLISHED = new Evidence(SEAL, WORKER_LAUNCH, new VerifiedFresh(SEAL),
            MANIFEST, new PublishedHead(MANIFEST), SHARDS);
    private final DdbSourceConnector connector = new DdbSourceConnector();
    private final DdbSourceTask task = new DdbSourceTask();

    @Test
    public void missingAuthorityFailsClosed() {
        assertThrows(IllegalArgumentException.class, () -> publish(2, null));
        assertThrows(IllegalArgumentException.class, () -> task.checkFixedSlotTaskConfig(0, List.of(), null));
        assertThrows(IllegalArgumentException.class, () -> publish(2,
                new Evidence(SEAL, WORKER_LAUNCH, null, MANIFEST, FRESH, SHARDS)));
        assertThrows(IllegalArgumentException.class, () -> publish(2,
                new Evidence(SEAL, WORKER_LAUNCH, new VerifiedFresh(SEAL), MANIFEST, null, SHARDS)));
    }

    @Test
    public void previewAndAdmissionKeepEverySlotInIndexOrder() {
        var configs = publish(2, AUTHORIZED);
        assertEquals(configs.size(), 2);
        assertEquals(configs.get(0).get("assigned.shards"), "shard-a,shard-b");
        assertEquals(configs.get(1).get("assigned.shards"), "");
        for (int i = 0; i < 2; i++) {
            assertEquals(configs.get(i).get("alpha.slot"), Integer.toString(i));
            assertEquals(configs.get(i).get("alpha.generation"), "3");
            task.checkFixedSlotTaskConfig(i, props(configs.get(i)), PUBLISHED);
        }
        assertThrows(UnsupportedOperationException.class, () -> configs.removeFirst());
        assertThrows(UnsupportedOperationException.class, () -> configs.getFirst().clear());
        assertThrows(ConnectException.class, () -> connector.start(CONNECTOR));
        assertThrows(ConnectException.class, () -> connector.taskConfigs(2));
        assertThrows(ConnectException.class, () -> task.start(configs.getFirst()));
        assertThrows(ConnectException.class, task::poll);
    }

    @Test
    public void cannotPublishIncompleteOrDifferentSlotSet() {
        assertThrows(IllegalArgumentException.class, () -> publish(1, AUTHORIZED));
        assertThrows(IllegalArgumentException.class, () -> publish(3, AUTHORIZED));
        reject(manifest(DEPLOYMENT, 3, "1", List.of("shard-a"), List.of()), FRESH, SHARDS);
        reject(manifest(DEPLOYMENT, 3, "1", List.of("shard-a"), List.of("shard-a")), FRESH, SHARDS);
        reject(manifest(DEPLOYMENT, 3, "2", List.of("shard-a", "shard-b"), List.of()),
                new FreshStart(DEPLOYMENT, Set.of("0", "2"), 3), SHARDS);
        reject(manifest(DEPLOYMENT, 3, "1", List.of("shard-a,shard-b"), List.of()), FRESH,
                Set.of("shard-a,shard-b"));
    }

    @Test
    public void cannotPublishMismatchedDeploymentOrDriftedSettings() {
        var other = new Deployment("group", "ddb", "another-offset-store", "stream");
        reject(manifest(other, 3, "1", List.of("shard-a", "shard-b"), List.of()),
                new FreshStart(other, Set.of("0", "1"), 3), SHARDS);
        var worker = new WorkerLaunch(props(WORKER), props(WORKER), "3.9.1", "wrong-cluster", DIGESTS);
        assertThrows(IllegalArgumentException.class, () -> publish(2,
                new Evidence(SEAL, worker, new VerifiedFresh(SEAL), MANIFEST, FRESH, SHARDS)));
        var submitted = new ArrayList<>(props(CONNECTOR));
        submitted.add(new Property("topic", "data"));
        assertThrows(IllegalArgumentException.class,
                () -> connector.previewFixedSlotTaskConfigs(2, submitted, AUTHORIZED));
    }

    @Test
    public void restartRequiresPriorOwnershipAndRetainsHistoricalPins() {
        var restart = new VerifiedRestart(SEAL, props(CONNECTOR));
        assertThrows(IllegalArgumentException.class, () -> publish(2,
                new Evidence(SEAL, WORKER_LAUNCH, restart, MANIFEST, FRESH, SHARDS)));
        var continuation = new Continuation(MANIFEST, 4);
        var extended = manifest(DEPLOYMENT, 4, "1", List.of("shard-a", "shard-b"), List.of("shard-c"));
        var trusted = new Evidence(SEAL, WORKER_LAUNCH, restart, extended, continuation, Set.of("shard-c"));
        var configs = publish(2, trusted);
        assertEquals(configs.get(0).get("assigned.shards"), "shard-a,shard-b");
        assertEquals(configs.get(1).get("assigned.shards"), "shard-c");
        var published = new Evidence(SEAL, WORKER_LAUNCH, restart, extended, new PublishedHead(extended),
                Set.of("shard-c"));
        task.checkFixedSlotTaskConfig(1, props(configs.get(1)), published);
        assertThrows(IllegalArgumentException.class,
                () -> task.checkFixedSlotTaskConfig(0, props(publish(2, AUTHORIZED).get(0)), published));
        reject(MANIFEST, continuation, SHARDS);
        reject(manifest(DEPLOYMENT, 4, "1", List.of("shard-a"), List.of("shard-b")), continuation, SHARDS);
    }

    @Test
    public void taskPayloadCannotAuthorizeTamperingOrChooseItsSlot() {
        var config = publish(2, AUTHORIZED).getFirst();
        assertThrows(IllegalArgumentException.class, () -> task.checkFixedSlotTaskConfig(1, props(config), PUBLISHED));
        assertThrows(IllegalArgumentException.class, () -> task.checkFixedSlotTaskConfig(-1, props(config), PUBLISHED));
        for (var key : List.of("alpha.profile", "alpha.slot", "alpha.generation", "assigned.shards", "topic")) {
            var tampered = new HashMap<>(config);
            tampered.put(key, "forged");
            assertThrows(IllegalArgumentException.class,
                    () -> task.checkFixedSlotTaskConfig(0, props(tampered), PUBLISHED));
        }
        var duplicates = new ArrayList<>(props(config));
        duplicates.add(new Property("alpha.slot", "0"));
        assertThrows(IllegalArgumentException.class, () -> task.checkFixedSlotTaskConfig(0, duplicates, PUBLISHED));
    }

    private List<Map<String, String>> publish(int count, Evidence evidence) {
        return connector.previewFixedSlotTaskConfigs(count, props(CONNECTOR), evidence);
    }

    private void reject(Manifest proposed, Authorization auth, Set<String> discovered) {
        assertThrows(IllegalArgumentException.class, () -> publish(2,
                new Evidence(SEAL, WORKER_LAUNCH, new VerifiedFresh(SEAL), proposed, auth, discovered)));
    }

    private static Manifest manifest(Deployment deployment, long gen, String second,
                                     List<String> firstShards, List<String> secondShards) {
        return new Manifest(deployment, gen, List.of(new Slot(second, gen, secondShards),
                new Slot("0", gen, firstShards)));
    }

    private static List<Property> props(Map<String, String> settings) {
        return settings.entrySet().stream().map(e -> new Property(e.getKey(), e.getValue())).toList();
    }
}
