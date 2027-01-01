package io.github.himgang.ddbkfcon.connector;

import io.github.himgang.ddbkfcon.coordination.FixedSlotOwnershipValidator;
import io.github.himgang.ddbkfcon.coordination.FixedSlotOwnershipValidator.Authorization;
import io.github.himgang.ddbkfcon.coordination.FixedSlotOwnershipValidator.Deployment;
import io.github.himgang.ddbkfcon.coordination.FixedSlotOwnershipValidator.FreshStart;
import io.github.himgang.ddbkfcon.coordination.FixedSlotOwnershipValidator.Manifest;
import io.github.himgang.ddbkfcon.coordination.FixedSlotOwnershipValidator.PublishedHead;
import io.github.himgang.ddbkfcon.coordination.SealedAlphaProfileValidator.Profile;
import io.github.himgang.ddbkfcon.coordination.SealedAlphaProfileValidator.Property;
import io.github.himgang.ddbkfcon.coordination.SealedAlphaProfileValidator.StartupEvidence;
import io.github.himgang.ddbkfcon.coordination.SealedAlphaProfileValidator.VerifiedFresh;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Offline config boundary only. Passing does not authorize source reads or writes. */
final class FixedSlotAlphaBoundary {
    private FixedSlotAlphaBoundary() {}

    static final String PROFILE = "alpha.profile";
    static final String SLOT = "alpha.slot";
    static final String GENERATION = "alpha.generation";
    static final String SHARDS = "assigned.shards";

    record WorkerLaunch(List<Property> raw, List<Property> effective, String version, String clusterId,
                        Map<String, String> artifacts) {}

    /** Supplied in-process by the trusted authority, never reconstructed from task/connector properties.
     * The authority must serialize publication and independently establish the current complete manifest,
     * lineage, and worker/startup evidence. For admission these must be current on the receiving worker. */
    record Evidence(Profile seal, WorkerLaunch worker, StartupEvidence startup, Manifest manifest,
                    Authorization ownership, Set<String> discoveredShards) {}

    static List<Map<String, String>> preview(int maxTasks, List<Property> submitted, Evidence trusted) {
        var configs = render(trusted);
        require(maxTasks == configs.size(), "task count differs from fixed slots");
        trusted.seal().validateConnector(submitted);
        return configs;
    }

    static List<Map<String, String>> publishedConfigs(int maxTasks, List<Property> submitted, Evidence trusted) {
        requirePublished(trusted);
        return preview(maxTasks, submitted, trusted);
    }

    private static void requirePublished(Evidence trusted) {
        require(trusted != null && trusted.ownership() instanceof PublishedHead,
                "missing independently established published head");
    }

    static void admit(int assignedSlot, List<Property> actual, Evidence trusted) {
        requirePublished(trusted);
        var configs = render(trusted);
        require(assignedSlot >= 0 && assignedSlot < configs.size(), "trusted slot outside fixed range");
        var seal = trusted.seal();
        var approved = seal.sealTask(assignedSlot, properties(configs.get(assignedSlot)));
        seal.validateTask(approved, actual);
    }

    private static List<Map<String, String>> render(Evidence trusted) {
        require(trusted != null && trusted.seal() != null && trusted.worker() != null,
                "missing trusted deployment evidence");
        var seal = trusted.seal();
        var worker = trusted.worker();
        seal.validateWorkerLaunch(worker.raw(), worker.effective(), worker.version(), worker.clusterId(),
                worker.artifacts());
        seal.validateStartup(trusted.startup());
        var connector = seal.connectorSettings();
        require(DdbSourceConnector.class.getName().equals(connector.get("connector.class")),
                "seal is not for the production connector");
        require(Set.of(PROFILE, SLOT, GENERATION, SHARDS).stream().noneMatch(connector::containsKey),
                "connector settings contain reserved task keys");
        require(!(trusted.ownership() instanceof FreshStart) || trusted.startup() instanceof VerifiedFresh,
                "fresh ownership requires independently verified fresh deployment");
        var manifest = trusted.manifest();
        FixedSlotOwnershipValidator.validate(manifest, trusted.ownership(), trusted.discoveredShards());
        var settings = seal.workerSettings();
        var expected = new Deployment(settings.get("group.id"), connector.get("name"),
                settings.get("offset.storage.topic"), seal.pins().streamIncarnation());
        require(expected.equals(manifest.deployment()), "ownership deployment differs from seal");
        int count = seal.pins().slotCount();
        require(manifest.slots().size() == count, "ownership slot count differs from seal");
        var slots = new HashMap<String, List<String>>();
        manifest.slots().forEach(slot -> slots.put(slot.id(), slot.shards()));
        var configs = new ArrayList<Map<String, String>>(count);
        for (int i = 0; i < count; i++) {
            var id = Integer.toString(i);
            var shards = slots.get(id);
            require(shards != null, "ownership slot IDs must match task indices");
            require(shards.stream().noneMatch(shard -> shard.contains(",")), "ambiguous shard ID");
            var task = new HashMap<>(connector);
            task.put(PROFILE, seal.pins().profileId());
            task.put(SLOT, id);
            task.put(GENERATION, Long.toString(manifest.generation()));
            task.put(SHARDS, String.join(",", shards.stream().sorted().toList()));
            seal.sealTask(i, properties(task));
            configs.add(Map.copyOf(task));
        }
        return List.copyOf(configs);
    }

    static List<Property> properties(Map<String, String> settings) {
        return settings.entrySet().stream().map(e -> new Property(e.getKey(), e.getValue())).toList();
    }

    private static void require(boolean condition, String message) {
        if (!condition) throw new IllegalArgumentException(message);
    }
}
