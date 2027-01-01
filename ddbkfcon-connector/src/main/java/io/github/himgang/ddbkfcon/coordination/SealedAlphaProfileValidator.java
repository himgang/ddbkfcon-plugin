package io.github.himgang.ddbkfcon.coordination;

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * Offline admission checks for the Connect 3.9.1 fixed-slot alpha. No runtime integration.
 * The bootstrap caller supplies the trusted, versioned profile, including the approved converter
 * classes and settings, and independently measures actual launch inputs (after overrides), Kafka
 * cluster identity and the complete artifact inventory (including dependencies). Matching inputs
 * do not attest converter behavior, worker membership, administrative isolation or safe shard reads.
 */
public final class SealedAlphaProfileValidator {
    private SealedAlphaProfileValidator() {}

    /** Already decoded, with duplicate occurrences preserved. Do not parse into a map first. */
    public record Property(String key, String value) {}

    /** The shard ledger a deployment must use. The ID comes from the operator's init command. */
    public record Ledger(String topic, String ledgerId) {
        public Ledger {
            requireLiteral(topic);
            requireLiteral(ledgerId);
            require(!topic.isBlank() && !ledgerId.isBlank(), "missing ledger pin");
        }
    }

    /** The ledger is null only for profiles that do not use one; their connector may not name one either. */
    public record Pins(String profileId, String kafkaClusterId, String streamIncarnation, int slotCount,
                       String dataTopic, String witnessTopic, Map<String, String> artifactDigests, Ledger ledger) {
        public Pins(String profileId, String kafkaClusterId, String streamIncarnation, int slotCount,
                    String dataTopic, String witnessTopic, Map<String, String> artifactDigests) {
            this(profileId, kafkaClusterId, streamIncarnation, slotCount, dataTopic, witnessTopic, artifactDigests, null);
        }

        public Pins {
            for (String value : new String[]{profileId, kafkaClusterId, streamIncarnation, dataTopic, witnessTopic}) {
                requireLiteral(value);
                require(!value.isBlank(), "missing deployment pin");
            }
            require(slotCount >= 2 && !dataTopic.equals(witnessTopic), "invalid fixed slots or destinations");
            require(artifactDigests != null && !artifactDigests.isEmpty(), "missing artifact inventory");
            artifactDigests.forEach((artifact, digest) -> {
                requireLiteral(artifact);
                require(!artifact.isBlank() && digest != null && digest.matches("[0-9a-f]{64}"),
                        "invalid artifact SHA-256 pin");
            });
            artifactDigests = Map.copyOf(artifactDigests);
        }
    }

    /** Only the trusted profile renderer may supply these expected maps, never the submitter. */
    public static Profile seal(Pins pins, List<Property> expectedWorker, List<Property> expectedConnector) {
        require(pins != null, "missing deployment pins");
        var worker = properties(expectedWorker, true);
        var connector = properties(expectedConnector, false);
        for (String key : List.of("bootstrap.servers", "group.id", "config.storage.topic", "offset.storage.topic",
                "status.storage.topic", "key.converter", "value.converter", "header.converter")) {
            requireNonempty(worker, key);
        }
        var topics = new HashSet<>(List.of(worker.get("config.storage.topic"), worker.get("offset.storage.topic"),
                worker.get("status.storage.topic"), pins.dataTopic(), pins.witnessTopic()));
        require(topics.size() == 5 && (pins.ledger() == null || topics.add(pins.ledger().topic())),
                "internal, data, witness and ledger topics must be distinct");
        expect(worker, "config.providers", "");
        expect(worker, "exactly.once.source.support", "enabled");
        requireNonempty(connector, "name");
        requireNonempty(connector, "connector.class");
        expect(connector, "tasks.max", Integer.toString(pins.slotCount()));
        expect(connector, "transforms", "");
        expect(connector, "errors.tolerance", "none");
        expect(connector, "exactly.once.support", "required");
        expect(connector, "transaction.boundary", "poll");
        expect(connector, "stream.arn", pins.streamIncarnation());
        expect(connector, "topic", pins.dataTopic());
        expect(connector, "witness.topic", pins.witnessTopic());
        if (pins.ledger() == null) {
            require(!connector.containsKey("ledger.topic") && !connector.containsKey("ledger.id"),
                    "ledger settings without a pinned ledger");
        } else {
            expect(connector, "ledger.topic", pins.ledger().topic());
            expect(connector, "ledger.id", pins.ledger().ledgerId());
            LedgerDeployment.requireSize(worker.get("producer.max.request.size"), "producer.max.request.size");
        }
        return new Profile(pins, worker, connector);
    }

    /** Caller assertions, not attestations produced by this class. */
    public sealed interface StartupEvidence permits VerifiedFresh, VerifiedRestart {}

    /** Requires independently verified never-used state for this exact seal, not missing offsets. */
    public record VerifiedFresh(Profile verifiedProfile) implements StartupEvidence {}

    /** Requires an independently loaded prior seal and a readback of its stored connector config. */
    public record VerifiedRestart(Profile priorSeal, List<Property> storedConnector) implements StartupEvidence {}

    public static final class Profile {
        private final Pins pins;
        private final Map<String, String> worker;
        private final Map<String, String> connector;

        private Profile(Pins pins, Map<String, String> worker, Map<String, String> connector) {
            this.pins = pins;
            this.worker = worker;
            this.connector = connector;
        }

        /** Both decoded launch settings and the final settings after injection must match exactly. */
        public void validateWorkerLaunch(List<Property> rawWorker, List<Property> effectiveWorker,
                                         String actualConnectVersion, String actualClusterId,
                                         Map<String, String> actualArtifactDigests) {
            require("3.9.1".equals(actualConnectVersion), "unsupported Connect worker version");
            require(pins.kafkaClusterId().equals(actualClusterId), "Kafka cluster mismatch");
            require(pins.artifactDigests().equals(actualArtifactDigests), "artifact inventory mismatch");
            require(worker.equals(properties(rawWorker, true)), "raw worker settings differ from seal");
            require(worker.equals(properties(effectiveWorker, true)), "effective worker settings differ from seal");
        }

        public void validateConnector(List<Property> submittedConnector) {
            require(connector.equals(properties(submittedConnector, false)), "connector settings differ from seal");
        }

        public void validateStartup(StartupEvidence evidence) {
            require(evidence != null, "missing startup evidence");
            if (evidence instanceof VerifiedFresh fresh) {
                require(sameSeal(fresh.verifiedProfile()), "fresh evidence seal mismatch");
            } else if (evidence instanceof VerifiedRestart restart) {
                require(sameSeal(restart.priorSeal()), "prior seal mismatch");
                validateConnector(restart.storedConnector());
            } else {
                throw new IllegalArgumentException("unknown startup evidence");
            }
        }

        public Pins pins() { return pins; }

        public Map<String, String> workerSettings() { return worker; }

        public Map<String, String> connectorSettings() { return connector; }

        /** The trusted connector calls this only with a complete, independently authorized plan. */
        public TaskPlan sealTask(int slot, List<Property> approvedProperties) {
            require(slot >= 0 && slot < pins.slotCount(), "slot outside fixed range");
            var task = properties(approvedProperties, false);
            expect(task, "alpha.profile", pins.profileId());
            expect(task, "alpha.slot", Integer.toString(slot));
            require(task.containsKey("assigned.shards"), "missing assignment (empty must be explicit)");
            return new TaskPlan(this, task);
        }

        /** Checks visible task inputs only; never use the untrusted task payload to create the expected plan. */
        public void validateTask(TaskPlan approvedPlan, List<Property> actualTask) {
            require(approvedPlan != null && sameSeal(approvedPlan.profile), "missing or mismatched approved task plan");
            require(approvedPlan.properties.equals(properties(actualTask, false)), "task differs from approved plan");
        }

        private boolean sameSeal(Profile prior) {
            return prior != null && pins.equals(prior.pins) && worker.equals(prior.worker)
                    && connector.equals(prior.connector);
        }
    }

    public static final class TaskPlan {
        private final Profile profile;
        private final Map<String, String> properties;

        private TaskPlan(Profile profile, Map<String, String> properties) {
            this.profile = profile;
            this.properties = properties;
        }
    }

    private static Map<String, String> properties(List<Property> input, boolean worker) {
        require(input != null, "missing properties");
        var parsed = new HashMap<String, String>();
        for (Property property : input) {
            require(property != null, "missing property");
            requireLiteral(property.key());
            requireLiteral(property.value());
            String key = property.key();
            require(key.matches("[A-Za-z0-9_.-]+"), "invalid property key");
            String lower = key.toLowerCase(Locale.ROOT);
            require(!lower.startsWith("config.providers.") && (worker || !lower.equals("config.providers")),
                    "provider not permitted");
            if (!worker) {
                for (String converter : Set.of("key.converter", "value.converter", "header.converter")) {
                    require(!lower.equals(converter) && !lower.startsWith(converter + "."),
                            "connector/task converter override not permitted");
                }
                require(!lower.startsWith("transforms.") && !lower.startsWith("predicates.")
                        && !lower.equals("predicates") && !lower.equals("offsets.storage.topic")
                        && !lower.startsWith("producer.override.") && !lower.startsWith("consumer.override.")
                        && !lower.startsWith("admin.override."), "unsupported connector/task override");
                if (lower.equals("transforms")) require(property.value().isEmpty(), "transforms not permitted");
                if (lower.equals("errors.tolerance")) require(property.value().equals("none"), "tolerant errors not permitted");
            }
            require(parsed.putIfAbsent(key, property.value()) == null, "duplicate property key");
        }
        return Map.copyOf(parsed);
    }

    private static void requireLiteral(String text) {
        require(text != null && !text.contains("${"), "missing text or provider syntax");
    }

    private static void expect(Map<String, String> properties, String key, String value) {
        require(value.equals(properties.get(key)), "missing or unsupported setting: " + key);
    }

    private static void requireNonempty(Map<String, String> properties, String key) {
        require(properties.containsKey(key) && !properties.get(key).isBlank(), "missing setting: " + key);
    }

    private static void require(boolean condition, String message) {
        if (!condition) throw new IllegalArgumentException(message);
    }
}
