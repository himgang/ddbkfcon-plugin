package io.github.himgang.ddbkfcon.coordination;

import org.testng.annotations.Test;

import java.util.List;
import java.util.Map;

import static io.github.himgang.ddbkfcon.coordination.SealedAlphaProfileValidator.*;
import static org.testng.Assert.assertThrows;

public class SealedAlphaProfileValidatorTest {
    private static final Pins PINS = new Pins("alpha-v1", "cluster-id", "stream-incarnation", 2,
            "data", "witness", Map.of("worker.jar", "a".repeat(64), "plugin.jar", "b".repeat(64)));
    private static final List<Property> WORKER = List.of(
            p("bootstrap.servers", "localhost:9092"), p("group.id", "alpha"),
            p("config.storage.topic", "configs"), p("offset.storage.topic", "offsets"),
            p("status.storage.topic", "status"), p("exactly.once.source.support", "enabled"),
            p("config.providers", ""), p("key.converter", "org.apache.kafka.connect.json.JsonConverter"),
            p("value.converter", "org.apache.kafka.connect.json.JsonConverter"),
            p("key.converter.schemas.enable", "false"), p("value.converter.schemas.enable", "false"),
            p("header.converter", "org.apache.kafka.connect.storage.SimpleHeaderConverter"));
    private static final List<Property> CONNECTOR = List.of(p("name", "alpha-source"),
            p("connector.class", "fixture.MultiTaskSource"), p("tasks.max", "2"),
            p("transforms", ""), p("errors.tolerance", "none"),
            p("exactly.once.support", "required"), p("transaction.boundary", "poll"),
            p("stream.arn", PINS.streamIncarnation()), p("topic", PINS.dataTopic()),
            p("witness.topic", PINS.witnessTopic()));

    @Test
    public void admitsMatchingEffectiveWorkerAndIndependentlyVerifiedFreshState() {
        var profile = seal(PINS, WORKER, CONNECTOR);
        profile.validateWorkerLaunch(WORKER, WORKER, "3.9.1", PINS.kafkaClusterId(), PINS.artifactDigests());
        profile.validateConnector(CONNECTOR);
        profile.validateStartup(new VerifiedFresh(profile));
        assertThrows(IllegalArgumentException.class, () -> profile.validateStartup(null));
    }

    @Test
    public void rejectsUnapprovedConnectorPropertiesAfterDecoding() {
        var profile = seal(PINS, WORKER, CONNECTOR);
        for (var extra : List.of(p("unknown", "ok"), p("name", "alpha-source"),
                p("opaque", "${unterminated"), p("${nested${", "ok"), p("value.converter", "other"))) {
            assertThrows(IllegalArgumentException.class, () -> profile.validateConnector(with(CONNECTOR, extra)));
        }
        assertThrows(IllegalArgumentException.class,
                () -> seal(PINS, WORKER, with(CONNECTOR, p("opaque", "${unterminated"))));
        assertThrows(IllegalArgumentException.class,
                () -> seal(PINS, WORKER, with(CONNECTOR, p("header.converter.setting", "override"))));
    }

    @Test
    public void ledgerSettingsMustMatchThePinnedLedger() {
        var pins = new Pins("alpha-v1", "cluster-id", "stream-incarnation", 2, "data", "witness",
                PINS.artifactDigests(), new Ledger("ledger", "ledger-1"));
        var worker = with(WORKER, p("producer.max.request.size", Integer.toString(LedgerDeployment.MAX_MESSAGE_BYTES)));
        var connector = with(with(CONNECTOR, p("ledger.topic", "ledger")), p("ledger.id", "ledger-1"));
        var profile = seal(pins, worker, connector);
        profile.validateConnector(connector);
        for (var bad : List.of(CONNECTOR, replace(connector, p("ledger.id", "ledger-2")),
                replace(connector, p("ledger.topic", "other")))) {
            assertThrows(IllegalArgumentException.class, () -> seal(pins, worker, bad));
            assertThrows(IllegalArgumentException.class, () -> profile.validateConnector(bad));
        }
        for (var small : List.of(WORKER, replace(worker, p("producer.max.request.size", "1048576")))) {
            assertThrows(IllegalArgumentException.class, () -> seal(pins, small, connector));
        }
        // Without a pinned ledger, naming one is an error rather than an ignored setting.
        assertThrows(IllegalArgumentException.class, () -> seal(PINS, worker, connector));
        for (var topic : List.of("data", "witness", "offsets")) {
            var shared = new Pins("alpha-v1", "cluster-id", "stream-incarnation", 2, "data", "witness",
                    PINS.artifactDigests(), new Ledger(topic, "ledger-1"));
            assertThrows(IllegalArgumentException.class,
                    () -> seal(shared, worker, replace(connector, p("ledger.topic", topic))));
        }
        assertThrows(IllegalArgumentException.class, () -> new Ledger("ledger", " "));
    }

    @Test
    public void rejectsWorkerDriftEvenWhenOtherEvidenceMatches() {
        var profile = seal(PINS, WORKER, CONNECTOR);
        for (var drift : List.of(p("config.providers", "file"), p("group.id", "wrong"),
                p("offset.storage.topic", "wrong"), p("exactly.once.source.support", "disabled"),
                p("key.converter.schemas.enable", "true"))) {
            assertThrows(IllegalArgumentException.class,
                    () -> profile.validateWorkerLaunch(WORKER, replace(WORKER, drift), "3.9.1",
                            PINS.kafkaClusterId(), PINS.artifactDigests()));
        }
        assertThrows(IllegalArgumentException.class, () -> profile.validateWorkerLaunch(
                WORKER, WORKER, "3.9.1", "wrong", PINS.artifactDigests()));
        assertThrows(IllegalArgumentException.class, () -> profile.validateWorkerLaunch(
                WORKER, WORKER, "3.9.1", PINS.kafkaClusterId(), Map.of()));
    }

    @Test
    public void restartRequiresMatchingPriorSealAndStoredConnector() {
        var profile = seal(PINS, WORKER, CONNECTOR);
        profile.validateStartup(new VerifiedRestart(seal(PINS, WORKER, CONNECTOR), CONNECTOR));
        var changed = seal(PINS, with(WORKER, p("opaque", "new")), CONNECTOR);
        assertThrows(IllegalArgumentException.class, () -> changed.validateStartup(new VerifiedRestart(profile, CONNECTOR)));
        assertThrows(IllegalArgumentException.class, () -> profile.validateStartup(new VerifiedRestart(profile, List.of())));
        assertThrows(IllegalArgumentException.class, () -> changed.validateStartup(new VerifiedFresh(profile)));
    }

    @Test
    public void taskMustMatchIndependentlyApprovedSlotPlan() {
        var profile = seal(PINS, WORKER, CONNECTOR);
        var task = List.of(p("alpha.profile", PINS.profileId()), p("alpha.slot", "0"), p("assigned.shards", "s1"));
        var approved = profile.sealTask(0, task);
        profile.validateTask(approved, task);
        assertThrows(IllegalArgumentException.class, () -> profile.validateTask(null, task));
        assertThrows(IllegalArgumentException.class, () -> profile.validateTask(approved, task.subList(0, 2)));
        assertThrows(IllegalArgumentException.class, () -> profile.sealTask(1, task));
        assertThrows(IllegalArgumentException.class, () -> profile.sealTask(2, task));
        assertThrows(IllegalArgumentException.class, () -> profile.sealTask(0, with(task, p("value.converter", "other"))));
        assertThrows(IllegalArgumentException.class, () -> profile.sealTask(0, with(task, p("opaque", "${nested${"))));
        assertThrows(IllegalArgumentException.class, () -> profile.validateTask(approved, with(task, p("unknown", "ok"))));
    }

    @Test
    public void rejectsUnsafeRawWorkerEvenIfOverridesHideIt() {
        var profile = seal(PINS, WORKER, CONNECTOR);
        profile.validateWorkerLaunch(WORKER, WORKER, "3.9.1", PINS.kafkaClusterId(), PINS.artifactDigests());
        assertThrows(IllegalArgumentException.class, () -> profile.validateWorkerLaunch(
                with(WORKER, p("opaque", "\u0024{decoded")), WORKER, "3.9.1", PINS.kafkaClusterId(), PINS.artifactDigests()));
        assertThrows(IllegalArgumentException.class, () -> profile.validateWorkerLaunch(
                WORKER, WORKER, "4.0.0", PINS.kafkaClusterId(), PINS.artifactDigests()));
    }

    @Test
    public void rejectsUnsafeSettingsEvenInTheProposedSeal() {
        for (var drift : List.of(p("transforms", "drop"), p("errors.tolerance", "all"),
                p("transaction.boundary", "connector"), p("exactly.once.support", "requested"),
                p("tasks.max", "02"), p("topic", "other"))) {
            assertThrows(IllegalArgumentException.class, () -> seal(PINS, WORKER, replace(CONNECTOR, drift)));
        }
        for (var drift : List.of(p("config.providers", "file"), p("exactly.once.source.support", "preparing"))) {
            assertThrows(IllegalArgumentException.class, () -> seal(PINS, replace(WORKER, drift), CONNECTOR));
        }
    }

    private static List<Property> replace(List<Property> properties, Property replacement) {
        return properties.stream().map(p -> p.key().equals(replacement.key()) ? replacement : p).toList();
    }

    private static List<Property> with(List<Property> properties, Property extra) {
        var copy = new java.util.ArrayList<>(properties);
        copy.add(extra);
        return copy;
    }

    private static Property p(String key, String value) {
        return new Property(key, value);
    }
}
