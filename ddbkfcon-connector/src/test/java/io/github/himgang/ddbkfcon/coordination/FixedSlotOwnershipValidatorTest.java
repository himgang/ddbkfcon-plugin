package io.github.himgang.ddbkfcon.coordination;

import java.util.List;
import java.util.Set;
import org.testng.annotations.Test;

import static io.github.himgang.ddbkfcon.coordination.FixedSlotOwnershipValidator.*;
import static org.testng.Assert.expectThrows;

public class FixedSlotOwnershipValidatorTest {
    private static final Deployment DEPLOYMENT = new Deployment("group", "connector", "offsets", "stream");
    private static final Set<String> SLOTS = Set.of("0", "1");

    @Test
    public void sameLogicalSlotCanRestartWithTheSameManifest() {
        var prior = manifest(4, List.of("parent"), List.of());
        validate(manifest(4, List.of("parent"), List.of()), new Continuation(prior, 4), Set.of("parent"));
    }

    private static Manifest manifest(long generation, List<String> first, List<String> second) {
        return new Manifest(DEPLOYMENT, generation,
                List.of(new Slot("0", generation, first), new Slot("1", generation, second)));
    }

    @Test
    public void missingPriorRequiresExplicitFreshAuthorizationForThisDeployment() {
        var proposed = manifest(1, List.of("parent"), List.of());
        var discovered = Set.of("parent");
        expectThrows(IllegalArgumentException.class, () -> validate(proposed, null, discovered));
        expectThrows(IllegalArgumentException.class, () -> validate(proposed, new Continuation(null, 1), discovered));
        validate(proposed, new FreshStart(DEPLOYMENT, SLOTS, 1), discovered);
        expectThrows(IllegalArgumentException.class, () -> validate(proposed,
                new FreshStart(new Deployment("group", "connector", "offsets", "other"), SLOTS, 1), discovered));
    }

    @Test
    public void newLineageCanBePinnedWithoutReleasingHistoricalOwnership() {
        var authority = new Continuation(manifest(4, List.of("parent"), List.of()), 5);
        validate(manifest(5, List.of("parent"), List.of("child")), authority, Set.of("child"));
        reject(manifest(5, List.of(), List.of("child")), authority, "child");
        reject(manifest(5, List.of(), List.of("parent", "child")), authority, "child");
        reject(manifest(5, List.of("parent"), List.of()), authority, "child");
        reject(manifest(5, List.of("parent"), List.of("child", "unknown")), authority, "child");
    }

    @Test
    public void rejectsStaleUnauthorizedAndMutatedSameGeneration() {
        var prior = manifest(4, List.of("parent"), List.of());
        reject(manifest(3, List.of("parent"), List.of()), new Continuation(prior, 3), "parent");
        reject(prior, new Continuation(prior, 5), "parent");
        reject(manifest(6, List.of("parent"), List.of()), new Continuation(prior, 5), "parent");
        reject(manifest(4, List.of("parent"), List.of("child")), new Continuation(prior, 4), "parent", "child");
    }

    @Test
    public void rejectsIncompleteMixedOrConflictingSlotLists() {
        var authority = new Continuation(manifest(4, List.of("parent"), List.of()), 5);
        var owner = new Slot("0", 5, List.of("parent"));
        reject(new Manifest(DEPLOYMENT, 5, List.of(owner)), authority, "parent");
        reject(new Manifest(DEPLOYMENT, 5, List.of(owner, new Slot("1", 4, List.of()))), authority, "parent");
        reject(new Manifest(DEPLOYMENT, 5, List.of(owner, new Slot("2", 5, List.of()))), authority, "parent");
        reject(new Manifest(DEPLOYMENT, 5, List.of(owner, new Slot("0", 5, List.of()))), authority, "parent");
        reject(manifest(5, List.of("parent"), List.of("parent")), authority, "parent");
        reject(manifest(5, List.of("parent", "parent"), List.of()), authority, "parent");
    }

    @Test
    public void validatesPriorStructureAndExactDeployment() {
        var proposed = manifest(5, List.of("parent"), List.of());
        var badPrior = manifest(4, List.of("parent"), List.of("parent"));
        reject(proposed, new Continuation(badPrior, 5), "parent");
        var otherPrior = new Manifest(new Deployment("group", "connector", "offsets", "other"),
                4, manifest(4, List.of("parent"), List.of()).slots());
        reject(proposed, new Continuation(otherPrior, 5), "parent");
    }

    private static void reject(Manifest proposed, Authorization authorization, String... discovered) {
        expectThrows(IllegalArgumentException.class, () -> validate(proposed, authorization, Set.of(discovered)));
    }
}
