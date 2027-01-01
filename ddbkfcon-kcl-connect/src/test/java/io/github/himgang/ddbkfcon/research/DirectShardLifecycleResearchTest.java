package io.github.himgang.ddbkfcon.research;

import static org.testng.Assert.*;

import java.util.*;
import org.testng.annotations.Test;

/** An offline thought experiment, not a connector or an implementation of fencing. */
public class DirectShardLifecycleResearchTest {
    private record Shard(String id, List<String> parents) {}
    private enum Offset { ABSENT, VALID, RESET, CORRUPT, EXPIRED }

    /** Each instance models one task epoch; completion facts are trusted external inputs. */
    private static final class Model {
        private final Map<String, Shard> shards = new HashMap<>();
        private final Set<String> complete;
        private boolean discoveryDone;
        private boolean cancelled;

        Model(Set<String> complete) { this.complete = Set.copyOf(complete); }
        void page(List<Shard> page, boolean last) {
            if (discoveryDone || cancelled) throw new IllegalStateException();
            for (var shard : page) {
                if (shards.putIfAbsent(shard.id(), shard) != null) throw new IllegalArgumentException();
            }
            discoveryDone = last;
        }
        void cancel() { cancelled = true; }
        Set<String> eligible(Map<String, Offset> offsets) {
            if (cancelled || !discoveryDone) throw new IllegalStateException();
            for (var id : shards.keySet()) visit(id, new HashSet<>(), new HashSet<>());
            if (!shards.keySet().containsAll(complete)) throw new IllegalArgumentException();
            for (var id : complete) {
                if (!complete.containsAll(shards.get(id).parents())) throw new IllegalArgumentException();
            }
            if (!shards.keySet().containsAll(offsets.keySet())) throw new IllegalArgumentException();
            for (var offset : offsets.values()) {
                if (offset == null || offset == Offset.RESET || offset == Offset.CORRUPT || offset == Offset.EXPIRED)
                    throw new IllegalStateException();
            }
            Set<String> result = new TreeSet<>();
            for (var shard : shards.values()) {
                if (!complete.contains(shard.id()) && complete.containsAll(shard.parents())) result.add(shard.id());
            }
            return result;
        }
        private void visit(String id, Set<String> active, Set<String> visited) {
            if (visited.contains(id)) return;
            var shard = shards.get(id);
            if (shard == null || !active.add(id)) throw new IllegalArgumentException();
            for (var parent : shard.parents()) visit(parent, active, visited);
            active.remove(id);
            visited.add(id);
        }
    }
    private static Shard shard(String id, String... parents) { return new Shard(id, List.of(parents)); }
    private static Model discovered(Set<String> complete, Shard... shards) {
        var model = new Model(complete);
        model.page(List.of(shards), true);
        return model;
    }

    @Test public void gatesAllParentsWithOnlyTrustedCompletionFacts() {
        var a = shard("a"); var b = shard("b"); var child = shard("c", "a", "b");
        assertEquals(discovered(Set.of(), a, b, child).eligible(Map.of()), Set.of("a", "b"));
        assertEquals(discovered(Set.of("a"), a, b, child).eligible(Map.of()), Set.of("b"));
        assertEquals(discovered(Set.of("a", "b"), a, b, child).eligible(Map.of()), Set.of("c"));
        expectThrows(IllegalArgumentException.class, () -> discovered(Set.of("c"), a, b, child).eligible(Map.of()));
    }
    @Test public void emptyParentDoesNotInventACompletionOrOffset() {
        var a = shard("empty-parent"); var c = shard("child", "empty-parent");
        var model = discovered(Set.of(), a, c);
        assertEquals(model.eligible(Map.of()), Set.of("empty-parent"));
        assertEquals(model.eligible(Map.of("empty-parent", Offset.ABSENT)), Set.of("empty-parent"));
        assertEquals(discovered(Set.of("empty-parent"), a, c).eligible(Map.of()), Set.of("child"));
    }
    @Test public void waitsForAllDiscoveryPagesAndRejectsMissingOrCyclicParents() {
        var model = new Model(Set.of());
        model.page(List.of(shard("child", "parent")), false);
        expectThrows(IllegalStateException.class, () -> model.eligible(Map.of()));
        model.page(List.of(shard("parent")), true);
        assertEquals(model.eligible(Map.of()), Set.of("parent"));
        expectThrows(IllegalStateException.class, () -> model.page(List.of(), true));
        expectThrows(IllegalArgumentException.class, () -> discovered(Set.of(), shard("c", "gone")).eligible(Map.of()));
        expectThrows(IllegalArgumentException.class, () -> discovered(Set.of(), shard("a", "b"), shard("b", "a")).eligible(Map.of()));
        expectThrows(IllegalArgumentException.class, () -> discovered(Set.of(), shard("a"), shard("a")));
    }
    @Test public void unsafeOffsetsFailClosedIncludingRetentionLoss() {
        for (var offset : List.of(Offset.RESET, Offset.CORRUPT, Offset.EXPIRED)) {
            expectThrows(IllegalStateException.class, () -> discovered(Set.of(), shard("a")).eligible(Map.of("a", offset)));
        }
        assertEquals(discovered(Set.of(), shard("a")).eligible(Map.of("a", Offset.VALID)), Set.of("a"));
    }
    @Test public void cancelledEpochCannotScheduleEvenAfterNewEpochStarts() {
        var oldEpoch = discovered(Set.of(), shard("a"));
        oldEpoch.cancel();
        var newEpoch = discovered(Set.of(), shard("a"));
        assertEquals(newEpoch.eligible(Map.of()), Set.of("a"));
        expectThrows(IllegalStateException.class, () -> oldEpoch.eligible(Map.of()));
        expectThrows(IllegalStateException.class, () -> oldEpoch.page(List.of(), true));
    }
}
