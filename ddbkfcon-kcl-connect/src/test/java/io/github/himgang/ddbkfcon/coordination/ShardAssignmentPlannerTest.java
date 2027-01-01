package io.github.himgang.ddbkfcon.coordination;

import static org.testng.Assert.*;
import io.github.himgang.ddbkfcon.coordination.ShardAssignmentPlanner.Completion;
import io.github.himgang.ddbkfcon.coordination.ShardAssignmentPlanner.Shard;
import java.util.*;
import org.testng.annotations.Test;

public class ShardAssignmentPlannerTest {
    private static final String STREAM = "arn:stream:one";
    private final ShardAssignmentPlanner planner = new ShardAssignmentPlanner();
    private static Shard shard(String id, String... parents) { return new Shard(id, List.of(parents)); }
    private static Completion done(String id) { return new Completion(STREAM, id); }
    private Map<String, List<String>> plan(List<Shard> shards, List<Completion> facts, List<String> slots) {
        return planner.plan(STREAM, shards, facts, slots);
    }
    @Test public void gatesMultipleParentsAndNeverAssignsCompleted() {
        var dag = List.of(shard("a"), shard("b"), shard("c", "a", "b"), shard("d", "c"));
        assertEquals(plan(dag, List.of(), List.of("2", "1")), Map.of("1", List.of("a"), "2", List.of("b")));
        assertEquals(plan(dag, List.of(done("a")), List.of("1")), Map.of("1", List.of("b")));
        assertEquals(plan(dag, List.of(done("a"), done("b")), List.of("1")), Map.of("1", List.of("c")));
        assertEquals(plan(dag, List.of(done("a"), done("b"), done("c"), done("d")), List.of("1")), Map.of("1", List.of()));
    }
    @Test public void deterministicAndScaling() {
        var a = List.of(shard("c"), shard("a"), shard("b"), shard("d"), shard("e"));
        var b = List.of(shard("e"), shard("b"), shard("d"), shard("a"), shard("c"));
        var result = plan(a, List.of(), List.of("z", "x", "y"));
        assertEquals(result, plan(b, List.of(), List.of("y", "z", "x")));
        assertEquals(result, Map.of("x", List.of("a", "d"), "y", List.of("b", "e"), "z", List.of("c")));
        assertEquals(plan(a, List.of(), List.of("x")), Map.of("x", List.of("a", "b", "c", "d", "e")));
        assertEquals(plan(List.of(shard("a")), List.of(), List.of("x", "y")), Map.of("x", List.of("a"), "y", List.of()));
    }
    @Test public void defensiveCopies() {
        var parents = new ArrayList<>(List.of("a")); var child = new Shard("b", parents); parents.clear();
        assertEquals(child.parentIds(), List.of("a"));
        expectThrows(UnsupportedOperationException.class, () -> child.parentIds().clear());
        var result = plan(List.of(shard("a"), child), List.of(), List.of("x"));
        expectThrows(UnsupportedOperationException.class, () -> result.clear());
        expectThrows(UnsupportedOperationException.class, () -> result.get("x").clear());
    }
    @Test public void rejectsMalformedInputs() {
        expectThrows(IllegalArgumentException.class, () -> plan(List.of(), List.of(), List.of("x")));
        expectThrows(IllegalArgumentException.class, () -> plan(List.of(shard("a")), List.of(), List.of()));
        expectThrows(IllegalArgumentException.class, () -> plan(List.of(shard("a"), shard("a")), List.of(), List.of("x")));
        expectThrows(IllegalArgumentException.class, () -> plan(List.of(shard("a")), List.of(), List.of("x", "x")));
        expectThrows(IllegalArgumentException.class, () -> plan(List.of(shard("a", "missing")), List.of(), List.of("x")));
        expectThrows(IllegalArgumentException.class, () -> plan(List.of(shard("a", "b"), shard("b", "a")), List.of(), List.of("x")));
        expectThrows(IllegalArgumentException.class, () -> plan(List.of(shard("a", "a")), List.of(), List.of("x")));
        expectThrows(IllegalArgumentException.class, () -> plan(List.of(shard("a"), shard("b", "a", "a")), List.of(), List.of("x")));
        expectThrows(IllegalArgumentException.class, () -> plan(List.of(shard("a")), List.of(done("missing")), List.of("x")));
        expectThrows(IllegalArgumentException.class, () -> plan(List.of(shard("a")), List.of(new Completion("arn:stream:recreated", "a")), List.of("x")));
        expectThrows(IllegalArgumentException.class, () -> plan(List.of(shard("a"), shard("b", "a")), List.of(done("b")), List.of("x")));
        expectThrows(IllegalArgumentException.class, () -> plan(List.of(shard("a")), List.of(done("a"), done("a")), List.of("x")));
        expectThrows(IllegalArgumentException.class, () -> planner.plan(" ", List.of(shard("a")), List.of(), List.of("x")));
        expectThrows(IllegalArgumentException.class, () -> shard(" "));
        expectThrows(IllegalArgumentException.class, () -> plan(List.of(shard("a")), List.of(), List.of(" ")));
    }
}
