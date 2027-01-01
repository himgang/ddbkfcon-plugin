package io.github.himgang.ddbkfcon.coordination;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

/**
 * Pure eligibility calculation over one complete, untrimmed shard DAG and trusted durable facts.
 * This does not persist or verify completion, acquire leases, fence workers, or ensure exclusive
 * execution. The caller must provide a coherent snapshot and separately ensure those properties.
 * Unknown-stream and unknown-shard facts are rejected, not interpreted as stale or as evidence
 * that a missing parent was trimmed. A completed shard requires all of its parents to be completed.
 * Eligible, incomplete shard IDs and stable slot IDs are sorted in natural String order, then
 * assigned round-robin, starting at the first slot. Every supplied slot appears in the result.
 */
public final class ShardAssignmentPlanner {
    /** Immutable shard descriptor; all parent IDs must be present in the supplied topology. */
    public record Shard(String id, List<String> parentIds) {
        public Shard {
            requireId(id, "shard ID");
            if (parentIds == null) throw new IllegalArgumentException("parent IDs are required");
            var copy = new ArrayList<String>();
            var seen = new HashSet<String>();
            for (String parent : parentIds) {
                requireId(parent, "parent ID");
                if (!seen.add(parent)) throw new IllegalArgumentException("duplicate parent: " + parent);
                copy.add(parent);
            }
            parentIds = List.copyOf(copy);
        }
    }

    /** A caller-supplied fact that completion was durably recorded for this stream incarnation. */
    public record Completion(String streamId, String shardId) {
        public Completion {
            requireId(streamId, "stream identity");
            requireId(shardId, "shard ID");
        }
    }

    public Map<String, List<String>> plan(String streamId, Collection<Shard> shards,
            Collection<Completion> completions, Collection<String> taskSlotIds) {
        requireId(streamId, "stream identity");
        if (shards == null || shards.isEmpty() || completions == null
                || taskSlotIds == null || taskSlotIds.isEmpty()) {
            throw new IllegalArgumentException("nonempty topology and slots and completion collection required");
        }
        var topology = new TreeMap<String, Shard>();
        for (Shard shard : shards) {
            if (shard == null || topology.putIfAbsent(shard.id(), shard) != null)
                throw new IllegalArgumentException("null or duplicate shard");
        }
        var slots = new TreeSet<String>();
        for (String slot : taskSlotIds) {
            requireId(slot, "slot ID");
            if (!slots.add(slot)) throw new IllegalArgumentException("duplicate slot: " + slot);
        }
        var children = new HashMap<String, List<String>>();
        var degrees = new HashMap<String, Integer>();
        for (Shard shard : topology.values()) {
            degrees.put(shard.id(), shard.parentIds().size());
            for (String parent : shard.parentIds()) {
                if (!topology.containsKey(parent)) throw new IllegalArgumentException("missing parent: " + parent);
                children.computeIfAbsent(parent, ignored -> new ArrayList<>()).add(shard.id());
            }
        }
        var ready = new ArrayDeque<String>();
        degrees.forEach((id, degree) -> { if (degree == 0) ready.add(id); });
        int visited = 0;
        while (!ready.isEmpty()) {
            String id = ready.remove();
            visited++;
            for (String child : children.getOrDefault(id, List.of())) {
                int degree = degrees.merge(child, -1, Integer::sum);
                if (degree == 0) ready.add(child);
            }
        }
        if (visited != topology.size()) throw new IllegalArgumentException("cyclic topology");

        var completed = new HashSet<String>();
        for (Completion fact : completions) {
            if (fact == null || !streamId.equals(fact.streamId()) || !topology.containsKey(fact.shardId())
                    || !completed.add(fact.shardId())) {
                throw new IllegalArgumentException("null, unknown, cross-stream or duplicate completion");
            }
        }
        for (String id : completed) {
            if (!completed.containsAll(topology.get(id).parentIds()))
                throw new IllegalArgumentException("completed shard has incomplete parent: " + id);
        }
        var sortedSlots = List.copyOf(slots);
        var mutable = new LinkedHashMap<String, List<String>>();
        sortedSlots.forEach(slot -> mutable.put(slot, new ArrayList<>()));
        int index = 0;
        for (Shard shard : topology.values()) {
            if (!completed.contains(shard.id()) && completed.containsAll(shard.parentIds())) {
                mutable.get(sortedSlots.get(index)).add(shard.id());
                index = (index + 1) % sortedSlots.size();
            }
        }
        var result = new LinkedHashMap<String, List<String>>();
        mutable.forEach((slot, assigned) -> result.put(slot, List.copyOf(assigned)));
        return Collections.unmodifiableMap(result);
    }

    private static void requireId(String id, String label) {
        if (id == null || id.isBlank()) throw new IllegalArgumentException(label + " must be nonblank");
    }
}
