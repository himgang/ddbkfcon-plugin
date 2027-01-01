package io.github.himgang.ddbkfcon.coordination;

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Offline alpha policy for complete, cumulative ownership manifests. A pin is not eligibility
 * to read: even completed or no-longer-discovered shards retain their pins. This helper does not
 * establish evidence, fence writers, authorize publication, or reconcile checkpoints.
 */
public final class FixedSlotOwnershipValidator {
    private FixedSlotOwnershipValidator() {}

    public record Deployment(String workerGroup, String connector, String offsetsStore, String streamId) {
        public Deployment {
            requireId(workerGroup);
            requireId(connector);
            requireId(offsetsStore);
            requireId(streamId);
        }
    }

    public record Slot(String id, long generation, List<String> shards) {
        public Slot {
            requireId(id);
            shards = List.copyOf(shards);
        }
    }

    public record Manifest(Deployment deployment, long generation, List<Slot> slots) {
        public Manifest {
            if (deployment == null) throw new IllegalArgumentException("missing deployment");
            slots = List.copyOf(slots);
        }
    }

    public sealed interface Authorization permits Continuation, FreshStart, PublishedHead {
        long expectedGeneration();
    }

    /** Prior must be the latest independently established complete ownership snapshot. */
    public record Continuation(Manifest prior, long expectedGeneration) implements Authorization {}

    /** Attestation of the independently read published head, not permission to publish a proposal. */
    public record PublishedHead(Manifest manifest) implements Authorization {
        public PublishedHead {
            if (manifest == null) throw new IllegalArgumentException("missing published manifest");
        }

        @Override
        public long expectedGeneration() { return manifest.generation(); }
    }

    /** Independent authorization to initialize a never-used deployment, not a missing-offset signal. */
    public record FreshStart(Deployment deployment, Set<String> slots, long expectedGeneration)
            implements Authorization {
        public FreshStart {
            slots = Set.copyOf(slots);
        }
    }

    /**
     * Throws on rejection. The caller must independently establish the generation and discover
     * the complete shard IDs from verified lineage for this deployment, not from the proposal.
     */
    public static void validate(Manifest proposed, Authorization authorization, Set<String> discoveredShards) {
        if (authorization == null || discoveredShards == null)
            throw new IllegalArgumentException("missing ownership or lineage evidence");
        var candidate = index(proposed);
        if (proposed.generation() != authorization.expectedGeneration())
            throw new IllegalArgumentException("unauthorized generation");
        var expectedShards = new HashSet<>(discoveredShards);
        if (authorization instanceof PublishedHead head) {
            if (!head.manifest().equals(proposed))
                throw new IllegalArgumentException("manifest differs from published head");
            expectedShards.addAll(candidate.owners().keySet());
        } else if (authorization instanceof Continuation continuation) {
            expectedShards.addAll(checkContinuation(proposed, candidate, continuation.prior()));
        } else if (authorization instanceof FreshStart fresh) {
            if (!proposed.deployment().equals(fresh.deployment()) || !candidate.slots().equals(fresh.slots()))
                throw new IllegalArgumentException("fresh authorization does not match deployment or slots");
        } else {
            throw new IllegalArgumentException("unknown authorization");
        }
        if (!expectedShards.equals(candidate.owners().keySet()))
            throw new IllegalArgumentException("manifest does not cover exactly the known shards");
    }

    private static Set<String> checkContinuation(Manifest proposed, Index candidate, Manifest prior) {
        var previous = index(prior);
        if (!prior.deployment().equals(proposed.deployment()) || !previous.slots().equals(candidate.slots()))
            throw new IllegalArgumentException("deployment or fixed slots changed");
        if (proposed.generation() < prior.generation())
            throw new IllegalArgumentException("stale generation");
        if (proposed.generation() == prior.generation() && !previous.equals(candidate))
            throw new IllegalArgumentException("ownership changed without a new generation");
        previous.owners().forEach((shard, slot) -> {
            if (!slot.equals(candidate.owners().get(shard)))
                throw new IllegalArgumentException("historical pin moved or missing: " + shard);
        });
        return previous.owners().keySet();
    }

    private record Index(Set<String> slots, Map<String, String> owners) {}

    private static Index index(Manifest manifest) {
        if (manifest == null || manifest.generation() < 0 || manifest.slots().size() < 2)
            throw new IllegalArgumentException("manifest requires a nonnegative generation and at least two slots");
        var slots = new HashSet<String>();
        var owners = new HashMap<String, String>();
        for (Slot slot : manifest.slots()) {
            if (slot.generation() != manifest.generation() || !slots.add(slot.id()))
                throw new IllegalArgumentException("mixed generation or duplicate slot: " + slot.id());
            for (String shard : slot.shards()) {
                requireId(shard);
                if (owners.putIfAbsent(shard, slot.id()) != null)
                    throw new IllegalArgumentException("duplicate shard: " + shard);
            }
        }
        return new Index(slots, owners);
    }

    private static void requireId(String id) {
        if (id == null || id.isBlank()) throw new IllegalArgumentException("missing identity");
    }
}
