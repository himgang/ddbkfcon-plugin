package io.github.himgang.ddbkfcon.connector;

import static java.nio.file.LinkOption.NOFOLLOW_LINKS;
import static java.nio.file.StandardCopyOption.ATOMIC_MOVE;
import static java.nio.file.StandardCopyOption.REPLACE_EXISTING;
import static java.nio.file.StandardOpenOption.*;
import io.github.himgang.ddbkfcon.connector.FixedSlotAlphaBoundary.Evidence;
import io.github.himgang.ddbkfcon.connector.FixedSlotAlphaBoundary.WorkerLaunch;
import io.github.himgang.ddbkfcon.coordination.FixedSlotOwnershipValidator.*;
import io.github.himgang.ddbkfcon.coordination.SealedAlphaProfileValidator.*;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

/**
 * Synthetic fixture only: one lineage in a private, pre-existing parent directory on a local
 * filesystem supporting locks, atomic replacement and directory fsync. No production callers.
 * The harness supplies independent startup, worker and discovery evidence. This is not a fence,
 * a checkpoint reader, or a defense against replacement/rollback of a trusted filesystem image.
 */
final class LocalManifestAuthority {
    private static final int FORMAT = 0x46534101;
    private static final int DIGEST_BYTES = 32;
    private static final int MAX_BYTES = 1024 * 1024;
    private static final long FIRST_GENERATION = 1;
    // Java rejects overlapping file locks within one JVM. The permanent OS lock serializes other JVMs.
    private static final Object JVM_LOCK = new Object();

    record Publication(String head, Manifest manifest, List<Map<String, String>> configs) {}
    private record Stored(String head, Manifest manifest) {}

    static final class Conflict extends IOException {
        private Conflict() { super("manifest head changed; recover before proposing again"); }
    }

    @FunctionalInterface
    interface BeforeRename { void run() throws IOException; }

    @FunctionalInterface
    private interface Locked<T> { T run() throws IOException; }

    private final Path directory;
    private final Path manifestFile;
    private final Path lockFile;
    private final Profile seal;
    private final WorkerLaunch worker;
    private final StartupEvidence startup;
    private final List<Property> submitted;
    private final BeforeRename hook;

    LocalManifestAuthority(Path directory, Profile seal, WorkerLaunch worker, StartupEvidence startup,
                           List<Property> submitted, BeforeRename hook) {
        this.directory = directory.toAbsolutePath().normalize();
        manifestFile = this.directory.resolve("manifest");
        lockFile = this.directory.resolve("lock");
        this.seal = seal;
        this.worker = worker;
        this.startup = startup;
        this.submitted = List.copyOf(submitted);
        this.hook = hook;
    }

    Publication bootstrap(Manifest candidate, Set<String> discovered) throws IOException {
        if (!(startup instanceof VerifiedFresh)) throw new IllegalArgumentException("bootstrap requires fresh evidence");
        var slots = IntStream.range(0, seal.pins().slotCount()).mapToObj(Integer::toString)
                .collect(Collectors.toUnmodifiableSet());
        var evidence = evidence(candidate, new FreshStart(deployment(), slots, FIRST_GENERATION), discovered);
        var configs = preview(evidence);
        synchronized (JVM_LOCK) {
            // Never reuse a directory, even if bootstrap crashed before publishing its first head.
            Files.createDirectory(directory);
            syncDirectory(directory.getParent());
            try (var channel = FileChannel.open(lockFile, CREATE_NEW, WRITE, NOFOLLOW_LINKS);
                 var ignored = channel.lock()) {
                syncDirectory(directory);
                return replace(candidate, configs);
            }
        }
    }

    Publication publish(String expectedHead, Manifest candidate, Set<String> discovered) throws IOException {
        return onRestart(() -> {
            var current = read();
            if (!current.head().equals(expectedHead)) throw new Conflict();
            var prior = current.manifest();
            long generation = Math.incrementExact(prior.generation());
            var configs = preview(evidence(candidate, new Continuation(prior, generation), discovered));
            return replace(candidate, configs);
        });
    }

    Publication recover(Set<String> discovered) throws IOException {
        return onRestart(() -> {
            var current = read();
            return new Publication(current.head(), current.manifest(), preview(recoveryEvidence(current, discovered)));
        });
    }

    Evidence trustedEvidence(Set<String> discovered) throws IOException {
        return onRestart(() -> recoveryEvidence(read(), discovered));
    }

    void admit(int slot, List<Property> actual, Set<String> discovered) throws IOException {
        onRestart(() -> {
            // Re-read under the publication lock; a cached earlier plan cannot authorize startup.
            var trusted = recoveryEvidence(read(), discovered);
            preview(trusted);
            FixedSlotAlphaBoundary.admit(slot, actual, trusted);
            return null;
        });
    }

    private <T> T onRestart(Locked<T> operation) throws IOException {
        if (!(startup instanceof VerifiedRestart)) throw new IllegalArgumentException("restart requires restart evidence");
        synchronized (JVM_LOCK) {
            try (var channel = FileChannel.open(lockFile, WRITE, NOFOLLOW_LINKS); var ignored = channel.lock()) {
                // A prior rename may have succeeded without an acknowledged directory fsync.
                syncDirectory(directory);
                return operation.run();
            }
        }
    }

    private Evidence recoveryEvidence(Stored current, Set<String> discovered) {
        var plan = current.manifest();
        return evidence(plan, new PublishedHead(plan), discovered);
    }

    private Evidence evidence(Manifest manifest, Authorization auth, Set<String> discovered) {
        return new Evidence(seal, worker, startup, manifest, auth, Set.copyOf(discovered));
    }

    private List<Map<String, String>> preview(Evidence trusted) {
        return FixedSlotAlphaBoundary.preview(seal.pins().slotCount(), submitted, trusted);
    }

    private Deployment deployment() {
        return new Deployment(seal.workerSettings().get("group.id"), seal.connectorSettings().get("name"),
                seal.workerSettings().get("offset.storage.topic"), seal.pins().streamIncarnation());
    }

    private Publication replace(Manifest candidate, List<Map<String, String>> configs) throws IOException {
        var body = new ByteArrayOutputStream();
        try (var out = new DataOutputStream(body)) {
            out.writeInt(FORMAT);
            out.write(profileDigest());
            var deployment = candidate.deployment();
            for (String part : List.of(deployment.workerGroup(), deployment.connector(), deployment.offsetsStore(),
                    deployment.streamId())) out.writeUTF(part);
            out.writeLong(candidate.generation());
            out.writeInt(candidate.slots().size());
            for (var slot : candidate.slots()) {
                out.writeUTF(slot.id());
                out.writeLong(slot.generation());
                out.writeInt(slot.shards().size());
                for (var shard : slot.shards()) out.writeUTF(shard);
            }
        }
        if (body.size() > MAX_BYTES - DIGEST_BYTES) throw new IOException("manifest too large");
        var payload = body.toByteArray();
        var digest = sha256(payload);
        var bytes = ByteBuffer.allocate(payload.length + digest.length).put(payload).put(digest).flip();
        var temp = Files.createTempFile(directory, "pending-", ".manifest");
        try {
            try (var channel = FileChannel.open(temp, WRITE, NOFOLLOW_LINKS)) {
                while (bytes.hasRemaining()) channel.write(bytes);
                channel.force(true);
            }
            hook.run();
            Files.move(temp, manifestFile, ATOMIC_MOVE, REPLACE_EXISTING);
            syncDirectory(directory);
            return new Publication(HexFormat.of().formatHex(digest), candidate, configs);
        } finally {
            Files.deleteIfExists(temp);
        }
    }

    private Stored read() throws IOException {
        byte[] bytes;
        try (var in = Files.newInputStream(manifestFile, NOFOLLOW_LINKS)) {
            bytes = in.readNBytes(MAX_BYTES + 1);
        }
        if (bytes.length <= DIGEST_BYTES || bytes.length > MAX_BYTES) throw new IOException("invalid manifest size");
        int end = bytes.length - DIGEST_BYTES;
        var digest = sha256(Arrays.copyOf(bytes, end));
        if (!MessageDigest.isEqual(digest, Arrays.copyOfRange(bytes, end, bytes.length)))
            throw new IOException("manifest checksum mismatch");
        try (var in = new DataInputStream(new ByteArrayInputStream(bytes, 0, end))) {
            if (in.readInt() != FORMAT) throw new IOException("unknown manifest format");
            if (!MessageDigest.isEqual(in.readNBytes(DIGEST_BYTES), profileDigest()))
                throw new IOException("manifest profile seal mismatch");
            var deployment = new Deployment(in.readUTF(), in.readUTF(), in.readUTF(), in.readUTF());
            long generation = in.readLong();
            int count = in.readInt();
            if (count != seal.pins().slotCount() || generation < FIRST_GENERATION)
                throw new IOException("invalid manifest slots or generation");
            var slots = new ArrayList<Slot>();
            for (int i = 0; i < count; i++) {
                var id = in.readUTF();
                long slotGeneration = in.readLong();
                int shardCount = in.readInt();
                if (shardCount < 0 || shardCount > in.available() / 2) throw new IOException("invalid shard count");
                var shards = new ArrayList<String>();
                for (int j = 0; j < shardCount; j++) shards.add(in.readUTF());
                slots.add(new Slot(id, slotGeneration, shards));
            }
            if (in.read() != -1) throw new IOException("unexpected manifest data");
            return new Stored(HexFormat.of().formatHex(digest), new Manifest(deployment, generation, slots));
        } catch (IllegalArgumentException e) {
            throw new IOException("invalid stored manifest", e);
        }
    }

    private byte[] profileDigest() throws IOException {
        var bytes = new ByteArrayOutputStream();
        try (var out = new DataOutputStream(bytes)) {
            var pins = seal.pins();
            for (var pin : List.of(pins.profileId(), pins.kafkaClusterId(), pins.streamIncarnation(),
                    pins.dataTopic(), pins.witnessTopic())) out.writeUTF(pin);
            out.writeInt(pins.slotCount());
            writeSettings(out, pins.artifactDigests());
            writeSettings(out, seal.workerSettings());
            writeSettings(out, seal.connectorSettings());
        }
        return sha256(bytes.toByteArray());
    }

    private static void writeSettings(DataOutputStream out, Map<String, String> settings) throws IOException {
        out.writeInt(settings.size());
        for (var entry : new TreeMap<>(settings).entrySet()) {
            out.writeUTF(entry.getKey());
            out.writeUTF(entry.getValue());
        }
    }

    private static byte[] sha256(byte[] bytes) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(bytes);
        } catch (NoSuchAlgorithmException e) {
            throw new AssertionError(e);
        }
    }

    private static void syncDirectory(Path directory) throws IOException {
        try (var channel = FileChannel.open(directory, READ, NOFOLLOW_LINKS)) {
            channel.force(true);
        }
    }
}
