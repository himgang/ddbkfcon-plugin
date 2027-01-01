/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.github.himgang.ddbkfcon.connector;

import io.github.himgang.ddbkfcon.coordination.LedgerInit;
import java.io.File;
import java.io.IOException;
import java.io.OutputStream;
import java.net.URISyntaxException;
import java.net.URLClassLoader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.DigestInputStream;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.Stream;
import org.apache.kafka.connect.errors.ConnectException;

/** What this Connect worker is really running: the settings file it was launched with and the JAR files of
 * the worker and this plugin. The fingerprint covers file names and contents, not locations.
 *
 * <p>It detects a worker that differs by mistake. It is no defence against someone who controls the host. */
public final class RunningWorker {
    private static final String MAIN = "org.apache.kafka.connect.cli.ConnectDistributed";

    public record Launch(Map<String, String> settings, String fingerprint) {
        public Launch {
            settings = Map.copyOf(settings);
        }
    }

    private RunningWorker() { }

    private static final class Current {
        // Files are read once: a later change on disk does not alter what is already running.
        private static final Launch LAUNCH = inspect(System.getProperty("sun.java.command"),
                ProcessHandle.current().info().startInstant().orElseThrow(), workerJars(System.getProperty("java.class.path")),
                pluginJars());
    }

    /** Throws if this process was not started as a distributed worker with one unchanged settings file. */
    public static Launch current() {
        try {
            return Current.LAUNCH;
        } catch (ExceptionInInitializerError | NoClassDefFoundError failure) {
            throw new ConnectException("Cannot verify what this worker is running", failure.getCause());
        }
    }

    static Launch inspect(String command, Instant started, List<Path> workerJars, List<Path> pluginJars) {
        var parts = command == null ? new String[0] : command.split(" ");
        if (parts.length != 2 || !parts[0].equals(MAIN)) {
            throw new ConnectException("Expected a worker started as " + MAIN + " with one settings file and no other argument");
        }
        var file = Path.of(parts[1]);
        try {
            // Linux reports process start times that can be a second or so early.
            if (Files.getLastModifiedTime(file).toInstant().isAfter(started.plusSeconds(2))) {
                throw new ConnectException("The worker settings file changed after the worker started");
            }
            return new Launch(LedgerInit.load(file), fingerprint(workerJars, pluginJars));
        } catch (IOException e) {
            throw new ConnectException("Cannot read the worker's files", e);
        }
    }

    static String fingerprint(List<Path> workerJars, List<Path> pluginJars) throws IOException {
        var digests = new TreeMap<String, String>();
        add(digests, "worker/", workerJars);
        add(digests, "plugin/", pluginJars);
        var all = sha256();
        digests.forEach((name, digest) -> all.update((name + " " + digest + "\n").getBytes(StandardCharsets.UTF_8)));
        return HexFormat.of().formatHex(all.digest());
    }

    private static void add(Map<String, String> digests, String prefix, List<Path> jars) throws IOException {
        if (jars.isEmpty()) throw new IOException("no JAR files for " + prefix);
        for (var link : jars) {
            var jar = link.toRealPath();
            var digest = sha256();
            try (var in = new DigestInputStream(Files.newInputStream(jar), digest)) {
                in.transferTo(OutputStream.nullOutputStream());
            }
            var value = HexFormat.of().formatHex(digest.digest());
            var prior = digests.putIfAbsent(prefix + jar.getFileName(), value);
            if (prior != null && !prior.equals(value)) throw new IOException("two different files named " + jar.getFileName());
        }
    }

    /** The scripts put only JAR files on the class path. A directory could hold unlisted classes. */
    static List<Path> workerJars(String classPath) {
        var entries = Arrays.stream(classPath.split(File.pathSeparator)).filter(entry -> !entry.isEmpty()).map(Path::of)
                .filter(Files::exists).toList();
        for (var entry : entries) {
            if (!Files.isRegularFile(entry)) throw new ConnectException("The worker class path contains a directory: " + entry);
        }
        return entries;
    }

    /** The files Connect really loaded this plugin from, wherever symbolic links lead. */
    private static List<Path> pluginJars() {
        if (!(RunningWorker.class.getClassLoader() instanceof URLClassLoader loader)) {
            throw new ConnectException("This plugin was not loaded from Connect's plugin path");
        }
        try {
            var result = new ArrayList<Path>();
            for (var url : loader.getURLs()) result.add(Path.of(url.toURI()));
            return result;
        } catch (URISyntaxException e) {
            throw new ConnectException("Cannot find the plugin's files", e);
        }
    }

    private static List<Path> jars(Path directory) throws IOException {
        try (Stream<Path> files = Files.list(directory)) {
            return files.filter(file -> file.toString().endsWith(".jar")).sorted().toList();
        }
    }

    private static MessageDigest sha256() {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    /** Operator command, run with Kafka's own launch script so that it sees the worker's class path:
     * {@code CLASSPATH="<plugin directory>/*" bin/kafka-run-class.sh <this class> <plugin directory>}.
     * Run it on a known-good installation: it prints the value every worker must match. */
    public static void main(String[] args) throws IOException {
        if (args.length != 1) {
            System.err.println("Usage: RunningWorker <plugin directory>");
            System.exit(2);
        }
        var plugin = Path.of(args[0]).toRealPath();
        var worker = new ArrayList<Path>();
        for (var jar : workerJars(System.getProperty("java.class.path"))) {
            if (!jar.toAbsolutePath().getParent().toRealPath().equals(plugin)) worker.add(jar);
        }
        System.out.println(SourceConfig.WORKER_FINGERPRINT_CONFIG + "=" + fingerprint(worker, jars(plugin)));
    }
}
