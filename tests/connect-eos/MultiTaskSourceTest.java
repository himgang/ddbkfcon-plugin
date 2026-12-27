package fixture;

import java.util.List;
import java.util.Map;

/** Offline assertions against the actual fixture connector and manifest parser. */
public class MultiTaskSourceTest {
    private static List<Map<String, String>> configs(String manifest, int maxTasks) {
        var connector = new MultiTaskSource();
        connector.start(Map.of("assignment.manifest", manifest, "barrier.dir", "/unused", "topic", "test"));
        return connector.taskConfigs(maxTasks);
    }

    private static void check(boolean condition) {
        if (!condition) throw new AssertionError("Unexpected task config or partition");
    }

    private static void reject(Runnable action) {
        try { action.run(); }
        catch (IllegalArgumentException expected) { return; }
        throw new AssertionError("Invalid manifest or task config accepted");
    }

    public static void main(String[] args) {
        String baseline = "v1;1;alpha;beta";
        var original = configs(baseline, 2);
        check(original.size() == 2);
        for (int slot = 0; slot < 2; slot++) {
            check(original.get(slot).get("assignment.manifest").equals(baseline));
            check(original.get(slot).get("fixture.slot").equals(Integer.toString(slot)));
        }
        check(MultiTaskSource.assigned(original.get(0)).equals(List.of("alpha")));
        check(MultiTaskSource.assigned(original.get(1)).equals(List.of("beta")));
        var next = configs("v1;2;;alpha,beta", 2);
        check(next.size() == 2 && MultiTaskSource.assigned(next.get(0)).isEmpty());
        check(MultiTaskSource.assigned(next.get(1)).equals(List.of("alpha", "beta")));
        check(MultiTaskSource.partition(MultiTaskSource.assigned(original.get(0)).getFirst())
                .equals(MultiTaskSource.partition(MultiTaskSource.assigned(next.get(1)).getFirst())));
        check(!MultiTaskSource.partition("alpha").equals(MultiTaskSource.partition("beta")));
        String instance = "c4206908-d151-46b7-ba4e-b0818e483bc0";
        var prefix = Map.of("version", "1", "generation", "1", "slot", "0",
                "instance", instance, "sequence_number", "900719925474099301");
        check(MultiTaskSource.validPrefix(prefix, "alpha"));
        check(!MultiTaskSource.validPrefix(prefix, "beta"));
        check(!MultiTaskSource.validPrefix(null, "alpha"));
        String replacement = "45c40709-e559-465b-b54b-4302b47cf567";
        check(MultiTaskSource.resumeCheckpoint(prefix, "alpha", replacement).equals(Map.of(
                "version", "1", "generation", "1", "slot", "0", "instance", replacement,
                "sequence_number", "900719925474099302")));
        var beta = Map.of("version", "1", "generation", "1", "slot", "1", "instance", instance,
                "sequence_number", "900719925474099302");
        check(MultiTaskSource.resumeCheckpoint(beta, "beta", replacement).equals(Map.of(
                "version", "1", "generation", "1", "slot", "1", "instance", replacement,
                "sequence_number", "900719925474099303")));
        reject(() -> MultiTaskSource.resumeCheckpoint(prefix, "beta", replacement));
        reject(() -> MultiTaskSource.resumeCheckpoint(null, "alpha", replacement));
        reject(() -> MultiTaskSource.resumeCheckpoint(prefix, "alpha", instance));
        var terminal = Map.of("version", "1", "generation", "2", "slot", "1",
                "instance", instance, "sequence_number", "900719925474099302", "terminal", "true");
        check(!MultiTaskSource.childAdmitted(prefix, terminal));
        check(!MultiTaskSource.childAdmitted(null, terminal));
        check(MultiTaskSource.childAdmitted(terminal, terminal));
        for (String invalid : List.of("v2;1;alpha;beta", "v1;0;alpha;beta", "v1;01;alpha;beta",
                "v1;1;alpha", "v1;1;alpha;", "v1;1;alpha;alpha,beta", "v1;1;alpha;other",
                "v1;1;alpha;beta;", "v1;1;alpha,;beta")) {
            reject(() -> configs(invalid, 2));
        }
        reject(() -> configs(baseline, 1));
        reject(() -> configs(baseline, 3));
        reject(() -> MultiTaskSource.assigned(Map.of("assignment.manifest", baseline, "fixture.slot", "2")));
    }
}
