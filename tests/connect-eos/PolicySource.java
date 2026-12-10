package fixture;

import java.util.Map;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import org.apache.kafka.common.config.Config;
import org.apache.kafka.common.config.ConfigValue;

/** Test-only policy; deliberately not part of the production connector. */
public class PolicySource extends SyntheticSource {
    private static void event(Map<String, String> props, String phase) {
        String path = System.getenv("FIXTURE_POLICY_EVENTS");
        if (path == null) return;
        String value = props.getOrDefault("transforms", "");
        String state = value.isEmpty() ? "empty" : value.equals("drop") ? "drop" : "other";
        try { Files.writeString(Path.of(path), phase + ":" + props.getOrDefault("name", "<missing>") + ":" + state + "\n", StandardOpenOption.CREATE, StandardOpenOption.APPEND); }
        catch (java.io.IOException e) { throw new IllegalStateException(e); }
    }
    private static String violation(Map<String, String> props, String key) {
        String value = props.getOrDefault(key, "").trim();
        if (key.equals("transforms") && !value.isEmpty()) return "Transforms are forbidden";
        if (key.equals("errors.tolerance") && value.equalsIgnoreCase("all")) return "errors.tolerance=all is forbidden";
        return null;
    }
    @Override public Config validate(Map<String, String> props) {
        event(props, "validate");
        Config config = super.validate(props);
        for (String key : new String[]{"transforms", "errors.tolerance"}) {
            String error = violation(props, key);
            if (error != null) {
                ConfigValue value = new ConfigValue(key);
                value.addErrorMessage(error);
                config.configValues().add(value);
            }
        }
        return config;
    }
    public static void main(String[] args) {
        PolicySource source = new PolicySource();
        for (Map<String, String> props : java.util.List.of(Map.of("transforms", "drop"), Map.of("errors.tolerance", "all"))) {
            try { source.start(props); throw new AssertionError("unsafe start accepted"); }
            catch (IllegalArgumentException expected) { System.out.println("POLICY DIRECT START REJECTED: " + expected.getMessage()); }
        }
        source.start(Map.of("transforms", "", "errors.tolerance", "none"));
    }
    @Override public void start(Map<String, String> props) {
        event(props, "start");
        for (String key : new String[]{"transforms", "errors.tolerance"}) {
            String error = violation(props, key);
            if (error != null) throw new IllegalArgumentException(error);
        }
        super.start(props);
    }
}
