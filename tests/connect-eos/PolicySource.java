package fixture;

import java.util.Map;
import org.apache.kafka.common.config.Config;
import org.apache.kafka.common.config.ConfigValue;

/** Test-only policy; deliberately not part of the production connector. */
public class PolicySource extends SyntheticSource {
    private static String violation(Map<String, String> props, String key) {
        String value = props.getOrDefault(key, "").trim();
        if (key.equals("transforms") && !value.isEmpty()) return "Transforms are forbidden";
        if (key.equals("errors.tolerance") && value.equalsIgnoreCase("all")) return "errors.tolerance=all is forbidden";
        return null;
    }
    @Override public Config validate(Map<String, String> props) {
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
        for (String key : new String[]{"transforms", "errors.tolerance"}) {
            String error = violation(props, key);
            if (error != null) throw new IllegalArgumentException(error);
        }
        super.start(props);
    }
}
