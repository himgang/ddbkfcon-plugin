package fixture;

import java.util.Map;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.connect.source.SourceRecord;
import org.apache.kafka.connect.transforms.Transformation;

/** Test-only fault: drop one uniquely identified parent data record. */
public class DropParentData implements Transformation<SourceRecord> {
    public SourceRecord apply(SourceRecord record) {
        return "marker-data-filtered-data".equals(record.topic()) && "full-0".equals(record.value()) ? null : record;
    }
    public ConfigDef config() { return new ConfigDef(); }
    public void configure(Map<String, ?> configs) { }
    public void close() { }
}
