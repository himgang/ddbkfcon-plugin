package fixture;

import java.util.Map;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.connect.source.SourceRecord;
import org.apache.kafka.connect.transforms.Transformation;

/** Fault injection: drop only the empty parent's completion marker. */
public class DropEmptyMarker implements Transformation<SourceRecord> {
    public SourceRecord apply(SourceRecord record) {
        return "empty-complete".equals(record.value()) && "marker-filtered-control".equals(record.topic()) ? null : record;
    }
    public ConfigDef config() { return new ConfigDef(); }
    public void configure(Map<String, ?> configs) { }
    public void close() { }
}
