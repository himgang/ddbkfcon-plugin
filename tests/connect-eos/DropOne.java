package fixture;

import java.util.Map;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.connect.source.SourceRecord;
import org.apache.kafka.connect.transforms.Transformation;

/** Synthetic-only probe: discard sequence 1, pass all other records. */
public class DropOne implements Transformation<SourceRecord> {
    public SourceRecord apply(SourceRecord record) {
        boolean drop = Long.valueOf(1).equals(record.value());
        String path = System.getenv("FIXTURE_TRANSFORM_EVENTS");
        if (path == null) throw new IllegalStateException("missing fixture transform sink");
        org.apache.kafka.connect.header.Header header = record.headers().lastWithName("fixture-attempt");
        if (header == null) throw new IllegalStateException("missing attempt header");
        try {
            java.nio.file.Files.writeString(java.nio.file.Path.of(path), header.value() + ":" + record.value() + ":" + (drop ? "drop" : "pass") + "\n", java.nio.file.StandardOpenOption.CREATE, java.nio.file.StandardOpenOption.APPEND);
        } catch (java.io.IOException e) { throw new IllegalStateException(e); }
        return drop ? null : record;
    }
    public ConfigDef config() { return new ConfigDef(); }
    public void configure(Map<String, ?> configs) { }
    public void close() { }
}
