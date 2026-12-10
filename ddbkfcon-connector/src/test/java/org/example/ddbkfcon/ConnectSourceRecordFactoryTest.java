/*
 * Copyright 2026 The ddbkfcon contributors
 * Licensed under the Apache License, Version 2.0.
 * You may obtain a copy at https://www.apache.org/licenses/LICENSE-2.0
 */
package org.example.ddbkfcon;

import static org.testng.Assert.*;
import java.time.Instant;
import java.util.*;
import org.apache.kafka.connect.json.JsonConverter;
import org.example.ddbkfcon.connector.SourcePositionCodec;
import org.testng.annotations.Test;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.Record;
import software.amazon.awssdk.services.dynamodb.model.StreamRecord;

public class ConnectSourceRecordFactoryTest {
    private static final String ARN = "arn:aws:dynamodb:us-east-1:123456789012:table/t/stream/2026-01-01T00:00:00.000";
    private static final ConnectSourceRecordFactory FACTORY = new ConnectSourceRecordFactory();
    private Record record(String op, String sequence) {
        return Record.builder().eventID("id").eventName(op).dynamodb(StreamRecord.builder()
                .keys(Map.of("pk", AttributeValue.fromS("k"))).sequenceNumber(sequence)
                .approximateCreationDateTime(Instant.parse("2026-01-01T00:00:00Z"))
                .oldImage(Map.of("n", AttributeValue.fromN("1.00"))).build()).build();
    }
    @Test public void assembledAndJsonRoundTrip() {
        var r = FACTORY.create("topic-1", ARN, "shard-1", record("REMOVE", "000123"));
        assertEquals(r.topic(), "topic-1");
        assertNull(r.kafkaPartition()); assertNull(r.timestamp());
        assertNull(r.keySchema()); assertNull(r.valueSchema()); assertNotNull(r.value());
        assertEquals(SourcePositionCodec.decodePartition(r.sourcePartition()), new SourcePositionCodec.Partition(ARN, "shard-1"));
        assertEquals(SourcePositionCodec.decodeOffset(r.sourceOffset()), new SourcePositionCodec.Offset("000123"));
        assertEquals(new ArrayList<>(r.sourcePartition().keySet()), List.of("version", "stream_arn", "shard_id"));
        assertEquals(new ArrayList<>(r.sourceOffset().keySet()), List.of("version", "sequence_number"));
        assertThrows(UnsupportedOperationException.class, () -> r.sourcePartition().clear());
        assertThrows(UnsupportedOperationException.class, () -> r.sourceOffset().clear());
        var key = (Map<?, ?>) r.key(); var value = (Map<?, ?>) r.value();
        assertEquals(key.get("stream_id"), ARN);
        assertEquals(((Map<?, ?>) value.get("source")).get("stream_id"), ARN);
        assertEquals(((Map<?, ?>) value.get("source")).get("sequence_number"), "000123");
        assertEquals(value.get("op"), "d"); assertNull(value.get("after")); assertNotNull(value.get("before"));
        assertThrows(UnsupportedOperationException.class, () -> value.clear());
        for (boolean isKey : List.of(true, false)) {
            var converter = new JsonConverter(); converter.configure(Map.of("schemas.enable", false), isKey);
            Object input = isKey ? r.key() : r.value();
            byte[] bytes = converter.fromConnectData(r.topic(), isKey ? r.keySchema() : r.valueSchema(), input);
            assertEquals(converter.toConnectData(r.topic(), bytes).value(), input);
            assertEquals(converter.fromConnectData(r.topic(), null, input), bytes);
        }
        var other = FACTORY.create("topic-1", ARN + "-new", "shard-1", record("REMOVE", "000123"));
        assertNotEquals(r.key(), other.key()); assertNotEquals(r.sourcePartition(), other.sourcePartition());
        assertEquals(((Map<?, ?>) other.key()).get("stream_id"), ((Map<?, ?>) ((Map<?, ?>) other.value()).get("source")).get("stream_id"));
    }
    @Test public void insertModifyAndMissingTimestamp() {
        for (var operation : Map.of("INSERT", "c", "MODIFY", "u").entrySet()) {
            var input = record(operation.getKey(), "1").toBuilder().dynamodb(
                    record(operation.getKey(), "1").dynamodb().toBuilder().approximateCreationDateTime(null).build()).build();
            var result = FACTORY.create("t", ARN, "s", input);
            var value = (Map<?, ?>) result.value();
            assertEquals(value.get("op"), operation.getValue());
            assertNull(result.timestamp());
            assertNull(((Map<?, ?>) value.get("source")).get("creation_time"));
        }
    }
    @Test public void rejectsInvalidInputs() {
        for (String topic : Arrays.asList(null, "", ".", "..", "a b", "ü", "a".repeat(250)))
            assertThrows(IllegalArgumentException.class, () -> FACTORY.create(topic, ARN, "s", record("INSERT", "1")));
        assertThrows(IllegalArgumentException.class, () -> FACTORY.create("ok", " ", "s", record("INSERT", "1")));
        assertThrows(IllegalArgumentException.class, () -> FACTORY.create("ok", ARN, " ", record("INSERT", "1")));
        assertThrows(IllegalArgumentException.class, () -> FACTORY.create("ok", ARN, "s", record("INSERT", null)));
        assertThrows(IllegalArgumentException.class, () -> FACTORY.create("ok", ARN, "s", null));
        assertThrows(IllegalArgumentException.class, () -> FACTORY.create("ok", ARN, "s", record("UNKNOWN", "1")));
        var bad = Record.builder().eventID("id").eventName("INSERT").dynamodb(StreamRecord.builder()
                .keys(Map.of("k", AttributeValue.fromN("not-number"))).sequenceNumber("1").build()).build();
        assertThrows(IllegalArgumentException.class, () -> FACTORY.create("ok", ARN, "s", bad));
    }
}
