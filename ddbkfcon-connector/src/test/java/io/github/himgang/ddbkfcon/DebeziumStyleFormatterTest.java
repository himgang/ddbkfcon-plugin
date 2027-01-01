/*
 * Copyright 2026 The ddbkfcon contributors
 * Licensed under the Apache License, Version 2.0.
 * You may obtain a copy at https://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.himgang.ddbkfcon;

import static org.testng.Assert.*;
import java.util.*;
import org.testng.annotations.Test;
import org.apache.kafka.connect.json.JsonConverter;
import software.amazon.awssdk.core.SdkBytes;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.Record;
import software.amazon.awssdk.services.dynamodb.model.StreamRecord;

public class DebeziumStyleFormatterTest {
    private static final StreamEventConverter CONVERTER = new StreamEventConverter();
    private static final DebeziumStyleFormatter FORMATTER = new DebeziumStyleFormatter();
    private static final String STREAM = "arn:aws:dynamodb:us-east-1:123456789012:table/orders/stream/2026-01-01T00:00:00.000";
    private static DebeziumStyleFormatter.Formatted format(StreamEventConverter.Event event) {
        return FORMATTER.format(event, STREAM);
    }
    private static StreamEventConverter.Event event(String operation, Map<String, AttributeValue> oldImage, Map<String, AttributeValue> newImage) {
        var stream = StreamRecord.builder().keys(Map.of("pk", AttributeValue.fromS("key")))
                .sequenceNumber("123").sizeBytes(42L);
        if (oldImage != null) stream.oldImage(oldImage);
        if (newImage != null) stream.newImage(newImage);
        return CONVERTER.convert(Record.builder().eventID("event").eventName(operation).awsRegion("region")
                .dynamodb(stream.build()).build());
    }
    @Test public void operationsAndPresence() {
        for (var pair : Map.of("INSERT", "c", "MODIFY", "u", "REMOVE", "d").entrySet()) {
            var formatted = format(event(pair.getKey(), null, Map.of()));
            assertEquals(formatted.value().get("op"), pair.getValue());
            assertNull(formatted.value().get("before"));
            assertEquals(formatted.value().get("after"), Map.of());
            assertEquals(((Map<?, ?>) formatted.key().get("keys")).get("pk"), Map.of("type", "S", "data", "key"));
            var source = (Map<?, ?>) formatted.value().get("source");
            assertEquals(source.get("event_id"), "event");
            assertEquals(source.get("sequence_number"), "123");
            assertNull(source.get("identity"));
        }
        var both = format(event("MODIFY", Map.of("x", AttributeValue.fromN("1.00")), Map.of("x", AttributeValue.fromN("2"))));
        assertNotEquals(both.value().get("before"), both.value().get("after"));
        assertEquals(format(event("REMOVE", Map.of(), null)).value().get("before"), Map.of());
        var original = event("INSERT", null, null);
        var withIdentity = new StreamEventConverter.Event(original.eventId(), original.eventType(), original.keys(), original.oldImage(), original.newImage(), original.eventVersion(), original.eventSource(), original.region(), null, null, original.creationTime(), original.sequenceNumber(), original.sizeBytes(), original.streamViewType(), true);
        var identity = ((Map<?, ?>) format(withIdentity).value().get("source")).get("identity");
        assertNotNull(identity);
        assertNull(((Map<?, ?>) identity).get("type"));
    }
    private static Map<String, AttributeValue> allTypes() {
        var m = new LinkedHashMap<String, AttributeValue>();
        m.put("S", AttributeValue.fromS("text")); m.put("N", AttributeValue.fromN("12345678901234567890.00100"));
        m.put("B", AttributeValue.fromB(SdkBytes.fromByteArray(new byte[]{0, (byte) 255})));
        m.put("BOOL", AttributeValue.fromBool(false)); m.put("NULL", AttributeValue.fromNul(true));
        m.put("SS", AttributeValue.fromSs(List.of("a", "b"))); m.put("NS", AttributeValue.fromNs(List.of("1.00", "2")));
        m.put("BS", AttributeValue.fromBs(List.of(SdkBytes.fromByteArray(new byte[]{0, (byte) 255}))));
        m.put("L", AttributeValue.fromL(List.of(AttributeValue.fromM(Map.of("inner", AttributeValue.fromN("1E-130"))), AttributeValue.fromNul(true))));
        m.put("M", AttributeValue.fromM(Map.of("empty", AttributeValue.fromL(List.of()))));
        return m;
    }
    @Test public void recursiveValuesImmutableAndDeterministic() {
        var input = allTypes();
        var first = format(event("INSERT", null, input));
        var second = format(event("INSERT", null, input));
        assertEquals(first, second);
        var image = (Map<?, ?>) first.value().get("after");
        assertEquals(image.get("B"), Map.of("type", "B", "data", "AP8="));
        assertEquals(image.get("N"), Map.of("type", "N", "data", "12345678901234567890.00100"));
        assertEquals(image.get("BS"), Map.of("type", "BS", "data", List.of("AP8=")));
        assertEquals(((Map<?, ?>) image.get("L")).get("type"), "L");
        assertEquals(((Map<?, ?>) image.get("SS")).get("type"), "SS");
        assertEquals(((Map<?, ?>) image.get("NS")).get("type"), "NS");
        input.clear();
        assertEquals(image.size(), 10);
        assertThrows(UnsupportedOperationException.class, () -> image.clear());
        assertThrows(UnsupportedOperationException.class, () -> ((List<?>) ((Map<?, ?>) image.get("L")).get("data")).clear());
        assertThrows(UnsupportedOperationException.class, () -> first.value().clear());
    }
    @Test public void rejectsMalformed() {
        assertThrows(IllegalArgumentException.class, () -> format(null));
        assertThrows(IllegalArgumentException.class, () -> format(new StreamEventConverter.Event("", "INSERT", Map.of(), Optional.empty(), Optional.empty(), null, null, null, null, null, null, null, null, null, false)));
        assertThrows(IllegalArgumentException.class, () -> format(new StreamEventConverter.Event("id", "OTHER", Map.of("k", new StreamEventConverter.Value("S", "v")), Optional.empty(), Optional.empty(), null, null, null, null, null, null, null, null, null, false)));
        assertThrows(IllegalArgumentException.class, () -> event("INSERT", null, Map.of("x", AttributeValue.builder().n("bad").build())));
    }
    @Test public void streamIdentitySeparatesKeysAndSources() {
        var item = event("INSERT", null, Map.of());
        var recreated = "arn:aws:dynamodb:us-east-1:123456789012:table/orders/stream/2026-02-01T00:00:00.000";
        var otherTable = "arn:aws:dynamodb:us-east-1:123456789012:table/other/stream/2026-01-01T00:00:00.000";
        var first = FORMATTER.format(item, STREAM);
        for (var id : List.of(recreated, otherTable)) {
            var other = FORMATTER.format(item, id);
            assertNotEquals(first.key(), other.key());
            assertEquals(other.key().get("stream_id"), id);
            assertEquals(((Map<?, ?>) other.value().get("source")).get("stream_id"), id);
            assertNotEquals(first.value().get("source"), other.value().get("source"));
        }
        assertEquals(first.key().get("stream_id"), STREAM);
        assertEquals(((Map<?, ?>) first.value().get("source")).get("stream_id"), STREAM);
        assertThrows(IllegalArgumentException.class, () -> FORMATTER.format(item, null));
        assertThrows(IllegalArgumentException.class, () -> FORMATTER.format(item, ""));
        assertThrows(IllegalArgumentException.class, () -> FORMATTER.format(item, " \t\n"));
    }
    @Test public void realJsonConverterRoundTrip() throws Exception {
        var converter = new JsonConverter();
        converter.configure(Map.of("schemas.enable", false), false);
        var formatted = format(event("MODIFY", Map.of(), allTypes()));
        for (var data : List.of(formatted.key(), formatted.value())) {
            byte[] bytes = converter.fromConnectData("test", null, data);
            var decoded = converter.toConnectData("test", bytes);
            assertNull(decoded.schema());
            assertEquals(decoded.value(), data);
            assertEquals(converter.fromConnectData("test", null, data), bytes);
        }
    }
}
