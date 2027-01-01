/*
 * Copyright 2026 The ddbkfcon contributors
 * Licensed under the Apache License, Version 2.0.
 * You may obtain a copy at https://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.himgang.ddbkfcon;

import static org.testng.Assert.*;
import java.util.*;
import org.testng.annotations.Test;
import software.amazon.awssdk.core.SdkBytes;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.StreamRecord;
import software.amazon.awssdk.services.dynamodb.model.Record;

public class StreamEventConverterTest {
    private static final AttributeValue KEY = AttributeValue.fromS("key");
    private static Record record(String operation, StreamRecord stream) {
        return Record.builder().eventID("id").eventName(operation).dynamodb(stream).build();
    }
    private static StreamRecord.Builder stream() { return StreamRecord.builder().keys(Map.of("pk", KEY)); }

    @Test public void operationsAndImagePresence() {
        var converter = new StreamEventConverter();
        for (var operation : List.of("INSERT", "MODIFY", "REMOVE")) {
            var event = converter.convert(record(operation, stream().newImage(Map.of()).build()));
            assertEquals(operation, event.eventType());
            assertEquals("id", event.eventId());
            assertEquals(new StreamEventConverter.Value("S", "key"), event.keys().get("pk"));
            assertTrue(event.newImage().isPresent());
            assertTrue(event.newImage().orElseThrow().isEmpty());
            assertTrue(event.oldImage().isEmpty());
        }
    }
    @Test public void typedValuesAndDefensiveCopies() {
        byte[] bytes = {1, 2};
        var binary = SdkBytes.fromByteArrayUnsafe(bytes);
        var values = new HashMap<String, AttributeValue>();
        values.put("nested", AttributeValue.fromL(List.of(AttributeValue.fromM(Map.of("n", AttributeValue.fromN("123456789012345678901234567890.00100"))), AttributeValue.fromNul(true))));
        values.put("binary", AttributeValue.fromB(binary));
        values.put("bs", AttributeValue.fromBs(List.of(binary)));
        values.put("ss", AttributeValue.fromSs(List.of("a", "b")));
        values.put("ns", AttributeValue.fromNs(List.of("1.00", "2")));
        values.put("bool", AttributeValue.fromBool(false));
        var event = new StreamEventConverter().convert(record("MODIFY", stream().oldImage(values).build()));
        bytes[0] = 9; values.clear();
        var image = event.oldImage().orElseThrow();
        assertEquals("AQI=", image.get("binary").data());
        assertEquals(List.of("AQI="), image.get("bs").data());
        var list = (List<?>) image.get("nested").data();
        var nested = (Map<?, ?>) ((StreamEventConverter.Value) list.getFirst()).data();
        assertEquals("123456789012345678901234567890.00100", ((StreamEventConverter.Value) nested.get("n")).data());
        assertEquals(List.of("1.00", "2"), image.get("ns").data());
        assertThrows(UnsupportedOperationException.class, () -> image.clear());
        assertThrows(UnsupportedOperationException.class, () -> ((List<?>) image.get("nested").data()).clear());
    }
    private static StreamEventConverter.Value convertValue(AttributeValue value) {
        return new StreamEventConverter().convert(record("INSERT", stream().newImage(Map.of("x", value)).build()))
                .newImage().orElseThrow().get("x");
    }
    @Test public void numberBoundsAndNormalization() {
        for (String n : List.of("1E-130", "-1E-130", "9.9999999999999999999999999999999999999E125",
                "-9.9999999999999999999999999999999999999E125", "0E999", "0001.23000", "1E+125")) {
            assertEquals(convertValue(AttributeValue.fromN(n)).data(), n);
            assertEquals(convertValue(AttributeValue.fromNs(List.of(n))).data(), List.of(n));
        }
        for (String n : List.of("1e999", "1e126", "-1e126", "1e-131", "-1e-131",
                "123456789012345678901234567890123456789", "NaN", "")) {
            assertThrows(IllegalArgumentException.class, () -> convertValue(AttributeValue.fromN(n)));
            assertThrows(IllegalArgumentException.class, () -> convertValue(AttributeValue.fromNs(List.of(n))));
        }
    }
    @Test public void setValidation() {
        var empty = SdkBytes.fromByteArray(new byte[0]);
        assertEquals(convertValue(AttributeValue.fromSs(List.of(""))).data(), List.of(""));
        assertEquals(convertValue(AttributeValue.fromBs(List.of(empty))).data(), List.of(""));
        for (var a : List.of(AttributeValue.fromSs(List.of()), AttributeValue.fromNs(List.of()),
                AttributeValue.fromBs(List.of()), AttributeValue.fromSs(List.of("a", "a")),
                AttributeValue.fromNs(List.of("1", "1.00")), AttributeValue.fromNs(List.of("0", "-0E10")),
                AttributeValue.fromBs(List.of(empty, SdkBytes.fromByteArray(new byte[0]))))) {
            assertThrows(IllegalArgumentException.class, () -> convertValue(a));
        }
    }
    @Test public void rejectsMalformedInputs() {
        var converter = new StreamEventConverter();
        assertThrows(IllegalArgumentException.class, () -> converter.convert(null));
        assertThrows(IllegalArgumentException.class, () -> converter.convert(Record.builder().build()));
        assertThrows(IllegalArgumentException.class, () -> converter.convert(record("OTHER", stream().build())));
        assertThrows(IllegalArgumentException.class, () -> converter.convert(record("INSERT", StreamRecord.builder().build())));
        assertThrows(IllegalArgumentException.class, () -> converter.convert(record("INSERT", stream().newImage(Map.of("x", AttributeValue.builder().s("x").n("1").build())).build())));
    }
    @Test public void directConstructionDefensivelyCopiesAndValidates() {
        var items = new ArrayList<StreamEventConverter.Value>();
        items.add(new StreamEventConverter.Value("S", "original"));
        var listValue = new StreamEventConverter.Value("L", items);
        var attributes = new HashMap<String, StreamEventConverter.Value>();
        attributes.put("list", listValue);
        var mapValue = new StreamEventConverter.Value("M", attributes);
        var event = new StreamEventConverter.Event("id", "INSERT", attributes,
                Optional.of(attributes), Optional.empty(), null, null, null, null, null,
                null, null, null, null, false);
        items.clear(); attributes.clear();
        assertEquals(((List<?>) listValue.data()).size(), 1);
        assertEquals(((Map<?, ?>) mapValue.data()).size(), 1);
        assertEquals(event.keys().size(), 1);
        assertEquals(event.oldImage().orElseThrow().size(), 1);
        assertThrows(UnsupportedOperationException.class, () -> ((List<?>) listValue.data()).clear());
        assertThrows(UnsupportedOperationException.class, () -> ((Map<?, ?>) mapValue.data()).clear());
        assertThrows(IllegalArgumentException.class, () -> new StreamEventConverter.Value("S", new StringBuilder("mutable")));
        assertThrows(IllegalArgumentException.class, () -> new StreamEventConverter.Value("L", Arrays.asList((Object) null)));
        assertThrows(IllegalArgumentException.class, () -> new StreamEventConverter.Value("M", Map.of("x", new ArrayList<>())));
    }
    @Test public void preservesEmptyIdentityPresence() {
        var converter = new StreamEventConverter();
        var absent = converter.convert(record("INSERT", stream().build()));
        var present = converter.convert(record("INSERT", stream().build()).toBuilder()
                .userIdentity(software.amazon.awssdk.services.dynamodb.model.Identity.builder().build()).build());
        assertFalse(absent.identityPresent());
        assertTrue(present.identityPresent());
        assertNull(present.identityPrincipalId());
        assertNull(present.identityType());
        assertNotEquals(absent, present);
    }
    @Test public void rejectsNullNestedListElement() {
        var malformed = AttributeValue.builder().l(Arrays.asList((AttributeValue) null)).build();
        assertThrows(IllegalArgumentException.class, () -> convertValue(malformed));
    }

}
