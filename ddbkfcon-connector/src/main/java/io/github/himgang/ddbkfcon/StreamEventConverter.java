/*
 * Copyright 2026 The ddbkfcon contributors
 * Licensed under the Apache License, Version 2.0.
 * You may obtain a copy at https://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.himgang.ddbkfcon;

import java.util.*;
import java.time.Instant;
import software.amazon.awssdk.core.SdkBytes;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.Record;

/** Pure conversion of the fields represented below, not a Kafka Connect record. */
public final class StreamEventConverter {
    /** Binary values are base64 strings; numbers retain their original decimal text. */
    public record Value(String type, Object data) {
        public Value {
            if (type == null || data == null) throw new IllegalArgumentException("Value type and data are required");
            data = switch (type) {
                case "S", "N", "B" -> {
                    if (!(data instanceof String)) throw new IllegalArgumentException("Expected string data");
                    yield data;
                }
                case "BOOL", "NULL" -> {
                    if (!(data instanceof Boolean) || (type.equals("NULL") && !Boolean.TRUE.equals(data)))
                        throw new IllegalArgumentException("Expected boolean data");
                    yield data;
                }
                case "SS", "NS", "BS", "L" -> {
                    if (!(data instanceof List<?> list)) throw new IllegalArgumentException("Expected list data");
                    for (Object item : list)
                        if (!(type.equals("L") ? item instanceof Value : item instanceof String))
                            throw new IllegalArgumentException("Invalid list element");
                    yield List.copyOf(list);
                }
                case "M" -> copyValues(data);
                default -> throw new IllegalArgumentException("Unknown value type: " + type);
            };
        }
    }
    private static Map<String, Value> copyValues(Object data) {
        if (!(data instanceof Map<?, ?> input)) throw new IllegalArgumentException("Expected map data");
        var copy = new LinkedHashMap<String, Value>();
        input.forEach((k, v) -> {
            if (!(k instanceof String) || !(v instanceof Value)) throw new IllegalArgumentException("Invalid map entry");
            copy.put((String) k, (Value) v);
        });
        return Collections.unmodifiableMap(copy);
    }
    public record Event(String eventId, String eventType, Map<String, Value> keys,
                        Optional<Map<String, Value>> oldImage, Optional<Map<String, Value>> newImage,
                        String eventVersion, String eventSource, String region,
                        String identityPrincipalId, String identityType, Instant creationTime,
                        String sequenceNumber, Long sizeBytes, String streamViewType,
                        boolean identityPresent) {
        public Event {
            keys = copyValues(keys);
            if (oldImage == null || newImage == null) throw new IllegalArgumentException("Image optionals are required");
            oldImage = oldImage.map(StreamEventConverter::copyValues);
            newImage = newImage.map(StreamEventConverter::copyValues);
            if (!identityPresent && (identityPrincipalId != null || identityType != null))
                throw new IllegalArgumentException("Absent identity cannot have fields");
        }
    }

    public Event convert(Record record) {
        if (record == null || record.eventID() == null || record.eventID().isBlank()
                || record.dynamodb() == null || record.eventNameAsString() == null || !Set.of("INSERT", "MODIFY", "REMOVE").contains(record.eventNameAsString()))
            throw new IllegalArgumentException("Record requires an event ID, recognized event type and stream data");
        var stream = record.dynamodb();
        if (!stream.hasKeys() || stream.keys().isEmpty()) throw new IllegalArgumentException("Record requires keys");
        var identity = record.userIdentity();
        return new Event(record.eventID(), record.eventNameAsString(), map(stream.keys()),
                stream.hasOldImage() ? Optional.of(map(stream.oldImage())) : Optional.empty(),
                stream.hasNewImage() ? Optional.of(map(stream.newImage())) : Optional.empty(),
                record.eventVersion(), record.eventSource(), record.awsRegion(),
                identity == null ? null : identity.principalId(), identity == null ? null : identity.type(),
                stream.approximateCreationDateTime(), stream.sequenceNumber(), stream.sizeBytes(), stream.streamViewTypeAsString(), identity != null);
    }
    private static Map<String, Value> map(Map<String, AttributeValue> input) {
        var out = new LinkedHashMap<String, Value>();
        input.forEach((k, v) -> { if (k == null || v == null) throw new IllegalArgumentException("Null attribute name or value"); out.put(k, value(v)); });
        return Collections.unmodifiableMap(out);
    }
    private static String binary(SdkBytes value) { return Base64.getEncoder().encodeToString(value.asByteArray()); }
    // DynamoDB trims leading and trailing zeroes before applying its 38-digit limit.
    private static java.math.BigDecimal number(String text) {
        try {
            var n = new java.math.BigDecimal(text).stripTrailingZeros();
            if (n.signum() != 0) {
                long exponent = (long) n.precision() - n.scale() - 1;
                if (n.precision() > 38 || exponent < -130 || exponent > 125)
                    throw new IllegalArgumentException("Number outside DynamoDB precision or range");
            }
            return n;
        } catch (NumberFormatException | ArithmeticException e) {
            throw new IllegalArgumentException("Invalid number", e);
        }
    }
    private static <T> void validateSet(List<T> values) {
        if (values.isEmpty() || values.contains(null) || new HashSet<>(values).size() != values.size())
            throw new IllegalArgumentException("Set must be non-empty and contain unique non-null values");
    }
    private static Value value(AttributeValue a) {
        if (a == null) throw new IllegalArgumentException("Null attribute value");
        int count = (a.s()!=null?1:0)+(a.n()!=null?1:0)+(a.b()!=null?1:0)+(a.hasSs()?1:0)+(a.hasNs()?1:0)+(a.hasBs()?1:0)+(a.hasM()?1:0)+(a.hasL()?1:0)+(a.bool()!=null?1:0)+(a.nul()!=null?1:0);
        if (count != 1) throw new IllegalArgumentException("Attribute must contain exactly one type");
        if (a.s()!=null) return new Value("S", a.s());
        if (a.n()!=null) { number(a.n()); return new Value("N", a.n()); }
        if (a.b()!=null) return new Value("B", binary(a.b()));
        if (a.hasSs()) { validateSet(a.ss()); return new Value("SS", List.copyOf(a.ss())); }
        if (a.hasNs()) {
            validateSet(a.ns());
            var normalized = a.ns().stream().map(StreamEventConverter::number).toList();
            validateSet(normalized);
            return new Value("NS", List.copyOf(a.ns()));
        }
        if (a.hasBs()) { validateSet(a.bs()); return new Value("BS", a.bs().stream().map(StreamEventConverter::binary).toList()); }
        if (a.hasM()) return new Value("M", map(a.m()));
        if (a.hasL()) return new Value("L", a.l().stream().map(StreamEventConverter::value).toList());
        if (a.bool()!=null) return new Value("BOOL", a.bool());
        if (!Boolean.TRUE.equals(a.nul())) throw new IllegalArgumentException("NULL must be true");
        return new Value("NULL", true);
    }
}
