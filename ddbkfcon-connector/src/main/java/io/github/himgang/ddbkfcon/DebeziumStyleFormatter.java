/*
 * Copyright 2026 The ddbkfcon contributors
 * Licensed under the Apache License, Version 2.0.
 * You may obtain a copy at https://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.himgang.ddbkfcon;

import java.util.*;

/** Pure, schemaless v1 formatting; does not create records or make offset decisions. */
public final class DebeziumStyleFormatter {
    public record Formatted(Map<String, Object> key, Map<String, Object> value) { }

    /** streamId must be the canonical stream ARN, including its creation label. */
    public Formatted format(StreamEventConverter.Event event, String streamId) {
        if (streamId == null || streamId.isBlank())
            throw new IllegalArgumentException("Canonical stream identifier is required");
        if (event == null || event.eventId() == null || event.eventId().isBlank()
                || event.eventType() == null || event.keys().isEmpty())
            throw new IllegalArgumentException("Event requires an ID, operation and keys");
        String op = switch (event.eventType()) {
            case "INSERT" -> "c";
            case "MODIFY" -> "u";
            case "REMOVE" -> "d";
            default -> throw new IllegalArgumentException("Unknown event operation");
        };
        var key = new LinkedHashMap<String, Object>();
        key.put("version", 1L);
        key.put("stream_id", streamId);
        key.put("keys", attributes(event.keys()));
        var source = new LinkedHashMap<String, Object>();
        source.put("stream_id", streamId);
        source.put("event_id", event.eventId());
        source.put("event_type", event.eventType());
        source.put("event_version", event.eventVersion());
        source.put("event_source", event.eventSource());
        source.put("region", event.region());
        source.put("creation_time", event.creationTime() == null ? null : event.creationTime().toString());
        source.put("sequence_number", event.sequenceNumber());
        source.put("size_bytes", event.sizeBytes());
        source.put("stream_view_type", event.streamViewType());
        if (event.identityPresent()) {
            var identity = new LinkedHashMap<String, Object>();
            identity.put("principal_id", event.identityPrincipalId());
            identity.put("type", event.identityType());
            source.put("identity", Collections.unmodifiableMap(identity));
        } else source.put("identity", null);
        var value = new LinkedHashMap<String, Object>();
        value.put("version", 1L);
        value.put("op", op);
        value.put("before", event.oldImage().map(DebeziumStyleFormatter::attributes).orElse(null));
        value.put("after", event.newImage().map(DebeziumStyleFormatter::attributes).orElse(null));
        value.put("source", Collections.unmodifiableMap(source));
        return new Formatted(Collections.unmodifiableMap(key), Collections.unmodifiableMap(value));
    }

    private static Map<String, Object> attributes(Map<String, StreamEventConverter.Value> input) {
        var output = new LinkedHashMap<String, Object>();
        new TreeMap<>(input).forEach((name, value) -> output.put(name, tagged(value)));
        return Collections.unmodifiableMap(output);
    }

    private static Map<String, Object> tagged(StreamEventConverter.Value value) {
        Object data = switch (value.type()) {
            case "M" -> attributes(castAttributes(value.data()));
            case "L" -> ((List<?>) value.data()).stream().map(v -> tagged((StreamEventConverter.Value) v)).toList();
            default -> value.data();
        };
        var result = new LinkedHashMap<String, Object>();
        result.put("type", value.type());
        result.put("data", data);
        return Collections.unmodifiableMap(result);
    }

    @SuppressWarnings("unchecked")
    private static Map<String, StreamEventConverter.Value> castAttributes(Object value) {
        return (Map<String, StreamEventConverter.Value>) value;
    }
}
