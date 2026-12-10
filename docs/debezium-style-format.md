# Debezium-style schemaless format v1

`DebeziumStyleFormatter` is a pure formatter of the validated output of
`StreamEventConverter.convert`. It is **inspired by**, but is not compatible with
or an implementation of, an official Debezium connector or wire contract. It
does not create a `SourceRecord`, assign a topic, partition, source offset, or
checkpoint, or wire itself into the runtime. Checkpoint safety remains unresolved.
No snapshot or tombstone events are produced.

## Contract

Both key and value are schemaless Kafka Connect values: call a converter with
`schema = null`. For Kafka Connect `JsonConverter`, configure `schemas.enable`
to `false` for each key/value converter. There is no schema registry schema. A
single static Connect Struct schema cannot directly model arbitrary heterogeneous
recursive attribute maps/lists; schemas tied to each attribute's shape would vary
with item contents. This tagged schemaless contract avoids that issue. Other
converters and configurations are not claimed to work.

All fields below are present, including fields whose value is null. `version` is
the integer 1 (Java `Long`); names are case-sensitive. The exact key is:

```
{"version": 1, "stream_id": <string>, "keys": <attribute-map>}
```

The exact value is:

```
{"version": 1, "op": "c" | "u" | "d", "before": <image>,
 "after": <image>, "source": {
   "stream_id": <string>, "event_id": <string>, "event_type": <string>,
   "event_version": <string-or-null>, "event_source": <string-or-null>,
   "region": <string-or-null>, "creation_time": <string-or-null>,
   "sequence_number": <string-or-null>, "size_bytes": <integer-or-null>,
   "stream_view_type": <string-or-null>,
   "identity": null | {"principal_id": <string-or-null>, "type": <string-or-null>}
 }}
```

`INSERT`, `MODIFY`, and `REMOVE` map to `c`, `u`, and `d` respectively;
`event_type` retains the original name. `creation_time` is the input Instant's
ISO-8601 `toString()` representation, in UTC. `size_bytes` is Java Long.
An image is null when absent and an attribute-map when present, including `{}`
for a present empty image. No image is synthesized based on the operation or
view type. A null identity means absent; an object with null fields is a present
identity with no populated fields. Null metadata fields mean unavailable.
The caller must pass a nonblank canonical stream identifier to `format(event,
streamId)`: use the complete DynamoDB stream ARN, including its stream creation
label, not just a table name or table ARN. A recreated stream has a different ARN.
The identifier is preserved verbatim in both key and source; the formatter checks
only that it is nonblank, not that it is a valid or canonical ARN. Thus the caller
is responsible for supplying the correct, consistent ARN. Distinct stream IDs
separate otherwise identical item keys; no uniqueness within one stream is claimed.
The formatter rejects null events, blank IDs, empty keys and unknown operations.
It expects converter-produced events; manually constructing intermediate values
bypasses the converter's DynamoDB semantic validation.

An attribute-map is a JSON object keyed by exact DynamoDB attribute names. Every
attribute is represented by exactly `{"type": <tag>, "data": <data>}`:

| tag | data |
| --- | --- |
| S | string |
| N | original decimal text as a string, never a JSON number |
| B | standard padded RFC 4648 base64 string |
| BOOL | boolean |
| NULL | boolean `true` |
| SS, NS, BS | arrays of strings; NS preserves each original decimal text, BS uses base64 |
| L | array of recursively tagged values |
| M | recursive attribute-map |

Sets stay distinct from lists and preserve intermediate input order; they are not
canonicalized. Empty maps and lists remain empty. Attribute maps are ordered by
Java string natural order; envelope field order is fixed. Formatting the same
intermediate event produces equal immutable maps/lists with the same iteration
order; binary is immutable text. No claim is made that differently ordered set
inputs yield identical bytes. The converter validates malformed DynamoDB input
before formatting, including invalid numbers and sets.

## Verification

The normal Maven test suite includes the mandatory Kafka Connect JsonConverter
round-trip test via the test-scoped `connect-json` dependency. It performs real
schemaless JSON serialization and deserialization of both key and value, compares
the whole decoded structures, and checks repeat serialization. Run `mvn clean
verify` to exercise it with the full suite. No AWS service is contacted.
