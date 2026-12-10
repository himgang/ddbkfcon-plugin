# Tentative source-position wire contract (v1)

This is a pre-release, tentative contract, not a compatibility promise. It is a
pure building block and is not wired into the connector runtime. Changes before
release may require explicit migration of any stored positions.

The partition is a schemaless Kafka Connect map of exactly three string keys and
string values: `version` = `"1"`, `stream_arn` = the exact nonblank stream ARN,
and `shard_id` = the exact nonblank shard ID. A recreated stream with a different
ARN is a different partition. The offset is a separate map of exactly two string
keys and string values: `version` = `"1"` and `sequence_number` = a nonblank,
opaque sequence number string. No parsing, ordering, trimming, normalization,
coercion, source timestamp, credential, or invented shard-end marker is applied.
Whitespace is preserved in otherwise nonblank values. All-whitespace values,
including Unicode space characters, are rejected.

Null maps, missing or extra keys, null or non-string values, blank required
values, and unsupported versions are rejected with `IllegalArgumentException`.
Extra keys fail closed so an unknown field cannot silently change position
semantics; future formats require an explicitly supported version and migration.
Encoded maps are immutable and decoded values have immutable value semantics.
Only string keys and string values are emitted, suitable for schemaless Connect
converters; the tests exercise Kafka's JsonConverter with schemas disabled.

This codec does not establish durable commits, shard lineage, fencing, or a KCL
checkpoint bridge, and it does not make the fail-closed connector operational.

## Deterministic serialization

V1 emits immutable maps in a fixed iteration order: partition `version`,
`stream_arn`, `shard_id`; offset `version`, `sequence_number`. Pass the encoded
partition directly to Connect for both writing and reading offsets; do not
reconstruct it in an unordered map before either operation. Connect serializes
the connector namespace and partition together into the backing-store key, so
equal maps with different iteration order can address different offsets.

Stable field order alone does not guarantee stable bytes across converters or
versions: keep the key converter, its version and configuration, and the
connector namespace consistent, or plan an explicit offset migration. Tests
assert the exact canonical key and value byte sequences produced by Connect's
OffsetStorageWriter with the project's JsonConverter (schemas disabled) across
separate JVMs; this is not a guarantee for other converters or configurations.
Existing offsets written using a different field order may require migration.
