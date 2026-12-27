# Tentative source-position wire contract (v1)

This is a pre-release, tentative contract, not a compatibility promise. It is a
pure building block and is not wired into the connector runtime. Changes before
release may require explicit migration of any stored positions.

The partition is a schemaless Kafka Connect map with exactly one string field:
`partition` = `1.<arn>.<shard>`, where each component is the canonical,
unpadded base64url encoding of the strict UTF-8 bytes of the exact nonblank
stream ARN or shard ID. The separators cannot appear in base64url. Malformed
UTF-8, unpaired UTF-16 surrogates, padded or noncanonical base64url and empty
components are rejected. A recreated stream with a different ARN is a different
partition. The offset is a separate map of exactly two string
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

The fixed-slot reader reuses only the partition. Its source offset is instead
`{"checkpoint": <base64url v1 checkpoint>}`; recovery rejects this codec's bare
sequence offset as invalid evidence, never as an absent offset.

## Deterministic serialization

The partition has only one field, so Connect 3.9.1 REST reconstruction cannot
reorder partition fields during offset lookup. The offset map retains fixed
iteration order `version`, `sequence_number`. Connect serializes the connector
namespace and partition together into the backing-store key.

This is a breaking change to the earlier pre-release v1 three-field partition.
There is no fallback and no migration of persisted old positions. A future
upgrade from that representation requires an explicit migration; resetting
offsets can lose data. The connector remains fail-closed.

Stable field order alone does not guarantee stable bytes across converters or
versions: keep the key converter, its version and configuration, and the
connector namespace consistent, or plan an explicit offset migration. Tests
assert the exact canonical key and value byte sequences produced by Connect's
OffsetStorageWriter with the project's JsonConverter (schemas disabled) across
separate JVMs; this is not a guarantee for other converters or configurations.
