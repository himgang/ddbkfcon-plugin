/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.github.himgang.ddbkfcon.coordination;

import static io.github.himgang.ddbkfcon.coordination.CheckpointWireCodec.*;

import io.github.himgang.ddbkfcon.coordination.ShardLedger.Binding;
import io.github.himgang.ddbkfcon.coordination.ShardLedger.CreatedSince;
import io.github.himgang.ddbkfcon.coordination.ShardLedger.Delivery;
import io.github.himgang.ddbkfcon.coordination.ShardLedger.Entry;
import io.github.himgang.ddbkfcon.coordination.ShardLedger.ExactSequence;
import io.github.himgang.ddbkfcon.coordination.ShardLedger.Init;
import io.github.himgang.ddbkfcon.coordination.ShardLedger.InitialPosition;
import io.github.himgang.ddbkfcon.coordination.ShardLedger.Mark;
import io.github.himgang.ddbkfcon.coordination.ShardLedger.Start;
import io.github.himgang.ddbkfcon.coordination.ShardLedger.Status;
import io.github.himgang.ddbkfcon.coordination.ShardLedger.TrimHorizon;
import java.time.Instant;

/** V1 ledger records, using the string and checkpoint framing of {@link CheckpointWireCodec}. Shard entries
 * are keyed by {@link CheckpointWireCodec#encodeKey}. */
public final class ShardLedgerCodec {
    private static final int INIT = 0x49;
    private static final int ENTRY = 0x4C;
    private static final int MAX_BYTES = 64 * 1024;

    private ShardLedgerCodec() { }

    /** One byte, so it cannot equal a shard key, which holds two length-prefixed strings. */
    public static byte[] initKey() {
        return new byte[]{INIT};
    }

    /** V1: type, version, ledger ID, cluster ID, connector, stream, slot count, then the offset, witness and
     * ledger topic IDs, the output topic, the delivery guarantee, the creation time and the initial position. Times are signed big-endian epoch milliseconds. */
    public static byte[] encodeInit(Init init) {
        return write(out -> {
            var binding = init.binding();
            out.writeByte(INIT);
            out.writeByte(VERSION);
            writeText(out, init.ledgerId());
            writeText(out, binding.kafkaClusterId());
            writeText(out, binding.connector());
            writeText(out, binding.streamIncarnation());
            out.writeInt(binding.slotCount());
            writeText(out, binding.offsetTopicId());
            writeText(out, binding.witnessTopicId());
            writeText(out, binding.ledgerTopicId());
            writeText(out, binding.dataTopic());
            out.writeByte(binding.delivery() == Delivery.EXACTLY_ONCE ? 2 : 1);
            out.writeLong(init.createdAt().toEpochMilli());
            out.writeByte(init.initialPosition() == InitialPosition.LATEST ? 2 : 1);
        });
    }

    public static Init decodeInit(byte[] bytes) {
        return read(bytes, MAX_BYTES, in -> {
            require(in.get() == INIT, "not an init record");
            require(in.get() == VERSION, "unsupported init version");
            return new Init(readText(in), new Binding(readText(in), readText(in), readText(in), in.getInt(),
                    readText(in), readText(in), readText(in), readText(in), switch (in.get()) {
                        case 1 -> Delivery.AT_LEAST_ONCE;
                        case 2 -> Delivery.EXACTLY_ONCE;
                        default -> throw new IllegalArgumentException("invalid delivery guarantee");
                    }), Instant.ofEpochMilli(in.getLong()),
                    switch (in.get()) {
                        case 1 -> InitialPosition.TRIM_HORIZON;
                        case 2 -> InitialPosition.LATEST;
                        default -> throw new IllegalArgumentException("invalid initial position");
                    });
        });
    }

    /** V1: type, version, shard, slot, parent tag and optional ID, start tag and optional sequence or time,
     * unread-since time, generation, status, then for started and finished entries the mark's partition, offset,
     * checkpoint, time tag and optional unread-since time. */
    public static byte[] encodeEntry(Entry entry) {
        return write(out -> {
            out.writeByte(ENTRY);
            out.writeByte(VERSION);
            writeShard(out, entry.shard());
            out.writeInt(entry.slot());
            out.writeByte(entry.parentShardId() == null ? 1 : 2);
            if (entry.parentShardId() != null) writeText(out, entry.parentShardId());
            if (entry.start() instanceof ExactSequence exact) {
                out.writeByte(2);
                writeText(out, exact.sequence());
            } else if (entry.start() instanceof CreatedSince since) {
                out.writeByte(3);
                out.writeLong(since.time().toEpochMilli());
            } else {
                out.writeByte(1);
            }
            out.writeLong(entry.unreadSince().toEpochMilli());
            out.writeLong(entry.generation());
            out.writeByte(switch (entry.status()) {
                case PLANNED -> 1;
                case STARTED -> 2;
                case FINISHED -> 3;
            });
            if (entry.mark() != null) {
                out.writeInt(entry.mark().partition());
                out.writeLong(entry.mark().offset());
                writeCheckpoint(out, entry.mark().checkpoint());
                out.writeByte(entry.mark().unreadSince() == null ? 1 : 2);
                if (entry.mark().unreadSince() != null) out.writeLong(entry.mark().unreadSince().toEpochMilli());
            }
        });
    }

    /** Decodes a ledger record whose shard is not known in advance; the key must name the same shard. */
    static Entry decodeRecord(byte[] key, byte[] value) {
        require(key != null, "ledger record has no key");
        return decodeEntry(value, decodeKey(key));
    }

    public static Entry decodeEntry(byte[] bytes, Shard expectedShard) {
        return read(bytes, MAX_BYTES, in -> {
            require(in.get() == ENTRY, "not a ledger entry");
            require(in.get() == VERSION, "unsupported ledger entry version");
            var shard = new Shard(readText(in), readText(in));
            require(shard.equals(expectedShard), "wrong stream or shard");
            int slot = in.getInt();
            String parent = switch (in.get()) {
                case 1 -> null;
                case 2 -> readText(in);
                default -> throw new IllegalArgumentException("invalid parent tag");
            };
            Start start = switch (in.get()) {
                case 1 -> TrimHorizon.INSTANCE;
                case 2 -> new ExactSequence(readText(in));
                case 3 -> new CreatedSince(Instant.ofEpochMilli(in.getLong()));
                default -> throw new IllegalArgumentException("invalid start tag");
            };
            var unreadSince = Instant.ofEpochMilli(in.getLong());
            long generation = in.getLong();
            var status = switch (in.get()) {
                case 1 -> Status.PLANNED;
                case 2 -> Status.STARTED;
                case 3 -> Status.FINISHED;
                default -> throw new IllegalArgumentException("invalid ledger status");
            };
            var mark = status == Status.PLANNED ? null
                    : new Mark(in.getInt(), in.getLong(), readCheckpoint(in, expectedShard),
                            switch (in.get()) {
                                case 1 -> null;
                                case 2 -> Instant.ofEpochMilli(in.getLong());
                                default -> throw new IllegalArgumentException("invalid time tag");
                            });
            return new Entry(shard, slot, parent, start, unreadSince, generation, status, mark);
        });
    }
}
