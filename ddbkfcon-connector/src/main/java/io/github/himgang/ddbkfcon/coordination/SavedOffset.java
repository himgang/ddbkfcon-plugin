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

import static io.github.himgang.ddbkfcon.coordination.CheckpointWireCodec.require;

import io.github.himgang.ddbkfcon.coordination.CheckpointReconciler.Checkpoint;
import io.github.himgang.ddbkfcon.coordination.CheckpointReconciler.Shard;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Map;

/** The Connect offset used for at-least-once delivery. Everything in the shard up to the checkpoint was delivered,
 * and no change after it was created before {@code unreadSince}. Recovery uses nothing else, so the time must be
 * saved with the position. Exactly-once offsets have no time and are rejected here, and the reverse. */
public record SavedOffset(Checkpoint checkpoint, Instant unreadSince) {
    private static final String CHECKPOINT = "checkpoint";
    private static final String UNREAD_SINCE = "unread.since";

    public SavedOffset {
        require(checkpoint != null && unreadSince != null, "incomplete saved offset");
        unreadSince = unreadSince.truncatedTo(ChronoUnit.MILLIS);
    }

    static Map<String, String> encode(CheckpointWireCodec.Checkpoint checkpoint, Instant unreadSince) {
        return Map.of(CHECKPOINT, CheckpointRecoveryAdapter.connectOffset(checkpoint).get(CHECKPOINT),
                UNREAD_SINCE, Long.toString(unreadSince.toEpochMilli()));
    }

    /** Null if nothing is saved. Throws if what is saved cannot be understood, which is never a fresh start. */
    public static SavedOffset decode(Map<String, ?> offset, Shard shard) {
        if (offset == null) return null;
        require(offset.size() == 2 && offset.get(CHECKPOINT) instanceof String && offset.get(UNREAD_SINCE) instanceof String,
                "saved offset is not an at-least-once offset");
        var wire = CheckpointRecoveryAdapter.checkpoint(
                CheckpointRecoveryAdapter.offsetRead(Map.of(CHECKPOINT, offset.get(CHECKPOINT))),
                new CheckpointWireCodec.Shard(shard.streamIncarnation(), shard.shardId()));
        require(wire != null, "saved offset is damaged or belongs to another shard");
        return new SavedOffset(CheckpointRecoveryAdapter.toModel(wire, shard),
                Instant.ofEpochMilli(Long.parseLong((String) offset.get(UNREAD_SINCE))));
    }
}
