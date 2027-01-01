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
package io.github.himgang.ddbkfcon.connector;

import io.github.himgang.ddbkfcon.coordination.CheckpointReconciler.Shard;
import java.time.Duration;
import java.time.Instant;
import java.util.HashSet;
import java.util.Set;
import org.apache.kafka.connect.errors.ConnectException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Stops reading before an unread change can be old enough for DynamoDB to delete it. */
final class UnreadAge {
    private static final Logger LOG = LoggerFactory.getLogger(UnreadAge.class);
    private final Set<Shard> warned = new HashSet<>();

    /** How old the shard's oldest unread change can be. Throws once that is too old. */
    Duration check(Shard shard, Instant since, Instant now) {
        if (since.isAfter(now.plus(LedgerSlot.MAX_CLOCK_LAG))) {
            throw new ConnectException("This worker's clock is behind the stream's: shard " + shard.shardId()
                    + " has changes from " + since + " and the clock says " + now);
        }
        var age = since.isBefore(now) ? Duration.between(since, now) : Duration.ZERO;
        if (age.compareTo(LedgerSlot.STOP) >= 0) {
            throw new ConnectException("Shard " + shard.shardId() + " may have unread changes from " + since
                    + ". DynamoDB can delete them after 24 hours, so continuing could skip changes");
        }
        if (age.compareTo(LedgerSlot.WARN) < 0) {
            warned.remove(shard);
        } else if (warned.add(shard)) {
            LOG.warn("Shard {} may have unread changes from {}; reading stops when they are {} hours old",
                    shard.shardId(), since, LedgerSlot.STOP.toHours());
        }
        return age;
    }
}
