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

import software.amazon.awssdk.services.dynamodb.model.GetShardIteratorRequest;
import software.amazon.awssdk.services.dynamodb.model.ShardIteratorType;

/** Pure request construction only; callers must establish offset durability and identity. */
public final class ShardIteratorRequestFactory {
    private ShardIteratorRequestFactory() { }

    /** Resume only after an offset known to be durable for this exact partition. */
    public static GetShardIteratorRequest resumeAfter(SourcePositionCodec.Partition partition,
                                                       SourcePositionCodec.Offset committedOffset) {
        if (committedOffset == null) throw new IllegalArgumentException("committed offset is required");
        validateLength(committedOffset.sequenceNumber(), 21, 40, "sequence number");
        return base(partition).shardIteratorType(ShardIteratorType.AFTER_SEQUENCE_NUMBER)
                .sequenceNumber(committedOffset.sequenceNumber()).build();
    }

    /** Start inclusively only at an independently admitted exact baseline. */
    static GetShardIteratorRequest startAtExactSequence(SourcePositionCodec.Partition partition, String sequence) {
        var exact = new SourcePositionCodec.Offset(sequence).sequenceNumber();
        validateLength(exact, 21, 40, "sequence number");
        return base(partition).shardIteratorType(ShardIteratorType.AT_SEQUENCE_NUMBER).sequenceNumber(exact).build();
    }

    /** Explicit operator-selected new start, not a fallback for missing or invalid offsets. */
    public static GetShardIteratorRequest startAtTrimHorizon(SourcePositionCodec.Partition partition) {
        return base(partition).shardIteratorType(ShardIteratorType.TRIM_HORIZON).build();
    }

    private static GetShardIteratorRequest.Builder base(SourcePositionCodec.Partition partition) {
        if (partition == null) throw new IllegalArgumentException("partition is required");
        validateLength(partition.streamArn(), 37, 1024, "stream ARN");
        validateLength(partition.shardId(), 28, 65, "shard ID");
        return GetShardIteratorRequest.builder().streamArn(partition.streamArn()).shardId(partition.shardId());
    }

    private static void validateLength(String value, int min, int max, String field) {
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            if (Character.isHighSurrogate(c)) {
                if (i + 1 >= value.length() || !Character.isLowSurrogate(value.charAt(i + 1))) {
                    throw new IllegalArgumentException(field + " contains invalid UTF-16");
                }
                i++;
            } else if (Character.isLowSurrogate(c)) {
                throw new IllegalArgumentException(field + " contains invalid UTF-16");
            }
        }
        int length = value.codePointCount(0, value.length());
        if (length < min || length > max) throw new IllegalArgumentException(field + " length outside API constraints");
    }
}
