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

import org.testng.annotations.Test;
import software.amazon.awssdk.services.dynamodb.model.ShardIteratorType;
import static org.testng.Assert.*;

public class ShardIteratorRequestFactoryTest {
    private static final String ARN = "arn:aws:dynamodb:us-west-2:111122223333:table/Forum/stream/2015-05-20T20:51:10.252";
    private static final String SHARD = "00000001414576573621-f55eea83";
    private static final String SEQ = "opaque-sequence-123456789";
    private static final SourcePositionCodec.Partition PARTITION = new SourcePositionCodec.Partition(ARN, SHARD);

    @Test public void recoveryPreservesExactValues() {
        var request = ShardIteratorRequestFactory.resumeAfter(PARTITION, new SourcePositionCodec.Offset(SEQ));
        assertEquals(request.streamArn(), ARN);
        assertEquals(request.shardId(), SHARD);
        assertEquals(request.sequenceNumber(), SEQ);
        assertEquals(request.shardIteratorType(), ShardIteratorType.AFTER_SEQUENCE_NUMBER);
        assertNull(request.timestamp());
    }

    @Test public void trimIsExplicitAndHasNoSequence() {
        var request = ShardIteratorRequestFactory.startAtTrimHorizon(PARTITION);
        assertEquals(request.streamArn(), ARN);
        assertEquals(request.shardId(), SHARD);
        assertEquals(request.shardIteratorType(), ShardIteratorType.TRIM_HORIZON);
        assertNull(request.sequenceNumber());
        assertNull(request.timestamp());
    }

    @Test public void unicodeCodePointBoundariesAndPreservation() {
        String supplementary = "\uD83D\uDE80";
        for (int[] limits : new int[][] {{37, 1024}, {28, 65}, {21, 40}}) {
            for (int length : new int[] {limits[0] - 1, limits[0], limits[1], limits[1] + 1}) {
                for (String unit : new String[] {"x", supplementary}) {
                    String value = unit.repeat(length);
                    boolean accepted = length >= limits[0] && length <= limits[1];
                    int field = limits[0];
                    if (accepted) {
                        var request = requestWith(field, value);
                        assertEquals(field == 37 ? request.streamArn() : field == 28 ? request.shardId() : request.sequenceNumber(), value);
                    } else {
                        expectThrows(IllegalArgumentException.class, () -> requestWith(field, value));
                    }
                }
            }
        }
        String mixed = " e\u0301/\uD83D\uDE80-" + "x".repeat(30) + " ";
        assertEquals(requestWith(21, mixed).sequenceNumber(), mixed);
    }

    private static software.amazon.awssdk.services.dynamodb.model.GetShardIteratorRequest requestWith(int field, String value) {
        return ShardIteratorRequestFactory.resumeAfter(
                new SourcePositionCodec.Partition(field == 37 ? value : ARN, field == 28 ? value : SHARD),
                new SourcePositionCodec.Offset(field == 21 ? value : SEQ));
    }

    @Test public void malformedUtf16RejectedWithoutChangingOffsetCodec() {
        for (String malformed : new String[] {"\uD800", "\uDC00", "\uD800x", "\uDC00\uD800", "\uD800\uD800", "\uDC00\uDC00"}) {
            String value = "x".repeat(30) + malformed + "y";
            SourcePositionCodec.Offset offset = new SourcePositionCodec.Offset(value);
            assertEquals(SourcePositionCodec.decodeOffset(SourcePositionCodec.encodeOffset(offset)), offset);
            expectThrows(IllegalArgumentException.class, () -> requestWith(21, value));
            expectThrows(IllegalArgumentException.class, () -> requestWith(37, value + "x".repeat(10)));
            expectThrows(IllegalArgumentException.class, () -> requestWith(28, value));
        }
    }

    @Test public void rejectsMissingAndInvalidInputs() {
        expectThrows(IllegalArgumentException.class, () -> ShardIteratorRequestFactory.resumeAfter(PARTITION, null));
        expectThrows(IllegalArgumentException.class, () -> ShardIteratorRequestFactory.resumeAfter(null, new SourcePositionCodec.Offset(SEQ)));
        expectThrows(IllegalArgumentException.class, () -> ShardIteratorRequestFactory.startAtTrimHorizon(null));
        expectThrows(IllegalArgumentException.class, () -> new SourcePositionCodec.Partition(null, SHARD));
        expectThrows(IllegalArgumentException.class, () -> new SourcePositionCodec.Partition(ARN, "  "));
        expectThrows(IllegalArgumentException.class, () -> new SourcePositionCodec.Offset(null));
        expectThrows(IllegalArgumentException.class, () -> new SourcePositionCodec.Offset(" "));
        expectThrows(IllegalArgumentException.class, () -> ShardIteratorRequestFactory.startAtTrimHorizon(new SourcePositionCodec.Partition("x", SHARD)));
        expectThrows(IllegalArgumentException.class, () -> ShardIteratorRequestFactory.startAtTrimHorizon(new SourcePositionCodec.Partition(ARN, "x")));
        expectThrows(IllegalArgumentException.class, () -> ShardIteratorRequestFactory.resumeAfter(PARTITION, new SourcePositionCodec.Offset("short")));
        expectThrows(IllegalArgumentException.class, () -> ShardIteratorRequestFactory.resumeAfter(PARTITION, new SourcePositionCodec.Offset("x".repeat(41))));
        expectThrows(IllegalArgumentException.class, () -> ShardIteratorRequestFactory.startAtTrimHorizon(new SourcePositionCodec.Partition("x".repeat(1025), SHARD)));
        expectThrows(IllegalArgumentException.class, () -> ShardIteratorRequestFactory.startAtTrimHorizon(new SourcePositionCodec.Partition(ARN, "x".repeat(66))));
    }
}
