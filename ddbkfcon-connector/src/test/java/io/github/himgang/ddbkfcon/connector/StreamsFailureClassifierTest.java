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

import static io.github.himgang.ddbkfcon.connector.StreamsFailureClassifier.Operation.*;
import static io.github.himgang.ddbkfcon.connector.StreamsFailureClassifier.Signal.*;
import static org.testng.Assert.*;

import java.util.function.BiFunction;
import org.testng.annotations.Test;
import software.amazon.awssdk.awscore.exception.AwsErrorDetails;
import software.amazon.awssdk.services.dynamodb.model.*;

public class StreamsFailureClassifierTest {
    private record Case(String code, BiFunction<Integer, AwsErrorDetails, DynamoDbException> build,
                        StreamsFailureClassifier.Signal records, StreamsFailureClassifier.Signal iterator) { }

    private static final Case[] CASES = {
        new Case("ExpiredIteratorException", (s, d) -> ExpiredIteratorException.builder().statusCode(s).awsErrorDetails(d).build(), EXPIRED_ITERATOR, UNKNOWN),
        new Case("TrimmedDataAccessException", (s, d) -> TrimmedDataAccessException.builder().statusCode(s).awsErrorDetails(d).build(), TRIMMED_DATA, TRIMMED_DATA),
        new Case("ResourceNotFoundException", (s, d) -> ResourceNotFoundException.builder().statusCode(s).awsErrorDetails(d).build(), RESOURCE_NOT_FOUND, RESOURCE_NOT_FOUND),
        new Case("ThrottlingException", (s, d) -> ThrottlingException.builder().statusCode(s).awsErrorDetails(d).build(), THROTTLED, THROTTLED),
        new Case("LimitExceededException", (s, d) -> LimitExceededException.builder().statusCode(s).awsErrorDetails(d).build(), LIMIT_EXCEEDED, UNKNOWN)
    };

    @Test
    public void subtypeOperationStatusAndMetadataMatrix() {
        for (var c : CASES) {
            for (var op : StreamsFailureClassifier.Operation.values()) {
                for (int status : new int[] {0, 200, 400, 429, 500}) {
                    var expected = status == 400 ? (op == GET_RECORDS ? c.records : c.iterator) : UNKNOWN;
                    for (var details : new AwsErrorDetails[] {null, AwsErrorDetails.builder().build(),
                            AwsErrorDetails.builder().errorCode(c.code).build()}) {
                        assertEquals(StreamsFailureClassifier.classify(op, c.build.apply(status, details)), expected,
                                c.code + " " + op + " " + status);
                    }
                    for (String code : new String[] {"OtherException", "", c.code.toLowerCase(java.util.Locale.ROOT),
                            c.code.equals("ExpiredIteratorException") ? "ThrottlingException" : "ExpiredIteratorException"}) {
                        assertEquals(StreamsFailureClassifier.classify(op, c.build.apply(status,
                                AwsErrorDetails.builder().errorCode(code).build())), UNKNOWN,
                                c.code + " conflicting " + code + " " + op + " " + status);
                    }
                }
            }
        }
    }

    @Test
    public void unsetStatusIsZeroAndUnknown() {
        for (var failure : new DynamoDbException[] {ExpiredIteratorException.builder().build(),
                TrimmedDataAccessException.builder().build(), ResourceNotFoundException.builder().build(),
                ThrottlingException.builder().build(), LimitExceededException.builder().build()}) {
            assertEquals(failure.statusCode(), 0);
            for (var op : StreamsFailureClassifier.Operation.values()) {
                assertEquals(StreamsFailureClassifier.classify(op, failure), UNKNOWN);
            }
        }
    }

    @Test
    public void genericAndUnrecognizedTypesFailClosed() {
        for (var c : CASES) {
            for (var op : StreamsFailureClassifier.Operation.values()) {
                var generic = (DynamoDbException) DynamoDbException.builder().statusCode(400)
                        .awsErrorDetails(AwsErrorDetails.builder().errorCode(c.code).build()).build();
                assertEquals(StreamsFailureClassifier.classify(op, generic), UNKNOWN);
            }
        }
        assertEquals(StreamsFailureClassifier.classify(GET_RECORDS,
                ProvisionedThroughputExceededException.builder().statusCode(400).build()), UNKNOWN);
        assertThrows(NullPointerException.class, () -> StreamsFailureClassifier.classify(null,
                ExpiredIteratorException.builder().statusCode(400).build()));
        assertThrows(NullPointerException.class, () -> StreamsFailureClassifier.classify(GET_RECORDS, null));
    }
}
