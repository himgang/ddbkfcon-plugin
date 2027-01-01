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

import java.util.Objects;
import software.amazon.awssdk.services.dynamodb.model.DynamoDbException;
import software.amazon.awssdk.services.dynamodb.model.ExpiredIteratorException;
import software.amazon.awssdk.services.dynamodb.model.LimitExceededException;
import software.amazon.awssdk.services.dynamodb.model.ResourceNotFoundException;
import software.amazon.awssdk.services.dynamodb.model.ThrottlingException;
import software.amazon.awssdk.services.dynamodb.model.TrimmedDataAccessException;

/** Pure observations about direct Streams service errors, not a retry policy. */
public final class StreamsFailureClassifier {
    public enum Operation { GET_RECORDS, GET_SHARD_ITERATOR }
    public enum Signal { EXPIRED_ITERATOR, TRIMMED_DATA, RESOURCE_NOT_FOUND, THROTTLED, LIMIT_EXCEEDED, UNKNOWN }

    private StreamsFailureClassifier() { }

    /**
     * Classifies only a directly supplied DynamoDB service exception. Does not unwrap causes,
     * inspect messages, or decide whether a request is safe to repeat. Missing AWS error details
     * or a null error code are accepted; a non-null code must exactly match the subtype.
     * Only documented HTTP 400 signals for the specified operation are recognized.
     * A known signal does not establish identity, durable progress, or retention continuity.
     */
    public static Signal classify(Operation operation, DynamoDbException failure) {
        Objects.requireNonNull(operation, "operation");
        Objects.requireNonNull(failure, "failure");
        int status = failure.statusCode();
        if (status == 400 && matchingErrorCode(failure)) {
            if (operation == Operation.GET_RECORDS && failure instanceof ExpiredIteratorException) return Signal.EXPIRED_ITERATOR;
            if (failure instanceof TrimmedDataAccessException) return Signal.TRIMMED_DATA;
            if (failure instanceof ResourceNotFoundException) return Signal.RESOURCE_NOT_FOUND;
            if (failure instanceof ThrottlingException) return Signal.THROTTLED;
            if (operation == Operation.GET_RECORDS && failure instanceof LimitExceededException) return Signal.LIMIT_EXCEEDED;
        }
        return Signal.UNKNOWN;
    }

    private static boolean matchingErrorCode(DynamoDbException failure) {
        var details = failure.awsErrorDetails();
        String code = details == null ? null : details.errorCode();
        if (code == null) return true;
        if (failure instanceof ExpiredIteratorException) return code.equals("ExpiredIteratorException");
        if (failure instanceof TrimmedDataAccessException) return code.equals("TrimmedDataAccessException");
        if (failure instanceof ResourceNotFoundException) return code.equals("ResourceNotFoundException");
        if (failure instanceof ThrottlingException) return code.equals("ThrottlingException");
        if (failure instanceof LimitExceededException) return code.equals("LimitExceededException");
        return false;
    }
}
