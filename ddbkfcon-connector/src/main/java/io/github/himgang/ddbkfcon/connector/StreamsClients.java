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

import java.io.IOException;
import java.net.URI;
import java.time.Duration;
import software.amazon.awssdk.auth.credentials.AwsCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.http.apache5.Apache5HttpClient;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.dynamodb.streams.DynamoDbStreamsClient;

/** Builds the AWS client. The region comes from the stream ARN, and credentials from the SDK's default
 * chain, so neither needs a connector setting. */
public final class StreamsClients {
    /** One attempt, including reading a page of up to 1 MB. */
    static final Duration ATTEMPT_TIMEOUT = Duration.ofSeconds(10);
    /** Far below the validity of the retention evidence that admits a read. */
    static final Duration CALL_TIMEOUT = Duration.ofSeconds(30);

    private StreamsClients() { }

    public static DynamoDbStreamsClient create(String streamArn) {
        return create(streamArn, null, DefaultCredentialsProvider.builder().build(), ATTEMPT_TIMEOUT, CALL_TIMEOUT);
    }

    static DynamoDbStreamsClient create(String streamArn, URI endpoint, AwsCredentialsProvider credentials,
                                        Duration attemptTimeout, Duration callTimeout) {
        // Named explicitly: a plugin class loader may see several HTTP clients, or another plugin's.
        var builder = DynamoDbStreamsClient.builder().region(Region.of(region(streamArn)))
                .credentialsProvider(new Renewing(credentials))
                .httpClientBuilder(Apache5HttpClient.builder().connectionTimeout(Duration.ofSeconds(5)))
                .overrideConfiguration(config -> config.apiCallAttemptTimeout(attemptTimeout)
                        .apiCallTimeout(callTimeout).retryStrategy(retry -> retry.maxAttempts(3)));
        return (endpoint == null ? builder : builder.endpointOverride(endpoint)).build();
    }

    /** Temporary credentials are renewed over the network, and providers report a failure in their own ways. Once
     * they have worked, a failure is most likely an outage, so it is reported as one and the read is repeated. */
    private static final class Renewing implements AwsCredentialsProvider {
        private final AwsCredentialsProvider credentials;
        private volatile boolean worked;

        private Renewing(AwsCredentialsProvider credentials) {
            this.credentials = credentials;
        }

        @Override public AwsCredentials resolveCredentials() {
            try {
                var resolved = credentials.resolveCredentials();
                worked = true;
                return resolved;
            } catch (RuntimeException failure) {
                throw worked ? SdkClientException.create("Could not renew the AWS credentials", new IOException(failure))
                        : SdkClientException.create("Could not load AWS credentials", failure);
            }
        }
    }

    /** Throws unless this is a DynamoDB stream ARN: arn:partition:dynamodb:region:account:table/name/stream/label. */
    static String region(String streamArn) {
        var parts = streamArn == null ? new String[0] : streamArn.split(":", 6);
        if (parts.length != 6 || !parts[0].equals("arn") || !parts[1].startsWith("aws") || !parts[2].equals("dynamodb")
                || !parts[3].matches("[a-z0-9-]+") || !parts[4].matches("[0-9]{12}")
                || !parts[5].matches("table/[^/\\s]+/stream/[^/\\s]+")) {
            throw new IllegalArgumentException("not a DynamoDB stream ARN");
        }
        return parts[3];
    }
}
