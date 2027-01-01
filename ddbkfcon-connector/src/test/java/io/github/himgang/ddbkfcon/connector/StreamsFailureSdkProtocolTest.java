/*
 * Copyright 2026 The ddbkfcon contributors
 * Licensed under the Apache License, Version 2.0.
 * You may obtain a copy at https://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.himgang.ddbkfcon.connector;

import static io.github.himgang.ddbkfcon.connector.StreamsFailureClassifier.Operation.*;
import static io.github.himgang.ddbkfcon.connector.StreamsFailureClassifier.Signal.*;
import static org.testng.Assert.*;

import com.sun.net.httpserver.HttpServer;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicReference;
import org.testng.annotations.Test;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.http.apache.ApacheHttpClient;
import software.amazon.awssdk.http.apache.ProxyConfiguration;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.dynamodb.model.DynamoDbException;
import software.amazon.awssdk.services.dynamodb.model.ExpiredIteratorException;
import software.amazon.awssdk.services.dynamodb.model.ResourceNotFoundException;
import software.amazon.awssdk.services.dynamodb.model.ShardIteratorType;
import software.amazon.awssdk.services.dynamodb.model.TrimmedDataAccessException;
import software.amazon.awssdk.services.dynamodb.streams.DynamoDbStreamsClient;

/** Synthetic wire responses test SDK decoding, not AWS retention or service behavior. */
public class StreamsFailureSdkProtocolTest {
    private record Reply(int status, String code) { }
    private record Case(StreamsFailureClassifier.Operation operation, int status, String code,
                        Class<? extends DynamoDbException> type, StreamsFailureClassifier.Signal signal) { }

    @Test public void unmarshalledErrorsReachClassifier() throws Exception {
        var cases = List.of(
                new Case(GET_RECORDS, 400, "ExpiredIteratorException", ExpiredIteratorException.class, EXPIRED_ITERATOR),
                new Case(GET_RECORDS, 400, "TrimmedDataAccessException", TrimmedDataAccessException.class, TRIMMED_DATA),
                new Case(GET_SHARD_ITERATOR, 400, "TrimmedDataAccessException", TrimmedDataAccessException.class, TRIMMED_DATA),
                new Case(GET_SHARD_ITERATOR, 400, "ResourceNotFoundException", ResourceNotFoundException.class, RESOURCE_NOT_FOUND),
                new Case(GET_RECORDS, 500, "ExpiredIteratorException", ExpiredIteratorException.class, UNKNOWN),
                new Case(GET_RECORDS, 400, "UnexpectedException", DynamoDbException.class, UNKNOWN));
        HttpServer server = null;
        var response = new AtomicReference<Reply>();
        List<String> requests = new CopyOnWriteArrayList<>();
        try {
            server = HttpServer.create(new InetSocketAddress(InetAddress.getByName("127.0.0.1"), 0), 0);
            server.createContext("/", exchange -> {
                requests.add(exchange.getRequestHeaders().getFirst("X-Amz-Target"));
                exchange.getRequestBody().readAllBytes();
                var reply = response.get();
                byte[] body = ("{\"__type\":\"" + reply.code() + "\",\"message\":\"synthetic failure\"}")
                        .getBytes(StandardCharsets.UTF_8);
                exchange.getResponseHeaders().set("Content-Type", "application/x-amz-json-1.0");
                exchange.sendResponseHeaders(reply.status(), body.length);
                try (var out = exchange.getResponseBody()) { out.write(body); }
            });
            server.start();
            try (var client = DynamoDbStreamsClient.builder().region(Region.US_EAST_1)
                    .credentialsProvider(StaticCredentialsProvider.create(AwsBasicCredentials.create("fake", "fake")))
                    .endpointOverride(URI.create("http://127.0.0.1:" + server.getAddress().getPort()))
                    .httpClientBuilder(ApacheHttpClient.builder()
                            .connectionTimeout(Duration.ofSeconds(2)).socketTimeout(Duration.ofSeconds(2))
                            .connectionAcquisitionTimeout(Duration.ofSeconds(2))
                            .proxyConfiguration(ProxyConfiguration.builder().useSystemPropertyValues(false)
                                    .useEnvironmentVariableValues(false).build()))
                    .overrideConfiguration(c -> c.apiCallAttemptTimeout(Duration.ofSeconds(3))
                            .apiCallTimeout(Duration.ofSeconds(5)).retryStrategy(b -> b.maxAttempts(1)))
                    .build()) {
                for (var test : cases) {
                    response.set(new Reply(test.status(), test.code()));
                    DynamoDbException failure = expectThrows(DynamoDbException.class, () -> {
                        if (test.operation() == GET_RECORDS) client.getRecords(r -> r.shardIterator("synthetic"));
                        else client.getShardIterator(r -> r.streamArn("arn:aws:dynamodb:us-east-1:123456789012:table/t/stream/2026-01-01T00:00:00.000")
                                .shardId("synthetic").shardIteratorType(ShardIteratorType.TRIM_HORIZON));
                    });
                    assertEquals(failure.getClass(), test.type(), test.toString());
                    assertEquals(failure.statusCode(), test.status());
                    assertEquals(failure.awsErrorDetails().errorCode(), test.code());
                    assertEquals(StreamsFailureClassifier.classify(test.operation(), failure), test.signal());
                }
            }
            assertEquals(requests, cases.stream().map(c -> "DynamoDBStreams_20120810." +
                    (c.operation() == GET_RECORDS ? "GetRecords" : "GetShardIterator")).toList(),
                    "One request per case; SDK retries are disabled");
        } finally {
            if (server != null) server.stop(0);
        }
    }
}
