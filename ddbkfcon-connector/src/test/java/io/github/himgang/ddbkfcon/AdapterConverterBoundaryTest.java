/*
 * Copyright 2026 The ddbkfcon contributors
 * Licensed under the Apache License, Version 2.0.
 * You may obtain a copy at https://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.himgang.ddbkfcon;

import static org.testng.Assert.*;

import java.time.Instant;
import java.util.Map;
import java.util.Optional;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;
import com.amazonaws.services.dynamodbv2.streamsadapter.adapter.DynamoDBStreamsClientRecord;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.Identity;
import software.amazon.awssdk.services.dynamodb.model.Record;
import software.amazon.awssdk.services.dynamodb.model.StreamRecord;

/** Exercises the adapter's raw-record API, not a connector or a live stream. */
public class AdapterConverterBoundaryTest {
    @DataProvider public Object[][] operations() {
        return new Object[][] {{"INSERT"}, {"MODIFY"}, {"REMOVE"}};
    }

    @Test(dataProvider = "operations") public void originalRecordReachesConverter(String operation) {
        var timestamp = Instant.parse("2026-01-02T03:04:05Z");
        var oldImage = Map.of("value", AttributeValue.fromN("1.00"));
        var newImage = Map.of("value", AttributeValue.fromN("2.00"));
        var stream = StreamRecord.builder().keys(Map.of("pk", AttributeValue.fromS("key")))
                .sequenceNumber("123456789").approximateCreationDateTime(timestamp)
                .sizeBytes(42L).streamViewType("NEW_AND_OLD_IMAGES");
        if (!operation.equals("INSERT")) stream.oldImage(oldImage);
        if (!operation.equals("REMOVE")) stream.newImage(newImage);
        var original = Record.builder().eventID("event-1").eventName(operation)
                .eventVersion("1.1").eventSource("aws:dynamodb").awsRegion("us-east-1")
                .userIdentity(Identity.builder().principalId("principal").type("Service").build())
                .dynamodb(stream.build()).build();

        var adapted = DynamoDBStreamsClientRecord.fromRecord(original);
        assertSame(adapted.getRecord(), original);
        assertEquals(adapted.sequenceNumber(), "123456789");
        assertEquals(adapted.approximateArrivalTimestamp(), timestamp);
        var event = new StreamEventConverter().convert(adapted.getRecord());
        assertEquals(event.eventId(), "event-1");
        assertEquals(event.eventType(), operation);
        assertEquals(event.keys(), Map.of("pk", new StreamEventConverter.Value("S", "key")));
        assertEquals(event.oldImage(), operation.equals("INSERT") ? Optional.empty() :
                Optional.of(Map.of("value", new StreamEventConverter.Value("N", "1.00"))));
        assertEquals(event.newImage(), operation.equals("REMOVE") ? Optional.empty() :
                Optional.of(Map.of("value", new StreamEventConverter.Value("N", "2.00"))));
        assertEquals(event.eventVersion(), "1.1");
        assertEquals(event.eventSource(), "aws:dynamodb");
        assertEquals(event.region(), "us-east-1");
        assertTrue(event.identityPresent());
        assertEquals(event.identityPrincipalId(), "principal");
        assertEquals(event.identityType(), "Service");
        assertEquals(event.creationTime(), timestamp);
        assertEquals(event.sequenceNumber(), "123456789");
        assertEquals(event.sizeBytes(), Long.valueOf(42));
        assertEquals(event.streamViewType(), "NEW_AND_OLD_IMAGES");
    }

    @Test public void emptyImageAndAbsentIdentityRemainDistinct() {
        var original = Record.builder().eventID("empty").eventName("INSERT")
                .dynamodb(StreamRecord.builder().keys(Map.of("pk", AttributeValue.fromS("key")))
                        .sequenceNumber("9").newImage(Map.of()).build()).build();
        var event = new StreamEventConverter().convert(DynamoDBStreamsClientRecord.fromRecord(original).getRecord());
        assertEquals(event.newImage(), Optional.of(Map.of()));
        assertEquals(event.oldImage(), Optional.empty());
        assertFalse(event.identityPresent());
        assertNull(event.identityPrincipalId());
        assertNull(event.identityType());
    }
}
