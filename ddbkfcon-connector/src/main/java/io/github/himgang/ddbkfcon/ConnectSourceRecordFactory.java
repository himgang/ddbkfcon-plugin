/*
 * Copyright 2026 The ddbkfcon contributors
 * Licensed under the Apache License, Version 2.0.
 * You may obtain a copy at https://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.himgang.ddbkfcon;

import io.github.himgang.ddbkfcon.connector.SourcePositionCodec;
import org.apache.kafka.connect.source.SourceRecord;
import software.amazon.awssdk.services.dynamodb.model.Record;

/** Pure provisional record assembly; does not poll, emit, or checkpoint. */
public final class ConnectSourceRecordFactory {
    /** The caller must associate the exact stream ARN and shard with this SDK record. */
    public SourceRecord create(String topic, String streamArn, String shardId, Record record) {
        validateTopic(topic);
        var partition = new SourcePositionCodec.Partition(streamArn, shardId);
        var event = new StreamEventConverter().convert(record);
        var offset = new SourcePositionCodec.Offset(event.sequenceNumber());
        var formatted = new DebeziumStyleFormatter().format(event, partition.streamArn());
        return new SourceRecord(SourcePositionCodec.encodePartition(partition),
                SourcePositionCodec.encodeOffset(offset), topic, null,
                null, formatted.key(), null, formatted.value(), null);
    }

    private static void validateTopic(String topic) {
        if (topic == null || topic.isEmpty() || topic.length() > 249 || topic.equals(".")
                || topic.equals("..") || !topic.matches("[a-zA-Z0-9._-]+")) {
            throw new IllegalArgumentException("Invalid Kafka topic name");
        }
    }
}
