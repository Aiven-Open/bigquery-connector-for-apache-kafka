/*
 * Copyright 2024 Copyright 2022 Aiven Oy and
 * bigquery-connector-for-apache-kafka project contributors
 *
 * This software contains code derived from the Confluent BigQuery
 * Kafka Connector, Copyright Confluent, Inc, which in turn
 * contains code derived from the WePay BigQuery Kafka Connector,
 * Copyright WePay, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package com.wepay.kafka.connect.bigquery.write.batch;

import static org.assertj.core.api.Assertions.assertThat;

import com.google.cloud.bigquery.InsertAllRequest;
import com.google.cloud.bigquery.TableId;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.record.TimestampType;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.sink.SinkRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

public class MergeBatchesTest {

  private static final TableId DESTINATION_TABLE = TableId.of("ds1", "routed_table");
  private static final String ORIGINAL_TOPIC = "original.topic";
  private static final String ROUTED_TOPIC = "routed.topic";
  private static final int ORIGINAL_PARTITION = 2;
  private static final int ROUTED_PARTITION = 7;
  private static final long ORIGINAL_OFFSET = 41L;
  private static final long ROUTED_OFFSET = 99L;

  private MergeBatches mergeBatches;
  private TableId intermediateTable;

  @BeforeEach
  public void setUp() {
    MergeBatches.setStreamingBufferAvailabilityWait(0);
    mergeBatches = new MergeBatches("_tmp_test");
    intermediateTable = mergeBatches.intermediateTableFor(DESTINATION_TABLE);
  }

  @AfterEach
  public void tearDown() {
    MergeBatches.resetStreamingBufferAvailabilityWait();
  }

  @Test
  public void latestOffsetsUseOriginalTopicPartitionAndOffsetAfterSmtRename() {
    SinkRecord routedRecord = routedRecord(ORIGINAL_OFFSET);

    flushRecord(routedRecord);

    Map<TopicPartition, OffsetAndMetadata> offsets = mergeBatches.latestOffsets();
    TopicPartition originalTopicPartition = new TopicPartition(ORIGINAL_TOPIC, ORIGINAL_PARTITION);

    assertThat(offsets).containsOnlyKeys(originalTopicPartition);
    assertThat(offsets.get(originalTopicPartition).offset()).isEqualTo(ORIGINAL_OFFSET + 1);
    assertThat(offsets).doesNotContainKey(new TopicPartition(ROUTED_TOPIC, ROUTED_PARTITION));
  }

  @Test
  public void latestOffsetsKeepHighestOriginalOffsetPerPartition() {
    flushRecord(routedRecord(10L));
    flushRecord(routedRecord(25L));

    Map<TopicPartition, OffsetAndMetadata> offsets = mergeBatches.latestOffsets();
    TopicPartition originalTopicPartition = new TopicPartition(ORIGINAL_TOPIC, ORIGINAL_PARTITION);

    assertThat(offsets).containsOnlyKeys(originalTopicPartition);
    assertThat(offsets.get(originalTopicPartition).offset()).isEqualTo(26L);
  }

  @Test
  public void latestOffsetsMatchTopicWhenNoSmtRewriteOccurred() {
    SinkRecord record =
        new SinkRecord(ORIGINAL_TOPIC, ORIGINAL_PARTITION, null, null, null, null, 5L);

    flushRecord(record);

    Map<TopicPartition, OffsetAndMetadata> offsets = mergeBatches.latestOffsets();
    TopicPartition topicPartition = new TopicPartition(ORIGINAL_TOPIC, ORIGINAL_PARTITION);

    assertThat(offsets).containsOnlyKeys(topicPartition);
    assertThat(offsets.get(topicPartition).offset()).isEqualTo(6L);
  }

  private SinkRecord routedRecord(long originalOffset) {
    return new SinkRecord(
        ROUTED_TOPIC,
        ROUTED_PARTITION,
        Schema.STRING_SCHEMA,
        "key",
        Schema.STRING_SCHEMA,
        "value",
        ROUTED_OFFSET,
        null,
        TimestampType.NO_TIMESTAMP_TYPE,
        Collections.emptyList(),
        ORIGINAL_TOPIC,
        ORIGINAL_PARTITION,
        originalOffset);
  }

  private void flushRecord(SinkRecord record) {
    Map<String, Object> convertedRecord = new HashMap<>();
    mergeBatches.addToBatch(record, intermediateTable, convertedRecord);
    mergeBatches.onRowWrites(
        intermediateTable, List.of(InsertAllRequest.RowToInsert.of(convertedRecord)));

    int batchNumber = mergeBatches.incrementBatch(intermediateTable);
    assertThat(mergeBatches.prepareToFlush(intermediateTable, batchNumber)).isTrue();
    mergeBatches.recordSuccessfulFlush(intermediateTable, batchNumber);
  }
}
