/*
 * Copyright 2026 Aiven Oy and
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
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.connect.sink.SinkRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

public class MergeBatchesTest {

  private static final TableId DESTINATION_TABLE = TableId.of("ds1", "t");
  private static final String INTERMEDIATE_TABLE_SUFFIX = "_tmp_6_uuid_epoch";
  private static final TopicPartition PARTITION = new TopicPartition("test", 0);
  private static final TopicPartition OTHER_PARTITION = new TopicPartition("test", 1);

  private MergeBatches mergeBatches;
  private TableId intermediateTable;

  @BeforeEach
  public void setUp() {
    mergeBatches = new MergeBatches(INTERMEDIATE_TABLE_SUFFIX);
    intermediateTable = mergeBatches.intermediateTableFor(DESTINATION_TABLE);
  }

  @Test
  public void testSuccessfulFlushPublishesOffset() {
    flush(PARTITION, 5L);

    assertThat(mergeBatches.latestOffsets()).containsEntry(PARTITION, new OffsetAndMetadata(6L));
  }

  @Test
  public void testUnregisterPartitionsDropsRecordedOffset() {
    flush(PARTITION, 5L);

    mergeBatches.unregisterPartitions(List.of(PARTITION));

    assertThat(mergeBatches.latestOffsets()).doesNotContainKey(PARTITION);
  }

  @Test
  public void testRegisterPartitionsDropsRecordedOffset() {
    flush(PARTITION, 5L);

    mergeBatches.registerPartitions(List.of(PARTITION));

    assertThat(mergeBatches.latestOffsets()).doesNotContainKey(PARTITION);
  }

  @Test
  public void testRevokingOnePartitionKeepsTheOffsetsOfTheOthers() {
    flush(PARTITION, 5L);
    flush(OTHER_PARTITION, 7L);

    mergeBatches.unregisterPartitions(List.of(PARTITION));

    assertThat(mergeBatches.latestOffsets())
        .doesNotContainKey(PARTITION)
        .containsEntry(OTHER_PARTITION, new OffsetAndMetadata(8L));
  }

  @Test
  public void testFlushStartedBeforeRevokeDoesNotPublishTheOffset() {
    write(PARTITION, 5L);

    // The partition is revoked while the merge flush for batch 0 is still running, so the flush
    // finishes after the revoke.
    mergeBatches.unregisterPartitions(List.of(PARTITION));
    mergeBatches.recordSuccessfulFlush(intermediateTable, 0);

    assertThat(mergeBatches.latestOffsets()).doesNotContainKey(PARTITION);
  }

  @Test
  public void testFlushAfterReassignmentPublishesTheNewOffset() {
    flush(PARTITION, 5L);
    mergeBatches.unregisterPartitions(List.of(PARTITION));
    mergeBatches.registerPartitions(List.of(PARTITION));

    flush(PARTITION, 9L);

    assertThat(mergeBatches.latestOffsets()).containsEntry(PARTITION, new OffsetAndMetadata(10L));
  }

  private void flush(TopicPartition partition, long offset) {
    write(partition, offset);
    int batchNumber = mergeBatches.incrementBatch(intermediateTable);
    mergeBatches.recordSuccessfulFlush(intermediateTable, batchNumber);
  }

  private void write(TopicPartition partition, long offset) {
    Map<String, Object> row = new HashMap<>();
    SinkRecord record =
        new SinkRecord(partition.topic(), partition.partition(), null, null, null, null, offset);
    mergeBatches.addToBatch(record, intermediateTable, row);
    mergeBatches.onRowWrites(intermediateTable, List.of(InsertAllRequest.RowToInsert.of(row)));
  }
}
