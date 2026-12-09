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
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 *
 * SPDX-License-Identifier: Apache-2.0
 */

package com.wepay.kafka.connect.bigquery;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.google.cloud.bigquery.BigQuery;
import com.google.cloud.bigquery.InsertAllResponse;
import com.google.cloud.bigquery.Table;
import com.google.cloud.bigquery.TableId;
import com.google.cloud.storage.Storage;
import com.wepay.kafka.connect.bigquery.config.BigQuerySinkConfig;
import com.wepay.kafka.connect.bigquery.config.BigQuerySinkTaskConfig;
import com.wepay.kafka.connect.bigquery.strategy.CommitStrategy;
import com.wepay.kafka.connect.bigquery.strategy.HighestUnblockedCommitStrategy;
import com.wepay.kafka.connect.bigquery.strategy.NoCommitStrategy;
import com.wepay.kafka.connect.bigquery.utils.MockTime;
import java.lang.reflect.Field;
import java.util.Collections;
import java.util.Map;
import java.util.function.Function;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.record.TimestampType;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.sink.SinkRecord;
import org.apache.kafka.connect.sink.SinkTaskContext;
import org.junit.jupiter.api.Test;

/**
 * When offset commits are managed by {@code MergeBatches} (legacy non-CDC upsert/delete) or by the
 * Storage Write API batch handler, {@link BigQuerySinkTask#preCommit} never consults the commit
 * strategy, so a {@link HighestUnblockedCommitStrategy} there only accumulates entries that can
 * never drain. The task must install a {@link NoCommitStrategy} on those paths instead (see issue
 * #304).
 */
public class CommitStrategySelectionTest {

  private static final String TOPIC = "test_topic";

  /** The commit strategy factory that the public no-arg (production) constructor installs. */
  @SuppressWarnings("unchecked")
  private static Function<BigQuerySinkTaskConfig, CommitStrategy> productionFactory()
      throws Exception {
    Field f = BigQuerySinkTask.class.getDeclaredField("commitStrategyFactory");
    f.setAccessible(true);
    return (Function<BigQuerySinkTaskConfig, CommitStrategy>) f.get(new BigQuerySinkTask());
  }

  private static Map<String, String> baseProps() {
    Map<String, String> p = new SinkTaskPropertiesFactory().getProperties();
    p.put(BigQuerySinkConfig.TOPICS_CONFIG, TOPIC);
    p.put(BigQuerySinkConfig.DEFAULT_DATASET_CONFIG, "scratch");
    p.remove("useStorageWriteApi");
    return p;
  }

  private static CommitStrategy selectedStrategy(Map<String, String> props) throws Exception {
    return productionFactory().apply(new BigQuerySinkTaskConfig(props));
  }

  @Test
  void legacyNonCdcUpsertUsesNoCommitStrategy() throws Exception {
    Map<String, String> p = baseProps();
    p.put("upsertEnabled", "true");
    p.put("kafkaKeyFieldName", "kk");
    p.put("mergeIntervalMs", "60000");
    assertThat(selectedStrategy(p)).isInstanceOf(NoCommitStrategy.class);
  }

  @Test
  void legacyNonCdcDeleteUsesNoCommitStrategy() throws Exception {
    Map<String, String> p = baseProps();
    p.put("deleteEnabled", "true");
    p.put("kafkaKeyFieldName", "kk");
    p.put("mergeIntervalMs", "60000");
    assertThat(selectedStrategy(p)).isInstanceOf(NoCommitStrategy.class);
  }

  @Test
  void nonCdcStorageApiBatchModeUsesNoCommitStrategy() throws Exception {
    Map<String, String> p = baseProps();
    p.put("useStorageWriteApi", "true");
    p.put("enableBatchMode", "true");
    assertThat(selectedStrategy(p)).isInstanceOf(NoCommitStrategy.class);
  }

  @Test
  void defaultInsertAllKeepsHighestUnblockedCommitStrategy() throws Exception {
    assertThat(selectedStrategy(baseProps())).isInstanceOf(HighestUnblockedCommitStrategy.class);
  }

  @Test
  void storageApiDefaultStreamKeepsHighestUnblockedCommitStrategy() throws Exception {
    Map<String, String> p = baseProps();
    p.put("useStorageWriteApi", "true");
    assertThat(selectedStrategy(p)).isInstanceOf(HighestUnblockedCommitStrategy.class);
  }

  @Test
  void cdcKeepsHighestUnblockedCommitStrategy() throws Exception {
    Map<String, String> p = baseProps();
    p.put("isCdcEnabled", "true");
    assertThat(selectedStrategy(p)).isInstanceOf(HighestUnblockedCommitStrategy.class);
  }

  @Test
  void cdcWithUpsertKeepsHighestUnblockedCommitStrategy() throws Exception {
    Map<String, String> p = baseProps();
    p.put("isCdcEnabled", "true");
    p.put("upsertEnabled", "true");
    assertThat(selectedStrategy(p)).isInstanceOf(HighestUnblockedCommitStrategy.class);
  }

  @Test
  void cdcWithBatchModeKeepsHighestUnblockedCommitStrategy() throws Exception {
    Map<String, String> p = baseProps();
    p.put("isCdcEnabled", "true");
    p.put("enableBatchMode", "true");
    assertThat(selectedStrategy(p)).isInstanceOf(HighestUnblockedCommitStrategy.class);
  }

  private static CommitStrategy installedStrategy(BigQuerySinkTask task) throws Exception {
    Field f = BigQuerySinkTask.class.getDeclaredField("commitStrategy");
    f.setAccessible(true);
    return (CommitStrategy) f.get(task);
  }

  /** A legacy upsert/delete task must not accumulate commit-strategy entries as records flow. */
  @Test
  void legacyUpsertTaskDoesNotAccumulateCommitEntries() throws Exception {
    BigQuery bigQuery = mock(BigQuery.class);
    Table table = mock(Table.class);
    when(bigQuery.getTable(any(TableId.class))).thenReturn(table);
    InsertAllResponse resp = mock(InsertAllResponse.class);
    when(resp.hasErrors()).thenReturn(false);
    when(bigQuery.insertAll(any())).thenReturn(resp);

    BigQuerySinkTask task =
        new BigQuerySinkTask(
            bigQuery,
            mock(Storage.class),
            mock(SchemaManager.class),
            null,
            null,
            new MockTime(),
            productionFactory());
    task.initialize(mock(SinkTaskContext.class));

    Map<String, String> p = baseProps();
    p.put("upsertEnabled", "true");
    p.put("kafkaKeyFieldName", "kk");
    p.put("mergeIntervalMs", "60000");
    task.start(p);

    assertThat(installedStrategy(task)).isInstanceOf(NoCommitStrategy.class);

    TopicPartition tp = new TopicPartition(TOPIC, 0);
    task.open(Collections.singleton(tp));

    Schema keySchema = SchemaBuilder.struct().field("id", Schema.STRING_SCHEMA).build();
    Struct key = new Struct(keySchema).put("id", "k0");
    Schema valueSchema = SchemaBuilder.struct().field("f", Schema.STRING_SCHEMA).build();
    Struct value = new Struct(valueSchema).put("f", "v0");
    task.put(
        Collections.singletonList(
            new SinkRecord(
                TOPIC, 0, keySchema, key, valueSchema, value, 0, 0L, TimestampType.CREATE_TIME)));

    task.stop();
  }
}
