/*
 * Copyright 2026 Aiven Oy and
 * bigquery-connector-for-apache-kafka project contributors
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

package com.wepay.kafka.connect.bigquery.write.row;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.cloud.bigquery.BigQuery;
import com.google.cloud.bigquery.BigQueryError;
import com.google.cloud.bigquery.InsertAllRequest;
import com.google.cloud.bigquery.InsertAllResponse;
import com.google.cloud.bigquery.TableId;
import com.wepay.kafka.connect.bigquery.ErrantRecordHandler;
import com.wepay.kafka.connect.bigquery.SchemaManager;
import com.wepay.kafka.connect.bigquery.SinkPropertiesFactory;
import com.wepay.kafka.connect.bigquery.config.BigQuerySinkConfig;
import com.wepay.kafka.connect.bigquery.exception.BigQueryConnectException;
import com.wepay.kafka.connect.bigquery.utils.MockTime;
import com.wepay.kafka.connect.bigquery.utils.PartitionedTableId;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.SortedMap;
import java.util.TreeMap;
import org.apache.kafka.connect.sink.SinkRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

public class AdaptiveBigQueryWriterTest {
  private static final TableId TABLE = TableId.of("project", "dataset", "table");
  private static final int RETRY_LIMIT = 30;
  private static final BigQueryError NEW_FIELD =
      new BigQueryError("invalid", "new_field", "no such field: new_field.");

  private BigQuery bigQuery;
  private SchemaManager schemaManager;
  private MockTime time;

  @BeforeEach
  public void setUp() {
    bigQuery = mock(BigQuery.class);
    schemaManager = mock(SchemaManager.class);
    time = new MockTime();
  }

  @Test
  public void testRetryThatSucceedsDoesNotWait() {
    // The first insert is refused for the new field; the retry right after the schema update works.
    InsertAllResponse refused = refused(NEW_FIELD);
    InsertAllResponse accepted = accepted();
    when(bigQuery.insertAll(any(InsertAllRequest.class))).thenReturn(refused, accepted);
    long start = time.milliseconds();

    Map<Long, List<BigQueryError>> errors = writer(false).performWriteRequest(tableId(), rows(1));

    assertThat(errors).isEmpty();
    verify(bigQuery, times(2)).insertAll(any(InsertAllRequest.class));
    assertThat(time.milliseconds() - start).isZero();
  }

  @Test
  public void testRetryRefusedForAnotherReasonReturnsWithoutWaiting() {
    // The retry after the schema update gets an error that no further retry here can fix.
    InsertAllResponse refused = refused(NEW_FIELD);
    InsertAllResponse otherError =
        refused(new BigQueryError("invalid", "some_field", "Cannot convert value to integer."));
    when(bigQuery.insertAll(any(InsertAllRequest.class))).thenReturn(refused, otherError);
    long start = time.milliseconds();

    Map<Long, List<BigQueryError>> errors = writer(false).performWriteRequest(tableId(), rows(1));

    assertThat(errors).isEqualTo(otherError.getInsertErrors());
    verify(bigQuery, times(2)).insertAll(any(InsertAllRequest.class));
    assertThat(time.milliseconds() - start).isZero();
  }

  @Test
  public void testLastRetrySucceeds() {
    // Refused by the first insert and the first RETRY_LIMIT - 1 retries, accepted by the last one.
    InsertAllResponse refused = refused(NEW_FIELD);
    InsertAllResponse[] retries = new InsertAllResponse[RETRY_LIMIT];
    for (int i = 0; i < RETRY_LIMIT - 1; i++) {
      retries[i] = refused;
    }
    retries[RETRY_LIMIT - 1] = accepted();
    when(bigQuery.insertAll(any(InsertAllRequest.class))).thenReturn(refused, retries);

    Map<Long, List<BigQueryError>> errors = writer(false).performWriteRequest(tableId(), rows(1));

    assertThat(errors).isEmpty();
    verify(bigQuery, times(RETRY_LIMIT + 1)).insertAll(any(InsertAllRequest.class));
  }

  @Test
  public void testRetriesExhausted() {
    InsertAllResponse refused = refused(NEW_FIELD);
    when(bigQuery.insertAll(any(InsertAllRequest.class))).thenReturn(refused);
    AdaptiveBigQueryWriter writer = writer(false);

    assertThrows(
        BigQueryConnectException.class, () -> writer.performWriteRequest(tableId(), rows(1)));
    verify(bigQuery, times(RETRY_LIMIT + 1)).insertAll(any(InsertAllRequest.class));
  }

  private AdaptiveBigQueryWriter writer(boolean autoCreateTables) {
    BigQuerySinkConfig config = new BigQuerySinkConfig(new SinkPropertiesFactory().getProperties());
    return new AdaptiveBigQueryWriter(
        bigQuery, schemaManager, autoCreateTables, new ErrantRecordHandler(null), time, config);
  }

  private static PartitionedTableId tableId() {
    return new PartitionedTableId.Builder(TABLE).build();
  }

  private static SortedMap<SinkRecord, InsertAllRequest.RowToInsert> rows(int count) {
    SortedMap<SinkRecord, InsertAllRequest.RowToInsert> rows =
        new TreeMap<>(Comparator.comparingLong(SinkRecord::kafkaOffset));
    for (int i = 0; i < count; i++) {
      rows.put(
          new SinkRecord("topic", 0, null, null, null, null, i),
          InsertAllRequest.RowToInsert.of(Collections.singletonMap("new_field", i)));
    }
    return rows;
  }

  /** A response that refuses the first row with {@code error}. */
  private static InsertAllResponse refused(BigQueryError error) {
    return refused(Collections.singletonMap(0L, Collections.singletonList(error)));
  }

  private static InsertAllResponse refused(Map<Long, List<BigQueryError>> errors) {
    InsertAllResponse response = mock(InsertAllResponse.class);
    when(response.hasErrors()).thenReturn(true);
    when(response.getInsertErrors()).thenReturn(new HashMap<>(errors));
    return response;
  }

  private static InsertAllResponse accepted() {
    InsertAllResponse response = mock(InsertAllResponse.class);
    when(response.hasErrors()).thenReturn(false);
    when(response.getInsertErrors()).thenReturn(Collections.emptyMap());
    return response;
  }
}
