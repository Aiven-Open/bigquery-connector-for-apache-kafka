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
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.cloud.bigquery.BigQuery;
import com.google.cloud.bigquery.BigQueryError;
import com.google.cloud.bigquery.BigQueryException;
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
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.SortedMap;
import java.util.TreeMap;
import org.apache.kafka.connect.sink.SinkRecord;
import org.apache.log4j.AppenderSkeleton;
import org.apache.log4j.Level;
import org.apache.log4j.Logger;
import org.apache.log4j.spi.LoggingEvent;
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

    BigQueryConnectException exception =
        assertThrows(
            BigQueryConnectException.class, () -> writer.performWriteRequest(tableId(), rows(1)));
    verify(bigQuery, times(RETRY_LIMIT + 1)).insertAll(any(InsertAllRequest.class));
    assertThat(exception.getMessage())
        .isEqualTo(
            "Failed to write rows to dataset.table after a table creation or schema update within"
                + " 30 attempts; last refusal: 1 of 1 rows invalid, first error: invalid at"
                + " new_field: no such field: new_field.");
  }

  @Test
  public void testRetryAfterSchemaUpdateIsLoggedWithBigQueryError() {
    // BigQuery marks the rows it did not check in a refused request as "stopped".
    Map<Long, List<BigQueryError>> errors = new HashMap<>();
    errors.put(0L, Collections.singletonList(NEW_FIELD));
    errors.put(1L, Collections.singletonList(new BigQueryError("stopped", "", "")));
    InsertAllResponse refused = refused(errors);
    InsertAllResponse accepted = accepted();
    when(bigQuery.insertAll(any(InsertAllRequest.class))).thenReturn(refused, refused, accepted);
    AdaptiveBigQueryWriter writer = writer(false);

    List<String> logged = captureInfo(() -> writer.performWriteRequest(tableId(), rows(2)));

    assertThat(logged)
        .filteredOn(m -> m.contains("retrying in"))
        .containsExactly(
            "BigQuery refused the rows for dataset.table after a table creation or schema update"
                + " (attempt 1 of 30, retrying in 30 s): 1 of 2 rows invalid, first error:"
                + " invalid at new_field: no such field: new_field.");
  }

  @Test
  public void testRetryAfterTableCreationIsLoggedWithBigQueryError() {
    String message = "Not found: Table project:dataset.table";
    BigQueryException notFound =
        new BigQueryException(404, message, new BigQueryError("notFound", "global", message));
    InsertAllResponse accepted = accepted();
    when(bigQuery.insertAll(any(InsertAllRequest.class)))
        .thenThrow(notFound, notFound)
        .thenReturn(accepted);
    AdaptiveBigQueryWriter writer = writer(true);

    List<String> logged = captureInfo(() -> writer.performWriteRequest(tableId(), rows(1)));

    verify(schemaManager, times(1)).createTable(any(TableId.class), anyList());
    assertThat(logged)
        .filteredOn(m -> m.contains("retrying in"))
        .containsExactly(
            "BigQuery refused the rows for dataset.table after a table creation or schema update"
                + " (attempt 1 of 30, retrying in 30 s): "
                + message);
  }

  private static List<String> captureInfo(Runnable action) {
    List<String> logged = new ArrayList<>();
    AppenderSkeleton appender =
        new AppenderSkeleton() {
          @Override
          protected void append(LoggingEvent event) {
            if (event.getLevel().isGreaterOrEqual(Level.INFO)) {
              logged.add(event.getRenderedMessage());
            }
          }

          @Override
          public void close() {}

          @Override
          public boolean requiresLayout() {
            return false;
          }
        };
    Logger logger = Logger.getLogger(AdaptiveBigQueryWriter.class);
    logger.addAppender(appender);
    try {
      action.run();
    } finally {
      logger.removeAppender(appender);
    }
    return logged;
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
