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

package com.wepay.kafka.connect.bigquery;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.cloud.bigquery.BigQueryError;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import org.apache.kafka.connect.sink.SinkRecord;
import org.apache.log4j.AppenderSkeleton;
import org.apache.log4j.Level;
import org.apache.log4j.Logger;
import org.apache.log4j.spi.LoggingEvent;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

public class ErrantRecordHandlerTest {

  private final List<LoggingEvent> events = new ArrayList<>();
  private AppenderSkeleton appender;
  private Logger handlerLogger;

  @BeforeEach
  public void attachAppender() {
    appender =
        new AppenderSkeleton() {
          @Override
          protected void append(LoggingEvent event) {
            events.add(event);
          }

          @Override
          public void close() {}

          @Override
          public boolean requiresLayout() {
            return false;
          }
        };
    handlerLogger = Logger.getLogger(ErrantRecordHandler.class);
    handlerLogger.addAppender(appender);
  }

  @AfterEach
  public void detachAppender() {
    handlerLogger.removeAppender(appender);
  }

  private static SinkRecord record(String topic, int partition, long offset) {
    return new SinkRecord(topic, partition, null, null, null, "value", offset);
  }

  @Test
  public void shouldLogEachRecordWhenReporterIsNullForSet() {
    ErrantRecordHandler errantRecordHandler = new ErrantRecordHandler(null);

    errantRecordHandler.reportErrantRecords(
        new LinkedHashSet<>(List.of(record("topicA", 1, 10L), record("topicB", 2, 20L))),
        new RuntimeException("boom"));

    assertWarnForRecord("topicA", 1, 10L);
    assertWarnForRecord("topicB", 2, 20L);
    assertEquals(2, events.size());
  }

  @Test
  public void shouldLogEachRecordWhenReporterIsNullForMap() {
    ErrantRecordHandler errantRecordHandler = new ErrantRecordHandler(null);
    Map<SinkRecord, Throwable> rowToError = new LinkedHashMap<>();
    rowToError.put(record("topicA", 3, 30L), new RuntimeException("one"));
    rowToError.put(record("topicA", 3, 31L), new RuntimeException("two"));

    errantRecordHandler.reportErrantRecords(rowToError);

    assertWarnForRecord("topicA", 3, 30L);
    assertWarnForRecord("topicA", 3, 31L);
    assertEquals(2, events.size());
  }

  @Test
  public void shouldNotLogWhenThereAreNoRecords() {
    ErrantRecordHandler errantRecordHandler = new ErrantRecordHandler(null);

    errantRecordHandler.reportErrantRecords(Collections.emptySet(), new RuntimeException("boom"));
    errantRecordHandler.reportErrantRecords(Collections.emptyMap());

    assertTrue(events.isEmpty());
  }

  private void assertWarnForRecord(String topic, int partition, long offset) {
    String expected = "topic=" + topic + ", partition=" + partition + ", offset=" + offset;
    assertTrue(
        events.stream()
            .anyMatch(
                e ->
                    e.getLevel() == Level.WARN
                        && String.valueOf(e.getRenderedMessage()).contains(expected)),
        "Expected a WARN log containing: " + expected);
  }

  @Test
  public void shouldReturnTrueOnAllowedBigQueryReason() {
    ErrantRecordHandler errantRecordHandler = new ErrantRecordHandler(null);
    List<BigQueryError> bqErrorList = new ArrayList<>();
    bqErrorList.add(new BigQueryError("invalid", "location", "message", "info"));

    // should allow sending records to dlq for bigquery reason:invalid (present in
    // allowedBigQueryErrorReason list)
    boolean expected = errantRecordHandler.isErrorReasonAllowed(bqErrorList);
    assertTrue(expected);
  }

  @Test
  public void shouldReturnFalseOnNonAllowedReason() {
    ErrantRecordHandler errantRecordHandler = new ErrantRecordHandler(null);
    List<BigQueryError> bqErrorList = new ArrayList<>();
    bqErrorList.add(new BigQueryError("backendError", "location", "message", "info"));

    // Should not allow sending records to dlq for reason not present in
    // allowedBigQueryErrorReason list
    boolean expected = errantRecordHandler.isErrorReasonAllowed(bqErrorList);
    assertFalse(expected);
  }
}
