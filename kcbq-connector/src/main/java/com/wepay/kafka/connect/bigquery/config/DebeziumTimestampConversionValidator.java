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
 * https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package com.wepay.kafka.connect.bigquery.config;

import static com.wepay.kafka.connect.bigquery.config.BigQuerySinkConfig.CONVERT_DEBEZIUM_TIMESTAMP_TO_DATETIME_CONFIG;
import static com.wepay.kafka.connect.bigquery.config.BigQuerySinkConfig.CONVERT_DEBEZIUM_TIMESTAMP_TO_INTEGER_CONFIG;

import java.util.Collection;
import java.util.List;
import java.util.Optional;

/** Rejects configs that enable both Debezium timestamp conversion flags. */
public class DebeziumTimestampConversionValidator
    extends MultiPropertyValidator<BigQuerySinkConfig> {

  public DebeziumTimestampConversionValidator() {
    super(CONVERT_DEBEZIUM_TIMESTAMP_TO_DATETIME_CONFIG);
  }

  @Override
  protected Collection<String> dependents() {
    return List.of(CONVERT_DEBEZIUM_TIMESTAMP_TO_INTEGER_CONFIG);
  }

  @Override
  protected Optional<String> doValidate(BigQuerySinkConfig config) {
    if (config.getShouldConvertDebeziumTimestampToInteger()
        && config.getShouldConvertDebeziumTimestampToDatetime()) {
      return Optional.of(
          String.format(
              "%s and %s cannot both be true",
              CONVERT_DEBEZIUM_TIMESTAMP_TO_INTEGER_CONFIG,
              CONVERT_DEBEZIUM_TIMESTAMP_TO_DATETIME_CONFIG));
    }
    return Optional.empty();
  }
}
