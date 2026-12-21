/*
 * Copyright 2022-2026 Aiven Oy and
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

import static com.wepay.kafka.connect.bigquery.config.BigQuerySinkConfig.CONVERT_DEBEZIUM_DECIMAL_CONFIG;
import static com.wepay.kafka.connect.bigquery.config.BigQuerySinkConfig.DEBEZIUM_VARIABLE_SCALE_DECIMAL_HANDLING_MODE_CONFIG;
import static com.wepay.kafka.connect.bigquery.config.BigQuerySinkConfig.DECIMAL_HANDLING_MODE_CONFIG;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.cloud.bigquery.TimePartitioning;
import com.wepay.kafka.connect.bigquery.SinkPropertiesFactory;
import com.wepay.kafka.connect.bigquery.convert.BigQueryRecordConverter;
import com.wepay.kafka.connect.bigquery.convert.BigQuerySchemaConverter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import org.apache.kafka.common.config.Config;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.common.config.ConfigValue;
import org.apache.log4j.AppenderSkeleton;
import org.apache.log4j.Level;
import org.apache.log4j.Logger;
import org.apache.log4j.spi.LoggingEvent;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

public class BigQuerySinkConfigTest {
  private SinkPropertiesFactory propertiesFactory;

  @BeforeEach
  public void initializePropertiesFactory() {
    propertiesFactory = new SinkPropertiesFactory();
  }

  // Just to ensure that the basic properties don't cause any exceptions on any public methods
  @Test
  public void metaTestBasicConfigProperties() {
    Map<String, String> basicConfigProperties = propertiesFactory.getProperties();
    BigQuerySinkConfig config = new BigQuerySinkConfig(basicConfigProperties);
    config.getList(BigQuerySinkConfig.TOPICS_CONFIG);
    config.getString(BigQuerySinkConfig.PROJECT_CONFIG);
    config.getKey();
    config.getBoolean(BigQuerySinkConfig.SANITIZE_TOPICS_CONFIG);
    config.getInt(BigQuerySinkConfig.AVRO_DATA_CACHE_SIZE_CONFIG);
  }

  @Test
  public void testGetSchemaConverter() {
    Map<String, String> configProperties = propertiesFactory.getProperties();
    configProperties.put(BigQuerySinkConfig.KAFKA_DATA_FIELD_NAME_CONFIG, "kafkaData");

    BigQuerySinkConfig testConfig = new BigQuerySinkConfig(configProperties);

    assertInstanceOf(BigQuerySchemaConverter.class, testConfig.getSchemaConverter());
  }

  @Test
  public void testGetRecordConverter() {
    Map<String, String> configProperties = propertiesFactory.getProperties();
    configProperties.put(BigQuerySinkConfig.KAFKA_DATA_FIELD_NAME_CONFIG, "kafkaData");

    BigQuerySinkConfig testConfig = new BigQuerySinkConfig(configProperties);

    assertInstanceOf(BigQueryRecordConverter.class, testConfig.getRecordConverter());
  }

  @Test
  public void testInvalidAvroCacheSize() {
    Map<String, String> badConfigProperties = propertiesFactory.getProperties();

    badConfigProperties.put(BigQuerySinkConfig.AVRO_DATA_CACHE_SIZE_CONFIG, "-1");

    assertThrows(ConfigException.class, () -> new BigQuerySinkConfig(badConfigProperties));
  }

  /** Test the default for the field name is not present. */
  @Test
  public void testEmptyTimestampPartitionFieldName() {
    Map<String, String> configProperties = propertiesFactory.getProperties();
    BigQuerySinkConfig testConfig = new BigQuerySinkConfig(configProperties);
    assertFalse(testConfig.getTimestampPartitionFieldName().isPresent());
  }

  /** Test the field name being non-empty and the decorator set to false works correctly. */
  @Test
  public void testTimestampPartitionFieldName() {
    Map<String, String> configProperties = propertiesFactory.getProperties();
    configProperties.put(BigQuerySinkConfig.BIGQUERY_TIMESTAMP_PARTITION_FIELD_NAME_CONFIG, "name");
    configProperties.put(BigQuerySinkConfig.BIGQUERY_PARTITION_DECORATOR_CONFIG, "false");
    BigQuerySinkConfig testConfig = new BigQuerySinkConfig(configProperties);
    assertTrue(testConfig.getTimestampPartitionFieldName().isPresent());
    assertFalse(testConfig.getBoolean(BigQuerySinkConfig.BIGQUERY_PARTITION_DECORATOR_CONFIG));
  }

  /** Test the default for the field names is not present. */
  @Test
  public void testEmptyClusteringFieldNames() {
    Map<String, String> configProperties = propertiesFactory.getProperties();
    BigQuerySinkConfig testConfig = new BigQuerySinkConfig(configProperties);
    assertFalse(testConfig.getClusteringPartitionFieldNames().isPresent());
  }

  /** Test if the field names are more than four fields errors correctly. */
  @Test
  public void testClusteringPartitionFieldNamesWithMoreThanFourFieldsError() {
    Map<String, String> configProperties = propertiesFactory.getProperties();
    configProperties.put(BigQuerySinkConfig.BIGQUERY_PARTITION_DECORATOR_CONFIG, "true");
    configProperties.put(
        BigQuerySinkConfig.BIGQUERY_CLUSTERING_FIELD_NAMES_CONFIG,
        "column1,column2,column3,column4,column5");

    assertThrows(ConfigException.class, () -> new BigQuerySinkConfig(configProperties));
  }

  /** Test the field names being non-empty and the partitioning field exists works correctly. */
  @Test
  public void testClusteringFieldNames() {
    Map<String, String> configProperties = propertiesFactory.getProperties();
    configProperties.put(BigQuerySinkConfig.BIGQUERY_TIMESTAMP_PARTITION_FIELD_NAME_CONFIG, "name");
    configProperties.put(BigQuerySinkConfig.BIGQUERY_PARTITION_DECORATOR_CONFIG, "false");
    configProperties.put(
        BigQuerySinkConfig.BIGQUERY_CLUSTERING_FIELD_NAMES_CONFIG, "column1,column2");

    ArrayList<String> expectedClusteringPartitionFieldName =
        new ArrayList<>(Arrays.asList("column1", "column2"));

    BigQuerySinkConfig testConfig = new BigQuerySinkConfig(configProperties);
    Optional<List<String>> testClusteringPartitionFieldName =
        testConfig.getClusteringPartitionFieldNames();
    assertTrue(testClusteringPartitionFieldName.isPresent());
    assertEquals(expectedClusteringPartitionFieldName, testClusteringPartitionFieldName.get());
  }

  /** Test the default for the partition expiration is not present. */
  @Test
  public void testEmptyPartitionExpirationMs() {
    Map<String, String> configProperties = propertiesFactory.getProperties();
    BigQuerySinkConfig testConfig = new BigQuerySinkConfig(configProperties);
    assertFalse(testConfig.getPartitionExpirationMs().isPresent());
  }

  /** Test the partition expiration is set correctly for a valid value. */
  @Test
  public void testValidPartitionExpirationMs() {
    Map<String, String> configProperties = propertiesFactory.getProperties();
    configProperties.put(BigQuerySinkConfig.BIGQUERY_PARTITION_EXPIRATION_CONFIG, "1");
    BigQuerySinkConfig testConfig = new BigQuerySinkConfig(configProperties);
    assertTrue(testConfig.getPartitionExpirationMs().isPresent());
    assertEquals(Optional.of(1L), testConfig.getPartitionExpirationMs());
  }

  /** Test the partition expiration being non-positive errors correctly. */
  @Test
  public void testMinimumPartitionExpirationMs() {
    Map<String, String> configProperties = propertiesFactory.getProperties();
    configProperties.put(BigQuerySinkConfig.BIGQUERY_PARTITION_EXPIRATION_CONFIG, "0");
    assertThrows(ConfigException.class, () -> new BigQuerySinkConfig(configProperties));
  }

  @Test
  public void testValidTimePartitioningTypes() {
    Map<String, String> configProperties = propertiesFactory.getProperties();

    for (TimePartitioning.Type type : TimePartitioning.Type.values()) {
      configProperties.put(BigQuerySinkConfig.TIME_PARTITIONING_TYPE_CONFIG, type.name());
      Optional<TimePartitioning.Type> timePartitioningType =
          new BigQuerySinkConfig(configProperties).getTimePartitioningType();
      assertTrue(timePartitioningType.isPresent());
      assertEquals(type, timePartitioningType.get());
    }

    configProperties.put(
        BigQuerySinkConfig.TIME_PARTITIONING_TYPE_CONFIG,
        BigQuerySinkConfig.TIME_PARTITIONING_TYPE_NONE);
    Optional<TimePartitioning.Type> timePartitioningType =
        new BigQuerySinkConfig(configProperties).getTimePartitioningType();
    assertEquals(Optional.empty(), timePartitioningType);
  }

  @Test
  public void testInvalidTimePartitioningType() {
    Map<String, String> configProperties = propertiesFactory.getProperties();

    configProperties.put(BigQuerySinkConfig.TIME_PARTITIONING_TYPE_CONFIG, "fortnight");
    assertThrows(ConfigException.class, () -> new BigQuerySinkConfig(configProperties));
  }

  @Test
  public void testTopic2TableInvalidFormat() {
    Map<String, String> configProperties = propertiesFactory.getProperties();
    configProperties.put(BigQuerySinkConfig.TOPIC2TABLE_MAP_CONFIG, "topic:");
    assertThrows(ConfigException.class, () -> new BigQuerySinkConfig(configProperties));
  }

  @Test
  public void testTopic2TableDuplicateTopic() {
    Map<String, String> configProperties = propertiesFactory.getProperties();
    configProperties.put(BigQuerySinkConfig.TOPIC2TABLE_MAP_CONFIG, "topic:table, topic:table2");
    assertThrows(ConfigException.class, () -> new BigQuerySinkConfig(configProperties));
  }

  @Test
  public void testTopic2TableDuplicateTable() {
    Map<String, String> configProperties = propertiesFactory.getProperties();
    configProperties.put(BigQuerySinkConfig.TOPIC2TABLE_MAP_CONFIG, "topic:table, topic2:table");
    new BigQuerySinkConfig(configProperties);
  }

  @Test
  public void testTopic2TableSemicolonOnly() {
    Map<String, String> configProperties = propertiesFactory.getProperties();
    configProperties.put(BigQuerySinkConfig.TOPIC2TABLE_MAP_CONFIG, ":");
    assertThrows(ConfigException.class, () -> new BigQuerySinkConfig(configProperties));
  }

  @Test
  public void testValidTopic2TableMap() {
    Map<String, String> configProperties = propertiesFactory.getProperties();
    configProperties.put(BigQuerySinkConfig.TOPIC2TABLE_MAP_CONFIG, "topic:table, topic2:table2");
    BigQuerySinkConfig config = new BigQuerySinkConfig(configProperties);
    Map<String, String> topic2TableMap = new HashMap<>();
    topic2TableMap.put("topic", "table");
    topic2TableMap.put("topic2", "table2");
    assertEquals(topic2TableMap, config.getTopic2TableMap().get());
  }

  @Test
  public void testTopic2TableEmptyString() {
    Map<String, String> configProperties = propertiesFactory.getProperties();
    configProperties.put(BigQuerySinkConfig.TOPIC2TABLE_MAP_CONFIG, "");
    BigQuerySinkConfig config = new BigQuerySinkConfig(configProperties);
    assertFalse(config.getTopic2TableMap().isPresent());
  }

  @Test
  public void testTopic2TableCommaOnly() {
    Map<String, String> configProperties = propertiesFactory.getProperties();
    configProperties.put(BigQuerySinkConfig.TOPIC2TABLE_MAP_CONFIG, ",");
    BigQuerySinkConfig config = new BigQuerySinkConfig(configProperties);
    assertFalse(config.getTopic2TableMap().isPresent());
  }

  @Test
  public void testInvalidMaxRetries() {
    Map<String, String> badConfigProperties = propertiesFactory.getProperties();

    badConfigProperties.put(BigQuerySinkConfig.MAX_RETRIES_CONFIG, "-1");

    assertThrows(ConfigException.class, () -> new BigQuerySinkConfig(badConfigProperties));
  }

  @Test
  public void testInvalidCommitInterval() {
    Map<String, String> badConfigProperties = propertiesFactory.getProperties();

    badConfigProperties.put(BigQuerySinkConfig.COMMIT_INTERVAL_SEC_CONFIG, "0");

    assertThrows(ConfigException.class, () -> new BigQuerySinkConfig(badConfigProperties));
  }

  @Test
  public void testConvertDebeziumVariableScaleDecimal() {
    Map<String, String> configProperties = propertiesFactory.getProperties();
    BigQuerySinkConfig config = new BigQuerySinkConfig(configProperties);
    assertEquals(
        BigQuerySinkConfig.DecimalHandlingMode.RECORD,
        config.getVariableScaleDecimalHandlingMode());

    configProperties.put(CONVERT_DEBEZIUM_DECIMAL_CONFIG, "true");
    config = new BigQuerySinkConfig(configProperties);
    assertEquals(
        BigQuerySinkConfig.DecimalHandlingMode.NUMERIC,
        config.getVariableScaleDecimalHandlingMode());

    configProperties.put(
        DEBEZIUM_VARIABLE_SCALE_DECIMAL_HANDLING_MODE_CONFIG,
        BigQuerySinkConfig.DecimalHandlingMode.FLOAT.name());
    config = new BigQuerySinkConfig(configProperties);
    assertEquals(
        BigQuerySinkConfig.DecimalHandlingMode.FLOAT, config.getVariableScaleDecimalHandlingMode());
  }

  @ParameterizedTest
  @EnumSource(BigQuerySinkConfig.DecimalHandlingMode.class)
  void testDebeziumVariableScaleDecimalHandlingMode(
      BigQuerySinkConfig.DecimalHandlingMode handlingMode) {
    Map<String, String> configProperties = propertiesFactory.getProperties();
    configProperties.put(DEBEZIUM_VARIABLE_SCALE_DECIMAL_HANDLING_MODE_CONFIG, handlingMode.name());
    BigQuerySinkConfig config = new BigQuerySinkConfig(configProperties);
    assertEquals(handlingMode, config.getVariableScaleDecimalHandlingMode());

    configProperties.put(
        DEBEZIUM_VARIABLE_SCALE_DECIMAL_HANDLING_MODE_CONFIG,
        handlingMode.name().toLowerCase(Locale.ROOT));
    config = new BigQuerySinkConfig(configProperties);
    assertEquals(handlingMode, config.getVariableScaleDecimalHandlingMode());
  }

  @ParameterizedTest
  @EnumSource(BigQuerySinkConfig.DecimalHandlingMode.class)
  void testDecimalHandlingMode(BigQuerySinkConfig.DecimalHandlingMode handlingMode) {
    Map<String, String> configProperties = propertiesFactory.getProperties();
    configProperties.put(DECIMAL_HANDLING_MODE_CONFIG, handlingMode.name());
    BigQuerySinkConfig config = new BigQuerySinkConfig(configProperties);
    assertEquals(handlingMode, config.getDecimalHandlingMode());

    configProperties.put(
        DECIMAL_HANDLING_MODE_CONFIG, handlingMode.name().toLowerCase(Locale.ROOT));
    config = new BigQuerySinkConfig(configProperties);
    assertEquals(handlingMode, config.getDecimalHandlingMode());
  }

  @Test
  void testDefaults() {
    Map<String, String> configProperties = propertiesFactory.getProperties();
    BigQuerySinkConfig config = new BigQuerySinkConfig(configProperties);

    assertEquals(
        BigQuerySinkConfig.DecimalHandlingMode.RECORD,
        config.getVariableScaleDecimalHandlingMode());
    assertEquals(BigQuerySinkConfig.DecimalHandlingMode.FLOAT, config.getDecimalHandlingMode());
    assertFalse(config.getShouldConvertDebeziumTimestampToInteger());
    assertFalse(config.getShouldUseAvroTemporalLogicalTypes());
  }

  @Test
  void testUseAvroLogicalTypesConfig() {
    Map<String, String> configProperties = propertiesFactory.getProperties();
    BigQuerySinkConfig config = new BigQuerySinkConfig(configProperties);
    assertFalse(config.getShouldUseAvroTemporalLogicalTypes());

    configProperties.put(BigQuerySinkConfig.USE_AVRO_TEMPORAL_LOGICAL_TYPES_CONFIG, "true");
    config = new BigQuerySinkConfig(configProperties);
    assertTrue(config.getShouldUseAvroTemporalLogicalTypes());
  }

  private Map<String, ConfigValue> errorMap(Config cfg) {
    Map<String, ConfigValue> result = new HashMap<>();
    cfg.configValues().stream()
        .filter(cv -> !cv.errorMessages().isEmpty())
        .forEach(cv -> result.put(cv.name(), cv));
    return result;
  }

  @Test
  void testKafkaKeyFieldWithUpsertAndStorageWriteApi() {
    Map<String, String> configProperties = propertiesFactory.getProperties();
    configProperties.put(BigQuerySinkConfig.KAFKA_KEY_FIELD_NAME_CONFIG, "KeyField");
    configProperties.put(BigQuerySinkConfig.UPSERT_ENABLED_CONFIG, "true");
    configProperties.put(BigQuerySinkConfig.USE_STORAGE_WRITE_API_CONFIG, "true");

    BigQuerySinkConfig config = new BigQuerySinkConfig(configProperties);
    Map<String, ConfigValue> errors = errorMap(config.validate());
    assertThat(errors.keySet())
        .containsExactlyInAnyOrder(
            BigQuerySinkConfig.KAFKA_KEY_FIELD_NAME_CONFIG,
            BigQuerySinkConfig.GCS_BUCKET_NAME_CONFIG,
            "keyfile");
  }

  @Test
  void testKafkaKeyFieldWithDeleteAndStorageWriteApi() {
    Map<String, String> configProperties = propertiesFactory.getProperties();
    configProperties.put(BigQuerySinkConfig.KAFKA_KEY_FIELD_NAME_CONFIG, "KeyField");
    configProperties.put(BigQuerySinkConfig.DELETE_ENABLED_CONFIG, "true");
    configProperties.put(BigQuerySinkConfig.USE_STORAGE_WRITE_API_CONFIG, "true");

    BigQuerySinkConfig config = new BigQuerySinkConfig(configProperties);
    Map<String, ConfigValue> errors = errorMap(config.validate());
    assertThat(errors.keySet())
        .containsExactlyInAnyOrder(
            BigQuerySinkConfig.KAFKA_KEY_FIELD_NAME_CONFIG,
            BigQuerySinkConfig.GCS_BUCKET_NAME_CONFIG,
            "keyfile",
            BigQuerySinkConfig.DELETE_ENABLED_CONFIG);
  }

  @Test
  void testKafkaKeyFieldWithDeleteAndDefaultWrite() {
    Map<String, String> configProperties = propertiesFactory.getProperties();
    configProperties.put(BigQuerySinkConfig.DELETE_ENABLED_CONFIG, "true");
    configProperties.put(BigQuerySinkConfig.USE_STORAGE_WRITE_API_CONFIG, "false");

    BigQuerySinkConfig config = new BigQuerySinkConfig(configProperties);
    Map<String, ConfigValue> errors = errorMap(config.validate());
    assertThat(errors.keySet())
        .containsExactlyInAnyOrder(
            BigQuerySinkConfig.KAFKA_KEY_FIELD_NAME_CONFIG,
            BigQuerySinkConfig.GCS_BUCKET_NAME_CONFIG,
            "keyfile");
  }

  @Test
  void testValidTableMaxStaleness() {
    Map<String, String> configProperties = propertiesFactory.getProperties();
    configProperties.put(BigQuerySinkConfig.TABLE_MAX_STALENESS_CONFIG, "30");

    BigQuerySinkConfig config = new BigQuerySinkConfig(configProperties);
    assertEquals(Optional.of(30), config.getTableMaxStaleness());

    configProperties.put(BigQuerySinkConfig.TABLE_MAX_STALENESS_CONFIG, "0");
    config = new BigQuerySinkConfig(configProperties);
    assertEquals(Optional.of(0), config.getTableMaxStaleness());
  }

  @Test
  void testInvalidNegativeTableMaxStaleness() {
    Map<String, String> configProperties = propertiesFactory.getProperties();
    configProperties.put(BigQuerySinkConfig.TABLE_MAX_STALENESS_CONFIG, "-1");

    assertThrows(ConfigException.class, () -> new BigQuerySinkConfig(configProperties));
  }

  @Test
  void testIsCdcEnabledConfig() {
    Map<String, String> configProperties = propertiesFactory.getProperties();
    BigQuerySinkConfig config = new BigQuerySinkConfig(configProperties);
    assertFalse(config.isCdcEnabled());
    assertFalse(config.useStorageWriteApi());
    assertFalse(config.isUpsertDeleteEnabled());
    assertFalse(config.isUpsertEnabled());
    assertFalse(config.isDeleteEnabled());

    configProperties.put(BigQuerySinkConfig.IS_CDC_ENABLED_CONFIG, "true");
    config = new BigQuerySinkConfig(configProperties);
    assertTrue(config.isCdcEnabled());
    assertTrue(config.useStorageWriteApi());
    assertTrue(config.isUpsertDeleteEnabled());
    assertTrue(config.isUpsertEnabled());
    assertTrue(config.isDeleteEnabled());
    assertEquals(Optional.of(""), config.getKafkaKeyFieldName());
  }

  @Test
  void testConfigPresetDebeziumCdc() {
    Map<String, String> configProperties = propertiesFactory.getProperties();
    configProperties.put(BigQuerySinkConfig.CONFIG_PRESET_CONFIG, "debezium_cdc");
    BigQuerySinkConfig config = new BigQuerySinkConfig(configProperties);
    assertTrue(config.isCdcEnabled());
    assertTrue(config.useStorageWriteApi());
    assertTrue(config.isUpsertDeleteEnabled());
    assertTrue(config.isUpsertEnabled());
    assertTrue(config.isDeleteEnabled());
    assertEquals(Optional.of(""), config.getKafkaKeyFieldName());
  }

  @Test
  void testKafkaKeyFieldWithIsCdcEnabledImpliesStorageWriteApi() {
    Map<String, String> configProperties = propertiesFactory.getProperties();
    configProperties.remove(BigQuerySinkConfig.USE_STORAGE_WRITE_API_CONFIG);
    configProperties.put(BigQuerySinkConfig.KAFKA_KEY_FIELD_NAME_CONFIG, "KeyField");
    configProperties.put(BigQuerySinkConfig.IS_CDC_ENABLED_CONFIG, "true");

    BigQuerySinkConfig config = new BigQuerySinkConfig(configProperties);
    Map<String, ConfigValue> errors = errorMap(config.validate());
    assertThat(errors.keySet())
        .containsExactlyInAnyOrder(
            BigQuerySinkConfig.KAFKA_KEY_FIELD_NAME_CONFIG,
            BigQuerySinkConfig.GCS_BUCKET_NAME_CONFIG,
            "keyfile");
  }

  @Test
  void testKafkaKeyFieldWithConfigPresetImpliesStorageWriteApi() {
    Map<String, String> configProperties = propertiesFactory.getProperties();
    configProperties.remove(BigQuerySinkConfig.USE_STORAGE_WRITE_API_CONFIG);
    configProperties.put(BigQuerySinkConfig.KAFKA_KEY_FIELD_NAME_CONFIG, "KeyField");
    configProperties.put(BigQuerySinkConfig.CONFIG_PRESET_CONFIG, "debezium_cdc");

    BigQuerySinkConfig config = new BigQuerySinkConfig(configProperties);
    Map<String, ConfigValue> errors = errorMap(config.validate());
    assertThat(errors.keySet())
        .containsExactlyInAnyOrder(
            BigQuerySinkConfig.KAFKA_KEY_FIELD_NAME_CONFIG,
            BigQuerySinkConfig.GCS_BUCKET_NAME_CONFIG,
            "keyfile");
  }

  @Test
  void testGetKafkaKeyFieldName_autoFallbackForStorageWriteApiCdc() {
    Map<String, String> configProperties = propertiesFactory.getProperties();
    configProperties.put(BigQuerySinkConfig.USE_STORAGE_WRITE_API_CONFIG, "true");
    configProperties.put(BigQuerySinkConfig.UPSERT_ENABLED_CONFIG, "true");

    // Unset kafkaKeyFieldName -> defaults to ""
    BigQuerySinkConfig config = new BigQuerySinkConfig(configProperties);
    assertEquals(Optional.of(""), config.getKafkaKeyFieldName());

    // Explicit empty string -> returns ""
    configProperties.put(BigQuerySinkConfig.KAFKA_KEY_FIELD_NAME_CONFIG, "");
    config = new BigQuerySinkConfig(configProperties);
    assertEquals(Optional.of(""), config.getKafkaKeyFieldName());

    // Blank string -> returns ""
    configProperties.put(BigQuerySinkConfig.KAFKA_KEY_FIELD_NAME_CONFIG, "   ");
    config = new BigQuerySinkConfig(configProperties);
    assertEquals(Optional.of(""), config.getKafkaKeyFieldName());

    // Non-CDC mode with custom field name -> preserves customKey
    configProperties.put(BigQuerySinkConfig.UPSERT_ENABLED_CONFIG, "false");
    configProperties.put(BigQuerySinkConfig.KAFKA_KEY_FIELD_NAME_CONFIG, "customKey");
    config = new BigQuerySinkConfig(configProperties);
    assertEquals(Optional.of("customKey"), config.getKafkaKeyFieldName());

    // Non-CDC mode with unset field name -> Optional.empty()
    configProperties.remove(BigQuerySinkConfig.KAFKA_KEY_FIELD_NAME_CONFIG);
    config = new BigQuerySinkConfig(configProperties);
    assertEquals(Optional.empty(), config.getKafkaKeyFieldName());
  }

  @ParameterizedTest
  @CsvSource({"1,5,false", "-1,-1,false", "100,100,false", "100000,100000,false", "abc,-2,true"})
  void QueueSizeValidatorTest(String size, int expected, boolean exception) {
    Map<String, String> p = propertiesFactory.getProperties();
    p.put("queueSize", size);
    try {
      BigQuerySinkConfig c = new BigQuerySinkConfig(p);
      assertThat(exception).isFalse();
      assertThat(c.getQueueSize()).isEqualTo(expected);
    } catch (ConfigException t) {
      assertThat(exception).isTrue();
    }
  }

  @Test
  public void testNoDeprecationWarningForUnsetOption() {
    Map<String, String> configProperties = propertiesFactory.getProperties();
    List<String> warnings = captureWarnings(() -> new BigQuerySinkConfig(configProperties));
    assertThat(warnings).noneMatch(w -> w.contains(CONVERT_DEBEZIUM_DECIMAL_CONFIG));
  }

  @ParameterizedTest
  @ValueSource(strings = {"true", "false"})
  public void testDeprecationWarningForSetOption(String value) {
    Map<String, String> configProperties = propertiesFactory.getProperties();
    configProperties.put(CONVERT_DEBEZIUM_DECIMAL_CONFIG, value);
    List<String> warnings = captureWarnings(() -> new BigQuerySinkConfig(configProperties));
    assertThat(warnings).anyMatch(w -> w.startsWith("Option " + CONVERT_DEBEZIUM_DECIMAL_CONFIG));
  }

  @Test
  public void testVariableScaleDecimalDeprecationNamesTheReplacementOption() {
    Map<String, String> configProperties = propertiesFactory.getProperties();
    configProperties.put(CONVERT_DEBEZIUM_DECIMAL_CONFIG, "true");
    BigQuerySinkConfig config = new BigQuerySinkConfig(configProperties);
    List<String> warnings = captureWarnings(config::getVariableScaleDecimalHandlingMode);
    assertThat(warnings)
        .containsExactly(
            "'"
                + CONVERT_DEBEZIUM_DECIMAL_CONFIG
                + "' has been deprecated. Recommended replacement option is '"
                + DEBEZIUM_VARIABLE_SCALE_DECIMAL_HANDLING_MODE_CONFIG
                + "=NUMERIC'.");
  }

  private static List<String> captureWarnings(Runnable action) {
    List<String> warnings = new ArrayList<>();
    AppenderSkeleton appender =
        new AppenderSkeleton() {
          @Override
          protected void append(LoggingEvent event) {
            if (event.getLevel().isGreaterOrEqual(Level.WARN)) {
              warnings.add(event.getRenderedMessage());
            }
          }

          @Override
          public void close() {}

          @Override
          public boolean requiresLayout() {
            return false;
          }
        };
    Logger logger = Logger.getLogger(BigQuerySinkConfig.class);
    logger.addAppender(appender);
    try {
      action.run();
    } finally {
      logger.removeAppender(appender);
    }
    return warnings;
  }
}
