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
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package com.wepay.kafka.connect.bigquery.config;

import com.google.cloud.bigquery.LegacySQLTypeName;
import com.google.cloud.bigquery.Schema;
import com.google.cloud.bigquery.TimePartitioning;
import com.google.common.annotations.VisibleForTesting;
import com.wepay.kafka.connect.bigquery.GcpClientBuilder;
import com.wepay.kafka.connect.bigquery.api.SchemaRetriever;
import com.wepay.kafka.connect.bigquery.convert.BigQueryRecordConverter;
import com.wepay.kafka.connect.bigquery.convert.BigQuerySchemaConverter;
import com.wepay.kafka.connect.bigquery.convert.RecordConverter;
import com.wepay.kafka.connect.bigquery.convert.SchemaConverter;
import com.wepay.kafka.connect.bigquery.retrieve.IdentitySchemaRetriever;
import io.aiven.commons.kafka.config.ConfigKeyBuilder;
import io.aiven.commons.kafka.config.DeprecatedInfo;
import io.aiven.commons.kafka.config.ExtendedConfigKey;
import io.aiven.commons.kafka.config.SinceInfo;
import io.debezium.data.VariableScaleDecimal;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;
import java.lang.reflect.Constructor;
import java.lang.reflect.InvocationTargetException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.commons.lang3.StringUtils;
import org.apache.kafka.common.config.AbstractConfig;
import org.apache.kafka.common.config.Config;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.common.config.ConfigValue;
import org.apache.kafka.common.config.types.Password;
import org.apache.kafka.connect.data.Decimal;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.sink.SinkConnector;
import org.apache.kafka.connect.sink.SinkRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Base class for connector and task configs; contains properties shared between the two of them.
 */
public class BigQuerySinkConfig extends AbstractConfig {

  public enum DecimalHandlingMode {
    RECORD(LegacySQLTypeName.RECORD),
    FLOAT(LegacySQLTypeName.FLOAT),
    NUMERIC(LegacySQLTypeName.NUMERIC),
    BIGNUMERIC(LegacySQLTypeName.BIGNUMERIC);
    public final LegacySQLTypeName sqlTypeName;

    DecimalHandlingMode(LegacySQLTypeName legacySqlTypeName) {
      this.sqlTypeName = legacySqlTypeName;
    }
  }

  private static final Logger logger = LoggerFactory.getLogger(BigQuerySinkConfig.class);

  // Values taken from
  // https://github.com/apache/kafka/blob/1.1.1/connect/runtime/src/main/java/org/apache/kafka/connect/runtime/SinkConnectorConfig.java#L33
  public static final String TOPICS_CONFIG = SinkConnector.TOPICS_CONFIG;
  public static final String TOPICS_DEFAULT = "";
  public static final String TOPICS_REGEX_CONFIG = "topics.regex";
  public static final String TOPICS_REGEX_DEFAULT = "";
  public static final String ENABLE_BATCH_CONFIG = "enableBatchLoad";
  public static final String BATCH_LOAD_INTERVAL_SEC_CONFIG = "batchLoadIntervalSec";
  public static final String GCS_BUCKET_NAME_CONFIG = "gcsBucketName";
  public static final String GCS_FOLDER_NAME_CONFIG = "gcsFolderName";
  public static final String GCS_FOLDER_NAME_DEFAULT = "";
  public static final String PROJECT_CONFIG = "project";
  public static final String DEFAULT_DATASET_CONFIG = "defaultDataset";
  public static final String SCHEMA_RETRIEVER_CONFIG = "schemaRetriever";
  public static final String KEYFILE_CONFIG = "keyfile";
  public static final String KEYFILE_DEFAULT = null;
  public static final String KEY_SOURCE_CONFIG = "keySource";
  public static final String KEY_SOURCE_DEFAULT = GcpClientBuilder.KeySource.FILE.name();
  public static final String SANITIZE_TOPICS_CONFIG = "sanitizeTopics";
  public static final Boolean SANITIZE_TOPICS_DEFAULT = false;
  public static final String TOPIC2TABLE_MAP_CONFIG = "topic2TableMap";
  public static final String TOPIC2TABLE_MAP_DEFAULT = "";
  public static final String TOPIC2TABLE_MAP_DOC =
      "Map of topics to tables (optional). "
          + "Format: comma-separated tuples, e.g. <topic-1>:<table-1>,<topic-2>:<table-2>,... "
          + "Note that topic name should not be modified using regex SMT while using this option."
          + "Also note that SANITIZE_TOPICS_CONFIG would be ignored if this config is set."
          + "Lastly, if the topic2table map doesn't contain the topic for a record, a table"
          + " with the same name as the topic name would be created";
  public static final String SANITIZE_FIELD_NAME_CONFIG = "sanitizeFieldNames";
  public static final Boolean SANITIZE_FIELD_NAME_DEFAULT = false;
  public static final String TRACK_PUT_ATTEMPTS_CONFIG = "trackPutAttempts";
  public static final Boolean TRACK_PUT_ATTEMPTS_DEFAULT = false;
  public static final String KAFKA_KEY_FIELD_NAME_CONFIG = "kafkaKeyFieldName";
  public static final String KAFKA_KEY_FIELD_NAME_DEFAULT = null;
  public static final String KAFKA_DATA_FIELD_NAME_CONFIG = "kafkaDataFieldName";
  public static final String KAFKA_DATA_FIELD_NAME_DEFAULT = null;
  public static final String AVRO_DATA_CACHE_SIZE_CONFIG = "avroDataCacheSize";
  public static final Integer AVRO_DATA_CACHE_SIZE_DEFAULT = 100;
  public static final String CONVERT_DOUBLE_SPECIAL_VALUES_CONFIG = "convertDoubleSpecialValues";
  public static final ConfigDef.Type CONVERT_DOUBLE_SPECIAL_VALUES_TYPE = ConfigDef.Type.BOOLEAN;
  public static final Boolean CONVERT_DOUBLE_SPECIAL_VALUES_DEFAULT = false;
  public static final ConfigDef.Importance CONVERT_DOUBLE_SPECIAL_VALUES_IMPORTANCE =
      ConfigDef.Importance.LOW;
  public static final String CONVERT_DOUBLE_SPECIAL_VALUES_DOC =
      "Should +Infinity be converted to Double.MAX_VALUE and -Infinity and NaN be "
          + "converted to Double.MIN_VALUE so they can make it to BigQuery";
  public static final String ALL_BQ_FIELDS_NULLABLE_CONFIG = "allBQFieldsNullable";
  public static final String TABLE_CREATE_CONFIG = "autoCreateTables";
  public static final boolean TABLE_CREATE_DEFAULT = true;
  public static final String AUTO_CREATE_BUCKET_CONFIG = "autoCreateBucket";
  public static final Boolean AUTO_CREATE_BUCKET_DEFAULT = true;
  public static final String ALLOW_NEW_BIGQUERY_FIELDS_CONFIG = "allowNewBigQueryFields";
  public static final Boolean ALLOW_NEW_BIGQUERY_FIELDS_DEFAULT = false;
  public static final String ALLOW_BIGQUERY_REQUIRED_FIELD_RELAXATION_CONFIG =
      "allowBigQueryRequiredFieldRelaxation";
  public static final Boolean ALLOW_BIGQUERY_REQUIRED_FIELD_RELAXATION_DEFAULT = false;
  public static final String ALLOW_SCHEMA_UNIONIZATION_CONFIG = "allowSchemaUnionization";
  public static final Boolean ALLOW_SCHEMA_UNIONIZATION_DEFAULT = false;
  static final String UPSERT_ENABLED_CONFIG = "upsertEnabled";
  public static final boolean UPSERT_ENABLED_DEFAULT = false;
  static final String USE_STORAGE_WRITE_API_CONFIG = "useStorageWriteApi";
  public static final boolean USE_STORAGE_WRITE_API_DEFAULT = false;
  public static final String USE_CREDENTIALS_PROJECT_ID_CONFIG = "useCredentialsProjectId";
  public static final boolean USE_CREDENTIALS_PROJECT_ID_DEFAULT = false;
  public static final String ENABLE_BATCH_MODE_CONFIG = "enableBatchMode";
  public static final boolean ENABLE_BATCH_MODE_DEFAULT = false;
  public static final String COMMIT_INTERVAL_SEC_CONFIG = "commitInterval";
  static final String DELETE_ENABLED_CONFIG = "deleteEnabled";
  public static final boolean DELETE_ENABLED_DEFAULT = false;
  public static final String INTERMEDIATE_TABLE_SUFFIX_CONFIG = "intermediateTableSuffix";
  public static final String INTERMEDIATE_TABLE_SUFFIX_DEFAULT = "tmp";
  public static final String TABLE_MAX_STALENESS_CONFIG = "tableMaxStaleness";
  public static final Integer TABLE_MAX_STALENESS_DEFAULT = null;
  private static final ConfigDef.Type TABLE_MAX_STALENESS_TYPE = ConfigDef.Type.INT;
  private static final ConfigDef.Validator TABLE_MAX_STALENESS_VALIDATOR =
      ConfigDef.LambdaValidator.with(
          (name, value) -> {
            if (value != null) {
              ConfigDef.Range.atLeast(0).ensureValid(name, value);
            }
          },
          () -> "if set the value must be at least 0");
  private static final ConfigDef.Importance TABLE_MAX_STALENESS_IMPORTANCE =
      ConfigDef.Importance.MEDIUM;
  private static final String TABLE_MAX_STALENESS_DOC =
      "The maximum staleness allowed for the destination BigQuery table in seconds. "
          + "When set, this applies a global table-level BigQuery option (affecting all queries "
          + "against the table); when unset (the default), the connector leaves the table's "
          + "staleness unchanged. Only applicable if upsert/delete (CDC) is enabled with the "
          + "Storage Write API. Checking and applying this option executes BigQuery SQL queries "
          + "and requires bigquery.jobs.create permission in addition to Storage Write API "
          + "permissions.";
  static final String IS_CDC_ENABLED_CONFIG = "isCdcEnabled";
  public static final Boolean IS_CDC_ENABLED_DEFAULT = false;
  private static final ConfigDef.Type IS_CDC_ENABLED_TYPE = ConfigDef.Type.BOOLEAN;
  private static final ConfigDef.Importance IS_CDC_ENABLED_IMPORTANCE = ConfigDef.Importance.MEDIUM;
  private static final String IS_CDC_ENABLED_DOC =
      "Enable BigQuery Change Data Capture (CDC) with the Storage Write API. "
          + "When true, Storage Write API, upserts, and deletes are implicitly enabled and "
          + "records are ingested using BigQuery CDC.";
  public static final String CONFIG_PRESET_CONFIG = "configPreset";
  public static final String CONFIG_PRESET_DEFAULT = null;
  private static final ConfigDef.Type CONFIG_PRESET_TYPE = ConfigDef.Type.STRING;
  private static final ConfigDef.Importance CONFIG_PRESET_IMPORTANCE = ConfigDef.Importance.LOW;
  private static final String CONFIG_PRESET_DOC = "Configuration preset (e.g. debezium_cdc).";
  public static final String MERGE_INTERVAL_MS_CONFIG = "mergeIntervalMs";
  public static final String MERGE_RECORDS_THRESHOLD_CONFIG = "mergeRecordsThreshold";
  public static final long MERGE_INTERVAL_MS_DEFAULT = 60_000L;
  public static final long MERGE_RECORDS_THRESHOLD_DEFAULT = -1;
  public static final String THREAD_POOL_SIZE_CONFIG = "threadPoolSize";
  public static final Integer THREAD_POOL_SIZE_DEFAULT = 10;
  static final String QUEUE_SIZE_CONFIG = "queueSize";
  // should this even have a default?
  public static final Long QUEUE_SIZE_DEFAULT = -1L;
  public static final String BIGQUERY_RETRY_CONFIG = "bigQueryRetry";
  public static final Integer BIGQUERY_RETRY_DEFAULT = 0;
  public static final String BIGQUERY_RETRY_WAIT_CONFIG = "bigQueryRetryWait";
  public static final Long BIGQUERY_RETRY_WAIT_DEFAULT = 1000L;
  public static final String MEDIATE_CONCURRENT_SCHEMA_UPDATES_CONFIG =
      "mediateConcurrentSchemaUpdates";
  public static final Boolean ALLOW_CONCURRENT_SCHEMA_UPDATES_DEFAULT = false;
  public static final String CONCURRENT_SCHEMA_UPDATE_RETRY_WAIT_MS_CONFIG =
      "concurrentSchemaUpdateRetryWaitMs";
  public static final Long CONCURRENT_SCHEMA_UPDATE_RETRY_WAIT_MS_DEFAULT = 10000L;
  public static final String CONCURRENT_SCHEMA_UPDATE_MAX_RETRIES_CONFIG =
      "concurrentSchemaUpdateMaxRetries";
  public static final Integer CONCURRENT_SCHEMA_UPDATE_MAX_RETRIES_DEFAULT = 3;
  public static final String BIGQUERY_MESSAGE_TIME_PARTITIONING_CONFIG =
      "bigQueryMessageTimePartitioning";
  public static final Boolean BIGQUERY_MESSAGE_TIME_PARTITIONING_DEFAULT = false;
  public static final String BIGQUERY_PARTITION_DECORATOR_CONFIG = "bigQueryPartitionDecorator";
  // This has been set to true to preserve the existing behavior. However, we can set it to false if
  // field based partitioning is used in BigQuery
  public static final Boolean BIGQUERY_PARTITION_DECORATOR_DEFAULT = true;
  public static final String BIGQUERY_TIMESTAMP_PARTITION_FIELD_NAME_CONFIG =
      "timestampPartitionFieldName";
  public static final String BIGQUERY_CLUSTERING_FIELD_NAMES_CONFIG =
      "clusteringPartitionFieldNames";

  public static final String PRESERVE_KAFKA_TOPIC_PARTITION_OFFSET__CONFIG =
      "preserveKafkaTopicPartitionOffset";
  public static final ConfigDef.Type PRESERVE_KAFKA_TOPIC_PARTITION_OFFSET__TYPE =
      ConfigDef.Type.BOOLEAN;
  public static final Boolean PRESERVE_KAFKA_TOPIC_PARTITION_OFFSET__DEFAULT = false;
  public static final ConfigDef.Importance PRESERVE_KAFKA_TOPIC_PARTITION_OFFSET__IMPORTANCE =
      ConfigDef.Importance.LOW;
  public static final String PRESERVE_KAFKA_TOPIC_PARTITION_OFFSET__DOC =
      "If True and Kafka v3.6 or higher is in use will use the original "
          + "topic, partition, and offset values as specified before any message transformation occurs.";

  public static final String CONVERT_DEBEZIUM_TIMESTAMP_TO_INTEGER_CONFIG =
      "convertDebeziumTimestampToInteger";

  /**
   * Controls whether Debezium {@code io.debezium.time.Timestamp} and {@code
   * io.debezium.time.MicroTimestamp} fields are converted to BigQuery DATETIME rather than
   * TIMESTAMP. Disabled by default to preserve existing table schemas; enabling this for a topic
   * whose BigQuery table already has these fields as TIMESTAMP will require a manual schema
   * migration, since BigQuery does not support in-place column type changes.
   */
  public static final String CONVERT_DEBEZIUM_TIMESTAMP_TO_DATETIME_CONFIG =
      "convertDebeziumTimestampToDatetime";

  /**
   * Controls whether Avro temporal logical types introduced after Avro 1.12.1 (timestamp-micros,
   * timestamp-nanos, time-micros, local-timestamp-millis, local-timestamp-micros,
   * local-timestamp-nanos) are converted to their corresponding BigQuery types (TIMESTAMP, TIME,
   * DATETIME) rather than being left as plain INTEGER. Disabled by default to preserve existing
   * table schemas; enabling this for a topic whose BigQuery table already has these fields as
   * INTEGER will require a manual schema migration, since BigQuery does not support in-place column
   * type changes.
   */
  public static final String USE_AVRO_TEMPORAL_LOGICAL_TYPES_CONFIG = "useAvroTemporalLogicalTypes";

  public static final String DECIMAL_HANDLING_MODE_CONFIG = "decimalHandlingMode";
  public static final ConfigDef.Type DECIMAL_HANDLING_MODE_TYPE = ConfigDef.Type.STRING;
  public static final String DECIMAL_HANDLING_MODE_DEFAULT = DecimalHandlingMode.FLOAT.name();
  public static final ConfigDef.Validator DECIMAL_HANDLING_MODE_VALIDATOR =
      new HandlingModeValidator();
  public static final ConfigDef.Importance DECIMAL_HANDLING_MODE_IMPORTANCE =
      ConfigDef.Importance.MEDIUM;
  public static final String DECIMAL_HANDLING_MODE_DOC =
      "Specifies the conversion strategy for " + Decimal.LOGICAL_NAME + "fields.";

  /**
   * @deprecated use {@link #DEBEZIUM_VARIABLE_SCALE_DECIMAL_HANDLING_MODE_CONFIG}=DECIMAL
   */
  @Deprecated
  public static final String CONVERT_DEBEZIUM_DECIMAL_CONFIG =
      "convertDebeziumVariableScaleDecimal";

  public static final String DEBEZIUM_VARIABLE_SCALE_DECIMAL_HANDLING_MODE_CONFIG =
      "variableScaleDecimalHandlingMode";
  public static final ConfigDef.Type DEBEZIUM_VARIABLE_SCALE_DECIMAL_HANDLING_MODE_TYPE =
      ConfigDef.Type.STRING;
  public static final String DEBEZIUM_VARIABLE_SCALE_DECIMAL_HANDLING_MODE_DEFAULT =
      DecimalHandlingMode.RECORD.name();
  public static final ConfigDef.Validator DEBEZIUM_VARIABLE_SCALE_DECIMAL_HANDLING_MODE_VALIDATOR =
      new HandlingModeValidator();
  public static final ConfigDef.Importance
      DEBEZIUM_VARIABLE_SCALE_DECIMAL_HANDLING_MODE_IMPORTANCE = ConfigDef.Importance.MEDIUM;
  public static final String DEBEZIUM_VARIABLE_SCALE_DECIMAL_HANDLING_MODE_DOC =
      "Specifies the conversion strategy for " + VariableScaleDecimal.LOGICAL_NAME + "fields.";

  public static final String TIME_PARTITIONING_TYPE_CONFIG = "timePartitioningType";
  public static final String TIME_PARTITIONING_TYPE_DEFAULT =
      TimePartitioning.Type.DAY.name().toUpperCase();
  public static final String TIME_PARTITIONING_TYPE_NONE = "NONE";
  public static final String BIGQUERY_PARTITION_EXPIRATION_CONFIG = "partitionExpirationMs";
  public static final String MAX_RETRIES_CONFIG = "max.retries";
  public static final String ENABLE_RETRIES_CONFIG = "enableRetries";
  public static final Boolean ENABLE_RETRIES_DEFAULT = true;
  public static final String IGNORE_UNKNOWN_FIELDS_CONFIG = "ignoreUnknownFields";
  public static final Boolean IGNORE_UNKNOWN_FIELDS_DEFAULT = false;
  private static final ConfigDef.Type TOPICS_TYPE = ConfigDef.Type.LIST;
  private static final ConfigDef.Importance TOPICS_IMPORTANCE = ConfigDef.Importance.HIGH;
  private static final String TOPICS_GROUP = "Common";
  private static final int TOPICS_ORDER_IN_GROUP = 4;
  private static final ConfigDef.Width TOPICS_WIDTH = ConfigDef.Width.LONG;
  private static final String TOPICS_DOC = "List of topics to consume, separated by commas";
  private static final String TOPICS_DISPLAY = "Topics";
  private static final ConfigDef.Type TOPICS_REGEX_TYPE = ConfigDef.Type.STRING;
  private static final ConfigDef.Importance TOPICS_REGEX_IMPORTANCE = ConfigDef.Importance.HIGH;
  private static final String TOPICS_REGEX_GROUP = "Common";
  private static final int TOPICS_REGEX_ORDER_IN_GROUP = 4;
  private static final ConfigDef.Width TOPICS_REGEX_WIDTH = ConfigDef.Width.LONG;
  private static final String TOPICS_REGEX_DOC =
      "Regular expression giving topics to consume. "
          + "Under the hood, the regex is compiled to a <code>java.util.regex.Pattern</code>. "
          + "Only one of "
          + TOPICS_CONFIG
          + " or "
          + TOPICS_REGEX_CONFIG
          + " should be specified.";
  private static final String TOPICS_REGEX_DISPLAY = "Topics regex";
  private static final ConfigDef.Type ENABLE_BATCH_TYPE = ConfigDef.Type.LIST;
  private static final List<String> ENABLE_BATCH_DEFAULT = Collections.emptyList();
  private static final ConfigDef.Importance ENABLE_BATCH_IMPORTANCE = ConfigDef.Importance.LOW;
  private static final String ENABLE_BATCH_DOC =
      "The sublist of topics to be batch loaded through GCS.";
  private static final ConfigDef.Type BATCH_LOAD_INTERVAL_SEC_TYPE = ConfigDef.Type.INT;
  private static final Integer BATCH_LOAD_INTERVAL_SEC_DEFAULT = 120;
  private static final ConfigDef.Importance BATCH_LOAD_INTERVAL_SEC_IMPORTANCE =
      ConfigDef.Importance.LOW;
  private static final String BATCH_LOAD_INTERVAL_SEC_DOC =
      "The interval, in seconds, in which to attempt to run GCS to BQ load jobs. Only relevant "
          + "if enableBatchLoad is configured.";
  private static final ConfigDef.Type GCS_BUCKET_NAME_TYPE = ConfigDef.Type.STRING;
  private static final Object GCS_BUCKET_NAME_DEFAULT = "";
  private static final ConfigDef.Importance GCS_BUCKET_NAME_IMPORTANCE = ConfigDef.Importance.HIGH;
  private static final String GCS_BUCKET_NAME_DOC =
      "The name of the bucket in which gcs blobs used to batch load to BigQuery "
          + "should be located. Only relevant if enableBatchLoad is configured.";
  private static final ConfigDef.Type GCS_FOLDER_NAME_TYPE = ConfigDef.Type.STRING;
  private static final ConfigDef.Importance GCS_FOLDER_NAME_IMPORTANCE =
      ConfigDef.Importance.MEDIUM;
  private static final String GCS_FOLDER_NAME_DOC =
      "The name of the folder under the bucket in which gcs blobs used to batch load to BigQuery "
          + "should be located. Only relevant if enableBatchLoad is configured.";
  private static final ConfigDef.Type PROJECT_TYPE = ConfigDef.Type.STRING;
  private static final ConfigDef.Importance PROJECT_IMPORTANCE = ConfigDef.Importance.HIGH;
  private static final String PROJECT_DOC = "The BigQuery project to write to";
  private static final ConfigDef.Type DEFAULT_DATASET_TYPE = ConfigDef.Type.STRING;
  private static final Object DEFAULT_DATASET_DEFAULT = ConfigDef.NO_DEFAULT_VALUE;
  private static final ConfigDef.Importance DEFAULT_DATASET_IMPORTANCE = ConfigDef.Importance.HIGH;
  private static final String DEFAULT_DATASET_DOC = "The default dataset to be used";
  private static final ConfigDef.Type SCHEMA_RETRIEVER_TYPE = ConfigDef.Type.CLASS;
  private static final Class<?> SCHEMA_RETRIEVER_DEFAULT = IdentitySchemaRetriever.class;
  private static final ConfigDef.Importance SCHEMA_RETRIEVER_IMPORTANCE =
      ConfigDef.Importance.MEDIUM;
  private static final String SCHEMA_RETRIEVER_DOC =
      "A class that can be used for automatically creating tables and/or updating schemas";
  private static final ConfigDef.Type KEYFILE_TYPE = ConfigDef.Type.PASSWORD;
  private static final ConfigDef.Importance KEYFILE_IMPORTANCE = ConfigDef.Importance.MEDIUM;
  private static final String KEYFILE_DOC =
      "The file containing a JSON key with BigQuery service account credentials";
  private static final ConfigDef.Type KEY_SOURCE_TYPE = ConfigDef.Type.STRING;
  private static final ConfigDef.Validator KEY_SOURCE_VALIDATOR =
      ConfigDef.ValidString.in(
          Stream.of(GcpClientBuilder.KeySource.values())
              .map(GcpClientBuilder.KeySource::name)
              .collect(Collectors.toList())
              .toArray(new String[0]));
  private static final ConfigDef.Importance KEY_SOURCE_IMPORTANCE = ConfigDef.Importance.MEDIUM;
  private static final String KEY_SOURCE_DOC =
      "Determines whether the "
          + KEYFILE_CONFIG
          + " config is the path to the credentials json file "
          + "or the raw json of the key itself. "
          + "If set to "
          + GcpClientBuilder.KeySource.APPLICATION_DEFAULT.name()
          + ", the "
          + KEYFILE_CONFIG
          + " should not be provided and the connector will use any GCP "
          + "application default credentials that it can find on the Connect worker for authentication.";
  private static final ConfigDef.Type SANITIZE_TOPICS_TYPE = ConfigDef.Type.BOOLEAN;
  private static final ConfigDef.Importance SANITIZE_TOPICS_IMPORTANCE =
      ConfigDef.Importance.MEDIUM;
  private static final String SANITIZE_TOPICS_DOC =
      "Whether to automatically sanitize topic names before using them as table names;"
          + " if not enabled topic names will be used directly as table names";
  private static final ConfigDef.Type TOPIC2TABLE_MAP_TYPE = ConfigDef.Type.STRING;
  private static final ConfigDef.Importance TOPIC2TABLE_MAP_IMPORTANCE = ConfigDef.Importance.LOW;
  private static final ConfigDef.Validator TOPIC2TABLE_MAP_VALIDATOR =
      new ConfigDef.Validator() {
        @Override
        public void ensureValid(String name, Object value) {
          String topic2TableMapString =
              (String) ConfigDef.parseType(name, value, TOPIC2TABLE_MAP_TYPE);

          if (topic2TableMapString.isEmpty()) {
            return;
          }

          Map<String, String> topic2TableMap = new HashMap<>();

          for (String str : topic2TableMapString.split(",")) {
            String[] tt = str.split(":");

            if (tt.length != 2) {
              throw new ConfigException(
                  name,
                  topic2TableMapString,
                  "One of the topic to table mappings has an invalid format.");
            }

            String topic = tt[0].trim();
            String table = tt[1].trim();

            if (topic.isEmpty() || table.isEmpty()) {
              throw new ConfigException(
                  name,
                  topic2TableMapString,
                  String.format("Topic to table map '%s' has an invalid format.", str));
            }

            if (topic2TableMap.containsKey(topic)) {
              throw new ConfigException(
                  name,
                  name,
                  String.format(
                      "The topic name %s is duplicated. Topic names cannot be duplicated.", topic));
            }

            topic2TableMap.put(topic, table);
          }
        }

        @Override
        public String toString() {
          return "A list of comma separated values comprising topic:table pairs.";
        }
      };
  private static final ConfigDef.Type SANITIZE_FIELD_NAME_TYPE = ConfigDef.Type.BOOLEAN;
  private static final ConfigDef.Importance SANITIZE_FIELD_NAME_IMPORTANCE =
      ConfigDef.Importance.MEDIUM;
  private static final String SANITIZE_FIELD_NAME_DOC =
      "Whether to automatically sanitize field names before using them as field names in big query. "
          + "Big query specifies that field name can only contain letters, numbers, and "
          + "underscores. The sanitizer will replace the invalid symbols with underscore. "
          + "If the field name starts with a digit, the sanitizer will add an underscore in "
          + "front of field name. Note: field a.b and a_b will have same value after sanitizing, "
          + "and might cause key duplication error.";
  private static final ConfigDef.Type TRACK_PUT_ATTEMPTS_TYPE = ConfigDef.Type.BOOLEAN;
  private static final ConfigDef.Importance TRACK_PUT_ATTEMPTS_IMPORTANCE =
      ConfigDef.Importance.LOW;
  private static final String TRACK_PUT_ATTEMPTS_DOC =
      "When true and kafkaDataFieldName is set, a 'putAttemptId' field (STRING, NULLABLE) is added "
          + "to the Kafka metadata struct in every BigQuery row. Each invocation of put() by the "
          + "Kafka Connect framework generates a fresh ULID for this field, making it possible to "
          + "distinguish rows written in different put() attempts from rows written in the same "
          + "attempt. Useful for downstream deduplication of raw CDC tables. Has no effect if "
          + "kafkaDataFieldName is not configured. Enabling this on an existing table requires "
          + "allowNewBigQueryFields=true. Default false (disabled).";
  private static final ConfigDef.Type KAFKA_KEY_FIELD_NAME_TYPE = ConfigDef.Type.STRING;
  private static final ConfigDef.Importance KAFKA_KEY_FIELD_NAME_IMPORTANCE =
      ConfigDef.Importance.LOW;
  private static final String KAFKA_KEY_FIELD_NAME_DOC =
      "The name of the field of Kafka key. "
          + "Default to be null, which means Kafka Key Field will not be included. "
          + "To include all fields from the key in the top-level record, specify a blank string for this property.";
  private static final ConfigDef.Type KAFKA_DATA_FIELD_NAME_TYPE = ConfigDef.Type.STRING;
  private static final ConfigDef.Validator KAFKA_DATA_FIELD_NAME_VALIDATOR =
      new ConfigDef.NonEmptyString();
  private static final ConfigDef.Importance KAFKA_DATA_FIELD_NAME_IMPORTANCE =
      ConfigDef.Importance.LOW;
  private static final String KAFKA_DATA_FIELD_NAME_DOC =
      "The name of the field of Kafka Data. "
          + "Default to be null, which means Kafka Data Field will not be included. ";
  private static final ConfigDef.Type AVRO_DATA_CACHE_SIZE_TYPE = ConfigDef.Type.INT;
  private static final ConfigDef.Validator AVRO_DATA_CACHE_SIZE_VALIDATOR =
      ConfigDef.Range.atLeast(0);
  private static final ConfigDef.Importance AVRO_DATA_CACHE_SIZE_IMPORTANCE =
      ConfigDef.Importance.LOW;
  private static final String AVRO_DATA_CACHE_SIZE_DOC =
      "The size of the cache to use when converting schemas from Avro to Kafka Connect";
  private static final ConfigDef.Type ALL_BQ_FIELDS_NULLABLE_TYPE = ConfigDef.Type.BOOLEAN;
  private static final Boolean ALL_BQ_FIELDS_NULLABLE_DEFAULT = false;
  private static final ConfigDef.Importance ALL_BQ_FIELDS_NULLABLE_IMPORTANCE =
      ConfigDef.Importance.LOW;
  private static final String ALL_BQ_FIELDS_NULLABLE_DOC =
      "If true, no fields in any produced BigQuery schema will be REQUIRED. All "
          + "non-nullable avro fields will be translated as NULLABLE (or REPEATED, if arrays).";
  private static final ConfigDef.Type TABLE_CREATE_TYPE = ConfigDef.Type.BOOLEAN;
  private static final ConfigDef.Importance TABLE_CREATE_IMPORTANCE = ConfigDef.Importance.HIGH;
  private static final String TABLE_CREATE_DOC =
      "Automatically create BigQuery tables if they don't already exist";
  private static final ConfigDef.Type AUTO_CREATE_BUCKET_TYPE = ConfigDef.Type.BOOLEAN;
  private static final ConfigDef.Importance AUTO_CREATE_BUCKET_IMPORTANCE =
      ConfigDef.Importance.MEDIUM;
  private static final String AUTO_CREATE_BUCKET_DOC =
      "Whether to automatically create the given bucket, if it does not exist. Only relevant if enableBatchLoad is configured.";
  private static final ConfigDef.Type ALLOW_NEW_BIGQUERY_FIELDS_TYPE = ConfigDef.Type.BOOLEAN;
  private static final ConfigDef.Importance ALLOW_NEW_BIGQUERY_FIELDS_IMPORTANCE =
      ConfigDef.Importance.MEDIUM;
  private static final String ALLOW_NEW_BIGQUERY_FIELDS_DOC =
      "If true, new fields can be added to BigQuery tables during subsequent schema updates";
  private static final ConfigDef.Type ALLOW_BIGQUERY_REQUIRED_FIELD_RELAXATION_TYPE =
      ConfigDef.Type.BOOLEAN;
  private static final ConfigDef.Importance ALLOW_BIGQUERY_REQUIRED_FIELD_RELAXATION_IMPORTANCE =
      ConfigDef.Importance.MEDIUM;
  private static final String ALLOW_BIGQUERY_REQUIRED_FIELD_RELAXATION_DOC =
      "If true, fields in BigQuery Schema can be changed from REQUIRED to NULLABLE";
  private static final ConfigDef.Type ALLOW_SCHEMA_UNIONIZATION_TYPE = ConfigDef.Type.BOOLEAN;
  private static final ConfigDef.Importance ALLOW_SCHEMA_UNIONIZATION_IMPORTANCE =
      ConfigDef.Importance.MEDIUM;
  private static final String ALLOW_SCHEMA_UNIONIZATION_DOC =
      "If true, the existing table schema (if one is present) will be unionized with new "
          + "record schemas during schema updates";
  private static final ConfigDef.Type UPSERT_ENABLED_TYPE = ConfigDef.Type.BOOLEAN;
  private static final ConfigDef.Importance UPSERT_ENABLED_IMPORTANCE = ConfigDef.Importance.LOW;
  private static final String UPSERT_ENABLED_DOC =
      "Enable upsert functionality on the connector through the use of record keys, intermediate "
          + "tables, and periodic merge flushes. Row-matching will be performed based on the contents "
          + "of record keys.";
  private static final ConfigDef.Type USE_STORAGE_WRITE_API_TYPE = ConfigDef.Type.BOOLEAN;
  private static final ConfigDef.Importance USE_STORAGE_WRITE_API_IMPORTANCE =
      ConfigDef.Importance.MEDIUM;
  private static final String USE_STORAGE_WRITE_API_DOC =
      "(Beta feature: use with caution) Use Google's New Storage Write API for data streaming.";
  private static final ConfigDef.Type USE_CREDENTIALS_PROJECT_ID_TYPE = ConfigDef.Type.BOOLEAN;
  private static final ConfigDef.Importance USE_CREDENTIALS_PROJECT_ID_IMPORTANCE =
      ConfigDef.Importance.MEDIUM;
  private static final String USE_CREDENTIALS_PROJECT_ID_DOC =
      "If true, clients use the project ID from the credentials JSON and tables use the connector's "
          + "'project' parameter. If false (default), clients use the connector's project parameter and "
          + "tables use the client project.";
  private static final ConfigDef.Type ENABLE_BATCH_MODE_TYPE = ConfigDef.Type.BOOLEAN;
  private static final ConfigDef.Importance ENABLE_BATCH_MODE_IMPORTANCE = ConfigDef.Importance.LOW;
  private static final String ENABLE_BATCH_MODE_DOC =
      "Use Google's New Storage Write API with batch mode";
  private static final ConfigDef.Type COMMIT_INTERVAL_SEC_TYPE = ConfigDef.Type.INT;
  private static final Integer COMMIT_INTERVAL_SEC_DEFAULT = 60;
  private static final ConfigDef.Validator COMMIT_INTERVAL_VALIDATOR =
      ConfigDef.Range.between(15, 14400); // currently allows 15 sec -> 4 hours
  private static final ConfigDef.Importance COMMIT_INTERVAL_SEC_IMPORTANCE =
      ConfigDef.Importance.LOW;
  private static final String COMMIT_INTERVAL_SEC_DOC =
      "The interval, in seconds, in which to attempt to commit streamed records.";
  private static final ConfigDef.Type DELETE_ENABLED_TYPE = ConfigDef.Type.BOOLEAN;
  private static final ConfigDef.Importance DELETE_ENABLED_IMPORTANCE = ConfigDef.Importance.LOW;
  private static final String DELETE_ENABLED_DOC =
      "Enable delete functionality on the connector through the use of record keys, intermediate "
          + "tables, and periodic merge flushes. A delete will be performed when a record with a null "
          + "value (i.e., a tombstone record) is read.";
  private static final ConfigDef.Type INTERMEDIATE_TABLE_SUFFIX_TYPE = ConfigDef.Type.STRING;
  private static final ConfigDef.Validator INTERMEDIATE_TABLE_SUFFIX_VALIDATOR =
      new ConfigDef.NonEmptyString();
  private static final ConfigDef.Importance INTERMEDIATE_TABLE_SUFFIX_IMPORTANCE =
      ConfigDef.Importance.LOW;
  private static final String INTERMEDIATE_TABLE_SUFFIX_DOC =
      "A suffix that will be appended to the names of destination tables to create the names for "
          + "the corresponding intermediate tables. Multiple intermediate tables may be created for a "
          + "single destination table, but their names will always start with the name of the "
          + "destination table, followed by this suffix, and possibly followed by an additional "
          + "suffix.";
  private static final ConfigDef.Type MERGE_INTERVAL_MS_TYPE = ConfigDef.Type.LONG;
  private static final ConfigDef.Validator MERGE_INTERVAL_MS_VALIDATOR =
      ConfigDef.LambdaValidator.with(
          (name, value) -> {
            if (value == null) {
              return;
            }
            long parsedValue = (long) ConfigDef.parseType(name, value, MERGE_INTERVAL_MS_TYPE);

            if (parsedValue < 10000 && parsedValue != -1) {
              throw new ConfigException(
                  name,
                  value,
                  "Value must be either -1 to disable, or at least 10000 (10 seconds).");
            }
          },
          () -> "Either -1 to disable or a value of at least 10000 (10 seconds) to enable");
  private static final ConfigDef.Importance MERGE_INTERVAL_MS_IMPORTANCE = ConfigDef.Importance.LOW;
  private static final String MERGE_INTERVAL_MS_DOC =
      "How often (in milliseconds) to perform a merge flush, if upsert/delete is enabled. Can be set to -1"
          + " to disable periodic flushing , otherwise the value should be at least 10000 (10 seconds) Either "
          + MERGE_INTERVAL_MS_CONFIG
          + " or "
          + MERGE_RECORDS_THRESHOLD_CONFIG
          + "or both must be enabled";
  private static final ConfigDef.Type MERGE_RECORDS_THRESHOLD_TYPE = ConfigDef.Type.LONG;
  private static final ConfigDef.Validator MERGE_RECORDS_THRESHOLD_VALIDATOR =
      ConfigDef.LambdaValidator.with(
          (name, value) -> {
            if (value == null) {
              return;
            }
            long parsedValue =
                (long) ConfigDef.parseType(name, value, MERGE_RECORDS_THRESHOLD_TYPE);

            if (parsedValue == 0) {
              throw new ConfigException(name, value, "Cannot be zero");
            } else if (parsedValue < -1) {
              throw new ConfigException(name, value, "Cannot be less than -1");
            }
          },
          () -> "Either a positive integer or -1 to disable throughput-based merging");
  private static final ConfigDef.Importance MERGE_RECORDS_THRESHOLD_IMPORTANCE =
      ConfigDef.Importance.LOW;
  private static final String MERGE_RECORDS_THRESHOLD_DOC =
      "How many records to write to an intermediate table before performing a merge flush, if "
          + "upsert/delete is enabled. Can be set to -1 to disable record count-based flushing. Either "
          + MERGE_INTERVAL_MS_CONFIG
          + " or "
          + MERGE_RECORDS_THRESHOLD_CONFIG
          + ", or both must be enabled.";
  private static final ConfigDef.Type THREAD_POOL_SIZE_TYPE = ConfigDef.Type.INT;
  private static final ConfigDef.Validator THREAD_POOL_SIZE_VALIDATOR = ConfigDef.Range.atLeast(1);
  private static final ConfigDef.Importance THREAD_POOL_SIZE_IMPORTANCE =
      ConfigDef.Importance.MEDIUM;
  private static final String THREAD_POOL_SIZE_DOC =
      "The size of the BigQuery write thread pool. This establishes the maximum number of "
          + "concurrent writes to BigQuery.";
  private static final ConfigDef.Type QUEUE_SIZE_TYPE = ConfigDef.Type.LONG;
  private static final ConfigDef.Validator QUEUE_SIZE_VALIDATOR =
      new ConfigDef.Validator() {
        ConfigDef.Range range = ConfigDef.Range.atLeast(5);

        @Override
        public void ensureValid(String name, Object value) {
          if (value != null) {
            String txt = value.toString().trim();
            if (txt.equals("-1")) {
              return;
            }
            // TODO at next major version change this to: range.ensureValid(name, value);
            // beginning of block that TODO replaces
            try {
              long qsize = Long.parseLong(txt);
              if (qsize < 5) {
                logger.warn(
                    "minimum queue size ({}) is now 5.  The requested size of {} and been changed to 5",
                    QUEUE_SIZE_CONFIG,
                    txt);
              }
              return;
            } catch (NumberFormatException e) {
              throw new ConfigException(String.format("'%s' must be %s", name, toString()));
            }
            // end of block that TODO replaces
          }
          throw new ConfigException(String.format("'%s' must be %s", name, toString()));
        }

        @Override
        public String toString() {
          return "-1 or " + range.toString();
        }
      };

  private static final ConfigDef.Importance QUEUE_SIZE_IMPORTANCE = ConfigDef.Importance.HIGH;
  private static final String QUEUE_SIZE_DOC =
      "The maximum size (or -1 for no maximum size) of the worker queue for bigQuery write "
          + "requests before all topics are paused. This is a soft limit; the size of the queue can "
          + "go over this before topics are paused. All topics will be resumed once a flush is "
          + "requested or the size of the queue drops under half of the maximum size.";
  private static final ConfigDef.Type BIGQUERY_RETRY_TYPE = ConfigDef.Type.INT;
  private static final ConfigDef.Validator BIGQUERY_RETRY_VALIDATOR = ConfigDef.Range.atLeast(0);
  private static final ConfigDef.Importance BIGQUERY_RETRY_IMPORTANCE = ConfigDef.Importance.MEDIUM;
  private static final String BIGQUERY_RETRY_DOC =
      "The number of retry attempts that will be made per BigQuery request that fails with a "
          + "backend error or a quota exceeded error. "
          + "For GCS batch load(enableBatchLoad): upper bound, but retries may be cut short if the exponential "
          + "backoff (starting at bigQueryRetryWait) exceeds the retry budget. "
          + "For other writers (direct BigQuery, Storage API): used as a fixed retry count.";
  private static final ConfigDef.Type BIGQUERY_RETRY_WAIT_CONFIG_TYPE = ConfigDef.Type.LONG;
  private static final ConfigDef.Validator BIGQUERY_RETRY_WAIT_VALIDATOR =
      ConfigDef.Range.atLeast(0);
  private static final ConfigDef.Importance BIGQUERY_RETRY_WAIT_IMPORTANCE =
      ConfigDef.Importance.MEDIUM;
  private static final String BIGQUERY_RETRY_WAIT_DOC =
      "The minimum amount of time, in milliseconds, to wait between BigQuery backend or quota "
          + "exceeded error retry attempts. "
          + "For GCS batch load(see enableBatchLoad): base delay for exponential backoff with jitter (capped at 10s). "
          + "For other writers: constant wait time between retries.";
  private static final ConfigDef.Type ALLOW_CONCURRENT_SCHEMA_UPDATES_TYPE = ConfigDef.Type.BOOLEAN;
  private static final ConfigDef.Importance ALLOW_CONCURRENT_SCHEMA_UPDATES_IMPORTANCE =
      ConfigDef.Importance.MEDIUM;
  private static final String ALLOW_CONCURRENT_SCHEMA_UPDATES_DOC =
      "When true, enables a retry-and-reconcile path for schema updates to handle concurrent schema "
          + "changes from multiple connector instances writing to the same BigQuery table. On a schema "
          + "update failure, the connector waits concurrentSchemaUpdateRetryWaitMs milliseconds, "
          + "re-reads the table schema from BigQuery, and checks whether it is already compatible with "
          + "the current batch. Default false (disabled).";
  private static final ConfigDef.Type CONCURRENT_SCHEMA_UPDATE_RETRY_WAIT_MS_TYPE =
      ConfigDef.Type.LONG;
  private static final ConfigDef.Validator CONCURRENT_SCHEMA_UPDATE_RETRY_WAIT_MS_VALIDATOR =
      ConfigDef.Range.between(0, 300_000);
  private static final ConfigDef.Importance CONCURRENT_SCHEMA_UPDATE_RETRY_WAIT_MS_IMPORTANCE =
      ConfigDef.Importance.MEDIUM;
  private static final String CONCURRENT_SCHEMA_UPDATE_RETRY_WAIT_MS_DOC =
      "Milliseconds to wait between each retry attempt when mediateConcurrentSchemaUpdates is true. "
          + "After a failed schema update, the connector waits this long before re-reading the BigQuery "
          + "table schema and retrying. Applied before every attempt, including the first. "
          + "Must be between 0 and 300000 (5 minutes). Default 10000. "
          + "WARNING: BigQuery allows at most 5 table metadata update requests per 10 seconds per table. "
          + "Setting this value too low across multiple connector instances may exhaust that quota and cause repeated failures.";
  private static final ConfigDef.Type CONCURRENT_SCHEMA_UPDATE_MAX_RETRIES_TYPE =
      ConfigDef.Type.INT;
  private static final ConfigDef.Validator CONCURRENT_SCHEMA_UPDATE_MAX_RETRIES_VALIDATOR =
      ConfigDef.Range.atLeast(1);
  private static final ConfigDef.Importance CONCURRENT_SCHEMA_UPDATE_MAX_RETRIES_IMPORTANCE =
      ConfigDef.Importance.MEDIUM;
  private static final String CONCURRENT_SCHEMA_UPDATE_MAX_RETRIES_DOC =
      "Maximum number of retry attempts for schema updates when mediateConcurrentSchemaUpdates is true. "
          + "Before each attempt the connector waits concurrentSchemaUpdateRetryWaitMs milliseconds, "
          + "re-reads the BigQuery table schema, and checks whether it is already compatible. "
          + "Must be at least 1. Default 3.";
  private static final ConfigDef.Type BIGQUERY_MESSAGE_TIME_PARTITIONING_CONFIG_TYPE =
      ConfigDef.Type.BOOLEAN;
  private static final ConfigDef.Importance BIGQUERY_MESSAGE_TIME_PARTITIONING_IMPORTANCE =
      ConfigDef.Importance.HIGH;
  private static final String BIGQUERY_MESSAGE_TIME_PARTITIONING_DOC =
      "Whether or not to use the message time when inserting records. "
          + "Default uses the connector processing time.";
  private static final ConfigDef.Type BIGQUERY_PARTITION_DECORATOR_CONFIG_TYPE =
      ConfigDef.Type.BOOLEAN;
  private static final ConfigDef.Importance BIGQUERY_PARTITION_DECORATOR_IMPORTANCE =
      ConfigDef.Importance.HIGH;
  private static final String BIGQUERY_PARTITION_DECORATOR_DOC =
      "Whether or not to append partition decorator to BigQuery table name when inserting records. "
          + "When enabled, a suffix is added to table names (e.g., table$yyyyMMdd); when disabled, raw table names are used. "
          + "Partition decorators are not supported when using Storage Write API batch mode (enableBatchMode=true).";
  private static final ConfigDef.Type BIGQUERY_TIMESTAMP_PARTITION_FIELD_NAME_TYPE =
      ConfigDef.Type.STRING;
  private static final String BIGQUERY_TIMESTAMP_PARTITION_FIELD_NAME_DEFAULT = null;
  private static final ConfigDef.Validator BIGQUERY_TIMESTAMP_PARTITION_FIELD_NAME_VALIDATOR =
      new ConfigDef.NonEmptyString();
  private static final ConfigDef.Importance BIGQUERY_TIMESTAMP_PARTITION_FIELD_NAME_IMPORTANCE =
      ConfigDef.Importance.LOW;
  private static final String BIGQUERY_TIMESTAMP_PARTITION_FIELD_NAME_DOC =
      "The name of the field in the value that contains the timestamp to partition by in BigQuery"
          + " and enable timestamp partitioning for each table. Leave this configuration blank,"
          + " to enable ingestion time partitioning for each table.";
  private static final ConfigDef.Type BIGQUERY_CLUSTERING_FIELD_NAMES_TYPE = ConfigDef.Type.LIST;
  private static final List<String> BIGQUERY_CLUSTERING_FIELD_NAMES_DEFAULT = null;
  private static final ConfigDef.Validator BIGQUERY_CLUSTERING_FIELD_NAMES_VALIDATOR =
      new ConfigDef.Validator() {
        @Override
        public void ensureValid(String name, Object value) {
          if (value == null) {
            return;
          }

          @SuppressWarnings("unchecked")
          List<String> parsedValue = (List<String>) value;
          if (parsedValue.size() > 4) {
            throw new ConfigException(
                name, value, "You may only specify up to four clustering field names.");
          }
        }

        @Override
        public String toString() {
          return "Up to four clustering field names";
        }
      };
  private static final ConfigDef.Importance BIGQUERY_CLUSTERING_FIELD_NAMES_IMPORTANCE =
      ConfigDef.Importance.LOW;
  private static final String BIGQUERY_CLUSTERING_FIELD_NAMES_DOC =
      "List of fields on which data should be clustered by in BigQuery, separated by commas";
  private static final ConfigDef.Type CONVERT_DEBEZIUM_TIMESTAMP_TO_INTEGER_TYPE =
      ConfigDef.Type.BOOLEAN;
  private static final Boolean CONVERT_DEBEZIUM_TIMESTAMP_TO_INTEGER_DEFAULT = false;
  private static final ConfigDef.Importance CONVERT_DEBEZIUM_TIMESTAMP_TO_INTEGER_IMPORTANCE =
      ConfigDef.Importance.MEDIUM;
  private static final ConfigDef.Type USE_AVRO_TEMPORAL_LOGICAL_TYPES_TYPE = ConfigDef.Type.BOOLEAN;
  private static final Boolean USE_AVRO_TEMPORAL_LOGICAL_TYPES_DEFAULT = false;
  private static final ConfigDef.Importance USE_AVRO_TEMPORAL_LOGICAL_TYPES_IMPORTANCE =
      ConfigDef.Importance.MEDIUM;
  private static final String USE_AVRO_TEMPORAL_LOGICAL_TYPES_DOC =
      "Controls whether Avro temporal logical types introduced after Avro 1.12.1 (timestamp-micros, "
          + "timestamp-nanos, time-micros, local-timestamp-millis, local-timestamp-micros, "
          + "local-timestamp-nanos) are converted to their corresponding BigQuery types (TIMESTAMP, TIME, "
          + "DATETIME) rather than being left as plain INTEGER. Disabled by default to preserve existing "
          + "table schemas; enabling this for a topic whose BigQuery table already has these fields as "
          + "INTEGER will require a manual schema migration, since BigQuery does not support in-place column "
          + "type changes.";
  private static final ConfigDef.Type CONVERT_DEBEZIUM_TIMESTAMP_TO_DATETIME_TYPE =
      ConfigDef.Type.BOOLEAN;
  private static final Boolean CONVERT_DEBEZIUM_TIMESTAMP_TO_DATETIME_DEFAULT = false;
  private static final ConfigDef.Importance CONVERT_DEBEZIUM_TIMESTAMP_TO_DATETIME_IMPORTANCE =
      ConfigDef.Importance.MEDIUM;
  private static final String CONVERT_DEBEZIUM_TIMESTAMP_TO_DATETIME_DOC =
      "Controls whether Debezium io.debezium.time.Timestamp and io.debezium.time.MicroTimestamp "
          + "fields are converted to BigQuery DATETIME rather than TIMESTAMP. DATETIME preserves "
          + "timezone-agnostic local time from the source. Disabled by default to preserve existing "
          + "table schemas; enabling this for a topic whose BigQuery table already has these fields as "
          + "TIMESTAMP will require a manual schema migration, since BigQuery does not support in-place "
          + "column type changes. Cannot be true when convertDebeziumTimestampToInteger is true.";
  private static final ConfigDef.Type TIME_PARTITIONING_TYPE_TYPE = ConfigDef.Type.STRING;
  private static final ConfigDef.Importance TIME_PARTITIONING_TYPE_IMPORTANCE =
      ConfigDef.Importance.LOW;
  private static final List<String> TIME_PARTITIONING_TYPES =
      Stream.concat(
              Stream.of(TimePartitioning.Type.values()).map(TimePartitioning.Type::name),
              Stream.of(TIME_PARTITIONING_TYPE_NONE))
          .collect(Collectors.toList());
  private static final String TIME_PARTITIONING_TYPE_DOC =
      "The time partitioning type to use when creating tables, or '"
          + TIME_PARTITIONING_TYPE_NONE
          + "' to create non-partitioned tables. "
          + "Existing tables will not be altered to use this partitioning type.";
  private static final ConfigDef.Type BIGQUERY_PARTITION_EXPIRATION_TYPE = ConfigDef.Type.LONG;
  private static final String BIGQUERY_PARTITION_EXPIRATION_DEFAULT = null;
  private static final ConfigDef.Validator BIGQUERY_PARTITION_EXPIRATION_VALIDATOR =
      new ConfigDef.Validator() {
        @Override
        public void ensureValid(String name, Object value) {
          if (value != null) {
            ConfigDef.Range.atLeast(1).ensureValid(name, value);
          }
        }

        @Override
        public String toString() {
          return "if set the value must be at least 1";
        }
      };

  private static final ConfigDef.Importance BIGQUERY_PARTITION_EXPIRATION_IMPORTANCE =
      ConfigDef.Importance.LOW;
  private static final String BIGQUERY_PARTITION_EXPIRATION_DOC =
      "The amount of time, in milliseconds, after which partitions should be deleted from the tables this "
          + "connector creates. If this field is set, all data in partitions in this connector's tables that are "
          + "older than the specified partition expiration time will be permanently deleted. "
          + "Existing tables will not be altered to use this partition expiration time.";
  private static final ConfigDef.Type MAX_RETRIES_TYPE = ConfigDef.Type.INT;
  private static final int MAX_RETRIES_DEFAULT = 10;
  private static final ConfigDef.Validator MAX_RETRIES_VALIDATOR = ConfigDef.Range.atLeast(1);
  private static final ConfigDef.Importance MAX_RETRIES_IMPORTANCE = ConfigDef.Importance.MEDIUM;
  private static final String MAX_RETRIES_DOC =
      "The maximum number of times to retry on retriable errors before failing the task.";
  private static final ConfigDef.Type ENABLE_RETRIES_TYPE = ConfigDef.Type.BOOLEAN;
  private static final ConfigDef.Importance ENABLE_RETRIES_IMPORTANCE = ConfigDef.Importance.MEDIUM;
  private static final ConfigDef.Type IGNORE_UNKNOWN_FIELDS_TYPE = ConfigDef.Type.BOOLEAN;
  private static final ConfigDef.Importance IGNORE_UNKNOWN_FIELDS_IMPORTANCE =
      ConfigDef.Importance.LOW;
  private static final String IGNORE_UNKNOWN_FIELDS_DOC =
      "Whether fields in a record that are not present in the "
          + "BigQuery table schema should be ignored during ingestion. When enabled, unknown fields will be silently "
          + "dropped instead of causing the record to be rejected.\n";
  private static final List<MultiPropertyValidator<BigQuerySinkConfig>> MULTI_PROPERTY_VALIDATIONS;

  /**
   * This is a marker variable for methods necessary to keep original sink record metadata. These
   * methods in SinkRecord class are available only since Kafka Connect API version 3.6.
   */
  private static boolean KAFKA_CONNECT_API_POST_3_6;

  static {
    // Note that order matters here: validations are performed in the order they're added to this
    // list, and if a
    // property or any of the properties that it depends on has an error, validation for it gets
    // skipped.
    // This comes in handy for things like checking for the existence of tables, which requires
    // valid BigQuery
    // credentials. We validate those credentials before checking for tables so that we can safely
    // assume while
    // checking for those tables that the credentials are already valid.
    MULTI_PROPERTY_VALIDATIONS = new ArrayList<>();
    MULTI_PROPERTY_VALIDATIONS.add(new CredentialsValidator.BigQueryCredentialsValidator());
    MULTI_PROPERTY_VALIDATIONS.add(new CredentialsValidator.GcsCredentialsValidator());
    MULTI_PROPERTY_VALIDATIONS.add(
        new CredentialsValidator.BigQueryStorageWriteApiCredentialsValidator());
    MULTI_PROPERTY_VALIDATIONS.add(new GcsBucketValidator());
    MULTI_PROPERTY_VALIDATIONS.add(new PartitioningModeValidator());
    MULTI_PROPERTY_VALIDATIONS.add(new PartitioningTypeValidator());
    MULTI_PROPERTY_VALIDATIONS.add(new StorageWriteApiValidator());
    MULTI_PROPERTY_VALIDATIONS.add(new StorageWriteApiValidator.StorageWriteApiBatchValidator());
    MULTI_PROPERTY_VALIDATIONS.add(new UpsertDeleteValidator.UpsertValidator());
    MULTI_PROPERTY_VALIDATIONS.add(new UpsertDeleteValidator.DeleteValidator());
    MULTI_PROPERTY_VALIDATIONS.add(new KafkaKeyFieldNameValidator());
    MULTI_PROPERTY_VALIDATIONS.add(new DebeziumTimestampConversionValidator());
    // Determine if we are running under Kafak 3.6 or later
    boolean kafkaConnectApiPost36;
    try {
      MethodHandles.lookup()
          .findVirtual(SinkRecord.class, "originalTopic", MethodType.methodType(String.class));
      MethodHandles.lookup()
          .findVirtual(
              SinkRecord.class, "originalKafkaPartition", MethodType.methodType(Integer.class));
      MethodHandles.lookup()
          .findVirtual(SinkRecord.class, "originalKafkaOffset", MethodType.methodType(long.class));
      kafkaConnectApiPost36 = true;
    } catch (NoSuchMethodException | IllegalAccessException e) {
      logger.warn(
          "This connector cannot retain original topic/partition/offset fields in SinkRecord. "
              + "If these fields are mutated in upstream SMTs, they will be lost. "
              + "Upgrade to Kafka Connect 3.6 to provision reliable metadata into resulting table.",
          e);
      kafkaConnectApiPost36 = false;
    }
    KAFKA_CONNECT_API_POST_3_6 = kafkaConnectApiPost36;
  }

  protected BigQuerySinkConfig(ConfigDef config, Map<String, String> properties) {
    super(config, properties);
    logDeprecationWarnings();
  }

  public BigQuerySinkConfig(Map<String, String> properties) {
    this(getConfig(), properties);
  }

  /**
   * Sets the Kafka Post 3.6 flag. Used in testing.
   *
   * @param post36Flag the state of the flag.
   */
  @VisibleForTesting
  protected void setPost3_6Flag(boolean post36Flag) {
    KAFKA_CONNECT_API_POST_3_6 = post36Flag;
  }

  private void logDeprecationWarnings() {
    getConfig().configKeys().values().stream()
        .filter(x -> x instanceof ExtendedConfigKey)
        .map(x -> (ExtendedConfigKey) x) // an extended key
        .filter(ex -> Objects.nonNull(get(ex.name))) // has value
        .filter(ExtendedConfigKey::isDeprecated) // is deprecated
        .forEach(ex -> logger.warn("Option {}", ex.deprecated.formatted(ex.name)));
  }

  /**
   * Return the ConfigDef object used to define this config's fields.
   *
   * @return The ConfigDef object used to define this config's fields.
   */
  public static ConfigDef getConfig() {
    SinceInfo.Builder since =
        SinceInfo.builder().artifactId("kcbq-connector").groupId("com.wepay.kcbq");
    // CHECKSTYLE:OFF
    SinceInfo v2m6 = since.version("2.6.0").build().setVersionOnly();
    SinceInfo v2m7 = since.version("2.7.0").build().setVersionOnly();
    SinceInfo v2m8 = since.version("2.8.0").build().setVersionOnly();
    SinceInfo v2m10 = since.version("2.10.0").build().setVersionOnly();
    SinceInfo v2m15 = since.version("2.15.0").build().setVersionOnly();
    SinceInfo v2m16 = since.version("2.16.0").build().setVersionOnly();
    return new ConfigDef()
        .define(
            TOPICS_CONFIG,
            TOPICS_TYPE,
            TOPICS_DEFAULT,
            TOPICS_IMPORTANCE,
            TOPICS_DOC,
            TOPICS_GROUP,
            TOPICS_ORDER_IN_GROUP,
            TOPICS_WIDTH,
            TOPICS_DISPLAY)
        .define(
            TOPICS_REGEX_CONFIG,
            TOPICS_REGEX_TYPE,
            TOPICS_REGEX_DEFAULT,
            TOPICS_REGEX_IMPORTANCE,
            TOPICS_REGEX_DOC,
            TOPICS_REGEX_GROUP,
            TOPICS_REGEX_ORDER_IN_GROUP,
            TOPICS_REGEX_WIDTH,
            TOPICS_REGEX_DISPLAY)
        .define(
            ExtendedConfigKey.builder(ENABLE_BATCH_CONFIG)
                .type(ENABLE_BATCH_TYPE)
                .defaultValue(ENABLE_BATCH_DEFAULT)
                .importance(ENABLE_BATCH_IMPORTANCE)
                .documentation(ENABLE_BATCH_DOC)
                .build())
        .define(
            ExtendedConfigKey.builder(BATCH_LOAD_INTERVAL_SEC_CONFIG)
                .type(BATCH_LOAD_INTERVAL_SEC_TYPE)
                .defaultValue(BATCH_LOAD_INTERVAL_SEC_DEFAULT)
                .importance(BATCH_LOAD_INTERVAL_SEC_IMPORTANCE)
                .documentation(BATCH_LOAD_INTERVAL_SEC_DOC)
                .build())
        .define(
            ExtendedConfigKey.builder(GCS_BUCKET_NAME_CONFIG)
                .type(GCS_BUCKET_NAME_TYPE)
                .defaultValue(GCS_BUCKET_NAME_DEFAULT)
                .importance(GCS_BUCKET_NAME_IMPORTANCE)
                .documentation(GCS_BUCKET_NAME_DOC)
                .build())
        .define(
            ExtendedConfigKey.builder(GCS_FOLDER_NAME_CONFIG)
                .type(GCS_FOLDER_NAME_TYPE)
                .defaultValue(GCS_FOLDER_NAME_DEFAULT)
                .importance(GCS_FOLDER_NAME_IMPORTANCE)
                .documentation(GCS_FOLDER_NAME_DOC)
                .build())
        .define(PROJECT_CONFIG, PROJECT_TYPE, PROJECT_IMPORTANCE, PROJECT_DOC)
        .define(
            DEFAULT_DATASET_CONFIG,
            DEFAULT_DATASET_TYPE,
            DEFAULT_DATASET_DEFAULT,
            DEFAULT_DATASET_IMPORTANCE,
            DEFAULT_DATASET_DOC)
        .define(
            ExtendedConfigKey.builder(SCHEMA_RETRIEVER_CONFIG)
                .type(SCHEMA_RETRIEVER_TYPE)
                .defaultValue(SCHEMA_RETRIEVER_DEFAULT)
                .validator(new ConfigDef.NonNullValidator())
                .importance(SCHEMA_RETRIEVER_IMPORTANCE)
                .documentation(SCHEMA_RETRIEVER_DOC)
                .build())
        .define(KEYFILE_CONFIG, KEYFILE_TYPE, KEYFILE_DEFAULT, KEYFILE_IMPORTANCE, KEYFILE_DOC)
        .define(
            KEY_SOURCE_CONFIG,
            KEY_SOURCE_TYPE,
            KEY_SOURCE_DEFAULT,
            KEY_SOURCE_VALIDATOR,
            KEY_SOURCE_IMPORTANCE,
            KEY_SOURCE_DOC)
        .define(
            SANITIZE_TOPICS_CONFIG,
            SANITIZE_TOPICS_TYPE,
            SANITIZE_TOPICS_DEFAULT,
            SANITIZE_TOPICS_IMPORTANCE,
            SANITIZE_TOPICS_DOC)
        .define(
            TOPIC2TABLE_MAP_CONFIG,
            TOPIC2TABLE_MAP_TYPE,
            TOPIC2TABLE_MAP_DEFAULT,
            TOPIC2TABLE_MAP_VALIDATOR,
            TOPIC2TABLE_MAP_IMPORTANCE,
            TOPIC2TABLE_MAP_DOC)
        .define(
            SANITIZE_FIELD_NAME_CONFIG,
            SANITIZE_FIELD_NAME_TYPE,
            SANITIZE_FIELD_NAME_DEFAULT,
            SANITIZE_FIELD_NAME_IMPORTANCE,
            SANITIZE_FIELD_NAME_DOC)
        .define(
            TRACK_PUT_ATTEMPTS_CONFIG,
            TRACK_PUT_ATTEMPTS_TYPE,
            TRACK_PUT_ATTEMPTS_DEFAULT,
            TRACK_PUT_ATTEMPTS_IMPORTANCE,
            TRACK_PUT_ATTEMPTS_DOC)
        .define(
            KAFKA_KEY_FIELD_NAME_CONFIG,
            KAFKA_KEY_FIELD_NAME_TYPE,
            KAFKA_KEY_FIELD_NAME_DEFAULT,
            KAFKA_KEY_FIELD_NAME_IMPORTANCE,
            KAFKA_KEY_FIELD_NAME_DOC)
        .define(
            KAFKA_DATA_FIELD_NAME_CONFIG,
            KAFKA_DATA_FIELD_NAME_TYPE,
            KAFKA_DATA_FIELD_NAME_DEFAULT,
            KAFKA_DATA_FIELD_NAME_VALIDATOR,
            KAFKA_DATA_FIELD_NAME_IMPORTANCE,
            KAFKA_DATA_FIELD_NAME_DOC)
        .define(
            AVRO_DATA_CACHE_SIZE_CONFIG,
            AVRO_DATA_CACHE_SIZE_TYPE,
            AVRO_DATA_CACHE_SIZE_DEFAULT,
            AVRO_DATA_CACHE_SIZE_VALIDATOR,
            AVRO_DATA_CACHE_SIZE_IMPORTANCE,
            AVRO_DATA_CACHE_SIZE_DOC)
        .define(
            ALL_BQ_FIELDS_NULLABLE_CONFIG,
            ALL_BQ_FIELDS_NULLABLE_TYPE,
            ALL_BQ_FIELDS_NULLABLE_DEFAULT,
            ALL_BQ_FIELDS_NULLABLE_IMPORTANCE,
            ALL_BQ_FIELDS_NULLABLE_DOC)
        .define(
            CONVERT_DOUBLE_SPECIAL_VALUES_CONFIG,
            CONVERT_DOUBLE_SPECIAL_VALUES_TYPE,
            CONVERT_DOUBLE_SPECIAL_VALUES_DEFAULT,
            CONVERT_DOUBLE_SPECIAL_VALUES_IMPORTANCE,
            CONVERT_DOUBLE_SPECIAL_VALUES_DOC)
        .define(
            TABLE_CREATE_CONFIG,
            TABLE_CREATE_TYPE,
            TABLE_CREATE_DEFAULT,
            TABLE_CREATE_IMPORTANCE,
            TABLE_CREATE_DOC)
        .define(
            ExtendedConfigKey.builder(AUTO_CREATE_BUCKET_CONFIG)
                .type(AUTO_CREATE_BUCKET_TYPE)
                .defaultValue(AUTO_CREATE_BUCKET_DEFAULT)
                .importance(AUTO_CREATE_BUCKET_IMPORTANCE)
                .documentation(AUTO_CREATE_BUCKET_DOC)
                .build())
        .define(
            ALLOW_NEW_BIGQUERY_FIELDS_CONFIG,
            ALLOW_NEW_BIGQUERY_FIELDS_TYPE,
            ALLOW_NEW_BIGQUERY_FIELDS_DEFAULT,
            ALLOW_NEW_BIGQUERY_FIELDS_IMPORTANCE,
            ALLOW_NEW_BIGQUERY_FIELDS_DOC)
        .define(
            ALLOW_BIGQUERY_REQUIRED_FIELD_RELAXATION_CONFIG,
            ALLOW_BIGQUERY_REQUIRED_FIELD_RELAXATION_TYPE,
            ALLOW_BIGQUERY_REQUIRED_FIELD_RELAXATION_DEFAULT,
            ALLOW_BIGQUERY_REQUIRED_FIELD_RELAXATION_IMPORTANCE,
            ALLOW_BIGQUERY_REQUIRED_FIELD_RELAXATION_DOC)
        .define(
            ALLOW_SCHEMA_UNIONIZATION_CONFIG,
            ALLOW_SCHEMA_UNIONIZATION_TYPE,
            ALLOW_SCHEMA_UNIONIZATION_DEFAULT,
            ALLOW_SCHEMA_UNIONIZATION_IMPORTANCE,
            ALLOW_SCHEMA_UNIONIZATION_DOC)
        .define(
            new ConfigKeyBuilder<>(UPSERT_ENABLED_CONFIG)
                .type(UPSERT_ENABLED_TYPE)
                .defaultValue(UPSERT_ENABLED_DEFAULT)
                .importance(UPSERT_ENABLED_IMPORTANCE)
                .documentation(UPSERT_ENABLED_DOC)
                .dependents(
                    INTERMEDIATE_TABLE_SUFFIX_CONFIG,
                    USE_STORAGE_WRITE_API_CONFIG,
                    MERGE_INTERVAL_MS_CONFIG,
                    KAFKA_KEY_FIELD_NAME_CONFIG)
                .build())
        .define(
            new ConfigKeyBuilder<>(DELETE_ENABLED_CONFIG)
                .type(DELETE_ENABLED_TYPE)
                .defaultValue(DELETE_ENABLED_DEFAULT)
                .importance(DELETE_ENABLED_IMPORTANCE)
                .documentation(DELETE_ENABLED_DOC)
                .dependents(
                    INTERMEDIATE_TABLE_SUFFIX_CONFIG,
                    USE_STORAGE_WRITE_API_CONFIG,
                    MERGE_INTERVAL_MS_CONFIG,
                    KAFKA_KEY_FIELD_NAME_CONFIG)
                .build())
        .define(
            ExtendedConfigKey.builder(TABLE_MAX_STALENESS_CONFIG)
                .type(TABLE_MAX_STALENESS_TYPE)
                .defaultValue(TABLE_MAX_STALENESS_DEFAULT)
                .validator(TABLE_MAX_STALENESS_VALIDATOR)
                .importance(TABLE_MAX_STALENESS_IMPORTANCE)
                .documentation(TABLE_MAX_STALENESS_DOC)
                .since(v2m16)
                .build())
        .define(
            ExtendedConfigKey.builder(IS_CDC_ENABLED_CONFIG)
                .type(IS_CDC_ENABLED_TYPE)
                .defaultValue(IS_CDC_ENABLED_DEFAULT)
                .importance(IS_CDC_ENABLED_IMPORTANCE)
                .documentation(IS_CDC_ENABLED_DOC)
                .since(v2m16)
                .build())
        .define(
            ExtendedConfigKey.builder(CONFIG_PRESET_CONFIG)
                .type(CONFIG_PRESET_TYPE)
                .defaultValue(CONFIG_PRESET_DEFAULT)
                .importance(CONFIG_PRESET_IMPORTANCE)
                .documentation(CONFIG_PRESET_DOC)
                .since(v2m16)
                .build())
        .define(
            INTERMEDIATE_TABLE_SUFFIX_CONFIG,
            INTERMEDIATE_TABLE_SUFFIX_TYPE,
            INTERMEDIATE_TABLE_SUFFIX_DEFAULT,
            INTERMEDIATE_TABLE_SUFFIX_VALIDATOR,
            INTERMEDIATE_TABLE_SUFFIX_IMPORTANCE,
            INTERMEDIATE_TABLE_SUFFIX_DOC)
        .define(
            MERGE_INTERVAL_MS_CONFIG,
            MERGE_INTERVAL_MS_TYPE,
            MERGE_INTERVAL_MS_DEFAULT,
            MERGE_INTERVAL_MS_VALIDATOR,
            MERGE_INTERVAL_MS_IMPORTANCE,
            MERGE_INTERVAL_MS_DOC)
        .define(
            MERGE_RECORDS_THRESHOLD_CONFIG,
            MERGE_RECORDS_THRESHOLD_TYPE,
            MERGE_RECORDS_THRESHOLD_DEFAULT,
            MERGE_RECORDS_THRESHOLD_VALIDATOR,
            MERGE_RECORDS_THRESHOLD_IMPORTANCE,
            MERGE_RECORDS_THRESHOLD_DOC)
        .define(
            THREAD_POOL_SIZE_CONFIG,
            THREAD_POOL_SIZE_TYPE,
            THREAD_POOL_SIZE_DEFAULT,
            THREAD_POOL_SIZE_VALIDATOR,
            THREAD_POOL_SIZE_IMPORTANCE,
            THREAD_POOL_SIZE_DOC)
        .define(
            QUEUE_SIZE_CONFIG,
            QUEUE_SIZE_TYPE,
            QUEUE_SIZE_DEFAULT,
            QUEUE_SIZE_VALIDATOR,
            QUEUE_SIZE_IMPORTANCE,
            QUEUE_SIZE_DOC)
        .define(
            BIGQUERY_RETRY_CONFIG,
            BIGQUERY_RETRY_TYPE,
            BIGQUERY_RETRY_DEFAULT,
            BIGQUERY_RETRY_VALIDATOR,
            BIGQUERY_RETRY_IMPORTANCE,
            BIGQUERY_RETRY_DOC)
        .define(
            BIGQUERY_RETRY_WAIT_CONFIG,
            BIGQUERY_RETRY_WAIT_CONFIG_TYPE,
            BIGQUERY_RETRY_WAIT_DEFAULT,
            BIGQUERY_RETRY_WAIT_VALIDATOR,
            BIGQUERY_RETRY_WAIT_IMPORTANCE,
            BIGQUERY_RETRY_WAIT_DOC)
        .define(
            MEDIATE_CONCURRENT_SCHEMA_UPDATES_CONFIG,
            ALLOW_CONCURRENT_SCHEMA_UPDATES_TYPE,
            ALLOW_CONCURRENT_SCHEMA_UPDATES_DEFAULT,
            ALLOW_CONCURRENT_SCHEMA_UPDATES_IMPORTANCE,
            ALLOW_CONCURRENT_SCHEMA_UPDATES_DOC)
        .define(
            CONCURRENT_SCHEMA_UPDATE_RETRY_WAIT_MS_CONFIG,
            CONCURRENT_SCHEMA_UPDATE_RETRY_WAIT_MS_TYPE,
            CONCURRENT_SCHEMA_UPDATE_RETRY_WAIT_MS_DEFAULT,
            CONCURRENT_SCHEMA_UPDATE_RETRY_WAIT_MS_VALIDATOR,
            CONCURRENT_SCHEMA_UPDATE_RETRY_WAIT_MS_IMPORTANCE,
            CONCURRENT_SCHEMA_UPDATE_RETRY_WAIT_MS_DOC)
        .define(
            CONCURRENT_SCHEMA_UPDATE_MAX_RETRIES_CONFIG,
            CONCURRENT_SCHEMA_UPDATE_MAX_RETRIES_TYPE,
            CONCURRENT_SCHEMA_UPDATE_MAX_RETRIES_DEFAULT,
            CONCURRENT_SCHEMA_UPDATE_MAX_RETRIES_VALIDATOR,
            CONCURRENT_SCHEMA_UPDATE_MAX_RETRIES_IMPORTANCE,
            CONCURRENT_SCHEMA_UPDATE_MAX_RETRIES_DOC)
        .define(
            BIGQUERY_MESSAGE_TIME_PARTITIONING_CONFIG,
            BIGQUERY_MESSAGE_TIME_PARTITIONING_CONFIG_TYPE,
            BIGQUERY_MESSAGE_TIME_PARTITIONING_DEFAULT,
            BIGQUERY_MESSAGE_TIME_PARTITIONING_IMPORTANCE,
            BIGQUERY_MESSAGE_TIME_PARTITIONING_DOC)
        .define(
            ExtendedConfigKey.builder(BIGQUERY_PARTITION_DECORATOR_CONFIG)
                .type(BIGQUERY_PARTITION_DECORATOR_CONFIG_TYPE)
                .defaultValue(BIGQUERY_PARTITION_DECORATOR_DEFAULT)
                .importance(BIGQUERY_PARTITION_DECORATOR_IMPORTANCE)
                .documentation(BIGQUERY_PARTITION_DECORATOR_DOC)
                .dependents(ENABLE_BATCH_MODE_CONFIG)
                .build())
        .define(
            BIGQUERY_TIMESTAMP_PARTITION_FIELD_NAME_CONFIG,
            BIGQUERY_TIMESTAMP_PARTITION_FIELD_NAME_TYPE,
            BIGQUERY_TIMESTAMP_PARTITION_FIELD_NAME_DEFAULT,
            BIGQUERY_TIMESTAMP_PARTITION_FIELD_NAME_VALIDATOR,
            BIGQUERY_TIMESTAMP_PARTITION_FIELD_NAME_IMPORTANCE,
            BIGQUERY_TIMESTAMP_PARTITION_FIELD_NAME_DOC)
        .define(
            BIGQUERY_CLUSTERING_FIELD_NAMES_CONFIG,
            BIGQUERY_CLUSTERING_FIELD_NAMES_TYPE,
            BIGQUERY_CLUSTERING_FIELD_NAMES_DEFAULT,
            BIGQUERY_CLUSTERING_FIELD_NAMES_VALIDATOR,
            BIGQUERY_CLUSTERING_FIELD_NAMES_IMPORTANCE,
            BIGQUERY_CLUSTERING_FIELD_NAMES_DOC)
        .define(
            new ConfigKeyBuilder<>(TIME_PARTITIONING_TYPE_CONFIG)
                .type(TIME_PARTITIONING_TYPE_TYPE)
                .defaultValue(TIME_PARTITIONING_TYPE_DEFAULT)
                .validator(
                    new ConfigDef.Validator() {
                      @Override
                      public void ensureValid(String name, Object value) {
                        if (value == null) {
                          return;
                        }
                        String[] validStrings =
                            TIME_PARTITIONING_TYPES.stream()
                                .map(String::toLowerCase)
                                .toArray(String[]::new);
                        String lowercaseValue = ((String) value).toLowerCase();
                        ConfigDef.ValidString.in(validStrings).ensureValid(name, lowercaseValue);
                      }

                      @Override
                      public String toString() {
                        return TIME_PARTITIONING_TYPES.stream()
                            .map(String::toLowerCase)
                            .collect(Collectors.joining(", "));
                      }
                    })
                .importance(TIME_PARTITIONING_TYPE_IMPORTANCE)
                .documentation(TIME_PARTITIONING_TYPE_DOC)
                .recommender(
                    new ConfigDef.Recommender() {
                      @Override
                      public List<Object> validValues(String s, Map<String, Object> map) {
                        // Construct a new list to transform from List<String> to List<Object>
                        return new ArrayList<>(TIME_PARTITIONING_TYPES);
                      }

                      @Override
                      public boolean visible(String s, Map<String, Object> map) {
                        return true;
                      }
                    })
                .build())
        .define(
            BIGQUERY_PARTITION_EXPIRATION_CONFIG,
            BIGQUERY_PARTITION_EXPIRATION_TYPE,
            BIGQUERY_PARTITION_EXPIRATION_DEFAULT,
            BIGQUERY_PARTITION_EXPIRATION_VALIDATOR,
            BIGQUERY_PARTITION_EXPIRATION_IMPORTANCE,
            BIGQUERY_PARTITION_EXPIRATION_DOC)
        .define(
            ExtendedConfigKey.builder(USE_STORAGE_WRITE_API_CONFIG)
                .type(USE_STORAGE_WRITE_API_TYPE)
                .defaultValue(USE_STORAGE_WRITE_API_DEFAULT)
                .importance(USE_STORAGE_WRITE_API_IMPORTANCE)
                .documentation(USE_STORAGE_WRITE_API_DOC)
                .dependents(COMMIT_INTERVAL_SEC_CONFIG, ENABLE_BATCH_MODE_CONFIG)
                .since(v2m6)
                .build())
        .define(
            ExtendedConfigKey.builder(USE_CREDENTIALS_PROJECT_ID_CONFIG)
                .type(USE_CREDENTIALS_PROJECT_ID_TYPE)
                .defaultValue(USE_CREDENTIALS_PROJECT_ID_DEFAULT)
                .importance(USE_CREDENTIALS_PROJECT_ID_IMPORTANCE)
                .documentation(USE_CREDENTIALS_PROJECT_ID_DOC)
                .since(v2m7)
                .build())
        .define(
            ExtendedConfigKey.builder(ENABLE_BATCH_MODE_CONFIG)
                .type(ENABLE_BATCH_MODE_TYPE)
                .defaultValue(ENABLE_BATCH_MODE_DEFAULT)
                .importance(ENABLE_BATCH_MODE_IMPORTANCE)
                .documentation(ENABLE_BATCH_MODE_DOC)
                .since(v2m6)
                .build())
        .define(
            ExtendedConfigKey.builder(COMMIT_INTERVAL_SEC_CONFIG)
                .type(COMMIT_INTERVAL_SEC_TYPE)
                .defaultValue(COMMIT_INTERVAL_SEC_DEFAULT)
                .validator(COMMIT_INTERVAL_VALIDATOR)
                .importance(COMMIT_INTERVAL_SEC_IMPORTANCE)
                .documentation(COMMIT_INTERVAL_SEC_DOC)
                .since(v2m6)
                .build())
        .define(
            MAX_RETRIES_CONFIG,
            MAX_RETRIES_TYPE,
            MAX_RETRIES_DEFAULT,
            MAX_RETRIES_VALIDATOR,
            MAX_RETRIES_IMPORTANCE,
            MAX_RETRIES_DOC)
        .define(
            ExtendedConfigKey.builder(IGNORE_UNKNOWN_FIELDS_CONFIG)
                .type(IGNORE_UNKNOWN_FIELDS_TYPE)
                .defaultValue(IGNORE_UNKNOWN_FIELDS_DEFAULT)
                .importance(IGNORE_UNKNOWN_FIELDS_IMPORTANCE)
                .documentation(IGNORE_UNKNOWN_FIELDS_DOC)
                .since(v2m10)
                .build())
        .defineInternal(
            ENABLE_RETRIES_CONFIG,
            ENABLE_RETRIES_TYPE,
            ENABLE_RETRIES_DEFAULT,
            ENABLE_RETRIES_IMPORTANCE)
        .defineInternal(
            CONVERT_DEBEZIUM_TIMESTAMP_TO_INTEGER_CONFIG,
            CONVERT_DEBEZIUM_TIMESTAMP_TO_INTEGER_TYPE,
            CONVERT_DEBEZIUM_TIMESTAMP_TO_INTEGER_DEFAULT,
            CONVERT_DEBEZIUM_TIMESTAMP_TO_INTEGER_IMPORTANCE)
        .define(
            ExtendedConfigKey.builder(CONVERT_DEBEZIUM_DECIMAL_CONFIG)
                .type(ConfigDef.Type.BOOLEAN)
                .defaultValue(false)
                .importance(ConfigDef.Importance.LOW)
                .deprecatedInfo(
                    DeprecatedInfo.builder()
                        .since(v2m8)
                        .description(
                            String.format(
                                "Use %s instead.",
                                DEBEZIUM_VARIABLE_SCALE_DECIMAL_HANDLING_MODE_CONFIG)))
                .documentation("")
                .since(v2m7)
                .build())
        .define(
            DECIMAL_HANDLING_MODE_CONFIG,
            DECIMAL_HANDLING_MODE_TYPE,
            DECIMAL_HANDLING_MODE_DEFAULT,
            DECIMAL_HANDLING_MODE_VALIDATOR,
            DECIMAL_HANDLING_MODE_IMPORTANCE,
            DECIMAL_HANDLING_MODE_DOC)
        .define(
            ExtendedConfigKey.builder(DEBEZIUM_VARIABLE_SCALE_DECIMAL_HANDLING_MODE_CONFIG)
                .type(DEBEZIUM_VARIABLE_SCALE_DECIMAL_HANDLING_MODE_TYPE)
                .defaultValue(DEBEZIUM_VARIABLE_SCALE_DECIMAL_HANDLING_MODE_DEFAULT)
                .validator(DEBEZIUM_VARIABLE_SCALE_DECIMAL_HANDLING_MODE_VALIDATOR)
                .importance(DEBEZIUM_VARIABLE_SCALE_DECIMAL_HANDLING_MODE_IMPORTANCE)
                .documentation(DEBEZIUM_VARIABLE_SCALE_DECIMAL_HANDLING_MODE_DOC)
                .since(v2m7)
                .build())
        .define(
            ExtendedConfigKey.builder(USE_AVRO_TEMPORAL_LOGICAL_TYPES_CONFIG)
                .type(USE_AVRO_TEMPORAL_LOGICAL_TYPES_TYPE)
                .defaultValue(USE_AVRO_TEMPORAL_LOGICAL_TYPES_DEFAULT)
                .importance(USE_AVRO_TEMPORAL_LOGICAL_TYPES_IMPORTANCE)
                .documentation(USE_AVRO_TEMPORAL_LOGICAL_TYPES_DOC)
                .since(v2m15)
                .build())
        .define(
            ExtendedConfigKey.builder(CONVERT_DEBEZIUM_TIMESTAMP_TO_DATETIME_CONFIG)
                .type(CONVERT_DEBEZIUM_TIMESTAMP_TO_DATETIME_TYPE)
                .defaultValue(CONVERT_DEBEZIUM_TIMESTAMP_TO_DATETIME_DEFAULT)
                .importance(CONVERT_DEBEZIUM_TIMESTAMP_TO_DATETIME_IMPORTANCE)
                .documentation(CONVERT_DEBEZIUM_TIMESTAMP_TO_DATETIME_DOC)
                .since(v2m16)
                .build())
        .define(
            ExtendedConfigKey.builder(PRESERVE_KAFKA_TOPIC_PARTITION_OFFSET__CONFIG)
                .type(PRESERVE_KAFKA_TOPIC_PARTITION_OFFSET__TYPE)
                .defaultValue(PRESERVE_KAFKA_TOPIC_PARTITION_OFFSET__DEFAULT)
                .importance(PRESERVE_KAFKA_TOPIC_PARTITION_OFFSET__IMPORTANCE)
                .documentation(PRESERVE_KAFKA_TOPIC_PARTITION_OFFSET__DOC)
                .since(v2m8)
                .build());
  }

  /**
   * Used in conjunction with {@link
   * com.wepay.kafka.connect.bigquery.BigQuerySinkConnector#validate(Map)} to perform preflight
   * configuration checks. Simple validations that only require a single property value at a time
   * (such as ensuring that boolean properties only contain true/false values, or that values for
   * required properties are provided) are handled automatically by the {@link #getConfig()
   * ConfigDef} for this class and optionally-defined custom {@link ConfigDef.Validator validators}.
   * Other, more sophisticated validations that require multiple property values at a time (such as
   * checking if all of the tables the connector will write to already exist if automatic table
   * creation is disabled) are performed manually in a subsequent step.
   *
   * @return a {@link Config} object containing all errors that the connector was able to detect
   *     during preflight validation of this configuration; never null
   */
  public Config validate() {
    List<ConfigValue> initialValidation = getConfig().validate(originalsStrings());
    Map<String, ConfigValue> valuesByName =
        initialValidation.stream()
            .collect(Collectors.toMap(ConfigValue::name, Function.identity()));
    MULTI_PROPERTY_VALIDATIONS.forEach(
        validator -> {
          ConfigValue value = valuesByName.get(validator.propertyName());
          validator.validate(value, this, valuesByName).ifPresent(value::addErrorMessage);
        });
    return new Config(initialValidation);
  }

  /**
   * @return the key, which is (depending on the key source property) either a path to a file or a
   *     raw JSON string
   */
  public String getKey() {
    return Optional.ofNullable(getPassword(KEYFILE_CONFIG)).map(Password::value).orElse(null);
  }

  /**
   * @return the {@link com.wepay.kafka.connect.bigquery.GcpClientBuilder.KeySource} that dictates
   *     how the {@link #getKey()} should be be interpreted
   */
  public GcpClientBuilder.KeySource getKeySource() {
    String rawKeySource = getString(KEY_SOURCE_CONFIG);
    try {
      return GcpClientBuilder.KeySource.valueOf(rawKeySource);
    } catch (IllegalArgumentException e) {
      // Should never happen with preflight validation of the key source property
      throw new ConnectException("Invalid key source type: " + rawKeySource);
    }
  }

  public DecimalHandlingMode getDecimalHandlingMode() {
    return DecimalHandlingMode.valueOf(
        getString(DECIMAL_HANDLING_MODE_CONFIG).toUpperCase(Locale.ROOT));
  }

  public DecimalHandlingMode getVariableScaleDecimalHandlingMode() {
    DecimalHandlingMode result =
        DecimalHandlingMode.valueOf(
            getString(DEBEZIUM_VARIABLE_SCALE_DECIMAL_HANDLING_MODE_CONFIG)
                .toUpperCase(Locale.ROOT));
    /*
    This block of code resolves the tension between DEBEZIUM_VARIABLE_SCALE_DECIMAL_HANDLING_MODE_CONFIG and
    the deprecated CONVERT_DEBEZIUM_DECIMAL_CONFIG.

    If DEBEZIUM_VARIABLE_SCALE_DECIMAL_HANDLING_MODE_CONFIG is set to anything but the default, it takes precedence so return the value.
    If DEBEZIUM_VARIABLE_SCALE_DECIMAL_HANDLING_MODE_CONFIG is the default then check CONVERT_DEBEZIUM_DECIMAL_CONFIG.
    if CONVERT_DEBEZIUM_DECIMAL_CONFIG is set then set the return value to DecimalHandlingMode.NUMERIC.
    otherwise return the value of the default.
     */
    if (DEBEZIUM_VARIABLE_SCALE_DECIMAL_HANDLING_MODE_DEFAULT.equals(result.name())
        && getBoolean(CONVERT_DEBEZIUM_DECIMAL_CONFIG)) {
      logger.warn(
          deprecationMessage(
              CONVERT_DEBEZIUM_DECIMAL_CONFIG,
              DEBEZIUM_VARIABLE_SCALE_DECIMAL_HANDLING_MODE_DEFAULT));
      result = DecimalHandlingMode.NUMERIC;
    }
    return result;
  }

  public boolean getShouldConvertDebeziumTimestampToInteger() {
    return getBoolean(CONVERT_DEBEZIUM_TIMESTAMP_TO_INTEGER_CONFIG);
  }

  /**
   * Determines if Avro temporal logical types should be used.
   *
   * @return {@code true} if if Avro temporal logical types should be used, {@code false} otherwise.
   */
  public boolean getShouldUseAvroTemporalLogicalTypes() {
    return getBoolean(USE_AVRO_TEMPORAL_LOGICAL_TYPES_CONFIG);
  }

  /**
   * Determines if Debezium timestamp logical types should be converted to BigQuery DATETIME.
   *
   * @return {@code true} if Debezium timestamp logical types should be converted to BigQuery
   *     DATETIME, {@code false} otherwise.
   */
  public boolean getShouldConvertDebeziumTimestampToDatetime() {
    return getBoolean(CONVERT_DEBEZIUM_TIMESTAMP_TO_DATETIME_CONFIG);
  }

  /**
   * Return a new instance of the configured Schema Converter.
   *
   * @return a {@link SchemaConverter} for BigQuery.
   */
  public SchemaConverter<Schema> getSchemaConverter() { // / Update it later
    return new BigQuerySchemaConverter(
        getBoolean(ALL_BQ_FIELDS_NULLABLE_CONFIG), getBoolean(SANITIZE_FIELD_NAME_CONFIG));
  }

  /**
   * Return a new instance of the configured Record Converter.
   *
   * @return a {@link RecordConverter} for BigQuery.
   */
  public RecordConverter<Map<String, Object>> getRecordConverter() {
    return new BigQueryRecordConverter(
        getBoolean(CONVERT_DOUBLE_SPECIAL_VALUES_CONFIG), useStorageWriteApi());
  }

  /**
   * Locate the class specified by the user for use in retrieving schemas, and instantiate it.
   *
   * @return A new instance of the user's specified SchemaRetriever class.
   * @throws ConfigException If the user did not specify a SchemaRetriever class.
   * @throws ConfigException If the specified class does not implement the SchemaRetriever
   *     interface.
   * @throws ConfigException If the specified class does not have a no-args constructor.
   */
  public SchemaRetriever getSchemaRetriever() {
    Class<?> userSpecifiedClass = getClass(SCHEMA_RETRIEVER_CONFIG);

    if (userSpecifiedClass == null) {
      throw new ConfigException(
          "Cannot request new instance of SchemaRetriever when class has not been specified");
    }

    if (!SchemaRetriever.class.isAssignableFrom(userSpecifiedClass)) {
      throw new ConfigException(
          "Class specified for "
              + SCHEMA_RETRIEVER_CONFIG
              + " property does not implement "
              + SchemaRetriever.class.getName()
              + " interface");
    }

    Class<? extends SchemaRetriever> schemaRetrieverClass =
        userSpecifiedClass.asSubclass(SchemaRetriever.class);

    Constructor<? extends SchemaRetriever> schemaRetrieverConstructor;
    try {
      schemaRetrieverConstructor = schemaRetrieverClass.getConstructor();
    } catch (NoSuchMethodException nsme) {
      throw new ConfigException(
          "Class specified for SchemaRetriever must have a no-args constructor", nsme);
    }

    SchemaRetriever schemaRetriever;
    try {
      schemaRetriever = schemaRetrieverConstructor.newInstance();
    } catch (InstantiationException
        | IllegalAccessException
        | InvocationTargetException exception) {
      throw new ConfigException(
          "Failed to instantiate class specified for SchemaRetriever", exception);
    }

    schemaRetriever.configure(originalsStrings());

    return schemaRetriever;
  }

  /**
   * If the connector is configured to load Kafka keys into BigQuery, this config defines the name
   * of the kafka key field. A structure is created under the field name to contain a topic's Kafka
   * key schema.
   *
   * @return Field name of Kafka Key to be used in BigQuery
   */
  public Optional<String> getKafkaKeyFieldName() {
    String value = getString(KAFKA_KEY_FIELD_NAME_CONFIG);
    if (StringUtils.isBlank(value) && useStorageWriteApi() && isUpsertDeleteEnabled()) {
      value = "";
    }
    return Optional.ofNullable(value);
  }

  /** Gets the maximum queue size before pausing Kafka put() requests to empty queue. */
  public long getQueueSize() {
    long result = getLong(BigQuerySinkConfig.QUEUE_SIZE_CONFIG);
    if (result >= 0 && result < 5) {
      result = 5;
    }
    return result;
  }

  /**
   * If the connector is configured to load Kafka data into BigQuery, this config defines the name
   * of the kafka data field. A structure is created under the field name to contain kafka data
   * schema including topic, offset, partition and insertTime.
   *
   * @return Field name of Kafka Data to be used in BigQuery
   */
  public Optional<String> getKafkaDataFieldName() {
    return Optional.ofNullable(getString(KAFKA_DATA_FIELD_NAME_CONFIG));
  }

  public Optional<Integer> getTableMaxStaleness() {
    return Optional.ofNullable(getInt(TABLE_MAX_STALENESS_CONFIG));
  }

  /**
   * Determines if CDC is enabled either explicitly via isCdcEnabled or via
   * configPreset=debezium_cdc.
   *
   * @return {@code true} if CDC is enabled.
   */
  public boolean isCdcEnabled() {
    return getBoolean(IS_CDC_ENABLED_CONFIG)
        || "debezium_cdc".equalsIgnoreCase(getString(CONFIG_PRESET_CONFIG));
  }

  public boolean isUpsertDeleteEnabled() {
    return isUpsertEnabled() || isDeleteEnabled();
  }

  /**
   * Determines if upsert is enabled
   *
   * @return {@code true} if upsert is enabled.
   */
  public boolean isUpsertEnabled() {
    return getBoolean(UPSERT_ENABLED_CONFIG) || isCdcEnabled();
  }

  /**
   * Determines delete is enabled.
   *
   * @return {@code true} if delete is enabled.
   */
  public boolean isDeleteEnabled() {
    return getBoolean(DELETE_ENABLED_CONFIG) || isCdcEnabled();
  }

  /**
   * Determines field names should be sanitized.
   *
   * @return {@code true} if delete is enabled.
   */
  public boolean sanitizeFieldNames() {
    return getBoolean(SANITIZE_FIELD_NAME_CONFIG);
  }

  /**
   * Determines unknown fields should be ignored.
   *
   * @return {@code true} if unknown fields should be ignored.
   */
  public boolean isIgnoreUnknownFields() {
    return getBoolean(BigQuerySinkConfig.IGNORE_UNKNOWN_FIELDS_CONFIG);
  }

  /**
   * Determines if the storageWriteAPI should be used for writing.
   *
   * @return {@code true} if the storage write API should be used, {@code false} otherwise.
   */
  public boolean useStorageWriteApi() {
    return getBoolean(USE_STORAGE_WRITE_API_CONFIG) || isCdcEnabled();
  }

  /**
   * Determines if the Kafka version is 3.6 or higher and {@code preserveKafkaTopicPartitionOffset}
   * parameter is {@code true}.
   *
   * @return {@code true} if the Kafka version is 3.6 or higher and {@code
   *     preserveKafkaTopicPartitionOffset} configuration parameter is {@code true}.
   */
  public boolean useOriginalValues() {
    return KAFKA_CONNECT_API_POST_3_6 && getBoolean(PRESERVE_KAFKA_TOPIC_PARTITION_OFFSET__CONFIG);
  }

  /**
   * Determines if put attempt tracking is enabled.
   *
   * @return {@code true} if {@code trackPutAttempts} configuration parameter is {@code true} and
   *     {@code kafkaDataFieldName} has been set.
   */
  public boolean trackPutAttempts() {
    return hasKafkaDataFieldName() && getBoolean(TRACK_PUT_ATTEMPTS_CONFIG);
  }

  /**
   * Determines if {@code kafkaDataFieldName} has been set.
   *
   * @return {@code true} if {@code kafkaDataFieldName} has been set.
   */
  public boolean hasKafkaDataFieldName() {
    return get(KAFKA_DATA_FIELD_NAME_CONFIG) != null;
  }

  /**
   * Gets the number of records before a flush is called.
   *
   * @return the number of record before a flush is called.
   */
  public long getMergeThreshold() {
    return getLong(BigQuerySinkConfig.MERGE_RECORDS_THRESHOLD_CONFIG);
  }

  /**
   * Determines if the message time should be used when inserting records. If not, the connector
   * processing time will be used.
   *
   * @return {@code true} if the message time should be used.
   */
  public boolean useMessageTime() {
    return getBoolean(BigQuerySinkConfig.BIGQUERY_MESSAGE_TIME_PARTITIONING_CONFIG);
  }

  /**
   * Determines if tables should be autocreated.
   *
   * @return {@code true} if tables should be auto created.
   */
  public boolean autoCreateTables() {
    return getBoolean(BigQuerySinkConfig.TABLE_CREATE_CONFIG);
  }

  /**
   * Determine if the use Storage API flag is set.
   *
   * @return {@code true} if the use Storage API flag is set.
   */
  public boolean useStorageApi() {
    return getBoolean(BigQuerySinkConfig.USE_STORAGE_WRITE_API_CONFIG);
  }

  /**
   * Determine if Storage API should be used in batch mode.
   *
   * @return {@code true} if Storage API should be used in batch mode.
   */
  public boolean useStorageApiBatchMode() {
    return useStorageApi() && enableBatchMode();
  }

  /**
   * Determine if batch mode should be used.
   *
   * @return {@code true} if batch mode should be used.
   */
  public boolean enableBatchMode() {
    return getBoolean(BigQuerySinkConfig.ENABLE_BATCH_MODE_CONFIG);
  }

  /**
   * Determine if upsert or delete processing is enabled.
   *
   * @return {@code true} upsert or delete processing is enabled and storage API is not.
   */
  public boolean upsertDelete() {
    return !useStorageApi() && (upsertEnabled() || deleteEnabled());
  }

  /**
   * Determine if upsert is enabled.
   *
   * @return {@code true} upsert is enabled.
   */
  public boolean upsertEnabled() {
    return getBoolean(BigQuerySinkConfig.UPSERT_ENABLED_CONFIG);
  }

  /**
   * Determine if delete is enabled.
   *
   * @return {@code true} delete is enabled.
   */
  public boolean deleteEnabled() {
    return getBoolean(BigQuerySinkConfig.DELETE_ENABLED_CONFIG);
  }

  /**
   * Gets the maximum number of retries for a retryable failed big query operation.
   *
   * @return the maximum number of retries for a retryable failed big query operation.
   */
  public int maxRetries() {
    return getInt(BigQuerySinkConfig.BIGQUERY_RETRY_CONFIG);
  }

  /**
   * Gets the delay between retries for a retryable failed big query operation.
   *
   * @return the delay between retries for a retryable failed big query operation.
   */
  public Duration retryDelay() {
    return Duration.ofMillis(getLong(BigQuerySinkConfig.BIGQUERY_RETRY_WAIT_CONFIG));
  }

  /**
   * Determines if new Big query fields are allowed to be added to the table.
   *
   * @return {@code true} if new Big query fields are allowed to be added to the table.
   */
  public boolean allowNewFields() {
    return getBoolean(BigQuerySinkConfig.ALLOW_NEW_BIGQUERY_FIELDS_CONFIG);
  }

  /**
   * Determines if new the schema definitions for a field may be relaxed. For example, converted
   * from required to optional field.
   *
   * @return {@code true} if new the schema definitions for a field may be relaxed.
   */
  public boolean allowFieldRelaxation() {
    return getBoolean(BigQuerySinkConfig.ALLOW_BIGQUERY_REQUIRED_FIELD_RELAXATION_CONFIG);
  }

  /**
   * Determines if schema unionization is allowed.
   *
   * @return {@code true} if schema unionization is allowed.
   */
  public boolean allowSchemaUnionization() {
    return getBoolean(BigQuerySinkConfig.ALLOW_SCHEMA_UNIONIZATION_CONFIG);
  }

  /**
   * Gets the maximum thread pool size. If the configuration is -1 then Integer.MAX_VALUE is
   * returned.
   *
   * @return the maximum thread pool size.
   */
  public int maxPoolSize() {
    int configValue = getInt(BigQuerySinkTaskConfig.THREAD_POOL_SIZE_CONFIG);
    return configValue == -1 ? Integer.MAX_VALUE : configValue;
  }

  /**
   * Determines if the partition decorator should be appended ot the BigQuery table name when
   * inserting records. When enabled, a suffix is added to table names (e.g., table$yyyyMMdd); when
   * disabled, raw table names are used. Partition decorators are not supported when using Storage
   * Write API batch mode (enableBatchMode=true).
   *
   * @return {@code true} if the partition decorator should be appended to the table name.
   */
  public boolean appendPartitionDecorator() {
    return getBoolean(BigQuerySinkConfig.BIGQUERY_PARTITION_DECORATOR_CONFIG);
  }

  public Optional<TimePartitioning.Type> getTimePartitioningType() {
    return parseTimePartitioningType(getString(TIME_PARTITIONING_TYPE_CONFIG));
  }

  public Optional<Map<String, String>> getTopic2TableMap() {
    return Optional.ofNullable(parseTopic2TableMapConfig(getString(TOPIC2TABLE_MAP_CONFIG)));
  }

  private Optional<TimePartitioning.Type> parseTimePartitioningType(String rawPartitioningType) {
    if (rawPartitioningType == null) {
      throw new ConfigException(
          TIME_PARTITIONING_TYPE_CONFIG,
          rawPartitioningType,
          "Must be one of " + String.join(", ", TIME_PARTITIONING_TYPES));
    }

    if (TIME_PARTITIONING_TYPE_NONE.equals(rawPartitioningType)) {
      return Optional.empty();
    }

    try {
      return Optional.of(TimePartitioning.Type.valueOf(rawPartitioningType));
    } catch (IllegalArgumentException e) {
      throw new ConfigException(
          TIME_PARTITIONING_TYPE_CONFIG,
          rawPartitioningType,
          "Must be one of " + String.join(", ", TIME_PARTITIONING_TYPES));
    }
  }

  private Map<String, String> parseTopic2TableMapConfig(String topic2TableMapString) {
    if (topic2TableMapString.isEmpty()) {
      return null;
    }
    Map<String, String> topic2TableMap = new HashMap<>();
    // It's already validated, so we can just populate the map
    for (String str : topic2TableMapString.split(",")) {
      String[] tt = str.split(":");
      String topic = tt[0].trim();
      String table = tt[1].trim();
      topic2TableMap.put(topic, table);
    }
    return topic2TableMap.isEmpty() ? null : topic2TableMap;
  }

  /**
   * Returns the partition expiration in ms.
   *
   * @return Long that represents the partition expiration.
   */
  public Optional<Long> getPartitionExpirationMs() {
    return Optional.ofNullable(getLong(BIGQUERY_PARTITION_EXPIRATION_CONFIG));
  }

  /**
   * Returns the field name to use for timestamp partitioning.
   *
   * @return String that represents the field name.
   */
  public Optional<String> getTimestampPartitionFieldName() {
    return Optional.ofNullable(getString(BIGQUERY_TIMESTAMP_PARTITION_FIELD_NAME_CONFIG));
  }

  /**
   * Returns the field names to use for clustering.
   *
   * @return List of Strings that represent the field names.
   */
  public Optional<List<String>> getClusteringPartitionFieldNames() {
    return Optional.ofNullable(getList(BIGQUERY_CLUSTERING_FIELD_NAMES_CONFIG))
        // With Java 11 there's Predicate::not, but for now we have to just manually invert the
        // isEmpty check
        .filter(l -> !l.isEmpty());
  }

  public static void main(String[] args) {
    System.out.println(header("BigQuery Sink Connector Configuration Options"));
    System.out.println(getConfig().toEnrichedRst());
  }

  private static String header(String text) {
    String wrapper = text.replaceAll("\\.", "=");
    return wrapper + "\n" + text + "\n" + wrapper + "\n";
  }

  private static String deprecationMessage(String deprecatedOption, String replacementOption) {
    StringBuilder sb =
        new StringBuilder(String.format("'%s' has been deprecated.", deprecatedOption));
    if (replacementOption != null) {
      sb.append(String.format(" Recommended replacement option is '%s'.", replacementOption));
    } else {
      sb.append(" No replacement is planned.");
    }
    return sb.toString();
  }

  private static class HandlingModeValidator implements ConfigDef.Validator {
    @Override
    public void ensureValid(String name, Object value) {
      if (value == null) {
        return;
      }

      if (value instanceof String) {
        try {
          DecimalHandlingMode.valueOf(((String) value).toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException e) {
          throw new ConfigException(
              String.format("Invalid value type for %s (expected one of %s).", name, this));
        }
      }
    }

    // toString is required for proper config documentation.  Must list validation limits.
    @Override
    public String toString() {
      return String.join(
          ", ",
          Arrays.stream(DecimalHandlingMode.values())
              .map(DecimalHandlingMode::toString)
              .toArray(String[]::new));
    }
  }
}
