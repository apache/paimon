/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.paimon.schema;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.iceberg.IcebergOptions;
import org.apache.paimon.table.BucketMode;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypes;

import org.assertj.core.api.ThrowableAssert;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static java.util.Collections.emptyList;
import static java.util.Collections.singletonList;
import static org.apache.paimon.CoreOptions.BUCKET;
import static org.apache.paimon.CoreOptions.DATA_EVOLUTION_ENABLED;
import static org.apache.paimon.CoreOptions.PRIMARY_KEY_NULLABLE;
import static org.apache.paimon.CoreOptions.SCAN_SNAPSHOT_ID;
import static org.apache.paimon.CoreOptions.VECTOR_FIELD;
import static org.apache.paimon.CoreOptions.VECTOR_FILE_FORMAT;
import static org.apache.paimon.schema.SchemaValidation.validateAggregationFunctionTypes;
import static org.apache.paimon.schema.SchemaValidation.validateTableSchema;
import static org.apache.paimon.schema.TableSchema.CURRENT_VERSION;
import static org.apache.paimon.schema.TableSchema.PAIMON_07_VERSION;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatNoException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SchemaValidationTest {

    @Test
    void testWideDecimalIcebergMetadata() {
        TableSchema schema =
                TableSchema.create(
                        0,
                        Schema.newBuilder()
                                .column("amounts", DataTypes.ARRAY(DataTypes.DECIMAL(76, 38)))
                                .option("metadata.iceberg.storage", "table-location")
                                .build());
        assertThatThrownBy(() -> validateTableSchema(schema))
                .hasMessageContaining("Iceberg metadata does not support DECIMAL precision");
        assertThatThrownBy(
                        () ->
                                SchemaValidation.validateHistoricalIcebergTypes(
                                        () -> singletonList(schema),
                                        new CoreOptions(schema.options())))
                .hasMessageContaining("Iceberg metadata does not support DECIMAL precision");
    }

    @ParameterizedTest
    @ValueSource(strings = {"file.format.per.level", "changelog-file.format"})
    void testWideDecimalOrcOverride(String option) {
        Schema.Builder builder =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("amounts", DataTypes.ARRAY(DataTypes.DECIMAL(76, 38)))
                        .primaryKey("id")
                        .option("bucket", "1")
                        .option("changelog-producer", "input")
                        .option("file.format", "parquet");
        validateTableSchema(TableSchema.create(0, builder.build()));
        builder.option(option, option.equals("file.format.per.level") ? "0:orc" : "orc");
        assertThatThrownBy(() -> validateTableSchema(TableSchema.create(0, builder.build())))
                .hasMessageContaining("ORC does not support DECIMAL")
                .hasMessageContaining(option);
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "global-index.multivalue.index-columns",
                "global-index.multivalue.index-column",
                "pk-multivalue.index.columns"
            })
    void testPrimaryKeyMultiValueIndexRejectsRowArrays(String option) {
        List<DataField> fields =
                Arrays.asList(
                        new DataField(0, "id", DataTypes.INT().notNull()),
                        new DataField(1, "labels", DataTypes.ARRAY(DataTypes.STRING())),
                        new DataField(
                                2,
                                "tags",
                                DataTypes.ARRAY(
                                        DataTypes.ROW(
                                                DataTypes.FIELD(3, "key", DataTypes.STRING())))));
        Map<String, String> options = new HashMap<>();
        options.put(BUCKET.key(), "1");
        options.put(option, "labels,tags");
        for (String selector : Arrays.asList("key", "key,key", null)) {
            if (selector == null) {
                options.remove("fields.tags.index-options");
            } else {
                options.put("fields.tags.index-options", "{\"fields\":\"" + selector + "\"}");
            }
            TableSchema schema =
                    new TableSchema(1, fields, 3, emptyList(), singletonList("id"), options, "");
            assertThatThrownBy(() -> validateTableSchema(schema))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("ARRAY<ROW>")
                    .hasMessageContaining("primary-key tables")
                    .hasMessageContaining("tags");
        }
        options.put(option, "labels");
        validateTableSchema(
                new TableSchema(2, fields, 3, emptyList(), singletonList("id"), options, ""));
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "  ", "missing", "id, id", "nested", "id,"})
    void testInvalidMultiValueChildSelector(String selector) {
        Map<String, String> options = new HashMap<>();
        options.put(BUCKET.key(), "-1");
        options.put("fields.tags.index-options", "{\"fields\":\"" + selector + "\"}");
        DataType tags =
                DataTypes.ARRAY(
                        DataTypes.ROW(
                                DataTypes.FIELD(1, "id", DataTypes.INT()),
                                DataTypes.FIELD(2, "nested", DataTypes.ARRAY(DataTypes.INT()))));
        TableSchema schema =
                new TableSchema(
                        1,
                        singletonList(new DataField(0, "tags", tags)),
                        2,
                        emptyList(),
                        emptyList(),
                        options,
                        "");
        assertThatThrownBy(() -> validateTableSchema(schema))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("fields.tags.index-options");
    }

    @Test
    void testMultiValueChildSelectorIsColumnScoped() {
        Map<String, String> options = new HashMap<>();
        options.put(BUCKET.key(), "-1");
        options.put("fields.tags.pk-multivalue.index.options", "{\"fields\":\"ignored\"}");
        options.put("multivalue-index.fields", "ignored");
        List<DataField> fields =
                singletonList(
                        new DataField(
                                0,
                                "tags",
                                DataTypes.ARRAY(
                                        DataTypes.ROW(DataTypes.FIELD(1, "id", DataTypes.INT())))));
        validateTableSchema(new TableSchema(1, fields, 2, emptyList(), emptyList(), options, ""));
        options.put("fields.tags.index-options", "{\"fields\":\"id\"}");
        validateTableSchema(new TableSchema(2, fields, 2, emptyList(), emptyList(), options, ""));
        options.put("fields.tags.index-options", "{\"compression\":\"zstd\"}");
        validateTableSchema(new TableSchema(3, fields, 2, emptyList(), emptyList(), options, ""));
    }

    @Test
    void testNullablePrimaryKeyRequiresPrimaryKeyTable() {
        Map<String, String> options = new HashMap<>();
        options.put(PRIMARY_KEY_NULLABLE.key(), "true");
        TableSchema schema =
                new TableSchema(
                        1,
                        singletonList(new DataField(0, "f0", DataTypes.INT())),
                        10,
                        emptyList(),
                        emptyList(),
                        options,
                        "");

        assertThatThrownBy(() -> validateTableSchema(schema))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(
                        "Option 'primary-key.nullable' can only be enabled for a table with primary keys.");
    }

    @Test
    public void testPartialUpdateSequenceGroupOrderingFieldSkipped() {
        // A sequence-group ordering field never gets an aggregator, so an incompatible
        // aggregate-function configured on it must not be rejected at DDL time.
        Map<String, String> options = new HashMap<>();
        options.put("merge-engine", "partial-update");
        options.put("fields.f2.sequence-group", "f3");
        // 'collect' on the INT ordering field would be invalid if it were checked.
        options.put("fields.f2.aggregate-function", "collect");
        assertThatNoException().isThrownBy(() -> validateTableSchemaExec(options));
    }

    @Test
    public void testPartialUpdateGlobalSequenceFieldStillValidated() {
        // A global sequence.field column is not a sequence-group ordering field, so it still
        // takes part in aggregation resolution and must be validated.
        Map<String, String> options = new HashMap<>();
        options.put("merge-engine", "partial-update");
        options.put("sequence.field", "f2");
        options.put("fields.default-aggregate-function", "collect");
        options.put(BUCKET.key(), String.valueOf(-1));
        TableSchema schema =
                new TableSchema(
                        1,
                        Arrays.asList(
                                new DataField(0, "f0", DataTypes.INT()),
                                new DataField(2, "f2", DataTypes.BIGINT())),
                        10,
                        emptyList(),
                        singletonList("f0"),
                        options,
                        "");

        assertThatThrownBy(() -> validateTableSchema(schema))
                .hasMessageContaining(
                        "Must use sequence group for aggregation functions but not found for field f2");
    }

    @Test
    public void testAggregateFunctionTypeMismatch() {
        Map<String, String> options = new HashMap<>();
        options.put("merge-engine", "aggregation");
        options.put("fields.f3.aggregate-function", "collect");
        assertThatThrownBy(() -> validateAggregationFunctionExec(options))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(
                        "Data type for collect column must be 'Array' but was 'STRING'");

        options.put("fields.f3.aggregate-function", "sum");
        assertThatThrownBy(() -> validateAggregationFunctionExec(options))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Data type for sum column must be 'NumericType'");
    }

    @Test
    public void testPartialUpdateAggregateFunctionTypeMismatch() {
        Map<String, String> options = new HashMap<>();
        options.put("merge-engine", "partial-update");
        options.put("fields.f2.sequence-group", "f3");
        options.put("fields.f3.aggregate-function", "collect");
        assertThatThrownBy(() -> validateAggregationFunctionExec(options))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(
                        "Data type for collect column must be 'Array' but was 'STRING'");

        options.put("fields.f3.aggregate-function", "sum");
        assertThatThrownBy(() -> validateAggregationFunctionExec(options))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Data type for sum column must be 'NumericType'");
    }

    @Test
    public void testAggregateFunctionTypeCheckOnlyOnSchemaCommit() {
        // A stored schema (possibly combined with current options by time travel) must stay
        // readable, so loading a table only checks the function name, not the field type.
        Map<String, String> options = new HashMap<>();
        options.put("merge-engine", "aggregation");
        options.put("fields.f3.aggregate-function", "collect");
        assertThatNoException().isThrownBy(() -> validateTableSchemaExec(options));
    }

    @Test
    public void testAggregateFunctionCompatibleTypePasses() {
        Map<String, String> options = new HashMap<>(2);
        options.put("merge-engine", "aggregation");
        options.put("fields.f2.aggregate-function", "sum");
        assertThatCode(() -> validateAggregationFunctionExec(options)).doesNotThrowAnyException();
    }

    @Test
    public void testPartialUpdateAggregateFunctionCompatibleTypePasses() {
        Map<String, String> options = new HashMap<>();
        options.put("merge-engine", "partial-update");
        options.put("fields.f2.sequence-group", "f3");
        options.put("fields.f3.aggregate-function", "collect");
        options.put(BUCKET.key(), String.valueOf(-1));

        List<DataField> fields =
                Arrays.asList(
                        new DataField(0, "f0", DataTypes.INT()),
                        new DataField(1, "f1", DataTypes.INT()),
                        new DataField(2, "f2", DataTypes.INT()),
                        new DataField(3, "f3", DataTypes.ARRAY(DataTypes.STRING())));
        TableSchema schema =
                new TableSchema(1, fields, 10, emptyList(), singletonList("f1"), options, "");

        assertThatNoException().isThrownBy(() -> validateTableSchema(schema));
    }

    @Test
    public void testSequenceGroupSortOrderValidation() {
        Map<String, String> options = new HashMap<>();
        options.put("merge-engine", "partial-update");
        options.put("fields.f2.sequence-group", "f3");
        options.put("fields.f2.sequence-group.sort-order", "descending");
        assertThatCode(() -> validateTableSchemaExec(options)).doesNotThrowAnyException();
        options.put("fields.f2.sequence-group.sort-order", "invalid");
        assertThatThrownBy(() -> validateTableSchemaExec(options))
                .hasMessageContaining("Could not parse value 'invalid'");
        options.put("fields.f2.sequence-group.sort-order", "descending");
        options.remove("fields.f2.sequence-group");
        assertThatThrownBy(() -> validateTableSchemaExec(options))
                .hasMessageContaining("without defining corresponding sequence group");
        options.put("fields.f2.sequence-group", "f3");
        options.put("merge-engine", "deduplicate");
        assertThatThrownBy(() -> validateTableSchemaExec(options))
                .hasMessageContaining(
                        "only supported by primary-key tables with the partial-update merge engine");
        options.put("merge-engine", "partial-update");
        TableSchema appendSchema =
                new TableSchema(
                        1,
                        Arrays.asList(
                                new DataField(0, "f2", DataTypes.INT()),
                                new DataField(1, "f3", DataTypes.STRING())),
                        1,
                        emptyList(),
                        emptyList(),
                        options,
                        "");
        assertThatThrownBy(() -> validateTableSchema(appendSchema))
                .hasMessageContaining(
                        "only supported by primary-key tables with the partial-update merge engine");
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "ascending", "descending"})
    public void testRowSequenceGroupSortOrder(String sortOrder) {
        Map<String, String> options = new HashMap<>();
        options.put("merge-engine", "partial-update");
        options.put("fields.seq.sequence-group", "payload");
        if (!sortOrder.isEmpty()) {
            options.put("fields.seq.sequence-group.sort-order", sortOrder);
        }
        TableSchema schema =
                new TableSchema(
                        1,
                        Arrays.asList(
                                new DataField(0, "id", DataTypes.INT().notNull()),
                                new DataField(1, "payload", DataTypes.STRING()),
                                new DataField(
                                        2,
                                        "seq",
                                        DataTypes.ROW(
                                                DataTypes.FIELD(3, "version", DataTypes.INT())))),
                        3,
                        emptyList(),
                        singletonList("id"),
                        options,
                        "");
        assertThatCode(() -> validateTableSchema(schema)).doesNotThrowAnyException();
    }

    private void validateTableSchemaExec(Map<String, String> options) {
        validateTableSchema(schemaForAggregation(options));
    }

    private void validateAggregationFunctionExec(Map<String, String> options) {
        TableSchema schema = schemaForAggregation(options);
        validateTableSchema(schema);
        validateAggregationFunctionTypes(schema);
    }

    private TableSchema schemaForAggregation(Map<String, String> options) {
        List<DataField> fields =
                Arrays.asList(
                        new DataField(0, "f0", DataTypes.INT()),
                        new DataField(1, "f1", DataTypes.INT()),
                        new DataField(2, "f2", DataTypes.INT()),
                        new DataField(3, "f3", DataTypes.STRING()));
        List<String> partitionKeys = singletonList("f0");
        List<String> primaryKeys = singletonList("f1");
        options.put(BUCKET.key(), String.valueOf(-1));
        return new TableSchema(1, fields, 10, partitionKeys, primaryKeys, options, "");
    }

    private void validateBlobSchema(Map<String, String> options, List<String> partitions) {
        List<DataField> fields =
                Arrays.asList(
                        new DataField(0, "f0", DataTypes.INT()),
                        new DataField(1, "f1", DataTypes.INT()),
                        new DataField(2, "f2", DataTypes.BLOB()),
                        new DataField(3, "f3", DataTypes.STRING()));
        options.put(BUCKET.key(), String.valueOf(-1));
        validateTableSchema(new TableSchema(1, fields, 10, partitions, emptyList(), options, ""));
    }

    @Test
    public void testOnlyTimestampMillis() {
        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.SCAN_MODE.key(), CoreOptions.StartupMode.FROM_TIMESTAMP.toString());
        options.put(
                CoreOptions.SCAN_TIMESTAMP_MILLIS.key(),
                String.valueOf(System.currentTimeMillis()));
        ThrowableAssert.ThrowingCallable validate = () -> validateTableSchemaExec(options);
        assertThatNoException().isThrownBy(validate);
    }

    @Test
    public void testOnlyTimestamp() {
        String timestampString =
                LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS"));
        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.SCAN_MODE.key(), CoreOptions.StartupMode.FROM_TIMESTAMP.toString());
        options.put(CoreOptions.SCAN_TIMESTAMP.key(), timestampString);
        ThrowableAssert.ThrowingCallable validate = () -> validateTableSchemaExec(options);
        assertThatNoException().isThrownBy(validate);
    }

    @Test
    public void testFromTimestampConflict() {
        String timestampString =
                LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS"));
        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.SCAN_MODE.key(), CoreOptions.StartupMode.FROM_TIMESTAMP.toString());
        options.put(CoreOptions.SCAN_TIMESTAMP.key(), timestampString);
        options.put(
                CoreOptions.SCAN_TIMESTAMP_MILLIS.key(),
                String.valueOf(System.currentTimeMillis()));
        assertThatThrownBy(() -> validateTableSchemaExec(options))
                .hasMessageContaining(
                        "must set only one key in [scan.timestamp-millis,scan.timestamp] when you use from-timestamp for scan.mode");
    }

    @Test
    public void testLatestDeltaOnlyAcceptsScanMode() {
        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.SCAN_MODE.key(), CoreOptions.StartupMode.LATEST_DELTA.toString());
        assertThatNoException().isThrownBy(() -> validateTableSchemaExec(options));

        Map<String, String> incompatibleOptions = new HashMap<>();
        incompatibleOptions.put(CoreOptions.SCAN_TIMESTAMP_MILLIS.key(), "1");
        incompatibleOptions.put(CoreOptions.SCAN_FILE_CREATION_TIME_MILLIS.key(), "1");
        incompatibleOptions.put(CoreOptions.SCAN_CREATION_TIME_MILLIS.key(), "1");
        incompatibleOptions.put(CoreOptions.SCAN_TIMESTAMP.key(), "2026-08-10 00:00:00");
        incompatibleOptions.put(CoreOptions.SCAN_SNAPSHOT_ID.key(), "1");
        incompatibleOptions.put(CoreOptions.SCAN_TAG_NAME.key(), "tag1");
        incompatibleOptions.put(CoreOptions.SCAN_WATERMARK.key(), "1");
        incompatibleOptions.put(CoreOptions.SCAN_VERSION.key(), "1");
        incompatibleOptions.put(CoreOptions.INCREMENTAL_BETWEEN_TIMESTAMP.key(), "1,2");
        incompatibleOptions.put(CoreOptions.INCREMENTAL_BETWEEN.key(), "1,2");
        incompatibleOptions.put(CoreOptions.INCREMENTAL_TO_AUTO_TAG.key(), "tag1");
        incompatibleOptions.put(CoreOptions.INCREMENTAL_BETWEEN_SCAN_MODE.key(), "delta");
        incompatibleOptions.put(CoreOptions.INCREMENTAL_BETWEEN_TAG_TO_SNAPSHOT.key(), "true");

        incompatibleOptions.forEach(
                (key, value) -> {
                    Map<String, String> invalidOptions = new HashMap<>(options);
                    invalidOptions.put(key, value);
                    assertThatThrownBy(() -> validateTableSchemaExec(invalidOptions))
                            .hasMessageContaining(
                                    key + " must be null when you use latest-delta for scan.mode");
                });
    }

    @Test
    public void testTargetFileRowNumMustBePositive() {
        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.TARGET_FILE_ROW_NUM.key(), "0");
        assertThatThrownBy(() -> validateTableSchemaExec(options))
                .hasMessageContaining("target-file-row-num should be at least 1");
    }

    @Test
    public void testVariantShreddingInferenceOptions() {
        Map<String, String> invalidColdSampleOptions = new HashMap<>();
        invalidColdSampleOptions.put(CoreOptions.VARIANT_SHREDDING_MAX_INFER_BUFFER_ROW.key(), "0");
        assertThatThrownBy(() -> validateTableSchemaExec(invalidColdSampleOptions))
                .hasMessageContaining(
                        CoreOptions.VARIANT_SHREDDING_MAX_INFER_BUFFER_ROW.key()
                                + " must be positive");

        Map<String, String> invalidAdmissionOptions = new HashMap<>();
        invalidAdmissionOptions.put(
                CoreOptions.VARIANT_SHREDDING_MIN_FIELD_CARDINALITY_RATIO.key(), "1.1");
        assertThatThrownBy(() -> validateTableSchemaExec(invalidAdmissionOptions))
                .hasMessageContaining(
                        CoreOptions.VARIANT_SHREDDING_MIN_FIELD_CARDINALITY_RATIO.key()
                                + " must be between 0 and 1");

        Map<String, String> negativeAdmissionOptions = new HashMap<>();
        negativeAdmissionOptions.put(
                CoreOptions.VARIANT_SHREDDING_MIN_FIELD_CARDINALITY_RATIO.key(), "-0.1");
        assertThatThrownBy(() -> validateTableSchemaExec(negativeAdmissionOptions))
                .hasMessageContaining(
                        CoreOptions.VARIANT_SHREDDING_MIN_FIELD_CARDINALITY_RATIO.key()
                                + " must be between 0 and 1");

        Map<String, String> invalidWarmSampleOptions = new HashMap<>();
        invalidWarmSampleOptions.put(
                CoreOptions.VARIANT_SHREDDING_INFERENCE_MODE.key(), "adaptive");
        invalidWarmSampleOptions.put(
                CoreOptions.VARIANT_SHREDDING_ADAPTIVE_MAX_INFER_BUFFER_ROW.key(), "0");
        assertThatThrownBy(() -> validateTableSchemaExec(invalidWarmSampleOptions))
                .hasMessageContaining(
                        CoreOptions.VARIANT_SHREDDING_ADAPTIVE_MAX_INFER_BUFFER_ROW.key()
                                + " must be positive");

        Map<String, String> invalidRetentionOptions = new HashMap<>();
        invalidRetentionOptions.put(CoreOptions.VARIANT_SHREDDING_INFERENCE_MODE.key(), "adaptive");
        invalidRetentionOptions.put(
                CoreOptions.VARIANT_SHREDDING_MIN_FIELD_CARDINALITY_RATIO.key(), "0.2");
        invalidRetentionOptions.put(
                CoreOptions.VARIANT_SHREDDING_ADAPTIVE_RETENTION_RATIO.key(), "0.3");
        assertThatThrownBy(() -> validateTableSchemaExec(invalidRetentionOptions))
                .hasMessageContaining(
                        CoreOptions.VARIANT_SHREDDING_ADAPTIVE_RETENTION_RATIO.key()
                                + " must be between 0 and "
                                + CoreOptions.VARIANT_SHREDDING_MIN_FIELD_CARDINALITY_RATIO.key());

        Map<String, String> negativeRetentionOptions = new HashMap<>();
        negativeRetentionOptions.put(
                CoreOptions.VARIANT_SHREDDING_INFERENCE_MODE.key(), "adaptive");
        negativeRetentionOptions.put(
                CoreOptions.VARIANT_SHREDDING_ADAPTIVE_RETENTION_RATIO.key(), "-0.1");
        assertThatThrownBy(() -> validateTableSchemaExec(negativeRetentionOptions))
                .hasMessageContaining(
                        CoreOptions.VARIANT_SHREDDING_ADAPTIVE_RETENTION_RATIO.key()
                                + " must be between 0 and "
                                + CoreOptions.VARIANT_SHREDDING_MIN_FIELD_CARDINALITY_RATIO.key());

        Map<String, String> perFileOptions = new HashMap<>();
        perFileOptions.put(CoreOptions.VARIANT_SHREDDING_INFERENCE_MODE.key(), "per-file");
        perFileOptions.put(CoreOptions.VARIANT_SHREDDING_ADAPTIVE_MAX_INFER_BUFFER_ROW.key(), "0");
        perFileOptions.put(CoreOptions.VARIANT_SHREDDING_ADAPTIVE_RETENTION_RATIO.key(), "2");
        assertThatCode(() -> validateTableSchemaExec(perFileOptions)).doesNotThrowAnyException();

        Map<String, String> validAdaptiveOptions = new HashMap<>();
        validAdaptiveOptions.put(CoreOptions.VARIANT_SHREDDING_INFERENCE_MODE.key(), "adaptive");
        validAdaptiveOptions.put(CoreOptions.VARIANT_SHREDDING_MAX_INFER_BUFFER_ROW.key(), "10");
        validAdaptiveOptions.put(
                CoreOptions.VARIANT_SHREDDING_ADAPTIVE_MAX_INFER_BUFFER_ROW.key(), "2");
        validAdaptiveOptions.put(
                CoreOptions.VARIANT_SHREDDING_MIN_FIELD_CARDINALITY_RATIO.key(), "0.2");
        validAdaptiveOptions.put(
                CoreOptions.VARIANT_SHREDDING_ADAPTIVE_RETENTION_RATIO.key(), "0.1");
        assertThatCode(() -> validateTableSchemaExec(validAdaptiveOptions))
                .doesNotThrowAnyException();
    }

    @Test
    public void testFromSnapshotConflict() {
        String timestampString =
                LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS"));
        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.SCAN_MODE.key(), CoreOptions.StartupMode.FROM_TIMESTAMP.toString());
        options.put(CoreOptions.SCAN_TIMESTAMP.key(), timestampString);
        options.put(SCAN_SNAPSHOT_ID.key(), String.valueOf(-1));
        assertThatThrownBy(() -> validateTableSchemaExec(options))
                .hasMessageContaining(
                        "[scan.snapshot-id] must be null when you set [scan.timestamp-millis,scan.timestamp]");
    }

    @Test
    public void testRecordLevelTimeField() {
        Map<String, String> options = new HashMap<>(2);
        options.put(CoreOptions.RECORD_LEVEL_TIME_FIELD.key(), "f0");
        options.put(CoreOptions.RECORD_LEVEL_EXPIRE_TIME.key(), "1 m");
        assertThatCode(() -> validateTableSchemaExec(options)).doesNotThrowAnyException();

        options.put(CoreOptions.RECORD_LEVEL_TIME_FIELD.key(), "f10");
        assertThatThrownBy(() -> validateTableSchemaExec(options))
                .hasMessageContaining("Can not find time field f10 for record level expire.");

        options.put(CoreOptions.RECORD_LEVEL_TIME_FIELD.key(), "f3");
        assertThatThrownBy(() -> validateTableSchemaExec(options))
                .hasMessageContaining(
                        "The record level time field type should be one of INT, BIGINT, or TIMESTAMP, but field type is STRING.");
    }

    @Test
    public void testBlobTableSchema() {
        Map<String, String> options = new HashMap<>();

        options.put(CoreOptions.ROW_TRACKING_ENABLED.key(), "true");
        assertThatThrownBy(() -> validateBlobSchema(options, emptyList()))
                .hasMessage(
                        "Data evolution config must enabled for table with BLOB, ARRAY<BLOB> or MAP<X, BLOB> type column.");

        options.clear();
        options.put(CoreOptions.ROW_TRACKING_ENABLED.key(), "true");
        options.put(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true");
        assertThatThrownBy(() -> validateBlobSchema(options, singletonList("f2")))
                .hasMessage(
                        "The BLOB, ARRAY<BLOB> or MAP<X, BLOB> type column can not be part of partition keys.");

        assertThatThrownBy(
                        () -> {
                            validateTableSchema(
                                    new TableSchema(
                                            1,
                                            singletonList(new DataField(2, "f2", DataTypes.BLOB())),
                                            10,
                                            emptyList(),
                                            emptyList(),
                                            options,
                                            ""));
                        })
                .hasMessage(
                        "Table with BLOB, ARRAY<BLOB> or MAP<X, BLOB> type column must have other normal columns.");
    }

    @Test
    public void testMapBlobSchemaValidation() {
        List<DataField> fields =
                Arrays.asList(
                        new DataField(0, "id", DataTypes.INT()),
                        new DataField(
                                1,
                                "payloads",
                                DataTypes.MAP(DataTypes.STRING(), DataTypes.BLOB())));
        Map<String, String> options = new HashMap<>();
        options.put(BUCKET.key(), "-1");
        options.put(CoreOptions.ROW_TRACKING_ENABLED.key(), "true");
        options.put(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true");
        options.put(CoreOptions.BLOB_FIELD.key(), "payloads");

        TableSchema schema = new TableSchema(1, fields, 10, emptyList(), emptyList(), options, "");
        assertThatCode(() -> validateTableSchema(schema)).doesNotThrowAnyException();

        List<DataField> booleanKeyFields =
                Arrays.asList(
                        new DataField(0, "id", DataTypes.INT()),
                        new DataField(
                                1,
                                "payloads",
                                DataTypes.MAP(DataTypes.BOOLEAN(), DataTypes.BLOB())));
        TableSchema booleanKeySchema =
                new TableSchema(1, booleanKeyFields, 10, emptyList(), emptyList(), options, "");
        assertThatCode(() -> validateTableSchema(booleanKeySchema)).doesNotThrowAnyException();
    }

    @Test
    public void testUnsupportedNestedBlobTypes() {
        DataType rowBlob = DataTypes.ROW(DataTypes.FIELD(2, "nested_blob", DataTypes.BLOB()));
        List<DataType> unsupportedTypes =
                Arrays.asList(
                        DataTypes.MAP(DataTypes.BLOB(), DataTypes.INT()),
                        rowBlob,
                        DataTypes.ARRAY(rowBlob),
                        DataTypes.MAP(DataTypes.STRING(), rowBlob),
                        DataTypes.MAP(DataTypes.STRING(), DataTypes.ARRAY(DataTypes.BLOB())),
                        DataTypes.ARRAY(DataTypes.ARRAY(DataTypes.BLOB())),
                        DataTypes.ROW(
                                DataTypes.FIELD(
                                        2,
                                        "nested_map",
                                        DataTypes.MAP(DataTypes.INT(), DataTypes.BLOB()))),
                        DataTypes.MULTISET(DataTypes.BLOB()),
                        DataTypes.MAP(
                                DataTypes.STRING(),
                                DataTypes.MAP(DataTypes.INT(), DataTypes.BLOB())));

        for (DataType unsupportedType : unsupportedTypes) {
            List<DataField> fields =
                    Arrays.asList(
                            new DataField(0, "id", DataTypes.INT()),
                            new DataField(1, "payload", unsupportedType));
            TableSchema schema =
                    new TableSchema(1, fields, 10, emptyList(), emptyList(), new HashMap<>(), "");

            assertThatThrownBy(() -> validateTableSchema(schema))
                    .as("type %s", unsupportedType)
                    .hasMessageContaining("Field 'payload' has unsupported nested BLOB type")
                    .hasMessageContaining(
                            "BLOB is only supported as a top-level BLOB, ARRAY<BLOB>, or MAP<X, BLOB> field.");
        }
    }

    @Test
    public void testPrimaryKeyMapBlobField() {
        List<DataField> fields =
                Arrays.asList(
                        new DataField(0, "id", DataTypes.INT()),
                        new DataField(
                                1, "payloads", DataTypes.MAP(DataTypes.INT(), DataTypes.BLOB())));
        Map<String, String> options = new HashMap<>();
        options.put(BUCKET.key(), "1");
        options.put(CoreOptions.BLOB_FIELD.key(), "payloads");

        TableSchema schema =
                new TableSchema(1, fields, 10, emptyList(), singletonList("id"), options, "");
        assertThatCode(() -> validateTableSchema(schema)).doesNotThrowAnyException();
    }

    @Test
    public void testPrimaryKeyMapBlobManagedByType() {
        List<DataField> fields =
                Arrays.asList(
                        new DataField(0, "id", DataTypes.INT()),
                        new DataField(
                                1,
                                "payloads",
                                DataTypes.MAP(DataTypes.STRING(), DataTypes.BLOB())));
        Map<String, String> options = new HashMap<>();
        options.put(BUCKET.key(), "1");

        TableSchema schema =
                new TableSchema(1, fields, 10, emptyList(), singletonList("id"), options, "");
        assertThatCode(() -> validateTableSchema(schema)).doesNotThrowAnyException();
    }

    @Test
    public void testPrimaryKeyArrayBlobField() {
        List<DataField> fields =
                Arrays.asList(
                        new DataField(0, "id", DataTypes.INT()),
                        new DataField(1, "payloads", DataTypes.ARRAY(DataTypes.BLOB())));
        Map<String, String> options = new HashMap<>();
        options.put(BUCKET.key(), "1");
        options.put(CoreOptions.BLOB_FIELD.key(), "payloads");

        TableSchema schema =
                new TableSchema(1, fields, 10, emptyList(), singletonList("id"), options, "");

        assertThatCode(() -> validateTableSchema(schema)).doesNotThrowAnyException();
    }

    @Test
    public void testPrimaryKeyArrayBlobManagedByType() {
        List<DataField> fields =
                Arrays.asList(
                        new DataField(0, "id", DataTypes.INT()),
                        new DataField(1, "payloads", DataTypes.ARRAY(DataTypes.BLOB())));
        Map<String, String> options = new HashMap<>();
        options.put(BUCKET.key(), "1");

        TableSchema schema =
                new TableSchema(1, fields, 10, emptyList(), singletonList("id"), options, "");

        assertThatCode(() -> validateTableSchema(schema)).doesNotThrowAnyException();
    }

    @Test
    public void testPrimaryKeyBlobFileField() {
        List<DataField> fields =
                Arrays.asList(
                        new DataField(0, "id", DataTypes.INT()),
                        new DataField(1, "payload", DataTypes.BLOB()));
        Map<String, String> options = new HashMap<>();
        options.put(BUCKET.key(), "1");
        options.put(CoreOptions.BLOB_FIELD.key(), "payload");

        TableSchema schema =
                new TableSchema(1, fields, 10, emptyList(), singletonList("id"), options, "");

        assertThatCode(() -> validateTableSchema(schema)).doesNotThrowAnyException();
    }

    @Test
    public void testVideoFrameFieldValidation() {
        List<DataField> fields =
                Arrays.asList(
                        new DataField(0, "id", DataTypes.INT()),
                        new DataField(1, "video", DataTypes.BLOB()),
                        new DataField(2, "other_video", DataTypes.BLOB()));
        Map<String, String> options = new HashMap<>();
        options.put(BUCKET.key(), "-1");
        options.put(CoreOptions.ROW_TRACKING_ENABLED.key(), "true");
        options.put(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true");
        options.put(CoreOptions.VIDEO_FRAME_FIELD.key(), "video");

        TableSchema schema = new TableSchema(1, fields, 10, emptyList(), emptyList(), options, "");
        assertThatCode(() -> validateTableSchema(schema)).doesNotThrowAnyException();

        options.put(CoreOptions.VIDEO_FRAME_FIELD.key(), "video,other_video");
        assertThatCode(() -> validateTableSchema(schema)).doesNotThrowAnyException();

        options.put(CoreOptions.VIDEO_FRAME_FIELD.key(), "video");
        options.put(CoreOptions.BLOB_DESCRIPTOR_FIELD.key(), "video");
        assertThatThrownBy(() -> validateTableSchema(schema))
                .hasMessageContaining("video-frame-field")
                .hasMessageContaining("blob-descriptor-field");
    }

    @Test
    public void testVideoFrameRejectsNestedAndPrimaryKeyFields() {
        Map<String, String> options = new HashMap<>();
        options.put(BUCKET.key(), "-1");
        options.put(CoreOptions.ROW_TRACKING_ENABLED.key(), "true");
        options.put(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true");
        options.put(CoreOptions.VIDEO_FRAME_FIELD.key(), "video");
        List<DataField> nestedFields =
                Arrays.asList(
                        new DataField(0, "id", DataTypes.INT()),
                        new DataField(1, "video", DataTypes.ARRAY(DataTypes.BLOB())));
        TableSchema nested =
                new TableSchema(1, nestedFields, 10, emptyList(), emptyList(), options, "");
        assertThatThrownBy(() -> validateTableSchema(nested))
                .hasMessageContaining("must be a scalar BLOB field");

        options.put(BUCKET.key(), "1");
        List<DataField> scalarFields =
                Arrays.asList(
                        new DataField(0, "id", DataTypes.INT()),
                        new DataField(1, "video", DataTypes.BLOB()));
        TableSchema primaryKey =
                new TableSchema(1, scalarFields, 10, emptyList(), singletonList("id"), options, "");
        assertThatThrownBy(() -> validateTableSchema(primaryKey))
                .hasMessageContaining("only supports append-only tables");
    }

    @Test
    public void testPrimaryKeyInlineBlobDoesNotTriggerManagedRestrictions() {
        // Partial-update supports scalar blob-descriptor-field, managed blob-field, and
        // blob-view-field on primary-key tables.
        List<DataField> fields =
                Arrays.asList(
                        new DataField(0, "id", DataTypes.INT()),
                        new DataField(1, "payload", DataTypes.BLOB()));
        Map<String, String> options = new HashMap<>();
        options.put(BUCKET.key(), "1");
        options.put(CoreOptions.BLOB_DESCRIPTOR_FIELD.key(), "payload");
        options.put(CoreOptions.MERGE_ENGINE.key(), "partial-update");

        TableSchema schema =
                new TableSchema(1, fields, 10, emptyList(), singletonList("id"), options, "");

        assertThatCode(() -> validateTableSchema(schema)).doesNotThrowAnyException();
    }

    @Test
    public void testPartialUpdatePreserveDeleteBoundary() {
        String key = CoreOptions.PARTIAL_UPDATE_PRESERVE_DELETE_BOUNDARY.key();
        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.MERGE_ENGINE.key(), "partial-update");
        options.put(CoreOptions.PARTIAL_UPDATE_REMOVE_RECORD_ON_DELETE.key(), "true");
        options.put(key, "true");
        assertThatCode(() -> validatePreserveDeleteBoundary(options)).doesNotThrowAnyException();

        assertPreserveDeleteBoundaryRejected(
                options, CoreOptions.MERGE_ENGINE.key(), "aggregation", "partial-update");
        assertPreserveDeleteBoundaryRejected(
                options,
                CoreOptions.PARTIAL_UPDATE_REMOVE_RECORD_ON_DELETE.key(),
                "false",
                CoreOptions.PARTIAL_UPDATE_REMOVE_RECORD_ON_DELETE.key());
        // the merge function forbids sequence-group with remove-record-on-delete
        assertPreserveDeleteBoundaryRejected(
                options,
                "fields.f1.sequence-group",
                "f2",
                "sequence-group and partial-update.remove-record-on-delete have conflicting");
        assertPreserveDeleteBoundaryRejected(
                options, CoreOptions.SEQUENCE_FIELD.key(), "f1", CoreOptions.SEQUENCE_FIELD.key());
        assertPreserveDeleteBoundaryRejected(
                options,
                CoreOptions.SEQUENCE_SNAPSHOT_ORDERING.key(),
                "true",
                CoreOptions.SEQUENCE_SNAPSHOT_ORDERING.key());
        assertPreserveDeleteBoundaryRejected(
                options, CoreOptions.DELETION_VECTORS_ENABLED.key(), "true", "deletion vectors");
        assertPreserveDeleteBoundaryRejected(
                options,
                CoreOptions.CHANGELOG_PRODUCER.key(),
                "input",
                CoreOptions.CHANGELOG_PRODUCER.key());
        assertPreserveDeleteBoundaryRejected(
                options, CoreOptions.FORCE_LOOKUP.key(), "true", "lookup");
        assertPreserveDeleteBoundaryRejected(options, BUCKET.key(), "-2", "postpone bucket");

        Map<String, String> withTimeField = new HashMap<>(options);
        withTimeField.put(CoreOptions.RECORD_LEVEL_TIME_FIELD.key(), "f1");
        assertPreserveDeleteBoundaryRejected(
                withTimeField,
                CoreOptions.RECORD_LEVEL_EXPIRE_TIME.key(),
                "1 d",
                CoreOptions.RECORD_LEVEL_EXPIRE_TIME.key());
    }

    @Test
    public void testPartialUpdatePreserveDeleteBoundaryRequiresPrimaryKey() {
        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.MERGE_ENGINE.key(), "partial-update");
        options.put(CoreOptions.PARTIAL_UPDATE_REMOVE_RECORD_ON_DELETE.key(), "true");
        options.put(CoreOptions.PARTIAL_UPDATE_PRESERVE_DELETE_BOUNDARY.key(), "true");
        options.put(BUCKET.key(), "-1");
        List<DataField> fields =
                Arrays.asList(
                        new DataField(0, "id", DataTypes.INT()),
                        new DataField(1, "f1", DataTypes.INT()));
        assertThatThrownBy(
                        () ->
                                validateTableSchema(
                                        new TableSchema(
                                                1,
                                                fields,
                                                10,
                                                emptyList(),
                                                emptyList(),
                                                options,
                                                "")))
                .hasMessageContaining("can only be enabled for a table with primary keys");
    }

    private void assertPreserveDeleteBoundaryRejected(
            Map<String, String> validOptions, String key, String value, String message) {
        Map<String, String> options = new HashMap<>(validOptions);
        options.put(key, value);
        assertThatThrownBy(() -> validatePreserveDeleteBoundary(options))
                .hasMessageContaining(message);
    }

    private void validatePreserveDeleteBoundary(Map<String, String> options) {
        List<DataField> fields =
                Arrays.asList(
                        new DataField(0, "id", DataTypes.INT()),
                        new DataField(1, "f1", DataTypes.INT()),
                        new DataField(2, "f2", DataTypes.INT()),
                        new DataField(
                                3,
                                "mv",
                                DataTypes.ROW(
                                        DataTypes.INT(),
                                        DataTypes.STRING(),
                                        DataTypes.MAP(DataTypes.INT(), DataTypes.STRING()))));
        Map<String, String> tableOptions = new HashMap<>(options);
        tableOptions.putIfAbsent(BUCKET.key(), "1");
        validateTableSchema(
                new TableSchema(1, fields, 10, emptyList(), singletonList("id"), tableOptions, ""));
    }

    @Test
    public void testPartialUpdateAllowsBlobViewField() {
        List<DataField> fields =
                Arrays.asList(
                        new DataField(0, "id", DataTypes.INT()),
                        new DataField(1, "view", DataTypes.BLOB()));
        Map<String, String> options = new HashMap<>();
        options.put(BUCKET.key(), "1");
        options.put(CoreOptions.BLOB_VIEW_FIELD.key(), "view");
        options.put(CoreOptions.MERGE_ENGINE.key(), "partial-update");

        TableSchema schema =
                new TableSchema(1, fields, 10, emptyList(), singletonList("id"), options, "");

        assertThatCode(() -> validateTableSchema(schema)).doesNotThrowAnyException();
    }

    @Test
    public void testPartialUpdateAllowsDescriptorWithBlobViewField() {
        List<DataField> fields =
                Arrays.asList(
                        new DataField(0, "id", DataTypes.INT()),
                        new DataField(1, "payload", DataTypes.BLOB()),
                        new DataField(2, "view", DataTypes.BLOB()));
        Map<String, String> options = new HashMap<>();
        options.put(BUCKET.key(), "1");
        options.put(CoreOptions.BLOB_DESCRIPTOR_FIELD.key(), "payload");
        options.put(CoreOptions.BLOB_VIEW_FIELD.key(), "view");
        options.put(CoreOptions.MERGE_ENGINE.key(), "partial-update");

        TableSchema schema =
                new TableSchema(1, fields, 10, emptyList(), singletonList("id"), options, "");

        assertThatCode(() -> validateTableSchema(schema)).doesNotThrowAnyException();
    }

    @Test
    public void testPartialUpdateAllowsManagedBlobField() {
        List<DataField> fields =
                Arrays.asList(
                        new DataField(0, "id", DataTypes.INT()),
                        new DataField(1, "payload", DataTypes.BLOB()));
        Map<String, String> options = new HashMap<>();
        options.put(BUCKET.key(), "1");
        options.put(CoreOptions.BLOB_FIELD.key(), "payload");
        options.put(CoreOptions.MERGE_ENGINE.key(), "partial-update");

        TableSchema schema =
                new TableSchema(1, fields, 10, emptyList(), singletonList("id"), options, "");

        assertThatCode(() -> validateTableSchema(schema)).doesNotThrowAnyException();
    }

    @Test
    public void testPartialUpdateRejectsManagedBlobRetractAggregation() {
        List<DataField> fields =
                Arrays.asList(
                        new DataField(0, "id", DataTypes.INT()),
                        new DataField(1, "payload", DataTypes.BLOB()),
                        new DataField(2, "ts", DataTypes.INT()));
        Map<String, String> options = new HashMap<>();
        options.put(BUCKET.key(), "1");
        options.put(CoreOptions.BLOB_FIELD.key(), "payload");
        options.put(CoreOptions.MERGE_ENGINE.key(), "partial-update");
        options.put("fields.ts.sequence-group", "payload");
        options.put("fields.payload.aggregate-function", "last_non_null_value");

        TableSchema schema =
                new TableSchema(1, fields, 10, emptyList(), singletonList("id"), options, "");
        assertThatThrownBy(() -> validateTableSchema(schema))
                .hasMessageContaining(
                        "Managed BLOB field 'payload' cannot use aggregate function "
                                + "'last_non_null_value'")
                .hasMessageContaining("fields.payload.ignore-retract");

        options.put("fields.payload.ignore-retract", "true");
        assertThatCode(() -> validateTableSchema(schema)).doesNotThrowAnyException();

        options.remove("fields.payload.ignore-retract");
        options.put("fields.payload.aggregate-function", "last_value");
        assertThatCode(() -> validateTableSchema(schema)).doesNotThrowAnyException();

        options.put("fields.payload.aggregate-function", "last_non_null_value");
        options.put(CoreOptions.IGNORE_DELETE.key(), "true");
        assertThatCode(() -> validateTableSchema(schema)).doesNotThrowAnyException();

        options.remove(CoreOptions.IGNORE_DELETE.key());
        options.remove("fields.ts.sequence-group");
        assertThatCode(() -> validateTableSchema(schema)).doesNotThrowAnyException();

        options.remove("fields.payload.aggregate-function");
        options.put("fields.ts.sequence-group", "payload");
        options.put("fields.default-aggregate-function", "last_non_null_value");
        assertThatThrownBy(() -> validateTableSchema(schema))
                .hasMessageContaining(
                        "Managed BLOB field 'payload' cannot use aggregate function "
                                + "'last_non_null_value'");
    }

    @Test
    public void testPartialUpdateRejectsBlobSequenceGroupOrderingFields() {
        List<DataType> unsupportedTypes =
                Arrays.asList(
                        DataTypes.BLOB(),
                        DataTypes.ARRAY(DataTypes.BLOB()),
                        DataTypes.MAP(DataTypes.STRING(), DataTypes.BLOB()));
        for (DataType unsupportedType : unsupportedTypes) {
            List<DataField> fields =
                    Arrays.asList(
                            new DataField(0, "id", DataTypes.INT()),
                            new DataField(1, "ordering", unsupportedType),
                            new DataField(2, "payload", DataTypes.INT()),
                            new DataField(3, "ts", DataTypes.INT()));
            Map<String, String> options = new HashMap<>();
            options.put(BUCKET.key(), "1");
            options.put(CoreOptions.BLOB_FIELD.key(), "ordering");
            options.put(CoreOptions.MERGE_ENGINE.key(), "partial-update");
            options.put("fields.ordering.sequence-group", "payload");
            TableSchema schema =
                    new TableSchema(1, fields, 10, emptyList(), singletonList("id"), options, "");

            assertThatThrownBy(() -> validateTableSchema(schema))
                    .as("ordering type %s", unsupportedType)
                    .hasMessageContaining("Field 'ordering' with type")
                    .hasMessageContaining("cannot be used as a sequence-group ordering field")
                    .hasMessageContaining("fields.ordering.sequence-group");

            options.remove("fields.ordering.sequence-group");
            options.put("fields.ts,ordering.sequence-group", "payload");
            assertThatThrownBy(() -> validateTableSchema(schema))
                    .as("multi-field ordering type %s", unsupportedType)
                    .hasMessageContaining("Field 'ordering' with type")
                    .hasMessageContaining("fields.ts,ordering.sequence-group");

            options.remove("fields.ts,ordering.sequence-group");
            options.put("fields.ts.sequence-group", "ordering,payload");
            assertThatCode(() -> validateTableSchema(schema))
                    .as("protected type %s", unsupportedType)
                    .doesNotThrowAnyException();

            options.remove("fields.ts.sequence-group");
            options.put("fields.ordering.sequence-group", "payload");
            options.put(CoreOptions.MERGE_ENGINE.key(), "deduplicate");
            assertThatCode(() -> validateTableSchema(schema))
                    .as("dormant ordering option with type %s", unsupportedType)
                    .doesNotThrowAnyException();
        }
    }

    @Test
    public void testPartialUpdateRejectsMalformedSequenceGroupOption() {
        List<DataField> fields =
                Arrays.asList(
                        new DataField(0, "id", DataTypes.INT()),
                        new DataField(1, "payload", DataTypes.INT()),
                        new DataField(2, "ts", DataTypes.INT()));
        Map<String, String> options = new HashMap<>();
        options.put(BUCKET.key(), "1");
        options.put(CoreOptions.MERGE_ENGINE.key(), "partial-update");
        options.put("fields.ts.xsequence-group", "payload");
        TableSchema schema =
                new TableSchema(1, fields, 10, emptyList(), singletonList("id"), options, "");

        assertThatThrownBy(() -> validateTableSchema(schema))
                .hasMessageContaining("Invalid sequence-group option: fields.ts.xsequence-group");
    }

    @Test
    public void testPartialUpdateRejectsOverlappingSequenceGroupOrderingFields() {
        List<DataField> fields =
                Arrays.asList(
                        new DataField(0, "id", DataTypes.INT()),
                        new DataField(1, "a", DataTypes.INT()),
                        new DataField(2, "b", DataTypes.INT()),
                        new DataField(3, "s", DataTypes.INT()),
                        new DataField(4, "t", DataTypes.INT()));
        Map<String, String> options = new HashMap<>();
        options.put(BUCKET.key(), "1");
        options.put(CoreOptions.MERGE_ENGINE.key(), "partial-update");
        options.put("fields.s.sequence-group", "a");
        options.put("fields.t,s.sequence-group", "b");
        TableSchema schema =
                new TableSchema(1, fields, 10, emptyList(), singletonList("id"), options, "");

        assertThatThrownBy(() -> validateTableSchema(schema))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Sequence field 's' is shared by sequence groups")
                .hasMessageContaining("fields.s.sequence-group")
                .hasMessageContaining("fields.t,s.sequence-group");
    }

    @Test
    public void testPrimaryKeyBlobViewCoexistsWithManagedBlob() {
        List<DataField> fields =
                Arrays.asList(
                        new DataField(0, "id", DataTypes.INT()),
                        new DataField(1, "payload", DataTypes.BLOB()),
                        new DataField(2, "view", DataTypes.BLOB()));
        Map<String, String> options = new HashMap<>();
        options.put(BUCKET.key(), "1");
        options.put(CoreOptions.BLOB_FIELD.key(), "payload");
        options.put(CoreOptions.BLOB_VIEW_FIELD.key(), "view");

        TableSchema schema =
                new TableSchema(1, fields, 10, emptyList(), singletonList("id"), options, "");

        assertThatCode(() -> validateTableSchema(schema)).doesNotThrowAnyException();
    }

    @Test
    public void testPrimaryKeyManagedBlobAllowsFirstRow() {
        Map<String, String> options = new HashMap<>();
        options.put(BUCKET.key(), "1");
        options.put(CoreOptions.BLOB_FIELD.key(), "payload");
        options.put(CoreOptions.MERGE_ENGINE.key(), "first-row");
        options.put(CoreOptions.CHANGELOG_PRODUCER.key(), "none");

        assertThatCode(
                        () ->
                                validateTableSchema(
                                        primaryKeyBlobSchema(
                                                options, singletonList("id"), emptyList())))
                .doesNotThrowAnyException();
    }

    @Test
    public void testPrimaryKeyBlobRejectsUnsupportedSemantics() {
        Map<String, String> options = new HashMap<>();
        options.put(BUCKET.key(), "1");
        options.put(CoreOptions.BLOB_FIELD.key(), "payload");

        assertThatThrownBy(
                        () ->
                                validateTableSchema(
                                        primaryKeyBlobSchema(
                                                options, singletonList("payload"), emptyList())))
                .hasMessage("Managed BLOB fields cannot be primary keys: [payload].");

        Map<String, String> sequenceOptions = new HashMap<>(options);
        sequenceOptions.put(CoreOptions.SEQUENCE_FIELD.key(), "payload");
        assertThatThrownBy(
                        () ->
                                validateTableSchema(
                                        primaryKeyBlobSchema(
                                                sequenceOptions, singletonList("id"), emptyList())))
                .hasMessage("Managed BLOB fields cannot be sequence fields: [payload].");

        Map<String, String> mergeOptions = new HashMap<>(options);
        mergeOptions.put(CoreOptions.MERGE_ENGINE.key(), "partial-update");
        assertThatThrownBy(
                        () ->
                                validateTableSchema(
                                        primaryKeyBlobSchema(
                                                mergeOptions,
                                                singletonList("payload"),
                                                emptyList())))
                .hasMessage("Managed BLOB fields cannot be primary keys: [payload].");

        Map<String, String> mergeSequenceOptions = new HashMap<>(mergeOptions);
        mergeSequenceOptions.put(CoreOptions.SEQUENCE_FIELD.key(), "payload");
        assertThatThrownBy(
                        () ->
                                validateTableSchema(
                                        primaryKeyBlobSchema(
                                                mergeSequenceOptions,
                                                singletonList("id"),
                                                emptyList())))
                .hasMessage("Managed BLOB fields cannot be sequence fields: [payload].");

        assertThatCode(
                        () ->
                                validateTableSchema(
                                        primaryKeyBlobSchema(
                                                mergeOptions, singletonList("id"), emptyList())))
                .doesNotThrowAnyException();

        Map<String, String> changelogOptions = new HashMap<>(options);
        changelogOptions.put(CoreOptions.CHANGELOG_PRODUCER.key(), "input");
        assertThatThrownBy(
                        () ->
                                validateTableSchema(
                                        primaryKeyBlobSchema(
                                                changelogOptions,
                                                singletonList("id"),
                                                emptyList())))
                .hasMessage(
                        "Primary-key managed BLOB tables only support changelog-producer 'none'.");

        Map<String, String> externalPathOptions = new HashMap<>(options);
        externalPathOptions.put(CoreOptions.DATA_FILE_EXTERNAL_PATHS.key(), "file:///tmp/data");
        assertThatThrownBy(
                        () ->
                                validateTableSchema(
                                        primaryKeyBlobSchema(
                                                externalPathOptions,
                                                singletonList("id"),
                                                emptyList())))
                .hasMessage(
                        "Primary-key managed BLOB tables do not support 'data-file.external-paths'.");

        Map<String, String> clusteringOptions = new HashMap<>(options);
        clusteringOptions.put(CoreOptions.PK_CLUSTERING_OVERRIDE.key(), "true");
        clusteringOptions.put(CoreOptions.CLUSTERING_COLUMNS.key(), "id");
        clusteringOptions.put(CoreOptions.DELETION_VECTORS_ENABLED.key(), "true");
        assertThatThrownBy(
                        () ->
                                validateTableSchema(
                                        primaryKeyBlobSchema(
                                                clusteringOptions,
                                                singletonList("id"),
                                                emptyList())))
                .hasMessage(
                        "Primary-key managed BLOB tables do not support 'pk-clustering-override'.");
    }

    @Test
    public void testQueryAuthOnlyOnFileStoreTables() {
        for (String type : Arrays.asList("format-table", "object-table")) {
            Map<String, String> options = new HashMap<>();
            options.put(CoreOptions.QUERY_AUTH_ENABLED.key(), "true");
            options.put(CoreOptions.TYPE.key(), type);
            assertThatThrownBy(() -> validateTableSchema(queryAuthSchema(options)))
                    .hasMessageContaining(CoreOptions.QUERY_AUTH_ENABLED.key());
        }

        for (String type : Arrays.asList("table", "materialized-table")) {
            Map<String, String> options = new HashMap<>();
            options.put(CoreOptions.QUERY_AUTH_ENABLED.key(), "true");
            options.put(CoreOptions.TYPE.key(), type);
            validateTableSchema(queryAuthSchema(options));
        }
    }

    private TableSchema queryAuthSchema(Map<String, String> options) {
        return new TableSchema(
                1,
                singletonList(new DataField(0, "id", DataTypes.INT())),
                10,
                emptyList(),
                emptyList(),
                options,
                "");
    }

    private TableSchema primaryKeyBlobSchema(
            Map<String, String> options, List<String> primaryKeys, List<String> partitionKeys) {
        return new TableSchema(
                1,
                Arrays.asList(
                        new DataField(0, "id", DataTypes.INT()),
                        new DataField(1, "payload", DataTypes.BLOB())),
                10,
                partitionKeys,
                primaryKeys,
                options,
                "");
    }

    @Test
    public void testPartialUpdateTableAggregateFunctionWithoutSequenceGroup() {
        Map<String, String> options = new HashMap<>(2);
        options.put("merge-engine", "partial-update");
        options.put("fields.f3.aggregate-function", "max");
        assertThatThrownBy(() -> validateTableSchemaExec(options))
                .hasMessageContaining(
                        "Must use sequence group for aggregation functions but not found for field");

        options.put("fields.f2.sequence-group", "f3");
        assertThatCode(() -> validateTableSchemaExec(options)).doesNotThrowAnyException();
    }

    @ParameterizedTest
    @CsvSource({"aggregation, k1", "aggregation, k2", "partial-update, k1", "partial-update, k2"})
    void testPrimaryKeyIgnoreRetract(String mergeEngine, String primaryKey) {
        Map<String, String> options = new HashMap<>();
        options.put("merge-engine", mergeEngine);
        options.put("fields.v.aggregate-function", "last_non_null_value");
        options.put("fields.v.ignore-retract", "true");
        TableSchema schema =
                new TableSchema(
                        1,
                        Arrays.asList(
                                new DataField(0, "k1", DataTypes.INT()),
                                new DataField(1, "k2", DataTypes.INT()),
                                new DataField(2, "v", DataTypes.INT())),
                        2,
                        singletonList("k1"),
                        Arrays.asList("k1", "k2"),
                        options,
                        "");

        assertThatCode(() -> validateTableSchema(schema)).doesNotThrowAnyException();

        String option = "fields." + primaryKey + ".ignore-retract";
        options.put(option, "true");
        assertThatThrownBy(() -> validateTableSchema(schema.copy(options)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(
                        "Primary key field '"
                                + primaryKey
                                + "' cannot be configured with '"
                                + option
                                + "=true'.");

        options.put(option, "false");
        assertThatCode(() -> validateTableSchema(schema.copy(options))).doesNotThrowAnyException();
    }

    @ParameterizedTest
    @CsvSource({
        "aggregation, fields.data.num.aggregate-function, sum",
        "partial-update, fields.data.num.sequence-group.sort-order, descending"
    })
    public void testNestedRowOptionRejected(String mergeEngine, String optionKey, String value) {
        // PAIMON-6471: nested-path agg config was silently ignored, leaving the parent ROW
        // on the default aggregator and producing wrong results without any error.
        List<DataField> fields =
                Arrays.asList(
                        new DataField(0, "id", DataTypes.INT()),
                        new DataField(
                                1,
                                "data",
                                DataTypes.ROW(
                                        DataTypes.FIELD(2, "num", DataTypes.INT()),
                                        DataTypes.FIELD(3, "info", DataTypes.STRING()))));

        Map<String, String> options = new HashMap<>();
        options.put("merge-engine", mergeEngine);
        options.put(optionKey, value);
        options.put("fields.data.sequence-group", "data");
        options.put(BUCKET.key(), "1");

        TableSchema schema =
                new TableSchema(1, fields, 10, emptyList(), singletonList("id"), options, "");

        assertThatThrownBy(() -> validateTableSchema(schema))
                .hasMessageContaining("Nested-field path is not supported on ROW field 'data'")
                .hasMessageContaining(optionKey);
    }

    @Test
    public void testMapStorageLayout() {
        List<DataField> fields =
                Arrays.asList(
                        new DataField(0, "id", DataTypes.INT()),
                        new DataField(
                                1,
                                "metrics",
                                DataTypes.MAP(DataTypes.STRING().notNull(), DataTypes.INT())),
                        new DataField(
                                2, "codes", DataTypes.MAP(DataTypes.INT(), DataTypes.STRING())));

        Map<String, String> options = new HashMap<>();
        options.put(BUCKET.key(), "-1");
        options.put("fields.metrics.map.storage-layout", "shared-shredding");
        assertThatNoException()
                .isThrownBy(
                        () ->
                                validateTableSchema(
                                        new TableSchema(
                                                1,
                                                fields,
                                                10,
                                                emptyList(),
                                                emptyList(),
                                                options,
                                                "")));

        options.put("fields.metrics.map.storage-layout", "default");
        assertThatNoException()
                .isThrownBy(
                        () ->
                                validateTableSchema(
                                        new TableSchema(
                                                1,
                                                fields,
                                                10,
                                                emptyList(),
                                                emptyList(),
                                                options,
                                                "")));

        options.put("fields.nonexist.map.storage-layout", "shared-shredding");
        assertThatThrownBy(
                        () ->
                                validateTableSchema(
                                        new TableSchema(
                                                1,
                                                fields,
                                                10,
                                                emptyList(),
                                                emptyList(),
                                                options,
                                                "")))
                .hasMessageContaining("Field nonexist can not be found in table schema.");

        options.remove("fields.nonexist.map.storage-layout");
        options.put("fields.id.map.storage-layout", "default");
        assertThatThrownBy(
                        () ->
                                validateTableSchema(
                                        new TableSchema(
                                                1,
                                                fields,
                                                10,
                                                emptyList(),
                                                emptyList(),
                                                options,
                                                "")))
                .hasMessageContaining(
                        "Column 'id' is configured with map.storage-layout but its type is not MAP.");

        options.remove("fields.id.map.storage-layout");
        options.put("fields.codes.map.storage-layout", "shared-shredding");
        assertThatThrownBy(
                        () ->
                                validateTableSchema(
                                        new TableSchema(
                                                1,
                                                fields,
                                                10,
                                                emptyList(),
                                                emptyList(),
                                                options,
                                                "")))
                .hasMessageContaining(
                        "Column 'codes' is configured with map.storage-layout=shared-shredding but its type is not MAP<STRING NOT NULL, T>.");

        options.remove("fields.codes.map.storage-layout");
        options.put("fields.metrics.map.storage-layout", "shared-shredding");
        List<DataField> nullableKeyFields =
                Arrays.asList(
                        new DataField(0, "id", DataTypes.INT()),
                        new DataField(
                                1, "metrics", DataTypes.MAP(DataTypes.STRING(), DataTypes.INT())));
        assertThatThrownBy(
                        () ->
                                validateTableSchema(
                                        new TableSchema(
                                                1,
                                                nullableKeyFields,
                                                10,
                                                emptyList(),
                                                emptyList(),
                                                options,
                                                "")))
                .hasMessageContaining(
                        "Column 'metrics' is configured with map.storage-layout=shared-shredding but its map key type is nullable.");

        options.put("fields.metrics.map.shared-shredding.max-columns", "0");
        assertThatThrownBy(
                        () ->
                                validateTableSchema(
                                        new TableSchema(
                                                1,
                                                fields,
                                                10,
                                                emptyList(),
                                                emptyList(),
                                                options,
                                                "")))
                .hasMessageContaining("options map.shared-shredding.max-columns must > 0");

        options.put("fields.metrics.map.shared-shredding.max-columns", "1");
        options.put("fields.metrics.map.shared-shredding.column-placement-policy", "invalid");
        assertThatThrownBy(
                        () ->
                                validateTableSchema(
                                        new TableSchema(
                                                1,
                                                fields,
                                                10,
                                                emptyList(),
                                                emptyList(),
                                                options,
                                                "")))
                .hasMessageContaining("invalid");
    }

    @Test
    public void testMapSharedShreddingCannotCombineWithUnsupportedTypes() {
        List<DataField> variantFields = topLevelPayloadFields(DataTypes.VARIANT());
        String variantMessage =
                "MAP shared-shredding currently cannot be used with Variant fields.";
        assertMapSharedShreddingValidationFailed(
                variantFields, mapSharedShreddingOptions(), variantMessage);

        Map<String, String> inferVariantOptions = mapSharedShreddingOptions();
        inferVariantOptions.put(CoreOptions.VARIANT_INFER_SHREDDING_SCHEMA.key(), "true");
        assertMapSharedShreddingValidationFailed(
                variantFields, inferVariantOptions, variantMessage);

        Map<String, String> explicitVariantOptions = mapSharedShreddingOptions();
        explicitVariantOptions.put(CoreOptions.VARIANT_SHREDDING_SCHEMA.key(), "{}");
        assertMapSharedShreddingValidationFailed(
                variantFields, explicitVariantOptions, variantMessage);

        assertMapSharedShreddingValidationFailed(
                mapValueFields(DataTypes.BLOB()),
                mapSharedShreddingOptions(),
                "MAP shared-shredding currently cannot contain BLOB fields.");
        assertMapSharedShreddingValidationFailed(
                nestedMapValueFields(DataTypes.BLOB()),
                mapSharedShreddingOptions(),
                "MAP shared-shredding currently cannot contain BLOB fields.");

        DataType multisetType = DataTypes.MULTISET(DataTypes.INT());
        assertMapSharedShreddingValidationFailed(
                mapValueFields(multisetType),
                mapSharedShreddingOptions(),
                "MAP shared-shredding currently cannot be used with MULTISET fields.");
        assertMapSharedShreddingValidationFailed(
                nestedMapValueFields(multisetType),
                mapSharedShreddingOptions(),
                "MAP shared-shredding currently cannot be used with MULTISET fields.");
        assertMapSharedShreddingValidationFailed(
                topLevelPayloadFields(multisetType),
                mapSharedShreddingOptions(),
                "MAP shared-shredding currently cannot be used with MULTISET fields.");

        DataType vectorType = DataTypes.VECTOR(3, DataTypes.FLOAT());
        assertMapSharedShreddingValidationFailed(
                mapValueFields(vectorType),
                mapSharedShreddingOptions(),
                "MAP shared-shredding currently cannot contain VECTOR fields.");
    }

    @Test
    public void testMapSharedShreddingFileFormatValidation() {
        Map<String, String> fileFormatOptions = mapSharedShreddingOptions();
        fileFormatOptions.put(CoreOptions.FILE_FORMAT.key(), "avro");
        assertThatThrownBy(
                        () ->
                                validateTableSchema(
                                        mapSharedShreddingSchema(fileFormatOptions, emptyList())))
                .hasMessageContaining(
                        "MAP shared-shredding only supports parquet/orc file formats, but file.format is avro.");

        Map<String, String> levelFormatOptions = mapSharedShreddingOptions();
        levelFormatOptions.put(CoreOptions.FILE_FORMAT_PER_LEVEL.key(), "0:avro");
        assertThatThrownBy(
                        () ->
                                validateTableSchema(
                                        mapSharedShreddingSchema(levelFormatOptions, emptyList())))
                .hasMessageContaining(
                        "MAP shared-shredding only supports parquet/orc file formats, but file.format.per.level.0 is avro.");

        Map<String, String> changelogFormatOptions = mapSharedShreddingOptions();
        changelogFormatOptions.put(CoreOptions.CHANGELOG_FILE_FORMAT.key(), "avro");
        assertThatThrownBy(
                        () ->
                                validateTableSchema(
                                        mapSharedShreddingSchema(
                                                changelogFormatOptions, emptyList())))
                .hasMessageContaining(
                        "MAP shared-shredding only supports parquet/orc file formats, but changelog-file.format is avro.");

        Map<String, String> vectorFormatOptions = mapSharedShreddingOptions();
        vectorFormatOptions.put(DATA_EVOLUTION_ENABLED.key(), "true");
        vectorFormatOptions.put(CoreOptions.ROW_TRACKING_ENABLED.key(), "true");
        vectorFormatOptions.put(CoreOptions.VECTOR_FILE_FORMAT.key(), "json");
        assertThatCode(
                        () ->
                                validateTableSchema(
                                        mapSharedShreddingSchema(vectorFormatOptions, emptyList())))
                .doesNotThrowAnyException();
    }

    @Test
    public void testMapSharedShreddingFileCompressionValidation() {
        Map<String, String> fileCompressionOptions = mapSharedShreddingOptions();
        fileCompressionOptions.put(CoreOptions.FILE_COMPRESSION.key(), "snappy");
        assertThatThrownBy(
                        () ->
                                validateTableSchema(
                                        mapSharedShreddingSchema(
                                                fileCompressionOptions, emptyList())))
                .hasMessageContaining(
                        "MAP shared-shredding only supports none/lz4/zstd compression, but file.compression is snappy.");

        Map<String, String> levelCompressionOptions = mapSharedShreddingOptions();
        levelCompressionOptions.put(CoreOptions.FILE_COMPRESSION_PER_LEVEL.key(), "0:snappy");
        assertThatThrownBy(
                        () ->
                                validateTableSchema(
                                        mapSharedShreddingSchema(
                                                levelCompressionOptions, emptyList())))
                .hasMessageContaining(
                        "MAP shared-shredding only supports none/lz4/zstd compression, but file.compression.per.level.0 is snappy.");

        Map<String, String> changelogCompressionOptions = mapSharedShreddingOptions();
        changelogCompressionOptions.put(CoreOptions.CHANGELOG_FILE_COMPRESSION.key(), "snappy");
        assertThatThrownBy(
                        () ->
                                validateTableSchema(
                                        mapSharedShreddingSchema(
                                                changelogCompressionOptions, emptyList())))
                .hasMessageContaining(
                        "MAP shared-shredding only supports none/lz4/zstd compression, but changelog-file.compression is snappy.");

        for (String compression : Arrays.asList("none", "lz4", "zstd", "ZSTD")) {
            Map<String, String> supportedOptions = mapSharedShreddingOptions();
            supportedOptions.put(CoreOptions.FILE_COMPRESSION.key(), compression);
            assertThatNoException()
                    .isThrownBy(
                            () ->
                                    validateTableSchema(
                                            mapSharedShreddingSchema(
                                                    supportedOptions, emptyList())));
        }
    }

    @Test
    public void testMapSharedShreddingTableModeValidation() {
        Map<String, String> primaryKeyOptions = mapSharedShreddingOptions();
        primaryKeyOptions.put(BUCKET.key(), "-1");
        assertThatNoException()
                .isThrownBy(
                        () ->
                                validateTableSchema(
                                        mapSharedShreddingSchema(
                                                primaryKeyOptions, singletonList("id"))));

        primaryKeyOptions.put(CoreOptions.WRITE_ONLY.key(), "true");
        assertThatNoException()
                .isThrownBy(
                        () ->
                                validateTableSchema(
                                        mapSharedShreddingSchema(
                                                primaryKeyOptions, singletonList("id"))));

        Map<String, String> postponeBucketOptions = mapSharedShreddingOptions();
        postponeBucketOptions.put(BUCKET.key(), String.valueOf(BucketMode.POSTPONE_BUCKET));
        postponeBucketOptions.put(CoreOptions.WRITE_ONLY.key(), "true");
        assertThatThrownBy(
                        () ->
                                validateTableSchema(
                                        mapSharedShreddingSchema(
                                                postponeBucketOptions, singletonList("id"))))
                .hasMessageContaining(
                        "MAP shared-shredding currently does not support postpone bucket mode.");

        Map<String, String> fixedBucketOptions = mapSharedShreddingOptions();
        fixedBucketOptions.put(BUCKET.key(), "1");
        fixedBucketOptions.put(CoreOptions.BUCKET_KEY.key(), "id");
        assertThatNoException()
                .isThrownBy(
                        () ->
                                validateTableSchema(
                                        mapSharedShreddingSchema(fixedBucketOptions, emptyList())));

        Map<String, String> writeOnlyOptions = mapSharedShreddingOptions();
        writeOnlyOptions.put(BUCKET.key(), "1");
        writeOnlyOptions.put(CoreOptions.BUCKET_KEY.key(), "id");
        writeOnlyOptions.put(CoreOptions.WRITE_ONLY.key(), "true");
        assertThatNoException()
                .isThrownBy(
                        () ->
                                validateTableSchema(
                                        mapSharedShreddingSchema(writeOnlyOptions, emptyList())));
    }

    @Test
    public void testMapSharedShreddingNestedFileIndexValidation() {
        Map<String, String> options = mapSharedShreddingOptions();
        options.put("file-index.bloom-filter.columns", "metrics[k]");

        assertThatThrownBy(
                        () -> validateTableSchema(mapSharedShreddingSchema(options, emptyList())))
                .hasMessageContaining(
                        "Column 'metrics' is configured with map.storage-layout=shared-shredding, which does not support nested file index.");
    }

    @Test
    public void testChainTableAllowsNonDeduplicateMergeEngine() {
        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.CHAIN_TABLE_ENABLED.key(), "true");
        options.put(CoreOptions.BUCKET.key(), "1");
        options.put(CoreOptions.SEQUENCE_FIELD.key(), "f2");
        options.put(CoreOptions.PARTITION_TIMESTAMP_PATTERN.key(), "$f0");
        options.put(CoreOptions.PARTITION_TIMESTAMP_FORMATTER.key(), "yyyy-MM-dd");
        options.put(CoreOptions.MERGE_ENGINE.key(), "partial-update");

        List<DataField> fields =
                Arrays.asList(
                        new DataField(0, "f0", DataTypes.STRING()),
                        new DataField(1, "f1", DataTypes.INT()),
                        new DataField(2, "f2", DataTypes.BIGINT()),
                        new DataField(3, "f3", DataTypes.STRING()));
        List<String> partitionKeys = singletonList("f0");
        List<String> primaryKeys = Arrays.asList("f0", "f1");
        TableSchema schema =
                new TableSchema(1, fields, 10, partitionKeys, primaryKeys, options, "");

        assertThatNoException().isThrownBy(() -> validateTableSchema(schema));
    }

    @Test
    public void testChainTableRequiresSequenceField() {
        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.CHAIN_TABLE_ENABLED.key(), "true");
        options.put(CoreOptions.BUCKET.key(), "1");
        options.put(CoreOptions.PARTITION_TIMESTAMP_PATTERN.key(), "$f0");
        options.put(CoreOptions.PARTITION_TIMESTAMP_FORMATTER.key(), "yyyy-MM-dd");

        List<DataField> fields =
                Arrays.asList(
                        new DataField(0, "f0", DataTypes.STRING()),
                        new DataField(1, "f1", DataTypes.INT()),
                        new DataField(2, "f2", DataTypes.BIGINT()),
                        new DataField(3, "f3", DataTypes.STRING()));
        List<String> partitionKeys = singletonList("f0");
        List<String> primaryKeys = Arrays.asList("f0", "f1");
        TableSchema schema =
                new TableSchema(1, fields, 10, partitionKeys, primaryKeys, options, "");

        assertThatThrownBy(() -> validateTableSchema(schema))
                .hasMessage("Sequence field is required for chain table.");
    }

    @Test
    public void testVectorStoreUnknownColumn() {
        Map<String, String> options = new HashMap<>();
        options.put(BUCKET.key(), String.valueOf(-1));
        options.put(CoreOptions.ROW_TRACKING_ENABLED.key(), "true");
        options.put(DATA_EVOLUTION_ENABLED.key(), "true");
        options.put(CoreOptions.FILE_FORMAT.key(), "avro");
        options.put(VECTOR_FILE_FORMAT.key(), "json");
        options.put(VECTOR_FIELD.key(), "f99");

        List<DataField> fields =
                Arrays.asList(
                        new DataField(0, "f0", DataTypes.INT()),
                        new DataField(1, "f1", DataTypes.STRING()));
        assertThatThrownBy(
                        () ->
                                validateTableSchema(
                                        new TableSchema(
                                                1,
                                                fields,
                                                10,
                                                emptyList(),
                                                emptyList(),
                                                options,
                                                "")))
                .hasMessage("Some of the columns specified as vector-field are unknown.");
    }

    @Test
    public void testVectorFieldWithSpaces() {
        Map<String, String> options = new HashMap<>();
        options.put(BUCKET.key(), String.valueOf(-1));
        options.put(CoreOptions.ROW_TRACKING_ENABLED.key(), "true");
        options.put(DATA_EVOLUTION_ENABLED.key(), "true");
        options.put(CoreOptions.FILE_FORMAT.key(), "avro");
        options.put(VECTOR_FILE_FORMAT.key(), "json");
        options.put(VECTOR_FIELD.key(), "v1, v2");

        List<DataField> fields =
                Arrays.asList(
                        new DataField(0, "f0", DataTypes.INT()),
                        new DataField(1, "v1", DataTypes.VECTOR(6, DataTypes.FLOAT())),
                        new DataField(2, "v2", DataTypes.VECTOR(6, DataTypes.FLOAT())));
        assertThatCode(
                        () ->
                                validateTableSchema(
                                        new TableSchema(
                                                1,
                                                fields,
                                                10,
                                                emptyList(),
                                                emptyList(),
                                                options,
                                                "")))
                .doesNotThrowAnyException();
    }

    @Test
    public void testVectorStoreContainsNonVectorColumn() {
        Map<String, String> options = new HashMap<>();
        options.put(BUCKET.key(), String.valueOf(-1));
        options.put(CoreOptions.ROW_TRACKING_ENABLED.key(), "true");
        options.put(DATA_EVOLUTION_ENABLED.key(), "true");
        options.put(CoreOptions.FILE_FORMAT.key(), "avro");
        options.put(VECTOR_FILE_FORMAT.key(), "json");
        options.put(VECTOR_FIELD.key(), "f1");

        List<DataField> fields =
                Arrays.asList(
                        new DataField(0, "f0", DataTypes.INT()),
                        new DataField(1, "f1", DataTypes.FLOAT()));
        assertThatThrownBy(
                        () ->
                                validateTableSchema(
                                        new TableSchema(
                                                1,
                                                fields,
                                                10,
                                                emptyList(),
                                                emptyList(),
                                                options,
                                                "")))
                .hasMessage(
                        "Field name[f1] is configured as vector-field so the type must be vector, but it is FLOAT");
    }

    @Test
    public void testVectorStoreContainsPartitionColumn() {
        Map<String, String> options = new HashMap<>();
        options.put(BUCKET.key(), String.valueOf(-1));
        options.put(CoreOptions.ROW_TRACKING_ENABLED.key(), "true");
        options.put(DATA_EVOLUTION_ENABLED.key(), "true");
        options.put(CoreOptions.FILE_FORMAT.key(), "avro");
        options.put(VECTOR_FILE_FORMAT.key(), "json");
        options.put(VECTOR_FIELD.key(), "f1");

        List<DataField> fields =
                Arrays.asList(
                        new DataField(0, "f0", DataTypes.INT()),
                        new DataField(1, "f1", DataTypes.VECTOR(6, DataTypes.FLOAT())));
        assertThatThrownBy(
                        () ->
                                validateTableSchema(
                                        new TableSchema(
                                                1,
                                                fields,
                                                10,
                                                singletonList("f1"),
                                                emptyList(),
                                                options,
                                                "")))
                .hasMessage("The type VectorType in partition field f1 is unsupported");
    }

    @Test
    public void testVectorStoreRequiresDataEvolutionEnabled() {
        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.FILE_FORMAT.key(), "avro");
        options.put(VECTOR_FILE_FORMAT.key(), "json");
        options.put(VECTOR_FIELD.key(), "f1");

        List<DataField> fields =
                Arrays.asList(
                        new DataField(0, "f0", DataTypes.INT()),
                        new DataField(1, "f1", DataTypes.VECTOR(6, DataTypes.FLOAT())));
        assertThatThrownBy(
                        () ->
                                validateTableSchema(
                                        new TableSchema(
                                                1,
                                                fields,
                                                10,
                                                emptyList(),
                                                emptyList(),
                                                options,
                                                "")))
                .hasMessage(
                        "Data evolution config must enabled for table with vector-store file format.");
    }

    @Test
    public void testVectorTypeCanNotBeKey() {
        assertThatThrownBy(
                        () ->
                                validateTableSchema(
                                        vectorTypeSchema(emptyList(), singletonList("f1"))))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessage(
                        "The type %s in primary key field %s is unsupported", "VectorType", "f1");

        assertThatThrownBy(
                        () ->
                                validateTableSchema(
                                        vectorTypeSchema(singletonList("f1"), emptyList())))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessage("The type %s in partition field %s is unsupported", "VectorType", "f1");
    }

    @Test
    void testRowTrackingWithPkTable() {
        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.ROW_TRACKING_ENABLED.key(), "true");
        options.put(BUCKET.key(), String.valueOf(-2));

        List<DataField> fields =
                Arrays.asList(
                        new DataField(0, "f0", DataTypes.INT()),
                        new DataField(1, "f1", DataTypes.INT()),
                        new DataField(2, "f2", DataTypes.STRING()));
        List<String> primaryKeys = singletonList("f1");

        assertThatThrownBy(
                        () ->
                                validateTableSchema(
                                        new TableSchema(
                                                1,
                                                fields,
                                                10,
                                                emptyList(),
                                                primaryKeys,
                                                options,
                                                "")))
                .hasMessageContaining("primary-key");
    }

    @Test
    void testNestedFieldDataEvolutionRequiresDataEvolution() {
        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.ROW_TRACKING_ENABLED.key(), "true");
        options.put(CoreOptions.DATA_EVOLUTION_NESTED_FIELD_ENABLED.key(), "true");
        options.put(BUCKET.key(), String.valueOf(-1));

        List<DataField> fields =
                Arrays.asList(
                        new DataField(0, "f0", DataTypes.INT()),
                        new DataField(
                                1,
                                "nest",
                                DataTypes.ROW(
                                        DataTypes.FIELD(2, "a", DataTypes.INT()),
                                        DataTypes.FIELD(3, "b", DataTypes.STRING()))));
        TableSchema schema = new TableSchema(1, fields, 10, emptyList(), emptyList(), options, "");

        assertThatThrownBy(() -> validateTableSchema(schema))
                .hasMessageContaining(CoreOptions.DATA_EVOLUTION_NESTED_FIELD_ENABLED.key())
                .hasMessageContaining(CoreOptions.DATA_EVOLUTION_ENABLED.key());

        options.put(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true");
        assertThatCode(() -> validateTableSchema(schema)).doesNotThrowAnyException();
    }

    @Test
    public void testFileIndexColumns() {
        List<String> keys =
                Arrays.asList(
                        "file-index.bloom-filter.columns",
                        "file-index.bitmap.columns",
                        "file-index.bsi.columns",
                        "file-index.range-bitmap.columns");

        for (String key : keys) {
            // valid: all referenced columns exist and types are supported
            Map<String, String> okOptions = new HashMap<>();
            okOptions.put(key, "f0");
            assertThatCode(() -> validateTableSchemaExec(okOptions))
                    .as("valid key=%s", key)
                    .doesNotThrowAnyException();

            // invalid: references a non-existent column
            Map<String, String> badOptions = new HashMap<>();
            badOptions.put(key, "f0,not_exist");
            assertThatThrownBy(() -> validateTableSchemaExec(badOptions))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining(
                            "Column 'not_exist' specified in 'file-index.<index-type>.columns' does not exist in table schema.");
        }
    }

    @Test
    public void testFileIndexColumnOptionWithoutColumnsDeclaration() {
        Map<String, String> options = new HashMap<>();
        options.put("file-index.bloom-filter.vin.items", "2000");
        options.put("file-index.bloom-filter.vin.fpp", "0.0001");

        assertThatThrownBy(() -> validateTableSchemaExec(options))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Wrong file index option 'file-index.bloom-filter.vin.")
                .hasMessageContaining(
                        "column 'vin' is not declared in 'file-index.bloom-filter.columns'")
                .hasMessageContaining("Please add 'file-index.bloom-filter.columns' = 'vin'")
                .hasMessageContaining(
                        "For map nested index, declare it like '<map-column>[<map-key>]'");
    }

    @Test
    public void testFileIndexNestedColumn() {
        List<String> keys =
                Arrays.asList(
                        "file-index.bloom-filter.columns",
                        "file-index.bitmap.columns",
                        "file-index.bsi.columns",
                        "file-index.range-bitmap.columns");

        for (String key : keys) {
            // valid: nested syntax on a map column with string key
            Map<String, String> okOptions = new HashMap<>();
            okOptions.put(key, "m[k]");
            assertThatCode(() -> validateTableSchemaWithMapField(okOptions))
                    .doesNotThrowAnyException();

            // invalid: nested syntax on a non-map column
            Map<String, String> nonMapOptions = new HashMap<>();
            nonMapOptions.put(key, "f3[k]");
            assertThatThrownBy(() -> validateTableSchemaWithMapField(nonMapOptions))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining(
                            "Column 'f3' is configured as nested column in 'file-index.<index-type>.columns' but is not a map type.");

            // invalid: nested syntax on a map column with non-string key
            Map<String, String> nonStringKeyOptions = new HashMap<>();
            nonStringKeyOptions.put(key, "mi[k]");
            assertThatThrownBy(() -> validateTableSchemaWithMapField(nonStringKeyOptions))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining(
                            "Column 'mi' is configured as nested column in 'file-index.<index-type>.columns', but its map key type is INT. Only CHAR/VARCHAR/STRING is supported.");
        }
    }

    private void validateTableSchemaWithMapField(Map<String, String> options) {
        List<DataField> fields =
                Arrays.asList(
                        new DataField(0, "f0", DataTypes.INT()),
                        new DataField(1, "f1", DataTypes.INT()),
                        new DataField(2, "f2", DataTypes.INT()),
                        new DataField(3, "f3", DataTypes.STRING()),
                        new DataField(4, "m", DataTypes.MAP(DataTypes.STRING(), DataTypes.INT())),
                        new DataField(5, "mi", DataTypes.MAP(DataTypes.INT(), DataTypes.INT())));
        options.put(BUCKET.key(), String.valueOf(-1));
        validateTableSchema(
                new TableSchema(1, fields, 10, emptyList(), singletonList("f1"), options, ""));
    }

    @Test
    public void testFileIndexUnsupportedDataType() {
        List<DataField> fields =
                Arrays.asList(
                        new DataField(0, "f0", DataTypes.INT()),
                        new DataField(1, "f1", DataTypes.INT()),
                        new DataField(2, "arr", DataTypes.ARRAY(DataTypes.STRING())),
                        new DataField(3, "f3", DataTypes.STRING()));

        // bloom-filter on ARRAY should fail
        Map<String, String> bloomOptions = new HashMap<>();
        bloomOptions.put("file-index.bloom-filter.columns", "arr");
        bloomOptions.put(BUCKET.key(), String.valueOf(-1));
        assertThatThrownBy(
                        () ->
                                validateTableSchema(
                                        new TableSchema(
                                                1,
                                                fields,
                                                10,
                                                emptyList(),
                                                singletonList("f1"),
                                                bloomOptions,
                                                "")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("not supported by 'bloom-filter' index");

        // bitmap on ARRAY should fail
        Map<String, String> bitmapOptions = new HashMap<>();
        bitmapOptions.put("file-index.bitmap.columns", "arr");
        bitmapOptions.put(BUCKET.key(), String.valueOf(-1));
        assertThatThrownBy(
                        () ->
                                validateTableSchema(
                                        new TableSchema(
                                                1,
                                                fields,
                                                10,
                                                emptyList(),
                                                singletonList("f1"),
                                                bitmapOptions,
                                                "")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("not supported by 'bitmap' index");

        // bsi on STRING should fail
        Map<String, String> bsiOptions = new HashMap<>();
        bsiOptions.put("file-index.bsi.columns", "f3");
        bsiOptions.put(BUCKET.key(), String.valueOf(-1));
        assertThatThrownBy(
                        () ->
                                validateTableSchema(
                                        new TableSchema(
                                                1,
                                                fields,
                                                10,
                                                emptyList(),
                                                singletonList("f1"),
                                                bsiOptions,
                                                "")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("not supported by 'bsi' index");

        // bloom-filter on INT should pass
        Map<String, String> okOptions = new HashMap<>();
        okOptions.put("file-index.bloom-filter.columns", "f0");
        okOptions.put(BUCKET.key(), String.valueOf(-1));
        assertThatCode(
                        () ->
                                validateTableSchema(
                                        new TableSchema(
                                                1,
                                                fields,
                                                10,
                                                emptyList(),
                                                singletonList("f1"),
                                                okOptions,
                                                "")))
                .doesNotThrowAnyException();
    }

    @Test
    public void testSnapshotSequenceOrderingHappyPath() {
        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.SEQUENCE_SNAPSHOT_ORDERING.key(), "true");
        options.put(CoreOptions.WRITE_ONLY.key(), "true");
        assertThatNoException().isThrownBy(() -> validateTableSchemaExec(options));
    }

    @Test
    public void testSnapshotSequenceOrderingRejectsNonWriteOnly() {
        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.SEQUENCE_SNAPSHOT_ORDERING.key(), "true");
        assertThatThrownBy(() -> validateTableSchemaExec(options))
                .hasMessageContaining(CoreOptions.WRITE_ONLY.key());
    }

    @Test
    public void testSnapshotSequenceOrderingRejectsSequenceField() {
        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.SEQUENCE_SNAPSHOT_ORDERING.key(), "true");
        options.put(CoreOptions.WRITE_ONLY.key(), "true");
        options.put(CoreOptions.SEQUENCE_FIELD.key(), "f2");
        assertThatThrownBy(() -> validateTableSchemaExec(options))
                .hasMessageContaining("sequence.field");
    }

    @Test
    public void testSnapshotSequenceOrderingRejectsNonPkTable() {
        List<DataField> fields =
                Arrays.asList(
                        new DataField(0, "f0", DataTypes.INT()),
                        new DataField(1, "f1", DataTypes.INT()));
        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.SEQUENCE_SNAPSHOT_ORDERING.key(), "true");
        options.put(BUCKET.key(), String.valueOf(-1));
        assertThatThrownBy(
                        () ->
                                validateTableSchema(
                                        new TableSchema(
                                                1,
                                                fields,
                                                10,
                                                emptyList(),
                                                emptyList(),
                                                options,
                                                "")))
                .hasMessageContaining("primary-key");
    }

    @Test
    public void testFileFormatPerLevelRejectsIncompatibleSchema() {
        List<DataField> fields =
                Arrays.asList(
                        new DataField(0, "k", DataTypes.INT()),
                        new DataField(1, "v", DataTypes.TIMESTAMP(9)));
        Map<String, String> options = new HashMap<>();
        options.put(BUCKET.key(), String.valueOf(-1));
        options.put(CoreOptions.FILE_FORMAT_PER_LEVEL.key(), "0:avro");

        assertThatThrownBy(
                        () ->
                                validateTableSchema(
                                        new TableSchema(
                                                1,
                                                fields,
                                                10,
                                                emptyList(),
                                                singletonList("k"),
                                                options,
                                                "")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("file.format.per.level")
                .hasMessageContaining("0:avro")
                .hasMessageContaining("TIMESTAMP");
    }

    @Test
    public void testFileFormatPerLevelAcceptsCompatibleSchema() {
        List<DataField> fields =
                Arrays.asList(
                        new DataField(0, "k", DataTypes.INT()),
                        new DataField(1, "v", DataTypes.TIMESTAMP(9)));
        Map<String, String> options = new HashMap<>();
        options.put(BUCKET.key(), String.valueOf(-1));
        options.put(CoreOptions.FILE_FORMAT_PER_LEVEL.key(), "0:parquet");

        validateTableSchema(
                new TableSchema(1, fields, 10, emptyList(), singletonList("k"), options, ""));
    }

    @Test
    public void testGeospatialTypeValidation() {
        List<DataField> fields =
                Arrays.asList(
                        new DataField(0, "id", DataTypes.INT()),
                        new DataField(1, "geom", DataTypes.GEOMETRY()),
                        new DataField(2, "geog", DataTypes.GEOGRAPHY()));

        assertThatNoException()
                .isThrownBy(
                        () ->
                                validateTableSchema(
                                        geospatialSchema(
                                                fields,
                                                emptyList(),
                                                emptyList(),
                                                new HashMap<>())));

        for (String format : Arrays.asList("parquet", "row")) {
            Map<String, String> options = new HashMap<>();
            options.put(CoreOptions.FILE_FORMAT.key(), format);
            options.put(CoreOptions.FILE_FORMAT_PER_LEVEL.key(), "0:orc,1:avro");
            options.put(CoreOptions.CHANGELOG_FILE_FORMAT.key(), "orc");
            assertThatNoException()
                    .isThrownBy(
                            () ->
                                    validateTableSchema(
                                            geospatialSchema(
                                                    fields, emptyList(), emptyList(), options)));
        }

        Map<String, String> icebergV2Options = new HashMap<>();
        icebergV2Options.put(IcebergOptions.METADATA_ICEBERG_STORAGE.key(), "table-location");
        assertThatThrownBy(
                        () ->
                                validateTableSchema(
                                        geospatialSchema(
                                                fields,
                                                emptyList(),
                                                emptyList(),
                                                icebergV2Options)))
                .hasMessageContaining("require 'metadata.iceberg.format-version'='3'");

        icebergV2Options.put(IcebergOptions.FORMAT_VERSION.key(), "3");
        assertThatNoException()
                .isThrownBy(
                        () ->
                                validateTableSchema(
                                        geospatialSchema(
                                                fields,
                                                emptyList(),
                                                emptyList(),
                                                icebergV2Options)));

        Map<String, String> icebergRestOptions = new HashMap<>();
        icebergRestOptions.put(IcebergOptions.METADATA_ICEBERG_STORAGE.key(), "rest-catalog");
        icebergRestOptions.put(IcebergOptions.FORMAT_VERSION.key(), "3");
        assertThatThrownBy(
                        () ->
                                validateTableSchema(
                                        geospatialSchema(
                                                fields,
                                                emptyList(),
                                                emptyList(),
                                                icebergRestOptions)))
                .hasMessageContaining("do not support 'metadata.iceberg.storage'='rest-catalog'")
                .hasMessageContaining("REST client");

        List<DataField> customCrsFields =
                Arrays.asList(
                        new DataField(0, "id", DataTypes.INT()),
                        new DataField(
                                1,
                                "geographies",
                                DataTypes.ARRAY(DataTypes.GEOGRAPHY("custom, definition"))));
        assertThatThrownBy(
                        () ->
                                validateTableSchema(
                                        geospatialSchema(
                                                customCrsFields,
                                                emptyList(),
                                                emptyList(),
                                                icebergV2Options)))
                .hasMessageContaining("Geography CRS")
                .hasMessageContaining("custom, definition")
                .hasMessageContaining("Iceberg metadata");
    }

    @Test
    public void testGeospatialTypeRejectsKeyAndOrderingSemantics() {
        List<DataField> fields =
                Arrays.asList(
                        new DataField(0, "id", DataTypes.INT()),
                        new DataField(1, "geom", DataTypes.GEOMETRY()),
                        new DataField(2, "geog", DataTypes.GEOGRAPHY()));

        assertThatThrownBy(
                        () ->
                                validateTableSchema(
                                        geospatialSchema(
                                                fields,
                                                singletonList("geom"),
                                                emptyList(),
                                                new HashMap<>())))
                .hasMessage("The type GeometryType in partition field geom is unsupported");

        assertThatThrownBy(
                        () ->
                                validateTableSchema(
                                        geospatialSchema(
                                                fields,
                                                emptyList(),
                                                singletonList("geog"),
                                                new HashMap<>())))
                .hasMessage("The type GeographyType in primary key field geog is unsupported");

        Map<String, String> bucketOptions = new HashMap<>();
        bucketOptions.put(CoreOptions.BUCKET_KEY.key(), "geom");
        bucketOptions.put(BUCKET.key(), "1");
        assertThatThrownBy(
                        () ->
                                validateTableSchema(
                                        geospatialSchema(
                                                fields, emptyList(), emptyList(), bucketOptions)))
                .hasMessage("Geometry and geography columns cannot be bucket keys: [geom].");

        Map<String, String> sequenceOptions = new HashMap<>();
        sequenceOptions.put(CoreOptions.SEQUENCE_FIELD.key(), "geog");
        assertThatThrownBy(
                        () ->
                                validateTableSchema(
                                        geospatialSchema(
                                                fields,
                                                emptyList(),
                                                singletonList("id"),
                                                sequenceOptions)))
                .hasMessage("Geometry and geography columns cannot be sequence fields: [geog].");

        Map<String, String> clusteringOptions = new HashMap<>();
        clusteringOptions.put(CoreOptions.CLUSTERING_COLUMNS.key(), "geom");
        assertThatThrownBy(
                        () ->
                                validateTableSchema(
                                        geospatialSchema(
                                                fields,
                                                emptyList(),
                                                emptyList(),
                                                clusteringOptions)))
                .hasMessage("Geometry and geography columns cannot be clustering columns: [geom].");

        List<DataField> nestedFields =
                Arrays.asList(
                        new DataField(0, "id", DataTypes.INT()),
                        new DataField(
                                1,
                                "nested",
                                DataTypes.ROW(DataTypes.FIELD(2, "geog", DataTypes.GEOGRAPHY()))));
        Map<String, String> nestedClusteringOptions = new HashMap<>();
        nestedClusteringOptions.put(CoreOptions.CLUSTERING_COLUMNS.key(), "nested");
        assertThatThrownBy(
                        () ->
                                validateTableSchema(
                                        geospatialSchema(
                                                nestedFields,
                                                emptyList(),
                                                emptyList(),
                                                nestedClusteringOptions)))
                .hasMessage(
                        "Geometry and geography columns cannot be clustering columns: [nested].");
    }

    @ParameterizedTest
    @ValueSource(strings = {"parquet", "row"})
    public void testVariantTypeValidation(String format) {
        List<DataField> fields =
                Arrays.asList(
                        new DataField(0, "id", DataTypes.INT()),
                        new DataField(1, "v", DataTypes.VARIANT()),
                        new DataField(
                                2,
                                "nested",
                                DataTypes.ROW(DataTypes.FIELD(3, "inner", DataTypes.VARIANT()))));
        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.FILE_FORMAT.key(), format);
        options.put(CoreOptions.FILE_FORMAT_PER_LEVEL.key(), "0:orc,1:avro");
        options.put(CoreOptions.CHANGELOG_PRODUCER.key(), "input");
        options.put(CoreOptions.CHANGELOG_FILE_FORMAT.key(), "avro");
        assertThatNoException()
                .isThrownBy(
                        () ->
                                validateTableSchema(
                                        geospatialSchema(
                                                fields,
                                                emptyList(),
                                                singletonList("id"),
                                                options)));
    }

    private TableSchema geospatialSchema(
            List<DataField> fields,
            List<String> partitionKeys,
            List<String> primaryKeys,
            Map<String, String> options) {
        options.putIfAbsent(BUCKET.key(), "-1");
        return new TableSchema(
                1, fields, 10, partitionKeys, primaryKeys, options, "geospatial test");
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 4, -2})
    void testManifestSortForNonPartitionBucketedTable(int bucket) {
        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.MANIFEST_SORT_ENABLED.key(), "true");
        options.put(BUCKET.key(), String.valueOf(bucket));
        TableSchema schema =
                new TableSchema(
                        1,
                        singletonList(new DataField(0, "f0", DataTypes.INT())),
                        10,
                        emptyList(),
                        singletonList("f0"),
                        options,
                        "");
        assertThatNoException().isThrownBy(() -> validateTableSchema(schema));

        options.put(CoreOptions.MANIFEST_SORT_PARTITION_FIELD.key(), "f0");
        assertThatThrownBy(() -> validateTableSchema(schema.copy(options)))
                .hasMessageContaining(
                        "'manifest-sort.partition-field' = 'f0' is not a partition field");
    }

    @Test
    void testManifestSortValidation() {
        List<DataField> fields =
                Arrays.asList(
                        new DataField(0, "f0", DataTypes.INT()),
                        new DataField(1, "f1", DataTypes.INT()));

        // Test 1: non-partition tables without bucket or RowID sorting should fail
        Map<String, String> options1 = new HashMap<>();
        options1.put(CoreOptions.MANIFEST_SORT_ENABLED.key(), "true");
        options1.put(BUCKET.key(), String.valueOf(-1));
        assertThatThrownBy(
                        () ->
                                validateTableSchema(
                                        new TableSchema(
                                                1,
                                                fields,
                                                10,
                                                emptyList(),
                                                emptyList(),
                                                options1,
                                                "")))
                .hasMessageContaining(
                        "Cannot enable 'manifest-sort.enabled' for non-partition table without fixed or postponed buckets or data evolution.");

        // Test 2: manifest-sort-partition-field not in partition keys should fail
        Map<String, String> options2 = new HashMap<>();
        options2.put(CoreOptions.MANIFEST_SORT_ENABLED.key(), "true");
        options2.put(CoreOptions.MANIFEST_SORT_PARTITION_FIELD.key(), "f1");
        options2.put(BUCKET.key(), String.valueOf(-1));
        assertThatThrownBy(
                        () ->
                                validateTableSchema(
                                        new TableSchema(
                                                1,
                                                fields,
                                                10,
                                                singletonList("f0"),
                                                emptyList(),
                                                options2,
                                                "")))
                .hasMessageContaining("is not a partition field");

        // Test 3: valid manifest-sort config should pass
        Map<String, String> options3 = new HashMap<>();
        options3.put(CoreOptions.MANIFEST_SORT_ENABLED.key(), "true");
        options3.put(CoreOptions.MANIFEST_SORT_PARTITION_FIELD.key(), "f0");
        options3.put(BUCKET.key(), String.valueOf(-1));
        assertThatNoException()
                .isThrownBy(
                        () ->
                                validateTableSchema(
                                        new TableSchema(
                                                1,
                                                fields,
                                                10,
                                                singletonList("f0"),
                                                emptyList(),
                                                options3,
                                                "")));

        // Test 4: data evolution tables can sort manifests by RowID without partition keys
        Map<String, String> options4 = new HashMap<>();
        options4.put(CoreOptions.MANIFEST_SORT_ENABLED.key(), "true");
        options4.put(CoreOptions.ROW_TRACKING_ENABLED.key(), "true");
        options4.put(DATA_EVOLUTION_ENABLED.key(), "true");
        options4.put(BUCKET.key(), String.valueOf(-1));
        assertThatNoException()
                .isThrownBy(
                        () ->
                                validateTableSchema(
                                        new TableSchema(
                                                1,
                                                fields,
                                                10,
                                                emptyList(),
                                                emptyList(),
                                                options4,
                                                "")));

        // Test 5: data evolution tables should still validate configured partition field
        Map<String, String> options5 = new HashMap<>();
        options5.put(CoreOptions.MANIFEST_SORT_ENABLED.key(), "true");
        options5.put(CoreOptions.MANIFEST_SORT_PARTITION_FIELD.key(), "f1");
        options5.put(CoreOptions.ROW_TRACKING_ENABLED.key(), "true");
        options5.put(DATA_EVOLUTION_ENABLED.key(), "true");
        options5.put(BUCKET.key(), String.valueOf(-1));
        assertThatThrownBy(
                        () ->
                                validateTableSchema(
                                        new TableSchema(
                                                1,
                                                fields,
                                                10,
                                                singletonList("f0"),
                                                emptyList(),
                                                options5,
                                                "")))
                .hasMessageContaining("is not a partition field");

        // Test 6: data evolution non-partition tables cannot configure a partition field
        Map<String, String> options6 = new HashMap<>();
        options6.put(CoreOptions.MANIFEST_SORT_ENABLED.key(), "true");
        options6.put(CoreOptions.MANIFEST_SORT_PARTITION_FIELD.key(), "f0");
        options6.put(CoreOptions.ROW_TRACKING_ENABLED.key(), "true");
        options6.put(DATA_EVOLUTION_ENABLED.key(), "true");
        options6.put(BUCKET.key(), String.valueOf(-1));
        assertThatThrownBy(
                        () ->
                                validateTableSchema(
                                        new TableSchema(
                                                1,
                                                fields,
                                                10,
                                                emptyList(),
                                                emptyList(),
                                                options6,
                                                "")))
                .hasMessageContaining("is not a partition field");
    }

    @Test
    public void testMergeOnReadCoexistsWithVisibilityCallback() {
        Map<String, String> options = new HashMap<>();
        options.put("deletion-vectors.enabled", "true");
        options.put("deletion-vectors.merge-on-read", "true");
        options.put("visibility-callback.enabled", "true");
        assertThatCode(() -> validateTableSchemaExec(options)).doesNotThrowAnyException();
    }

    @Test
    public void testMergeOnReadCoexistsWithVisibilityCallbackAndPostponeBucket() {
        List<DataField> fields =
                Arrays.asList(
                        new DataField(0, "f0", DataTypes.INT()),
                        new DataField(1, "f1", DataTypes.INT()),
                        new DataField(2, "f2", DataTypes.INT()),
                        new DataField(3, "f3", DataTypes.STRING()));
        Map<String, String> options = new HashMap<>();
        options.put("deletion-vectors.enabled", "true");
        options.put("deletion-vectors.merge-on-read", "true");
        options.put("visibility-callback.enabled", "true");
        options.put(BUCKET.key(), String.valueOf(-2));
        assertThatCode(
                        () ->
                                validateTableSchema(
                                        new TableSchema(
                                                1,
                                                fields,
                                                10,
                                                singletonList("f0"),
                                                singletonList("f1"),
                                                options,
                                                "")))
                .doesNotThrowAnyException();
    }

    @Test
    public void testBucketAppendBackwardCompatibility() {
        List<DataField> fields =
                Arrays.asList(
                        new DataField(0, "f0", DataTypes.INT()),
                        new DataField(1, "f1", DataTypes.STRING()));

        Map<String, String> legacyOptions = new HashMap<>();
        legacyOptions.put(BUCKET.key(), "1");

        TableSchema legacySchema =
                new TableSchema(
                        PAIMON_07_VERSION,
                        0L,
                        fields,
                        1,
                        emptyList(),
                        emptyList(),
                        legacyOptions,
                        "",
                        0L);

        assertThatCode(() -> validateTableSchema(legacySchema)).doesNotThrowAnyException();

        Map<String, String> currentOptions = new HashMap<>();
        currentOptions.put(BUCKET.key(), "1");

        TableSchema currentSchema =
                new TableSchema(
                        CURRENT_VERSION,
                        0L,
                        fields,
                        1,
                        emptyList(),
                        emptyList(),
                        currentOptions,
                        "",
                        0L);

        assertThatThrownBy(() -> validateTableSchema(currentSchema))
                .isInstanceOf(RuntimeException.class)
                .hasMessageContaining("bucket-key");

        Map<String, String> legacyMultiBucketOptions = new HashMap<>();
        legacyMultiBucketOptions.put(BUCKET.key(), "2");

        TableSchema legacyMultiBucketSchema =
                new TableSchema(
                        PAIMON_07_VERSION,
                        0L,
                        fields,
                        1,
                        emptyList(),
                        emptyList(),
                        legacyMultiBucketOptions,
                        "",
                        0L);

        assertThatThrownBy(() -> validateTableSchema(legacyMultiBucketSchema))
                .isInstanceOf(RuntimeException.class)
                .hasMessageContaining("bucket-key");
    }

    @Test
    public void testBucketKeyWithDynamicBucket() {
        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.BUCKET_KEY.key(), "f1");

        assertThatThrownBy(() -> validateTableSchemaExec(options))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(
                        "Cannot define 'bucket-key' with bucket = -1, please remove the 'bucket-key' setting or specify a bucket number.");
    }

    @Test
    public void testMergeOnReadIgnoredWhenDvDisabled() {
        Map<String, String> options = new HashMap<>();
        options.put("deletion-vectors.merge-on-read", "true");
        assertThatCode(() -> validateTableSchemaExec(options)).doesNotThrowAnyException();
    }

    @Test
    public void testFullCompactionDeltaCommitsWithLookupChangelogProducer() {
        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.CHANGELOG_PRODUCER.key(), "lookup");
        options.put(CoreOptions.FULL_COMPACTION_DELTA_COMMITS.key(), "1");
        assertThatThrownBy(() -> validateTableSchemaExec(options))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining(CoreOptions.FULL_COMPACTION_DELTA_COMMITS.key())
                .hasMessageContaining("lookup")
                .hasMessageContaining("full-compaction");

        options.put(CoreOptions.CHANGELOG_PRODUCER.key(), "full-compaction");
        assertThatCode(() -> validateTableSchemaExec(options)).doesNotThrowAnyException();

        options.clear();
        options.put(CoreOptions.CHANGELOG_PRODUCER.key(), "lookup");
        assertThatCode(() -> validateTableSchemaExec(options)).doesNotThrowAnyException();

        options.clear();
        options.put(CoreOptions.FULL_COMPACTION_DELTA_COMMITS.key(), "1");
        assertThatCode(() -> validateTableSchemaExec(options)).doesNotThrowAnyException();
        options.put(CoreOptions.CHANGELOG_PRODUCER.key(), "input");
        assertThatCode(() -> validateTableSchemaExec(options)).doesNotThrowAnyException();
    }

    private Map<String, String> mapSharedShreddingOptions() {
        Map<String, String> options = new HashMap<>();
        options.put(BUCKET.key(), "-1");
        options.put(CoreOptions.FILE_FORMAT.key(), "parquet");
        options.put("fields.metrics.map.storage-layout", "shared-shredding");
        return options;
    }

    private TableSchema mapSharedShreddingSchema(
            Map<String, String> options, List<String> primaryKeys) {
        return new TableSchema(
                1, mapValueFields(DataTypes.INT()), 10, emptyList(), primaryKeys, options, "");
    }

    private void assertMapSharedShreddingValidationFailed(
            List<DataField> fields, Map<String, String> options, String message) {
        assertThatThrownBy(
                        () ->
                                validateTableSchema(
                                        new TableSchema(
                                                1,
                                                fields,
                                                10,
                                                emptyList(),
                                                emptyList(),
                                                options,
                                                "")))
                .hasMessageContaining(message);
    }

    private List<DataField> mapValueFields(DataType valueType) {
        return Arrays.asList(
                new DataField(0, "id", DataTypes.INT()),
                new DataField(
                        1, "metrics", DataTypes.MAP(DataTypes.STRING().notNull(), valueType)));
    }

    private List<DataField> nestedMapValueFields(DataType valueType) {
        return Arrays.asList(
                new DataField(0, "id", DataTypes.INT()),
                new DataField(
                        1,
                        "metrics",
                        DataTypes.MAP(
                                DataTypes.STRING().notNull(),
                                DataTypes.ROW(DataTypes.FIELD(0, "payload", valueType)))));
    }

    private List<DataField> topLevelPayloadFields(DataType payloadType) {
        return Arrays.asList(
                new DataField(0, "id", DataTypes.INT()),
                new DataField(
                        1, "metrics", DataTypes.MAP(DataTypes.STRING().notNull(), DataTypes.INT())),
                new DataField(2, "payload", payloadType));
    }

    private TableSchema vectorTypeSchema(List<String> partitionKeys, List<String> primaryKeys) {
        List<DataField> fields =
                Arrays.asList(
                        new DataField(0, "f0", DataTypes.INT()),
                        new DataField(1, "f1", DataTypes.VECTOR(3, DataTypes.FLOAT())));
        Map<String, String> options = new HashMap<>();
        options.put(BUCKET.key(), String.valueOf(-1));
        return new TableSchema(1, fields, 10, partitionKeys, primaryKeys, options, "");
    }
}
