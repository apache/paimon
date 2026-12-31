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

package org.apache.paimon.utils;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.KeyValue;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.shredding.MapSelectedKeysMetadataUtils;
import org.apache.paimon.format.FileFormat;
import org.apache.paimon.format.FileFormatDiscover;
import org.apache.paimon.format.FileFormatFactory.FormatContext;
import org.apache.paimon.format.FormatReaderFactory;
import org.apache.paimon.format.FormatWriterFactory;
import org.apache.paimon.format.parquet.ParquetFileFormat;
import org.apache.paimon.options.Options;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.schema.IndexCastMapping;
import org.apache.paimon.schema.SchemaEvolutionUtil;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.SpecialFields;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;

import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;

import javax.annotation.Nullable;

import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

/** Test for {@link FormatReaderMapping.Builder}. */
public class FormatReaderMappingTest {

    @Test
    public void testTrimKeyFields() {
        List<DataField> keyFields = new ArrayList<>();
        List<DataField> allFields = new ArrayList<>();
        List<DataField> testFields = new ArrayList<>();

        for (int i = 0; i < 10; i++) {
            keyFields.add(
                    new DataField(
                            SpecialFields.KEY_FIELD_ID_START + i,
                            SpecialFields.KEY_FIELD_PREFIX + i,
                            DataTypes.STRING()));
        }

        allFields.addAll(keyFields);
        for (int i = 0; i < 20; i++) {
            allFields.add(new DataField(i, String.valueOf(i), DataTypes.STRING()));
        }

        testFields.add(
                new DataField(
                        SpecialFields.KEY_FIELD_ID_START + 1,
                        SpecialFields.KEY_FIELD_PREFIX + 1,
                        DataTypes.STRING()));
        testFields.add(
                new DataField(
                        SpecialFields.KEY_FIELD_ID_START + 3,
                        SpecialFields.KEY_FIELD_PREFIX + 3,
                        DataTypes.STRING()));
        testFields.add(
                new DataField(
                        SpecialFields.KEY_FIELD_ID_START + 5,
                        SpecialFields.KEY_FIELD_PREFIX + 5,
                        DataTypes.STRING()));
        testFields.add(
                new DataField(
                        SpecialFields.KEY_FIELD_ID_START + 7,
                        SpecialFields.KEY_FIELD_PREFIX + 7,
                        DataTypes.STRING()));
        testFields.add(new DataField(3, String.valueOf(3), DataTypes.STRING()));
        testFields.add(new DataField(4, String.valueOf(4), DataTypes.STRING()));
        testFields.add(new DataField(5, String.valueOf(5), DataTypes.STRING()));
        testFields.add(new DataField(1, String.valueOf(1), DataTypes.STRING()));
        testFields.add(new DataField(6, String.valueOf(6), DataTypes.STRING()));

        Pair<int[], RowType> res = FormatReaderMapping.Builder.trimKeyFields(testFields, allFields);

        Assertions.assertThat(res.getKey()).containsExactly(0, 1, 2, 3, 1, 4, 2, 0, 5);

        List<DataField> fields = res.getRight().getFields();
        Assertions.assertThat(fields.size()).isEqualTo(6);
        Assertions.assertThat(fields.get(0).id()).isEqualTo(1);
        Assertions.assertThat(fields.get(1).id()).isEqualTo(3);
        Assertions.assertThat(fields.get(2).id()).isEqualTo(5);
        Assertions.assertThat(fields.get(3).id()).isEqualTo(7);
        Assertions.assertThat(fields.get(4).id()).isEqualTo(4);
        Assertions.assertThat(fields.get(5).id()).isEqualTo(6);
    }

    @Test
    public void testTrimKeyWithIndexMapping() {
        List<DataField> readTableFields = new ArrayList<>();
        List<DataField> readDataFields = new ArrayList<>();

        readTableFields.add(
                new DataField(
                        SpecialFields.KEY_FIELD_ID_START + 1,
                        SpecialFields.KEY_FIELD_PREFIX + "a",
                        DataTypes.STRING()));
        readTableFields.add(new DataField(0, "0", DataTypes.STRING()));
        readTableFields.add(new DataField(1, "a", DataTypes.STRING()));
        readTableFields.add(new DataField(2, "2", DataTypes.STRING()));
        readTableFields.add(new DataField(3, "3", DataTypes.STRING()));

        readDataFields.add(
                new DataField(
                        SpecialFields.KEY_FIELD_ID_START + 1,
                        SpecialFields.KEY_FIELD_PREFIX + "a",
                        DataTypes.STRING()));
        readDataFields.add(new DataField(0, "0", DataTypes.STRING()));
        readDataFields.add(new DataField(1, "a", DataTypes.STRING()));
        readDataFields.add(new DataField(3, "3", DataTypes.STRING()));

        // build index cast mapping
        IndexCastMapping indexCastMapping =
                SchemaEvolutionUtil.createIndexCastMapping(readTableFields, readDataFields);

        // map from key fields reading to value fields reading
        Pair<int[], RowType> trimmedKeyPair =
                FormatReaderMapping.Builder.trimKeyFields(readDataFields, readDataFields);

        FormatReaderMapping formatReaderMapping =
                new FormatReaderMapping(
                        indexCastMapping.getIndexMapping(),
                        indexCastMapping.getCastMapping(),
                        trimmedKeyPair.getLeft(),
                        null,
                        null,
                        null,
                        null,
                        Collections.emptyMap(),
                        null,
                        null);

        Assertions.assertThat(formatReaderMapping.getIndexMapping())
                .containsExactly(0, 1, 0, -1, 2);
        List<DataField> trimmed = trimmedKeyPair.getRight().getFields();
        Assertions.assertThat(trimmed.get(0).id()).isEqualTo(1);
        Assertions.assertThat(trimmed.get(1).id()).isEqualTo(0);
        Assertions.assertThat(trimmed.get(2).id()).isEqualTo(3);
        Assertions.assertThat(trimmed.size()).isEqualTo(3);
    }

    @Test
    public void testMapSelectedKeysKeepsSelectedRowTypeForFormatReader() throws Exception {
        RowType dataValueType =
                DataTypes.ROW(
                        DataTypes.FIELD(10, "a", DataTypes.INT()),
                        DataTypes.FIELD(11, "b", DataTypes.INT()),
                        DataTypes.FIELD(12, "c", DataTypes.INT()));
        RowType selectedKeysType =
                DataTypes.ROW(
                        DataTypes.FIELD(0, "0", dataValueType),
                        DataTypes.FIELD(1, "1", dataValueType));

        DataField dataField =
                DataTypes.FIELD(2, "attrs", DataTypes.MAP(DataTypes.STRING(), dataValueType));
        DataField expectedField =
                MapSelectedKeysMetadataUtils.withSelectedKeys(
                        DataTypes.FIELD(2, "attrs", selectedKeysType),
                        selectedKeysType,
                        Arrays.asList("key1", "key2"));

        List<DataField> dataFields = Collections.singletonList(dataField);
        List<DataField> expectedFields = Collections.singletonList(expectedField);

        DataField readField = invokeDataFields(dataFields, expectedFields).get(0);

        Assertions.assertThat(readField.type()).isEqualTo(selectedKeysType);
        Assertions.assertThat(MapSelectedKeysMetadataUtils.isMapSelectedKeysField(readField))
                .isTrue();
    }

    @Test
    public void testMapSelectedKeysUsesDataValueTypeForSchemaEvolution() throws Exception {
        DataField dataField =
                DataTypes.FIELD(2, "attrs", DataTypes.MAP(DataTypes.STRING(), DataTypes.INT()));
        DataField expectedField = selectedKeysField(2, "attrs", DataTypes.BIGINT());

        DataField readField =
                invokeDataFields(
                                Collections.singletonList(dataField),
                                Collections.singletonList(expectedField))
                        .get(0);
        RowType readType = (RowType) readField.type();
        Assertions.assertThat(readType.getTypeAt(0)).isEqualTo(DataTypes.INT());
        Assertions.assertThat(MapSelectedKeysMetadataUtils.isMapSelectedKeysField(readField))
                .isTrue();

        IndexCastMapping mapping =
                SchemaEvolutionUtil.createIndexCastMapping(
                        Collections.singletonList(expectedField),
                        Collections.singletonList(readField));
        Assertions.assertThat(mapping.getCastMapping()).isNotNull();
        InternalRow selectedKeys =
                mapping.getCastMapping()[0].getFieldOrNull(GenericRow.of(GenericRow.of(10)));
        Assertions.assertThat(selectedKeys.getLong(0)).isEqualTo(10L);
    }

    @Test
    public void testMapSelectedKeysUsesDataFieldNameAfterRename() throws Exception {
        DataField dataField =
                DataTypes.FIELD(
                        2, "old_attrs", DataTypes.MAP(DataTypes.STRING(), DataTypes.BIGINT()));
        DataField expectedField = selectedKeysField(2, "new_attrs", DataTypes.BIGINT());

        DataField readField =
                invokeDataFields(
                                Collections.singletonList(dataField),
                                Collections.singletonList(expectedField))
                        .get(0);

        Assertions.assertThat(readField.name()).isEqualTo("old_attrs");
        Assertions.assertThat(readField.description()).isEqualTo(expectedField.description());
        Assertions.assertThat(MapSelectedKeysMetadataUtils.isMapSelectedKeysField(readField))
                .isTrue();
    }

    @Test
    public void testRejectMapSelectedKeysValuePartialProjection() {
        RowType tableValueType =
                DataTypes.ROW(
                        DataTypes.FIELD(10, "a", DataTypes.INT()),
                        DataTypes.FIELD(11, "b", DataTypes.INT()));
        RowType selectedValueType = DataTypes.ROW(DataTypes.FIELD(10, "a", DataTypes.INT()));
        DataField tableField =
                DataTypes.FIELD(2, "attrs", DataTypes.MAP(DataTypes.STRING(), tableValueType));
        DataField expectedField = selectedKeysField(2, "attrs", selectedValueType);

        Map<String, String> options = new HashMap<>();
        options.put("fields.attrs.map.storage-layout", "shared-shredding");

        Assertions.assertThatThrownBy(
                        () ->
                                invokeSelectedKeysFieldIds(
                                        tableSchema(Collections.singletonList(tableField), options),
                                        Collections.singletonList(expectedField)))
                .hasRootCauseMessage(
                        "Selected-key MAP pushdown does not support pruning MAP value fields: attrs.");
    }

    @Test
    public void testMapSelectedKeysOnlySupportsTopLevelSharedShreddingMap() throws Exception {
        DataField tableField =
                DataTypes.FIELD(2, "attrs", DataTypes.MAP(DataTypes.STRING(), DataTypes.BIGINT()));
        DataField expectedField = selectedKeysField(2, "attrs", DataTypes.BIGINT());

        Map<String, String> options = new HashMap<>();
        options.put("fields.attrs.map.storage-layout", "shared-shredding");
        Assertions.assertThat(
                        invokeSelectedKeysFieldIds(
                                tableSchema(Collections.singletonList(tableField), options),
                                Collections.singletonList(expectedField)))
                .containsExactly(2);

        Assertions.assertThatThrownBy(
                        () ->
                                invokeSelectedKeysFieldIds(
                                        tableSchema(
                                                Collections.singletonList(tableField),
                                                Collections.emptyMap()),
                                        Collections.singletonList(expectedField)))
                .hasRootCauseMessage(
                        "Selected-key MAP pushdown only supports top-level shared-shredding MAP field: attrs.");
    }

    @Test
    public void testNormalRowWithSelectedKeysMetadataComment() throws Exception {
        RowType rowType = DataTypes.ROW(DataTypes.FIELD(3, "value", DataTypes.BIGINT()));
        DataField rowField =
                DataTypes.FIELD(2, "payload", rowType)
                        .newDescription(MapSelectedKeysMetadataUtils.METADATA_KEY + "key1");
        TableSchema tableSchema =
                tableSchema(Collections.singletonList(rowField), Collections.emptyMap());

        Set<Integer> selectedKeysFieldIds =
                invokeSelectedKeysFieldIds(tableSchema, Collections.singletonList(rowField));

        Assertions.assertThat(selectedKeysFieldIds).isEmpty();
        Assertions.assertThat(
                        invokeDataFields(
                                Collections.singletonList(rowField),
                                Collections.singletonList(rowField),
                                selectedKeysFieldIds))
                .containsExactly(rowField);
    }

    @Test
    public void testAddedNestedLeafReadsSiblingAsNullabilityAnchor() throws Exception {
        DataField dataField =
                DataTypes.FIELD(
                        1, "payload", DataTypes.ROW(DataTypes.FIELD(2, "x", DataTypes.INT())));
        DataField expectedField =
                DataTypes.FIELD(
                        1, "payload", DataTypes.ROW(DataTypes.FIELD(3, "y", DataTypes.INT())));

        List<DataField> readFields =
                invokeNestedDataFields(
                        Collections.singletonList(dataField),
                        Collections.singletonList(expectedField),
                        Collections.emptySet());

        Assertions.assertThat(readFields).containsExactly(dataField);
        IndexCastMapping mapping =
                SchemaEvolutionUtil.createIndexCastMapping(
                        Collections.singletonList(expectedField), readFields);
        InternalRow evolved =
                mapping.getCastMapping()[0].getFieldOrNull(GenericRow.of(GenericRow.of(10)));
        Assertions.assertThat(evolved).isNotNull();
        Assertions.assertThat(evolved.isNullAt(0)).isTrue();
        Object nullParent =
                mapping.getCastMapping()[0].getFieldOrNull(GenericRow.of((Object) null));
        Assertions.assertThat(nullParent).isNull();
    }

    @Test
    public void testDeepAddedNestedLeafReadsSiblingAsNullabilityAnchor() throws Exception {
        DataField dataField =
                DataTypes.FIELD(
                        1,
                        "payload",
                        DataTypes.ROW(
                                DataTypes.FIELD(
                                        2,
                                        "sub",
                                        DataTypes.ROW(
                                                DataTypes.FIELD(3, "existing", DataTypes.INT())))));
        DataField expectedField =
                DataTypes.FIELD(
                        1,
                        "payload",
                        DataTypes.ROW(
                                DataTypes.FIELD(
                                        2,
                                        "sub",
                                        DataTypes.ROW(
                                                DataTypes.FIELD(4, "added", DataTypes.INT())))));

        List<DataField> readFields =
                invokeNestedDataFields(
                        Collections.singletonList(dataField),
                        Collections.singletonList(expectedField),
                        Collections.emptySet());

        Assertions.assertThat(readFields).containsExactly(dataField);
        IndexCastMapping mapping =
                SchemaEvolutionUtil.createIndexCastMapping(
                        Collections.singletonList(expectedField), readFields);
        InternalRow evolved =
                mapping.getCastMapping()[0].getFieldOrNull(
                        GenericRow.of(GenericRow.of(GenericRow.of(10))));
        Assertions.assertThat(evolved).isNotNull();
        InternalRow evolvedSub = evolved.getRow(0, 1);
        Assertions.assertThat(evolvedSub).isNotNull();
        Assertions.assertThat(evolvedSub.isNullAt(0)).isTrue();
        InternalRow nullSub =
                mapping.getCastMapping()[0].getFieldOrNull(
                        GenericRow.of(GenericRow.of((Object) null)));
        Assertions.assertThat(nullSub).isNotNull();
        Assertions.assertThat(nullSub.isNullAt(0)).isTrue();
    }

    @Test
    public void testAddedNestedLeafDoesNotReadSiblingWhenNestedFieldDisabled() throws Exception {
        DataField dataField =
                DataTypes.FIELD(
                        1, "payload", DataTypes.ROW(DataTypes.FIELD(2, "x", DataTypes.INT())));
        DataField expectedField =
                DataTypes.FIELD(
                        1, "payload", DataTypes.ROW(DataTypes.FIELD(3, "y", DataTypes.INT())));

        Assertions.assertThat(
                        invokeDataFields(
                                Collections.singletonList(dataField),
                                Collections.singletonList(expectedField),
                                Collections.emptySet()))
                .isEmpty();
    }

    @Test
    public void testRejectSelectedKeysDataFieldWithNonMapType() {
        DataField dataField = DataTypes.FIELD(2, "attrs", DataTypes.BIGINT());
        DataField expectedField = selectedKeysField(2, "attrs", DataTypes.BIGINT());

        Assertions.assertThatThrownBy(
                        () ->
                                invokeDataFields(
                                        Collections.singletonList(dataField),
                                        Collections.singletonList(expectedField)))
                .hasRootCauseMessage(
                        "Selected-key MAP field attrs should be MAP type in data schema.");
    }

    @Test
    public void testWideSchemaMappingWithEvolutionAndLazyDataSchema() {
        int numCols = 1024;
        List<DataField> dataValueFields = new ArrayList<>(numCols);
        for (int i = 0; i < numCols; i++) {
            if (i == 500) {
                dataValueFields.add(
                        DataTypes.FIELD(
                                i,
                                "struct_col",
                                DataTypes.ROW(
                                        DataTypes.FIELD(10000, "x", DataTypes.INT()),
                                        DataTypes.FIELD(10001, "y", DataTypes.STRING()))));
            } else {
                dataValueFields.add(DataTypes.FIELD(i, "c" + i, DataTypes.INT()));
            }
        }
        TableSchema dataSchema =
                new TableSchema(
                        0,
                        dataValueFields,
                        10001,
                        Collections.singletonList("c0"),
                        Arrays.asList("c0", "c1"),
                        Collections.emptyMap(),
                        "");

        // Table schema: rename c10 -> c10_renamed, widen c20 INT -> BIGINT, add missing c9999.
        List<DataField> tableValueFields = new ArrayList<>(numCols + 1);
        for (int i = 0; i < numCols; i++) {
            if (i == 10) {
                tableValueFields.add(DataTypes.FIELD(i, "c10_renamed", DataTypes.INT()));
            } else if (i == 20) {
                tableValueFields.add(DataTypes.FIELD(i, "c20", DataTypes.BIGINT()));
            } else if (i == 500) {
                tableValueFields.add(
                        DataTypes.FIELD(
                                i,
                                "struct_col",
                                DataTypes.ROW(
                                        DataTypes.FIELD(10000, "x", DataTypes.INT()),
                                        DataTypes.FIELD(10001, "y", DataTypes.STRING()))));
            } else {
                tableValueFields.add(DataTypes.FIELD(i, "c" + i, DataTypes.INT()));
            }
        }
        DataField addedField = DataTypes.FIELD(9999, "added_col", DataTypes.STRING());
        tableValueFields.add(addedField);
        TableSchema tableSchema =
                new TableSchema(
                        1,
                        tableValueFields,
                        10001,
                        Collections.singletonList("c0"),
                        Arrays.asList("c0", "c1"),
                        Collections.emptyMap(),
                        "");

        // Project PK key field _KEY_c1 + system fields + subset of value fields in non-monotonic
        // order (including renamed, widened, pruned struct, and missing added field).
        DataField keyC1 =
                new DataField(
                        SpecialFields.KEY_FIELD_ID_START + 1,
                        SpecialFields.KEY_FIELD_PREFIX + "c1",
                        DataTypes.INT());
        DataField prunedStruct =
                DataTypes.FIELD(
                        500,
                        "struct_col",
                        DataTypes.ROW(DataTypes.FIELD(10000, "x", DataTypes.INT())));
        List<DataField> expectedFields =
                KeyValue.createKeyValueFields(
                        Collections.singletonList(keyC1),
                        Arrays.asList(
                                DataTypes.FIELD(20, "c20", DataTypes.BIGINT()),
                                addedField,
                                DataTypes.FIELD(1, "c1", DataTypes.INT()),
                                prunedStruct,
                                DataTypes.FIELD(10, "c10_renamed", DataTypes.INT())));

        AtomicInteger lazySupplierCalls = new AtomicInteger();
        AtomicInteger eagerDataSchemaCalls = new AtomicInteger();
        List<RowType> capturedProjected = new ArrayList<>();

        FileFormat lazyFormat =
                new FileFormat("lazy") {
                    @Override
                    public FormatReaderFactory createReaderFactory(
                            RowType dataSchemaRowType,
                            RowType projectedRowType,
                            @Nullable List<Predicate> filters) {
                        eagerDataSchemaCalls.incrementAndGet();
                        return context -> null;
                    }

                    @Override
                    public FormatReaderFactory createReaderFactoryWithLazyDataSchema(
                            Supplier<RowType> dataSchemaRowType,
                            RowType projectedRowType,
                            @Nullable List<Predicate> filters) {
                        capturedProjected.add(projectedRowType);
                        return context -> null;
                    }

                    @Override
                    public FormatWriterFactory createWriterFactory(RowType type) {
                        throw new UnsupportedOperationException();
                    }

                    @Override
                    public void validateDataFields(RowType rowType) {}
                };

        FileFormat eagerFormat =
                new FileFormat("eager") {
                    @Override
                    public FormatReaderFactory createReaderFactory(
                            RowType dataSchemaRowType,
                            RowType projectedRowType,
                            @Nullable List<Predicate> filters) {
                        lazySupplierCalls.incrementAndGet();
                        Assertions.assertThat(dataSchemaRowType.getFieldCount())
                                .isEqualTo(numCols + 3);
                        return context -> null;
                    }

                    @Override
                    public FormatWriterFactory createWriterFactory(RowType type) {
                        throw new UnsupportedOperationException();
                    }

                    @Override
                    public void validateDataFields(RowType rowType) {}
                };

        FileFormatDiscover discover =
                identifier -> "lazy".equals(identifier) ? lazyFormat : eagerFormat;
        FormatReaderMapping.Builder builder =
                new FormatReaderMapping.Builder(
                        discover,
                        expectedFields,
                        schema ->
                                KeyValue.createKeyValueFields(
                                        Collections.singletonList(keyC1), schema.fields()),
                        Collections.emptyList(),
                        null,
                        null);

        FormatReaderMapping lazyMapping = builder.build("lazy", tableSchema, dataSchema);
        Assertions.assertThat(eagerDataSchemaCalls.get()).isEqualTo(0);
        // Physical read order after trimming _KEY_c1 -> c1 (deduped with value c1):
        // [c1(0), _SEQ(1), _VK(2), c10(3), c20(4), struct_col(5)]
        Assertions.assertThat(capturedProjected).hasSize(1);
        Assertions.assertThat(capturedProjected.get(0).getFieldNames())
                .containsExactly(
                        "c1", "_SEQUENCE_NUMBER", "_VALUE_KIND", "c10", "c20", "struct_col");
        RowType projectedStruct = (RowType) capturedProjected.get(0).getTypeAt(5);
        Assertions.assertThat(projectedStruct.getFieldNames()).containsExactly("x");
        // Expected order: [_KEY_c1, _SEQ, _VK, c20, added_col, c1, struct_col, c10_renamed]
        Assertions.assertThat(lazyMapping.getIndexMapping())
                .containsExactly(0, 1, 2, 4, -1, 0, 5, 3);
        Assertions.assertThat(lazyMapping.getCastMapping()).isNotNull();
        Assertions.assertThat(lazyMapping.getPartitionPair()).isNull();

        // Eager format (like CSV/Row) still materializes dataSchemaRowType through the default.
        builder.build("eager", tableSchema, dataSchema);
        Assertions.assertThat(lazySupplierCalls.get()).isEqualTo(1);
    }

    @Test
    public void testWideSchemaAppendMappingSkipsKeyTrimmingAndUsesNullIndexMapping() {
        int numCols = 1024;
        List<DataField> fields = new ArrayList<>(numCols);
        for (int i = 0; i < numCols; i++) {
            fields.add(DataTypes.FIELD(i, "c" + i, DataTypes.INT()));
        }
        TableSchema schema =
                new TableSchema(
                        0,
                        fields,
                        numCols - 1,
                        Collections.emptyList(),
                        Collections.emptyList(),
                        Collections.emptyMap(),
                        "");
        List<DataField> expected = Arrays.asList(fields.get(5), fields.get(500), fields.get(1000));
        FileFormatDiscover discover =
                FileFormatDiscover.of(CoreOptions.fromMap(Collections.emptyMap()));
        FormatReaderMapping.Builder builder =
                new FormatReaderMapping.Builder(
                        discover, expected, TableSchema::fields, null, null, null);
        FormatReaderMapping mapping = builder.build("parquet", schema, schema);
        Assertions.assertThat(mapping.getIndexMapping()).isNull();
        Assertions.assertThat(mapping.getCastMapping()).isNull();
        Assertions.assertThat(mapping.getSystemFields()).isEmpty();
    }

    @Test
    public void testReadDataFieldsPreservesFirstMatchOnDuplicateExpectedIds() throws Exception {
        List<DataField> allDataFields =
                Arrays.asList(
                        DataTypes.FIELD(0, "a", DataTypes.INT()),
                        DataTypes.FIELD(
                                1,
                                "b",
                                DataTypes.ROW(
                                        DataTypes.FIELD(10, "x", DataTypes.INT()),
                                        DataTypes.FIELD(11, "y", DataTypes.INT()))));
        List<DataField> expectedFields =
                Arrays.asList(
                        DataTypes.FIELD(
                                1, "b", DataTypes.ROW(DataTypes.FIELD(10, "x", DataTypes.INT()))),
                        DataTypes.FIELD(
                                1, "b", DataTypes.ROW(DataTypes.FIELD(11, "y", DataTypes.INT()))));
        List<DataField> result =
                invokeDataFields(allDataFields, expectedFields, Collections.emptySet());
        Assertions.assertThat(result).hasSize(1);
        Assertions.assertThat(((RowType) result.get(0).type()).getFieldNames())
                .containsExactly("x");
    }

    @Test
    public void testBuiltInLazyFactorySkipsSupplierAndSubclassOverrideIsInvoked() {
        RowType projected = DataTypes.ROW(DataTypes.FIELD(0, "c0", DataTypes.INT()));
        ParquetFileFormat builtInParquet =
                new ParquetFileFormat(new FormatContext(new Options(), 1024, 1024));
        Assertions.assertThat(
                        builtInParquet.createReaderFactoryWithLazyDataSchema(
                                () -> {
                                    throw new AssertionError(
                                            "dataSchemaRowType supplier must not be invoked");
                                },
                                projected,
                                null))
                .isNotNull();

        AtomicInteger subclassCalls = new AtomicInteger();
        ParquetFileFormat parquetSubclass =
                new ParquetFileFormat(new FormatContext(new Options(), 1024, 1024)) {
                    @Override
                    public FormatReaderFactory createReaderFactory(
                            RowType dataSchemaRowType,
                            RowType projectedRowType,
                            @Nullable List<Predicate> filters) {
                        subclassCalls.incrementAndGet();
                        Assertions.assertThat(dataSchemaRowType.getFieldCount()).isEqualTo(2);
                        return super.createReaderFactory(
                                dataSchemaRowType, projectedRowType, filters);
                    }
                };
        List<DataField> fields =
                Arrays.asList(
                        DataTypes.FIELD(0, "c0", DataTypes.INT()),
                        DataTypes.FIELD(1, "c1", DataTypes.STRING()));
        TableSchema schema = tableSchema(fields, Collections.emptyMap());
        FormatReaderMapping.Builder builder =
                new FormatReaderMapping.Builder(
                        id -> parquetSubclass,
                        Collections.singletonList(fields.get(0)),
                        TableSchema::fields,
                        null,
                        null,
                        null);
        builder.build("parquet", schema, schema);
        Assertions.assertThat(subclassCalls.get()).isEqualTo(1);
    }

    @Test
    public void testTrimKeyFieldsMissingFieldThrows() {
        List<DataField> fieldsWithoutPartition =
                Collections.singletonList(DataTypes.FIELD(99, "missing", DataTypes.INT()));
        List<DataField> allFields =
                Collections.singletonList(DataTypes.FIELD(0, "a", DataTypes.INT()));
        Assertions.assertThatThrownBy(
                        () ->
                                FormatReaderMapping.Builder.trimKeyFields(
                                        fieldsWithoutPartition, allFields))
                .isInstanceOf(RuntimeException.class)
                .hasMessage("Can't find field with id: 99 in fields.");
    }

    @SuppressWarnings("unchecked")
    private static List<DataField> invokeDataFields(
            List<DataField> allDataFields, List<DataField> expectedFields) throws Exception {
        return invokeDataFields(allDataFields, expectedFields, Collections.singleton(2));
    }

    @SuppressWarnings("unchecked")
    private static List<DataField> invokeDataFields(
            List<DataField> allDataFields,
            List<DataField> expectedFields,
            Set<Integer> selectedKeysFieldIds)
            throws Exception {
        FormatReaderMapping.Builder builder =
                new FormatReaderMapping.Builder(
                        null, Collections.emptyList(), null, null, null, null);
        Method method =
                FormatReaderMapping.Builder.class.getDeclaredMethod(
                        "readDataFields", List.class, List.class, Set.class);
        method.setAccessible(true);
        return (List<DataField>)
                method.invoke(builder, allDataFields, expectedFields, selectedKeysFieldIds);
    }

    @SuppressWarnings("unchecked")
    private static List<DataField> invokeNestedDataFields(
            List<DataField> allDataFields,
            List<DataField> expectedFields,
            Set<Integer> selectedKeysFieldIds)
            throws Exception {
        FormatReaderMapping.Builder builder =
                new FormatReaderMapping.Builder(
                        null, Collections.emptyList(), null, null, null, null);
        Method method =
                FormatReaderMapping.Builder.class.getDeclaredMethod(
                        "readDataFields", List.class, List.class, Set.class, boolean.class);
        method.setAccessible(true);
        return (List<DataField>)
                method.invoke(builder, allDataFields, expectedFields, selectedKeysFieldIds, true);
    }

    @SuppressWarnings("unchecked")
    private static Set<Integer> invokeSelectedKeysFieldIds(
            TableSchema tableSchema, List<DataField> expectedFields) throws Exception {
        FormatReaderMapping.Builder builder =
                new FormatReaderMapping.Builder(
                        null, Collections.emptyList(), null, null, null, null);
        Method method =
                FormatReaderMapping.Builder.class.getDeclaredMethod(
                        "selectedKeysFieldIds", TableSchema.class, List.class);
        method.setAccessible(true);
        return (Set<Integer>) method.invoke(builder, tableSchema, expectedFields);
    }

    private static DataField selectedKeysField(
            int id, String name, org.apache.paimon.types.DataType valueType) {
        RowType selectedKeysType = DataTypes.ROW(DataTypes.FIELD(0, "0", valueType));
        return MapSelectedKeysMetadataUtils.withSelectedKeys(
                DataTypes.FIELD(id, name, selectedKeysType),
                selectedKeysType,
                Collections.singletonList("key1"));
    }

    private static TableSchema tableSchema(List<DataField> fields, Map<String, String> options) {
        return new TableSchema(
                1, fields, 100, Collections.emptyList(), Collections.emptyList(), options, "");
    }
}
