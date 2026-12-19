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

import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.types.ArrayType;
import org.apache.paimon.types.BigIntType;
import org.apache.paimon.types.BinaryType;
import org.apache.paimon.types.BooleanType;
import org.apache.paimon.types.CharType;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DateType;
import org.apache.paimon.types.DecimalType;
import org.apache.paimon.types.DoubleType;
import org.apache.paimon.types.FloatType;
import org.apache.paimon.types.IntType;
import org.apache.paimon.types.LocalZonedTimestampType;
import org.apache.paimon.types.MapType;
import org.apache.paimon.types.MultisetType;
import org.apache.paimon.types.RowType;
import org.apache.paimon.types.SmallIntType;
import org.apache.paimon.types.TimeType;
import org.apache.paimon.types.TimestampType;
import org.apache.paimon.types.TinyIntType;
import org.apache.paimon.types.VarBinaryType;
import org.apache.paimon.types.VarCharType;
import org.apache.paimon.utils.LazyField;

import org.assertj.core.util.Lists;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** UT for SchemaMergingUtils. */
public class SchemaMergingUtilsTest {

    @Test
    public void testMergeTableSchemas() {
        // Init the table schema
        DataField a = new DataField(0, "a", new IntType());
        DataField b = new DataField(1, "b", new DoubleType());
        DataField c =
                new DataField(
                        2,
                        "c",
                        new MapType(new VarCharType(VarCharType.MAX_LENGTH), new BooleanType()));
        DataField d = new DataField(3, "d", new VarCharType(VarCharType.MAX_LENGTH));
        TableSchema current =
                new TableSchema(
                        0,
                        Lists.newArrayList(a, b, c, d),
                        3,
                        Lists.newArrayList("d"),
                        Lists.newArrayList("a", "d"),
                        new HashMap<>(),
                        "");

        // fake the RowType of data
        DataField f1 = new DataField(-1, "f1", new CharType(10));
        DataField f2 = new DataField(-1, "f2", new DateType());
        RowType fDataType = new RowType(Lists.newArrayList(f1, f2));
        DataField f = new DataField(-1, "f", fDataType);
        RowType t = new RowType(Lists.newArrayList(a, b, d, f));

        TableSchema merged = SchemaMergingUtils.mergeSchemas(current, t, true, false, true);
        assertThat(merged.id()).isEqualTo(1);
        assertThat(merged.highestFieldId()).isEqualTo(6);
        assertThat(merged.primaryKeys()).containsExactlyInAnyOrder("a", "d");
        assertThat(merged.partitionKeys()).containsExactly("d");
        List<DataField> fields = merged.fields();
        assertThat(fields.size()).isEqualTo(5);
        assertThat(fields.get(4).type() instanceof RowType).isTrue();
    }

    @Test
    public void testMergeTableSchemaNotChanges() {
        // Init the table schema
        DataField a = new DataField(0, "a", new IntType());
        DataField b = new DataField(1, "b", new DoubleType());
        TableSchema current =
                new TableSchema(
                        0,
                        Lists.newArrayList(a, b),
                        3,
                        new ArrayList<>(),
                        Lists.newArrayList("a"),
                        new HashMap<>(),
                        "");

        // fake the RowType of data with different field sequences
        RowType t = new RowType(Lists.newArrayList(b, a));
        TableSchema merged = SchemaMergingUtils.mergeSchemas(current, t, true, false, true);
        assertThat(merged.id()).isEqualTo(0);
    }

    @Test
    public void testMergeSchemasWithoutTypeWidening() {
        // typeWidening=false (default): existing column types are kept; only new columns are added.
        DataField a = new DataField(0, "a", new IntType());
        DataField b = new DataField(1, "b", new VarCharType(VarCharType.MAX_LENGTH));
        TableSchema current =
                new TableSchema(
                        0,
                        Lists.newArrayList(a, b),
                        1,
                        new ArrayList<>(),
                        Lists.newArrayList("a"),
                        new HashMap<>(),
                        "");

        // Incoming data widens `a` (INT -> BIGINT) and adds a new column `c`.
        DataField aWidened = new DataField(-1, "a", new BigIntType());
        DataField c = new DataField(-1, "c", new IntType());
        RowType t = new RowType(Lists.newArrayList(aWidened, b, c));

        TableSchema merged = SchemaMergingUtils.mergeSchemas(current, t, false, false, true);
        List<DataField> fields = merged.fields();
        assertThat(fields.size()).isEqualTo(3);
        // `a` keeps its existing INT type instead of widening to BIGINT.
        assertThat(fields.get(0).type()).isEqualTo(new IntType());
        // `c` is appended as a new column.
        assertThat(fields.get(2).name()).isEqualTo("c");
        assertThat(fields.get(2).type()).isEqualTo(new IntType());
    }

    @Test
    public void testRejectTypeWideningOnPrimaryKeyColumn() {
        // An INT primary key must not be widened to BIGINT by the automatic merge path: INT
        // values hash into different buckets than their BIGINT counterparts, so the same logical
        // key would end up in two buckets and bypass intra-bucket deduplication.
        DataField a = new DataField(0, "a", new IntType());
        DataField b = new DataField(1, "b", new VarCharType(VarCharType.MAX_LENGTH));
        TableSchema current =
                new TableSchema(
                        0,
                        Lists.newArrayList(a, b),
                        1,
                        new ArrayList<>(),
                        Lists.newArrayList("a"),
                        new HashMap<>(),
                        "");

        DataField aWidened = new DataField(-1, "a", new BigIntType());
        RowType t = new RowType(Lists.newArrayList(aWidened, b));

        assertThatThrownBy(() -> SchemaMergingUtils.mergeSchemas(current, t, true, false, true))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining("Cannot update primary key type");
    }

    @Test
    public void testRejectTypeWideningOnPartitionColumn() {
        // Partition columns are equally encoded into the partition path; widening them would
        // silently create a second partition layout for the same logical key. This uses a plain
        // INT -> BIGINT widening with allowExplicitCast = false, so the rejection is exercised by
        // the normal type-widening path and is independent of explicit-cast behavior.
        DataField a = new DataField(0, "a", new IntType());
        DataField b = new DataField(1, "b", new IntType());
        TableSchema current =
                new TableSchema(
                        0,
                        Lists.newArrayList(a, b),
                        1,
                        Lists.newArrayList("b"),
                        new ArrayList<>(),
                        new HashMap<>(),
                        "");

        DataField bWidened = new DataField(-1, "b", new BigIntType());
        RowType t = new RowType(Lists.newArrayList(a, bWidened));

        assertThatThrownBy(() -> SchemaMergingUtils.mergeSchemas(current, t, true, false, true))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining("Cannot update partition column type");
    }

    @Test
    public void testAllowTypeWideningOnNonKeyColumn() {
        // Widening a non-key column is unaffected by the key-column guard.
        DataField a = new DataField(0, "a", new IntType());
        DataField b = new DataField(1, "b", new IntType());
        TableSchema current =
                new TableSchema(
                        0,
                        Lists.newArrayList(a, b),
                        1,
                        new ArrayList<>(),
                        Lists.newArrayList("a"),
                        new HashMap<>(),
                        "");

        DataField bWidened = new DataField(-1, "b", new BigIntType());
        RowType t = new RowType(Lists.newArrayList(a, bWidened));

        TableSchema merged = SchemaMergingUtils.mergeSchemas(current, t, true, false, true);
        assertThat(merged.id()).isEqualTo(1);
        assertThat(merged.primaryKeys()).containsExactly("a");
        assertThat(merged.fields().get(0).type()).isEqualTo(new IntType());
        assertThat(merged.fields().get(1).type()).isEqualTo(new BigIntType());
    }

    @Test
    public void testMergeSchemas() {
        // This will test both `mergeSchemas` and `merge` methods.
        // Init the source schema
        DataField a = new DataField(0, "a", new IntType());
        DataField b = new DataField(1, "b", new DoubleType());
        DataField c =
                new DataField(
                        2,
                        "c",
                        new MapType(new VarCharType(VarCharType.MAX_LENGTH), new BooleanType()));
        DataField d = new DataField(3, "d", new VarCharType(VarCharType.MAX_LENGTH));
        RowType source = new RowType(Lists.newArrayList(a, b, c, d));
        AtomicInteger highestFieldId = new AtomicInteger(3);

        // Case 1: an additional field.
        DataField e = new DataField(-1, "e", new DateType());
        RowType t1 = new RowType(Lists.newArrayList(a, b, c, d, e));
        RowType r1 =
                (RowType) SchemaMergingUtils.merge(source, t1, highestFieldId, true, false, true);
        assertThat(highestFieldId.get()).isEqualTo(4);
        assertThat(r1.isNullable()).isTrue();
        assertThat(r1.getFieldCount()).isEqualTo(5);
        assertThat(r1.getTypeAt(2)).isEqualTo(c.type());
        // the id of DataField has assigned to an incremental num.
        DataField expectedE = e.newId(4);
        assertThat(r1.getFields().get(highestFieldId.get())).isEqualTo(expectedE);

        // Case 2: two missing fields.
        RowType t2 = new RowType(Lists.newArrayList(a, c, e));
        RowType r2 = SchemaMergingUtils.mergeSchemas(r1, t2, highestFieldId, true, false, true);
        assertThat(highestFieldId.get()).isEqualTo(4);
        assertThat(r2.getFieldCount()).isEqualTo(5);
        assertThat(r2.getTypeAt(3)).isEqualTo(d.type());
        assertThat(r2.getFields().get(highestFieldId.get())).isEqualTo(expectedE);

        // Case 3: an additional nested field and a missing field.
        DataField f1 = new DataField(-1, "f1", new CharType(10));
        DataField f2 = new DataField(-1, "f2", new IntType());
        RowType fDataType = new RowType(Lists.newArrayList(f1, f2));
        DataField f = new DataField(-1, "f", fDataType);
        RowType t3 = new RowType(Lists.newArrayList(a, b, c, d, f));
        RowType r3 = (RowType) SchemaMergingUtils.merge(r2, t3, highestFieldId, true, false, true);
        assertThat(highestFieldId.get()).isEqualTo(7);
        assertThat(r3.getFieldCount()).isEqualTo(6);
        RowType expectedFDataType = new RowType(Lists.newArrayList(f1.newId(6), f2.newId(7)));
        assertThat(r3.getTypeAt(5)).isEqualTo(expectedFDataType);
        DataField expectedF = new DataField(5, "f", expectedFDataType);
        assertThat(r3.getFields().get(5)).isEqualTo(expectedF);

        // Case 4: an additional sub-field in a nested field.
        DataField f3 = new DataField(-1, "f3", new TimestampType());
        RowType newFDataType = new RowType(Lists.newArrayList(f1, f2, f3));
        DataField newF = new DataField(-1, "f", newFDataType);
        RowType t4 = new RowType(Lists.newArrayList(a, b, c, d, e, newF));
        RowType r4 = SchemaMergingUtils.mergeSchemas(r3, t4, highestFieldId, true, false, true);
        assertThat(highestFieldId.get()).isEqualTo(8);
        assertThat(r4.getFieldCount()).isEqualTo(6);
        RowType newExpectedFDataType =
                new RowType(Lists.newArrayList(f1.newId(6), f2.newId(7), f3.newId(8)));
        assertThat(r4.getTypeAt(5)).isEqualTo(newExpectedFDataType);

        // Case 5: a field that isn't compatible with the existing one.
        DataField newA = new DataField(-1, "a", new SmallIntType());
        RowType t5 = new RowType(Lists.newArrayList(newA, b, c, d, e, newF));
        assertThatThrownBy(
                        () -> SchemaMergingUtils.merge(r4, t5, highestFieldId, true, false, true))
                .isInstanceOf(UnsupportedOperationException.class);

        // Case 6: all new-coming fields
        DataField g = new DataField(-1, "g", new TimeType());
        DataField h = new DataField(-1, "h", new TimeType());
        RowType t6 = new RowType(Lists.newArrayList(g, h));
        RowType r6 = SchemaMergingUtils.mergeSchemas(r4, t6, highestFieldId, true, false, true);
        assertThat(highestFieldId.get()).isEqualTo(10);
        assertThat(r6.getFieldCount()).isEqualTo(8);
    }

    @Test
    public void testDiffNestedSchemaChangesInArrayAndMap() {
        DataField arrayField =
                new DataField(
                        0,
                        "items",
                        new ArrayType(
                                new RowType(
                                        Lists.newArrayList(
                                                new DataField(1, "f1", new IntType()),
                                                new DataField(
                                                        2,
                                                        "f2",
                                                        new VarCharType(
                                                                VarCharType.MAX_LENGTH))))));
        DataField mapField =
                new DataField(
                        3,
                        "attributes",
                        new MapType(
                                new VarCharType(VarCharType.MAX_LENGTH),
                                new RowType(
                                        Lists.newArrayList(
                                                new DataField(4, "v1", new IntType())))));
        TableSchema oldSchema =
                new TableSchema(
                        0,
                        Lists.newArrayList(arrayField, mapField),
                        4,
                        Lists.newArrayList(),
                        Lists.newArrayList(),
                        new HashMap<>(),
                        "");

        DataField evolvedArrayField =
                new DataField(
                        0,
                        "items",
                        new ArrayType(
                                new RowType(
                                        Lists.newArrayList(
                                                new DataField(1, "f1", new IntType()),
                                                new DataField(
                                                        2,
                                                        "f2",
                                                        new VarCharType(VarCharType.MAX_LENGTH)),
                                                new DataField(
                                                        5,
                                                        "f3",
                                                        new VarCharType(
                                                                VarCharType.MAX_LENGTH))))));
        DataField evolvedMapField =
                new DataField(
                        3,
                        "attributes",
                        new MapType(
                                new VarCharType(VarCharType.MAX_LENGTH),
                                new RowType(
                                        Lists.newArrayList(
                                                new DataField(4, "v1", new IntType()),
                                                new DataField(6, "v2", new BigIntType())))));
        TableSchema newSchema =
                new TableSchema(
                        1,
                        Lists.newArrayList(evolvedArrayField, evolvedMapField),
                        6,
                        Lists.newArrayList(),
                        Lists.newArrayList(),
                        new HashMap<>(),
                        "");

        List<SchemaChange> changes =
                SchemaMergingUtils.diffSchemaChanges(oldSchema, newSchema, true);

        assertThat(changes).hasSize(2);
        SchemaChange.AddColumn addArrayNestedField = (SchemaChange.AddColumn) changes.get(0);
        assertThat(addArrayNestedField.fieldNames())
                .containsExactly("items", SchemaMergingUtils.ARRAY_ELEMENT_FIELD_NAME, "f3");
        assertThat(addArrayNestedField.dataType())
                .isEqualTo(new VarCharType(VarCharType.MAX_LENGTH));
        SchemaChange.AddColumn addMapValueNestedField = (SchemaChange.AddColumn) changes.get(1);
        assertThat(addMapValueNestedField.fieldNames())
                .containsExactly("attributes", SchemaMergingUtils.MAP_VALUE_FIELD_NAME, "v2");
        assertThat(addMapValueNestedField.dataType()).isEqualTo(new BigIntType());
    }

    @Test
    public void testDiffNestedSchemaChangesDoesNotTreatMapKeyAsValueChange() {
        DataField mapField =
                new DataField(
                        0,
                        "attributes",
                        new MapType(
                                new RowType(
                                        Lists.newArrayList(new DataField(1, "k1", new IntType()))),
                                new RowType(
                                        Lists.newArrayList(
                                                new DataField(2, "v1", new IntType())))));
        TableSchema oldSchema =
                new TableSchema(
                        0,
                        Lists.newArrayList(mapField),
                        2,
                        Lists.newArrayList(),
                        Lists.newArrayList(),
                        new HashMap<>(),
                        "");

        DataType evolvedMapType =
                new MapType(
                        new RowType(
                                Lists.newArrayList(
                                        new DataField(1, "k1", new IntType()),
                                        new DataField(3, "k2", new BigIntType()))),
                        new RowType(
                                Lists.newArrayList(
                                        new DataField(2, "v1", new IntType()),
                                        new DataField(4, "v2", new BigIntType()))));
        TableSchema newSchema =
                new TableSchema(
                        1,
                        Lists.newArrayList(new DataField(0, "attributes", evolvedMapType)),
                        4,
                        Lists.newArrayList(),
                        Lists.newArrayList(),
                        new HashMap<>(),
                        "");

        List<SchemaChange> changes =
                SchemaMergingUtils.diffSchemaChanges(oldSchema, newSchema, true);

        assertThat(changes).hasSize(1);
        SchemaChange.UpdateColumnType updateMapType =
                (SchemaChange.UpdateColumnType) changes.get(0);
        assertThat(updateMapType.fieldNames()).containsExactly("attributes");
        assertThat(updateMapType.newDataType()).isEqualTo(evolvedMapType);
    }

    @Test
    public void testDiffNestedSchemaChangesFallsBackToTypeUpdateWhenNestedFieldRemoved() {
        DataType itemsType =
                new ArrayType(
                        new RowType(
                                Lists.newArrayList(
                                        new DataField(1, "f1", new IntType()),
                                        new DataField(
                                                2,
                                                "f2",
                                                new VarCharType(VarCharType.MAX_LENGTH)))));
        TableSchema oldSchema =
                new TableSchema(
                        0,
                        Lists.newArrayList(new DataField(0, "items", itemsType)),
                        2,
                        Lists.newArrayList(),
                        Lists.newArrayList(),
                        new HashMap<>(),
                        "");

        DataType evolvedItemsType =
                new ArrayType(
                        new RowType(Lists.newArrayList(new DataField(1, "f1", new IntType()))));
        TableSchema newSchema =
                new TableSchema(
                        1,
                        Lists.newArrayList(new DataField(0, "items", evolvedItemsType)),
                        2,
                        Lists.newArrayList(),
                        Lists.newArrayList(),
                        new HashMap<>(),
                        "");

        List<SchemaChange> changes =
                SchemaMergingUtils.diffSchemaChanges(oldSchema, newSchema, true);

        assertThat(changes).hasSize(1);
        SchemaChange.UpdateColumnType updateItemsType =
                (SchemaChange.UpdateColumnType) changes.get(0);
        assertThat(updateItemsType.fieldNames()).containsExactly("items");
        assertThat(updateItemsType.newDataType()).isEqualTo(evolvedItemsType);
    }

    @Test
    public void testNewNestedFieldIdsMatchGenerateTableSchema() throws Exception {
        TableSchema oldSchema =
                new TableSchema(
                        0,
                        Lists.newArrayList(new DataField(0, "id", new IntType())),
                        0,
                        Lists.newArrayList(),
                        Lists.newArrayList(),
                        new HashMap<>(),
                        "");

        RowType payloadType =
                new RowType(
                        Lists.newArrayList(
                                new DataField(-1, "x", new IntType()),
                                new DataField(
                                        -1,
                                        "nested",
                                        new RowType(
                                                Lists.newArrayList(
                                                        new DataField(
                                                                -1, "y", new VarCharType(16)))))));
        ArrayType itemsType =
                new ArrayType(
                        new RowType(Lists.newArrayList(new DataField(-1, "k", new IntType()))));
        MapType attrsType =
                new MapType(
                        new VarCharType(16),
                        new RowType(Lists.newArrayList(new DataField(-1, "v", new IntType()))));
        RowType target1 =
                new RowType(
                        Lists.newArrayList(
                                new DataField(-1, "id", new IntType()),
                                new DataField(-1, "payload", payloadType),
                                new DataField(-1, "items", itemsType),
                                new DataField(-1, "attrs", attrsType)));

        TableSchema merged1 =
                SchemaMergingUtils.mergeSchemas(oldSchema, target1, false, false, true);
        TableSchema generated1 =
                SchemaManager.generateTableSchema(
                        oldSchema,
                        SchemaMergingUtils.diffSchemaChanges(oldSchema, merged1, true),
                        new LazyField<>(() -> false),
                        new LazyField<>(() -> Identifier.create("db", "tbl")));
        assertThat(merged1.id()).isEqualTo(generated1.id());
        assertThat(merged1.fields()).isEqualTo(generated1.fields());
        assertThat(merged1.highestFieldId()).isEqualTo(generated1.highestFieldId());

        RowType payloadWithSubStruct =
                new RowType(
                        Lists.newArrayList(
                                new DataField(-1, "x", new IntType()),
                                new DataField(
                                        -1,
                                        "nested",
                                        new RowType(
                                                Lists.newArrayList(
                                                        new DataField(
                                                                -1, "y", new VarCharType(16))))),
                                new DataField(
                                        -1,
                                        "extra",
                                        new RowType(
                                                Lists.newArrayList(
                                                        new DataField(-1, "z", new IntType()))))));
        RowType target2 =
                new RowType(
                        Lists.newArrayList(
                                new DataField(-1, "id", new IntType()),
                                new DataField(-1, "payload", payloadWithSubStruct),
                                new DataField(-1, "items", itemsType),
                                new DataField(-1, "attrs", attrsType)));

        TableSchema merged2 = SchemaMergingUtils.mergeSchemas(merged1, target2, false, false, true);
        TableSchema generated2 =
                SchemaManager.generateTableSchema(
                        merged1,
                        SchemaMergingUtils.diffSchemaChanges(merged1, merged2, true),
                        new LazyField<>(() -> false),
                        new LazyField<>(() -> Identifier.create("db", "tbl")));
        assertThat(merged2.id()).isEqualTo(generated2.id());
        assertThat(merged2.fields()).isEqualTo(generated2.fields());
        assertThat(merged2.highestFieldId()).isEqualTo(generated2.highestFieldId());
    }

    @Test
    public void testMergeArrayTypes() {
        AtomicInteger highestFieldId = new AtomicInteger(1);

        DataType source = new ArrayType(false, new IntType());

        // the element types are same.
        DataType t1 = new ArrayType(true, new IntType());
        ArrayType r1 =
                (ArrayType) SchemaMergingUtils.merge(source, t1, highestFieldId, true, false, true);
        assertThat(r1.isNullable()).isFalse();
        assertThat(r1.getElementType() instanceof IntType).isTrue();

        // the element types aren't same, but can be evolved safety.
        DataType t2 = new ArrayType(true, new BigIntType());
        ArrayType r2 =
                (ArrayType) SchemaMergingUtils.merge(source, t2, highestFieldId, true, false, true);
        assertThat(r2.isNullable()).isFalse();
        assertThat(r2.getElementType() instanceof BigIntType).isTrue();

        // the element types aren't same, and can't be evolved safety.
        DataType t3 = new ArrayType(true, new SmallIntType());
        assertThatThrownBy(
                        () ->
                                SchemaMergingUtils.merge(
                                        source, t3, highestFieldId, true, false, true))
                .isInstanceOf(UnsupportedOperationException.class);
        // the value type of target's isn't same to the source's, but the source type can be cast to
        // the target type explicitly.
        ArrayType r3 =
                (ArrayType) SchemaMergingUtils.merge(source, t3, highestFieldId, true, true, true);
        assertThat(r3.isNullable()).isFalse();
        assertThat(r3.getElementType() instanceof SmallIntType).isTrue();
    }

    @Test
    public void testMergeMapTypes() {
        AtomicInteger highestFieldId = new AtomicInteger(1);

        DataType source = new MapType(new VarCharType(VarCharType.MAX_LENGTH), new IntType());

        // both the key and value types are same to the source's.
        DataType t1 = new MapType(new VarCharType(VarCharType.MAX_LENGTH), new IntType());
        MapType r1 =
                (MapType) SchemaMergingUtils.merge(source, t1, highestFieldId, true, false, true);
        assertThat(r1.isNullable()).isTrue();
        assertThat(r1.getKeyType() instanceof VarCharType).isTrue();
        assertThat(r1.getValueType() instanceof IntType).isTrue();

        // the value type of target's isn't same to the source's, but can be evolved safety.
        DataType t2 = new MapType(new VarCharType(VarCharType.MAX_LENGTH), new DoubleType());
        MapType r2 =
                (MapType) SchemaMergingUtils.merge(source, t2, highestFieldId, true, false, true);
        assertThat(r2.isNullable()).isTrue();
        assertThat(r2.getKeyType() instanceof VarCharType).isTrue();
        assertThat(r2.getValueType() instanceof DoubleType).isTrue();

        // the value type of target's isn't same to the source's, and can't be evolved safety.
        DataType t3 = new MapType(new VarCharType(VarCharType.MAX_LENGTH), new SmallIntType());
        assertThatThrownBy(
                        () ->
                                SchemaMergingUtils.merge(
                                        source, t3, highestFieldId, true, false, true))
                .isInstanceOf(UnsupportedOperationException.class);
        // the value type of target's isn't same to the source's, but the source type can be cast to
        // the target type explicitly.
        MapType r3 =
                (MapType) SchemaMergingUtils.merge(source, t3, highestFieldId, true, true, true);
        assertThat(r3.isNullable()).isTrue();
        assertThat(r3.getKeyType() instanceof VarCharType).isTrue();
        assertThat(r3.getValueType() instanceof SmallIntType).isTrue();
    }

    @Test
    public void testMergeMapTypesWithDifferentKeyTypes() {
        AtomicInteger highestFieldId = new AtomicInteger(1);

        // widening a map key must be rejected at merge time: the read layer cannot cast map
        // keys (SchemaEvolutionUtil.createMapCastExecutor requires equal key types), so a
        // widened key would make every pre-change file unreadable
        DataType source = new MapType(new IntType(), new VarCharType(VarCharType.MAX_LENGTH));
        DataType widenedKey =
                new MapType(new BigIntType(), new VarCharType(VarCharType.MAX_LENGTH));
        assertThatThrownBy(
                        () ->
                                SchemaMergingUtils.merge(
                                        source, widenedKey, highestFieldId, true, false, true))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining("different key types");

        // same rejection when explicit casts are allowed: no cast can make old keys readable
        assertThatThrownBy(
                        () ->
                                SchemaMergingUtils.merge(
                                        source, widenedKey, highestFieldId, true, true, true))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining("different key types");

        // without type widening the key change is rejected too: the old behavior silently
        // kept the base key type, deferring the same crash to the write-alignment/read layer
        assertThatThrownBy(
                        () ->
                                SchemaMergingUtils.merge(
                                        source, widenedKey, highestFieldId, false, false, true))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining("different key types");

        // a nullable map with equal keys still merges normally: nullability flows, the value
        // widens, and the key check does not reject same-key merges
        MapType nonNullableSource = new MapType(false, new IntType(), new IntType());
        MapType nullableSameKey = new MapType(true, new IntType(), new BigIntType());
        MapType merged =
                (MapType)
                        SchemaMergingUtils.merge(
                                nonNullableSource,
                                nullableSameKey,
                                highestFieldId,
                                true,
                                false,
                                true);
        assertThat(merged.isNullable()).isFalse();
        assertThat(merged.getKeyType() instanceof IntType).isTrue();
        assertThat(merged.getValueType() instanceof BigIntType).isTrue();
    }

    @Test
    public void testMergeMapKeysDifferingOnlyInNullabilityStillMerges() {
        AtomicInteger highestFieldId = new AtomicInteger(1);

        // a key that changes only nullability is not a key type change: merge ignores
        // nullability and the read layer sees identical keys. Spark forces map keys to
        // NOT NULL while core/Flink default to nullable, so this must stay a benign merge.
        MapType nullableKey = new MapType(new IntType(), new IntType());
        MapType nonNullKey = new MapType(new IntType(false), new BigIntType());
        MapType merged =
                (MapType)
                        SchemaMergingUtils.merge(
                                nullableKey, nonNullKey, highestFieldId, true, false, true);
        // the base key's nullability flows to the result, so pre-change files stay readable
        assertThat(merged.getKeyType() instanceof IntType).isTrue();
        assertThat(merged.getKeyType().isNullable()).isTrue();
        assertThat(merged.getValueType() instanceof BigIntType).isTrue();
    }

    @Test
    public void testMergeMapKeyChangeNestedInRowIsRejected() {
        AtomicInteger highestFieldId = new AtomicInteger(1);

        // the guard must fire on the recursive path too: a map key change nested inside a
        // row (how a real column evolves) is rejected the same as a top-level map
        RowType base =
                new RowType(
                        Lists.newArrayList(
                                new DataField(
                                        0,
                                        "m",
                                        new MapType(
                                                new IntType(),
                                                new VarCharType(VarCharType.MAX_LENGTH)))));
        RowType widenedKey =
                new RowType(
                        Lists.newArrayList(
                                new DataField(
                                        0,
                                        "m",
                                        new MapType(
                                                new BigIntType(),
                                                new VarCharType(VarCharType.MAX_LENGTH)))));
        assertThatThrownBy(
                        () ->
                                SchemaMergingUtils.merge(
                                        base, widenedKey, highestFieldId, true, false, true))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining("different key types");
    }

    @Test
    public void testMergeMultisetTypes() {
        AtomicInteger highestFieldId = new AtomicInteger(1);

        DataType source = new MultisetType(false, new IntType());

        // the element types are same.
        DataType t1 = new MultisetType(true, new IntType());
        MultisetType r1 =
                (MultisetType)
                        SchemaMergingUtils.merge(source, t1, highestFieldId, true, false, true);
        assertThat(r1.isNullable()).isFalse();
        assertThat(r1.getElementType() instanceof IntType).isTrue();

        // the element types aren't same, but can be evolved safety.
        DataType t2 = new MultisetType(true, new BigIntType());
        MultisetType r2 =
                (MultisetType)
                        SchemaMergingUtils.merge(source, t2, highestFieldId, true, false, true);
        assertThat(r2.isNullable()).isFalse();
        assertThat(r2.getElementType() instanceof BigIntType).isTrue();

        // the element types aren't same, and can't be evolved safety.
        DataType t3 = new MultisetType(true, new SmallIntType());
        assertThatThrownBy(
                        () ->
                                SchemaMergingUtils.merge(
                                        source, t3, highestFieldId, true, false, true))
                .isInstanceOf(UnsupportedOperationException.class);
        // the value type of target's isn't same to the source's, but the source type can be cast to
        // the target type explicitly.
        MultisetType r3 =
                (MultisetType)
                        SchemaMergingUtils.merge(source, t3, highestFieldId, true, true, true);
        assertThat(r3.isNullable()).isFalse();
        assertThat(r3.getElementType() instanceof SmallIntType).isTrue();
    }

    @Test
    public void testMergeDecimalTypes() {
        AtomicInteger highestFieldId = new AtomicInteger(1);

        DataType s1 = new DecimalType();
        DataType t1 = new DecimalType(10, 0);
        DecimalType r1 =
                (DecimalType) SchemaMergingUtils.merge(s1, t1, highestFieldId, true, false, true);
        assertThat(r1.isNullable()).isTrue();
        assertThat(r1.getPrecision()).isEqualTo(DecimalType.DEFAULT_PRECISION);
        assertThat(r1.getScale()).isEqualTo(DecimalType.DEFAULT_SCALE);

        DataType s2 = new DecimalType(5, 2);
        DataType t2 = new DecimalType(7, 3);
        assertThatThrownBy(
                        () -> SchemaMergingUtils.merge(s2, t2, highestFieldId, true, false, true))
                .isInstanceOf(UnsupportedOperationException.class);

        DataType s3 = new DecimalType(false, 5, 2);
        DataType t3 = new DecimalType(7, 2);
        DecimalType r3 =
                (DecimalType) SchemaMergingUtils.merge(s3, t3, highestFieldId, true, false, true);
        assertThat(r3.isNullable()).isFalse();
        assertThat(r3.getPrecision()).isEqualTo(7);
        assertThat(r3.getScale()).isEqualTo(2);

        DataType s4 = new DecimalType(7, 2);
        DataType t4 = new DecimalType(5, 2);
        DecimalType r4 =
                (DecimalType) SchemaMergingUtils.merge(s4, t4, highestFieldId, true, false, true);
        assertThat(r4.isNullable()).isTrue();
        assertThat(r4.getPrecision()).isEqualTo(7);
        assertThat(r4.getScale()).isEqualTo(2);

        // DecimalType -> Other Numeric Type
        DataType dcmSource = new DecimalType();
        DataType iTarget = new IntType();
        assertThatThrownBy(
                        () ->
                                SchemaMergingUtils.merge(
                                        dcmSource, iTarget, highestFieldId, true, false, true))
                .isInstanceOf(UnsupportedOperationException.class);
        // DecimalType -> Other Numeric Type with allowExplicitCast = true
        DataType res =
                SchemaMergingUtils.merge(dcmSource, iTarget, highestFieldId, true, true, true);
        assertThat(res instanceof IntType).isTrue();
    }

    @Test
    public void testMergeTypesWithLength() {
        AtomicInteger highestFieldId = new AtomicInteger(1);

        // BinaryType
        DataType s1 = new BinaryType(10);
        DataType t1 = new BinaryType(10);
        BinaryType r1 =
                (BinaryType) SchemaMergingUtils.merge(s1, t1, highestFieldId, true, false, true);
        assertThat(r1.getLength()).isEqualTo(10);

        DataType s2 = new BinaryType(2);
        DataType t2 = new BinaryType();
        // smaller length
        assertThatThrownBy(
                        () -> SchemaMergingUtils.merge(s2, t2, highestFieldId, true, false, true))
                .isInstanceOf(UnsupportedOperationException.class);
        // smaller length  with allowExplicitCast = true
        BinaryType r2 =
                (BinaryType) SchemaMergingUtils.merge(s2, t2, highestFieldId, true, true, true);
        assertThat(r2.getLength()).isEqualTo(BinaryType.DEFAULT_LENGTH);
        // bigger length
        DataType t3 = new BinaryType(5);
        BinaryType r3 =
                (BinaryType) SchemaMergingUtils.merge(s2, t3, highestFieldId, true, false, true);
        assertThat(r3.getLength()).isEqualTo(5);

        // VarCharType
        DataType s4 = new VarCharType();
        DataType t4 = new VarCharType(1);
        VarCharType r4 =
                (VarCharType) SchemaMergingUtils.merge(s4, t4, highestFieldId, true, false, true);
        assertThat(r4.getLength()).isEqualTo(VarCharType.DEFAULT_LENGTH);

        DataType s5 = new VarCharType(2);
        DataType t5 = new VarCharType();
        // smaller length
        assertThatThrownBy(
                        () -> SchemaMergingUtils.merge(s5, t5, highestFieldId, true, false, true))
                .isInstanceOf(UnsupportedOperationException.class);
        // smaller length  with allowExplicitCast = true
        VarCharType r5 =
                (VarCharType) SchemaMergingUtils.merge(s5, t5, highestFieldId, true, true, true);
        assertThat(r5.getLength()).isEqualTo(VarCharType.DEFAULT_LENGTH);
        // bigger length
        DataType t6 = new VarCharType(5);
        VarCharType r6 =
                (VarCharType) SchemaMergingUtils.merge(s5, t6, highestFieldId, true, false, true);
        assertThat(r6.getLength()).isEqualTo(5);

        // CharType
        DataType s7 = new CharType();
        DataType t7 = new CharType(1);
        CharType r7 =
                (CharType) SchemaMergingUtils.merge(s7, t7, highestFieldId, true, false, true);
        assertThat(r7.getLength()).isEqualTo(CharType.DEFAULT_LENGTH);

        DataType s8 = new CharType(2);
        DataType t8 = new CharType();
        // smaller length
        assertThatThrownBy(
                        () -> SchemaMergingUtils.merge(s8, t8, highestFieldId, true, false, true))
                .isInstanceOf(UnsupportedOperationException.class);
        // smaller length  with allowExplicitCast = true
        CharType r8 = (CharType) SchemaMergingUtils.merge(s8, t8, highestFieldId, true, true, true);
        assertThat(r8.getLength()).isEqualTo(CharType.DEFAULT_LENGTH);
        // bigger length
        DataType t9 = new CharType(5);
        CharType r9 =
                (CharType) SchemaMergingUtils.merge(s8, t9, highestFieldId, true, false, true);
        assertThat(r9.getLength()).isEqualTo(5);

        // VarBinaryType
        DataType s10 = new VarBinaryType();
        DataType t10 = new VarBinaryType(1);
        VarBinaryType r10 =
                (VarBinaryType)
                        SchemaMergingUtils.merge(s10, t10, highestFieldId, true, false, true);
        assertThat(r10.getLength()).isEqualTo(VarBinaryType.DEFAULT_LENGTH);

        DataType s11 = new VarBinaryType(2);
        DataType t11 = new VarBinaryType();
        // smaller length
        assertThatThrownBy(
                        () -> SchemaMergingUtils.merge(s11, t11, highestFieldId, true, false, true))
                .isInstanceOf(UnsupportedOperationException.class);
        // smaller length  with allowExplicitCast = true
        VarBinaryType r11 =
                (VarBinaryType)
                        SchemaMergingUtils.merge(s11, t11, highestFieldId, true, true, true);
        assertThat(r11.getLength()).isEqualTo(VarBinaryType.DEFAULT_LENGTH);
        // bigger length
        DataType t12 = new VarBinaryType(5);
        VarBinaryType r12 =
                (VarBinaryType)
                        SchemaMergingUtils.merge(s11, t12, highestFieldId, true, false, true);
        assertThat(r12.getLength()).isEqualTo(5);

        // CharType -> VarCharType
        DataType s13 = new CharType();
        DataType t13 = new VarCharType(10);
        VarCharType r13 =
                (VarCharType) SchemaMergingUtils.merge(s13, t13, highestFieldId, true, false, true);
        assertThat(r13.getLength()).isEqualTo(10);

        // VarCharType ->CharType
        DataType s14 = new VarCharType(10);
        DataType t14 = new CharType();
        assertThatThrownBy(
                        () -> SchemaMergingUtils.merge(s14, t14, highestFieldId, true, false, true))
                .isInstanceOf(UnsupportedOperationException.class);
        CharType r14 =
                (CharType) SchemaMergingUtils.merge(s14, t14, highestFieldId, true, true, true);
        assertThat(r14.getLength()).isEqualTo(CharType.DEFAULT_LENGTH);

        // BinaryType -> VarBinaryType
        DataType s15 = new BinaryType();
        DataType t15 = new VarBinaryType(10);
        VarBinaryType r15 =
                (VarBinaryType)
                        SchemaMergingUtils.merge(s15, t15, highestFieldId, true, false, true);
        assertThat(r15.getLength()).isEqualTo(10);

        // VarBinaryType -> BinaryType
        DataType s16 = new VarBinaryType(10);
        DataType t16 = new BinaryType();
        assertThatThrownBy(
                        () -> SchemaMergingUtils.merge(s16, t16, highestFieldId, true, false, true))
                .isInstanceOf(UnsupportedOperationException.class);
        BinaryType r16 =
                (BinaryType) SchemaMergingUtils.merge(s16, t16, highestFieldId, true, true, true);
        assertThat(r16.getLength()).isEqualTo(BinaryType.DEFAULT_LENGTH);

        // VarCharType -> VarBinaryType
        DataType s17 = new VarCharType(10);
        DataType t17 = new VarBinaryType();
        assertThatThrownBy(
                        () -> SchemaMergingUtils.merge(s17, t17, highestFieldId, true, false, true))
                .isInstanceOf(UnsupportedOperationException.class);
        VarBinaryType r17 =
                (VarBinaryType)
                        SchemaMergingUtils.merge(s17, t17, highestFieldId, true, true, true);
        assertThat(r17.getLength()).isEqualTo(VarBinaryType.DEFAULT_LENGTH);
    }

    @Test
    public void testMergeTypesWithPrecision() {
        AtomicInteger highestFieldId = new AtomicInteger(1);

        // LocalZonedTimestampType
        DataType s1 = new LocalZonedTimestampType();
        DataType t1 = new LocalZonedTimestampType();
        LocalZonedTimestampType r1 =
                (LocalZonedTimestampType)
                        SchemaMergingUtils.merge(s1, t1, highestFieldId, true, false, true);
        assertThat(r1.isNullable()).isTrue();
        assertThat(r1.getPrecision()).isEqualTo(LocalZonedTimestampType.DEFAULT_PRECISION);

        // lower precision
        assertThatThrownBy(
                        () ->
                                SchemaMergingUtils.merge(
                                        s1,
                                        new LocalZonedTimestampType(3),
                                        highestFieldId,
                                        true,
                                        false,
                                        true))
                .isInstanceOf(UnsupportedOperationException.class);

        // higher precision
        DataType t2 = new LocalZonedTimestampType(6);
        LocalZonedTimestampType r2 =
                (LocalZonedTimestampType)
                        SchemaMergingUtils.merge(s1, t2, highestFieldId, true, false, true);
        assertThat(r2.getPrecision()).isEqualTo(6);

        // LocalZonedTimestampType -> TimeType
        DataType s3 = new LocalZonedTimestampType();
        DataType t3 = new TimeType(6);
        assertThatThrownBy(
                        () -> SchemaMergingUtils.merge(s3, t3, highestFieldId, true, false, true))
                .isInstanceOf(UnsupportedOperationException.class);

        // LocalZonedTimestampType -> TimestampType
        DataType s4 = new LocalZonedTimestampType();
        DataType t4 = new TimestampType();
        TimestampType r4 =
                (TimestampType) SchemaMergingUtils.merge(s4, t4, highestFieldId, true, false, true);
        assertThat(r4.getPrecision()).isEqualTo(TimestampType.DEFAULT_PRECISION);

        // TimestampType.
        DataType s5 = new TimestampType();
        DataType t5 = new TimestampType();
        TimestampType r5 =
                (TimestampType) SchemaMergingUtils.merge(s5, t5, highestFieldId, true, false, true);
        assertThat(r5.isNullable()).isTrue();
        assertThat(r5.getPrecision()).isEqualTo(TimestampType.DEFAULT_PRECISION);

        // lower precision
        assertThatThrownBy(
                        () ->
                                SchemaMergingUtils.merge(
                                        s5,
                                        new TimestampType(3),
                                        highestFieldId,
                                        true,
                                        false,
                                        true))
                .isInstanceOf(UnsupportedOperationException.class);

        // higher precision
        DataType t6 = new TimestampType(9);
        TimestampType r6 =
                (TimestampType) SchemaMergingUtils.merge(s5, t6, highestFieldId, true, false, true);
        assertThat(r6.getPrecision()).isEqualTo(9);

        // TimestampType -> LocalZonedTimestampType
        DataType s7 = new TimestampType();
        DataType t7 = new LocalZonedTimestampType();
        LocalZonedTimestampType r7 =
                (LocalZonedTimestampType)
                        SchemaMergingUtils.merge(s7, t7, highestFieldId, true, false, true);
        assertThat(r7.getPrecision()).isEqualTo(TimestampType.DEFAULT_PRECISION);

        // TimestampType -> TimestampType
        DataType s8 = new TimestampType();
        DataType t8 = new TimeType(6);
        TimeType r8 =
                (TimeType) SchemaMergingUtils.merge(s8, t8, highestFieldId, true, false, true);
        assertThat(r8.getPrecision()).isEqualTo(TimestampType.DEFAULT_PRECISION);

        // TimeType.
        DataType s9 = new TimeType();
        DataType t9 = new TimeType();
        TimeType r9 =
                (TimeType) SchemaMergingUtils.merge(s9, t9, highestFieldId, true, false, true);
        assertThat(r9.isNullable()).isTrue();
        assertThat(r9.getPrecision()).isEqualTo(TimeType.DEFAULT_PRECISION);

        // lower precision
        DataType s10 = new TimeType(6);
        assertThatThrownBy(
                        () ->
                                SchemaMergingUtils.merge(
                                        s10, new TimeType(3), highestFieldId, true, false, true))
                .isInstanceOf(UnsupportedOperationException.class);

        // higher precision
        DataType t10 = new TimeType(9);
        TimeType r10 =
                (TimeType) SchemaMergingUtils.merge(s9, t10, highestFieldId, true, false, true);
        assertThat(r10.getPrecision()).isEqualTo(9);

        // TimeType -> LocalZonedTimestampType
        DataType s11 = new TimeType();
        DataType t11 = new LocalZonedTimestampType();
        assertThatThrownBy(
                        () -> SchemaMergingUtils.merge(s11, t11, highestFieldId, true, false, true))
                .isInstanceOf(UnsupportedOperationException.class);

        // TimeType -> LocalZonedTimestampType with allowExplicitCast = true
        LocalZonedTimestampType r11 =
                (LocalZonedTimestampType)
                        SchemaMergingUtils.merge(s11, t11, highestFieldId, true, true, true);
        assertThat(r11.getPrecision()).isEqualTo(LocalZonedTimestampType.DEFAULT_PRECISION);

        // TimeType -> TimestampType
        DataType s12 = new TimeType();
        DataType t12 = new TimestampType();
        assertThatThrownBy(
                        () -> SchemaMergingUtils.merge(s12, t12, highestFieldId, true, false, true))
                .isInstanceOf(UnsupportedOperationException.class);

        // TimeType -> TimestampType with allowExplicitCast = true
        TimestampType r12 =
                (TimestampType)
                        SchemaMergingUtils.merge(s12, t12, highestFieldId, true, true, true);
        assertThat(r12.getPrecision()).isEqualTo(TimestampType.DEFAULT_PRECISION);
    }

    @Test
    public void testMergePrimitiveTypes() {
        AtomicInteger highestFieldId = new AtomicInteger(1);

        // declare the primitive source and target types
        DataType bSource = new BooleanType();
        DataType bTarget = new BooleanType();
        DataType tiSource = new TinyIntType();
        DataType tiTarget = new TinyIntType();
        DataType siSource = new SmallIntType();
        DataType siTarget = new SmallIntType();
        DataType iSource = new IntType();
        DataType iTarget = new IntType();
        DataType biSource = new BigIntType();
        DataType biTarget = new BigIntType();
        DataType fSource = new FloatType();
        DataType fTarget = new FloatType();
        DataType dSource = new DoubleType();
        DataType dTarget = new DoubleType();
        DataType dcmTarget = new DecimalType();

        // BooleanType
        DataType btRes1 =
                SchemaMergingUtils.merge(bSource, bTarget, highestFieldId, true, false, true);
        assertThat(btRes1 instanceof BooleanType).isTrue();
        // BooleanType -> Numeric Type
        assertThatThrownBy(
                        () ->
                                SchemaMergingUtils.merge(
                                        bSource, tiTarget, highestFieldId, true, false, true))
                .isInstanceOf(UnsupportedOperationException.class);

        // BooleanType -> Numeric Type with allowExplicitCast = true
        DataType btRes2 =
                SchemaMergingUtils.merge(bSource, tiTarget, highestFieldId, true, true, true);
        assertThat(btRes2 instanceof TinyIntType).isTrue();

        // TinyIntType
        DataType tiRes1 =
                SchemaMergingUtils.merge(tiSource, tiTarget, highestFieldId, true, false, true);
        assertThat(tiRes1 instanceof TinyIntType).isTrue();
        // TinyIntType -> SmallIntType
        DataType tiRes2 =
                SchemaMergingUtils.merge(tiSource, siTarget, highestFieldId, true, false, true);
        assertThat(tiRes2 instanceof SmallIntType).isTrue();
        // TinyIntType -> IntType
        DataType tiRes3 =
                SchemaMergingUtils.merge(tiSource, iTarget, highestFieldId, true, false, true);
        assertThat(tiRes3 instanceof IntType).isTrue();
        // TinyIntType -> BigIntType
        DataType tiRes4 =
                SchemaMergingUtils.merge(tiSource, biTarget, highestFieldId, true, false, true);
        assertThat(tiRes4 instanceof BigIntType).isTrue();
        // TinyIntType -> FloatType
        DataType tiRes5 =
                SchemaMergingUtils.merge(tiSource, fTarget, highestFieldId, true, false, true);
        assertThat(tiRes5 instanceof FloatType).isTrue();
        // TinyIntType -> DoubleType
        DataType tiRes6 =
                SchemaMergingUtils.merge(tiSource, dTarget, highestFieldId, true, false, true);
        assertThat(tiRes6 instanceof DoubleType).isTrue();
        // TinyIntType -> DecimalType
        DataType tiRes7 =
                SchemaMergingUtils.merge(tiSource, dcmTarget, highestFieldId, true, false, true);
        assertThat(tiRes7 instanceof DecimalType).isTrue();
        // TinyIntType -> BooleanType
        assertThatThrownBy(
                        () ->
                                SchemaMergingUtils.merge(
                                        tiSource, bTarget, highestFieldId, true, false, true))
                .isInstanceOf(UnsupportedOperationException.class);

        // TinyIntType -> BooleanType with allowExplicitCast = true
        DataType tiRes8 =
                SchemaMergingUtils.merge(tiSource, bTarget, highestFieldId, true, true, true);
        assertThat(tiRes8 instanceof BooleanType).isTrue();

        // SmallIntType
        DataType siRes1 =
                SchemaMergingUtils.merge(siSource, siTarget, highestFieldId, true, false, true);
        assertThat(siRes1 instanceof SmallIntType).isTrue();
        // SmallIntType -> TinyIntType
        assertThatThrownBy(
                        () ->
                                SchemaMergingUtils.merge(
                                        siSource, tiTarget, highestFieldId, true, false, true))
                .isInstanceOf(UnsupportedOperationException.class);
        // SmallIntType -> TinyIntType with allowExplicitCast = true
        DataType siRes2 =
                SchemaMergingUtils.merge(siSource, tiTarget, highestFieldId, true, true, true);
        assertThat(siRes2 instanceof TinyIntType).isTrue();
        // SmallIntType -> IntType
        DataType siRes3 =
                SchemaMergingUtils.merge(siSource, iTarget, highestFieldId, true, false, true);
        assertThat(siRes3 instanceof IntType).isTrue();
        // SmallIntType -> BigIntType
        DataType siRes4 =
                SchemaMergingUtils.merge(siSource, biTarget, highestFieldId, true, false, true);
        assertThat(siRes4 instanceof BigIntType).isTrue();
        // SmallIntType -> FloatType
        DataType siRes5 =
                SchemaMergingUtils.merge(siSource, fTarget, highestFieldId, true, false, true);
        assertThat(siRes5 instanceof FloatType).isTrue();
        // SmallIntType -> DoubleType
        DataType siRes6 =
                SchemaMergingUtils.merge(siSource, dTarget, highestFieldId, true, false, true);
        assertThat(siRes6 instanceof DoubleType).isTrue();
        // SmallIntType -> DecimalType
        DataType siRes7 =
                SchemaMergingUtils.merge(siSource, dcmTarget, highestFieldId, true, false, true);
        assertThat(siRes7 instanceof DecimalType).isTrue();

        // IntType
        DataType iRes1 =
                SchemaMergingUtils.merge(iSource, iTarget, highestFieldId, true, false, true);
        assertThat(iRes1 instanceof IntType).isTrue();
        // IntType -> TinyIntType
        assertThatThrownBy(
                        () ->
                                SchemaMergingUtils.merge(
                                        iSource, tiTarget, highestFieldId, true, false, true))
                .isInstanceOf(UnsupportedOperationException.class);
        // IntType -> TinyIntType with allowExplicitCast = true
        DataType iRes2 =
                SchemaMergingUtils.merge(iSource, tiTarget, highestFieldId, true, true, true);
        assertThat(iRes2 instanceof TinyIntType).isTrue();
        // IntType -> SmallIntType
        assertThatThrownBy(
                        () ->
                                SchemaMergingUtils.merge(
                                        iSource, siTarget, highestFieldId, true, false, true))
                .isInstanceOf(UnsupportedOperationException.class);
        // IntType -> SmallIntType with allowExplicitCast = true
        DataType iRes3 =
                SchemaMergingUtils.merge(iSource, siTarget, highestFieldId, true, true, true);
        assertThat(iRes3 instanceof SmallIntType).isTrue();
        // IntType -> BigIntType
        DataType iRes4 =
                SchemaMergingUtils.merge(iSource, biTarget, highestFieldId, true, false, true);
        assertThat(iRes4 instanceof BigIntType).isTrue();
        // IntType -> FloatType
        DataType iRes5 =
                SchemaMergingUtils.merge(iSource, fTarget, highestFieldId, true, false, true);
        assertThat(iRes5 instanceof FloatType).isTrue();
        // IntType -> DoubleType
        DataType iRes6 =
                SchemaMergingUtils.merge(iSource, dTarget, highestFieldId, true, false, true);
        assertThat(iRes6 instanceof DoubleType).isTrue();
        // IntType -> DecimalType
        DataType iRes7 =
                SchemaMergingUtils.merge(iSource, dcmTarget, highestFieldId, true, false, true);
        assertThat(iRes7 instanceof DecimalType).isTrue();

        // BigIntType
        DataType biRes1 =
                SchemaMergingUtils.merge(biSource, biTarget, highestFieldId, true, false, true);
        assertThat(biRes1 instanceof BigIntType).isTrue();
        // BigIntType -> TinyIntType
        assertThatThrownBy(
                        () ->
                                SchemaMergingUtils.merge(
                                        biSource, tiTarget, highestFieldId, true, false, true))
                .isInstanceOf(UnsupportedOperationException.class);
        // BigIntType -> TinyIntType with allowExplicitCast = true
        DataType biRes2 =
                SchemaMergingUtils.merge(biSource, tiTarget, highestFieldId, true, true, true);
        assertThat(biRes2 instanceof TinyIntType).isTrue();
        // BigIntType -> SmallIntType
        assertThatThrownBy(
                        () ->
                                SchemaMergingUtils.merge(
                                        biSource, siTarget, highestFieldId, true, false, true))
                .isInstanceOf(UnsupportedOperationException.class);
        // BigIntType -> SmallIntType with allowExplicitCast = true
        DataType biRes3 =
                SchemaMergingUtils.merge(biSource, siTarget, highestFieldId, true, true, true);
        assertThat(biRes3 instanceof SmallIntType).isTrue();
        // BigIntType -> IntType
        assertThatThrownBy(
                        () ->
                                SchemaMergingUtils.merge(
                                        biSource, iTarget, highestFieldId, true, false, true))
                .isInstanceOf(UnsupportedOperationException.class);
        // BigIntType -> IntType with allowExplicitCast = true
        DataType biRes4 =
                SchemaMergingUtils.merge(biSource, iTarget, highestFieldId, true, true, true);
        assertThat(biRes4 instanceof IntType).isTrue();
        // BigIntType -> FloatType
        DataType biRes5 =
                SchemaMergingUtils.merge(biSource, fTarget, highestFieldId, true, false, true);
        assertThat(biRes5 instanceof FloatType).isTrue();
        // BigIntType -> DoubleType
        DataType biRes6 =
                SchemaMergingUtils.merge(biSource, dTarget, highestFieldId, true, false, true);
        assertThat(biRes6 instanceof DoubleType).isTrue();
        // BigIntType -> DecimalType
        DataType biRes7 =
                SchemaMergingUtils.merge(biSource, dcmTarget, highestFieldId, true, false, true);
        assertThat(biRes7 instanceof DecimalType).isTrue();

        // FloatType
        DataType fRes1 =
                SchemaMergingUtils.merge(fSource, fTarget, highestFieldId, true, false, true);
        assertThat(fRes1 instanceof FloatType).isTrue();
        // FloatType -> TinyIntType
        assertThatThrownBy(
                        () ->
                                SchemaMergingUtils.merge(
                                        fSource, tiTarget, highestFieldId, true, false, true))
                .isInstanceOf(UnsupportedOperationException.class);
        // FloatType -> TinyIntType with allowExplicitCast = true
        DataType fRes2 =
                SchemaMergingUtils.merge(fSource, tiTarget, highestFieldId, true, true, true);
        assertThat(fRes2 instanceof TinyIntType).isTrue();
        // FloatType -> SmallIntType
        assertThatThrownBy(
                        () ->
                                SchemaMergingUtils.merge(
                                        fSource, siTarget, highestFieldId, true, false, true))
                .isInstanceOf(UnsupportedOperationException.class);
        // FloatType -> IntType
        assertThatThrownBy(
                        () ->
                                SchemaMergingUtils.merge(
                                        fSource, iTarget, highestFieldId, true, false, true))
                .isInstanceOf(UnsupportedOperationException.class);
        // FloatType -> IntType with allowExplicitCast = true
        DataType fRes4 =
                SchemaMergingUtils.merge(fSource, iTarget, highestFieldId, true, true, true);
        assertThat(fRes4 instanceof IntType).isTrue();
        // FloatType -> BigIntType
        assertThatThrownBy(
                        () ->
                                SchemaMergingUtils.merge(
                                        fSource, biTarget, highestFieldId, true, false, true))
                .isInstanceOf(UnsupportedOperationException.class);
        // FloatType -> DoubleType
        DataType fRes6 =
                SchemaMergingUtils.merge(fSource, dTarget, highestFieldId, true, false, true);
        assertThat(fRes6 instanceof DoubleType).isTrue();
        // FloatType -> DecimalType
        DataType fRes7 =
                SchemaMergingUtils.merge(fSource, dcmTarget, highestFieldId, true, false, true);
        assertThat(fRes7 instanceof DecimalType).isTrue();

        // DoubleType
        DataType dRes1 =
                SchemaMergingUtils.merge(dSource, dTarget, highestFieldId, true, false, true);
        assertThat(dRes1 instanceof DoubleType).isTrue();
        // DoubleType -> TinyIntType
        assertThatThrownBy(
                        () ->
                                SchemaMergingUtils.merge(
                                        dSource, tiTarget, highestFieldId, true, false, true))
                .isInstanceOf(UnsupportedOperationException.class);
        // DoubleType -> SmallIntType
        assertThatThrownBy(
                        () ->
                                SchemaMergingUtils.merge(
                                        dSource, siTarget, highestFieldId, true, false, true))
                .isInstanceOf(UnsupportedOperationException.class);
        // DoubleType -> SmallIntType with allowExplicitCast = true
        DataType dRes3 =
                SchemaMergingUtils.merge(dSource, siTarget, highestFieldId, true, true, true);
        assertThat(dRes3 instanceof SmallIntType).isTrue();
        // DoubleType -> IntType
        assertThatThrownBy(
                        () ->
                                SchemaMergingUtils.merge(
                                        dSource, iTarget, highestFieldId, true, false, true))
                .isInstanceOf(UnsupportedOperationException.class);
        // DoubleType -> BigIntType
        assertThatThrownBy(
                        () ->
                                SchemaMergingUtils.merge(
                                        dSource, biTarget, highestFieldId, true, false, true))
                .isInstanceOf(UnsupportedOperationException.class);
        // DoubleType -> BigIntType with allowExplicitCast = true
        DataType dRes5 =
                SchemaMergingUtils.merge(dSource, biTarget, highestFieldId, true, true, true);
        assertThat(dRes5 instanceof BigIntType).isTrue();
        // DoubleType -> FloatType
        assertThatThrownBy(
                        () ->
                                SchemaMergingUtils.merge(
                                        dSource, fTarget, highestFieldId, true, false, true))
                .isInstanceOf(UnsupportedOperationException.class);
        // DoubleType -> DecimalType
        DataType dRes7 =
                SchemaMergingUtils.merge(dSource, dcmTarget, highestFieldId, true, false, true);
        assertThat(dRes7 instanceof DecimalType).isTrue();
    }
}
