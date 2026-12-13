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

package org.apache.paimon.mergetree.compact.aggregate;

import org.apache.paimon.KeyValue;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericArray;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalArray;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.serializer.InternalRowSerializer;
import org.apache.paimon.mergetree.compact.MergeFunction;
import org.apache.paimon.mergetree.compact.MergeFunctionFactory;
import org.apache.paimon.options.Options;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowKind;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.InternalRowUtils;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.apache.paimon.CoreOptions.FIELDS_DEFAULT_AGG_FUNC;
import static org.assertj.core.api.Assertions.assertThat;

/** Test for aggregate merge function. */
class AggregateMergeFunctionTest {

    @Test
    void testDefaultAggFunc() {
        Options options = new Options();
        options.set(FIELDS_DEFAULT_AGG_FUNC, "first_non_null_value");
        options.set("fields.b.aggregate-function", "sum");
        MergeFunction<KeyValue> aggregateFunction =
                AggregateMergeFunction.factory(
                                options,
                                RowType.builder()
                                        .fields(
                                                new DataType[] {
                                                    DataTypes.INT(),
                                                    DataTypes.INT(),
                                                    DataTypes.INT(),
                                                    DataTypes.INT(),
                                                    DataTypes.INT()
                                                },
                                                new String[] {"k", "a", "b", "c", "d"})
                                        .build(),
                                Collections.singletonList("k"))
                        .create();
        aggregateFunction.reset();

        aggregateFunction.add(value(1, null, 1, 1, 1));
        aggregateFunction.add(value(1, 2, null, 2, 2));
        aggregateFunction.add(value(1, 3, 3, null, 3));
        aggregateFunction.add(value(1, 4, 4, 4, null));
        aggregateFunction.add(value(1, 5, 5, 5, 5));
        assertThat(aggregateFunction.getResult().value()).isEqualTo(GenericRow.of(1, 2, 13, 1, 1));
    }

    @Test
    void tesListAggFunc() {
        Options options = new Options();
        options.set("fields.a.aggregate-function", "listagg");
        options.set("fields.b.aggregate-function", "listagg");
        options.set("fields.b.list-agg-delimiter", "-");
        options.set("fields.d.aggregate-function", "listagg");
        options.set("fields.d.list-agg-delimiter", "/");

        MergeFunction<KeyValue> aggregateFunction =
                AggregateMergeFunction.factory(
                                options,
                                RowType.builder()
                                        .fields(
                                                new DataType[] {
                                                    DataTypes.INT(),
                                                    DataTypes.STRING(),
                                                    DataTypes.STRING(),
                                                    DataTypes.INT(),
                                                    DataTypes.STRING()
                                                },
                                                new String[] {"k", "a", "b", "c", "d"})
                                        .build(),
                                Collections.singletonList("k"))
                        .create();
        aggregateFunction.reset();

        aggregateFunction.add(
                value(
                        1,
                        BinaryString.fromString("1"),
                        BinaryString.fromString("1"),
                        1,
                        BinaryString.fromString("1")));
        aggregateFunction.add(
                value(
                        1,
                        BinaryString.fromString("2"),
                        BinaryString.fromString("2"),
                        2,
                        BinaryString.fromString("2")));
        aggregateFunction.add(
                value(
                        1,
                        BinaryString.fromString("3"),
                        BinaryString.fromString("3"),
                        3,
                        BinaryString.fromString("3")));
        aggregateFunction.add(
                value(
                        1,
                        BinaryString.fromString("4"),
                        BinaryString.fromString("4"),
                        4,
                        BinaryString.fromString("4")));
        aggregateFunction.add(
                value(
                        1,
                        BinaryString.fromString("5"),
                        BinaryString.fromString("5"),
                        5,
                        BinaryString.fromString("5")));
        assertThat(aggregateFunction.getResult().value())
                .isEqualTo(
                        GenericRow.of(
                                1,
                                BinaryString.fromString("1,2,3,4,5"),
                                BinaryString.fromString("1-2-3-4-5"),
                                5,
                                BinaryString.fromString("1/2/3/4/5")));
    }

    @Test
    void testInitRowWithNullableFieldOnDelete() {
        Options options = new Options();
        options.set(FIELDS_DEFAULT_AGG_FUNC, "sum");
        options.set("aggregation.remove-record-on-delete", "true");
        MergeFunction<KeyValue> aggregateFunction =
                AggregateMergeFunction.factory(
                                options,
                                RowType.builder()
                                        .fields(
                                                new DataType[] {
                                                    DataTypes.INT().notNull(),
                                                    DataTypes.INT().notNull(),
                                                    DataTypes.INT(),
                                                    DataTypes.INT()
                                                },
                                                new String[] {"k", "a", "b", "c"})
                                        .build(),
                                Collections.singletonList("k"))
                        .create();
        aggregateFunction.reset();

        // insert some data first
        aggregateFunction.add(value(1, 0, 0, 5));
        // send a DELETE with nullable field as null, triggers initRow
        aggregateFunction.add(deleteValue(1, 2, 2, null));
        // after delete with removeRecordOnDelete, row is re-initialized via initRow
        assertThat(aggregateFunction.getResult().value()).isEqualTo(GenericRow.of(1, 2, 2, null));
    }

    @Test
    void testRetractNullFieldKeepsAccumulator() {
        Options options = new Options();
        options.set("fields.a.aggregate-function", "sum");
        options.set("fields.b.aggregate-function", "product");
        options.set("fields.c.aggregate-function", "last_non_null_value");
        options.set("fields.d.aggregate-function", "sum");
        MergeFunction<KeyValue> aggregateFunction =
                AggregateMergeFunction.factory(
                                options,
                                RowType.builder()
                                        .fields(
                                                new DataType[] {
                                                    DataTypes.INT(),
                                                    DataTypes.INT(),
                                                    DataTypes.INT(),
                                                    DataTypes.INT(),
                                                    DataTypes.INT()
                                                },
                                                new String[] {"k", "a", "b", "c", "d"})
                                        .build(),
                                Collections.singletonList("k"))
                        .create();
        aggregateFunction.reset();

        aggregateFunction.add(value(1, 5, 5, 5, 5));
        // retracting a null field must not change its accumulated value
        aggregateFunction.add(deleteValue(1, null, null, null, 2));
        assertThat(aggregateFunction.getResult().value()).isEqualTo(GenericRow.of(1, 5, 5, 5, 3));
    }

    @Test
    void testInsertAfterRemovingDeleteStartsFresh() {
        Options options = new Options();
        options.set(FIELDS_DEFAULT_AGG_FUNC, "sum");
        options.set("fields.c.aggregate-function", "first_value");
        options.set("aggregation.remove-record-on-delete", "true");
        MergeFunction<KeyValue> aggregateFunction =
                AggregateMergeFunction.factory(
                                options,
                                RowType.builder()
                                        .fields(
                                                new DataType[] {
                                                    DataTypes.INT().notNull(),
                                                    DataTypes.INT(),
                                                    DataTypes.INT(),
                                                    DataTypes.INT()
                                                },
                                                new String[] {"k", "a", "b", "c"})
                                        .build(),
                                Collections.singletonList("k"))
                        .create();
        aggregateFunction.reset();

        aggregateFunction.add(value(1, 10, 10, 1));
        // the delete carries the old image of the record, as a CDC delete does
        aggregateFunction.add(deleteValue(1, 10, 10, 1));
        // the record was removed, so the new records aggregate from scratch
        aggregateFunction.add(value(1, 3, null, 7));
        aggregateFunction.add(value(1, 4, 5, 8));
        KeyValue result = aggregateFunction.getResult();
        assertThat(result.valueKind()).isEqualTo(RowKind.INSERT);
        assertThat(result.value()).isEqualTo(GenericRow.of(1, 7, 5, 7));
    }

    @Test
    void testKeyedNestedUpdateSplitMergePreservesDelete() {
        RowType itemType =
                RowType.of(
                        new DataField(2, "item_id", DataTypes.INT()),
                        new DataField(3, "tag", DataTypes.STRING()));
        RowType valueType =
                RowType.of(
                        new DataField(0, "parent_id", DataTypes.INT().notNull()),
                        new DataField(1, "items", DataTypes.ARRAY(itemType)));

        Options options = new Options();
        options.set("merge-engine", "aggregation");
        options.set("fields.items.aggregate-function", "nested_update");
        options.set("fields.items.nested-key", "item_id");

        MergeFunctionFactory<KeyValue> factory =
                AggregateMergeFunction.factory(
                        options, valueType, Collections.singletonList("parent_id"));

        // 1. Delete before insert in the newer run: merge(+I 10, merge(-D 10, +I 20)) -> [20]
        KeyValue singleMerge =
                mergeNested(
                        factory,
                        nestedKv(1L, RowKind.INSERT, 10, "a"),
                        nestedKv(2L, RowKind.DELETE, 10, "a"),
                        nestedKv(3L, RowKind.INSERT, 20, "b"));
        KeyValue compactedNewerRun =
                mergeNested(
                        factory,
                        nestedKv(2L, RowKind.DELETE, 10, "a"),
                        nestedKv(3L, RowKind.INSERT, 20, "b"));
        KeyValue splitMerge =
                mergeNested(factory, nestedKv(1L, RowKind.INSERT, 10, "a"), compactedNewerRun);
        assertThat(readNestedItems(singleMerge)).containsExactly("20:b");
        assertThat(readNestedItems(splitMerge)).containsExactly("20:b");

        // 2. Insert before delete in the newer run: merge(+I 10, merge(+I 20, -U 10)) -> [20]
        KeyValue compactedInsertThenRetract =
                mergeNested(
                        factory,
                        nestedKv(2L, RowKind.INSERT, 20, "b"),
                        nestedKv(3L, RowKind.UPDATE_BEFORE, 10, "a"));
        assertThat(
                        readNestedItems(
                                mergeNested(
                                        factory,
                                        nestedKv(1L, RowKind.INSERT, 10, "a"),
                                        compactedInsertThenRetract)))
                .containsExactly("20:b");

        // 3. Multi-level split associativity with delete-then-reinsert and insert-then-delete.
        KeyValue s1 =
                mergeNested(
                        factory,
                        nestedKv(1L, RowKind.INSERT, 10, "v1"),
                        nestedKv(2L, RowKind.INSERT, 30, "v1"));
        KeyValue s2 =
                mergeNested(
                        factory,
                        nestedKv(3L, RowKind.DELETE, 10, "v1"),
                        nestedKv(4L, RowKind.INSERT, 10, "v2"),
                        nestedKv(5L, RowKind.INSERT, 40, "v1"));
        KeyValue s3 =
                mergeNested(
                        factory,
                        nestedKv(6L, RowKind.DELETE, 30, "v1"),
                        nestedKv(7L, RowKind.DELETE, 40, "v1"),
                        nestedKv(8L, RowKind.INSERT, 50, "v1"));

        List<String> expected = Arrays.asList("10:v2", "50:v1");
        assertThat(readNestedItems(mergeNested(factory, mergeNested(factory, s1, s2), s3)))
                .isEqualTo(expected);
        assertThat(readNestedItems(mergeNested(factory, s1, mergeNested(factory, s2, s3))))
                .isEqualTo(expected);

        // 4. Single MergeFunction instance with KeyValue.copy(keySer, valSer) preserves tombstones.
        MergeFunction<KeyValue> singleFn = factory.create();
        InternalRowSerializer keySer = new InternalRowSerializer(DataTypes.ROW(DataTypes.INT()));
        InternalRowSerializer valSer = new InternalRowSerializer(valueType);
        KeyValue copiedNewerRun =
                mergeNestedWithCopy(
                        singleFn,
                        keySer,
                        valSer,
                        nestedKv(2L, RowKind.DELETE, 10, "a"),
                        nestedKv(3L, RowKind.INSERT, 20, "b"));
        KeyValue copiedSplitMerge =
                mergeNestedWithCopy(
                        singleFn,
                        keySer,
                        valSer,
                        nestedKv(1L, RowKind.INSERT, 10, "a"),
                        copiedNewerRun);
        assertThat(readNestedItems(copiedSplitMerge)).containsExactly("20:b");

        // 5. GenericRow/GenericArray equality and hashCode match live elements after retraction.
        GenericRow expectedMergedRow =
                GenericRow.of(
                        1,
                        new GenericArray(
                                new Object[] {GenericRow.of(20, BinaryString.fromString("b"))}));
        assertThat(singleMerge.value()).isEqualTo(expectedMergedRow);
        assertThat(expectedMergedRow).isEqualTo(singleMerge.value());
        assertThat(singleMerge.value().hashCode()).isEqualTo(expectedMergedRow.hashCode());
        assertThat(splitMerge.value()).isEqualTo(expectedMergedRow);
        assertThat(expectedMergedRow).isEqualTo(splitMerge.value());

        // 6. Retraction against null accumulator preserves NULL across un-split and split while
        // keeping pending deletes for older records.
        KeyValue nullInsert1 =
                new KeyValue()
                        .replace(GenericRow.of(1), 1L, RowKind.INSERT, GenericRow.of(1, null));
        KeyValue emptyRetract =
                new KeyValue()
                        .replace(
                                GenericRow.of(1),
                                2L,
                                RowKind.UPDATE_BEFORE,
                                GenericRow.of(1, new GenericArray(new Object[0])));
        KeyValue nullUpdate =
                new KeyValue()
                        .replace(
                                GenericRow.of(1), 3L, RowKind.UPDATE_AFTER, GenericRow.of(1, null));
        assertThat(mergeNested(factory, nullInsert1, emptyRetract, nullUpdate).value().isNullAt(1))
                .isTrue();
        assertThat(
                        mergeNested(
                                        factory,
                                        nullInsert1,
                                        mergeNested(factory, emptyRetract, nullUpdate))
                                .value()
                                .isNullAt(1))
                .isTrue();

        GenericRow expectedNullRow = GenericRow.of(1, null);
        KeyValue nonEmptyRetract = nestedKv(2L, RowKind.UPDATE_BEFORE, 20, "A");

        KeyValue singleNullRetract = mergeNested(factory, nullInsert1, nonEmptyRetract, nullUpdate);
        assertThat(singleNullRetract.value().isNullAt(1)).isTrue();
        assertThat(singleNullRetract.value().getArray(1)).isNull();
        assertThat(singleNullRetract.value()).isEqualTo(expectedNullRow);
        assertThat(expectedNullRow).isEqualTo(singleNullRetract.value());
        assertThat(singleNullRetract.value().hashCode()).isEqualTo(expectedNullRow.hashCode());

        KeyValue splitNullRetract = mergeNested(factory, nonEmptyRetract, nullUpdate);
        assertThat(splitNullRetract.value().isNullAt(1)).isTrue();
        assertThat(splitNullRetract.value().getArray(1)).isNull();
        assertThat(splitNullRetract.value()).isEqualTo(expectedNullRow);
        assertThat(expectedNullRow).isEqualTo(splitNullRetract.value());
        assertThat(splitNullRetract.value().hashCode()).isEqualTo(expectedNullRow.hashCode());

        KeyValue copiedSplitNullRetract = splitNullRetract.copy(keySer, valSer);
        assertThat(copiedSplitNullRetract.value().isNullAt(1)).isTrue();
        assertThat(copiedSplitNullRetract.value()).isEqualTo(expectedNullRow);

        KeyValue utilsCopiedSplitNullRetract =
                new KeyValue()
                        .replace(
                                InternalRowUtils.copyInternalRow(
                                        splitNullRetract.key(), DataTypes.ROW(DataTypes.INT())),
                                splitNullRetract.sequenceNumber(),
                                splitNullRetract.valueKind(),
                                InternalRowUtils.copyInternalRow(
                                        splitNullRetract.value(), valueType));
        assertThat(utilsCopiedSplitNullRetract.value().isNullAt(1)).isTrue();
        assertThat(utilsCopiedSplitNullRetract.value()).isEqualTo(expectedNullRow);

        KeyValue finalNullFromSplit = mergeNested(factory, nullInsert1, splitNullRetract);
        assertThat(finalNullFromSplit.value().isNullAt(1)).isTrue();
        assertThat(finalNullFromSplit.value()).isEqualTo(expectedNullRow);
        assertThat(mergeNested(factory, nullInsert1, copiedSplitNullRetract).value().isNullAt(1))
                .isTrue();
        assertThat(
                        mergeNested(factory, nullInsert1, utilsCopiedSplitNullRetract)
                                .value()
                                .isNullAt(1))
                .isTrue();

        // Pending delete {20} on the null-valued split summary still retracts 20 from older rows.
        KeyValue olderTwoItems =
                new KeyValue()
                        .replace(
                                GenericRow.of(1),
                                0L,
                                RowKind.INSERT,
                                GenericRow.of(
                                        1,
                                        new GenericArray(
                                                new Object[] {
                                                    GenericRow.of(20, BinaryString.fromString("A")),
                                                    GenericRow.of(30, BinaryString.fromString("B"))
                                                })));
        assertThat(readNestedItems(mergeNested(factory, olderTwoItems, splitNullRetract)))
                .containsExactly("30:B");
        assertThat(readNestedItems(mergeNested(factory, olderTwoItems, copiedSplitNullRetract)))
                .containsExactly("30:B");
        assertThat(
                        readNestedItems(
                                mergeNested(factory, olderTwoItems, utilsCopiedSplitNullRetract)))
                .containsExactly("30:B");

        // Non-null older row whose only element is retracted becomes empty array [], not NULL.
        KeyValue olderSingleItem = nestedKv(0L, RowKind.INSERT, 20, "A");
        KeyValue emptiedRow = mergeNested(factory, olderSingleItem, copiedSplitNullRetract);
        assertThat(emptiedRow.value().isNullAt(1)).isFalse();
        assertThat(emptiedRow.value().getArray(1).size()).isEqualTo(0);
    }

    private KeyValue mergeNestedWithCopy(
            MergeFunction<KeyValue> fn,
            InternalRowSerializer keySer,
            InternalRowSerializer valSer,
            KeyValue... kvs) {
        fn.reset();
        for (KeyValue kv : kvs) {
            fn.add(kv);
        }
        return fn.getResult().copy(keySer, valSer);
    }

    private KeyValue mergeNested(MergeFunctionFactory<KeyValue> factory, KeyValue... kvs) {
        MergeFunction<KeyValue> fn = factory.create();
        fn.reset();
        for (KeyValue kv : kvs) {
            fn.add(kv);
        }
        return fn.getResult();
    }

    private KeyValue nestedKv(long seq, RowKind kind, int itemId, String tag) {
        InternalArray items =
                new GenericArray(
                        new Object[] {GenericRow.of(itemId, BinaryString.fromString(tag))});
        return new KeyValue().replace(GenericRow.of(1), seq, kind, GenericRow.of(1, items));
    }

    private List<String> readNestedItems(KeyValue kv) {
        InternalArray items = kv.value().getArray(1);
        List<String> result = new ArrayList<>(items.size());
        for (int i = 0; i < items.size(); i++) {
            InternalRow item = items.getRow(i, 2);
            result.add(item.getInt(0) + ":" + item.getString(1));
        }
        Collections.sort(result);
        return result;
    }

    private KeyValue value(Integer... values) {
        return new KeyValue()
                .replace(GenericRow.of(values[0]), RowKind.INSERT, GenericRow.of(values));
    }

    private KeyValue deleteValue(Integer... values) {
        return new KeyValue()
                .replace(GenericRow.of(values[0]), RowKind.DELETE, GenericRow.of(values));
    }

    private KeyValue value(
            Integer value1,
            BinaryString value2,
            BinaryString value3,
            Integer value4,
            BinaryString value5) {
        return new KeyValue()
                .replace(
                        GenericRow.of(value1),
                        RowKind.INSERT,
                        GenericRow.of(value1, value2, value3, value4, value5));
    }
}
