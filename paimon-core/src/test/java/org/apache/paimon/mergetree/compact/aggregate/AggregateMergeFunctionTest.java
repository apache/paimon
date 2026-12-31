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
import org.apache.paimon.mergetree.compact.MergeFunction;
import org.apache.paimon.options.Options;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowKind;
import org.apache.paimon.types.RowType;

import org.junit.jupiter.api.Test;

import java.util.Collections;

import static org.apache.paimon.CoreOptions.FIELDS_DEFAULT_AGG_FUNC;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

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
    void testUpdateAfterRemovingDeleteStartsFresh() {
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
        aggregateFunction.add(deleteValue(1, 10, 10, 1));
        aggregateFunction.add(
                new KeyValue()
                        .replace(
                                GenericRow.of(1),
                                RowKind.UPDATE_AFTER,
                                GenericRow.of(1, 3, null, 7)));
        KeyValue result = aggregateFunction.getResult();
        assertThat(result.valueKind()).isEqualTo(RowKind.INSERT);
        assertThat(result.value()).isEqualTo(GenericRow.of(1, 3, null, 7));
    }

    @Test
    void testStatefulAggregatorsResetAfterRemovingDelete() {
        Options options = new Options();
        options.set("fields.a.aggregate-function", "listagg");
        options.set("fields.b.aggregate-function", "collect");
        options.set("aggregation.remove-record-on-delete", "true");
        MergeFunction<KeyValue> aggregateFunction =
                AggregateMergeFunction.factory(
                                options,
                                RowType.builder()
                                        .fields(
                                                new DataType[] {
                                                    DataTypes.INT().notNull(),
                                                    DataTypes.STRING(),
                                                    DataTypes.ARRAY(DataTypes.INT())
                                                },
                                                new String[] {"k", "a", "b"})
                                        .build(),
                                Collections.singletonList("k"))
                        .create();
        aggregateFunction.reset();

        aggregateFunction.add(
                new KeyValue()
                        .replace(
                                GenericRow.of(1),
                                RowKind.INSERT,
                                GenericRow.of(
                                        1,
                                        BinaryString.fromString("old"),
                                        new GenericArray(new Object[] {1, 2}))));
        aggregateFunction.add(
                new KeyValue()
                        .replace(
                                GenericRow.of(1),
                                RowKind.DELETE,
                                GenericRow.of(
                                        1,
                                        BinaryString.fromString("old"),
                                        new GenericArray(new Object[] {1, 2}))));
        aggregateFunction.add(
                new KeyValue()
                        .replace(
                                GenericRow.of(1),
                                RowKind.INSERT,
                                GenericRow.of(
                                        1,
                                        BinaryString.fromString("new"),
                                        new GenericArray(new Object[] {3}))));

        KeyValue result = aggregateFunction.getResult();
        assertThat(result.valueKind()).isEqualTo(RowKind.INSERT);
        assertThat(result.value())
                .isEqualTo(
                        GenericRow.of(
                                1,
                                BinaryString.fromString("new"),
                                new GenericArray(new Object[] {3})));
    }

    @Test
    void testInitRowThrowsOnNullForNonNullableFieldOnDelete() {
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
                                                    DataTypes.INT()
                                                },
                                                new String[] {"k", "a", "b"})
                                        .build(),
                                Collections.singletonList("k"))
                        .create();
        aggregateFunction.reset();

        aggregateFunction.add(value(1, 3, 5));
        assertThatThrownBy(() -> aggregateFunction.add(deleteValue(1, null, 5)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Field 1 can not be null");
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
