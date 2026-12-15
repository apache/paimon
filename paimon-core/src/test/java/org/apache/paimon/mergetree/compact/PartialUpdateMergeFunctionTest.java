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

package org.apache.paimon.mergetree.compact;

import org.apache.paimon.KeyValue;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.Blob;
import org.apache.paimon.data.GenericArray;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalArray;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.options.Options;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowKind;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.InternalRowUtils;
import org.apache.paimon.utils.ProjectedRow;

import org.apache.paimon.shade.guava30.com.google.common.collect.ImmutableList;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.apache.paimon.CoreOptions.FIELDS_DEFAULT_AGG_FUNC;
import static org.apache.paimon.testutils.assertj.PaimonAssertions.anyCauseMatches;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Test for {@link PartialUpdateMergeFunction}. */
public class PartialUpdateMergeFunctionTest {

    private long sequence = 0;

    @Test
    public void testUpdateNonNull() {
        Options options = new Options();
        RowType rowType =
                RowType.of(
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT());
        MergeFunction<KeyValue> func =
                PartialUpdateMergeFunction.factory(options, rowType, ImmutableList.of("f0"))
                        .create();
        func.reset();
        add(func, 1, 1, 1, 1, 1, 1, 1);
        add(func, 1, 2, 2, 2, 2, 2, null);
        validate(func, 1, 2, 2, 2, 2, 2, 1);
    }

    @Test
    public void testSequenceGroup() {
        Options options = new Options();
        options.set("fields.f3.sequence-group", "f1,f2");
        options.set("fields.f6.sequence-group", "f4,f5");
        RowType rowType =
                RowType.of(
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT());
        MergeFunction<KeyValue> func =
                PartialUpdateMergeFunction.factory(options, rowType, ImmutableList.of("f0"))
                        .create();
        func.reset();
        add(func, 1, 1, 1, 1, 1, 1, 1);
        add(func, 1, 2, 2, 2, 2, 2, null);
        validate(func, 1, 2, 2, 2, 1, 1, 1);
        add(func, 1, 3, 3, 1, 3, 3, 3);
        validate(func, 1, 2, 2, 2, 3, 3, 3);

        // delete
        add(func, RowKind.DELETE, 1, 1, 1, 3, 1, 1, null);
        validate(func, 1, null, null, 3, 3, 3, 3);
        add(func, RowKind.DELETE, 1, 1, 1, 3, 1, 1, 4);
        validate(func, 1, null, null, 3, null, null, 4);
        add(func, 1, 4, 4, 4, 5, 5, 5);
        validate(func, 1, 4, 4, 4, 5, 5, 5);
        add(func, RowKind.DELETE, 1, 1, 1, 6, 1, 1, 6);
        validate(func, 1, null, null, 6, null, null, 6);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testSequenceGroupSortOrder(boolean explicitAscendingOrder) {
        Options options = new Options();
        options.set("fields.f2.sequence-group", "f1");
        if (explicitAscendingOrder) {
            options.set("fields.f2.sequence-group.sort-order", "ascending");
        }
        options.set("fields.f4.sequence-group", "f3");
        options.set("fields.f4.sequence-group.sort-order", "descending");
        RowType rowType =
                RowType.of(
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT());
        MergeFunction<KeyValue> func =
                PartialUpdateMergeFunction.factory(options, rowType, ImmutableList.of("f0"))
                        .create();
        func.reset();
        add(func, 1, 100, 10, 200, 10);
        add(func, 1, 50, 5, 50, 5);
        add(func, 1, 70, 7, 70, 7);
        validate(func, 1, 100, 10, 50, 5);
        // Equal ascending values are accepted while a null descending value skips its group.
        add(func, 1, 101, 10, 999, null);
        validate(func, 1, 101, 10, 50, 5);
        // An equal ascending value also replaces a protected field with null.
        add(func, 1, null, 10, 999, null);
        validate(func, 1, null, 10, 50, 5);
        // A higher-precedence ascending value is accepted while a null descending value skips.
        add(func, 1, 110, 11, 999, null);
        validate(func, 1, 110, 11, 50, 5);
        // A null ascending value skips its group while an equal descending value is accepted.
        add(func, 1, 999, null, 30, 5);
        validate(func, 1, 110, 11, 30, 5);
        // An equal descending value also replaces a protected field with null.
        add(func, 1, 999, null, null, 5);
        validate(func, 1, 110, 11, null, 5);
        // A null ascending value skips its group while a smaller descending value is accepted.
        add(func, 1, 999, null, 31, 4);
        validate(func, 1, 110, 11, 31, 4);
        // Null ordering values in both groups leave both groups unchanged.
        add(func, 1, 999, null, 999, null);
        validate(func, 1, 110, 11, 31, 4);
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "ascending", "descending"})
    public void testRowSequenceGroupSortOrder(String sortOrder) {
        Options options = new Options();
        options.set("fields.f2.sequence-group", "f1");
        if (!sortOrder.isEmpty()) {
            options.set("fields.f2.sequence-group.sort-order", sortOrder);
        }
        RowType rowType =
                RowType.of(
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.ROW(DataTypes.FIELD(3, "version", DataTypes.INT())));
        MergeFunction<KeyValue> func =
                PartialUpdateMergeFunction.factory(options, rowType, ImmutableList.of("f0"))
                        .create();
        GenericRow nullVersion = GenericRow.of((Object) null);
        boolean ascending = sortOrder.isEmpty() || "ascending".equals(sortOrder);
        GenericRow winningSequence = ascending ? GenericRow.of(20) : nullVersion;
        GenericRow[] records = {
            GenericRow.of(1, 100, null),
            GenericRow.of(1, 10, GenericRow.of(10)),
            GenericRow.of(1, 5, GenericRow.of(5)),
            GenericRow.of(1, 99, nullVersion),
            GenericRow.of(1, 20, GenericRow.of(20)),
            GenericRow.of(1, 200, null),
            GenericRow.of(1, 21, winningSequence),
            GenericRow.of(1, null, winningSequence)
        };
        // A top-level null skips the group. ROW(NULL) participates in comparison and is smaller
        // than ROW(5), so descending order prefers it. Equal ROW values still replace the payload,
        // including with null.
        GenericRow[] expected = {
            GenericRow.of(1, null, null),
            GenericRow.of(1, 10, GenericRow.of(10)),
            ascending
                    ? GenericRow.of(1, 10, GenericRow.of(10))
                    : GenericRow.of(1, 5, GenericRow.of(5)),
            ascending ? GenericRow.of(1, 10, GenericRow.of(10)) : GenericRow.of(1, 99, nullVersion),
            ascending ? GenericRow.of(1, 20, GenericRow.of(20)) : GenericRow.of(1, 99, nullVersion),
            ascending ? GenericRow.of(1, 20, GenericRow.of(20)) : GenericRow.of(1, 99, nullVersion),
            GenericRow.of(1, 21, winningSequence),
            GenericRow.of(1, null, winningSequence)
        };
        func.reset();
        for (int i = 0; i < records.length; i++) {
            func.add(
                    new KeyValue()
                            .replace(GenericRow.of(1), sequence++, RowKind.INSERT, records[i]));
            assertThat(func.getResult().value())
                    .as("Sort order: %s, input: %s", sortOrder, records[i])
                    .isEqualTo(expected[i]);
        }
    }

    @Test
    public void testDescendingMultiFieldSequenceGroup() {
        Options options = new Options();
        options.set("fields.f2,f3.sequence-group", "f1");
        options.set("fields.f2,f3.sequence-group.sort-order", "descending");
        RowType rowType =
                RowType.of(DataTypes.INT(), DataTypes.INT(), DataTypes.INT(), DataTypes.INT());
        MergeFunction<KeyValue> func =
                PartialUpdateMergeFunction.factory(options, rowType, ImmutableList.of("f0"))
                        .create();
        func.reset();
        add(func, 1, 100, 10, 10);
        add(func, 1, 200, 10, 5);
        add(func, 1, 300, 11, 0);
        validate(func, 1, 200, 10, 5);
        // With equal first ordering values, a null second value has lower precedence.
        add(func, 1, 400, 10, null);
        validate(func, 1, 200, 10, 5);
        // In descending order, a smaller first value has higher precedence, even when the second
        // value is null.
        add(func, 1, 600, 9, null);
        validate(func, 1, 600, 9, null);
        // An all-null ordering tuple skips the group.
        add(func, 1, 500, null, null);
        validate(func, 1, 600, 9, null);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testDescendingSequenceGroupProjectionAndDelete(boolean project) {
        Options options = new Options();
        options.set("fields.f2.sequence-group", "f1");
        options.set("fields.f2.sequence-group.sort-order", "descending");
        RowType rowType =
                RowType.of(DataTypes.INT(), DataTypes.INT(), DataTypes.INT(), DataTypes.INT());
        MergeFunctionFactory<KeyValue> factory =
                PartialUpdateMergeFunction.factory(options, rowType, ImmutableList.of("f0"));
        // Only request payload and key: adjustReadType must restore the ordering field.
        RowType readType = project ? factory.adjustReadType(rowType.project("f1", "f0")) : rowType;
        MergeFunction<KeyValue> func = project ? factory.create(readType) : factory.create();
        ProjectedRow projection = ProjectedRow.from(readType, rowType);
        GenericRow[] records = {
            GenericRow.of(1, 100, 10, 0), GenericRow.of(1, 50, 5, 0),
            GenericRow.of(1, 99, 7, 0), GenericRow.of(1, 99, 4, 0)
        };
        RowKind[] kinds = {RowKind.INSERT, RowKind.INSERT, RowKind.DELETE, RowKind.DELETE};
        GenericRow[] expected = {
            GenericRow.of(1, 100, 10, 0), GenericRow.of(1, 50, 5, 0),
            GenericRow.of(1, 50, 5, 0), GenericRow.of(1, null, 4, 0)
        };
        func.reset();
        for (int i = 0; i < records.length; i++) {
            func.add(
                    new KeyValue()
                            .replace(
                                    GenericRow.of(1),
                                    sequence++,
                                    kinds[i],
                                    projection.replaceRow(records[i])));
            assertThat(
                            InternalRowUtils.equals(
                                    func.getResult().value(),
                                    projection.replaceRow(expected[i]),
                                    readType))
                    .as("Projected: %s, input: %s, expected: %s", project, records[i], expected[i])
                    .isTrue();
        }
    }

    @Test
    public void testDescendingSequenceGroupAggregates() {
        Options options = new Options();
        options.set("fields.f3.sequence-group", "f1,f2");
        options.set("fields.f3.sequence-group.sort-order", "descending");
        options.set("fields.f1.aggregate-function", "last_non_null_value");
        options.set("fields.f2.aggregate-function", "sum");
        RowType rowType =
                RowType.of(DataTypes.INT(), DataTypes.INT(), DataTypes.INT(), DataTypes.INT());
        MergeFunction<KeyValue> func =
                PartialUpdateMergeFunction.factory(options, rowType, ImmutableList.of("f0"))
                        .create();
        func.reset();
        // In descending order, sequence 5 has higher precedence than 10; sum adds both values.
        add(func, 1, 10, 10, 10);
        add(func, 1, 5, 5, 5);
        validate(func, 1, 5, 15, 5);
        // Sequence 7 has lower precedence than 5: last_non_null retains 5, while sum adds 7.
        add(func, 1, 7, 7, 7);
        validate(func, 1, 5, 22, 5);
        // Sequence 3 has higher precedence than 5; last_non_null ignores null while sum adds 3.
        add(func, 1, null, 3, 3);
        validate(func, 1, 5, 25, 3);
        // A null ordering value skips the entire group, including both aggregate contributions.
        add(func, 1, 999, 100, null);
        validate(func, 1, 5, 25, 3);
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "value,id"})
    public void testDescendingSequenceGroupRowDeleteWithProjection(String selectedFields) {
        RowType rowType =
                RowType.builder()
                        .field("id", DataTypes.INT())
                        .field("value", DataTypes.INT())
                        .field("sequence", DataTypes.INT())
                        .build();
        Options options = new Options();
        options.set("fields.sequence.sequence-group", "value");
        options.set("fields.sequence.sequence-group.sort-order", "descending");
        options.set("partial-update.remove-record-on-sequence-group", "sequence");
        MergeFunctionFactory<KeyValue> factory =
                PartialUpdateMergeFunction.factory(options, rowType, ImmutableList.of("id"));
        RowType readType =
                factory.adjustReadType(
                        rowType.project(
                                selectedFields.isEmpty()
                                        ? new String[0]
                                        : selectedFields.split(",")));
        MergeFunction<KeyValue> function = factory.create(readType);
        GenericRow[] records = {
            GenericRow.of(1, 100, 10),
            GenericRow.of(1, 99, 11),
            GenericRow.of(1, 99, 5),
            GenericRow.of(1, 70, 7),
            GenericRow.of(1, 40, 4)
        };
        RowKind[] kinds = {
            RowKind.INSERT, RowKind.DELETE, RowKind.DELETE, RowKind.INSERT, RowKind.UPDATE_AFTER
        };
        RowKind[] expected = {
            RowKind.INSERT, RowKind.INSERT, RowKind.DELETE, RowKind.DELETE, RowKind.INSERT
        };
        GenericRow[] expectedProjectedValues = {
            GenericRow.of(100, 1, 10),
            GenericRow.of(100, 1, 10),
            GenericRow.of(99, 1, 5),
            GenericRow.of(99, 1, 5),
            GenericRow.of(40, 1, 4)
        };
        function.reset();
        for (int i = 0; i < records.length; i++) {
            function.add(
                    new KeyValue()
                            .replace(
                                    GenericRow.of(1),
                                    sequence++,
                                    kinds[i],
                                    ProjectedRow.from(readType, rowType).replaceRow(records[i])));
            assertThat(function.getResult().valueKind())
                    .as("Projection %s, input %s", selectedFields, i)
                    .isEqualTo(expected[i]);
            if (!selectedFields.isEmpty()) {
                assertThat(function.getResult().value())
                        .as("Projection %s, input %s", selectedFields, i)
                        .isEqualTo(expectedProjectedValues[i]);
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testSequenceGroupOrderingFieldsCannotOverlap(boolean descending) {
        Options options = new Options();
        options.set("fields.f3.sequence-group", "f1");
        options.set("fields.f3,f4.sequence-group", "f2");
        if (descending) {
            options.set("fields.f3,f4.sequence-group.sort-order", "descending");
        }
        RowType rowType =
                RowType.of(
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT());
        assertThatThrownBy(
                        () ->
                                PartialUpdateMergeFunction.factory(
                                        options, rowType, ImmutableList.of("f0")))
                .hasMessageContaining("Ordering fields must not overlap between sequence groups.");
    }

    @Test
    public void testSequenceGroupWithBlobField() {
        Options options = new Options();
        options.set("fields.f3.sequence-group", "f1,f2");
        RowType rowType =
                RowType.of(DataTypes.INT(), DataTypes.INT(), DataTypes.BLOB(), DataTypes.INT());
        MergeFunction<KeyValue> func =
                PartialUpdateMergeFunction.factory(options, rowType, ImmutableList.of("f0"))
                        .create();
        func.reset();

        Blob first = Blob.fromData(new byte[] {1, 2, 3});
        Blob second = Blob.fromData(new byte[] {4, 5, 6});
        Blob third = Blob.fromData(new byte[] {7, 8, 9});

        addBlobRow(func, RowKind.INSERT, 1, 10, first, 1);
        addBlobRow(func, RowKind.INSERT, 1, 20, second, null);
        // null sequence group should not overwrite f1/f2
        assertBlobRow(func, 1, 10, first, 1);

        addBlobRow(func, RowKind.INSERT, 1, 30, third, 2);
        assertBlobRow(func, 1, 30, third, 2);

        // equal sequence should overwrite the entire group
        addBlobRow(func, RowKind.INSERT, 1, 40, second, 2);
        assertBlobRow(func, 1, 40, second, 2);

        // valid sequence should overwrite the entire group, including with null
        addBlobRow(func, RowKind.INSERT, 1, 50, null, 3);
        assertBlobRow(func, 1, 50, null, 3);

        // older sequence should not overwrite
        addBlobRow(func, RowKind.INSERT, 1, 60, first, 2);
        assertBlobRow(func, 1, 50, null, 3);
    }

    @Test
    public void testSequenceGroupPartialDelete() {
        Options options = new Options();
        options.set("fields.f3.sequence-group", "f1,f2");
        options.set("fields.f6.sequence-group", "f4,f5");
        options.set("partial-update.remove-record-on-sequence-group", "f6");
        RowType rowType =
                RowType.of(
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT());
        MergeFunction<KeyValue> func =
                PartialUpdateMergeFunction.factory(options, rowType, ImmutableList.of("f0"))
                        .create();
        func.reset();
        add(func, 1, 1, 1, 1, 1, 1, 1);
        add(func, 1, 2, 2, 2, 2, 2, null);
        validate(func, 1, 2, 2, 2, 1, 1, 1);
        add(func, 1, 3, 3, 1, 3, 3, 3);
        validate(func, 1, 2, 2, 2, 3, 3, 3);

        // delete
        add(func, RowKind.DELETE, 1, 1, 1, 3, 1, 1, null);
        validate(func, 1, null, null, 3, 3, 3, 3);
        add(func, RowKind.DELETE, 1, 1, 1, 3, 1, 1, 4);
        validate(func, 1, 1, 1, 3, 1, 1, 4);
        add(func, 1, 4, 4, 4, 5, 5, 5);
        validate(func, 1, 4, 4, 4, 5, 5, 5);
        add(func, RowKind.DELETE, 1, 1, 1, 6, 1, 1, 6);
        validate(func, 1, 1, 1, 6, 1, 1, 6);
    }

    @Test
    public void testSequenceGroupPartialDeleteWithProjection() {
        Options options = new Options();
        options.set("fields.f3.sequence-group", "f1,f2");
        options.set("fields.f6.sequence-group", "f4,f5");
        options.set("partial-update.remove-record-on-sequence-group", "f3,f6");
        RowType rowType =
                RowType.of(
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT());
        MergeFunctionFactory<KeyValue> factory =
                PartialUpdateMergeFunction.factory(options, rowType, ImmutableList.of("f0"));

        // Reordered fields
        RowType projectedType =
                RowType.of(
                        new DataType[] {
                            DataTypes.INT(),
                            DataTypes.INT(),
                            DataTypes.INT(),
                            DataTypes.INT(),
                            DataTypes.INT(),
                            DataTypes.INT(),
                            DataTypes.INT()
                        },
                        new String[] {"f3", "f6", "f0", "f1", "f2", "f4", "f5"});
        MergeFunction<KeyValue> func = factory.create(projectedType);

        func.reset();
        add(func, 11, 22, 100, 200, 1, 12, 21);
        add(func, RowKind.DELETE, 11, 22, 100, 200, 1, 12, 21);

        validate(func, 11, 22, 100, 200, 1, 12, 21);
    }

    @Test
    public void testMultiSequenceFields() {
        Options options = new Options();
        options.set("fields.f3,f4.sequence-group", "f1,f2");
        options.set("fields.f7,f8.sequence-group", "f5,f6");
        RowType rowType =
                RowType.of(
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT());
        MergeFunction<KeyValue> func =
                PartialUpdateMergeFunction.factory(options, rowType, ImmutableList.of("f0"))
                        .create();
        func.reset();
        // test null sequence field
        add(func, 1, null, null, null, null, 1, 1, 1, 3);
        add(func, 1, 2, 2, null, null, 2, 2, 1, 3);
        validate(func, 1, null, null, null, null, 2, 2, 1, 3);
        func.reset();

        add(func, 1, 1, 1, 1, 1, 1, 1, 1, 3);
        add(func, 1, 2, 2, 2, 2, 2, 1, 1, null);
        validate(func, 1, 2, 2, 2, 2, 1, 1, 1, 3);
        add(func, 1, 1, 3, 1, 3, 3, 3, 3, 2);
        validate(func, 1, 2, 2, 2, 2, 3, 3, 3, 2);

        // delete
        add(func, RowKind.DELETE, 1, 1, 1, 3, 3, 1, 1, null, null);
        validate(func, 1, null, null, 3, 3, 3, 3, 3, 2);
        add(func, RowKind.DELETE, 1, 1, 1, 3, 1, 1, 1, 4, 4);
        validate(func, 1, null, null, 3, 3, null, null, 4, 4);
        add(func, 1, 4, 4, 4, 4, 5, 5, 5, 5);
        validate(func, 1, 4, 4, 4, 4, 5, 5, 5, 5);
        add(func, RowKind.DELETE, 1, 1, 1, 6, 1, 1, 1, 6, 1);
        validate(func, 1, null, null, 6, 1, null, null, 6, 1);
    }

    @Test
    public void testSequenceGroupDefaultAggFunc() {
        Options options = new Options();
        options.set("fields.f3.sequence-group", "f1,f2");
        options.set("fields.f6.sequence-group", "f4,f5");
        options.set(FIELDS_DEFAULT_AGG_FUNC, "last_non_null_value");
        RowType rowType =
                RowType.of(
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT());
        MergeFunction<KeyValue> func =
                PartialUpdateMergeFunction.factory(options, rowType, ImmutableList.of("f0"))
                        .create();
        func.reset();
        add(func, 1, 1, 1, 1, 1, 1, 1);
        add(func, 1, 2, 2, 2, 2, 2, null);
        validate(func, 1, 2, 2, 2, 1, 1, 1);
        add(func, 1, 3, 3, 1, 3, 3, 3);
        validate(func, 1, 2, 2, 2, 3, 3, 3);
        add(func, 1, 4, null, 4, 5, null, 5);
        validate(func, 1, 4, 2, 4, 5, 3, 5);
    }

    @Test
    public void testMultiSequenceFieldsDefaultAggFunc() {
        Options options = new Options();
        options.set("fields.f3,f4.sequence-group", "f1,f2");
        options.set("fields.f7,f8.sequence-group", "f5,f6");
        options.set(FIELDS_DEFAULT_AGG_FUNC, "last_non_null_value");
        RowType rowType =
                RowType.of(
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT());
        MergeFunction<KeyValue> func =
                PartialUpdateMergeFunction.factory(options, rowType, ImmutableList.of("f0"))
                        .create();
        func.reset();
        add(func, 1, 1, 1, 1, 1, 1, 1, 1, 1);
        add(func, 1, 2, 2, 2, 2, 2, 2, null, null);
        validate(func, 1, 2, 2, 2, 2, 1, 1, 1, 1);
        add(func, 1, 3, 3, 1, 1, 3, 3, 3, 3);
        validate(func, 1, 2, 2, 2, 2, 3, 3, 3, 3);
        add(func, 1, 4, null, 4, 4, 5, null, 5, 5);
        validate(func, 1, 4, 2, 4, 4, 5, 3, 5, 5);
    }

    @Test
    public void testSequenceGroupDefinedNoField() {
        Options options = new Options();
        options.set("fields.f3.sequence-group", "f1,f2,f7");
        options.set("fields.f6.sequence-group", "f4,f5");
        RowType rowType =
                RowType.of(
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT());
        assertThatThrownBy(
                        () ->
                                PartialUpdateMergeFunction.factory(
                                        options, rowType, ImmutableList.of("f0")))
                .hasMessageContaining("can not be found in table schema");
    }

    @Test
    public void testMultiSequenceFieldsDefinedNoField() {
        Options options = new Options();
        options.set("fields.f2,f3.sequence-group", "f1,f7");
        options.set("fields.f5,f6.sequence-group", "f4");
        RowType rowType =
                RowType.of(
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT());
        assertThatThrownBy(
                        () ->
                                PartialUpdateMergeFunction.factory(
                                        options, rowType, ImmutableList.of("f0")))
                .hasMessageContaining("can not be found in table schema");
    }

    @Test
    public void testSequenceGroupRepeatDefine() {
        Options options = new Options();
        options.set("fields.f3.sequence-group", "f1,f2");
        options.set("fields.f4.sequence-group", "f1,f2");
        RowType rowType =
                RowType.of(
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT());
        assertThatThrownBy(
                        () ->
                                PartialUpdateMergeFunction.factory(
                                        options, rowType, ImmutableList.of("f0")))
                .hasMessageContaining("is defined repeatedly by multiple groups");
    }

    @Test
    public void testMultiSequenceFieldsRepeatDefine() {
        Options options = new Options();
        options.set("fields.f3,f4.sequence-group", "f1,f2");
        options.set("fields.f5,f6.sequence-group", "f1,f2");
        RowType rowType =
                RowType.of(
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT());
        assertThatThrownBy(
                        () ->
                                PartialUpdateMergeFunction.factory(
                                        options, rowType, ImmutableList.of("f0")))
                .hasMessageContaining("is defined repeatedly by multiple groups");
    }

    @Test
    public void testAdjustProjectionSequenceFieldsProject() {
        Options options = new Options();
        options.set("fields.f4.sequence-group", "f1,f3");
        options.set("fields.f5.sequence-group", "f7");
        RowType rowType =
                RowType.of(
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT());
        // the sequence field 'f4' is projected too
        RowType readType = rowType.project("f1", "f4", "f3", "f7");
        MergeFunctionFactory<KeyValue> factory =
                PartialUpdateMergeFunction.factory(options, rowType, ImmutableList.of("f0"));
        RowType pushdownType = factory.adjustReadType(readType);

        assertThat(pushdownType).isNotNull();
        assertThat(pushdownType.getFieldNames()).containsExactly("f1", "f4", "f3", "f7", "f5");

        MergeFunction<KeyValue> func = factory.create(pushdownType);
        func.reset();
        // if sequence field is null, the related fields should not be updated
        add(func, 1, 1, 1, 1, 1);
        add(func, 1, null, 1, 2, 2);
        validate(func, 1, 1, 1, 2, 2);
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "id", "v1", "seq1", "v2", "seq2", "extra", "v2,id"})
    public void testSequenceGroupDeleteWithProjection(String selectedFields) {
        RowType rowType =
                RowType.builder()
                        .field("id", DataTypes.INT())
                        .field("v1", DataTypes.INT())
                        .field("seq1", DataTypes.INT())
                        .field("v2", DataTypes.INT())
                        .field("seq2", DataTypes.INT())
                        .field("extra", DataTypes.INT())
                        .build();
        Options options = new Options();
        options.set("fields.seq1.sequence-group", "v1");
        options.set("fields.seq2.sequence-group", "v2");
        options.set("partial-update.remove-record-on-sequence-group", "seq2");
        MergeFunctionFactory<KeyValue> factory =
                PartialUpdateMergeFunction.factory(options, rowType, ImmutableList.of("id"));
        // An empty selection models COUNT(*); other selections cover each field and reordering.
        RowType readType =
                factory.adjustReadType(
                        rowType.project(
                                selectedFields.isEmpty()
                                        ? new String[0]
                                        : selectedFields.split(",")));
        MergeFunction<KeyValue> func = factory.create(readType);
        ProjectedRow projection = ProjectedRow.from(readType, rowType);
        GenericRow inserted = GenericRow.of(1, 10, 1, 20, 1, 100);

        // A newer or equal seq2 deletes the whole row, even if seq2 was not selected.
        assertProjectedDelete(
                func,
                projection,
                inserted,
                GenericRow.of(1, null, null, null, 2, null),
                RowKind.DELETE);
        assertProjectedDelete(
                func,
                projection,
                inserted,
                GenericRow.of(1, null, null, null, 1, null),
                RowKind.DELETE);
        // An older seq2 must not delete the row.
        assertProjectedDelete(
                func,
                projection,
                inserted,
                GenericRow.of(1, null, null, null, 0, null),
                RowKind.INSERT);
        // A null seq2 skips the group and must not delete the row.
        assertProjectedDelete(
                func,
                projection,
                inserted,
                GenericRow.of(1, null, null, null, null, null),
                RowKind.INSERT);
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "id", "v1", "seq1", "v2", "seq2", "subSeq2", "v2,id"})
    public void testMultiSequenceFieldsDeleteWithProjection(String selectedFields) {
        RowType rowType =
                RowType.builder()
                        .field("id", DataTypes.INT())
                        .field("v1", DataTypes.INT())
                        .field("seq1", DataTypes.INT())
                        .field("v2", DataTypes.INT())
                        .field("seq2", DataTypes.INT())
                        .field("subSeq2", DataTypes.INT())
                        .build();
        Options options = new Options();
        options.set("fields.seq1.sequence-group", "v1");
        options.set("fields.seq2,subSeq2.sequence-group", "v2");
        options.set("partial-update.remove-record-on-sequence-group", "seq2");
        MergeFunctionFactory<KeyValue> factory =
                PartialUpdateMergeFunction.factory(options, rowType, ImmutableList.of("id"));
        RowType readType =
                factory.adjustReadType(
                        rowType.project(
                                selectedFields.isEmpty()
                                        ? new String[0]
                                        : selectedFields.split(",")));
        MergeFunction<KeyValue> func = factory.create(readType);
        ProjectedRow projection = ProjectedRow.from(readType, rowType);
        GenericRow inserted = GenericRow.of(1, 10, 1, 20, 1, 1);

        // seq2 stays equal: subSeq2 must be read to recognize the newer delete.
        assertProjectedDelete(
                func,
                projection,
                inserted,
                GenericRow.of(1, null, null, null, 1, 2),
                RowKind.DELETE);
        // Equal composite sequences also allow deletion.
        assertProjectedDelete(
                func,
                projection,
                inserted,
                GenericRow.of(1, null, null, null, 1, 1),
                RowKind.DELETE);
        // The older subSeq2 must prevent deletion, despite the equal seq2.
        assertProjectedDelete(
                func,
                projection,
                inserted,
                GenericRow.of(1, null, null, null, 1, 0),
                RowKind.INSERT);
        // A fully null sequence group must not delete the row.
        assertProjectedDelete(
                func,
                projection,
                inserted,
                GenericRow.of(1, null, null, null, null, null),
                RowKind.INSERT);
    }

    @Test
    public void testMultiSequenceFieldsAdjustProjectionProject() {
        Options options = new Options();
        options.set("fields.f2,f4.sequence-group", "f1,f3");
        options.set("fields.f5,f6.sequence-group", "f7");
        RowType rowType =
                RowType.of(
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT());
        // the sequence field 'f4' is projected too
        RowType readType = rowType.project("f1", "f4", "f3", "f7");
        MergeFunctionFactory<KeyValue> factory =
                PartialUpdateMergeFunction.factory(options, rowType, ImmutableList.of("f0"));
        RowType pushdownType = factory.adjustReadType(readType);

        assertThat(pushdownType).isNotNull();
        assertThat(pushdownType.getFieldNames())
                .containsExactly("f1", "f4", "f3", "f7", "f2", "f5", "f6");

        MergeFunction<KeyValue> func = factory.create(pushdownType);
        func.reset();
        // if sequence field is null, the related fields should not be updated
        add(func, 1, 1, 1, 1, 1, 1, 1);
        add(func, 1, null, 1, 3, 2, 2, 2);
        validate(func, 1, null, 1, 3, 2, 2, 2);
    }

    @Test
    public void testAdjustProjectionAllFieldsProject() {
        Options options = new Options();
        options.set("fields.f4.sequence-group", "f1,f3");
        options.set("fields.f5.sequence-group", "f7");
        RowType rowType =
                RowType.of(
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT());
        // all fields are projected
        RowType readType = rowType;
        MergeFunctionFactory<KeyValue> factory =
                PartialUpdateMergeFunction.factory(options, rowType, ImmutableList.of("f0"));
        RowType pushdownType = factory.adjustReadType(readType);

        assertThat(pushdownType).isNotNull();
        assertThat(pushdownType.getFieldNames())
                .containsExactly("f0", "f1", "f2", "f3", "f4", "f5", "f6", "f7");

        MergeFunction<KeyValue> func = factory.create(pushdownType);
        func.reset();
        // 'f6' has no sequence group, it should not be updated by null
        add(func, 1, 1, 1, 1, 1, 1, 1, 1);
        add(func, 4, 2, 4, 2, 2, 0, null, 3);
        validate(func, 4, 2, 4, 2, 2, 1, 1, 1);
    }

    @Test
    public void testMultiSequenceFieldsAdjustProjectionAllFieldsProject() {
        Options options = new Options();
        options.set("fields.f2,f4.sequence-group", "f1,f3");
        options.set("fields.f5,f6.sequence-group", "f7");
        RowType rowType =
                RowType.of(
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT());
        // all fields are projected
        RowType readType = rowType;
        MergeFunctionFactory<KeyValue> factory =
                PartialUpdateMergeFunction.factory(options, rowType, ImmutableList.of("f0"));
        RowType pushdownType = factory.adjustReadType(readType);

        assertThat(pushdownType).isNotNull();
        assertThat(pushdownType.getFieldNames())
                .containsExactly("f0", "f1", "f2", "f3", "f4", "f5", "f6", "f7");

        MergeFunction<KeyValue> func = factory.create(pushdownType);
        func.reset();
        // 'f6' has no sequence group, it should not be updated by null
        add(func, 1, 1, 1, 1, 1, 1, 1, 1);
        add(func, 4, 2, 4, 2, 2, 0, null, 3);
        validate(func, 4, 2, 4, 2, 2, 1, 1, 1);
    }

    @Test
    public void testAdjustProjectionNonProject() {
        Options options = new Options();
        options.set("fields.f4.sequence-group", "f1,f3");
        options.set("fields.f5.sequence-group", "f7");
        RowType rowType =
                RowType.of(
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT());
        MergeFunctionFactory<KeyValue> factory =
                PartialUpdateMergeFunction.factory(options, rowType, ImmutableList.of("f0"));

        MergeFunction<KeyValue> func = factory.create(rowType);
        func.reset();
        add(func, 1, 1, 1, 1, 1, 1, 1, 1);
        add(func, 4, 2, 4, 2, 2, 0, null, 3);
        validate(func, 4, 2, 4, 2, 2, 1, 1, 1);
    }

    @Test
    public void testAdjustProjectionNoSequenceGroup() {
        Options options = new Options();
        RowType rowType =
                RowType.of(
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT());
        RowType readType = rowType.project("f0", "f1", "f3", "f4", "f7");
        MergeFunctionFactory<KeyValue> factory =
                PartialUpdateMergeFunction.factory(options, rowType, ImmutableList.of("f0"));
        RowType pushdownType = factory.adjustReadType(readType);

        assertThat(pushdownType).isEqualTo(readType);

        MergeFunction<KeyValue> func = factory.create(pushdownType);
        func.reset();
        // Without sequence group, all the fields should not be updated by null
        add(func, 1, 1, 1, 1, 1);
        add(func, 3, 3, null, 3, 3);
        validate(func, 3, 3, 1, 3, 3);
        add(func, 2, 2, 2, 2, 2);
        validate(func, 2, 2, 2, 2, 2);
    }

    @Test
    public void testAdjustProjectionCreateDirectly() {
        Options options = new Options();
        options.set("fields.f4.sequence-group", "f1,f3");
        options.set("fields.f5.sequence-group", "f7");
        RowType rowType =
                RowType.of(
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT());
        RowType readType = rowType.project("f1", "f7");
        assertThatThrownBy(
                        () ->
                                PartialUpdateMergeFunction.factory(
                                                options, rowType, ImmutableList.of("f0"))
                                        .create(readType))
                .hasMessageContaining("Can not find new sequence field for new field.");
    }

    @Test
    public void testFirstValue() {
        Options options = new Options();
        options.set("fields.f1.sequence-group", "f2,f3");
        options.set("fields.f2.aggregate-function", "first_value");
        options.set("fields.f3.aggregate-function", "last_value");
        RowType rowType =
                RowType.of(DataTypes.INT(), DataTypes.INT(), DataTypes.INT(), DataTypes.INT());
        MergeFunction<KeyValue> func =
                PartialUpdateMergeFunction.factory(options, rowType, ImmutableList.of("f0"))
                        .create();

        func.reset();

        // f7 sequence group 2
        add(func, 1, 1, 1, 1);
        add(func, 1, 2, 2, 2);
        validate(func, 1, 2, 1, 2);
        add(func, 1, 0, 3, 3);
        validate(func, 1, 2, 3, 2);
    }

    @Test
    public void testMultiSequenceFieldsFirstValue() {
        Options options = new Options();
        options.set("fields.f1,f2.sequence-group", "f3,f4");
        options.set("fields.f3.aggregate-function", "first_value");
        options.set("fields.f4.aggregate-function", "last_value");
        RowType rowType =
                RowType.of(
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT());
        MergeFunction<KeyValue> func =
                PartialUpdateMergeFunction.factory(options, rowType, ImmutableList.of("f0"))
                        .create();

        func.reset();

        // f7 sequence group 2
        add(func, 1, 1, 1, 1, 1);
        add(func, 1, 2, 2, 2, 2);
        validate(func, 1, 2, 2, 1, 2);
        add(func, 1, 0, 1, 3, 3);
        validate(func, 1, 2, 2, 3, 2);
    }

    @Test
    public void testPartialUpdateWithAggregation() {
        Options options = new Options();
        options.set("fields.f1.sequence-group", "f2,f3,f4");
        options.set("fields.f7.sequence-group", "f6");
        options.set("fields.f0.aggregate-function", "listagg");
        options.set("fields.f2.aggregate-function", "sum");
        options.set("fields.f4.aggregate-function", "last_value");
        options.set("fields.f6.aggregate-function", "last_non_null_value");
        options.set("fields.f4.ignore-retract", "true");
        options.set("fields.f6.ignore-retract", "true");
        RowType rowType =
                RowType.of(
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT());
        MergeFunction<KeyValue> func =
                PartialUpdateMergeFunction.factory(options, rowType, ImmutableList.of("f0"))
                        .create();

        func.reset();
        // f0 pk
        // f1 sequence group
        // f2 in f1 group with sum agg
        // f3 in f1 group without agg
        // f4 in f1 group with last_value agg
        // f5 not in group
        // f6 in f7 group with last_not_null agg
        // f7 sequence group 2
        add(func, 1, 1, 1, 1, 1, 1, 1, 1);
        add(func, 1, 2, 1, 2, 2, 2, 2, 0);
        validate(func, 1, 2, 2, 2, 2, 2, 1, 1);

        // g_1, g_2 not advanced
        add(func, 1, 1, 1, 1, 1, 1, 2, 0);
        validate(func, 1, 2, 3, 2, 2, 1, 1, 1);
        add(func, 1, 1, -1, 1, 1, 2, 2, 0);

        // test null
        add(func, 1, 3, null, null, null, null, null, 2);
        validate(func, 1, 3, 2, null, null, 2, 1, 2);

        // test retract
        add(func, 1, 3, 1, 1, 1, 1, 1, 3);
        validate(func, 1, 3, 3, 1, 1, 1, 1, 3);
        add(func, RowKind.UPDATE_BEFORE, 1, 3, 2, 1, 1, 1, 1, 3);
        validate(func, 1, 3, 1, null, 1, 1, 1, 3);
        add(func, RowKind.DELETE, 1, 3, 2, 1, 1, 1, 1, 3);
        validate(func, 1, 3, -1, null, 1, 1, 1, 3);
        // retract for old sequence
        add(func, RowKind.DELETE, 1, 2, 2, 1, 1, 1, 1, 3);
        validate(func, 1, 3, -3, null, 1, 1, 1, 3);
    }

    @Test
    public void testMultiSequenceFieldsPartialUpdateWithAggregation() {
        Options options = new Options();
        options.set("fields.f1,f2.sequence-group", "f3,f4,f5");
        options.set("fields.f7,f8.sequence-group", "f6");
        options.set("fields.f0.aggregate-function", "listagg");
        options.set("fields.f3.aggregate-function", "sum");
        options.set("fields.f4.aggregate-function", "first_value");
        options.set("fields.f5.aggregate-function", "last_value");
        options.set("fields.f6.aggregate-function", "last_non_null_value");
        options.set("fields.f4.ignore-retract", "true");
        options.set("fields.f6.ignore-retract", "true");
        RowType rowType =
                RowType.of(
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT());
        MergeFunction<KeyValue> func =
                PartialUpdateMergeFunction.factory(options, rowType, ImmutableList.of("f0"))
                        .create();

        func.reset();
        // f0 pk
        // f1, f2 sequence group 1
        // f3 in f1, f2 group with sum agg
        // f4 in f1, f2 group with first_value agg
        // f5 in f1, f2 group with last_value agg
        // f6 in f7, f8 group with last_not_null agg
        // f7, f8 sequence group 2

        // test null retract
        add(func, 1, null, null, 1, 1, 1, 1, 1, 1);
        validate(func, 1, null, null, null, null, null, 1, 1, 1);

        add(func, RowKind.DELETE, 1, null, null, 1, 1, 1, 0, 1, 1);
        validate(func, 1, null, null, null, null, null, 1, 1, 1);

        add(func, 1, 1, 1, 1, 1, 1, 1, 1, 1);
        add(func, 1, 1, 2, 1, 2, 2, null, 2, 0);
        validate(func, 1, 1, 2, 2, 1, 2, 1, 2, 0);

        // sequence group not advanced
        add(func, 1, 1, 1, 1, 3, 1, 1, 2, 0);
        validate(func, 1, 1, 2, 3, 3, 2, 1, 2, 0);

        // test null
        add(func, 1, 1, 3, null, null, null, null, 4, 2);
        validate(func, 1, 1, 3, 3, 3, null, 1, 4, 2);

        // test retract
        add(func, 1, 2, 3, 1, 1, 1, 1, 4, 3);
        validate(func, 1, 2, 3, 4, 3, 1, 1, 4, 3);
        add(func, RowKind.UPDATE_BEFORE, 1, 2, 3, 2, 1, 2, 1, 4, 3);
        validate(func, 1, 2, 3, 2, 3, null, 1, 4, 3);
        add(func, RowKind.DELETE, 1, 3, 2, 3, 1, 1, 4, 3);
        validate(func, 1, 3, 2, -1, 3, null, 1, 4, 3);
        // retract for old sequence
        add(func, RowKind.DELETE, 1, 2, 2, 2, 1, 1, 1, 1, 3);
        validate(func, 1, 3, 2, -3, 3, null, 1, 4, 3);
    }

    @Test
    public void testPartialUpdateWithAggregationProjectPushDown() {
        Options options = new Options();
        options.set("fields.f1.sequence-group", "f2,f3,f4");
        options.set("fields.f7.sequence-group", "f6");
        options.set("fields.f0.aggregate-function", "listagg");
        options.set("fields.f2.aggregate-function", "sum");
        options.set("fields.f4.aggregate-function", "last_value");
        options.set("fields.f6.aggregate-function", "last_non_null_value");
        options.set("fields.f4.ignore-retract", "true");
        options.set("fields.f6.ignore-retract", "true");
        RowType rowType =
                RowType.of(
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT());
        MergeFunctionFactory<KeyValue> factory =
                PartialUpdateMergeFunction.factory(options, rowType, ImmutableList.of("f0"));

        RowType pushdownType = factory.adjustReadType(rowType.project("f3", "f2", "f5"));

        assertThat(pushdownType).isNotNull();
        assertThat(pushdownType.getFieldNames()).containsExactly("f3", "f2", "f5", "f1");

        MergeFunction<KeyValue> func = factory.create(pushdownType);

        func.reset();
        // f0 pk
        // f1 sequence group
        // f2 in f1 group with sum agg
        // f3 in f1 group without agg
        // f4 in f1 group with last_value agg
        // f5 not in group
        // f6 in f7 group with last_not_null agg
        // f7 sequence group 2
        add(func, 1, 1, 1, 1);
        add(func, 2, 1, 2, 2);
        validate(func, 2, 2, 2, 2);

        add(func, RowKind.INSERT, null, null, null, 3);
        validate(func, null, 2, 2, 3);

        // test retract
        add(func, RowKind.UPDATE_BEFORE, 1, 2, 1, 3);
        validate(func, null, 0, 2, 3);
        add(func, RowKind.DELETE, 1, 2, 1, 3);
        validate(func, null, -2, 2, 3);
    }

    @Test
    public void testMultiSequenceFieldsPartialUpdateWithAggregationProjectPushDown() {
        Options options = new Options();
        options.set("fields.f1,f8.sequence-group", "f2,f3,f4");
        options.set("fields.f7,f9.sequence-group", "f6");
        options.set("fields.f0.aggregate-function", "listagg");
        options.set("fields.f2.aggregate-function", "sum");
        options.set("fields.f4.aggregate-function", "last_value");
        options.set("fields.f6.aggregate-function", "last_non_null_value");
        options.set("fields.f4.ignore-retract", "true");
        options.set("fields.f6.ignore-retract", "true");
        RowType rowType =
                RowType.of(
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT());
        MergeFunctionFactory<KeyValue> factory =
                PartialUpdateMergeFunction.factory(options, rowType, ImmutableList.of("f0"));

        RowType pushdownType = factory.adjustReadType(rowType.project("f3", "f2", "f5"));

        assertThat(pushdownType).isNotNull();
        assertThat(pushdownType.getFieldNames()).containsExactly("f3", "f2", "f5", "f1", "f8");

        MergeFunction<KeyValue> func = factory.create(pushdownType);

        func.reset();
        // f0 pk
        // f1, f8 sequence group
        // f2 in f1, f8 group with sum agg
        // f3 in f1, f8 group without agg
        // f4 in f1, f8 group with last_value agg
        // f5 not in group
        // f6 in f7, f9 group with last_not_null agg
        // f7, f9 sequence group 2
        add(func, 1, 1, 1, 1, 1);
        add(func, 2, 1, 2, 2, 2);
        validate(func, 2, 2, 2, 2, 2);

        add(func, RowKind.INSERT, null, null, null, 3, 3);
        validate(func, null, 2, 2, 3, 3);

        // test retract
        add(func, RowKind.UPDATE_BEFORE, 1, 2, 1, 3, 3);
        validate(func, null, 0, 2, 3, 3);
        add(func, RowKind.DELETE, 1, 2, 1, 3, 3);
        validate(func, null, -2, 2, 3, 3);
    }

    @Test
    public void testAggregationWithoutSequenceGroup() {
        RowType rowType =
                RowType.of(
                        new DataType[] {
                            DataTypes.INT(),
                            DataTypes.INT(),
                            DataTypes.INT(),
                            DataTypes.INT(),
                            DataTypes.INT()
                        },
                        new String[] {"pk", "f0", "g0", "f1", "g1"});

        Options options1 = new Options();
        options1.set("fields.f0.aggregate-function", "listagg");
        options1.set("fields.f1.aggregate-function", "listagg");
        assertThatThrownBy(
                        () ->
                                PartialUpdateMergeFunction.factory(
                                        options1, rowType, ImmutableList.of("pk")))
                .satisfies(
                        anyCauseMatches(
                                IllegalArgumentException.class,
                                "Must use sequence group for aggregation functions but not found for field f0."));

        Options options2 = new Options(options1.toMap());
        options2.set("fields.g0.sequence-group", "f0");
        assertThatThrownBy(
                        () ->
                                PartialUpdateMergeFunction.factory(
                                        options2, rowType, ImmutableList.of("pk")))
                .satisfies(
                        anyCauseMatches(
                                IllegalArgumentException.class,
                                "Must use sequence group for aggregation functions but not found for field f1."));
    }

    @Test
    public void testSequenceGroupCannotContainPrimaryKey() {
        // Issue #7052: Putting a primary key column in sequence-group should be forbidden
        // as it causes Parquet decoding failures during compaction
        Options options = new Options();
        options.set("fields.f0.sequence-group", "f1,f2");
        RowType rowType =
                RowType.of(DataTypes.INT(), DataTypes.INT(), DataTypes.INT(), DataTypes.INT());
        assertThatThrownBy(
                        () ->
                                PartialUpdateMergeFunction.factory(
                                        options, rowType, ImmutableList.of("f0")))
                .hasMessageContaining(
                        "The sequence-group 'fields.f0.sequence-group' contains primary key field 'f0', "
                                + "which is not allowed. Primary key columns cannot be put in sequence-group.");
    }

    @Test
    public void testMultiSequenceFieldsCannotContainPrimaryKey() {
        // Issue #7052: Multi-field sequence-group also cannot contain primary key columns
        // The sequence fields (f2,f3) are the "self" part, they must not contain PKs
        Options options = new Options();
        options.set("fields.f2,f3.sequence-group", "f0,f4");
        RowType rowType =
                RowType.of(
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT());
        assertThatThrownBy(
                        () ->
                                PartialUpdateMergeFunction.factory(
                                        options, rowType, ImmutableList.of("f2")))
                .hasMessageContaining(
                        "The sequence-group 'fields.f2,f3.sequence-group' contains primary key field 'f2', "
                                + "which is not allowed. Primary key columns cannot be put in sequence-group.");
    }

    @Test
    public void testPrimaryKeyCannotBeInSequenceGroupValue() {
        // Issue #7052: A primary key column appearing in the value part of sequence-group
        // is forbidden — f2 is the PK and appears in the sequence-group's value list
        Options options = new Options();
        options.set("fields.f4.sequence-group", "f1,f2");
        RowType rowType =
                RowType.of(
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT());
        assertThatThrownBy(
                        () ->
                                PartialUpdateMergeFunction.factory(
                                        options, rowType, ImmutableList.of("f2")))
                .hasMessageContaining(
                        "The sequence-group 'fields.f4.sequence-group' contains primary key field 'f2', "
                                + "which is not allowed. Primary key columns cannot be put in sequence-group.");
    }

    @Test
    public void testDeleteReproduceCorrectSequenceNumber() {
        Options options = new Options();
        options.set("partial-update.remove-record-on-delete", "true");
        RowType rowType =
                RowType.of(
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT());

        MergeFunctionFactory<KeyValue> factory =
                PartialUpdateMergeFunction.factory(options, rowType, ImmutableList.of("f0"));

        MergeFunction<KeyValue> func = factory.create();

        func.reset();

        add(func, RowKind.INSERT, 1, 1, 1, 1, 1);
        add(func, RowKind.DELETE, 1, 1, 1, 1, 1);

        assertThat(func.getResult().sequenceNumber()).isEqualTo(1);
    }

    @Test
    public void testInitRowWithNullableFieldOnDelete() {
        Options options = new Options();
        options.set("partial-update.remove-record-on-delete", "true");
        RowType rowType =
                RowType.of(
                        DataTypes.INT().notNull(),
                        DataTypes.INT().notNull(),
                        DataTypes.INT(),
                        DataTypes.INT());
        MergeFunction<KeyValue> func =
                PartialUpdateMergeFunction.factory(options, rowType, ImmutableList.of("f0"))
                        .create();
        func.reset();

        // insert some data first
        add(func, 1, 3, 5, 7);
        // send a DELETE with nullable field as null, triggers initRow
        add(func, RowKind.DELETE, 1, 2, 2, null);
        // after delete with removeRecordOnDelete, row is re-initialized via initRow
        validate(func, 1, 2, 2, null);
    }

    @ParameterizedTest
    @CsvSource({"'id,b,w,a,v', a, 20, 20", "'id,a,v,b,w', a, 20, 20", "'id,b,w,a,v', 'b,a', 9, 10"})
    public void testWholeRowDeletePrecedesAggregateRetraction(
            String projection,
            String deleteGroups,
            int aggregateGroupVersion,
            int deleteGroupVersion) {
        RowType rowType = groupDeleteRowType();
        MergeFunctionFactory<KeyValue> factory = groupDeleteWithMax(rowType, deleteGroups);
        RowType readType = rowType.project(projection.split(","));
        assertProjectedDelete(
                factory.create(readType),
                ProjectedRow.from(readType, rowType),
                GenericRow.of(1, 10, 3, 10, 2),
                GenericRow.of(1, aggregateGroupVersion, 3, deleteGroupVersion, 2),
                RowKind.DELETE);
    }

    @ParameterizedTest
    @CsvSource({"DELETE, 9", "DELETE,", "UPDATE_BEFORE, 20"})
    public void testAggregateRetractionWithoutWholeRowDelete(RowKind kind, Integer deleteVersion) {
        MergeFunction<KeyValue> function = groupDeleteWithMax(groupDeleteRowType(), "a").create();
        function.reset();
        add(function, 1, 10, 3, 10, 2);
        assertThatThrownBy(() -> add(function, kind, 1, 20, 3, deleteVersion, 2))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining("Aggregate function 'max' does not support retraction");
    }

    private static RowType groupDeleteRowType() {
        return RowType.builder()
                .field("id", DataTypes.INT())
                .field("b", DataTypes.INT())
                .field("w", DataTypes.INT())
                .field("a", DataTypes.INT())
                .field("v", DataTypes.INT())
                .build();
    }

    private static MergeFunctionFactory<KeyValue> groupDeleteWithMax(
            RowType rowType, String deleteGroups) {
        Options options = new Options();
        options.set("fields.a.sequence-group", "v");
        options.set("fields.b.sequence-group", "w");
        options.set("fields.w.aggregate-function", "max");
        options.set("partial-update.remove-record-on-sequence-group", deleteGroups);
        return PartialUpdateMergeFunction.factory(options, rowType, ImmutableList.of("id"));
    }

    @ParameterizedTest
    @EnumSource(
            value = RowKind.class,
            names = {"DELETE", "UPDATE_BEFORE"})
    public void testSequenceGroupDeleteSurvivesSubsequentRetractions(RowKind retractKind) {
        MergeFunction<KeyValue> function = createSequenceGroupDeleteFunction();
        function.reset();
        add(function, 1, 1, 10, 1, 20);
        add(function, RowKind.DELETE, 1, 2, 10, null, null);
        assertThat(function.getResult().valueKind()).isEqualTo(RowKind.DELETE);

        add(function, retractKind, 1, null, null, 2, 20);
        assertThat(function.getResult().valueKind()).isEqualTo(RowKind.DELETE);
        add(function, retractKind, 1, 1, 10, null, null);
        assertThat(function.getResult().valueKind()).isEqualTo(RowKind.DELETE);
        add(function, retractKind, 1, null, null, null, null);
        assertThat(function.getResult().valueKind()).isEqualTo(RowKind.DELETE);
        assertThat(function.getResult().value().getInt(1)).isEqualTo(2);
    }

    @ParameterizedTest
    @EnumSource(
            value = RowKind.class,
            names = {"INSERT", "UPDATE_AFTER"})
    public void testSequenceGroupDeleteOnlyRevivedByAcceptedGroupUpdate(RowKind updateKind) {
        MergeFunction<KeyValue> function = createSequenceGroupDeleteFunction();
        function.reset();
        add(function, 1, 1, 10, 1, 20);
        add(function, RowKind.DELETE, 1, 2, 10, null, null);

        add(function, updateKind, 1, null, null, 3, 30);
        assertThat(function.getResult().valueKind()).isEqualTo(RowKind.DELETE);
        add(function, updateKind, 1, 1, 99, null, null);
        assertThat(function.getResult().valueKind()).isEqualTo(RowKind.DELETE);
        assertThat(function.getResult().value().getInt(1)).isEqualTo(2);

        add(function, updateKind, 1, 3, 40, null, null);
        assertThat(function.getResult().valueKind()).isEqualTo(RowKind.INSERT);
        validate(function, 1, 3, 40, 3, 30);

        add(function, RowKind.DELETE, 1, 2, 10, null, null);
        assertThat(function.getResult().valueKind()).isEqualTo(RowKind.INSERT);
    }

    @Test
    public void testSequenceGroupDeleteSurvivesMergeBoundaryAndReset() {
        MergeFunction<KeyValue> function = createSequenceGroupDeleteFunction();
        function.reset();
        add(function, 1, 1, 10, 1, 20);
        add(function, RowKind.DELETE, 1, 2, 10, null, null);
        KeyValue result = function.getResult();
        KeyValue deleted =
                new KeyValue()
                        .replace(
                                result.key(),
                                result.sequenceNumber(),
                                result.valueKind(),
                                result.value());

        function.reset();
        function.add(deleted);
        add(function, 1, null, null, 3, 30);
        assertThat(function.getResult().valueKind()).isEqualTo(RowKind.DELETE);
        assertThat(function.getResult().value().getInt(1)).isEqualTo(2);

        function.reset();
        function.add(
                new KeyValue()
                        .replace(
                                GenericRow.of(2),
                                sequence++,
                                RowKind.INSERT,
                                GenericRow.of(2, null, null, 1, 20)));
        assertThat(function.getResult().valueKind()).isEqualTo(RowKind.INSERT);
        validate(function, 2, null, null, 1, 20);
    }

    @Test
    public void testRemoveRecordOnDeleteIgnoresUpdateBeforeUntilInsert() {
        Options options = new Options();
        options.set("partial-update.remove-record-on-delete", "true");
        MergeFunction<KeyValue> function =
                PartialUpdateMergeFunction.factory(
                                options,
                                RowType.of(DataTypes.INT(), DataTypes.INT()),
                                ImmutableList.of("f0"))
                        .create();
        function.reset();
        add(function, 1, 10);
        add(function, RowKind.DELETE, 1, 10);
        add(function, RowKind.UPDATE_BEFORE, 1, 10);
        assertThat(function.getResult().valueKind()).isEqualTo(RowKind.DELETE);

        add(function, RowKind.INSERT, 1, 20);
        assertThat(function.getResult().valueKind()).isEqualTo(RowKind.INSERT);
        validate(function, 1, 20);
    }

    @Test
    public void testRemoveRecordOnDeleteStartsANewRowAfterDelete() {
        Options options = new Options();
        options.set("partial-update.remove-record-on-delete", "true");
        MergeFunction<KeyValue> function =
                PartialUpdateMergeFunction.factory(
                                options,
                                RowType.of(DataTypes.INT(), DataTypes.INT(), DataTypes.INT()),
                                ImmutableList.of("f0"))
                        .create();
        function.reset();
        add(function, 1, 10, 100);
        add(function, RowKind.DELETE, 1, 10, 100);
        add(function, 1, null, 200);
        validate(function, 1, null, 200);

        add(function, RowKind.UPDATE_AFTER, 1, 30, null);
        validate(function, 1, 30, 200);
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "otherValue,id"})
    public void testSequenceGroupDeleteStateWithProjectedCompositeSequence(String selectedFields) {
        RowType rowType =
                RowType.builder()
                        .field("id", DataTypes.INT())
                        .field("sequence", DataTypes.INT())
                        .field("subSequence", DataTypes.INT())
                        .field("value", DataTypes.INT())
                        .field("otherSequence", DataTypes.INT())
                        .field("otherValue", DataTypes.INT())
                        .build();
        Options options = new Options();
        options.set("fields.sequence,subSequence.sequence-group", "value");
        options.set("fields.otherSequence.sequence-group", "otherValue");
        options.set("partial-update.remove-record-on-sequence-group", "sequence");
        MergeFunctionFactory<KeyValue> factory =
                PartialUpdateMergeFunction.factory(options, rowType, ImmutableList.of("id"));
        RowType readType =
                factory.adjustReadType(
                        rowType.project(
                                selectedFields.isEmpty()
                                        ? new String[0]
                                        : selectedFields.split(",")));
        MergeFunction<KeyValue> function = factory.create(readType);
        GenericRow[] records = {
            GenericRow.of(1, 1, 1, 10, 1, 20),
            GenericRow.of(1, 1, 2, 10, null, null),
            GenericRow.of(1, null, null, null, 2, 20),
            GenericRow.of(1, 1, 1, 99, null, null),
            GenericRow.of(1, 1, 2, 30, null, null)
        };
        RowKind[] kinds = {
            RowKind.INSERT, RowKind.DELETE, RowKind.DELETE, RowKind.INSERT, RowKind.UPDATE_AFTER
        };
        RowKind[] expected = {
            RowKind.INSERT, RowKind.DELETE, RowKind.DELETE, RowKind.DELETE, RowKind.INSERT
        };
        function.reset();
        for (int index = 0; index < records.length; index++) {
            function.add(
                    new KeyValue()
                            .replace(
                                    GenericRow.of(1),
                                    sequence++,
                                    kinds[index],
                                    ProjectedRow.from(readType, rowType)
                                            .replaceRow(records[index])));
            assertThat(function.getResult().valueKind())
                    .as("Projection %s, input %s", selectedFields, index)
                    .isEqualTo(expected[index]);
        }
    }

    @Test
    public void testSequenceGroupKeyedNestedUpdateSplitDelete() {
        RowType itemType =
                RowType.builder()
                        .field("item_id", DataTypes.INT())
                        .field("tag", DataTypes.STRING())
                        .build();
        RowType rowType =
                RowType.builder()
                        .field("pk", DataTypes.INT().notNull())
                        .field("seq", DataTypes.INT())
                        .field("items", DataTypes.ARRAY(itemType))
                        .build();
        Options options = new Options();
        options.set("fields.seq.sequence-group", "items");
        options.set("fields.items.aggregate-function", "nested_update");
        options.set("fields.items.nested-key", "item_id");

        MergeFunctionFactory<KeyValue> factory =
                PartialUpdateMergeFunction.factory(options, rowType, ImmutableList.of("pk"));
        MergeFunction<KeyValue> fn = factory.create();

        // 1. Delete-only newer split produces RowKind.DELETE carrying retracted nested keys.
        fn.reset();
        fn.add(nestedSeqKv(RowKind.UPDATE_BEFORE, 2, nestedItem(10, "a")));
        fn.add(nestedSeqKv(RowKind.UPDATE_BEFORE, 3, nestedItem(20, "b")));
        KeyValue deleteSummary = copyNestedSeqKv(fn.getResult(), rowType);
        assertThat(deleteSummary.valueKind()).isEqualTo(RowKind.DELETE);

        // Merging older insert + delete-only summary retracts both keys.
        fn.reset();
        fn.add(
                nestedSeqKv(
                        RowKind.INSERT,
                        1,
                        nestedItem(10, "a"),
                        nestedItem(20, "b"),
                        nestedItem(30, "c")));
        fn.add(deleteSummary);
        assertThat(fn.getResult().valueKind()).isEqualTo(RowKind.INSERT);
        assertThat(readPartialNestedItems(fn.getResult())).containsExactly("30:c");

        // Later insert after delete-only summary matches un-split execution.
        fn.reset();
        fn.add(deleteSummary);
        fn.add(
                nestedSeqKv(
                        RowKind.INSERT,
                        1,
                        nestedItem(10, "a"),
                        nestedItem(20, "b"),
                        nestedItem(30, "c")));
        assertThat(fn.getResult().valueKind()).isEqualTo(RowKind.INSERT);
        assertThat(readPartialNestedItems(fn.getResult())).containsExactly("10:a", "20:b", "30:c");

        // 2. Delete + insert newer split copied via InternalRowUtils preserves tombstones.
        fn.reset();
        fn.add(nestedSeqKv(RowKind.UPDATE_BEFORE, 2, nestedItem(10, "a")));
        fn.add(nestedSeqKv(RowKind.UPDATE_AFTER, 3, nestedItem(20, "b")));
        KeyValue retractAndInsertSummary = copyNestedSeqKv(fn.getResult(), rowType);

        fn.reset();
        fn.add(nestedSeqKv(RowKind.INSERT, 1, nestedItem(10, "a")));
        fn.add(retractAndInsertSummary);
        assertThat(readPartialNestedItems(fn.getResult())).containsExactly("20:b");

        // 3. Lower-sequence newer split summary (aggReversed) retracts keys from higher-sequence
        // older record while keeping higher-sequence surviving values, matching un-split merge.
        fn.reset();
        fn.add(nestedSeqKv(RowKind.INSERT, 4, nestedItem(20, "v1"), nestedItem(99, "keep4")));
        fn.add(nestedSeqKv(RowKind.UPDATE_BEFORE, 1, nestedItem(20, "v2")));
        fn.add(nestedSeqKv(RowKind.INSERT, 2, nestedItem(30, "v3"), nestedItem(99, "stale2")));
        java.util.List<String> expectedUnsplit = readPartialNestedItems(fn.getResult());
        assertThat(expectedUnsplit).containsExactly("30:v3", "99:keep4");

        fn.reset();
        fn.add(nestedSeqKv(RowKind.UPDATE_BEFORE, 1, nestedItem(20, "v2")));
        fn.add(nestedSeqKv(RowKind.INSERT, 2, nestedItem(30, "v3"), nestedItem(99, "stale2")));
        KeyValue lowerSeqSplitSummary = copyNestedSeqKv(fn.getResult(), rowType);

        fn.reset();
        fn.add(nestedSeqKv(RowKind.INSERT, 4, nestedItem(20, "v1"), nestedItem(99, "keep4")));
        fn.add(lowerSeqSplitSummary);
        assertThat(readPartialNestedItems(fn.getResult())).isEqualTo(expectedUnsplit);

        // Retract-then-reinsert in lower-sequence newer split summary also matches un-split merge.
        fn.reset();
        fn.add(nestedSeqKv(RowKind.INSERT, 4, nestedItem(20, "v1"), nestedItem(99, "keep4")));
        fn.add(nestedSeqKv(RowKind.UPDATE_BEFORE, 1, nestedItem(20, "v1")));
        fn.add(
                nestedSeqKv(
                        RowKind.INSERT,
                        2,
                        nestedItem(20, "reborn2"),
                        nestedItem(30, "v3"),
                        nestedItem(99, "stale2")));
        java.util.List<String> expectedReinsertUnsplit = readPartialNestedItems(fn.getResult());
        assertThat(expectedReinsertUnsplit).containsExactly("20:reborn2", "30:v3", "99:keep4");

        fn.reset();
        fn.add(nestedSeqKv(RowKind.UPDATE_BEFORE, 1, nestedItem(20, "v1")));
        fn.add(
                nestedSeqKv(
                        RowKind.INSERT,
                        2,
                        nestedItem(20, "reborn2"),
                        nestedItem(30, "v3"),
                        nestedItem(99, "stale2")));
        KeyValue lowerSeqReinsertSummary = copyNestedSeqKv(fn.getResult(), rowType);

        fn.reset();
        fn.add(nestedSeqKv(RowKind.INSERT, 4, nestedItem(20, "v1"), nestedItem(99, "keep4")));
        fn.add(lowerSeqReinsertSummary);
        assertThat(readPartialNestedItems(fn.getResult())).isEqualTo(expectedReinsertUnsplit);

        // Retract followed by two reinserts of the same nested key in lower-sequence records
        // preserves the first post-delete reinsert across single-pass and split merges.
        fn.reset();
        fn.add(nestedSeqKv(RowKind.INSERT, 4, nestedItem(20, "A")));
        fn.add(nestedSeqKv(RowKind.UPDATE_BEFORE, 1, nestedItem(20, "A")));
        fn.add(nestedSeqKv(RowKind.INSERT, 2, nestedItem(20, "A")));
        fn.add(nestedSeqKv(RowKind.INSERT, 3, nestedItem(20, "B")));
        assertThat(readPartialNestedItems(fn.getResult())).containsExactly("20:A");

        fn.reset();
        fn.add(nestedSeqKv(RowKind.UPDATE_BEFORE, 1, nestedItem(20, "A")));
        fn.add(nestedSeqKv(RowKind.INSERT, 2, nestedItem(20, "A")));
        fn.add(nestedSeqKv(RowKind.INSERT, 3, nestedItem(20, "B")));
        KeyValue lowerSeqDoubleReinsert = copyNestedSeqKv(fn.getResult(), rowType);
        assertThat(readPartialNestedItems(lowerSeqDoubleReinsert)).containsExactly("20:B");

        fn.reset();
        fn.add(nestedSeqKv(RowKind.INSERT, 4, nestedItem(20, "A")));
        fn.add(lowerSeqDoubleReinsert);
        assertThat(readPartialNestedItems(fn.getResult())).containsExactly("20:A");

        fn.reset();
        fn.add(nestedSeqKv(RowKind.INSERT, 4, nestedItem(20, "OLD"), nestedItem(99, "keep4")));
        fn.add(lowerSeqDoubleReinsert);
        assertThat(readPartialNestedItems(fn.getResult())).containsExactly("20:A", "99:keep4");

        // 2 + 2 split: merge(merge(+I 4, -U 1), merge(+I 2, +I 3)) also preserves 20:A.
        fn.reset();
        fn.add(nestedSeqKv(RowKind.INSERT, 4, nestedItem(20, "A")));
        fn.add(nestedSeqKv(RowKind.UPDATE_BEFORE, 1, nestedItem(20, "A")));
        KeyValue firstHalf = copyNestedSeqKv(fn.getResult(), rowType);

        fn.reset();
        fn.add(nestedSeqKv(RowKind.INSERT, 2, nestedItem(20, "A")));
        fn.add(nestedSeqKv(RowKind.INSERT, 3, nestedItem(20, "B")));
        KeyValue secondHalf = copyNestedSeqKv(fn.getResult(), rowType);

        fn.reset();
        fn.add(firstHalf);
        fn.add(secondHalf);
        assertThat(readPartialNestedItems(fn.getResult())).containsExactly("20:A");

        // 4. Five-record case where a later unrelated item raises the summary sequence above the
        // older record: item 20 must still keep the winner relative to sequence 4 (20:v2), not
        // the summary's forward value (20:v3).
        List<KeyValue> fiveRecordsSeq4 =
                Arrays.asList(
                        nestedSeqKv(RowKind.INSERT, 4, nestedItem(20, "v0")),
                        nestedSeqKv(RowKind.UPDATE_BEFORE, 1, nestedItem(20, "v1")),
                        nestedSeqKv(RowKind.INSERT, 2, nestedItem(20, "v2")),
                        nestedSeqKv(RowKind.INSERT, 3, nestedItem(20, "v3")),
                        nestedSeqKv(RowKind.INSERT, 5, nestedItem(30, "v4")));

        fn.reset();
        fiveRecordsSeq4.forEach(fn::add);
        assertThat(readPartialNestedItems(fn.getResult())).containsExactly("20:v2", "30:v4");

        fn.reset();
        fiveRecordsSeq4.subList(1, 5).forEach(fn::add);
        KeyValue lastFourSummary = copyNestedSeqKv(fn.getResult(), rowType);
        assertThat(readPartialNestedItems(lastFourSummary)).containsExactly("20:v3", "30:v4");

        fn.reset();
        fn.add(fiveRecordsSeq4.get(0));
        fn.add(lastFourSummary);
        assertThat(readPartialNestedItems(fn.getResult())).containsExactly("20:v2", "30:v4");
        assertAllSplitMergesMatchSinglePass(
                factory, rowType, fiveRecordsSeq4, 1, 2, Arrays.asList("20:v2", "30:v4"));

        // When the older record has sequence 3 instead of 4, +I(3, 20:v3) reaches the group
        // sequence and overwrites 20:v2 across both single-pass and split merges.
        List<KeyValue> fiveRecordsSeq3 =
                Arrays.asList(
                        nestedSeqKv(RowKind.INSERT, 3, nestedItem(20, "v0")),
                        fiveRecordsSeq4.get(1),
                        fiveRecordsSeq4.get(2),
                        fiveRecordsSeq4.get(3),
                        fiveRecordsSeq4.get(4));
        assertAllSplitMergesMatchSinglePass(
                factory, rowType, fiveRecordsSeq3, 1, 2, Arrays.asList("20:v3", "30:v4"));

        // Without any retraction, an unrelated item raising the summary sequence must not cause a
        // lower-sequence item in the summary to overwrite a higher-sequence older item.
        List<KeyValue> nonDeleteRaisedSeq =
                Arrays.asList(
                        nestedSeqKv(RowKind.INSERT, 4, nestedItem(20, "v0")),
                        nestedSeqKv(RowKind.INSERT, 2, nestedItem(20, "v2")),
                        nestedSeqKv(RowKind.INSERT, 5, nestedItem(30, "v4")));
        assertAllSplitMergesMatchSinglePass(
                factory, rowType, nonDeleteRaisedSeq, 1, 2, Arrays.asList("20:v0", "30:v4"));

        // Advancing the group sequence with NULL items (on insert or retract) also preserves the
        // earlier per-item sequence across split merges.
        assertAllSplitMergesMatchSinglePass(
                factory,
                rowType,
                Arrays.asList(
                        nestedSeqKv(RowKind.INSERT, 4, nestedItem(20, "v0")),
                        nestedSeqKv(RowKind.INSERT, 2, nestedItem(20, "v2")),
                        nestedSeqNullItemsKv(RowKind.INSERT, 5)),
                1,
                2,
                Collections.singletonList("20:v0"));
        assertAllSplitMergesMatchSinglePass(
                factory,
                rowType,
                Arrays.asList(
                        nestedSeqKv(RowKind.INSERT, 4, nestedItem(20, "v0")),
                        nestedSeqKv(RowKind.INSERT, 2, nestedItem(20, "v2")),
                        nestedSeqNullItemsKv(RowKind.UPDATE_BEFORE, 5)),
                1,
                2,
                Collections.singletonList("20:v0"));

        // Descending sequence-group sort order and items-before-seq schema layout.
        RowType itemsFirstRowType =
                RowType.builder()
                        .field("pk", DataTypes.INT().notNull())
                        .field("items", DataTypes.ARRAY(itemType))
                        .field("seq", DataTypes.INT())
                        .build();
        Options descOptions = new Options(options.toMap());
        descOptions.set("fields.seq.sequence-group.sort-order", "descending");
        MergeFunctionFactory<KeyValue> descFactory =
                PartialUpdateMergeFunction.factory(
                        descOptions, itemsFirstRowType, ImmutableList.of("pk"));
        List<KeyValue> descFiveRecords =
                Arrays.asList(
                        nestedItemsFirstSeqKv(RowKind.INSERT, 2, nestedItem(20, "v0")),
                        nestedItemsFirstSeqKv(RowKind.UPDATE_BEFORE, 5, nestedItem(20, "v1")),
                        nestedItemsFirstSeqKv(RowKind.INSERT, 4, nestedItem(20, "v2")),
                        nestedItemsFirstSeqKv(RowKind.INSERT, 3, nestedItem(20, "v3")),
                        nestedItemsFirstSeqKv(RowKind.INSERT, 1, nestedItem(30, "v4")));
        assertAllSplitMergesMatchSinglePass(
                descFactory,
                itemsFirstRowType,
                descFiveRecords,
                2,
                1,
                Arrays.asList("20:v2", "30:v4"));

        // Nonempty lower-sequence retraction on NULL items keeps NULL while preserving pending
        // delete.
        KeyValue nullSeq4 = nestedSeqNullItemsKv(RowKind.INSERT, 4);
        KeyValue nullSeq2 = nestedSeqNullItemsKv(RowKind.INSERT, 2);
        fn.reset();
        fn.add(nullSeq4);
        fn.add(nestedSeqKv(RowKind.UPDATE_BEFORE, 1, nestedItem(20, "A")));
        fn.add(nullSeq2);
        assertThat(fn.getResult().value().isNullAt(2)).isTrue();

        fn.reset();
        fn.add(nestedSeqKv(RowKind.UPDATE_BEFORE, 1, nestedItem(20, "A")));
        fn.add(nullSeq2);
        KeyValue nullSplitSummary = copyNestedSeqKv(fn.getResult(), rowType);
        assertThat(nullSplitSummary.value().isNullAt(2)).isTrue();

        fn.reset();
        fn.add(nullSeq4);
        fn.add(nullSplitSummary);
        assertThat(fn.getResult().value().isNullAt(2)).isTrue();

        fn.reset();
        fn.add(nestedSeqKv(RowKind.INSERT, 4, nestedItem(20, "A"), nestedItem(30, "B")));
        fn.add(nullSplitSummary);
        assertThat(readPartialNestedItems(fn.getResult())).containsExactly("30:B");
    }

    private KeyValue nestedSeqKv(RowKind kind, int seq, InternalRow... items) {
        return new KeyValue()
                .replace(
                        GenericRow.of(1),
                        sequence++,
                        kind,
                        GenericRow.of(1, seq, new GenericArray(items)));
    }

    private KeyValue nestedSeqNullItemsKv(RowKind kind, int seq) {
        return new KeyValue()
                .replace(GenericRow.of(1), sequence++, kind, GenericRow.of(1, seq, null));
    }

    private KeyValue nestedItemsFirstSeqKv(RowKind kind, int seq, InternalRow... items) {
        return new KeyValue()
                .replace(
                        GenericRow.of(1),
                        sequence++,
                        kind,
                        GenericRow.of(1, new GenericArray(items), seq));
    }

    private void assertAllSplitMergesMatchSinglePass(
            MergeFunctionFactory<KeyValue> factory,
            RowType rowType,
            List<KeyValue> records,
            int seqFieldIndex,
            int itemsFieldIndex,
            List<String> expectedItems) {
        MergeFunction<KeyValue> singlePass = factory.create();
        singlePass.reset();
        records.forEach(singlePass::add);
        KeyValue expected = copyNestedSeqKv(singlePass.getResult(), rowType);
        assertThat(readPartialNestedItemsAt(expected, itemsFieldIndex)).isEqualTo(expectedItems);
        int expectedSeq = expected.value().getInt(seqFieldIndex);

        for (KeyValue splitMerged : allBinarySplitResults(factory, rowType, records)) {
            assertThat(splitMerged.valueKind()).isEqualTo(expected.valueKind());
            assertThat(splitMerged.value().getInt(seqFieldIndex)).isEqualTo(expectedSeq);
            assertThat(readPartialNestedItemsAt(splitMerged, itemsFieldIndex))
                    .isEqualTo(expectedItems);
        }
    }

    private List<KeyValue> allBinarySplitResults(
            MergeFunctionFactory<KeyValue> factory, RowType rowType, List<KeyValue> records) {
        if (records.size() == 1) {
            return Collections.singletonList(records.get(0));
        }
        List<KeyValue> results = new ArrayList<>();
        MergeFunction<KeyValue> fn = factory.create();
        for (int split = 1; split < records.size(); split++) {
            List<KeyValue> leftCandidates =
                    allBinarySplitResults(factory, rowType, records.subList(0, split));
            List<KeyValue> rightCandidates =
                    allBinarySplitResults(factory, rowType, records.subList(split, records.size()));
            for (KeyValue left : leftCandidates) {
                for (KeyValue right : rightCandidates) {
                    fn.reset();
                    fn.add(left);
                    fn.add(right);
                    results.add(copyNestedSeqKv(fn.getResult(), rowType));
                }
            }
        }
        return results;
    }

    private InternalRow nestedItem(int id, String tag) {
        return GenericRow.of(id, BinaryString.fromString(tag));
    }

    private KeyValue copyNestedSeqKv(KeyValue kv, RowType rowType) {
        return new KeyValue()
                .replace(
                        InternalRowUtils.copyInternalRow(
                                kv.key(), RowType.of(DataTypes.INT().notNull())),
                        kv.sequenceNumber(),
                        kv.valueKind(),
                        InternalRowUtils.copyInternalRow(kv.value(), rowType));
    }

    private java.util.List<String> readPartialNestedItems(KeyValue kv) {
        return readPartialNestedItemsAt(kv, 2);
    }

    private java.util.List<String> readPartialNestedItemsAt(KeyValue kv, int itemsFieldIndex) {
        InternalArray items = kv.value().getArray(itemsFieldIndex);
        java.util.List<String> result = new java.util.ArrayList<>(items.size());
        for (int i = 0; i < items.size(); i++) {
            InternalRow item = items.getRow(i, 2);
            result.add(item.getInt(0) + ":" + item.getString(1));
        }
        java.util.Collections.sort(result);
        return result;
    }

    private MergeFunction<KeyValue> createSequenceGroupDeleteFunction() {
        Options options = new Options();
        options.set("fields.f1.sequence-group", "f2");
        options.set("fields.f3.sequence-group", "f4");
        options.set("partial-update.remove-record-on-sequence-group", "f1");
        RowType rowType =
                RowType.of(
                        DataTypes.INT().notNull(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT(),
                        DataTypes.INT());
        return PartialUpdateMergeFunction.factory(options, rowType, ImmutableList.of("f0"))
                .create();
    }

    private void assertProjectedDelete(
            MergeFunction<KeyValue> function,
            ProjectedRow projection,
            GenericRow inserted,
            GenericRow deleted,
            RowKind expectedKind) {
        function.reset();
        function.add(
                new KeyValue()
                        .replace(
                                GenericRow.of(1),
                                sequence++,
                                RowKind.INSERT,
                                projection.replaceRow(inserted)));
        function.add(
                new KeyValue()
                        .replace(
                                GenericRow.of(1),
                                sequence++,
                                RowKind.DELETE,
                                projection.replaceRow(deleted)));
        assertThat(function.getResult().valueKind())
                .as("delete record %s", deleted)
                .isEqualTo(expectedKind);
    }

    private void add(MergeFunction<KeyValue> function, Integer... f) {
        add(function, RowKind.INSERT, f);
    }

    private void add(MergeFunction<KeyValue> function, RowKind rowKind, Integer... f) {
        function.add(
                new KeyValue().replace(GenericRow.of(1), sequence++, rowKind, GenericRow.of(f)));
    }

    private void addBlobRow(
            MergeFunction<KeyValue> function,
            RowKind rowKind,
            Integer pk,
            Integer name,
            Blob payload,
            Integer ts) {
        function.add(
                new KeyValue()
                        .replace(
                                GenericRow.of(pk),
                                sequence++,
                                rowKind,
                                GenericRow.of(pk, name, payload, ts)));
    }

    private void assertBlobRow(
            MergeFunction<KeyValue> function, Integer pk, Integer name, Blob payload, Integer ts) {
        GenericRow expected = GenericRow.of(pk, name, payload, ts);
        assertThat(function.getResult().value()).isEqualTo(expected);
    }

    private void validate(MergeFunction<KeyValue> function, Integer... f) {
        assertThat(function.getResult().value()).isEqualTo(GenericRow.of(f));
    }
}
