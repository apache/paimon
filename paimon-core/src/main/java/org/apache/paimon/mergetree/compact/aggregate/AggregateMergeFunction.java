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

import org.apache.paimon.CoreOptions;
import org.apache.paimon.KeyValue;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.mergetree.compact.MergeFunction;
import org.apache.paimon.mergetree.compact.MergeFunctionFactory;
import org.apache.paimon.mergetree.compact.aggregate.factory.FieldAggregatorFactory;
import org.apache.paimon.mergetree.compact.aggregate.factory.FieldLastNonNullValueAggFactory;
import org.apache.paimon.mergetree.compact.aggregate.factory.FieldLastValueAggFactory;
import org.apache.paimon.mergetree.compact.aggregate.factory.FieldPrimaryKeyAggFactory;
import org.apache.paimon.options.Options;
import org.apache.paimon.types.ArrayType;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.RowKind;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.ArrayUtils;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.apache.paimon.utils.InternalRowUtils.createFieldGetters;
import static org.apache.paimon.utils.Preconditions.checkNotNull;

/**
 * A {@link MergeFunction} where key is primary key (unique) and value is the partial record,
 * pre-aggregate non-null fields on merge.
 */
public class AggregateMergeFunction implements MergeFunction<KeyValue> {

    private final InternalRow.FieldGetter[] getters;
    private final FieldAggregator[] aggregators;
    private final boolean[] nullables;

    private KeyValue latestKv;
    private GenericRow row;
    private KeyValue reused;
    private boolean currentDeleteRow;
    private final boolean removeRecordOnDelete;

    public AggregateMergeFunction(
            InternalRow.FieldGetter[] getters,
            FieldAggregator[] aggregators,
            boolean removeRecordOnDelete,
            boolean[] nullables) {
        this.getters = getters;
        this.aggregators = aggregators;
        this.removeRecordOnDelete = removeRecordOnDelete;
        this.nullables = nullables;
    }

    @Override
    public void reset() {
        this.latestKv = null;
        this.row = new GenericRow(getters.length);
        Arrays.stream(aggregators).forEach(FieldAggregator::reset);
        this.currentDeleteRow = false;
    }

    @Override
    public void add(KeyValue kv) {
        latestKv = kv;

        if (removeRecordOnDelete && kv.valueKind() == RowKind.DELETE) {
            currentDeleteRow = true;
            row = new GenericRow(getters.length);
            initRow(row, kv.value());
            return;
        }
        if (currentDeleteRow) {
            // The record was removed by the previous delete, so later records start a new
            // aggregation instead of accumulating onto the deleted record's values.
            currentDeleteRow = false;
            row = new GenericRow(getters.length);
            Arrays.stream(aggregators).forEach(FieldAggregator::reset);
        }

        boolean isRetract = kv.valueKind().isRetract();
        for (int i = 0; i < getters.length; i++) {
            FieldAggregator fieldAggregator = aggregators[i];
            Object accumulator = getters[i].getFieldOrNull(row);
            Object inputField = getters[i].getFieldOrNull(kv.value());
            Object mergedField =
                    isRetract
                            ? fieldAggregator.retract(accumulator, inputField)
                            : fieldAggregator.agg(accumulator, inputField);
            row.setField(i, mergedField);
        }
    }

    private void initRow(GenericRow row, InternalRow value) {
        for (int i = 0; i < getters.length; i++) {
            Object field = getters[i].getFieldOrNull(value);
            if (!nullables[i] && field == null) {
                throw new IllegalArgumentException("Field " + i + " can not be null");
            }
            row.setField(i, field);
        }
    }

    @Override
    public KeyValue getResult() {
        checkNotNull(
                latestKv,
                "Trying to get result from merge function without any input. This is unexpected.");

        if (reused == null) {
            reused = new KeyValue();
        }
        RowKind rowKind = currentDeleteRow ? RowKind.DELETE : RowKind.INSERT;
        return reused.replace(latestKv.key(), latestKv.sequenceNumber(), rowKind, row);
    }

    @Override
    public boolean requireCopy() {
        return false;
    }

    public static MergeFunctionFactory<KeyValue> factory(
            Options conf, RowType rowType, List<String> primaryKeys) {
        return new Factory(conf, rowType, primaryKeys);
    }

    /** Creates aggregators for the value layout selected by the reader. */
    public static class Factory implements MergeFunctionFactory<KeyValue> {

        private static final long serialVersionUID = 2L;

        private final CoreOptions options;
        private final RowType rowType;
        private final List<String> primaryKeys;
        private final boolean removeRecordOnDelete;

        private Factory(Options conf, RowType rowType, List<String> primaryKeys) {
            this.options = new CoreOptions(conf);
            this.rowType = rowType;
            this.primaryKeys = primaryKeys;
            this.removeRecordOnDelete = options.aggregationRemoveRecordOnDelete();
        }

        @Override
        public RowType adjustReadType(RowType readType) {
            return adjustReadType(readType, new AggregateReadType(field -> field), true);
        }

        /** Resolve dependencies using the schema history available to the split reader. */
        public RowType adjustReadType(
                RowType readType, AggregateReadType planner, boolean mayHaveRetracts) {
            return planner.adjust(
                    readType, rowType, options, this::aggregateFunction, mayHaveRetracts);
        }

        /** Whether the read includes an array aggregate, optionally requiring a changed layout. */
        public boolean hasArrayAggregate(RowType projection, boolean nestedOnly) {
            for (DataField field : projection.getFields()) {
                if (isArrayAggregate(field)) {
                    DataField original = rowType.getField(field.id());
                    if (!nestedOnly
                            || !field.type().equals(original.type())
                            || !field.name().equals(original.name())) {
                        return true;
                    }
                }
            }
            return false;
        }

        public boolean isArrayAggregate(DataField field) {
            return field.type() instanceof ArrayType
                    && rowType.containsField(field.id())
                    && AggregateReadType.isArrayAggregate(
                            aggregateFunction(rowType.getField(field.id()).name()));
        }

        /** Restrict input alignment to aggregate arrays, leaving sibling projections intact. */
        public RowType alignArrayInput(RowType input, RowType source) {
            List<DataField> fields = null;
            for (int i = 0; i < input.getFieldCount(); i++) {
                DataField field = input.getFields().get(i);
                if (!source.containsField(field.id()) || !isArrayAggregate(field)) {
                    continue;
                }
                DataType type =
                        AggregateReadType.alignInput(
                                field.type(), source.getField(field.id()).type());
                if (!type.equals(field.type())) {
                    if (fields == null) {
                        fields = new ArrayList<>(input.getFields());
                    }
                    fields.set(i, field.newType(type));
                }
            }
            return fields == null ? input : input.copy(fields);
        }

        private String aggregateFunction(String name) {
            return getAggFuncName(name, options, primaryKeys, options.sequenceField());
        }

        @Override
        public MergeFunction<KeyValue> create(@Nullable RowType readType) {
            RowType targetType = readType != null ? readType : rowType;
            List<String> fieldNames = targetType.getFieldNames();
            List<DataType> fieldTypes = targetType.getFieldTypes();

            FieldAggregator[] fieldAggregators = new FieldAggregator[fieldNames.size()];
            List<String> sequenceFields = options.sequenceField();
            for (int i = 0; i < fieldNames.size(); i++) {
                String fieldName = fieldNames.get(i);
                DataType fieldType = fieldTypes.get(i);
                String aggFuncName =
                        getAggFuncName(fieldName, options, primaryKeys, sequenceFields);
                fieldAggregators[i] =
                        FieldAggregatorFactory.create(fieldType, fieldName, aggFuncName, options);
            }

            return new AggregateMergeFunction(
                    createFieldGetters(fieldTypes),
                    fieldAggregators,
                    removeRecordOnDelete,
                    ArrayUtils.toPrimitiveBoolean(
                            fieldTypes.stream().map(DataType::isNullable).toArray(Boolean[]::new)));
        }
    }

    public static String getAggFuncName(
            String fieldName,
            CoreOptions options,
            List<String> primaryKeys,
            List<String> sequenceFields) {

        if (sequenceFields.contains(fieldName)) {
            // no agg for sequence fields, use last_value to do cover
            return FieldLastValueAggFactory.NAME;
        }

        if (primaryKeys.contains(fieldName)) {
            // aggregate by primary keys, so they do not aggregate
            return FieldPrimaryKeyAggFactory.NAME;
        }

        String aggFuncName = options.fieldAggFunc(fieldName);
        if (aggFuncName == null) {
            aggFuncName = options.fieldsDefaultFunc();
        }
        if (aggFuncName == null) {
            // final default agg func
            aggFuncName = FieldLastNonNullValueAggFactory.NAME;
        }
        return aggFuncName;
    }
}
