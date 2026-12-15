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

import org.apache.paimon.CoreOptions;
import org.apache.paimon.CoreOptions.SortOrder;
import org.apache.paimon.KeyValue;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.mergetree.compact.aggregate.FieldAggregator;
import org.apache.paimon.mergetree.compact.aggregate.FieldNestedUpdateAgg;
import org.apache.paimon.mergetree.compact.aggregate.factory.FieldAggregatorFactory;
import org.apache.paimon.mergetree.compact.aggregate.factory.FieldLastNonNullValueAggFactory;
import org.apache.paimon.mergetree.compact.aggregate.factory.FieldPrimaryKeyAggFactory;
import org.apache.paimon.options.Options;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.RowKind;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.ArrayUtils;
import org.apache.paimon.utils.FieldsComparator;
import org.apache.paimon.utils.Preconditions;
import org.apache.paimon.utils.UserDefinedSeqComparator;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import static org.apache.paimon.CoreOptions.FIELDS_PREFIX;
import static org.apache.paimon.CoreOptions.FIELDS_SEPARATOR;
import static org.apache.paimon.CoreOptions.PARTIAL_UPDATE_REMOVE_RECORD_ON_DELETE;
import static org.apache.paimon.CoreOptions.PARTIAL_UPDATE_REMOVE_RECORD_ON_SEQUENCE_GROUP;
import static org.apache.paimon.options.ConfigOptions.key;
import static org.apache.paimon.utils.InternalRowUtils.createFieldGetters;
import static org.apache.paimon.utils.InternalRowUtils.getFieldOrNullKeepingWrapper;
import static org.apache.paimon.utils.Preconditions.checkArgument;

/**
 * A {@link MergeFunction} where key is primary key (unique) and value is the partial record, update
 * non-null fields on merge.
 */
public class PartialUpdateMergeFunction implements MergeFunction<KeyValue> {

    public static final String SEQUENCE_GROUP = "sequence-group";
    public static final String SEQUENCE_GROUP_SORT_ORDER = SEQUENCE_GROUP + ".sort-order";
    private static final String SEQUENCE_GROUP_PK_ERROR =
            "The sequence-group '%s' contains primary key field '%s', "
                    + "which is not allowed. Primary key columns cannot be put in sequence-group.";

    public static boolean isSequenceGroupOption(String optionKey) {
        return optionKey.startsWith(FIELDS_PREFIX + ".")
                && optionKey.endsWith("." + SEQUENCE_GROUP);
    }

    public static boolean isSequenceGroupOptionCandidate(String optionKey) {
        return optionKey.startsWith(FIELDS_PREFIX) && optionKey.endsWith(SEQUENCE_GROUP);
    }

    public static List<String> sequenceGroupOrderingFields(String optionKey) {
        checkArgument(
                isSequenceGroupOption(optionKey), "Invalid sequence-group option: %s", optionKey);
        return Arrays.asList(
                optionKey
                        .substring(
                                FIELDS_PREFIX.length() + 1,
                                optionKey.length() - SEQUENCE_GROUP.length() - 1)
                        .split(FIELDS_SEPARATOR));
    }

    public static boolean isSequenceGroupSortOrderOption(String optionKey) {
        return optionKey.startsWith(FIELDS_PREFIX + ".")
                && optionKey.endsWith("." + SEQUENCE_GROUP_SORT_ORDER);
    }

    /** Parses sequence-group sort orders and validates their configuration. */
    public static Map<String, SortOrder> parseSequenceGroupSortOrders(Options options) {
        Map<String, SortOrder> sequenceGroupSortOrders = new HashMap<>();
        for (String optionKey : options.toMap().keySet()) {
            if (isSequenceGroupOptionCandidate(optionKey)) {
                SortOrder order =
                        options.get(
                                key(optionKey + ".sort-order")
                                        .enumType(SortOrder.class)
                                        .defaultValue(SortOrder.ASCENDING));
                sequenceGroupSortOrders.put(optionKey, order);
            }
        }
        for (String optionKey : options.toMap().keySet()) {
            if (isSequenceGroupSortOrderOption(optionKey)) {
                String groupKey =
                        optionKey.substring(0, optionKey.length() - ".sort-order".length());
                checkArgument(
                        sequenceGroupSortOrders.containsKey(groupKey),
                        "Can not set '%s' without defining corresponding sequence group '%s'.",
                        optionKey,
                        groupKey);
            }
        }
        return sequenceGroupSortOrders;
    }

    public static List<String> sequenceGroupProtectedFields(String optionValue) {
        return Arrays.asList(optionValue.split(FIELDS_SEPARATOR));
    }

    private final InternalRow.FieldGetter[] getters;
    private final boolean ignoreDelete;
    private final List<WrapperWithFieldIndex<FieldsComparator>> fieldSeqComparators;
    private final boolean fieldSequenceEnabled;
    private final List<WrapperWithFieldIndex<FieldAggregator>> fieldAggregators;
    private final boolean removeRecordOnDelete;
    private final Map<Integer, FieldsComparator> deleteGroupComparators;
    private final boolean[] nullables;
    private final boolean[] isSequenceField;
    private final boolean[] isNullableNestedUpdateField;
    private final int[] nestedUpdateSequenceFields;

    private InternalRow currentKey;
    private long latestSequenceNumber;
    private GenericRow row;
    @Nullable private final GenericRow previousSeqRow;
    private KeyValue reused;
    private boolean currentDeleteRow;
    private boolean notNullColumnFilled;

    /**
     * If the first value is retract, and no insert record is received, the row kind should be
     * RowKind.DELETE. (Partial update sequence group may not correctly set currentDeleteRow if no
     * RowKind.INSERT value is received)
     */
    private boolean meetInsert;

    protected PartialUpdateMergeFunction(
            InternalRow.FieldGetter[] getters,
            boolean ignoreDelete,
            Map<Integer, FieldsComparator> fieldSeqComparators,
            Map<Integer, FieldAggregator> fieldAggregators,
            boolean fieldSequenceEnabled,
            boolean removeRecordOnDelete,
            Set<Integer> sequenceGroupPartialDelete,
            boolean[] nullables) {
        this.getters = getters;
        this.ignoreDelete = ignoreDelete;
        this.fieldSeqComparators = getKeySortedListFromMap(fieldSeqComparators);
        this.fieldAggregators = getKeySortedListFromMap(fieldAggregators);
        this.fieldSequenceEnabled = fieldSequenceEnabled;
        this.removeRecordOnDelete = removeRecordOnDelete;
        this.deleteGroupComparators = new HashMap<>();
        for (int field : sequenceGroupPartialDelete) {
            deleteGroupComparators.put(field, fieldSeqComparators.get(field));
        }
        this.nullables = nullables;
        this.isSequenceField = new boolean[getters.length];
        fieldSeqComparators.forEach(
                (field, comparator) -> {
                    for (int seqField : comparator.compareFields()) {
                        if (seqField == field) {
                            isSequenceField[field] = true;
                        }
                    }
                });
        this.isNullableNestedUpdateField = new boolean[getters.length];
        Set<Integer> trackedSeqFields = new LinkedHashSet<>();
        fieldAggregators.forEach(
                (field, aggregator) -> {
                    if (fieldSeqComparators.containsKey(field)
                            && aggregator instanceof FieldNestedUpdateAgg) {
                        if (nullables[field]) {
                            isNullableNestedUpdateField[field] = true;
                        }
                        if (((FieldNestedUpdateAgg) aggregator).hasOuterSequenceGroup()) {
                            for (int seqField : fieldSeqComparators.get(field).compareFields()) {
                                trackedSeqFields.add(seqField);
                            }
                        }
                    }
                });
        this.nestedUpdateSequenceFields =
                trackedSeqFields.stream().mapToInt(Integer::intValue).toArray();
        this.previousSeqRow =
                this.nestedUpdateSequenceFields.length > 0 ? new GenericRow(getters.length) : null;
    }

    @Override
    public void reset() {
        this.currentKey = null;
        this.currentDeleteRow = false;
        this.meetInsert = false;
        this.notNullColumnFilled = false;
        this.row = new GenericRow(getters.length);
        if (this.previousSeqRow != null) {
            for (int seqField : this.nestedUpdateSequenceFields) {
                this.previousSeqRow.setField(seqField, null);
            }
        }
        this.latestSequenceNumber = 0;
        fieldAggregators.forEach(w -> w.getValue().reset());
    }

    @Override
    public void add(KeyValue kv) {
        // refresh key object to avoid reference overwritten
        currentKey = kv.key();
        if (kv.valueKind().isRetract()) {

            if (!notNullColumnFilled) {
                initRow(row, kv.value(), !ignoreDelete && fieldSequenceEnabled);
                notNullColumnFilled = true;
            }

            // In 0.7- versions, the delete records might be written into data file even when
            // ignore-delete configured, so ignoreDelete still needs to be checked
            if (ignoreDelete) {
                return;
            }

            latestSequenceNumber = kv.sequenceNumber();

            if (fieldSequenceEnabled) {
                retractWithSequenceGroup(kv);
                return;
            }

            if (removeRecordOnDelete) {
                if (kv.valueKind() == RowKind.DELETE) {
                    currentDeleteRow = true;
                    row = new GenericRow(getters.length);
                    initRow(row, kv.value());
                }
                return;
            }

            String msg =
                    String.join(
                            "\n",
                            "By default, Partial update can not accept delete records,"
                                    + " you can choose one of the following solutions:",
                            "1. Configure 'ignore-delete' to ignore delete records.",
                            "2. Configure 'partial-update.remove-record-on-delete' to remove the whole row when receiving delete records.",
                            "3. Configure 'sequence-group's to retract partial columns. Also configure 'partial-update.remove-record-on-sequence-group' to remove the whole row when receiving deleted records of `specified sequence group`.");

            throw new IllegalArgumentException(msg);
        }

        latestSequenceNumber = kv.sequenceNumber();
        if (fieldSeqComparators.isEmpty()) {
            if (currentDeleteRow) {
                // The record was removed by the previous delete, so later records start a new
                // row instead of keeping the deleted record's values in their null fields.
                currentDeleteRow = false;
                row = new GenericRow(getters.length);
            }
            updateNonNullFields(kv);
        } else {
            updateWithSequenceGroup(kv);
        }
        meetInsert = true;
        notNullColumnFilled = true;
    }

    private void updateNonNullFields(KeyValue kv) {
        for (int i = 0; i < getters.length; i++) {
            Object field = getters[i].getFieldOrNull(kv.value());
            if (field != null) {
                row.setField(i, field);
            } else {
                if (!nullables[i]) {
                    throw new IllegalArgumentException("Field " + i + " can not be null");
                }
            }
        }
    }

    private void updateWithSequenceGroup(KeyValue kv) {
        snapshotNestedUpdateSequenceFields();

        Iterator<WrapperWithFieldIndex<FieldsComparator>> comparatorIter =
                fieldSeqComparators.iterator();
        WrapperWithFieldIndex<FieldsComparator> curComparator =
                comparatorIter.hasNext() ? comparatorIter.next() : null;
        Iterator<WrapperWithFieldIndex<FieldAggregator>> aggIter = fieldAggregators.iterator();
        WrapperWithFieldIndex<FieldAggregator> curAgg = aggIter.hasNext() ? aggIter.next() : null;

        boolean[] isProcessedSequenceField = new boolean[getters.length];
        for (int i = 0; i < getters.length; i++) {
            FieldsComparator seqComparator = null;
            if (curComparator != null && curComparator.fieldIndex == i) {
                seqComparator = curComparator.getValue();
                curComparator = comparatorIter.hasNext() ? comparatorIter.next() : null;
            }

            FieldAggregator aggregator = null;
            if (curAgg != null && curAgg.fieldIndex == i) {
                aggregator = curAgg.getValue();
                curAgg = aggIter.hasNext() ? aggIter.next() : null;
            }

            Object accumulator = row.getRawField(i);
            if (seqComparator != null) {
                // Skip if this field has already been processed as part of a sequence group
                if (isProcessedSequenceField[i]) {
                    continue;
                }

                if (isEmptySequenceGroup(kv, seqComparator, isProcessedSequenceField)) {
                    // skip null sequence group
                    continue;
                }

                Object field =
                        aggregator == null
                                ? getters[i].getFieldOrNull(kv.value())
                                : getFieldOrNullKeepingWrapper(kv.value(), i, getters[i]);
                if (seqComparator.compare(kv.value(), row) >= 0) {
                    // Multiple sequence fields should be updated at once.
                    if (isSequenceField[i]) {
                        for (int fieldIndex : seqComparator.compareFields()) {
                            if (deleteGroupComparators.containsKey(fieldIndex)) {
                                currentDeleteRow = false;
                            }
                            row.setField(
                                    fieldIndex, getters[fieldIndex].getFieldOrNull(kv.value()));
                            // Mark these sequence fields as processed
                            isProcessedSequenceField[fieldIndex] = true;
                        }
                        continue;
                    }
                    row.setField(
                            i,
                            aggregator == null
                                    ? field
                                    : aggregateWithSequenceGroup(
                                            aggregator, accumulator, field, kv.value()));
                } else if (aggregator != null) {
                    row.setField(
                            i, aggregateReversedWithSequenceGroup(aggregator, accumulator, field));
                }
            } else {
                Object field =
                        aggregator == null
                                ? getters[i].getFieldOrNull(kv.value())
                                : getFieldOrNullKeepingWrapper(kv.value(), i, getters[i]);
                if (aggregator != null) {
                    row.setField(i, aggregator.agg(accumulator, field));
                } else if (field != null) {
                    row.setField(i, field);
                }
            }
        }
    }

    private boolean isEmptySequenceGroup(
            KeyValue kv, FieldsComparator comparator, boolean[] isProcessedSequenceField) {
        for (int fieldIndex : comparator.compareFields()) {
            if (getters[fieldIndex].getFieldOrNull(kv.value()) != null) {
                return false;
            }
        }

        // Mark these sequence fields as processed
        for (int fieldIndex : comparator.compareFields()) {
            isProcessedSequenceField[fieldIndex] = true;
        }

        return true;
    }

    private void retractWithSequenceGroup(KeyValue kv) {
        boolean[] isProcessedSequenceField = new boolean[getters.length];
        if (kv.valueKind() == RowKind.DELETE) {
            // Evaluate whole-row deletes against the row before retracting any fields.
            for (FieldsComparator comparator : deleteGroupComparators.values()) {
                if (!isEmptySequenceGroup(kv, comparator, isProcessedSequenceField)
                        && comparator.compare(kv.value(), row) >= 0) {
                    currentDeleteRow = true;
                    row = new GenericRow(getters.length);
                    initRow(row, kv.value());
                    return;
                }
            }
        }

        snapshotNestedUpdateSequenceFields();
        Set<Integer> updatedSequenceFields = new HashSet<>();
        Iterator<WrapperWithFieldIndex<FieldsComparator>> comparatorIter =
                fieldSeqComparators.iterator();
        WrapperWithFieldIndex<FieldsComparator> curComparator =
                comparatorIter.hasNext() ? comparatorIter.next() : null;
        Iterator<WrapperWithFieldIndex<FieldAggregator>> aggIter = fieldAggregators.iterator();
        WrapperWithFieldIndex<FieldAggregator> curAgg = aggIter.hasNext() ? aggIter.next() : null;

        for (int i = 0; i < getters.length; i++) {
            FieldsComparator seqComparator = null;
            if (curComparator != null && curComparator.fieldIndex == i) {
                seqComparator = curComparator.getValue();
                curComparator = comparatorIter.hasNext() ? comparatorIter.next() : null;
            }

            FieldAggregator aggregator = null;
            if (curAgg != null && curAgg.fieldIndex == i) {
                aggregator = curAgg.getValue();
                curAgg = aggIter.hasNext() ? aggIter.next() : null;
            }

            if (seqComparator != null) {
                // Skip if this field has already been processed as part of a sequence group
                if (isProcessedSequenceField[i]) {
                    continue;
                }

                if (isEmptySequenceGroup(kv, seqComparator, isProcessedSequenceField)) {
                    // skip null sequence group
                    continue;
                }

                if (seqComparator.compare(kv.value(), row) >= 0) {
                    // Multiple sequence fields should be updated at once.
                    if (isSequenceField[i]) {
                        for (int field : seqComparator.compareFields()) {
                            if (updatedSequenceFields.add(field)) {
                                row.setField(field, getters[field].getFieldOrNull(kv.value()));
                            }
                            // Mark these sequence fields as processed
                            isProcessedSequenceField[field] = true;
                        }
                    } else {
                        // retract normal field
                        if (aggregator == null) {
                            row.setField(i, null);
                        } else {
                            // retract agg field
                            Object accumulator = row.getRawField(i);
                            row.setField(
                                    i,
                                    retractAggregatorWithSequenceGroup(
                                            aggregator,
                                            accumulator,
                                            getFieldOrNullKeepingWrapper(kv.value(), i, getters[i]),
                                            kv.value()));
                        }
                    }
                } else if (aggregator != null) {
                    // retract agg field for old sequence
                    Object accumulator = row.getRawField(i);
                    row.setField(
                            i,
                            retractAggregatorWithSequenceGroup(
                                    aggregator,
                                    accumulator,
                                    getFieldOrNullKeepingWrapper(kv.value(), i, getters[i]),
                                    previousSeqRow));
                }
            }
        }
    }

    private void snapshotNestedUpdateSequenceFields() {
        if (previousSeqRow != null) {
            for (int seqField : nestedUpdateSequenceFields) {
                previousSeqRow.setField(seqField, row.getField(seqField));
            }
        }
    }

    private Object aggregateWithSequenceGroup(
            FieldAggregator aggregator,
            Object accumulator,
            @Nullable Object field,
            InternalRow inputRow) {
        if (aggregator instanceof FieldNestedUpdateAgg
                && ((FieldNestedUpdateAgg) aggregator).hasOuterSequenceGroup()) {
            return ((FieldNestedUpdateAgg) aggregator)
                    .aggWithSequenceGroup(accumulator, field, previousSeqRow, inputRow);
        }
        return aggregator.agg(accumulator, field);
    }

    private Object aggregateReversedWithSequenceGroup(
            FieldAggregator aggregator, Object accumulator, @Nullable Object field) {
        if (aggregator instanceof FieldNestedUpdateAgg
                && ((FieldNestedUpdateAgg) aggregator).hasOuterSequenceGroup()) {
            return ((FieldNestedUpdateAgg) aggregator)
                    .aggReversedWithSequenceGroup(accumulator, field, previousSeqRow);
        }
        return aggregator.aggReversed(accumulator, field);
    }

    private Object retractAggregatorWithSequenceGroup(
            FieldAggregator aggregator,
            Object accumulator,
            @Nullable Object retractField,
            @Nullable InternalRow resultingSeqRow) {
        if (aggregator instanceof FieldNestedUpdateAgg
                && ((FieldNestedUpdateAgg) aggregator).hasOuterSequenceGroup()) {
            return ((FieldNestedUpdateAgg) aggregator)
                    .retractWithSequenceGroup(
                            accumulator, retractField, previousSeqRow, resultingSeqRow);
        }
        return aggregator.retract(accumulator, retractField);
    }

    private void initRow(GenericRow row, InternalRow value) {
        initRow(row, value, false);
    }

    private void initRow(
            GenericRow row, InternalRow value, boolean skipNullableNestedUpdateFields) {
        for (int i = 0; i < getters.length; i++) {
            Object field = getters[i].getFieldOrNull(value);
            if (!nullables[i] && field == null) {
                throw new IllegalArgumentException("Field " + i + " can not be null");
            }
            row.setField(
                    i,
                    skipNullableNestedUpdateFields && isNullableNestedUpdateField[i]
                            ? null
                            : field);
        }
    }

    @Override
    public KeyValue getResult() {
        if (reused == null) {
            reused = new KeyValue();
        }

        RowKind rowKind = currentDeleteRow || !meetInsert ? RowKind.DELETE : RowKind.INSERT;
        return reused.replace(currentKey, latestSequenceNumber, rowKind, row);
    }

    @Override
    public boolean requireCopy() {
        return false;
    }

    public static MergeFunctionFactory<KeyValue> factory(
            Options options, RowType rowType, List<String> primaryKeys) {
        return new Factory(options, rowType, primaryKeys);
    }

    private static class Factory implements MergeFunctionFactory<KeyValue> {

        private static final long serialVersionUID = 2L;

        private final boolean ignoreDelete;
        private final RowType rowType;

        private final Map<Integer, Supplier<FieldsComparator>> fieldSeqComparators;

        private final Map<Integer, Supplier<FieldAggregator>> fieldAggregators;

        private final boolean removeRecordOnDelete;

        private Set<Integer> sequenceGroupPartialDelete;

        private Factory(Options options, RowType rowType, List<String> primaryKeys) {
            this.ignoreDelete = options.get(CoreOptions.IGNORE_DELETE);
            this.rowType = rowType;
            this.removeRecordOnDelete = options.get(PARTIAL_UPDATE_REMOVE_RECORD_ON_DELETE);
            String removeRecordOnSequenceGroup =
                    options.get(PARTIAL_UPDATE_REMOVE_RECORD_ON_SEQUENCE_GROUP);
            this.sequenceGroupPartialDelete = new HashSet<>();

            List<String> fieldNames = rowType.getFieldNames();
            this.fieldSeqComparators = new HashMap<>();
            Map<String, Integer> sequenceGroupMap = new HashMap<>();
            Map<String, String> sequenceGroupByOrderingField = new HashMap<>();
            Map<String, SortOrder> sequenceGroupSortOrders = parseSequenceGroupSortOrders(options);
            List<String> allSequenceFields = new ArrayList<>();
            List<String> fieldsProtectedBySequenceGroup = new ArrayList<>();
            for (Map.Entry<String, String> entry : options.toMap().entrySet()) {
                String k = entry.getKey();
                String v = entry.getValue();
                if (isSequenceGroupOptionCandidate(k)) {
                    int[] sequenceFields =
                            sequenceGroupOrderingFields(k).stream()
                                    .mapToInt(fieldName -> requireField(fieldName, fieldNames))
                                    .toArray();

                    for (int field : sequenceFields) {
                        String fieldName = fieldNames.get(field);
                        String previousGroup =
                                sequenceGroupByOrderingField.putIfAbsent(fieldName, k);
                        checkArgument(
                                previousGroup == null || previousGroup.equals(k),
                                "Sequence field '%s' is shared by sequence groups '%s' and '%s'. "
                                        + "Ordering fields must not overlap between sequence groups.",
                                fieldName,
                                previousGroup,
                                k);
                    }

                    SortOrder sortOrder = sequenceGroupSortOrders.get(k);
                    Supplier<FieldsComparator> userDefinedSeqComparator =
                            () ->
                                    UserDefinedSeqComparator.create(
                                            rowType,
                                            sequenceFields,
                                            sortOrder == SortOrder.ASCENDING);
                    sequenceGroupProtectedFields(v).stream()
                            .map(fieldName -> requireField(fieldName, fieldNames))
                            .forEach(
                                    field -> {
                                        String protectedFieldName = fieldNames.get(field);
                                        if (primaryKeys.contains(protectedFieldName)) {
                                            throw new IllegalArgumentException(
                                                    String.format(
                                                            SEQUENCE_GROUP_PK_ERROR,
                                                            k,
                                                            protectedFieldName));
                                        }
                                        if (fieldSeqComparators.containsKey(field)) {
                                            throw new IllegalArgumentException(
                                                    String.format(
                                                            "Field %s is defined repeatedly by multiple groups: %s",
                                                            fieldNames.get(field), k));
                                        }
                                        fieldSeqComparators.put(field, userDefinedSeqComparator);
                                        fieldsProtectedBySequenceGroup.add(protectedFieldName);
                                    });

                    // add self
                    for (int index : sequenceFields) {
                        String fieldName = fieldNames.get(index);
                        if (primaryKeys.contains(fieldName)) {
                            throw new IllegalArgumentException(
                                    String.format(SEQUENCE_GROUP_PK_ERROR, k, fieldName));
                        }
                        allSequenceFields.add(fieldName);
                        fieldSeqComparators.put(index, userDefinedSeqComparator);
                        sequenceGroupMap.put(fieldName, index);
                    }
                }
            }
            this.fieldAggregators =
                    createFieldAggregators(
                            rowType,
                            primaryKeys,
                            allSequenceFields,
                            fieldsProtectedBySequenceGroup,
                            new CoreOptions(options));

            // check if partial-update.remove-record-on-delete and ignore-delete are enabled at the
            Preconditions.checkState(
                    !(removeRecordOnDelete && ignoreDelete),
                    String.format(
                            "%s and %s have conflicting behavior so should not be enabled at the same time.",
                            CoreOptions.IGNORE_DELETE.key(),
                            PARTIAL_UPDATE_REMOVE_RECORD_ON_DELETE.key()));

            // check if partial-update.remove-record-on-sequence-grou and ignore-delete are enabled
            // at the same time.
            Preconditions.checkState(
                    !(removeRecordOnSequenceGroup != null && ignoreDelete),
                    String.format(
                            "%s and %s have conflicting behavior so should not be enabled at the same time.",
                            CoreOptions.IGNORE_DELETE.key(),
                            PARTIAL_UPDATE_REMOVE_RECORD_ON_SEQUENCE_GROUP.key()));

            // check if partial-update.remove-record-on-delete and sequence-group are enabled at the
            // same time.
            Preconditions.checkState(
                    !removeRecordOnDelete || fieldSeqComparators.isEmpty(),
                    String.format(
                            "%s and %s have conflicting behavior so should not be enabled at the same time.",
                            SEQUENCE_GROUP, PARTIAL_UPDATE_REMOVE_RECORD_ON_DELETE.key()));

            if (removeRecordOnSequenceGroup != null) {
                List<String> sequenceGroupFields =
                        Arrays.asList(removeRecordOnSequenceGroup.split(FIELDS_SEPARATOR));
                Preconditions.checkState(
                        sequenceGroupMap.keySet().containsAll(sequenceGroupFields),
                        String.format(
                                "field '%s' defined in '%s' option must be part of sequence groups",
                                removeRecordOnSequenceGroup,
                                PARTIAL_UPDATE_REMOVE_RECORD_ON_SEQUENCE_GROUP.key()));
                sequenceGroupPartialDelete =
                        sequenceGroupFields.stream()
                                .map(sequenceGroupMap::get)
                                .collect(Collectors.toSet());
            }
        }

        @Override
        public MergeFunction<KeyValue> create(@Nullable RowType readType) {
            RowType targetType = readType != null ? readType : rowType;
            Map<Integer, FieldsComparator> projectedSeqComparators = new HashMap<>();
            Map<Integer, FieldAggregator> projectedAggregators = new HashMap<>();
            Set<Integer> projectedSequenceGroupPartialDelete = sequenceGroupPartialDelete;

            if (readType != null) {
                // Build index mapping from table schema to read schema
                List<String> readFieldNames = readType.getFieldNames();
                Map<Integer, Integer> indexMap = new HashMap<>();
                for (int i = 0; i < readType.getFieldCount(); i++) {
                    String fieldName = readFieldNames.get(i);
                    int oldIndex = rowType.getFieldIndex(fieldName);
                    if (oldIndex >= 0) {
                        indexMap.put(oldIndex, i);
                    }
                }

                // Remap sequence comparators
                fieldSeqComparators.forEach(
                        (field, comparatorSupplier) -> {
                            int newField = indexMap.getOrDefault(field, -1);
                            if (newField != -1) {
                                FieldsComparator comparator = comparatorSupplier.get();
                                int[] newSequenceFields =
                                        Arrays.stream(comparator.compareFields())
                                                .map(
                                                        index -> {
                                                            int newIndex =
                                                                    indexMap.getOrDefault(
                                                                            index, -1);
                                                            if (newIndex == -1) {
                                                                throw new RuntimeException(
                                                                        String.format(
                                                                                "Can not find new sequence field "
                                                                                        + "for new field. new field "
                                                                                        + "index is %s",
                                                                                newField));
                                                            }
                                                            return newIndex;
                                                        })
                                                .toArray();
                                projectedSeqComparators.put(
                                        newField,
                                        UserDefinedSeqComparator.create(
                                                readType,
                                                newSequenceFields,
                                                comparator.isAscendingOrder()));
                            }
                        });

                // Remap field aggregators
                for (int oldIndex : indexMap.keySet()) {
                    if (fieldAggregators.containsKey(oldIndex)) {
                        int newIndex = indexMap.get(oldIndex);
                        projectedAggregators.put(newIndex, fieldAggregators.get(oldIndex).get());
                    }
                }

                projectedSequenceGroupPartialDelete =
                        sequenceGroupPartialDelete.stream()
                                .filter(indexMap::containsKey)
                                .map(indexMap::get)
                                .collect(Collectors.toSet());
            } else {
                // Use original mappings
                this.fieldSeqComparators.forEach(
                        (f, supplier) -> projectedSeqComparators.put(f, supplier.get()));
                this.fieldAggregators.forEach(
                        (f, supplier) -> projectedAggregators.put(f, supplier.get()));
            }

            projectedAggregators.forEach(
                    (field, aggregator) -> {
                        if (aggregator instanceof FieldNestedUpdateAgg) {
                            FieldsComparator seqComparator = projectedSeqComparators.get(field);
                            if (seqComparator != null) {
                                ((FieldNestedUpdateAgg) aggregator)
                                        .configureOuterSequenceGroup(
                                                targetType,
                                                seqComparator.compareFields(),
                                                seqComparator.isAscendingOrder());
                            }
                        }
                    });

            List<DataType> fieldTypes = targetType.getFieldTypes();
            return new PartialUpdateMergeFunction(
                    createFieldGetters(fieldTypes),
                    ignoreDelete,
                    projectedSeqComparators,
                    projectedAggregators,
                    !fieldSeqComparators.isEmpty(),
                    removeRecordOnDelete,
                    projectedSequenceGroupPartialDelete,
                    ArrayUtils.toPrimitiveBoolean(
                            fieldTypes.stream().map(DataType::isNullable).toArray(Boolean[]::new)));
        }

        @Override
        public RowType adjustReadType(RowType readType) {
            if (fieldSeqComparators.isEmpty()) {
                return readType;
            }

            LinkedHashSet<DataField> extraFields = new LinkedHashSet<>();
            List<String> readFieldNames = readType.getFieldNames();
            LinkedHashSet<Integer> requiredFields =
                    readFieldNames.stream()
                            .map(rowType::getFieldIndex)
                            .collect(Collectors.toCollection(LinkedHashSet::new));
            // These groups determine whether the whole row exists, even for an empty projection.
            sequenceGroupPartialDelete.stream().sorted().forEach(requiredFields::add);
            for (int index : requiredFields) {
                Supplier<FieldsComparator> comparatorSupplier = fieldSeqComparators.get(index);
                if (comparatorSupplier == null) {
                    continue;
                }

                FieldsComparator comparator = comparatorSupplier.get();
                for (int fieldIndex : comparator.compareFields()) {
                    DataField field = rowType.getFields().get(fieldIndex);
                    if (!readFieldNames.contains(field.name())) {
                        extraFields.add(field);
                    }
                }
            }

            if (extraFields.isEmpty()) {
                return readType;
            }

            List<DataField> allFields = new ArrayList<>(readType.getFields());
            allFields.addAll(extraFields);
            return new RowType(allFields);
        }

        private int requireField(String fieldName, List<String> fieldNames) {
            int field = fieldNames.indexOf(fieldName);
            if (field == -1) {
                throw new IllegalArgumentException(
                        String.format("Field %s can not be found in table schema", fieldName));
            }

            return field;
        }

        /**
         * Creating aggregation function for the columns.
         *
         * @return The aggregators for each column.
         */
        private Map<Integer, Supplier<FieldAggregator>> createFieldAggregators(
                RowType rowType,
                List<String> primaryKeys,
                List<String> allSequenceFields,
                List<String> fieldsProtectedBySequenceGroup,
                CoreOptions options) {

            List<String> fieldNames = rowType.getFieldNames();
            List<DataType> fieldTypes = rowType.getFieldTypes();
            Map<Integer, Supplier<FieldAggregator>> fieldAggregators = new HashMap<>();
            for (int i = 0; i < fieldNames.size(); i++) {
                String fieldName = fieldNames.get(i);
                DataType fieldType = fieldTypes.get(i);

                String aggFuncName =
                        getAggFuncName(
                                fieldName,
                                options,
                                primaryKeys,
                                allSequenceFields,
                                fieldsProtectedBySequenceGroup);
                if (aggFuncName != null) {
                    fieldAggregators.put(
                            i,
                            () ->
                                    FieldAggregatorFactory.create(
                                            fieldType, fieldName, aggFuncName, options));
                }
            }
            return fieldAggregators;
        }
    }

    @Nullable
    public static String getAggFuncName(
            String fieldName,
            CoreOptions options,
            List<String> primaryKeys,
            List<String> sequenceFields,
            List<String> fieldsProtectedBySequenceGroup) {
        if (sequenceFields.contains(fieldName)) {
            // no agg for sequence fields
            return null;
        }

        if (primaryKeys.contains(fieldName)) {
            // aggregate by primary keys, so they do not aggregate
            return FieldPrimaryKeyAggFactory.NAME;
        }

        String aggFuncName = options.fieldAggFunc(fieldName);
        if (aggFuncName == null) {
            aggFuncName = options.fieldsDefaultFunc();
        }

        if (aggFuncName != null) {
            // last_non_null_value doesn't require sequence group
            checkArgument(
                    aggFuncName.equals(FieldLastNonNullValueAggFactory.NAME)
                            || fieldsProtectedBySequenceGroup.contains(fieldName),
                    "Must use sequence group for aggregation functions but not found for field %s.",
                    fieldName);
        }
        return aggFuncName;
    }

    private <T> List<WrapperWithFieldIndex<T>> getKeySortedListFromMap(Map<Integer, T> map) {
        List<WrapperWithFieldIndex<T>> res = new ArrayList<>();
        map.forEach(
                (index, value) -> {
                    res.add(new WrapperWithFieldIndex<>(value, index));
                });
        Collections.sort(res);
        return res;
    }

    private static class WrapperWithFieldIndex<T> implements Comparable<WrapperWithFieldIndex<T>> {
        private final T value;
        private final int fieldIndex;

        WrapperWithFieldIndex(T value, int fieldIndex) {
            this.value = value;
            this.fieldIndex = fieldIndex;
        }

        @Override
        public int compareTo(PartialUpdateMergeFunction.WrapperWithFieldIndex<T> o) {
            return this.fieldIndex - o.fieldIndex;
        }

        public T getValue() {
            return value;
        }
    }
}
