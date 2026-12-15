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
import org.apache.paimon.codegen.Projection;
import org.apache.paimon.codegen.RecordComparator;
import org.apache.paimon.codegen.RecordEqualiser;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.Blob;
import org.apache.paimon.data.Decimal;
import org.apache.paimon.data.GenericArray;
import org.apache.paimon.data.InternalArray;
import org.apache.paimon.data.InternalMap;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.InternalVector;
import org.apache.paimon.data.Timestamp;
import org.apache.paimon.data.WrappedGenericArray;
import org.apache.paimon.data.variant.Variant;
import org.apache.paimon.types.ArrayType;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.RowType;

import javax.annotation.Nullable;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.UnaryOperator;

import static org.apache.paimon.codegen.CodeGenUtils.newProjection;
import static org.apache.paimon.codegen.CodeGenUtils.newRecordComparator;
import static org.apache.paimon.codegen.CodeGenUtils.newRecordEqualiser;
import static org.apache.paimon.utils.Preconditions.checkArgument;
import static org.apache.paimon.utils.Preconditions.checkNotNull;

/**
 * Used to update a field which representing a nested table. The data type of nested table field is
 * {@code ARRAY<ROW>}.
 */
public class FieldNestedUpdateAgg extends FieldAggregator {

    private static final long serialVersionUID = 1L;

    private static final TombstoneLog EMPTY_TOMBSTONES = new TombstoneLog(null);

    private final int nestedFields;

    @Nullable private final Projection keyProjection;
    @Nullable private final RecordEqualiser elementEqualiser;

    @Nullable private final Projection sequenceProjection;
    @Nullable private final RecordComparator sequenceComparator;
    private final boolean hasSequenceField;

    private final CoreOptions.NestedKeyNullStrategy nestedKeyNullStrategy;
    private final int countLimit;

    @Nullable private Projection outerSequenceProjection;
    @Nullable private RecordComparator outerSequenceComparator;

    @Nullable private transient TombstoneLog activeTombstones;

    public FieldNestedUpdateAgg(
            String name,
            ArrayType dataType,
            List<String> nestedKey,
            CoreOptions.NestedKeyNullStrategy nestedKeyNullStrategy,
            List<String> nestedSequenceField,
            int countLimit) {
        super(name, dataType);
        RowType nestedType = (RowType) dataType.getElementType();
        this.nestedFields = nestedType.getFieldCount();
        if (nestedKey.isEmpty()) {
            this.keyProjection = null;
            this.elementEqualiser = newRecordEqualiser(nestedType.getFieldTypes());
        } else {
            this.keyProjection = newProjection(nestedType, nestedKey);
            this.elementEqualiser = null;
        }

        this.nestedKeyNullStrategy = nestedKeyNullStrategy;

        // If nestedSequenceField is set, we need to compare sequence fields to determine
        // whether to update. Only update when the new sequence is greater than the old one.
        if (!nestedSequenceField.isEmpty()) {
            this.sequenceProjection = newProjection(nestedType, nestedSequenceField);
            this.hasSequenceField = true;

            // Extract the data types of the sequence fields to generate a native record comparator
            int sequenceFields = nestedSequenceField.size();
            List<DataType> seqTypes = new ArrayList<>(sequenceFields);
            int[] sortFields = new int[sequenceFields];
            for (int i = 0; i < sequenceFields; i++) {
                String fieldName = nestedSequenceField.get(i);
                seqTypes.add(nestedType.getTypeAt(nestedType.getFieldIndex(fieldName)));
                sortFields[i] = i;
            }
            this.sequenceComparator = newRecordComparator(seqTypes, sortFields);
        } else {
            this.sequenceProjection = null;
            this.sequenceComparator = null;
            this.hasSequenceField = false;
        }

        // If deduplicate key is set, we don't guarantee that the result is exactly right
        this.countLimit = countLimit;
    }

    public void configureOuterSequenceGroup(
            RowType rowType, int[] sequenceFields, boolean isAscendingOrder) {
        if (keyProjection == null || sequenceFields.length == 0) {
            return;
        }
        this.outerSequenceProjection = newProjection(rowType, sequenceFields);
        List<DataType> seqTypes = new ArrayList<>(sequenceFields.length);
        int[] sortFields = new int[sequenceFields.length];
        boolean[] ascendingOrders = new boolean[sequenceFields.length];
        for (int i = 0; i < sequenceFields.length; i++) {
            seqTypes.add(rowType.getTypeAt(sequenceFields[i]));
            sortFields[i] = i;
            ascendingOrders[i] = isAscendingOrder;
        }
        this.outerSequenceComparator = newRecordComparator(seqTypes, sortFields, ascendingOrders);
    }

    public boolean hasOuterSequenceGroup() {
        return outerSequenceProjection != null;
    }

    @Override
    public Object agg(Object accumulator, Object inputField) {
        if (inputField == null) {
            return accumulator;
        }

        InternalArray input = (InternalArray) inputField;

        if (keyProjection == null) {
            if (accumulator == null) {
                List<InternalRow> rows = new ArrayList<>(input.size());
                addNonNullRows(input, rows, countLimit);
                return new GenericArray(rows.toArray());
            }

            InternalArray acc = (InternalArray) accumulator;
            if (acc.size() >= countLimit) {
                return accumulator;
            }

            int remainCount = countLimit - acc.size();

            List<InternalRow> rows = new ArrayList<>(acc.size() + input.size());
            addNonNullRows(acc, rows);
            addNonNullRows(input, rows, remainCount);
            return new GenericArray(rows.toArray());
        }

        return mergeWithTombstones(
                accumulator,
                input,
                (tombstones, limit) -> computeAggArrays(accumulator, input, tombstones, limit));
    }

    @Override
    public Object aggReversed(Object accumulator, Object inputField) {
        if (inputField == null) {
            return accumulator;
        }
        if (keyProjection == null) {
            return super.aggReversed(accumulator, inputField);
        }

        InternalArray input = (InternalArray) inputField;
        return mergeWithTombstones(
                accumulator,
                input,
                (tombstones, limit) ->
                        computeAggReversedArrays(accumulator, input, tombstones, limit));
    }

    public Object aggWithSequenceGroup(
            @Nullable Object accumulator,
            @Nullable Object inputField,
            @Nullable InternalRow previousSeqRow,
            InternalRow inputSeqRow) {
        if (outerSequenceProjection == null || keyProjection == null) {
            return agg(accumulator, inputField);
        }
        BinaryRow accGroupSeq = projectOuterSequence(previousSeqRow);
        BinaryRow inGroupSeq = projectOuterSequence(inputSeqRow);
        if (inGroupSeq == null) {
            return agg(accumulator, inputField);
        }
        if (inputField == null) {
            return preserveKeyGroupSequences(accumulator, accGroupSeq, inGroupSeq);
        }

        InternalArray input = (InternalArray) inputField;
        return mergeWithTombstones(
                accumulator,
                input,
                (tombstones, limit) ->
                        computeSeqGroupAggArrays(
                                accumulator, input, tombstones, limit, accGroupSeq, inGroupSeq));
    }

    public Object aggReversedWithSequenceGroup(
            @Nullable Object accumulator,
            @Nullable Object inputField,
            @Nullable InternalRow currentSeqRow) {
        if (outerSequenceProjection == null || keyProjection == null || inputField == null) {
            return aggReversed(accumulator, inputField);
        }
        BinaryRow accGroupSeq = projectOuterSequence(currentSeqRow);
        InternalArray input = (InternalArray) inputField;
        return mergeWithTombstones(
                accumulator,
                input,
                (tombstones, limit) ->
                        computeSeqGroupAggReversedArrays(
                                accumulator, input, tombstones, limit, accGroupSeq));
    }

    @Nullable
    private InternalArray mergeWithTombstones(
            @Nullable Object accumulator, InternalArray input, TombstoneArrayBuilder builder) {
        boolean accIsKeyed = accumulator instanceof KeyedNestedUpdateArray;
        boolean inputIsKeyed = input instanceof KeyedNestedUpdateArray;

        if (!accIsKeyed && !inputIsKeyed) {
            releaseActiveTombstones();
            ArrayPair arrays = builder.build(null, 0);
            return wrapResult(arrays, null, 0, false);
        }

        if (accIsKeyed && !inputIsKeyed) {
            KeyedNestedUpdateArray accArray = (KeyedNestedUpdateArray) accumulator;
            if (canReuseTombstonesDirectly(accArray)) {
                ArrayPair arrays = builder.build(null, 0);
                return shareTombstones(arrays, accArray);
            }
        }

        if (!accIsKeyed) {
            KeyedNestedUpdateArray inputArray = (KeyedNestedUpdateArray) input;
            if (canReuseTombstonesDirectly(inputArray)) {
                ArrayPair arrays =
                        builder.build(inputArray.tombstones(), inputArray.tombstoneLimit());
                return shareTombstones(arrays, inputArray);
            }
        }

        if (accIsKeyed && inputIsKeyed) {
            KeyedNestedUpdateArray accArray = (KeyedNestedUpdateArray) accumulator;
            KeyedNestedUpdateArray inputArray = (KeyedNestedUpdateArray) input;
            if (canReuseTombstonesDirectly(accArray) && canReuseTombstonesDirectly(inputArray)) {
                ArrayPair arrays =
                        builder.build(inputArray.tombstones(), inputArray.tombstoneLimit());
                return unionTombstones(arrays, accArray, inputArray);
            }
        }

        TombstoneLog retractedKeys = newActiveTombstones();
        TombstoneLog inputTombstones = new TombstoneLog(null);
        boolean hasNullKey = false;
        if (accumulator != null) {
            hasNullKey |=
                    addValidatedRetractedKeys(
                            (InternalArray) accumulator, retractedKeys, null, null);
        }
        hasNullKey |= addValidatedRetractedKeys(input, inputTombstones, null, null);
        for (int i = 0; i < inputTombstones.size(); i++) {
            retractedKeys.add(inputTombstones.get(i));
        }
        ArrayPair arrays = builder.build(inputTombstones, inputTombstones.size());
        return wrapResult(arrays, retractedKeys, retractedKeys.size(), hasNullKey);
    }

    @Override
    public void reset() {
        releaseActiveTombstones();
    }

    @Override
    public Object retract(Object accumulator, Object retractField) {
        if (retractField == null) {
            return accumulator;
        }

        if (keyProjection == null) {
            if (accumulator == null) {
                return null;
            }
            InternalArray acc = (InternalArray) accumulator;
            InternalArray retract = (InternalArray) retractField;
            checkNotNull(elementEqualiser);
            List<InternalRow> rows = new ArrayList<>();
            addNonNullRows(acc, rows);
            for (int i = 0; i < retract.size(); i++) {
                if (retract.isNullAt(i)) {
                    continue;
                }
                // Rows are appended without a nested key, so one retracted row removes one copy.
                InternalRow retractRow = retract.getRow(i, nestedFields);
                Iterator<InternalRow> it = rows.iterator();
                while (it.hasNext()) {
                    if (elementEqualiser.equals(it.next(), retractRow)) {
                        it.remove();
                        break;
                    }
                }
            }
            return new GenericArray(rows.toArray());
        } else {
            return retractKeyed(accumulator, (InternalArray) retractField, false, null, null);
        }
    }

    public Object retractWithSequenceGroup(
            @Nullable Object accumulator,
            @Nullable Object retractField,
            @Nullable InternalRow previousSeqRow,
            @Nullable InternalRow resultingSeqRow) {
        if (outerSequenceProjection == null || keyProjection == null) {
            return retract(accumulator, retractField);
        }
        BinaryRow accGroupSeq = projectOuterSequence(previousSeqRow);
        BinaryRow nextGroupSeq = projectOuterSequence(resultingSeqRow);
        if (retractField == null) {
            return preserveKeyGroupSequences(accumulator, accGroupSeq, nextGroupSeq);
        }
        return retractKeyed(
                accumulator, (InternalArray) retractField, true, accGroupSeq, nextGroupSeq);
    }

    @Nullable
    private InternalArray retractKeyed(
            @Nullable Object accumulator,
            InternalArray retract,
            boolean trackSeqGroup,
            @Nullable BinaryRow accGroupSeq,
            @Nullable BinaryRow resultingGroupSeq) {
        checkNotNull(keyProjection);
        InternalArray accLive = liveArrayOf(accumulator);
        InternalArray accRev =
                hasDistinctReverseRows(accumulator) ? reverseArrayOf(accumulator) : null;
        InternalArray retractLive = liveArrayOf(retract);

        Map<BinaryRow, InternalRow> liveMap = accLive == null ? null : new HashMap<>();
        Map<BinaryRow, InternalRow> revMap = accRev == null ? null : new HashMap<>();
        if (accLive != null) {
            addNestedRows(accLive, liveMap, false);
        }
        if (accRev != null) {
            addNestedRows(accRev, revMap, false);
        }

        Map<BinaryRow, BinaryRow> seqMap = null;
        boolean hasExplicitAccSeqs =
                accumulator instanceof KeyedNestedUpdateArray
                        && ((KeyedNestedUpdateArray) accumulator).keyGroupSequences() != null;
        if (liveMap != null && (trackSeqGroup || hasExplicitAccSeqs)) {
            seqMap = new HashMap<>(liveMap.size());
            for (BinaryRow key : liveMap.keySet()) {
                BinaryRow keySeq = keyGroupSeqOf(accumulator, key, accGroupSeq);
                if (keySeq != null) {
                    seqMap.put(key, keySeq);
                }
            }
        }

        TombstoneLog retractedKeys = null;
        boolean hasNullKey = false;
        boolean accIsKeyed = accumulator instanceof KeyedNestedUpdateArray;
        boolean retractIsKeyed = retract instanceof KeyedNestedUpdateArray;

        if (!retractIsKeyed) {
            if (accIsKeyed) {
                KeyedNestedUpdateArray accArray = (KeyedNestedUpdateArray) accumulator;
                if (canReuseTombstonesDirectly(accArray)) {
                    if (accArray.tombstoneLimit() > 0) {
                        retractedKeys = acquireForAppend(accArray);
                        hasNullKey = accArray.hasNullKey();
                    } else {
                        releaseActiveTombstones();
                    }
                } else {
                    retractedKeys = newActiveTombstones();
                    hasNullKey = addValidatedRetractedKeys(accArray, retractedKeys, null, null);
                }
            } else {
                releaseActiveTombstones();
            }
        } else {
            KeyedNestedUpdateArray retractArray = (KeyedNestedUpdateArray) retract;
            if (accIsKeyed) {
                KeyedNestedUpdateArray accArray = (KeyedNestedUpdateArray) accumulator;
                if (canReuseTombstonesDirectly(accArray)
                        && canReuseTombstonesDirectly(retractArray)) {
                    removeRetractedRows(
                            liveMap, retractArray.tombstones(), retractArray.tombstoneLimit());
                    removeRetractedRows(
                            revMap, retractArray.tombstones(), retractArray.tombstoneLimit());
                    if (retractLive == null || retractLive.size() == 0) {
                        return unionTombstones(
                                toArrayPair(
                                        liveMap, revMap, seqMap, trackSeqGroup, resultingGroupSeq),
                                accArray,
                                retractArray);
                    }
                    InternalArray unioned =
                            unionTombstones(ArrayPair.NULL_PAIR, accArray, retractArray);
                    if (unioned instanceof KeyedNestedUpdateArray) {
                        KeyedNestedUpdateArray unionedKeyed = (KeyedNestedUpdateArray) unioned;
                        if (unionedKeyed.tombstoneLimit() > 0) {
                            retractedKeys = acquireForAppend(unionedKeyed);
                            hasNullKey = unionedKeyed.hasNullKey();
                        }
                    }
                } else {
                    retractedKeys = newActiveTombstones();
                    hasNullKey |= addValidatedRetractedKeys(accArray, retractedKeys, null, null);
                    hasNullKey |=
                            addValidatedRetractedKeys(retractArray, retractedKeys, liveMap, revMap);
                }
            } else {
                if (canReuseTombstonesDirectly(retractArray)) {
                    removeRetractedRows(
                            liveMap, retractArray.tombstones(), retractArray.tombstoneLimit());
                    removeRetractedRows(
                            revMap, retractArray.tombstones(), retractArray.tombstoneLimit());
                    if (retractLive == null || retractLive.size() == 0) {
                        return shareTombstones(
                                toArrayPair(
                                        liveMap, revMap, seqMap, trackSeqGroup, resultingGroupSeq),
                                retractArray);
                    }
                    if (retractArray.tombstoneLimit() > 0) {
                        retractedKeys = acquireForAppend(retractArray);
                        hasNullKey = retractArray.hasNullKey();
                    } else {
                        releaseActiveTombstones();
                    }
                } else {
                    retractedKeys = newActiveTombstones();
                    hasNullKey |=
                            addValidatedRetractedKeys(retractArray, retractedKeys, liveMap, revMap);
                }
            }
        }

        if (retractLive != null) {
            for (int i = 0; i < retractLive.size(); i++) {
                if (retractLive.isNullAt(i)) {
                    continue;
                }
                BinaryRow key = keyProjection.apply(retractLive.getRow(i, nestedFields)).copy();
                if (!applyNestedKeyNullStrategy(key)) {
                    continue;
                }
                if (retractedKeys == null) {
                    retractedKeys = newActiveTombstones();
                }
                hasNullKey |= key.anyNull();
                if (liveMap != null) {
                    liveMap.remove(key);
                }
                if (revMap != null) {
                    revMap.remove(key);
                }
                retractedKeys.add(key);
            }
        }

        return wrapResult(
                toArrayPair(liveMap, revMap, seqMap, trackSeqGroup, resultingGroupSeq),
                retractedKeys,
                retractedKeys == null ? 0 : retractedKeys.size(),
                hasNullKey);
    }

    private int compareSequence(InternalRow newRow, InternalRow oldRow) {
        checkNotNull(
                sequenceComparator,
                "sequenceComparator should not be null when hasSequenceField is true.");
        checkNotNull(
                sequenceProjection,
                "sequenceProjection should not be null when hasSequenceField is true.");

        // Project the rows into sub-rows containing only sequence fields
        BinaryRow newSeqRow = sequenceProjection.apply(newRow).copy();
        BinaryRow oldSeqRow = sequenceProjection.apply(oldRow).copy();

        // Triggers native CodeGen comparison (Nulls First by default)
        return sequenceComparator.compare(newSeqRow, oldSeqRow);
    }

    private void addNonNullRows(InternalArray array, List<InternalRow> rows) {
        for (int i = 0; i < array.size(); i++) {
            if (array.isNullAt(i)) {
                continue;
            }
            rows.add(array.getRow(i, nestedFields));
        }
    }

    private void addNonNullRows(InternalArray array, List<InternalRow> rows, int remainSize) {
        int count = 0;
        for (int i = 0; i < array.size(); i++) {
            if (count >= remainSize) {
                return;
            }
            if (array.isNullAt(i)) {
                continue;
            }
            rows.add(array.getRow(i, nestedFields));
            count++;
        }
    }

    private boolean addNestedRows(
            InternalArray array, Map<BinaryRow, InternalRow> rows, boolean limitNewKeys) {
        return addNestedRows(array, rows, limitNewKeys, null, 0);
    }

    private boolean addNestedRows(
            InternalArray array,
            Map<BinaryRow, InternalRow> rows,
            boolean limitNewKeys,
            @Nullable TombstoneLog excludedTombstones,
            int excludedLimit) {
        checkNotNull(keyProjection);
        boolean reverseOrderDiffers = false;

        for (int i = 0; i < array.size(); i++) {
            if (array.isNullAt(i)) {
                continue;
            }

            InternalRow row = array.getRow(i, nestedFields);
            BinaryRow key = keyProjection.apply(row).copy();

            if (!applyNestedKeyNullStrategy(key)) {
                continue;
            }
            if (excludedTombstones != null && excludedTombstones.contains(key, excludedLimit)) {
                continue;
            }

            InternalRow existing = rows.get(key);
            if (existing != null) {
                if (!hasSequenceField) {
                    rows.put(key, row);
                    reverseOrderDiffers = true;
                } else {
                    int cmp = compareSequence(row, existing);
                    if (cmp >= 0) {
                        rows.put(key, row);
                        if (cmp == 0) {
                            reverseOrderDiffers = true;
                        }
                    }
                }
            } else if (!limitNewKeys || rows.size() < countLimit) {
                rows.put(key, row);
            } else {
                reverseOrderDiffers = true;
            }
        }
        return reverseOrderDiffers;
    }

    @Nullable
    private static InternalArray liveArrayOf(@Nullable Object value) {
        if (value == null) {
            return null;
        }
        if (value instanceof WrappedGenericArray) {
            return ((WrappedGenericArray) value).wrappedArray();
        }
        return (InternalArray) value;
    }

    @Nullable
    private static InternalArray reverseArrayOf(@Nullable Object value) {
        if (value == null) {
            return null;
        }
        if (value instanceof KeyedNestedUpdateArray) {
            return ((KeyedNestedUpdateArray) value).reverseArray();
        }
        if (value instanceof WrappedGenericArray) {
            return ((WrappedGenericArray) value).wrappedArray();
        }
        return (InternalArray) value;
    }

    private static boolean hasDistinctReverseRows(@Nullable Object value) {
        return value instanceof KeyedNestedUpdateArray
                && ((KeyedNestedUpdateArray) value).hasDistinctReverseRows();
    }

    private ArrayPair computeAggArrays(
            @Nullable Object accumulator,
            InternalArray input,
            @Nullable TombstoneLog inputTombstones,
            int inputTombstoneLimit) {
        InternalArray accLive = liveArrayOf(accumulator);
        InternalArray inLive = liveArrayOf(input);
        if (accLive == null && inLive == null) {
            return ArrayPair.NULL_PAIR;
        }

        Map<BinaryRow, InternalRow> liveMap = new HashMap<>();
        if (accLive != null) {
            addNestedRows(accLive, liveMap, false);
            removeRetractedRows(liveMap, inputTombstones, inputTombstoneLimit);
        }
        boolean hadAccRows = !liveMap.isEmpty();
        boolean reverseDiffers = inLive != null && addNestedRows(inLive, liveMap, true);
        GenericArray liveArray = new GenericArray(liveMap.values().toArray());

        boolean needsDistinctReverse =
                hasDistinctReverseRows(accumulator)
                        || hasDistinctReverseRows(input)
                        || (hadAccRows && inLive != null && reverseDiffers)
                        || liveMap.size() > countLimit;
        if (!needsDistinctReverse) {
            return new ArrayPair(liveArray, liveArray, null);
        }

        GenericArray reverseArray =
                buildAggReverseArray(accumulator, input, inputTombstones, inputTombstoneLimit);
        return new ArrayPair(liveArray, reverseArray, null);
    }

    private GenericArray buildAggReverseArray(
            @Nullable Object accumulator,
            InternalArray input,
            @Nullable TombstoneLog inputTombstones,
            int inputTombstoneLimit) {
        InternalArray accRev = reverseArrayOf(accumulator);
        InternalArray inRev = reverseArrayOf(input);
        Map<BinaryRow, InternalRow> reverseMap = new HashMap<>();
        if (inRev != null) {
            addNestedRows(inRev, reverseMap, accRev == null);
        }
        if (accRev != null) {
            if (inRev == null) {
                addNestedRows(accRev, reverseMap, false);
                removeRetractedRows(reverseMap, inputTombstones, inputTombstoneLimit);
            } else {
                addNestedRows(accRev, reverseMap, true, inputTombstones, inputTombstoneLimit);
            }
        }
        return new GenericArray(reverseMap.values().toArray());
    }

    private ArrayPair computeAggReversedArrays(
            @Nullable Object accumulator,
            InternalArray input,
            @Nullable TombstoneLog inputTombstones,
            int inputTombstoneLimit) {
        InternalArray accLive = liveArrayOf(accumulator);
        InternalArray inRev = reverseArrayOf(input);
        if (accLive == null && inRev == null) {
            return ArrayPair.NULL_PAIR;
        }

        Map<BinaryRow, InternalRow> liveMap = new HashMap<>();
        if (inRev != null) {
            addNestedRows(inRev, liveMap, accLive == null);
        }
        if (accLive != null) {
            if (inRev == null) {
                addNestedRows(accLive, liveMap, false);
                removeRetractedRows(liveMap, inputTombstones, inputTombstoneLimit);
            } else {
                addNestedRows(accLive, liveMap, true, inputTombstones, inputTombstoneLimit);
            }
        }
        GenericArray liveArray = new GenericArray(liveMap.values().toArray());

        if (!hasDistinctReverseRows(accumulator)) {
            return new ArrayPair(liveArray, liveArray, null);
        }

        GenericArray reverseArray =
                buildAggReversedReverseArray(
                        accumulator, inRev, inputTombstones, inputTombstoneLimit);
        return new ArrayPair(liveArray, reverseArray, null);
    }

    private GenericArray buildAggReversedReverseArray(
            @Nullable Object accumulator,
            @Nullable InternalArray inRev,
            @Nullable TombstoneLog inputTombstones,
            int inputTombstoneLimit) {
        InternalArray accRev = checkNotNull(reverseArrayOf(accumulator));
        Map<BinaryRow, InternalRow> reverseMap = new HashMap<>();
        if (inRev != null) {
            addNestedRows(inRev, reverseMap, false);
            addNestedRows(accRev, reverseMap, true, inputTombstones, inputTombstoneLimit);
        } else {
            addNestedRows(accRev, reverseMap, false);
            removeRetractedRows(reverseMap, inputTombstones, inputTombstoneLimit);
        }
        return new GenericArray(reverseMap.values().toArray());
    }

    private ArrayPair computeSeqGroupAggArrays(
            @Nullable Object accumulator,
            InternalArray input,
            @Nullable TombstoneLog inputTombstones,
            int inputTombstoneLimit,
            @Nullable BinaryRow accGroupSeq,
            BinaryRow inGroupSeq) {
        InternalArray accLive = liveArrayOf(accumulator);
        InternalArray inLive = liveArrayOf(input);
        InternalArray inRev = reverseArrayOf(input);
        if (accLive == null && inLive == null && inRev == null) {
            return ArrayPair.NULL_PAIR;
        }

        Map<BinaryRow, InternalRow> liveMap = new HashMap<>();
        Map<BinaryRow, BinaryRow> liveSeqMap = new HashMap<>();
        if (accLive != null) {
            addNestedRowsWithSeq(
                    accLive,
                    accumulator,
                    accGroupSeq,
                    liveMap,
                    liveSeqMap,
                    false,
                    inputTombstones,
                    inputTombstoneLimit);
        }
        boolean hadAccRows = !liveMap.isEmpty();

        Map<BinaryRow, BinaryRow> explicitInSeqMap =
                input instanceof KeyedNestedUpdateArray
                        ? ((KeyedNestedUpdateArray) input).keyGroupSequences()
                        : null;

        boolean reverseDiffers;
        if (accGroupSeq == null || explicitInSeqMap == null) {
            reverseDiffers =
                    inLive != null
                            && addNestedRowsWithSeq(
                                    inLive, input, inGroupSeq, liveMap, liveSeqMap, true, null, 0);
        } else {
            reverseDiffers =
                    mergeMixedSeqGroupInput(
                            inLive,
                            inRev,
                            explicitInSeqMap,
                            accGroupSeq,
                            liveMap,
                            liveSeqMap,
                            hadAccRows);
        }

        GenericArray liveArray = new GenericArray(liveMap.values().toArray());
        Map<BinaryRow, BinaryRow> normalizedSeqs =
                normalizeKeyGroupSequences(liveMap, liveSeqMap, inGroupSeq);

        boolean needsDistinctReverse =
                hasDistinctReverseRows(accumulator)
                        || hasDistinctReverseRows(input)
                        || (hadAccRows && reverseDiffers)
                        || liveMap.size() > countLimit;
        if (!needsDistinctReverse) {
            return new ArrayPair(liveArray, liveArray, normalizedSeqs);
        }

        GenericArray reverseArray =
                buildAggReverseArray(accumulator, input, inputTombstones, inputTombstoneLimit);
        return new ArrayPair(liveArray, reverseArray, normalizedSeqs);
    }

    private ArrayPair computeSeqGroupAggReversedArrays(
            @Nullable Object accumulator,
            InternalArray input,
            @Nullable TombstoneLog inputTombstones,
            int inputTombstoneLimit,
            @Nullable BinaryRow accGroupSeq) {
        InternalArray accLive = liveArrayOf(accumulator);
        InternalArray inRev = reverseArrayOf(input);
        if (accLive == null && inRev == null) {
            return ArrayPair.NULL_PAIR;
        }

        Map<BinaryRow, InternalRow> liveMap = new HashMap<>();
        Map<BinaryRow, BinaryRow> liveSeqMap = new HashMap<>();
        if (inRev != null) {
            addNestedRows(inRev, liveMap, accLive == null);
        }
        if (accLive != null) {
            addNestedRowsWithSeq(
                    accLive,
                    accumulator,
                    accGroupSeq,
                    liveMap,
                    liveSeqMap,
                    inRev != null,
                    inputTombstones,
                    inputTombstoneLimit);
        }

        GenericArray liveArray = new GenericArray(liveMap.values().toArray());
        Map<BinaryRow, BinaryRow> normalizedSeqs =
                normalizeKeyGroupSequences(liveMap, liveSeqMap, accGroupSeq);

        if (!hasDistinctReverseRows(accumulator)) {
            return new ArrayPair(liveArray, liveArray, normalizedSeqs);
        }

        GenericArray reverseArray =
                buildAggReversedReverseArray(
                        accumulator, inRev, inputTombstones, inputTombstoneLimit);
        return new ArrayPair(liveArray, reverseArray, normalizedSeqs);
    }

    private boolean addNestedRowsWithSeq(
            InternalArray array,
            @Nullable Object arrayOwner,
            @Nullable BinaryRow defaultGroupSeq,
            Map<BinaryRow, InternalRow> rows,
            Map<BinaryRow, BinaryRow> seqMap,
            boolean limitNewKeys,
            @Nullable TombstoneLog excludedTombstones,
            int excludedLimit) {
        checkNotNull(keyProjection);
        boolean reverseOrderDiffers = false;

        for (int i = 0; i < array.size(); i++) {
            if (array.isNullAt(i)) {
                continue;
            }

            InternalRow row = array.getRow(i, nestedFields);
            BinaryRow key = keyProjection.apply(row).copy();

            if (!applyNestedKeyNullStrategy(key)) {
                continue;
            }
            if (excludedTombstones != null && excludedTombstones.contains(key, excludedLimit)) {
                continue;
            }

            BinaryRow rowGroupSeq = keyGroupSeqOf(arrayOwner, key, defaultGroupSeq);
            InternalRow existing = rows.get(key);
            if (existing != null) {
                if (!hasSequenceField) {
                    rows.put(key, row);
                    putOrRemoveGroupSeq(seqMap, key, rowGroupSeq);
                    reverseOrderDiffers = true;
                } else {
                    int cmp = compareSequence(row, existing);
                    if (cmp >= 0) {
                        rows.put(key, row);
                        putOrRemoveGroupSeq(seqMap, key, rowGroupSeq);
                        if (cmp == 0) {
                            reverseOrderDiffers = true;
                        }
                    }
                }
            } else if (!limitNewKeys || rows.size() < countLimit) {
                rows.put(key, row);
                putOrRemoveGroupSeq(seqMap, key, rowGroupSeq);
            } else {
                reverseOrderDiffers = true;
            }
        }
        return reverseOrderDiffers;
    }

    private boolean mergeMixedSeqGroupInput(
            @Nullable InternalArray inLive,
            @Nullable InternalArray inRev,
            Map<BinaryRow, BinaryRow> explicitInSeqMap,
            BinaryRow accGroupSeq,
            Map<BinaryRow, InternalRow> liveMap,
            Map<BinaryRow, BinaryRow> liveSeqMap,
            boolean hadAccRows) {
        checkNotNull(keyProjection);
        Set<BinaryRow> accSurvivingKeys =
                hadAccRows ? new HashSet<>(liveMap.keySet()) : Collections.emptySet();

        if (inRev != null) {
            for (int i = 0; i < inRev.size(); i++) {
                if (inRev.isNullAt(i)) {
                    continue;
                }
                InternalRow row = inRev.getRow(i, nestedFields);
                BinaryRow key = keyProjection.apply(row).copy();
                if (!applyNestedKeyNullStrategy(key)) {
                    continue;
                }
                BinaryRow inKeySeq = explicitInSeqMap.get(key);
                if (inKeySeq != null && compareOuterSequence(inKeySeq, accGroupSeq) >= 0) {
                    continue;
                }

                InternalRow existing = liveMap.get(key);
                if (existing == null) {
                    if (!hadAccRows || liveMap.size() < countLimit) {
                        liveMap.put(key, row);
                        liveSeqMap.remove(key);
                    }
                } else if (accSurvivingKeys.contains(key)) {
                    if (hasSequenceField && compareSequence(row, existing) > 0) {
                        liveMap.put(key, row);
                        liveSeqMap.remove(key);
                    }
                } else if (!hasSequenceField || compareSequence(row, existing) >= 0) {
                    liveMap.put(key, row);
                    liveSeqMap.remove(key);
                }
            }
        }

        boolean reverseDiffers = false;
        if (inLive != null) {
            for (int i = 0; i < inLive.size(); i++) {
                if (inLive.isNullAt(i)) {
                    continue;
                }
                InternalRow row = inLive.getRow(i, nestedFields);
                BinaryRow key = keyProjection.apply(row).copy();
                if (!applyNestedKeyNullStrategy(key)) {
                    continue;
                }
                BinaryRow inKeySeq = explicitInSeqMap.get(key);
                if (inKeySeq == null || compareOuterSequence(inKeySeq, accGroupSeq) < 0) {
                    continue;
                }

                InternalRow existing = liveMap.get(key);
                if (existing != null) {
                    if (!hasSequenceField) {
                        liveMap.put(key, row);
                        liveSeqMap.put(key, inKeySeq);
                        reverseDiffers = true;
                    } else {
                        int cmp = compareSequence(row, existing);
                        if (cmp >= 0) {
                            liveMap.put(key, row);
                            liveSeqMap.put(key, inKeySeq);
                            if (cmp == 0) {
                                reverseDiffers = true;
                            }
                        }
                    }
                } else if (!hadAccRows || liveMap.size() < countLimit) {
                    liveMap.put(key, row);
                    liveSeqMap.put(key, inKeySeq);
                } else {
                    reverseDiffers = true;
                }
            }
        }
        return reverseDiffers;
    }

    @Nullable
    private Object preserveKeyGroupSequences(
            @Nullable Object accumulator,
            @Nullable BinaryRow accGroupSeq,
            @Nullable BinaryRow resultingGroupSeq) {
        if (accumulator == null || Objects.equals(accGroupSeq, resultingGroupSeq)) {
            return accumulator;
        }
        InternalArray accLive = liveArrayOf(accumulator);
        if (accLive == null || accLive.size() == 0) {
            return accumulator;
        }
        Map<BinaryRow, InternalRow> liveMap = new HashMap<>();
        addNestedRows(accLive, liveMap, false);
        if (liveMap.isEmpty()) {
            return accumulator;
        }

        if (accumulator instanceof KeyedNestedUpdateArray
                && ((KeyedNestedUpdateArray) accumulator).keyGroupSequences() != null) {
            KeyedNestedUpdateArray keyed = (KeyedNestedUpdateArray) accumulator;
            Map<BinaryRow, BinaryRow> normalized =
                    normalizeKeyGroupSequences(
                            liveMap,
                            new HashMap<>(checkNotNull(keyed.keyGroupSequences())),
                            resultingGroupSeq);
            return shareTombstones(
                    new ArrayPair(keyed.wrappedArray(), keyed.reverseArray(), normalized), keyed);
        }

        if (accGroupSeq == null) {
            return accumulator;
        }
        Map<BinaryRow, BinaryRow> seqMap = new HashMap<>(liveMap.size());
        for (BinaryRow key : liveMap.keySet()) {
            seqMap.put(key, accGroupSeq);
        }
        Map<BinaryRow, BinaryRow> normalized =
                normalizeKeyGroupSequences(liveMap, seqMap, resultingGroupSeq);
        if (accumulator instanceof KeyedNestedUpdateArray) {
            KeyedNestedUpdateArray keyed = (KeyedNestedUpdateArray) accumulator;
            return shareTombstones(
                    new ArrayPair(keyed.wrappedArray(), keyed.reverseArray(), normalized), keyed);
        }
        GenericArray liveArray =
                accLive instanceof GenericArray
                        ? (GenericArray) accLive
                        : new GenericArray(liveMap.values().toArray());
        return wrapResult(new ArrayPair(liveArray, liveArray, normalized), null, 0, false);
    }

    @Nullable
    private BinaryRow projectOuterSequence(@Nullable InternalRow row) {
        if (row == null || outerSequenceProjection == null) {
            return null;
        }
        BinaryRow projected = outerSequenceProjection.apply(row);
        for (int i = 0; i < projected.getFieldCount(); i++) {
            if (!projected.isNullAt(i)) {
                return projected.copy();
            }
        }
        return null;
    }

    private int compareOuterSequence(BinaryRow first, BinaryRow second) {
        return checkNotNull(outerSequenceComparator).compare(first, second);
    }

    @Nullable
    private static BinaryRow keyGroupSeqOf(
            @Nullable Object arrayOwner, BinaryRow key, @Nullable BinaryRow defaultGroupSeq) {
        if (arrayOwner instanceof KeyedNestedUpdateArray) {
            Map<BinaryRow, BinaryRow> map =
                    ((KeyedNestedUpdateArray) arrayOwner).keyGroupSequences();
            if (map != null) {
                return map.get(key);
            }
        }
        return defaultGroupSeq;
    }

    private static void putOrRemoveGroupSeq(
            Map<BinaryRow, BinaryRow> seqMap, BinaryRow key, @Nullable BinaryRow groupSeq) {
        if (groupSeq != null) {
            seqMap.put(key, groupSeq);
        } else {
            seqMap.remove(key);
        }
    }

    @Nullable
    private static Map<BinaryRow, BinaryRow> normalizeKeyGroupSequences(
            Map<BinaryRow, InternalRow> liveMap,
            Map<BinaryRow, BinaryRow> seqMap,
            @Nullable BinaryRow resultingGroupSeq) {
        if (liveMap.isEmpty()) {
            return null;
        }
        seqMap.keySet().retainAll(liveMap.keySet());
        if (resultingGroupSeq != null && seqMap.size() == liveMap.size()) {
            boolean allEqual = true;
            for (BinaryRow seq : seqMap.values()) {
                if (!resultingGroupSeq.equals(seq)) {
                    allEqual = false;
                    break;
                }
            }
            if (allEqual) {
                return null;
            }
        }
        return seqMap;
    }

    private static ArrayPair toArrayPair(
            @Nullable Map<BinaryRow, InternalRow> liveMap,
            @Nullable Map<BinaryRow, InternalRow> revMap,
            @Nullable Map<BinaryRow, BinaryRow> seqMap,
            boolean trackSeqGroup,
            @Nullable BinaryRow resultingGroupSeq) {
        if (liveMap == null) {
            return ArrayPair.NULL_PAIR;
        }
        GenericArray liveArray = new GenericArray(liveMap.values().toArray());
        GenericArray revArray =
                revMap == null ? liveArray : new GenericArray(revMap.values().toArray());
        Map<BinaryRow, BinaryRow> normalizedSeqs = null;
        if (seqMap != null) {
            if (trackSeqGroup) {
                normalizedSeqs = normalizeKeyGroupSequences(liveMap, seqMap, resultingGroupSeq);
            } else if (!liveMap.isEmpty()) {
                seqMap.keySet().retainAll(liveMap.keySet());
                normalizedSeqs = seqMap;
            }
        }
        return new ArrayPair(liveArray, revArray, normalizedSeqs);
    }

    private boolean applyNestedKeyNullStrategy(BinaryRow key) {
        if (!key.anyNull()) {
            // The nested-key satisfies primary key semantics.
            return true;
        }
        switch (nestedKeyNullStrategy) {
            case MERGE:
                // Preserve the previous behavior.
                return true;
            case IGNORE:
                return false;
            case ERROR:
                throw new IllegalArgumentException(
                        "Nested key contains null values. Primary key fields must not be null.");
            default:
                throw new UnsupportedOperationException(
                        String.format(
                                "Unsupported nested-key-null-strategy '%s'. Supported values are: %s.",
                                nestedKeyNullStrategy,
                                Arrays.toString(CoreOptions.NestedKeyNullStrategy.values())));
        }
    }

    private void releaseActiveTombstones() {
        if (activeTombstones != null) {
            activeTombstones.detachOwner();
            activeTombstones = null;
        }
    }

    private TombstoneLog newActiveTombstones() {
        releaseActiveTombstones();
        TombstoneLog log = new TombstoneLog(this);
        activeTombstones = log;
        return log;
    }

    private boolean canReuseTombstonesDirectly(KeyedNestedUpdateArray array) {
        return !array.hasNullKey()
                || nestedKeyNullStrategy == CoreOptions.NestedKeyNullStrategy.MERGE;
    }

    private TombstoneLog acquireForAppend(KeyedNestedUpdateArray source) {
        TombstoneLog log = source.tombstones();
        int limit = source.tombstoneLimit();
        if (log.canAppend(this, limit)) {
            activeTombstones = log;
            return log;
        }
        releaseActiveTombstones();
        if (log.owner != this) {
            log.detachOwner();
        }
        TombstoneLog forked = log.fork(limit, this);
        activeTombstones = forked;
        return forked;
    }

    @Nullable
    private InternalArray shareTombstones(ArrayPair arrays, KeyedNestedUpdateArray source) {
        if (source.tombstoneLimit() == 0) {
            return wrapResult(arrays, null, 0, false);
        }
        TombstoneLog log = source.tombstones();
        if (log.owner != this) {
            releaseActiveTombstones();
            log.detachOwner();
        }
        return wrapResult(arrays, log, source.tombstoneLimit(), source.hasNullKey());
    }

    @Nullable
    private InternalArray unionTombstones(
            ArrayPair arrays, KeyedNestedUpdateArray first, KeyedNestedUpdateArray second) {
        if (first.tombstoneLimit() == 0) {
            return shareTombstones(arrays, second);
        }
        if (second.tombstoneLimit() == 0) {
            return shareTombstones(arrays, first);
        }
        boolean hasNullKey = first.hasNullKey() || second.hasNullKey();
        if (first.tombstones() == second.tombstones()) {
            KeyedNestedUpdateArray wider =
                    first.tombstoneLimit() >= second.tombstoneLimit() ? first : second;
            TombstoneLog log = wider.tombstones();
            if (log.owner != this) {
                releaseActiveTombstones();
                log.detachOwner();
            }
            return wrapResult(arrays, log, wider.tombstoneLimit(), hasNullKey);
        }

        KeyedNestedUpdateArray larger =
                first.tombstoneLimit() >= second.tombstoneLimit() ? first : second;
        KeyedNestedUpdateArray smaller = larger == first ? second : first;
        TombstoneLog target = acquireForAppend(larger);
        int smallerLimit = smaller.tombstoneLimit();
        for (int i = 0; i < smallerLimit; i++) {
            target.add(smaller.tombstoneAt(i));
        }
        return wrapResult(arrays, target, target.size(), hasNullKey);
    }

    private static void removeRetractedRows(
            @Nullable Map<BinaryRow, InternalRow> rows,
            @Nullable TombstoneLog tombstones,
            int tombstoneLimit) {
        if (rows == null || rows.isEmpty() || tombstones == null || tombstoneLimit == 0) {
            return;
        }
        if (rows.size() <= tombstoneLimit) {
            rows.keySet().removeIf(key -> tombstones.contains(key, tombstoneLimit));
        } else {
            for (int i = 0; i < tombstoneLimit; i++) {
                rows.remove(tombstones.get(i));
            }
        }
    }

    private boolean addValidatedRetractedKeys(
            InternalArray array,
            TombstoneLog targetRetractedKeys,
            @Nullable Map<BinaryRow, InternalRow> liveRows,
            @Nullable Map<BinaryRow, InternalRow> reverseRows) {
        if (!(array instanceof KeyedNestedUpdateArray)) {
            return false;
        }
        KeyedNestedUpdateArray keyed = (KeyedNestedUpdateArray) array;
        boolean hasNullKey = false;
        int limit = keyed.tombstoneLimit();
        for (int i = 0; i < limit; i++) {
            BinaryRow key = keyed.tombstoneAt(i);
            if (!applyNestedKeyNullStrategy(key)) {
                continue;
            }
            hasNullKey |= key.anyNull();
            if (liveRows != null) {
                liveRows.remove(key);
            }
            if (reverseRows != null) {
                reverseRows.remove(key);
            }
            targetRetractedKeys.add(key);
        }
        return hasNullKey;
    }

    @Nullable
    private static InternalArray wrapResult(
            ArrayPair arrays,
            @Nullable TombstoneLog tombstones,
            int tombstoneLimit,
            boolean hasNullKey) {
        if (tombstones == null || tombstoneLimit == 0) {
            if (arrays.live == null) {
                return null;
            }
            if (arrays.reverse == arrays.live && arrays.keyGroupSequences == null) {
                return arrays.live;
            }
            return new KeyedNestedUpdateArray(
                    arrays.live,
                    arrays.reverse,
                    EMPTY_TOMBSTONES,
                    0,
                    false,
                    arrays.keyGroupSequences);
        }
        return new KeyedNestedUpdateArray(
                arrays.live,
                arrays.reverse,
                tombstones,
                tombstoneLimit,
                hasNullKey,
                arrays.keyGroupSequences);
    }

    @FunctionalInterface
    private interface TombstoneArrayBuilder {
        ArrayPair build(@Nullable TombstoneLog inputTombstones, int inputTombstoneLimit);
    }

    private static final class ArrayPair {

        private static final ArrayPair NULL_PAIR = new ArrayPair(null, null, null);

        @Nullable private final GenericArray live;
        @Nullable private final GenericArray reverse;
        @Nullable private final Map<BinaryRow, BinaryRow> keyGroupSequences;

        private ArrayPair(
                @Nullable GenericArray live,
                @Nullable GenericArray reverse,
                @Nullable Map<BinaryRow, BinaryRow> keyGroupSequences) {
            this.live = live;
            this.reverse = reverse;
            this.keyGroupSequences = keyGroupSequences;
        }
    }

    /**
     * Append-only log of distinct retracted nested keys owned at most by one active {@link
     * FieldNestedUpdateAgg} instance. Each {@link KeyedNestedUpdateArray} views an immutable prefix
     * {@code [0, tombstoneLimit)}, allowing amortized O(1) extension during a merge while keeping
     * independent ownership when a summary is copied, reused, or handed to another merge.
     */
    private static final class TombstoneLog implements Serializable {

        private static final long serialVersionUID = 1L;

        private final List<BinaryRow> entries;
        private final Map<BinaryRow, Integer> firstIndex;
        @Nullable private transient FieldNestedUpdateAgg owner;

        private TombstoneLog(@Nullable FieldNestedUpdateAgg owner) {
            this.entries = new ArrayList<>();
            this.firstIndex = new HashMap<>();
            this.owner = owner;
        }

        private TombstoneLog(List<BinaryRow> prefixEntries, @Nullable FieldNestedUpdateAgg owner) {
            int size = prefixEntries.size();
            this.entries = new ArrayList<>(size + 4);
            this.firstIndex = new HashMap<>(Math.max(16, (int) (size / 0.75f) + 1));
            for (int i = 0; i < size; i++) {
                BinaryRow key = prefixEntries.get(i);
                this.entries.add(key);
                this.firstIndex.put(key, i);
            }
            this.owner = owner;
        }

        private boolean canAppend(FieldNestedUpdateAgg caller, int snapshotLimit) {
            return owner == caller && entries.size() == snapshotLimit;
        }

        private void add(BinaryRow key) {
            int index = entries.size();
            if (firstIndex.putIfAbsent(key, index) == null) {
                entries.add(key);
            }
        }

        private boolean contains(BinaryRow key, int snapshotLimit) {
            Integer index = firstIndex.get(key);
            return index != null && index < snapshotLimit;
        }

        private int size() {
            return entries.size();
        }

        private BinaryRow get(int index) {
            return entries.get(index);
        }

        private void detachOwner() {
            this.owner = null;
        }

        private TombstoneLog fork(int snapshotLimit, @Nullable FieldNestedUpdateAgg newOwner) {
            if (snapshotLimit == 0 && newOwner == null) {
                return EMPTY_TOMBSTONES;
            }
            return new TombstoneLog(entries.subList(0, snapshotLimit), newOwner);
        }
    }

    /**
     * An {@link InternalArray} view over live nested rows that also carries retracted nested keys
     * and reverse-replay order across in-memory split merges.
     */
    private static final class KeyedNestedUpdateArray implements WrappedGenericArray, Serializable {

        private static final long serialVersionUID = 1L;

        @Nullable private final GenericArray liveValues;
        @Nullable private final GenericArray reverseValues;
        private final TombstoneLog tombstones;
        private final int tombstoneLimit;
        private final boolean hasNullKey;
        @Nullable private final Map<BinaryRow, BinaryRow> keyGroupSequences;

        private KeyedNestedUpdateArray(
                @Nullable GenericArray liveValues,
                @Nullable GenericArray reverseValues,
                TombstoneLog tombstones,
                int tombstoneLimit,
                boolean hasNullKey,
                @Nullable Map<BinaryRow, BinaryRow> keyGroupSequences) {
            checkArgument(
                    (liveValues == null) == (reverseValues == null),
                    "liveValues and reverseValues must have matching nullness.");
            this.liveValues = liveValues;
            this.reverseValues = reverseValues;
            this.tombstones = checkNotNull(tombstones);
            this.tombstoneLimit = tombstoneLimit;
            this.hasNullKey = hasNullKey;
            this.keyGroupSequences = keyGroupSequences;
        }

        @Nullable
        private GenericArray reverseArray() {
            return reverseValues;
        }

        private boolean hasDistinctReverseRows() {
            return reverseValues != liveValues;
        }

        @Nullable
        private Map<BinaryRow, BinaryRow> keyGroupSequences() {
            return keyGroupSequences;
        }

        private TombstoneLog tombstones() {
            return tombstones;
        }

        private int tombstoneLimit() {
            return tombstoneLimit;
        }

        private BinaryRow tombstoneAt(int index) {
            return tombstones.get(index);
        }

        private boolean hasNullKey() {
            return hasNullKey;
        }

        private GenericArray nonNullLiveValues() {
            return checkNotNull(liveValues, "Logical array value is null.");
        }

        @Nullable
        @Override
        public GenericArray wrappedArray() {
            return liveValues;
        }

        @Override
        public InternalArray copy(UnaryOperator<GenericArray> arrayCopier) {
            tombstones.detachOwner();
            GenericArray copiedLive = liveValues == null ? null : arrayCopier.apply(liveValues);
            GenericArray copiedReverse =
                    reverseValues == null
                            ? null
                            : (reverseValues == liveValues
                                    ? copiedLive
                                    : arrayCopier.apply(reverseValues));
            Map<BinaryRow, BinaryRow> copiedSeqs =
                    keyGroupSequences == null ? null : new HashMap<>(keyGroupSequences);
            return new KeyedNestedUpdateArray(
                    copiedLive,
                    copiedReverse,
                    tombstones.fork(tombstoneLimit, null),
                    tombstoneLimit,
                    hasNullKey,
                    copiedSeqs);
        }

        @Override
        public int size() {
            return nonNullLiveValues().size();
        }

        @Override
        public boolean isNullAt(int pos) {
            return nonNullLiveValues().isNullAt(pos);
        }

        @Override
        public boolean getBoolean(int pos) {
            return nonNullLiveValues().getBoolean(pos);
        }

        @Override
        public byte getByte(int pos) {
            return nonNullLiveValues().getByte(pos);
        }

        @Override
        public short getShort(int pos) {
            return nonNullLiveValues().getShort(pos);
        }

        @Override
        public int getInt(int pos) {
            return nonNullLiveValues().getInt(pos);
        }

        @Override
        public long getLong(int pos) {
            return nonNullLiveValues().getLong(pos);
        }

        @Override
        public float getFloat(int pos) {
            return nonNullLiveValues().getFloat(pos);
        }

        @Override
        public double getDouble(int pos) {
            return nonNullLiveValues().getDouble(pos);
        }

        @Override
        public BinaryString getString(int pos) {
            return nonNullLiveValues().getString(pos);
        }

        @Override
        public Decimal getDecimal(int pos, int precision, int scale) {
            return nonNullLiveValues().getDecimal(pos, precision, scale);
        }

        @Override
        public Timestamp getTimestamp(int pos, int precision) {
            return nonNullLiveValues().getTimestamp(pos, precision);
        }

        @Override
        public byte[] getBinary(int pos) {
            return nonNullLiveValues().getBinary(pos);
        }

        @Override
        public Variant getVariant(int pos) {
            return nonNullLiveValues().getVariant(pos);
        }

        @Override
        public Blob getBlob(int pos) {
            return nonNullLiveValues().getBlob(pos);
        }

        @Override
        public InternalArray getArray(int pos) {
            return nonNullLiveValues().getArray(pos);
        }

        @Override
        public InternalVector getVector(int pos) {
            return nonNullLiveValues().getVector(pos);
        }

        @Override
        public InternalMap getMap(int pos) {
            return nonNullLiveValues().getMap(pos);
        }

        @Override
        public InternalRow getRow(int pos, int numFields) {
            return nonNullLiveValues().getRow(pos, numFields);
        }

        @Override
        public boolean[] toBooleanArray() {
            return nonNullLiveValues().toBooleanArray();
        }

        @Override
        public byte[] toByteArray() {
            return nonNullLiveValues().toByteArray();
        }

        @Override
        public short[] toShortArray() {
            return nonNullLiveValues().toShortArray();
        }

        @Override
        public int[] toIntArray() {
            return nonNullLiveValues().toIntArray();
        }

        @Override
        public long[] toLongArray() {
            return nonNullLiveValues().toLongArray();
        }

        @Override
        public float[] toFloatArray() {
            return nonNullLiveValues().toFloatArray();
        }

        @Override
        public double[] toDoubleArray() {
            return nonNullLiveValues().toDoubleArray();
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (o instanceof WrappedGenericArray) {
                return Objects.equals(liveValues, ((WrappedGenericArray) o).wrappedArray());
            }
            if (o instanceof GenericArray) {
                return liveValues != null && liveValues.equals(o);
            }
            return false;
        }

        @Override
        public int hashCode() {
            return liveValues == null ? 0 : liveValues.hashCode();
        }
    }
}
