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
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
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

        boolean accIsKeyed = accumulator instanceof KeyedNestedUpdateArray;
        boolean inputIsKeyed = input instanceof KeyedNestedUpdateArray;

        if (!accIsKeyed && !inputIsKeyed) {
            releaseActiveTombstones();
            ArrayPair arrays = computeAggArrays(accumulator, input, null, 0);
            return wrapResult(arrays, null, 0, false);
        }

        if (accIsKeyed && !inputIsKeyed) {
            KeyedNestedUpdateArray accArray = (KeyedNestedUpdateArray) accumulator;
            if (canReuseTombstonesDirectly(accArray)) {
                ArrayPair arrays = computeAggArrays(accArray, input, null, 0);
                return shareTombstones(arrays, accArray);
            }
        }

        if (!accIsKeyed) {
            KeyedNestedUpdateArray inputArray = (KeyedNestedUpdateArray) input;
            if (canReuseTombstonesDirectly(inputArray)) {
                ArrayPair arrays =
                        computeAggArrays(
                                accumulator,
                                inputArray,
                                inputArray.tombstones(),
                                inputArray.tombstoneLimit());
                return shareTombstones(arrays, inputArray);
            }
        }

        if (accIsKeyed && inputIsKeyed) {
            KeyedNestedUpdateArray accArray = (KeyedNestedUpdateArray) accumulator;
            KeyedNestedUpdateArray inputArray = (KeyedNestedUpdateArray) input;
            if (canReuseTombstonesDirectly(accArray) && canReuseTombstonesDirectly(inputArray)) {
                ArrayPair arrays =
                        computeAggArrays(
                                accArray,
                                inputArray,
                                inputArray.tombstones(),
                                inputArray.tombstoneLimit());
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
        ArrayPair arrays =
                computeAggArrays(accumulator, input, inputTombstones, inputTombstones.size());
        return wrapResult(arrays, retractedKeys, retractedKeys.size(), hasNullKey);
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
        boolean accIsKeyed = accumulator instanceof KeyedNestedUpdateArray;
        boolean inputIsKeyed = input instanceof KeyedNestedUpdateArray;

        if (!accIsKeyed && !inputIsKeyed) {
            releaseActiveTombstones();
            ArrayPair arrays = computeAggReversedArrays(accumulator, input, null, 0);
            return wrapResult(arrays, null, 0, false);
        }

        if (accIsKeyed && !inputIsKeyed) {
            KeyedNestedUpdateArray accArray = (KeyedNestedUpdateArray) accumulator;
            if (canReuseTombstonesDirectly(accArray)) {
                ArrayPair arrays = computeAggReversedArrays(accArray, input, null, 0);
                return shareTombstones(arrays, accArray);
            }
        }

        if (!accIsKeyed) {
            KeyedNestedUpdateArray inputArray = (KeyedNestedUpdateArray) input;
            if (canReuseTombstonesDirectly(inputArray)) {
                ArrayPair arrays =
                        computeAggReversedArrays(
                                accumulator,
                                inputArray,
                                inputArray.tombstones(),
                                inputArray.tombstoneLimit());
                return shareTombstones(arrays, inputArray);
            }
        }

        if (accIsKeyed && inputIsKeyed) {
            KeyedNestedUpdateArray accArray = (KeyedNestedUpdateArray) accumulator;
            KeyedNestedUpdateArray inputArray = (KeyedNestedUpdateArray) input;
            if (canReuseTombstonesDirectly(accArray) && canReuseTombstonesDirectly(inputArray)) {
                ArrayPair arrays =
                        computeAggReversedArrays(
                                accArray,
                                inputArray,
                                inputArray.tombstones(),
                                inputArray.tombstoneLimit());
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
        ArrayPair arrays =
                computeAggReversedArrays(
                        accumulator, input, inputTombstones, inputTombstones.size());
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
            InternalArray retract = (InternalArray) retractField;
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
                                    toArrayPair(liveMap, revMap), accArray, retractArray);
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
                        hasNullKey |=
                                addValidatedRetractedKeys(accArray, retractedKeys, null, null);
                        hasNullKey |=
                                addValidatedRetractedKeys(
                                        retractArray, retractedKeys, liveMap, revMap);
                    }
                } else {
                    if (canReuseTombstonesDirectly(retractArray)) {
                        removeRetractedRows(
                                liveMap, retractArray.tombstones(), retractArray.tombstoneLimit());
                        removeRetractedRows(
                                revMap, retractArray.tombstones(), retractArray.tombstoneLimit());
                        if (retractLive == null || retractLive.size() == 0) {
                            return shareTombstones(toArrayPair(liveMap, revMap), retractArray);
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
                                addValidatedRetractedKeys(
                                        retractArray, retractedKeys, liveMap, revMap);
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
                    toArrayPair(liveMap, revMap),
                    retractedKeys,
                    retractedKeys == null ? 0 : retractedKeys.size(),
                    hasNullKey);
        }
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
            return new ArrayPair(liveArray, liveArray);
        }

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
        return new ArrayPair(liveArray, new GenericArray(reverseMap.values().toArray()));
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
            return new ArrayPair(liveArray, liveArray);
        }

        InternalArray accRev = checkNotNull(reverseArrayOf(accumulator));
        Map<BinaryRow, InternalRow> reverseMap = new HashMap<>();
        if (inRev != null) {
            addNestedRows(inRev, reverseMap, false);
            addNestedRows(accRev, reverseMap, true, inputTombstones, inputTombstoneLimit);
        } else {
            addNestedRows(accRev, reverseMap, false);
            removeRetractedRows(reverseMap, inputTombstones, inputTombstoneLimit);
        }
        return new ArrayPair(liveArray, new GenericArray(reverseMap.values().toArray()));
    }

    private static ArrayPair toArrayPair(
            @Nullable Map<BinaryRow, InternalRow> liveMap,
            @Nullable Map<BinaryRow, InternalRow> revMap) {
        if (liveMap == null) {
            return ArrayPair.NULL_PAIR;
        }
        GenericArray liveArray = new GenericArray(liveMap.values().toArray());
        GenericArray revArray =
                revMap == null ? liveArray : new GenericArray(revMap.values().toArray());
        return new ArrayPair(liveArray, revArray);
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
            if (arrays.reverse == arrays.live) {
                return arrays.live;
            }
            return new KeyedNestedUpdateArray(
                    arrays.live, arrays.reverse, EMPTY_TOMBSTONES, 0, false);
        }
        return new KeyedNestedUpdateArray(
                arrays.live, arrays.reverse, tombstones, tombstoneLimit, hasNullKey);
    }

    private static final class ArrayPair {

        private static final ArrayPair NULL_PAIR = new ArrayPair(null, null);

        @Nullable private final GenericArray live;
        @Nullable private final GenericArray reverse;

        private ArrayPair(@Nullable GenericArray live, @Nullable GenericArray reverse) {
            this.live = live;
            this.reverse = reverse;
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

        private KeyedNestedUpdateArray(
                @Nullable GenericArray liveValues,
                @Nullable GenericArray reverseValues,
                TombstoneLog tombstones,
                int tombstoneLimit,
                boolean hasNullKey) {
            checkArgument(
                    (liveValues == null) == (reverseValues == null),
                    "liveValues and reverseValues must have matching nullness.");
            this.liveValues = liveValues;
            this.reverseValues = reverseValues;
            this.tombstones = checkNotNull(tombstones);
            this.tombstoneLimit = tombstoneLimit;
            this.hasNullKey = hasNullKey;
        }

        @Nullable
        private GenericArray reverseArray() {
            return reverseValues;
        }

        private boolean hasDistinctReverseRows() {
            return reverseValues != liveValues;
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
            return new KeyedNestedUpdateArray(
                    copiedLive,
                    copiedReverse,
                    tombstones.fork(tombstoneLimit, null),
                    tombstoneLimit,
                    hasNullKey);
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
