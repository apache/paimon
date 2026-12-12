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

import static org.apache.paimon.codegen.CodeGenUtils.newProjection;
import static org.apache.paimon.codegen.CodeGenUtils.newRecordComparator;
import static org.apache.paimon.codegen.CodeGenUtils.newRecordEqualiser;
import static org.apache.paimon.utils.Preconditions.checkNotNull;

/**
 * Used to update a field which representing a nested table. The data type of nested table field is
 * {@code ARRAY<ROW>}.
 */
public class FieldNestedUpdateAgg extends FieldAggregator {

    private static final long serialVersionUID = 1L;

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
        Map<BinaryRow, InternalRow> map = new HashMap<>();

        if (!accIsKeyed && !inputIsKeyed) {
            releaseActiveTombstones();
            if (accumulator != null) {
                addNestedRows((InternalArray) accumulator, map, false);
            }
            addNestedRows(input, map, true);
            return new GenericArray(map.values().toArray());
        }

        if (accIsKeyed && !inputIsKeyed) {
            KeyedNestedUpdateArray accArray = (KeyedNestedUpdateArray) accumulator;
            if (canReuseTombstonesDirectly(accArray)) {
                addNestedRows(accArray, map, false);
                addNestedRows(input, map, true);
                return shareTombstones(new GenericArray(map.values().toArray()), accArray);
            }
        }

        if (!accIsKeyed) {
            KeyedNestedUpdateArray inputArray = (KeyedNestedUpdateArray) input;
            if (canReuseTombstonesDirectly(inputArray)) {
                if (accumulator != null) {
                    addNestedRows((InternalArray) accumulator, map, false);
                    removeRetractedRows(map, inputArray);
                }
                addNestedRows(inputArray, map, true);
                return shareTombstones(new GenericArray(map.values().toArray()), inputArray);
            }
        }

        if (accIsKeyed && inputIsKeyed) {
            KeyedNestedUpdateArray accArray = (KeyedNestedUpdateArray) accumulator;
            KeyedNestedUpdateArray inputArray = (KeyedNestedUpdateArray) input;
            if (canReuseTombstonesDirectly(accArray) && canReuseTombstonesDirectly(inputArray)) {
                addNestedRows(accArray, map, false);
                removeRetractedRows(map, inputArray);
                addNestedRows(inputArray, map, true);
                return unionTombstones(
                        new GenericArray(map.values().toArray()), accArray, inputArray);
            }
        }

        TombstoneLog retractedKeys = newActiveTombstones();
        boolean hasNullKey = false;
        if (accumulator != null) {
            InternalArray acc = (InternalArray) accumulator;
            hasNullKey |= addValidatedRetractedKeys(acc, retractedKeys, null);
            addNestedRows(acc, map, false);
        }
        hasNullKey |= addValidatedRetractedKeys(input, retractedKeys, map);
        addNestedRows(input, map, true);
        return toKeyedResultArray(map, retractedKeys, hasNullKey);
    }

    @Override
    public Object aggReversed(Object accumulator, Object inputField) {
        if (inputField == null) {
            return accumulator;
        }
        if (keyProjection == null) {
            return super.aggReversed(accumulator, inputField);
        }
        if (accumulator == null) {
            return agg(null, inputField);
        }

        InternalArray acc = (InternalArray) accumulator;
        InternalArray input = (InternalArray) inputField;
        boolean accIsKeyed = acc instanceof KeyedNestedUpdateArray;
        boolean inputIsKeyed = input instanceof KeyedNestedUpdateArray;
        Map<BinaryRow, InternalRow> map = new HashMap<>();

        if (!accIsKeyed && !inputIsKeyed) {
            releaseActiveTombstones();
            addNestedRows(input, map, false);
            addNestedRows(acc, map, true);
            return new GenericArray(map.values().toArray());
        }

        if (accIsKeyed && !inputIsKeyed) {
            KeyedNestedUpdateArray accArray = (KeyedNestedUpdateArray) acc;
            if (canReuseTombstonesDirectly(accArray)) {
                addNestedRows(input, map, false);
                addNestedRows(accArray, map, true);
                return shareTombstones(new GenericArray(map.values().toArray()), accArray);
            }
        }

        if (!accIsKeyed) {
            KeyedNestedUpdateArray inputArray = (KeyedNestedUpdateArray) input;
            if (canReuseTombstonesDirectly(inputArray)) {
                addNestedRows(inputArray, map, false);
                addNestedRows(acc, map, true, inputArray.tombstones(), inputArray.tombstoneLimit());
                return shareTombstones(new GenericArray(map.values().toArray()), inputArray);
            }
        }

        if (accIsKeyed && inputIsKeyed) {
            KeyedNestedUpdateArray accArray = (KeyedNestedUpdateArray) acc;
            KeyedNestedUpdateArray inputArray = (KeyedNestedUpdateArray) input;
            if (canReuseTombstonesDirectly(accArray) && canReuseTombstonesDirectly(inputArray)) {
                addNestedRows(inputArray, map, false);
                addNestedRows(
                        accArray, map, true, inputArray.tombstones(), inputArray.tombstoneLimit());
                return unionTombstones(
                        new GenericArray(map.values().toArray()), accArray, inputArray);
            }
        }

        TombstoneLog retractedKeys = newActiveTombstones();
        TombstoneLog inputTombstones = new TombstoneLog(null);
        boolean hasNullKey = addValidatedRetractedKeys(acc, retractedKeys, null);
        hasNullKey |= addValidatedRetractedKeys(input, inputTombstones, null);
        for (int i = 0; i < inputTombstones.size(); i++) {
            retractedKeys.add(inputTombstones.get(i));
        }
        addNestedRows(input, map, false);
        addNestedRows(acc, map, true, inputTombstones, inputTombstones.size());
        return toKeyedResultArray(map, retractedKeys, hasNullKey);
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
            Map<BinaryRow, InternalRow> map = new HashMap<>();
            TombstoneLog retractedKeys = null;
            boolean hasNullKey = false;

            boolean accIsKeyed = accumulator instanceof KeyedNestedUpdateArray;
            boolean retractIsKeyed = retract instanceof KeyedNestedUpdateArray;

            if (!retractIsKeyed) {
                if (accIsKeyed) {
                    KeyedNestedUpdateArray accArray = (KeyedNestedUpdateArray) accumulator;
                    if (canReuseTombstonesDirectly(accArray)) {
                        retractedKeys = acquireForAppend(accArray);
                        hasNullKey = accArray.hasNullKey();
                    } else {
                        retractedKeys = newActiveTombstones();
                        hasNullKey = addValidatedRetractedKeys(accArray, retractedKeys, null);
                    }
                    addNestedRows(accArray, map, false);
                } else {
                    releaseActiveTombstones();
                    if (accumulator != null) {
                        addNestedRows((InternalArray) accumulator, map, false);
                    }
                }
            } else {
                KeyedNestedUpdateArray retractArray = (KeyedNestedUpdateArray) retract;
                if (accIsKeyed) {
                    KeyedNestedUpdateArray accArray = (KeyedNestedUpdateArray) accumulator;
                    if (canReuseTombstonesDirectly(accArray)
                            && canReuseTombstonesDirectly(retractArray)) {
                        addNestedRows(accArray, map, false);
                        removeRetractedRows(map, retractArray);
                        if (retractArray.size() == 0) {
                            return unionTombstones(
                                    new GenericArray(map.values().toArray()),
                                    accArray,
                                    retractArray);
                        }
                        KeyedNestedUpdateArray unioned =
                                unionTombstones(
                                        new GenericArray(new Object[0]), accArray, retractArray);
                        retractedKeys = acquireForAppend(unioned);
                        hasNullKey = unioned.hasNullKey();
                    } else {
                        retractedKeys = newActiveTombstones();
                        hasNullKey |= addValidatedRetractedKeys(accArray, retractedKeys, null);
                        addNestedRows(accArray, map, false);
                        hasNullKey |= addValidatedRetractedKeys(retractArray, retractedKeys, map);
                    }
                } else {
                    if (accumulator != null) {
                        addNestedRows((InternalArray) accumulator, map, false);
                    }
                    if (canReuseTombstonesDirectly(retractArray)) {
                        removeRetractedRows(map, retractArray);
                        if (retractArray.size() == 0) {
                            return shareTombstones(
                                    new GenericArray(map.values().toArray()), retractArray);
                        }
                        retractedKeys = acquireForAppend(retractArray);
                        hasNullKey = retractArray.hasNullKey();
                    } else {
                        retractedKeys = newActiveTombstones();
                        hasNullKey |= addValidatedRetractedKeys(retractArray, retractedKeys, map);
                    }
                }
            }

            for (int i = 0; i < retract.size(); i++) {
                if (retract.isNullAt(i)) {
                    continue;
                }
                BinaryRow key = keyProjection.apply(retract.getRow(i, nestedFields)).copy();
                if (!applyNestedKeyNullStrategy(key)) {
                    continue;
                }
                if (retractedKeys == null) {
                    retractedKeys = newActiveTombstones();
                }
                hasNullKey |= key.anyNull();
                map.remove(key);
                retractedKeys.add(key);
            }

            if (accumulator == null && (retractedKeys == null || retractedKeys.size() == 0)) {
                return null;
            }
            return toKeyedResultArray(map, retractedKeys, hasNullKey);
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

    private void addNestedRows(
            InternalArray array, Map<BinaryRow, InternalRow> rows, boolean limitNewKeys) {
        addNestedRows(array, rows, limitNewKeys, null, 0);
    }

    private void addNestedRows(
            InternalArray array,
            Map<BinaryRow, InternalRow> rows,
            boolean limitNewKeys,
            @Nullable TombstoneLog excludedTombstones,
            int excludedLimit) {
        checkNotNull(keyProjection);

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
                if (!hasSequenceField || compareSequence(row, existing) >= 0) {
                    rows.put(key, row);
                }
            } else if (!limitNewKeys || rows.size() < countLimit) {
                rows.put(key, row);
            }
        }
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

    private KeyedNestedUpdateArray shareTombstones(
            GenericArray liveArray, KeyedNestedUpdateArray source) {
        TombstoneLog log = source.tombstones();
        if (log.owner != this) {
            releaseActiveTombstones();
            log.detachOwner();
        }
        return new KeyedNestedUpdateArray(
                liveArray, log, source.tombstoneLimit(), source.hasNullKey());
    }

    private KeyedNestedUpdateArray unionTombstones(
            GenericArray liveArray, KeyedNestedUpdateArray first, KeyedNestedUpdateArray second) {
        boolean hasNullKey = first.hasNullKey() || second.hasNullKey();
        if (first.tombstones() == second.tombstones()) {
            KeyedNestedUpdateArray wider =
                    first.tombstoneLimit() >= second.tombstoneLimit() ? first : second;
            TombstoneLog log = wider.tombstones();
            if (log.owner != this) {
                releaseActiveTombstones();
                log.detachOwner();
            }
            return new KeyedNestedUpdateArray(liveArray, log, wider.tombstoneLimit(), hasNullKey);
        }

        KeyedNestedUpdateArray larger =
                first.tombstoneLimit() >= second.tombstoneLimit() ? first : second;
        KeyedNestedUpdateArray smaller = larger == first ? second : first;
        TombstoneLog target = acquireForAppend(larger);
        int smallerLimit = smaller.tombstoneLimit();
        for (int i = 0; i < smallerLimit; i++) {
            target.add(smaller.tombstoneAt(i));
        }
        return new KeyedNestedUpdateArray(liveArray, target, target.size(), hasNullKey);
    }

    private static void removeRetractedRows(
            Map<BinaryRow, InternalRow> liveRows, KeyedNestedUpdateArray keyed) {
        if (liveRows.isEmpty()) {
            return;
        }
        int tombstoneLimit = keyed.tombstoneLimit();
        if (liveRows.size() <= tombstoneLimit) {
            liveRows.keySet().removeIf(keyed::containsTombstone);
        } else {
            for (int i = 0; i < tombstoneLimit; i++) {
                liveRows.remove(keyed.tombstoneAt(i));
            }
        }
    }

    private boolean addValidatedRetractedKeys(
            InternalArray array,
            TombstoneLog targetRetractedKeys,
            @Nullable Map<BinaryRow, InternalRow> liveRows) {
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
            targetRetractedKeys.add(key);
        }
        return hasNullKey;
    }

    private InternalArray toKeyedResultArray(
            Map<BinaryRow, InternalRow> liveRows,
            @Nullable TombstoneLog retractedKeys,
            boolean hasNullKey) {
        GenericArray liveArray = new GenericArray(liveRows.values().toArray());
        if (retractedKeys == null || retractedKeys.size() == 0) {
            return liveArray;
        }
        return new KeyedNestedUpdateArray(
                liveArray, retractedKeys, retractedKeys.size(), hasNullKey);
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
            return new TombstoneLog(entries.subList(0, snapshotLimit), newOwner);
        }
    }

    /**
     * An {@link InternalArray} view over live nested rows that also carries retracted nested keys
     * across in-memory split merges.
     */
    private static final class KeyedNestedUpdateArray implements WrappedGenericArray, Serializable {

        private static final long serialVersionUID = 1L;

        private final GenericArray liveValues;
        private final TombstoneLog tombstones;
        private final int tombstoneLimit;
        private final boolean hasNullKey;

        private KeyedNestedUpdateArray(
                GenericArray liveValues,
                TombstoneLog tombstones,
                int tombstoneLimit,
                boolean hasNullKey) {
            this.liveValues = checkNotNull(liveValues);
            this.tombstones = checkNotNull(tombstones);
            this.tombstoneLimit = tombstoneLimit;
            this.hasNullKey = hasNullKey;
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

        private boolean containsTombstone(BinaryRow key) {
            return tombstones.contains(key, tombstoneLimit);
        }

        private boolean hasNullKey() {
            return hasNullKey;
        }

        @Override
        public GenericArray wrappedArray() {
            return liveValues;
        }

        @Override
        public InternalArray withWrappedArray(GenericArray copiedArray) {
            tombstones.detachOwner();
            return new KeyedNestedUpdateArray(
                    copiedArray, tombstones.fork(tombstoneLimit, null), tombstoneLimit, hasNullKey);
        }

        @Override
        public int size() {
            return liveValues.size();
        }

        @Override
        public boolean isNullAt(int pos) {
            return liveValues.isNullAt(pos);
        }

        @Override
        public boolean getBoolean(int pos) {
            return liveValues.getBoolean(pos);
        }

        @Override
        public byte getByte(int pos) {
            return liveValues.getByte(pos);
        }

        @Override
        public short getShort(int pos) {
            return liveValues.getShort(pos);
        }

        @Override
        public int getInt(int pos) {
            return liveValues.getInt(pos);
        }

        @Override
        public long getLong(int pos) {
            return liveValues.getLong(pos);
        }

        @Override
        public float getFloat(int pos) {
            return liveValues.getFloat(pos);
        }

        @Override
        public double getDouble(int pos) {
            return liveValues.getDouble(pos);
        }

        @Override
        public BinaryString getString(int pos) {
            return liveValues.getString(pos);
        }

        @Override
        public Decimal getDecimal(int pos, int precision, int scale) {
            return liveValues.getDecimal(pos, precision, scale);
        }

        @Override
        public Timestamp getTimestamp(int pos, int precision) {
            return liveValues.getTimestamp(pos, precision);
        }

        @Override
        public byte[] getBinary(int pos) {
            return liveValues.getBinary(pos);
        }

        @Override
        public Variant getVariant(int pos) {
            return liveValues.getVariant(pos);
        }

        @Override
        public Blob getBlob(int pos) {
            return liveValues.getBlob(pos);
        }

        @Override
        public InternalArray getArray(int pos) {
            return liveValues.getArray(pos);
        }

        @Override
        public InternalVector getVector(int pos) {
            return liveValues.getVector(pos);
        }

        @Override
        public InternalMap getMap(int pos) {
            return liveValues.getMap(pos);
        }

        @Override
        public InternalRow getRow(int pos, int numFields) {
            return liveValues.getRow(pos, numFields);
        }

        @Override
        public boolean[] toBooleanArray() {
            return liveValues.toBooleanArray();
        }

        @Override
        public byte[] toByteArray() {
            return liveValues.toByteArray();
        }

        @Override
        public short[] toShortArray() {
            return liveValues.toShortArray();
        }

        @Override
        public int[] toIntArray() {
            return liveValues.toIntArray();
        }

        @Override
        public long[] toLongArray() {
            return liveValues.toLongArray();
        }

        @Override
        public float[] toFloatArray() {
            return liveValues.toFloatArray();
        }

        @Override
        public double[] toDoubleArray() {
            return liveValues.toDoubleArray();
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (o instanceof GenericArray || o instanceof WrappedGenericArray) {
                return liveValues.equals(o);
            }
            return false;
        }

        @Override
        public int hashCode() {
            return liveValues.hashCode();
        }
    }
}
