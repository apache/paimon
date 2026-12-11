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

        Map<BinaryRow, InternalRow> map = new HashMap<>();
        if (!(accumulator instanceof KeyedNestedUpdateArray)
                && !(input instanceof KeyedNestedUpdateArray)) {
            if (accumulator != null) {
                addNestedRows((InternalArray) accumulator, map, false);
            }
            addNestedRows(input, map, true);
            return new GenericArray(map.values().toArray());
        }

        if (accumulator instanceof KeyedNestedUpdateArray
                && !(input instanceof KeyedNestedUpdateArray)) {
            KeyedNestedUpdateArray accArray = (KeyedNestedUpdateArray) accumulator;
            if (!accArray.hasNullKey()
                    || nestedKeyNullStrategy == CoreOptions.NestedKeyNullStrategy.MERGE) {
                addNestedRows(accArray, map, false);
                addNestedRows(input, map, true);
                return new KeyedNestedUpdateArray(
                        new GenericArray(map.values().toArray()),
                        accArray.retractedKeys(),
                        accArray.hasNullKey());
            }
        }

        Set<BinaryRow> retractedKeys = new HashSet<>();
        boolean hasNullKey = false;
        if (accumulator != null) {
            InternalArray acc = (InternalArray) accumulator;
            hasNullKey |= addRetractedKeys(acc, retractedKeys, null);
            addNestedRows(acc, map, false);
        }
        hasNullKey |= addRetractedKeys(input, retractedKeys, map);
        addNestedRows(input, map, true);
        return toKeyedResultArray(map, retractedKeys, hasNullKey);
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
            Set<BinaryRow> retractedKeys = new HashSet<>();
            boolean hasNullKey = false;

            if (accumulator != null) {
                InternalArray acc = (InternalArray) accumulator;
                hasNullKey |= addRetractedKeys(acc, retractedKeys, null);
                addNestedRows(acc, map, false);
            }

            hasNullKey |= addRetractedKeys(retract, retractedKeys, map);
            for (int i = 0; i < retract.size(); i++) {
                if (retract.isNullAt(i)) {
                    continue;
                }
                BinaryRow key = keyProjection.apply(retract.getRow(i, nestedFields)).copy();
                if (!applyNestedKeyNullStrategy(key)) {
                    continue;
                }
                hasNullKey |= key.anyNull();
                map.remove(key);
                retractedKeys.add(key);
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

    private boolean addRetractedKeys(
            InternalArray array,
            Set<BinaryRow> targetRetractedKeys,
            @Nullable Map<BinaryRow, InternalRow> liveRows) {
        if (!(array instanceof KeyedNestedUpdateArray)) {
            return false;
        }
        boolean hasNullKey = false;
        for (BinaryRow key : ((KeyedNestedUpdateArray) array).retractedKeys()) {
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
            Set<BinaryRow> retractedKeys,
            boolean hasNullKey) {
        GenericArray liveArray = new GenericArray(liveRows.values().toArray());
        if (retractedKeys.isEmpty()) {
            return liveArray;
        }
        return new KeyedNestedUpdateArray(liveArray, retractedKeys, hasNullKey);
    }

    /**
     * An {@link InternalArray} view over live nested rows that also carries retracted nested keys
     * across in-memory split merges.
     */
    private static final class KeyedNestedUpdateArray implements WrappedGenericArray, Serializable {

        private static final long serialVersionUID = 1L;

        private final GenericArray liveValues;
        private final Set<BinaryRow> retractedKeys;
        private final boolean hasNullKey;

        private KeyedNestedUpdateArray(
                GenericArray liveValues, Set<BinaryRow> retractedKeys, boolean hasNullKey) {
            this.liveValues = checkNotNull(liveValues);
            this.retractedKeys = Collections.unmodifiableSet(retractedKeys);
            this.hasNullKey = hasNullKey;
        }

        private Set<BinaryRow> retractedKeys() {
            return retractedKeys;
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
            return new KeyedNestedUpdateArray(copiedArray, retractedKeys, hasNullKey);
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
            if (o == null || getClass() != o.getClass()) {
                return false;
            }
            KeyedNestedUpdateArray that = (KeyedNestedUpdateArray) o;
            return liveValues.equals(that.liveValues) && retractedKeys.equals(that.retractedKeys);
        }

        @Override
        public int hashCode() {
            return Objects.hash(liveValues, retractedKeys);
        }
    }
}
