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
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.function.UnaryOperator;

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
    @Nullable private transient TombstoneLog pendingNullTombstones;
    private transient int pendingNullTombstoneLimit;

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
    public void reset() {
        if (activeTombstones != null) {
            activeTombstones.detachOwner();
            activeTombstones = null;
        }
        pendingNullTombstones = null;
        pendingNullTombstoneLimit = 0;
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

        TombstoneLog accTombstones =
                accumulator == null ? pendingNullTombstones : tombstonesOf(accumulator);
        int accTombstoneLimit =
                accumulator == null ? pendingNullTombstoneLimit : tombstoneLimitOf(accumulator);
        pendingNullTombstones = null;
        pendingNullTombstoneLimit = 0;

        TombstoneLog inTombstones = tombstonesOf(inputField);
        int inTombstoneLimit = tombstoneLimitOf(inputField);

        validateTombstonesNullStrategy(accTombstones, accTombstoneLimit);
        validateTombstonesNullStrategy(inTombstones, inTombstoneLimit);

        Map<BinaryRow, InternalRow> map = new HashMap<>();
        if (accumulator != null) {
            addNestedRows((InternalArray) accumulator, map, false);
            filterByTombstones(map, inTombstones, inTombstoneLimit);
        }
        addNestedRows(input, map, true);
        GenericArray live = new GenericArray(new ArrayList<>(map.values()).toArray());
        return wrapWithCombinedTombstones(
                live, accTombstones, accTombstoneLimit, inTombstones, inTombstoneLimit);
    }

    @Override
    public Object aggReversed(Object accumulator, Object inputField) {
        if (keyProjection == null) {
            return agg(inputField, accumulator);
        }
        if (inputField == null) {
            return accumulator;
        }
        if (accumulator == null) {
            return agg(null, inputField);
        }
        pendingNullTombstones = null;
        pendingNullTombstoneLimit = 0;

        TombstoneLog accTombstones = tombstonesOf(accumulator);
        int accTombstoneLimit = tombstoneLimitOf(accumulator);
        TombstoneLog inTombstones = tombstonesOf(inputField);
        int inTombstoneLimit = tombstoneLimitOf(inputField);

        validateTombstonesNullStrategy(accTombstones, accTombstoneLimit);
        validateTombstonesNullStrategy(inTombstones, inTombstoneLimit);

        Map<BinaryRow, InternalRow> map = new HashMap<>();
        addNestedRows((InternalArray) inputField, map, false);
        if (inTombstones != null && inTombstoneLimit > 0) {
            Map<BinaryRow, InternalRow> accMap = new HashMap<>();
            addNestedRows((InternalArray) accumulator, accMap, false);
            filterByTombstones(accMap, inTombstones, inTombstoneLimit);
            addNestedRows(new GenericArray(new ArrayList<>(accMap.values()).toArray()), map, true);
        } else {
            addNestedRows((InternalArray) accumulator, map, true);
        }
        GenericArray live = new GenericArray(new ArrayList<>(map.values()).toArray());
        return wrapWithCombinedTombstones(
                live, accTombstones, accTombstoneLimit, inTombstones, inTombstoneLimit);
    }

    @Override
    public Object retract(Object accumulator, Object retractField) {
        if (retractField == null) {
            return accumulator;
        }

        InternalArray retract = (InternalArray) retractField;

        if (keyProjection == null) {
            if (accumulator == null) {
                return null;
            }
            InternalArray acc = (InternalArray) accumulator;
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
        }

        TombstoneLog inTombstones = tombstonesOf(retractField);
        int inTombstoneLimit = tombstoneLimitOf(retractField);
        validateTombstonesNullStrategy(inTombstones, inTombstoneLimit);

        List<BinaryRow> newlyRetracted = new ArrayList<>(retract.size());
        for (int i = 0; i < retract.size(); i++) {
            if (retract.isNullAt(i)) {
                continue;
            }
            BinaryRow key = keyProjection.apply(retract.getRow(i, nestedFields)).copy();
            if (applyNestedKeyNullStrategy(key)) {
                newlyRetracted.add(key);
            }
        }

        if (accumulator == null) {
            if (inTombstoneLimit > 0 || !newlyRetracted.isEmpty()) {
                TombstoneLog appended =
                        appendTombstones(
                                pendingNullTombstones,
                                pendingNullTombstoneLimit,
                                inTombstones,
                                inTombstoneLimit,
                                newlyRetracted);
                if (appended.size() > 0) {
                    pendingNullTombstones = appended;
                    pendingNullTombstoneLimit = appended.size();
                }
            }
            return null;
        }

        pendingNullTombstones = null;
        pendingNullTombstoneLimit = 0;

        TombstoneLog accTombstones = tombstonesOf(accumulator);
        int accTombstoneLimit = tombstoneLimitOf(accumulator);
        validateTombstonesNullStrategy(accTombstones, accTombstoneLimit);

        InternalArray acc = (InternalArray) accumulator;
        Map<BinaryRow, InternalRow> map = new HashMap<>();
        for (int i = 0; i < acc.size(); i++) {
            if (acc.isNullAt(i)) {
                continue;
            }
            InternalRow row = acc.getRow(i, nestedFields);
            BinaryRow key = keyProjection.apply(row).copy();
            if (applyNestedKeyNullStrategy(key)) {
                map.put(key, row);
            }
        }
        filterByTombstones(map, inTombstones, inTombstoneLimit);
        for (BinaryRow key : newlyRetracted) {
            map.remove(key);
        }

        GenericArray live = new GenericArray(new ArrayList<>(map.values()).toArray());
        if (inTombstoneLimit == 0 && newlyRetracted.isEmpty()) {
            return wrapWithTombstones(live, accTombstones, accTombstoneLimit);
        }
        TombstoneLog appended =
                appendTombstones(
                        accTombstones,
                        accTombstoneLimit,
                        inTombstones,
                        inTombstoneLimit,
                        newlyRetracted);
        return wrapWithTombstones(live, appended, appended.size());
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

    @Nullable
    private static TombstoneLog tombstonesOf(@Nullable Object array) {
        return array instanceof KeyedNestedUpdateArray
                ? ((KeyedNestedUpdateArray) array).tombstones
                : null;
    }

    private static int tombstoneLimitOf(@Nullable Object array) {
        return array instanceof KeyedNestedUpdateArray
                ? ((KeyedNestedUpdateArray) array).tombstoneLimit
                : 0;
    }

    private void validateTombstonesNullStrategy(@Nullable TombstoneLog tombstones, int limit) {
        if (tombstones != null
                && nestedKeyNullStrategy == CoreOptions.NestedKeyNullStrategy.ERROR
                && tombstones.hasNullKey(limit)) {
            throw new IllegalArgumentException(
                    "Nested key contains null values. Primary key fields must not be null.");
        }
    }

    private void filterByTombstones(
            Map<BinaryRow, InternalRow> map, @Nullable TombstoneLog tombstones, int limit) {
        if (map.isEmpty() || tombstones == null || limit <= 0) {
            return;
        }
        if (limit <= map.size()) {
            for (int i = 0; i < limit; i++) {
                BinaryRow key = tombstones.get(i);
                if (applyNestedKeyNullStrategy(key)) {
                    map.remove(key);
                }
            }
        } else {
            Iterator<BinaryRow> it = map.keySet().iterator();
            while (it.hasNext()) {
                BinaryRow key = it.next();
                if ((!key.anyNull()
                                || nestedKeyNullStrategy == CoreOptions.NestedKeyNullStrategy.MERGE)
                        && tombstones.contains(key, limit)) {
                    it.remove();
                }
            }
        }
    }

    private InternalArray wrapWithCombinedTombstones(
            GenericArray live,
            @Nullable TombstoneLog accTombstones,
            int accLimit,
            @Nullable TombstoneLog inTombstones,
            int inLimit) {
        if (inTombstones == null || inLimit == 0) {
            return wrapWithTombstones(live, accTombstones, accLimit);
        }
        if (accTombstones == null || accLimit == 0) {
            if (nestedKeyNullStrategy != CoreOptions.NestedKeyNullStrategy.IGNORE
                    || !inTombstones.hasNullKey(inLimit)) {
                return wrapWithTombstones(live, inTombstones, inLimit);
            }
        }
        TombstoneLog appended =
                appendTombstones(
                        accTombstones, accLimit, inTombstones, inLimit, Collections.emptyList());
        return wrapWithTombstones(live, appended, appended.size());
    }

    private static InternalArray wrapWithTombstones(
            GenericArray live, @Nullable TombstoneLog tombstones, int limit) {
        return tombstones == null || limit <= 0
                ? live
                : new KeyedNestedUpdateArray(live, tombstones, limit);
    }

    private TombstoneLog appendTombstones(
            @Nullable TombstoneLog base,
            int baseLimit,
            @Nullable TombstoneLog extra,
            int extraLimit,
            List<BinaryRow> extraKeys) {
        TombstoneLog target;
        if (base != null
                && base.canAppend(this, baseLimit)
                && (nestedKeyNullStrategy != CoreOptions.NestedKeyNullStrategy.IGNORE
                        || !base.hasNullKey(baseLimit))) {
            target = base;
        } else {
            if (activeTombstones != null) {
                activeTombstones.detachOwner();
            }
            target = new TombstoneLog(this);
            if (base != null) {
                for (int i = 0; i < baseLimit; i++) {
                    BinaryRow key = base.get(i);
                    if (applyNestedKeyNullStrategy(key)) {
                        target.add(key);
                    }
                }
            }
            activeTombstones = target;
        }
        if (extra != null) {
            for (int i = 0; i < extraLimit; i++) {
                BinaryRow key = extra.get(i);
                if (applyNestedKeyNullStrategy(key)) {
                    target.add(key);
                }
            }
        }
        for (BinaryRow key : extraKeys) {
            target.add(key);
        }
        return target;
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
        private int firstNullKeyIndex = Integer.MAX_VALUE;
        @Nullable private transient FieldNestedUpdateAgg owner;

        private TombstoneLog(@Nullable FieldNestedUpdateAgg owner) {
            this.entries = new ArrayList<>();
            this.firstIndex = new HashMap<>();
            this.owner = owner;
        }

        private TombstoneLog(List<BinaryRow> prefixEntries) {
            int size = prefixEntries.size();
            this.entries = new ArrayList<>(size);
            this.firstIndex = new HashMap<>(Math.max(16, (int) (size / 0.75f) + 1));
            for (int i = 0; i < size; i++) {
                BinaryRow key = prefixEntries.get(i);
                this.entries.add(key);
                this.firstIndex.put(key, i);
                if (firstNullKeyIndex == Integer.MAX_VALUE && key.anyNull()) {
                    firstNullKeyIndex = i;
                }
            }
            this.owner = null;
        }

        private boolean canAppend(FieldNestedUpdateAgg caller, int snapshotLimit) {
            return owner == caller && entries.size() == snapshotLimit;
        }

        private void add(BinaryRow key) {
            int index = entries.size();
            if (firstIndex.putIfAbsent(key, index) == null) {
                if (firstNullKeyIndex == Integer.MAX_VALUE && key.anyNull()) {
                    firstNullKeyIndex = index;
                }
                entries.add(key);
            }
        }

        private boolean contains(BinaryRow key, int snapshotLimit) {
            Integer index = firstIndex.get(key);
            return index != null && index < snapshotLimit;
        }

        private boolean hasNullKey(int snapshotLimit) {
            return snapshotLimit > firstNullKeyIndex;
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

        private TombstoneLog freeze(int snapshotLimit) {
            detachOwner();
            return snapshotLimit == entries.size()
                    ? this
                    : new TombstoneLog(entries.subList(0, snapshotLimit));
        }
    }

    /**
     * An {@link InternalArray} wrapper over live nested rows that carries retracted nested keys
     * across in-memory split merges.
     */
    private static final class KeyedNestedUpdateArray implements WrappedGenericArray, Serializable {

        private static final long serialVersionUID = 1L;

        private final GenericArray delegate;
        private final TombstoneLog tombstones;
        private final int tombstoneLimit;

        private KeyedNestedUpdateArray(
                GenericArray delegate, TombstoneLog tombstones, int tombstoneLimit) {
            this.delegate = checkNotNull(delegate);
            this.tombstones = checkNotNull(tombstones);
            this.tombstoneLimit = tombstoneLimit;
        }

        @Override
        public GenericArray wrappedArray() {
            return delegate;
        }

        @Override
        public InternalArray copy(UnaryOperator<GenericArray> arrayCopier) {
            return new KeyedNestedUpdateArray(
                    arrayCopier.apply(delegate), tombstones.freeze(tombstoneLimit), tombstoneLimit);
        }

        @Override
        public int size() {
            return delegate.size();
        }

        @Override
        public boolean isNullAt(int pos) {
            return delegate.isNullAt(pos);
        }

        @Override
        public boolean getBoolean(int pos) {
            return delegate.getBoolean(pos);
        }

        @Override
        public byte getByte(int pos) {
            return delegate.getByte(pos);
        }

        @Override
        public short getShort(int pos) {
            return delegate.getShort(pos);
        }

        @Override
        public int getInt(int pos) {
            return delegate.getInt(pos);
        }

        @Override
        public long getLong(int pos) {
            return delegate.getLong(pos);
        }

        @Override
        public float getFloat(int pos) {
            return delegate.getFloat(pos);
        }

        @Override
        public double getDouble(int pos) {
            return delegate.getDouble(pos);
        }

        @Override
        public BinaryString getString(int pos) {
            return delegate.getString(pos);
        }

        @Override
        public Decimal getDecimal(int pos, int precision, int scale) {
            return delegate.getDecimal(pos, precision, scale);
        }

        @Override
        public Timestamp getTimestamp(int pos, int precision) {
            return delegate.getTimestamp(pos, precision);
        }

        @Override
        public byte[] getBinary(int pos) {
            return delegate.getBinary(pos);
        }

        @Override
        public Variant getVariant(int pos) {
            return delegate.getVariant(pos);
        }

        @Override
        public Blob getBlob(int pos) {
            return delegate.getBlob(pos);
        }

        @Override
        public InternalArray getArray(int pos) {
            return delegate.getArray(pos);
        }

        @Override
        public InternalVector getVector(int pos) {
            return delegate.getVector(pos);
        }

        @Override
        public InternalMap getMap(int pos) {
            return delegate.getMap(pos);
        }

        @Override
        public InternalRow getRow(int pos, int numFields) {
            return delegate.getRow(pos, numFields);
        }

        @Override
        public boolean[] toBooleanArray() {
            return delegate.toBooleanArray();
        }

        @Override
        public byte[] toByteArray() {
            return delegate.toByteArray();
        }

        @Override
        public short[] toShortArray() {
            return delegate.toShortArray();
        }

        @Override
        public int[] toIntArray() {
            return delegate.toIntArray();
        }

        @Override
        public long[] toLongArray() {
            return delegate.toLongArray();
        }

        @Override
        public float[] toFloatArray() {
            return delegate.toFloatArray();
        }

        @Override
        public double[] toDoubleArray() {
            return delegate.toDoubleArray();
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (o instanceof WrappedGenericArray) {
                return delegate.equals(((WrappedGenericArray) o).wrappedArray());
            }
            return delegate.equals(o);
        }

        @Override
        public int hashCode() {
            return delegate.hashCode();
        }

        @Override
        public String toString() {
            return delegate.toString();
        }
    }
}
