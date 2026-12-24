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
import org.apache.paimon.data.GenericMap;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalArray;
import org.apache.paimon.data.InternalMap;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.serializer.InternalRowSerializer;
import org.apache.paimon.mergetree.compact.MergeFunction;
import org.apache.paimon.mergetree.compact.ReducerMergeFunctionWrapper;
import org.apache.paimon.mergetree.compact.aggregate.factory.FieldMergeMapAggFactory;
import org.apache.paimon.types.MapType;
import org.apache.paimon.types.RowKind;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.InternalRowUtils;

import javax.annotation.Nullable;

import java.util.HashMap;
import java.util.Map;

/**
 * A partial result has to work both with and without an older map. Split once at the first removal
 * and keep both pieces in sequence order. Subsequent removals can be folded into those same two
 * pieces, even if a key is inserted again.
 */
final class KeyTimePartialMerge extends ReducerMergeFunctionWrapper
        implements MergeFunction.PartialMerge {

    private final InternalRowSerializer keySerializer;
    private final InternalRowSerializer valueSerializer;
    private final MapField[] fields;
    private final boolean removeRecordOnDelete;

    @Nullable private KeyValue previous;
    private boolean pendingRemoval;
    private int inputs;
    private int remaining;

    KeyTimePartialMerge(
            MergeFunction<KeyValue> function,
            RowType keyType,
            RowType valueType,
            int[] positions,
            boolean removeRecordOnDelete) {
        super(function);
        this.removeRecordOnDelete = removeRecordOnDelete;
        keySerializer = new InternalRowSerializer(keyType);
        valueSerializer = new InternalRowSerializer(valueType);
        fields = new MapField[positions.length];
        for (int i = 0; i < positions.length; i++) {
            fields[i] = new MapField(positions[i], (MapType) valueType.getTypeAt(positions[i]));
        }
    }

    @Override
    public void reset() {
        super.reset();
        inputs = 0;
        clearPartialResult();
    }

    private void clearPartialResult() {
        previous = null;
        pendingRemoval = false;
        remaining = 0;
        for (MapField field : fields) {
            field.removed.clear();
        }
    }

    @Override
    public void add(KeyValue kv) {
        if (removeRecordOnDelete && kv.valueKind() == RowKind.DELETE) {
            // Let the aggregate process the delete, including validation of earlier inputs.
            clearPartialResult();
        } else if (previous == null && inputs > 0) {
            if (inputs == 1) {
                // Avoid scanning a map when there is only one record for the key.
                KeyValue first = super.getResult();
                pendingRemoval = first.isAdd() && hasRemoval(first.value());
            }
            if (kv.isAdd() && (pendingRemoval || hasRemoval(kv.value()))) {
                KeyValue prefix = super.getResult();
                if (prefix.isAdd()) {
                    previous =
                            new KeyValue()
                                    .replace(
                                            keySerializer.copy(prefix.key()),
                                            prefix.sequenceNumber(),
                                            prefix.valueKind(),
                                            copyValue(prefix.value()));
                    super.reset();
                } else {
                    // A leading retract must reach the configured aggregators first.
                    pendingRemoval = true;
                }
            }
        }
        if (previous != null) {
            if (kv.isAdd()) {
                for (MapField field : fields) {
                    field.collect(kv.value());
                }
            }
            remaining++;
        }
        super.add(kv);
        inputs++;
    }

    private boolean hasRemoval(InternalRow row) {
        for (MapField field : fields) {
            if (field.hasRemoval(row)) {
                return true;
            }
        }
        return false;
    }

    private GenericRow copyValue(InternalRow from) {
        GenericRow copy = new GenericRow(from.getFieldCount());
        valueSerializer.copyRowData(from, copy);
        return copy;
    }

    @Override
    @Nullable
    public KeyValue previousResult() {
        return previous;
    }

    @Override
    public KeyValue getResult() {
        KeyValue last = super.getResult();
        if (previous != null && remaining > 1 && previous.isAdd() && last.isAdd()) {
            GenericRow left = (GenericRow) previous.value();
            GenericRow right = copyValue(last.value());
            for (MapField field : fields) {
                field.preserveRemovals(left, right);
            }
            return new KeyValue()
                    .replace(last.key(), last.sequenceNumber(), last.valueKind(), right);
        }
        return last;
    }

    private static final class MapField {
        private final int pos;
        private final MapType type;
        private final InternalArray.ElementGetter keyGetter;
        private final FieldMergeMapAgg maps;
        private final Map<Object, Object> removed = new HashMap<>();

        MapField(int pos, MapType type) {
            this.pos = pos;
            this.type = type;
            this.keyGetter = InternalArray.createElementGetter(type.getKeyType());
            this.maps = new FieldMergeMapAgg(FieldMergeMapAggFactory.NAME, type);
        }

        boolean hasRemoval(InternalRow row) {
            if (row.isNullAt(pos)) {
                return false;
            }
            InternalArray values = row.getMap(pos).valueArray();
            for (int i = 0; i < values.size(); i++) {
                if (values.isNullAt(i)) {
                    return true;
                }
            }
            return false;
        }

        void collect(InternalRow row) {
            if (!row.isNullAt(pos)) {
                collectNulls(row.getMap(pos), removed);
            }
        }

        private void collectNulls(InternalMap map, Map<Object, Object> target) {
            InternalArray keys = map.keyArray();
            InternalArray values = map.valueArray();
            for (int i = 0; i < map.size(); i++) {
                if (values.isNullAt(i)) {
                    Object key = keyGetter.getElementOrNull(keys, i);
                    target.put(InternalRowUtils.copy(key, type.getKeyType()), null);
                }
            }
        }

        void preserveRemovals(GenericRow left, GenericRow right) {
            if (removed.isEmpty() || right.isNullAt(pos)) {
                return;
            }
            // Plain map merge overwrites by key, without interpreting nulls as deletions.
            // Clear the timestamp in the first row. In the second row, a reinserted value
            // wins over the removal. Absent keys still carry a removal to older runs.
            InternalMap clears = new GenericMap(removed);
            InternalMap suffix = right.getMap(pos);
            InternalMap later = (InternalMap) maps.agg(clears, suffix);
            if (left.isNullAt(pos)) {
                // The first non-null map is taken as-is. Do not replay its raw nulls as
                // another removal when this is the first map in the entire history.
                Map<Object, Object> initialNulls = new HashMap<>();
                collectNulls(suffix, initialNulls);
                if (!initialNulls.isEmpty()) {
                    later = (InternalMap) maps.retract(later, new GenericMap(initialNulls));
                }
            }
            left.setField(pos, maps.agg(left.isNullAt(pos) ? suffix : left.getMap(pos), clears));
            right.setField(pos, later);
        }
    }
}
