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

package org.apache.paimon.stats;

import org.apache.paimon.annotation.Public;
import org.apache.paimon.data.BinaryArray;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.GenericArray;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalArray;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.geo.BoundingBox;
import org.apache.paimon.types.ArrayType;
import org.apache.paimon.types.BigIntType;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import static org.apache.paimon.data.BinaryRow.EMPTY_ROW;
import static org.apache.paimon.utils.SerializationUtils.deserializeBinaryRow;
import static org.apache.paimon.utils.SerializationUtils.newBytesType;
import static org.apache.paimon.utils.SerializationUtils.serializeBinaryRow;

/**
 * The statistics for columns, supports the following stats.
 *
 * <ul>
 *   <li>minValues: the minimum values of the columns
 *   <li>maxValues: the maximum values of the columns
 *   <li>nullCounts: the number of nulls of the columns
 *   <li>geometryBounds: optional XY envelopes for geometry value columns by field ID
 * </ul>
 *
 * <p>All statistics are stored in the form of a Binary, which can significantly reduce its memory
 * consumption, but the cost is that the column type needs to be known when getting.
 *
 * @since 0.9.0
 */
@Public
public class SimpleStats {

    public static final RowType SCHEMA =
            new RowType(
                    false,
                    Arrays.asList(
                            new DataField(0, "_MIN_VALUES", newBytesType(false)),
                            new DataField(1, "_MAX_VALUES", newBytesType(false)),
                            new DataField(2, "_NULL_COUNTS", new ArrayType(new BigIntType(true)))));

    private static final RowType GEOMETRY_BOUNDS_TYPE =
            RowType.of(
                    new DataField(0, "_FIELD_ID", DataTypes.INT().notNull()),
                    new DataField(1, "_MIN_X", DataTypes.DOUBLE().notNull()),
                    new DataField(2, "_MIN_Y", DataTypes.DOUBLE().notNull()),
                    new DataField(3, "_MAX_X", DataTypes.DOUBLE().notNull()),
                    new DataField(4, "_MAX_Y", DataTypes.DOUBLE().notNull()));

    public static final RowType VALUE_STATS_SCHEMA =
            new RowType(
                    false,
                    Arrays.asList(
                            SCHEMA.getFields().get(0),
                            SCHEMA.getFields().get(1),
                            SCHEMA.getFields().get(2),
                            new DataField(
                                    3, "_GEOMETRY_BOUNDS", new ArrayType(GEOMETRY_BOUNDS_TYPE))));

    /** Empty stats for 0 column number. */
    public static final SimpleStats EMPTY_STATS =
            new SimpleStats(EMPTY_ROW, EMPTY_ROW, BinaryArray.fromLongArray(new Long[0]));

    private final BinaryRow minValues;
    private final BinaryRow maxValues;
    private final BinaryArray nullCounts;
    private final Map<Integer, BoundingBox> geometryBounds;

    public SimpleStats(BinaryRow minValues, BinaryRow maxValues, BinaryArray nullCounts) {
        this(minValues, maxValues, nullCounts, Collections.emptyMap());
    }

    public SimpleStats(
            BinaryRow minValues,
            BinaryRow maxValues,
            BinaryArray nullCounts,
            Map<Integer, BoundingBox> geometryBounds) {
        this.minValues = minValues;
        this.maxValues = maxValues;
        this.nullCounts = nullCounts;
        this.geometryBounds =
                geometryBounds.isEmpty()
                        ? Collections.emptyMap()
                        : Collections.unmodifiableMap(new LinkedHashMap<>(geometryBounds));
    }

    public BinaryRow minValues() {
        return minValues;
    }

    public BinaryRow maxValues() {
        return maxValues;
    }

    public BinaryArray nullCounts() {
        return nullCounts;
    }

    /** Optional geometry bounds keyed by the source schema's field IDs. */
    public Map<Integer, BoundingBox> geometryBounds() {
        return geometryBounds;
    }

    /** Serializes the scalar statistics used for partition and key metadata. */
    public InternalRow toRow() {
        return GenericRow.of(
                serializeBinaryRow(minValues), serializeBinaryRow(maxValues), nullCounts);
    }

    public InternalRow toValueStatsRow() {
        GenericArray bounds = null;
        if (!geometryBounds.isEmpty()) {
            List<InternalRow> rows = new ArrayList<>(geometryBounds.size());
            geometryBounds.forEach(
                    (id, bbox) ->
                            rows.add(
                                    GenericRow.of(
                                            id,
                                            bbox.minX(),
                                            bbox.minY(),
                                            bbox.maxX(),
                                            bbox.maxY())));
            bounds = new GenericArray(rows.toArray());
        }
        return GenericRow.of(
                serializeBinaryRow(minValues), serializeBinaryRow(maxValues), nullCounts, bounds);
    }

    public static SimpleStats fromRow(InternalRow row) {
        BinaryRow minValues = deserializeBinaryRow(row.getBinary(0));
        BinaryRow maxValues = deserializeBinaryRow(row.getBinary(1));
        InternalArray nullCounts = row.getArray(2);
        Map<Integer, BoundingBox> bounds = Collections.emptyMap();
        if (row.getFieldCount() > 3 && !row.isNullAt(3)) {
            bounds = new LinkedHashMap<>();
            InternalArray entries = row.getArray(3);
            for (int i = 0; i < entries.size(); i++) {
                InternalRow entry = entries.getRow(i, GEOMETRY_BOUNDS_TYPE.getFieldCount());
                bounds.put(
                        entry.getInt(0),
                        BoundingBox.of(
                                entry.getDouble(1), entry.getDouble(2),
                                entry.getDouble(3), entry.getDouble(4)));
            }
        }
        if (minValues.getFieldCount() == 0
                && maxValues.getFieldCount() == 0
                && nullCounts.size() == 0
                && bounds.isEmpty()) {
            return EMPTY_STATS;
        }
        return new SimpleStats(minValues, maxValues, BinaryArray.fromLongArray(nullCounts), bounds);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        SimpleStats that = (SimpleStats) o;
        return Objects.equals(minValues, that.minValues)
                && Objects.equals(maxValues, that.maxValues)
                && Objects.equals(nullCounts, that.nullCounts)
                && geometryBounds.equals(that.geometryBounds);
    }

    @Override
    public int hashCode() {
        return Objects.hash(minValues, maxValues, nullCounts, geometryBounds);
    }
}
