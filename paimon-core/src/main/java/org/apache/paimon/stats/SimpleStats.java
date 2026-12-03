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
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;

import java.util.ArrayList;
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
            RowType.builder()
                    .field("_MIN_VALUES", newBytesType(false))
                    .field("_MAX_VALUES", newBytesType(false))
                    .field("_NULL_COUNTS", new ArrayType(new BigIntType(true)))
                    .field(
                            "_GEOMETRY_BOUNDS",
                            new ArrayType(
                                    RowType.builder()
                                            .field("_FIELD_ID", DataTypes.INT().notNull())
                                            .field("_MIN_X", DataTypes.DOUBLE().notNull())
                                            .field("_MIN_Y", DataTypes.DOUBLE().notNull())
                                            .field("_MAX_X", DataTypes.DOUBLE().notNull())
                                            .field("_MAX_Y", DataTypes.DOUBLE().notNull())
                                            .build()))
                    .build()
                    .copy(false);

    /** The three-field layout used for key, partition and legacy file statistics. */
    public static final RowType SCALAR_SCHEMA = SCHEMA.project(new int[] {0, 1, 2});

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

    public InternalRow toScalarRow() {
        return GenericRow.of(
                serializeBinaryRow(minValues), serializeBinaryRow(maxValues), nullCounts);
    }

    public InternalRow toRow() {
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
                InternalRow entry = entries.getRow(i, 5);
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
