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
import java.util.List;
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
 *   <li>geometryBounds: optional XY envelopes in the same column order as nullCounts
 * </ul>
 *
 * <p>Scalar statistics are kept in binary form to reduce memory use. Reading min and max values
 * requires the column types.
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
    private final List<BoundingBox> geometryBounds;

    public SimpleStats(BinaryRow minValues, BinaryRow maxValues, BinaryArray nullCounts) {
        this(minValues, maxValues, nullCounts, Collections.emptyList());
    }

    public SimpleStats(
            BinaryRow minValues,
            BinaryRow maxValues,
            BinaryArray nullCounts,
            List<BoundingBox> geometryBounds) {
        this.minValues = minValues;
        this.maxValues = maxValues;
        this.nullCounts = nullCounts;
        this.geometryBounds =
                geometryBounds.isEmpty()
                        ? Collections.emptyList()
                        : Collections.unmodifiableList(new ArrayList<>(geometryBounds));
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

    /**
     * Bounds in the same column order as {@link #nullCounts()}, with nulls for missing entries.
     * Returns an empty list if the file has no geometry bounds.
     */
    public List<BoundingBox> geometryBounds() {
        return geometryBounds;
    }

    public InternalRow toScalarRow() {
        return GenericRow.of(
                serializeBinaryRow(minValues), serializeBinaryRow(maxValues), nullCounts);
    }

    public InternalRow toRow() {
        GenericArray bounds = null;
        if (!geometryBounds.isEmpty()) {
            InternalRow[] rows = new InternalRow[geometryBounds.size()];
            for (int i = 0; i < rows.length; i++) {
                BoundingBox bbox = geometryBounds.get(i);
                if (bbox != null) {
                    rows[i] = GenericRow.of(bbox.minX(), bbox.minY(), bbox.maxX(), bbox.maxY());
                }
            }
            bounds = new GenericArray(rows);
        }
        return GenericRow.of(
                serializeBinaryRow(minValues), serializeBinaryRow(maxValues), nullCounts, bounds);
    }

    public static SimpleStats fromRow(InternalRow row) {
        BinaryRow minValues = deserializeBinaryRow(row.getBinary(0));
        BinaryRow maxValues = deserializeBinaryRow(row.getBinary(1));
        InternalArray nullCounts = row.getArray(2);
        List<BoundingBox> bounds = Collections.emptyList();
        if (row.getFieldCount() > 3 && !row.isNullAt(3)) {
            InternalArray entries = row.getArray(3);
            bounds = new ArrayList<>(entries.size());
            for (int i = 0; i < entries.size(); i++) {
                if (entries.isNullAt(i)) {
                    bounds.add(null);
                } else {
                    InternalRow entry = entries.getRow(i, 4);
                    bounds.add(
                            BoundingBox.of(
                                    entry.getDouble(0), entry.getDouble(1),
                                    entry.getDouble(2), entry.getDouble(3)));
                }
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
