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

package org.apache.paimon.globalindex.rtree;

import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.geo.BoundingBox;
import org.apache.paimon.globalindex.GlobalIndexKeyExtractor;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;

import javax.annotation.Nullable;

import java.io.IOException;

/** Extracts geometry envelopes and encodes their centers once the build range bounds are known. */
public final class RTreeIndexKeyExtractor implements GlobalIndexKeyExtractor {

    private static final long serialVersionUID = 1L;

    private static final int GRID_MAX = 0xFFFF;
    private static final RowType KEY_TYPE =
            RowType.of(
                    new DataType[] {
                        DataTypes.INT(),
                        DataTypes.DOUBLE(),
                        DataTypes.DOUBLE(),
                        DataTypes.DOUBLE(),
                        DataTypes.DOUBLE()
                    },
                    new String[] {"hilbert", "min_x", "min_y", "max_x", "max_y"});

    @Override
    public DataType keyType() {
        return KEY_TYPE;
    }

    @Override
    public boolean oneKeyPerRow() {
        return true;
    }

    @Override
    public void extract(@Nullable Object value, KeyConsumer consumer) throws IOException {
        consumer.accept(value == null ? null : key(BoundingBox.fromWkb((byte[]) value)));
    }

    private static InternalRow key(BoundingBox bounds) {
        return GenericRow.of(
                // The build topology replaces the placeholder after aggregating the bounds.
                bounds.isEmpty() ? null : 0,
                bounds.minX(),
                bounds.minY(),
                bounds.maxX(),
                bounds.maxY());
    }

    public static int hilbertKey(
            double minX,
            double minY,
            double maxX,
            double maxY,
            double rangeMinX,
            double rangeMinY,
            double rangeMaxX,
            double rangeMaxY) {
        int x = gridCoordinate(midpoint(minX, maxX), rangeMinX, rangeMaxX);
        int y = gridCoordinate(midpoint(minY, maxY), rangeMinY, rangeMaxY);
        int index = 0;
        for (int bit = 15; bit >= 0; bit--) {
            int rx = (x >>> bit) & 1;
            int ry = (y >>> bit) & 1;
            index |= ((3 * rx) ^ ry) << (2 * bit);
            if (ry == 0) {
                if (rx == 1) {
                    x ^= GRID_MAX;
                    y ^= GRID_MAX;
                }
                int swap = x;
                x = y;
                y = swap;
            }
        }
        // Flip the sign bit so signed integer sorting matches unsigned Hilbert order.
        return index ^ Integer.MIN_VALUE;
    }

    private static double midpoint(double min, double max) {
        double span = max - min;
        return Double.isFinite(span) ? min + span / 2 : min / 2 + max / 2;
    }

    static int gridCoordinate(double value, double min, double max) {
        if (min == max) {
            return 0;
        }
        double span = max - min;
        double fraction =
                Double.isFinite(span)
                        ? (value - min) / span
                        : (value / 2 - min / 2) / (max / 2 - min / 2);
        return Math.min(GRID_MAX, Math.max(0, (int) (fraction * GRID_MAX)));
    }

    @Override
    @Nullable
    public BoundingBox toWriterKey(@Nullable Object sortedKey) {
        if (sortedKey == null) {
            return null;
        }
        InternalRow key = (InternalRow) sortedKey;
        return key.isNullAt(0)
                ? BoundingBox.empty()
                : BoundingBox.of(
                        key.getDouble(1), key.getDouble(2), key.getDouble(3), key.getDouble(4));
    }
}
