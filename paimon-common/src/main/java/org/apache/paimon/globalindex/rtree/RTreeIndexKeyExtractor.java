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
import org.apache.paimon.sort.hilbert.HilbertIndexer;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;

import javax.annotation.Nullable;

import java.io.IOException;

/** Extracts a geometry envelope and the Hilbert key of its center. */
final class RTreeIndexKeyExtractor implements GlobalIndexKeyExtractor {

    private static final long serialVersionUID = 1L;

    private static final RowType POINT_TYPE =
            RowType.of(
                    new DataType[] {DataTypes.DOUBLE(), DataTypes.DOUBLE()},
                    new String[] {"x", "y"});
    private static final RowType KEY_TYPE =
            RowType.of(
                    new DataType[] {
                        DataTypes.BYTES(),
                        DataTypes.DOUBLE(),
                        DataTypes.DOUBLE(),
                        DataTypes.DOUBLE(),
                        DataTypes.DOUBLE()
                    },
                    new String[] {"hilbert", "min_x", "min_y", "max_x", "max_y"});

    private transient HilbertIndexer hilbert;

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

    private InternalRow key(BoundingBox bounds) {
        return GenericRow.of(
                bounds.isEmpty() ? null : hilbertKey(bounds),
                bounds.minX(),
                bounds.minY(),
                bounds.maxX(),
                bounds.maxY());
    }

    private byte[] hilbertKey(BoundingBox bounds) {
        if (hilbert == null) {
            hilbert = new HilbertIndexer(POINT_TYPE, POINT_TYPE.getFieldNames());
            hilbert.open();
        }
        return hilbert.index(
                GenericRow.of(
                        bounds.minX() / 2 + bounds.maxX() / 2,
                        bounds.minY() / 2 + bounds.maxY() / 2));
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
