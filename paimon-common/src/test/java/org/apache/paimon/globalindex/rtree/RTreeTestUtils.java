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
import org.apache.paimon.globalindex.GlobalIndexSingleColumnWriter;
import org.apache.paimon.utils.Pair;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

/** Prepares geometry fixtures in Hilbert order before passing them to the index writer. */
public final class RTreeTestUtils {

    private RTreeTestUtils() {}

    public static void writeSorted(
            GlobalIndexSingleColumnWriter writer, List<Pair<byte[], Long>> rows)
            throws IOException {
        List<Pair<BoundingBox, Long>> envelopes = new ArrayList<>(rows.size());
        BoundingBox extent = BoundingBox.empty();
        for (Pair<byte[], Long> row : rows) {
            byte[] wkb = row.getLeft();
            BoundingBox envelope = wkb == null ? null : BoundingBox.fromWkb(wkb);
            if (envelope != null) {
                extent = extent.union(envelope);
            }
            envelopes.add(Pair.of(envelope, row.getRight()));
        }

        List<Pair<InternalRow, Long>> keys = new ArrayList<>(rows.size());
        for (Pair<BoundingBox, Long> row : envelopes) {
            keys.add(Pair.of(key(row.getLeft(), extent), row.getRight()));
        }
        keys.sort(
                Comparator.comparingInt(
                                (Pair<InternalRow, Long> row) -> {
                                    InternalRow key = row.getLeft();
                                    return key == null || key.isNullAt(0)
                                            ? Integer.MIN_VALUE
                                            : key.getInt(0);
                                })
                        .thenComparingLong(Pair::getRight));
        for (Pair<InternalRow, Long> row : keys) {
            writer.write(row.getLeft(), row.getRight());
        }
    }

    @Nullable
    private static InternalRow key(@Nullable BoundingBox envelope, BoundingBox extent) {
        if (envelope == null || envelope.isEmpty()) {
            return envelope == null ? null : RTreeIndexKeyExtractor.key(envelope);
        }
        double minX = envelope.minX();
        double minY = envelope.minY();
        double maxX = envelope.maxX();
        double maxY = envelope.maxY();
        int hilbert =
                RTreeIndexKeyExtractor.hilbertKey(
                        minX,
                        minY,
                        maxX,
                        maxY,
                        extent.minX(),
                        extent.minY(),
                        extent.maxX(),
                        extent.maxY());
        return GenericRow.of(hilbert, minX, minY, maxX, maxY);
    }
}
