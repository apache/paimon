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
        List<EnvelopeRow> envelopes = new ArrayList<>(rows.size());
        BoundingBox extent = BoundingBox.empty();
        for (Pair<byte[], Long> row : rows) {
            byte[] wkb = row.getLeft();
            BoundingBox envelope = wkb == null ? null : BoundingBox.fromWkb(wkb);
            if (envelope != null) {
                extent = extent.union(envelope);
            }
            envelopes.add(new EnvelopeRow(envelope, row.getRight()));
        }

        for (EnvelopeRow row : envelopes) {
            BoundingBox envelope = row.envelope;
            if (envelope != null && !envelope.isEmpty()) {
                row.hilbert =
                        RTreeIndexKeyExtractor.hilbertKey(
                                envelope.minX(),
                                envelope.minY(),
                                envelope.maxX(),
                                envelope.maxY(),
                                extent.minX(),
                                extent.minY(),
                                extent.maxX(),
                                extent.maxY());
            }
        }
        envelopes.sort(
                Comparator.comparingInt((EnvelopeRow row) -> row.hilbert)
                        .thenComparingLong(row -> row.rowId));
        for (EnvelopeRow row : envelopes) {
            writer.write(row.envelope, row.rowId);
        }
    }

    private static final class EnvelopeRow {
        @Nullable private final BoundingBox envelope;
        private final long rowId;
        private int hilbert = Integer.MIN_VALUE;

        private EnvelopeRow(@Nullable BoundingBox envelope, long rowId) {
            this.envelope = envelope;
            this.rowId = rowId;
        }
    }
}
