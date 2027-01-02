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

package org.apache.paimon.globalindex;

import org.apache.paimon.fs.Path;
import org.apache.paimon.globalindex.bitmap.BitmapGlobalIndexerFactory;
import org.apache.paimon.utils.Range;
import org.apache.paimon.utils.RoaringNavigableMap64;

import javax.annotation.Nullable;

import java.util.Objects;

/** A router, vector shard or scalar index file in a centroid index. */
public final class CentroidIndexFile extends GlobalIndexIOMeta {

    private final boolean routingModel;
    @Nullable private final String scalarIndexType;
    private final int countOrId;
    private final long rowIdOffset;
    private final long rowRangeSize;

    public CentroidIndexFile(
            Path path,
            long size,
            long rows,
            @Nullable byte[] payload,
            boolean routingModel,
            boolean scalarIndex,
            int countOrId,
            long rowIdOffset,
            long rowRangeSize) {
        this(
                path,
                size,
                rows,
                payload,
                routingModel,
                scalarIndex ? BitmapGlobalIndexerFactory.IDENTIFIER : null,
                countOrId,
                rowIdOffset,
                rowRangeSize);
    }

    public CentroidIndexFile(
            Path path,
            long size,
            long rows,
            @Nullable byte[] payload,
            boolean routingModel,
            @Nullable String scalarIndexType,
            int countOrId,
            long rowIdOffset,
            long rowRangeSize) {
        super(path, size, rows, payload);
        this.routingModel = routingModel;
        this.scalarIndexType = scalarIndexType;
        this.countOrId = countOrId;
        this.rowIdOffset = rowIdOffset;
        this.rowRangeSize = rowRangeSize;
    }

    public boolean routingModel() {
        return routingModel;
    }

    public boolean scalarIndex() {
        return scalarIndexType != null;
    }

    public String scalarIndexType() {
        if (scalarIndexType == null) {
            throw new IllegalStateException("Expected a centroid scalar index.");
        }
        return scalarIndexType;
    }

    /** Number of centroids in this router. */
    public int nlist() {
        if (!routingModel) {
            throw new IllegalStateException("Expected a routing model.");
        }
        return countOrId;
    }

    /** Centroid to which this shard belongs. */
    public int centroid() {
        if (routingModel || scalarIndex()) {
            throw new IllegalStateException("Expected a centroid shard.");
        }
        return countOrId;
    }

    /** Table field indexed by this scalar index. */
    public int fieldId() {
        if (!scalarIndex()) {
            throw new IllegalStateException("Expected a centroid scalar index.");
        }
        return countOrId;
    }

    /** Offset of the file's first row ID from the start of the index's range. */
    public long rowIdOffset() {
        return rowIdOffset;
    }

    /** Size of a shard or scalar index's source range, or zero for a router. */
    public long rowRangeSize() {
        return rowRangeSize;
    }

    /** Select and translate index-relative row IDs to a shard's local row IDs. */
    public RoaringNavigableMap64 localRowIds(RoaringNavigableMap64 rows) {
        if (rows.isEmpty()) {
            return rows;
        }
        if (rowIdOffset == 0) {
            long last = rows.last();
            if (last >= 0 && last < rowRangeSize) {
                return rows;
            }
        }
        return rows.relativeRange(new Range(rowIdOffset, rowIdOffset + rowRangeSize - 1));
    }

    @Override
    public boolean equals(Object other) {
        if (!super.equals(other)) {
            return false;
        }
        CentroidIndexFile file = (CentroidIndexFile) other;
        return routingModel == file.routingModel
                && Objects.equals(scalarIndexType, file.scalarIndexType)
                && countOrId == file.countOrId
                && rowIdOffset == file.rowIdOffset
                && rowRangeSize == file.rowRangeSize;
    }

    @Override
    public int hashCode() {
        return Objects.hash(
                super.hashCode(),
                routingModel,
                scalarIndexType,
                countOrId,
                rowIdOffset,
                rowRangeSize);
    }
}
