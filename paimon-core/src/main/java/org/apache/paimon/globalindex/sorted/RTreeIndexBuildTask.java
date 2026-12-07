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

package org.apache.paimon.globalindex.sorted;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.serializer.BinaryRowSerializer;
import org.apache.paimon.disk.IOManager;
import org.apache.paimon.geo.BoundingBox;
import org.apache.paimon.globalindex.GlobalIndexKeyExtractor;
import org.apache.paimon.globalindex.rtree.RTreeGlobalIndexer;
import org.apache.paimon.sort.BinaryExternalSortBuffer;
import org.apache.paimon.table.SpecialFields;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.CloseableIterator;
import org.apache.paimon.utils.MutableObjectIterator;
import org.apache.paimon.utils.Range;

import java.io.IOException;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.apache.paimon.globalindex.GlobalIndexBuilderUtils.shardSplitsByRowRange;

/** Builds one R-tree file for a contiguous row-ID shard within a table partition. */
public final class RTreeIndexBuildTask implements Serializable {

    private static final long serialVersionUID = 1L;

    private final byte[] partition;
    private final Range range;
    private final List<Split> splits;

    private RTreeIndexBuildTask(byte[] partition, Range range, List<Split> splits) {
        this.partition = partition;
        this.range = range;
        this.splits = splits;
    }

    public static List<RTreeIndexBuildTask> plan(
            Map<BinaryRow, Map<Range, List<Split>>> partitionRangeSplits,
            int partitionFieldCount,
            long rowsPerFile)
            throws IOException {
        BinaryRowSerializer serializer = new BinaryRowSerializer(partitionFieldCount);
        List<RTreeIndexBuildTask> tasks = new ArrayList<>();
        for (Map.Entry<BinaryRow, Map<Range, List<Split>>> partitionEntry :
                partitionRangeSplits.entrySet()) {
            byte[] partition = serializer.serializeToBytes(partitionEntry.getKey());
            // A shard writes one file after locally sorting its Hilbert keys.
            Map<Range, List<Split>> shards =
                    shardSplitsByRowRange(partitionEntry.getValue(), rowsPerFile);
            for (Map.Entry<Range, List<Split>> shard : shards.entrySet()) {
                tasks.add(new RTreeIndexBuildTask(partition, shard.getKey(), shard.getValue()));
            }
        }
        return tasks;
    }

    public List<CommitMessage> build(
            ReadBuilder readBuilder,
            SortedGlobalIndexWriter indexWriter,
            CoreOptions options,
            IOManager ioManager,
            int partitionFieldCount,
            long scanSnapshotId)
            throws Exception {
        GlobalIndexKeyExtractor extractor =
                RTreeGlobalIndexer.normalizedKeyExtractor(bounds(readBuilder));
        RowType sortType =
                RowType.of(
                        new DataType[] {extractor.keyType(), SpecialFields.ROW_ID.type()},
                        new String[] {"hilbert_key", SpecialFields.ROW_ID.name()});
        BinaryExternalSortBuffer sortBuffer =
                BinaryExternalSortBuffer.create(
                        ioManager,
                        sortType,
                        new int[] {0, 1},
                        options.writeBufferSize(),
                        options.pageSize(),
                        options.localSortMaxNumFileHandles(),
                        options.spillCompressOptions(),
                        options.writeBufferSpillDiskSize());
        try {
            GenericRow sortRow = new GenericRow(2);
            try (CloseableIterator<InternalRow> rows =
                    readBuilder.newRead().createReader(splits).toCloseableIterator()) {
                while (rows.hasNext()) {
                    InternalRow row = rows.next();
                    sortRow.setField(1, row.getLong(1));
                    extractor.extract(
                            row.isNullAt(0) ? null : row.getBinary(0),
                            key -> {
                                sortRow.setField(0, key);
                                sortBuffer.write(sortRow);
                            });
                }
            }

            MutableObjectIterator<BinaryRow> sorted = sortBuffer.sortedIterator();
            BinaryRow reuse = new BinaryRow(sortType.getFieldCount());
            return indexWriter.buildForSinglePartition(
                    range,
                    new BinaryRowSerializer(partitionFieldCount).deserializeFromBytes(partition),
                    () -> sorted.next(reuse),
                    scanSnapshotId);
        } finally {
            sortBuffer.clear();
        }
    }

    private BoundingBox bounds(ReadBuilder readBuilder) throws Exception {
        BoundingBox bounds = BoundingBox.empty();
        // Both reads use the same planned splits, including their row-ID filters.
        try (CloseableIterator<InternalRow> rows =
                readBuilder.newRead().createReader(splits).toCloseableIterator()) {
            while (rows.hasNext()) {
                InternalRow row = rows.next();
                if (!row.isNullAt(0)) {
                    bounds = bounds.union(BoundingBox.fromWkb(row.getBinary(0)));
                }
            }
        }
        return bounds;
    }
}
