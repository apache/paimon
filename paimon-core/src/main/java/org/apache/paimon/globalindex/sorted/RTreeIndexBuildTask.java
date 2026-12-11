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
import org.apache.paimon.compression.BlockCompressionFactory;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.serializer.BinaryRowSerializer;
import org.apache.paimon.disk.ChannelReaderInputView;
import org.apache.paimon.disk.ChannelWriterOutputView;
import org.apache.paimon.disk.FileChannelUtil;
import org.apache.paimon.disk.FileIOChannel;
import org.apache.paimon.disk.IOManager;
import org.apache.paimon.disk.IOManagerImpl;
import org.apache.paimon.geo.BoundingBox;
import org.apache.paimon.globalindex.GlobalIndexKeyExtractor;
import org.apache.paimon.globalindex.rtree.RTreeGlobalIndexer;
import org.apache.paimon.io.DataInputView;
import org.apache.paimon.io.DataOutputView;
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

import javax.annotation.Nullable;

import java.io.IOException;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;

/** Builds one R-tree file for a contiguous row-ID shard within a table partition. */
public final class RTreeIndexBuildTask implements Serializable {

    private static final long serialVersionUID = 1L;

    private static final byte END_OF_SHARD = 0;
    private static final byte NULL_GEOMETRY = 1;
    private static final byte EMPTY_GEOMETRY = 2;
    private static final byte ENVELOPE = 3;

    private final byte[] partition;
    private final Range range;
    private final List<Split> splits;

    private RTreeIndexBuildTask(byte[] partition, Range range, List<Split> splits) {
        this.partition = partition;
        this.range = range;
        this.splits = splits;
    }

    public static List<RTreeIndexBuildTask> fromShards(
            Map<BinaryRow, Map<Range, List<Split>>> partitionShards, int partitionFieldCount)
            throws IOException {
        BinaryRowSerializer serializer = new BinaryRowSerializer(partitionFieldCount);
        List<RTreeIndexBuildTask> tasks = new ArrayList<>();
        for (Map.Entry<BinaryRow, Map<Range, List<Split>>> partitionEntry :
                partitionShards.entrySet()) {
            byte[] partition = serializer.serializeToBytes(partitionEntry.getKey());
            for (Map.Entry<Range, List<Split>> shard : partitionEntry.getValue().entrySet()) {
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
        RowType sortType =
                RowType.of(
                        new DataType[] {
                            indexWriter.keyExtractor().keyType(), SpecialFields.ROW_ID.type()
                        },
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
            writeSortInput(readBuilder, options, ioManager, sortBuffer);
            if (sortBuffer.isEmpty()) {
                return Collections.emptyList();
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

    private void writeSortInput(
            ReadBuilder readBuilder,
            CoreOptions options,
            IOManager ioManager,
            BinaryExternalSortBuffer sortBuffer)
            throws Exception {
        BlockCompressionFactory compression =
                BlockCompressionFactory.create(options.spillCompressOptions());
        int pageSize = options.pageSize();
        FileIOChannel.ID channel = ioManager.createChannel("rtree-bounds");
        try {
            // Capture each envelope while finding the shard bounds in one source scan.
            ChannelWriterOutputView output =
                    FileChannelUtil.createOutputView(ioManager, channel, compression, pageSize);
            BoundingBox shardBounds;
            try (ChannelWriterOutputView staging = output) {
                shardBounds = writeBounds(readBuilder, staging);
            }

            GlobalIndexKeyExtractor extractor =
                    RTreeGlobalIndexer.normalizedKeyExtractor(shardBounds);
            GenericRow sortRow = new GenericRow(2);
            GlobalIndexKeyExtractor.KeyConsumer addKey =
                    key -> {
                        sortRow.setField(0, key);
                        sortBuffer.write(sortRow);
                    };
            ChannelReaderInputView input =
                    new ChannelReaderInputView(
                            channel, ioManager, compression, pageSize, output.getBlockCount());
            try {
                for (byte tag = input.readByte(); tag != END_OF_SHARD; tag = input.readByte()) {
                    sortRow.setField(1, input.readLong());
                    extractor.extract(readBounds(tag, input), addKey);
                }
            } finally {
                input.close();
            }
        } finally {
            IOManagerImpl.deleteChannel(channel);
        }
    }

    private BoundingBox writeBounds(ReadBuilder readBuilder, DataOutputView output)
            throws Exception {
        BoundingBox bounds = BoundingBox.empty();
        try (CloseableIterator<InternalRow> rows =
                readBuilder.newRead().createReader(splits).toCloseableIterator()) {
            while (rows.hasNext()) {
                InternalRow row = rows.next();
                long rowId = row.getLong(1);
                if (row.isNullAt(0)) {
                    output.writeByte(NULL_GEOMETRY);
                    output.writeLong(rowId);
                    continue;
                }

                BoundingBox envelope = BoundingBox.fromWkb(row.getBinary(0));
                if (envelope.isEmpty()) {
                    output.writeByte(EMPTY_GEOMETRY);
                    output.writeLong(rowId);
                    continue;
                }

                bounds = bounds.union(envelope);
                output.writeByte(ENVELOPE);
                output.writeLong(rowId);
                output.writeDouble(envelope.minX());
                output.writeDouble(envelope.minY());
                output.writeDouble(envelope.maxX());
                output.writeDouble(envelope.maxY());
            }
        }
        output.writeByte(END_OF_SHARD);
        return bounds;
    }

    @Nullable
    private static BoundingBox readBounds(byte tag, DataInputView input) throws IOException {
        switch (tag) {
            case NULL_GEOMETRY:
                return null;
            case EMPTY_GEOMETRY:
                return BoundingBox.empty();
            case ENVELOPE:
                return BoundingBox.of(
                        input.readDouble(),
                        input.readDouble(),
                        input.readDouble(),
                        input.readDouble());
            default:
                throw new IOException("Unknown R-tree staging record tag: " + tag);
        }
    }
}
