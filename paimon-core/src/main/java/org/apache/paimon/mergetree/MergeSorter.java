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

package org.apache.paimon.mergetree;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.CoreOptions.SortEngine;
import org.apache.paimon.KeyValue;
import org.apache.paimon.compression.BlockCompressionFactory;
import org.apache.paimon.compression.CompressOptions;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.serializer.BinaryRowSerializer;
import org.apache.paimon.disk.ChannelReaderInputView;
import org.apache.paimon.disk.ChannelReaderInputViewIterator;
import org.apache.paimon.disk.ChannelWithMeta;
import org.apache.paimon.disk.ChannelWriterOutputView;
import org.apache.paimon.disk.FileChannelUtil;
import org.apache.paimon.disk.FileIOChannel;
import org.apache.paimon.disk.IOManager;
import org.apache.paimon.disk.IOManagerImpl;
import org.apache.paimon.memory.CachelessSegmentPool;
import org.apache.paimon.memory.MemorySegmentPool;
import org.apache.paimon.mergetree.compact.MergeFunctionWrapper;
import org.apache.paimon.mergetree.compact.SortMergeReader;
import org.apache.paimon.options.MemorySize;
import org.apache.paimon.reader.ReaderSupplier;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.reader.RecordReader.RecordIterator;
import org.apache.paimon.reader.SizedReaderSupplier;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.ExceptionUtils;
import org.apache.paimon.utils.FieldsComparator;
import org.apache.paimon.utils.IOUtils;
import org.apache.paimon.utils.KeyValueWithLevelNoReusingSerializer;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

import static org.apache.paimon.utils.Preconditions.checkArgument;

/** The merge sorter to sort and merge readers with key overlap. */
public class MergeSorter {

    private final RowType keyType;
    private RowType valueType;

    private final SortEngine sortEngine;
    private final int spillThreshold;
    private final CompressOptions compression;

    private final CachelessSegmentPool memoryPool;

    @Nullable private IOManager ioManager;

    public MergeSorter(
            CoreOptions options,
            RowType keyType,
            RowType valueType,
            @Nullable IOManager ioManager) {
        this.sortEngine = options.sortEngine();
        this.spillThreshold = options.sortSpillThreshold();
        this.compression = options.spillCompressOptions();
        this.keyType = keyType;
        this.valueType = valueType;
        this.memoryPool =
                new CachelessSegmentPool(options.sortSpillBufferSize(), options.pageSize());
        this.ioManager = ioManager;
    }

    public long sortBufferTotalBytes() {
        return (long) memoryPool.maxPages() * memoryPool.pageSize();
    }

    public long sortBufferUsedBytes() {
        return (long) (memoryPool.maxPages() - memoryPool.freePages()) * memoryPool.pageSize();
    }

    public MemorySegmentPool memoryPool() {
        return memoryPool;
    }

    public RowType valueType() {
        return valueType;
    }

    public void setIOManager(IOManager ioManager) {
        this.ioManager = ioManager;
    }

    public void setProjectedValueType(RowType projectedType) {
        this.valueType = projectedType;
    }

    public <T> RecordReader<T> mergeSort(
            List<SizedReaderSupplier<KeyValue>> lazyReaders,
            Comparator<InternalRow> keyComparator,
            @Nullable FieldsComparator userDefinedSeqComparator,
            MergeFunctionWrapper<T> mergeFunction)
            throws IOException {
        if (ioManager != null && lazyReaders.size() > spillThreshold) {
            return spillMergeSort(
                    lazyReaders, keyComparator, userDefinedSeqComparator, mergeFunction);
        }

        return mergeSortNoSpill(
                lazyReaders, keyComparator, userDefinedSeqComparator, mergeFunction);
    }

    public <T> RecordReader<T> mergeSortNoSpill(
            List<? extends ReaderSupplier<KeyValue>> lazyReaders,
            Comparator<InternalRow> keyComparator,
            @Nullable FieldsComparator userDefinedSeqComparator,
            MergeFunctionWrapper<T> mergeFunction)
            throws IOException {
        List<RecordReader<KeyValue>> readers = new ArrayList<>(lazyReaders.size());
        try {
            for (ReaderSupplier<KeyValue> supplier : lazyReaders) {
                readers.add(supplier.get());
            }

            return SortMergeReader.createSortMergeReader(
                    readers, keyComparator, userDefinedSeqComparator, mergeFunction, sortEngine);
        } catch (Throwable t) {
            // If creating any reader or the sort-merge reader fails, close all opened readers.
            readers.forEach(IOUtils::closeQuietly);
            ExceptionUtils.rethrowIOException(t);
            throw new AssertionError("Unreachable");
        }
    }

    private <T> RecordReader<T> spillMergeSort(
            List<SizedReaderSupplier<KeyValue>> inputReaders,
            Comparator<InternalRow> keyComparator,
            @Nullable FieldsComparator userDefinedSeqComparator,
            MergeFunctionWrapper<T> mergeFunction)
            throws IOException {
        List<SizedReaderSupplier<KeyValue>> sortedReaders = new ArrayList<>(inputReaders);
        sortedReaders.sort(Comparator.comparingLong(SizedReaderSupplier::estimateSize));
        int spillSize = inputReaders.size() - spillThreshold;

        List<ReaderSupplier<KeyValue>> readers =
                new ArrayList<>(sortedReaders.subList(spillSize, sortedReaders.size()));
        // A spill belongs to this call until its supplier hands it off to a reader.
        Set<FileIOChannel.ID> pendingChannels = new LinkedHashSet<>();
        try {
            for (ReaderSupplier<KeyValue> supplier : sortedReaders.subList(0, spillSize)) {
                readers.add(spill(supplier, pendingChannels));
            }
            return mergeSortNoSpill(
                    readers, keyComparator, userDefinedSeqComparator, mergeFunction);
        } finally {
            for (FileIOChannel.ID channel : pendingChannels) {
                IOManagerImpl.deleteChannel(channel);
            }
        }
    }

    private ReaderSupplier<KeyValue> spill(
            ReaderSupplier<KeyValue> readerSupplier, Set<FileIOChannel.ID> pendingChannels)
            throws IOException {
        checkArgument(ioManager != null);

        FileIOChannel.ID channel = ioManager.createChannel();
        pendingChannels.add(channel);
        KeyValueWithLevelNoReusingSerializer serializer =
                new KeyValueWithLevelNoReusingSerializer(keyType, valueType);
        BlockCompressionFactory compressFactory = BlockCompressionFactory.create(compression);
        int compressBlock = (int) MemorySize.parse("64 kb").getBytes();

        ChannelWriterOutputView out =
                FileChannelUtil.createOutputView(
                        ioManager, channel, compressFactory, compressBlock);
        try (ChannelWriterOutputView output = out;
                RecordReader<KeyValue> reader = readerSupplier.get()) {
            RecordIterator<KeyValue> batch;
            while ((batch = reader.readBatch()) != null) {
                try {
                    KeyValue record;
                    while ((record = batch.next()) != null) {
                        serializer.serialize(record, output);
                    }
                } finally {
                    batch.releaseBatch();
                }
            }
        }

        ChannelWithMeta channelWithMeta =
                new ChannelWithMeta(channel, out.getBlockCount(), out.getWriteBytes());
        return new SpilledReaderSupplier(
                channelWithMeta, compressFactory, compressBlock, serializer, pendingChannels);
    }

    private class SpilledReaderSupplier implements ReaderSupplier<KeyValue> {

        private final ChannelWithMeta channel;
        private final Set<FileIOChannel.ID> pendingChannels;
        private final BlockCompressionFactory compressFactory;
        private final int compressBlock;
        private final KeyValueWithLevelNoReusingSerializer serializer;

        public SpilledReaderSupplier(
                ChannelWithMeta channel,
                BlockCompressionFactory compressFactory,
                int compressBlock,
                KeyValueWithLevelNoReusingSerializer serializer,
                Set<FileIOChannel.ID> pendingChannels) {
            this.channel = channel;
            this.pendingChannels = pendingChannels;
            this.compressFactory = compressFactory;
            this.compressBlock = compressBlock;
            this.serializer = serializer;
        }

        @Override
        public RecordReader<KeyValue> get() throws IOException {
            ChannelReaderInputView view =
                    FileChannelUtil.createInputView(
                            ioManager, channel, new ArrayList<>(), compressFactory, compressBlock);
            try {
                BinaryRowSerializer rowSerializer = new BinaryRowSerializer(serializer.numFields());
                ChannelReaderInputViewIterator iterator =
                        new ChannelReaderInputViewIterator(view, null, rowSerializer);
                ChannelReaderReader reader = new ChannelReaderReader(view, iterator, serializer);
                pendingChannels.remove(channel.getChannel());
                return reader;
            } catch (Throwable t) {
                IOUtils.closeQuietly(view.getChannel()::close);
                throw t;
            }
        }
    }

    private static class ChannelReaderReader implements RecordReader<KeyValue> {

        private final ChannelReaderInputView view;
        private final ChannelReaderInputViewIterator iterator;
        private final KeyValueWithLevelNoReusingSerializer serializer;

        private ChannelReaderReader(
                ChannelReaderInputView view,
                ChannelReaderInputViewIterator iterator,
                KeyValueWithLevelNoReusingSerializer serializer) {
            this.view = view;
            this.iterator = iterator;
            this.serializer = serializer;
        }

        private boolean read = false;

        @Override
        public RecordIterator<KeyValue> readBatch() {
            if (read) {
                return null;
            }

            read = true;
            return new RecordIterator<KeyValue>() {
                @Override
                public KeyValue next() throws IOException {
                    BinaryRow noReuseRow = iterator.next();
                    if (noReuseRow == null) {
                        return null;
                    }
                    return serializer.fromRow(noReuseRow);
                }

                @Override
                public void releaseBatch() {}
            };
        }

        @Override
        public void close() throws IOException {
            view.getChannel().closeAndDelete();
        }
    }
}
