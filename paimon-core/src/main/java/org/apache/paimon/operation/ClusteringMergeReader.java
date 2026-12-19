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

package org.apache.paimon.operation;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.KeyValue;
import org.apache.paimon.data.serializer.RowCompactedSerializer;
import org.apache.paimon.disk.IOManager;
import org.apache.paimon.lookup.sort.db.LocalKvDb;
import org.apache.paimon.memory.MemorySlice;
import org.apache.paimon.mergetree.compact.MergeFunction;
import org.apache.paimon.reader.ReaderSupplier;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.FileIOUtils;
import org.apache.paimon.utils.KeyValueWithLevelNoReusingSerializer;

import javax.annotation.Nullable;

import java.io.Closeable;
import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;

import static org.apache.paimon.CoreOptions.READ_BATCH_SIZE;
import static org.apache.paimon.types.DataTypeRoot.DOUBLE;
import static org.apache.paimon.types.DataTypeRoot.FLOAT;

/** Applies merged level-0 records while scanning deletion-vector-filtered clustered files. */
final class ClusteringMergeReader implements RecordReader<KeyValue> {

    private final LocalKvDb pendingUpdates;
    private final File indexDirectory;
    private final RowCompactedSerializer keySerializer;
    private final KeyValueWithLevelNoReusingSerializer recordSerializer;
    private final MergeFunction<KeyValue> mergeFunction;
    private final int pendingBatchSize;
    private final long pendingBatchBytes;

    @Nullable private RecordReader<KeyValue> clusteredReader;
    @Nullable private byte[] firstPendingKey;
    @Nullable private LocalKvDb.RangeIterator pendingRange;
    @Nullable private MemorySlice pendingValue;

    static RecordReader<KeyValue> create(
            CoreOptions options,
            RowType keyType,
            RowType valueType,
            @Nullable IOManager ioManager,
            MergeFunction<KeyValue> mergeFunction,
            ReaderSupplier<KeyValue> levelZeroReader,
            ReaderSupplier<KeyValue> clusteredReader)
            throws IOException {
        int pendingBatchSize = options.toConfiguration().get(READ_BATCH_SIZE);
        long pendingBatchBytes = options.sortSpillBufferSize();
        RowCompactedSerializer keySerializer = new RowCompactedSerializer(keyType);
        KeyValueWithLevelNoReusingSerializer recordSerializer =
                new KeyValueWithLevelNoReusingSerializer(keyType, valueType);
        File parent =
                new File(
                        ioManager == null
                                ? System.getProperty("java.io.tmpdir")
                                : ioManager.pickTempDir());
        File indexDirectory =
                Files.createTempDirectory(
                                Files.createDirectories(parent.toPath()), "paimon-clustering-mor-")
                        .toFile();

        LocalKvDb pendingUpdates = null;
        try {
            pendingUpdates =
                    LocalKvDb.builder(indexDirectory)
                            .keyComparator(keySerializer.createSliceComparator())
                            // The key comparator equates NaNs with different raw bit patterns.
                            .bloomFilterEnabled(
                                    keyType.getFieldTypes().stream()
                                            .noneMatch(type -> type.isAnyOf(FLOAT, DOUBLE)))
                            .blockSize(options.localKvDbBlockSize())
                            .memTableFlushThreshold(pendingBatchBytes)
                            .compressOptions(options.spillCompressOptions())
                            .build();
            byte[] firstKey = null;
            try (RecordReader<KeyValue> reader = levelZeroReader.get()) {
                RecordIterator<KeyValue> batch;
                while ((batch = reader.readBatch()) != null) {
                    try {
                        KeyValue record;
                        while ((record = batch.next()) != null) {
                            byte[] key = keySerializer.serializeToBytes(record.key());
                            if (firstKey == null) {
                                // The L0 merge produces records in primary-key order.
                                firstKey = key;
                            }
                            pendingUpdates.put(key, recordSerializer.serializeToBytes(record));
                        }
                    } finally {
                        batch.releaseBatch();
                    }
                }
            }
            if (firstKey == null) {
                closeIndex(pendingUpdates, indexDirectory);
                return clusteredReader.get();
            }
            return new ClusteringMergeReader(
                    pendingUpdates,
                    indexDirectory,
                    firstKey,
                    keySerializer,
                    recordSerializer,
                    mergeFunction,
                    pendingBatchSize,
                    pendingBatchBytes,
                    clusteredReader.get());
        } catch (IOException | RuntimeException e) {
            try {
                closeIndex(pendingUpdates, indexDirectory);
            } catch (IOException closeException) {
                e.addSuppressed(closeException);
            }
            throw e;
        }
    }

    private ClusteringMergeReader(
            LocalKvDb pendingUpdates,
            File indexDirectory,
            byte[] firstKey,
            RowCompactedSerializer keySerializer,
            KeyValueWithLevelNoReusingSerializer recordSerializer,
            MergeFunction<KeyValue> mergeFunction,
            int pendingBatchSize,
            long pendingBatchBytes,
            RecordReader<KeyValue> clusteredReader) {
        this.pendingUpdates = pendingUpdates;
        this.indexDirectory = indexDirectory;
        this.firstPendingKey = firstKey;
        this.keySerializer = keySerializer;
        this.recordSerializer = recordSerializer;
        this.mergeFunction = mergeFunction;
        this.clusteredReader = clusteredReader;
        this.pendingBatchSize = pendingBatchSize;
        this.pendingBatchBytes = pendingBatchBytes;
    }

    @Nullable
    @Override
    public RecordIterator<KeyValue> readBatch() throws IOException {
        if (clusteredReader != null) {
            RecordIterator<KeyValue> batch = clusteredReader.readBatch();
            if (batch != null) {
                return new RecordIterator<KeyValue>() {
                    @Nullable
                    @Override
                    public KeyValue next() throws IOException {
                        KeyValue record;
                        while ((record = batch.next()) != null) {
                            if (keepClusteredRecord(record)) {
                                return record;
                            }
                        }
                        return null;
                    }

                    @Override
                    public void releaseBatch() {
                        batch.releaseBatch();
                    }
                };
            }
            clusteredReader.close();
            clusteredReader = null;
        }
        return readPendingBatch();
    }

    @Nullable
    private RecordIterator<KeyValue> readPendingBatch() throws IOException {
        if (firstPendingKey != null) {
            pendingRange = pendingUpdates.rangeIterator(firstPendingKey, null);
            firstPendingKey = null;
        }
        if (pendingRange == null) {
            return null;
        }
        // Reuse the range cursor across batches. The consumer only receives detached values.
        List<byte[]> values = new ArrayList<>();
        long bytes = 0;
        while (values.size() < pendingBatchSize || values.isEmpty()) {
            if (pendingValue == null) {
                if (!pendingRange.advanceNext()) {
                    pendingRange = null;
                    break;
                }
                pendingValue = pendingRange.getValue();
            }
            if (!values.isEmpty() && bytes + pendingValue.length() > pendingBatchBytes) {
                break;
            }
            values.add(pendingValue.copyBytes());
            bytes += pendingValue.length();
            pendingValue = null;
        }
        if (values.isEmpty()) {
            return null;
        }

        Iterator<byte[]> iterator = values.iterator();
        return new RecordIterator<KeyValue>() {
            @Nullable
            @Override
            public KeyValue next() throws IOException {
                return iterator.hasNext()
                        ? recordSerializer.deserializeFromBytes(iterator.next())
                        : null;
            }

            @Override
            public void releaseBatch() {
                values.clear();
            }
        };
    }

    private boolean keepClusteredRecord(KeyValue clustered) throws IOException {
        byte[] key = keySerializer.serializeToBytes(clustered.key());
        byte[] value = pendingUpdates.get(key);
        if (value == null) {
            return true;
        }

        KeyValue pending = recordSerializer.deserializeFromBytes(value);
        int order = Long.compare(clustered.sequenceNumber(), pending.sequenceNumber());
        if (order == 0) {
            order = Boolean.compare(clustered.isAdd(), pending.isAdd());
        }

        mergeFunction.reset();
        if (order <= 0) {
            mergeFunction.add(clustered);
            mergeFunction.add(pending);
        } else {
            mergeFunction.add(pending);
            mergeFunction.add(clustered);
        }
        // Deduplicate and first-row return the chosen input, or null for ignored deletes.
        KeyValue merged = mergeFunction.getResult();
        if (merged == pending) {
            if (pending.charKeyBytesPreserved() && !clustered.charKeyBytesPreserved()) {
                pending.setCharKeyBytesPreserved(false);
                pendingUpdates.put(key, recordSerializer.serializeToBytes(pending));
            }
            return false;
        }
        pendingUpdates.delete(key);
        if (!pending.charKeyBytesPreserved()) {
            clustered.setCharKeyBytesPreserved(false);
        }
        return merged != null;
    }

    @Override
    public void close() throws IOException {
        try (Closeable index = () -> closeIndex(pendingUpdates, indexDirectory);
                RecordReader<KeyValue> reader = clusteredReader;
                LocalKvDb.RangeIterator range = pendingRange) {
            clusteredReader = null;
            firstPendingKey = null;
            pendingRange = null;
            pendingValue = null;
        }
    }

    private static void closeIndex(@Nullable LocalKvDb index, File indexDirectory)
            throws IOException {
        try (Closeable cleanup = () -> FileIOUtils.deleteDirectory(indexDirectory)) {
            if (index != null) {
                index.closeWithoutFlushing();
            }
        }
    }
}
