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

package org.apache.paimon.spark.procedure;

import org.apache.paimon.data.serializer.InternalRowSerializer;
import org.apache.paimon.data.serializer.InternalSerializers;
import org.apache.paimon.manifest.FileEntry.ReusableIdentifier;
import org.apache.paimon.manifest.FileKind;
import org.apache.paimon.manifest.ManifestAvroWriter;
import org.apache.paimon.manifest.ManifestEntry;
import org.apache.paimon.manifest.ManifestFile;
import org.apache.paimon.manifest.ManifestFileMeta;
import org.apache.paimon.manifest.ManifestFileMetaSerializer;
import org.apache.paimon.manifest.ProjectedManifestEntry;
import org.apache.paimon.table.BucketMode;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.utils.CloseableIterator;
import org.apache.paimon.utils.Pair;

import org.apache.spark.TaskContext;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.util.TaskCompletionListener;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Set;

import static org.apache.paimon.utils.Preconditions.checkArgument;

/** Spillable Spark shuffle for full manifest compaction. Only descriptions return to the driver. */
public final class DistributedManifestMerger {
    private DistributedManifestMerger() {}

    public static List<ManifestFileMeta> merge(
            SparkSession spark,
            FileStoreTable table,
            List<ManifestFileMeta> inputs,
            int parallelism) {
        if (parallelism <= 0) {
            throw new IllegalArgumentException("Manifest merge parallelism must be positive");
        }
        validateTable(table);
        // Preserve the original manifests when there is nothing to consolidate or delete.
        long targetSize = table.coreOptions().manifestTargetSize().getBytes();
        if (inputs.stream()
                .allMatch(
                        meta ->
                                meta.numDeletedFiles() == 0
                                        && (inputs.size() <= 1 || meta.fileSize() >= targetSize))) {
            return inputs;
        }
        try {
            ManifestFileMetaSerializer metaSerializer = new ManifestFileMetaSerializer();
            List<Pair<Integer, byte[]>> descriptions = new ArrayList<>(inputs.size());
            for (ManifestFileMeta meta : inputs) {
                descriptions.add(
                        Pair.of(descriptions.size(), metaSerializer.serializeToBytes(meta)));
            }
            JavaRDD<Row> rows =
                    JavaSparkContext.fromSparkContext(spark.sparkContext())
                            .parallelize(descriptions, Math.min(parallelism, descriptions.size()))
                            .mapPartitions(
                                    descriptionsIterator -> {
                                        ManifestReadIterator iterator =
                                                new ManifestReadIterator(
                                                        descriptionsIterator,
                                                        table.store()
                                                                .manifestFileFactory()
                                                                .create());
                                        TaskContext.get()
                                                .addTaskCompletionListener(
                                                        (TaskCompletionListener)
                                                                context -> iterator.close());
                                        return iterator;
                                    });
            StructType schema =
                    new StructType()
                            .add("deleteIdentifier", DataTypes.BinaryType, true)
                            .add("kind", DataTypes.IntegerType, false)
                            .add("entry", DataTypes.BinaryType, true)
                            .add("partition", DataTypes.BinaryType, false)
                            .add("bucket", DataTypes.IntegerType, false)
                            .add("manifestIndex", DataTypes.IntegerType, false)
                            .add("entryIndex", DataTypes.LongType, false);
            // Keep a table partition together. Without partition columns, distribute buckets
            // across tasks instead of sending every entry to the same shuffle partition.
            String shuffleKey = table.partitionKeys().isEmpty() ? "bucket" : "partition";
            // Collect deletes first, then keep ADDs in scan order for tied primary-key versions.
            Dataset<Row> sorted =
                    spark.createDataFrame(rows, schema)
                            .repartition(
                                    parallelism, org.apache.spark.sql.functions.col(shuffleKey))
                            .sortWithinPartitions(
                                    "partition", "bucket", "kind", "manifestIndex", "entryIndex");
            List<byte[]> outputs =
                    sorted.javaRDD()
                            .mapPartitions(
                                    records -> {
                                        ManifestFile file =
                                                table.store().manifestFileFactory().create();
                                        ManifestAvroWriter writer = file.createAvroWriter();
                                        return mergeEntries(records, writer).iterator();
                                    })
                            .collect();
            List<ManifestFileMeta> result = new ArrayList<>();
            for (byte[] output : outputs) {
                result.add(metaSerializer.deserializeFromBytes(output));
            }
            return result;
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }

    static void validateBucketMode(FileStoreTable table) {
        checkArgument(
                table.bucketMode() != BucketMode.POSTPONE_MODE,
                "Distributed manifest compaction does not support postpone-bucket tables");
    }

    static void validateTable(FileStoreTable table) {
        validateBucketMode(table);
        checkArgument(
                !table.coreOptions().manifestSortEnabled(),
                "Distributed manifest compaction does not support manifest sort");
    }

    static List<byte[]> mergeEntries(Iterator<Row> records, ManifestAvroWriter writer)
            throws IOException {
        InternalRowSerializer serializer =
                InternalSerializers.create(ManifestEntry.MANIFEST_ROW_TYPE);
        ProjectedManifestEntry entry = ProjectedManifestEntry.fullProjection().createEntry();
        ReusableIdentifier identifier = new ReusableIdentifier();
        byte[] partition = null;
        int bucket = 0;
        Set<ByteBuffer> deletes = new HashSet<>();
        try {
            while (records.hasNext()) {
                Row record = records.next();
                byte[] currentPartition = (byte[]) record.get(3);
                int currentBucket = record.getInt(4);
                if (currentBucket != bucket || !Arrays.equals(partition, currentPartition)) {
                    partition = currentPartition;
                    bucket = currentBucket;
                    // Release the backing array as well when leaving a delete-heavy bucket.
                    if (!deletes.isEmpty()) {
                        deletes = new HashSet<>();
                    }
                }
                if (record.getInt(1) == 0) {
                    deletes.add(ByteBuffer.wrap((byte[]) record.get(0)));
                    continue;
                }
                entry.replace(serializer.deserializeFromBytes((byte[]) record.get(2)));
                if (!deletes.isEmpty()) {
                    identifier.replaceWithPartition(entry);
                    if (deletes.contains(
                            ByteBuffer.wrap(identifier.bytes(), 0, identifier.length()))) {
                        continue;
                    }
                }
                writer.write(entry);
            }
            writer.close();
            List<byte[]> result = new ArrayList<>();
            ManifestFileMetaSerializer serializerMeta = new ManifestFileMetaSerializer();
            for (ManifestFileMeta meta : writer.result()) {
                result.add(serializerMeta.serializeToBytes(meta));
            }
            return result;
        } catch (Throwable failure) {
            writer.abort(failure);
            throw failure;
        }
    }

    static Row toShuffleRow(
            ProjectedManifestEntry entry,
            InternalRowSerializer serializer,
            ReusableIdentifier identifier,
            int manifestIndex,
            long entryIndex)
            throws IOException {
        boolean deleted = entry.kind() == FileKind.DELETE;
        byte[] deleteIdentifier = null;
        if (deleted) {
            identifier.replaceWithPartition(entry);
            deleteIdentifier = Arrays.copyOf(identifier.bytes(), identifier.length());
        }
        return RowFactory.create(
                deleteIdentifier,
                deleted ? 0 : 1,
                deleted ? null : serializer.serializeToBytes(entry.fullRow()),
                entry.partitionBytes(),
                entry.bucket(),
                manifestIndex,
                entryIndex);
    }

    /** One task listener owns only the current reader, never all previously consumed readers. */
    static class ManifestReadIterator implements Iterator<Row>, AutoCloseable {
        private final Iterator<Pair<Integer, byte[]>> descriptions;
        private final ManifestFile file;
        private final ManifestFileMetaSerializer metaSerializer = new ManifestFileMetaSerializer();
        private final InternalRowSerializer rowSerializer =
                InternalSerializers.create(ManifestEntry.MANIFEST_ROW_TYPE);
        private CloseableIterator<ProjectedManifestEntry> entries;
        private final ReusableIdentifier identifier = new ReusableIdentifier();
        private int manifestIndex;
        private long entryIndex;
        private boolean closed;

        ManifestReadIterator(Iterator<Pair<Integer, byte[]>> descriptions, ManifestFile file) {
            this.descriptions = descriptions;
            this.file = file;
        }

        @Override
        public boolean hasNext() {
            if (closed) {
                return false;
            }
            while (entries == null || !entries.hasNext()) {
                closeCurrent();
                if (!descriptions.hasNext()) {
                    return false;
                }
                try {
                    Pair<Integer, byte[]> description = descriptions.next();
                    manifestIndex = description.getLeft();
                    entryIndex = 0;
                    ManifestFileMeta meta =
                            metaSerializer.deserializeFromBytes(description.getRight());
                    entries = file.scan(meta.fileName(), ProjectedManifestEntry.fullProjection());
                } catch (IOException e) {
                    throw new RuntimeException(e);
                }
            }
            return true;
        }

        @Override
        public Row next() {
            if (!hasNext()) {
                throw new NoSuchElementException();
            }
            try {
                return toShuffleRow(
                        entries.next(), rowSerializer, identifier, manifestIndex, entryIndex++);
            } catch (IOException e) {
                throw new RuntimeException(e);
            }
        }

        private void closeCurrent() {
            CloseableIterator<ProjectedManifestEntry> current = entries;
            entries = null;
            if (current != null) {
                try {
                    current.close();
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
            }
        }

        @Override
        public void close() {
            closed = true;
            closeCurrent();
        }
    }
}
