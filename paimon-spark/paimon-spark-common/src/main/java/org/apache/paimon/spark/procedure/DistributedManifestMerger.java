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
import org.apache.paimon.utils.SerializationUtils;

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

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;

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
            List<byte[]> descriptions = new ArrayList<>();
            for (ManifestFileMeta meta : inputs) {
                descriptions.add(metaSerializer.serializeToBytes(meta));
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
                            .add("identifier", DataTypes.BinaryType, false)
                            .add("kind", DataTypes.IntegerType, false)
                            .add("entry", DataTypes.BinaryType, true)
                            .add("partition", DataTypes.BinaryType, false)
                            .add("bucket", DataTypes.IntegerType, false);
            // Keep a table partition together. Without partition columns, distribute buckets
            // across tasks instead of sending every entry to the same shuffle partition.
            String shuffleKey = table.partitionKeys().isEmpty() ? "bucket" : "partition";
            Dataset<Row> sorted =
                    spark.createDataFrame(rows, schema)
                            .repartition(
                                    parallelism, org.apache.spark.sql.functions.col(shuffleKey))
                            .sortWithinPartitions("partition", "identifier", "kind");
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
        byte[] previous = null;
        boolean deleted = false;
        try {
            while (records.hasNext()) {
                Row record = records.next();
                byte[] key = (byte[]) record.get(0);
                if (!Arrays.equals(previous, key)) {
                    previous = key;
                    deleted = false;
                }
                if (record.getInt(1) == 0) {
                    deleted = true;
                } else if (!deleted) {
                    writer.write(
                            entry.replace(serializer.deserializeFromBytes((byte[]) record.get(2))));
                }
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

    static Row toShuffleRow(ProjectedManifestEntry entry, InternalRowSerializer serializer)
            throws IOException {
        byte[] partition = SerializationUtils.serializeBinaryRow(entry.partition());
        boolean deleted = entry.kind() == FileKind.DELETE;
        return RowFactory.create(
                identifierBytes(entry, partition),
                deleted ? 0 : 1,
                deleted ? null : serializer.serializeToBytes(entry.fullRow()),
                partition,
                entry.bucket());
    }

    /** One task listener owns only the current reader, never all previously consumed readers. */
    static class ManifestReadIterator implements Iterator<Row>, AutoCloseable {
        private final Iterator<byte[]> descriptions;
        private final ManifestFile file;
        private final ManifestFileMetaSerializer metaSerializer = new ManifestFileMetaSerializer();
        private final InternalRowSerializer rowSerializer =
                InternalSerializers.create(ManifestEntry.MANIFEST_ROW_TYPE);
        private CloseableIterator<ProjectedManifestEntry> entries;
        private boolean closed;

        ManifestReadIterator(Iterator<byte[]> descriptions, ManifestFile file) {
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
                    ManifestFileMeta meta =
                            metaSerializer.deserializeFromBytes(descriptions.next());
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
                return toShuffleRow(entries.next(), rowSerializer);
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

    // Length framing avoids collisions between names, nulls, extra files and embedded indexes.
    static byte[] identifierBytes(ManifestEntry entry) throws IOException {
        return identifierBytes(entry, SerializationUtils.serializeBinaryRow(entry.partition()));
    }

    private static byte[] identifierBytes(ManifestEntry entry, byte[] partition)
            throws IOException {
        ByteArrayOutputStream buffer = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(buffer);
        writeBytes(out, partition);
        out.writeInt(entry.bucket());
        out.writeInt(entry.level());
        writeBytes(out, entry.fileName().getBytes(StandardCharsets.UTF_8));
        if (entry.extraFiles() == null) {
            out.writeInt(-1);
        } else {
            out.writeInt(entry.extraFiles().size());
            for (String extra : entry.extraFiles()) {
                writeBytes(out, extra.getBytes(StandardCharsets.UTF_8));
            }
        }
        writeBytes(out, entry.file().embeddedIndex());
        writeBytes(
                out,
                entry.externalPath() == null
                        ? null
                        : entry.externalPath().getBytes(StandardCharsets.UTF_8));
        return buffer.toByteArray();
    }

    private static void writeBytes(DataOutputStream out, byte[] bytes) throws IOException {
        out.writeInt(bytes == null ? -1 : bytes.length);
        if (bytes != null) {
            out.write(bytes);
        }
    }
}
