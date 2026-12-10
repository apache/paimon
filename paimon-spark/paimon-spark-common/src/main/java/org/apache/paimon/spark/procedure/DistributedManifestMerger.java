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

import org.apache.paimon.manifest.FileKind;
import org.apache.paimon.manifest.ManifestAvroWriter;
import org.apache.paimon.manifest.ManifestEntry;
import org.apache.paimon.manifest.ManifestEntrySerializer;
import org.apache.paimon.manifest.ManifestFile;
import org.apache.paimon.manifest.ManifestFileMeta;
import org.apache.paimon.manifest.ManifestFileMetaSerializer;
import org.apache.paimon.manifest.ProjectedManifestEntry;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.utils.SerializationUtils;

import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;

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
        try {
            ManifestFileMetaSerializer metaSerializer = new ManifestFileMetaSerializer();
            List<byte[]> descriptions = new ArrayList<>();
            for (ManifestFileMeta meta : inputs) {
                descriptions.add(metaSerializer.serializeToBytes(meta));
            }
            if (descriptions.isEmpty()) {
                return new ArrayList<>();
            }
            JavaRDD<Row> rows =
                    JavaSparkContext.fromSparkContext(spark.sparkContext())
                            .parallelize(descriptions, Math.min(parallelism, descriptions.size()))
                            .flatMap(
                                    bytes -> {
                                        ManifestFileMeta meta =
                                                new ManifestFileMetaSerializer()
                                                        .deserializeFromBytes(bytes);
                                        ManifestFile file =
                                                table.store().manifestFileFactory().create();
                                        org.apache.paimon.utils.CloseableIterator<
                                                        ProjectedManifestEntry>
                                                entries =
                                                        file.scan(
                                                                meta.fileName(),
                                                                ProjectedManifestEntry
                                                                        .fullProjection());
                                        org.apache.spark.TaskContext.get()
                                                .addTaskCompletionListener(
                                                        (org.apache.spark.util
                                                                        .TaskCompletionListener)
                                                                context -> {
                                                                    try {
                                                                        entries.close();
                                                                    } catch (Exception e) {
                                                                        throw new RuntimeException(
                                                                                e);
                                                                    }
                                                                });
                                        ManifestEntrySerializer serializer =
                                                new ManifestEntrySerializer();
                                        return new Iterator<Row>() {
                                            public boolean hasNext() {
                                                boolean hasNext = entries.hasNext();
                                                if (!hasNext) {
                                                    try {
                                                        entries.close();
                                                    } catch (Exception e) {
                                                        throw new RuntimeException(e);
                                                    }
                                                }
                                                return hasNext;
                                            }

                                            public Row next() {
                                                ManifestEntry entry = entries.next();
                                                try {
                                                    return RowFactory.create(
                                                            identifierBytes(entry),
                                                            entry.kind() == FileKind.DELETE ? 0 : 1,
                                                            serializer.serializeToBytes(entry),
                                                            SerializationUtils.serializeBinaryRow(
                                                                    entry.partition()),
                                                            entry.bucket());
                                                } catch (IOException e) {
                                                    throw new RuntimeException(e);
                                                }
                                            }
                                        };
                                    });
            StructType schema =
                    new StructType()
                            .add("identifier", DataTypes.BinaryType, false)
                            .add("kind", DataTypes.IntegerType, false)
                            .add("entry", DataTypes.BinaryType, false)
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
                                        ManifestEntrySerializer serializer =
                                                new ManifestEntrySerializer();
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
                                                            serializer.deserializeFromBytes(
                                                                    (byte[]) record.get(2)));
                                                }
                                            }
                                            writer.close();
                                            List<byte[]> result = new ArrayList<>();
                                            ManifestFileMetaSerializer serializerMeta =
                                                    new ManifestFileMetaSerializer();
                                            for (ManifestFileMeta meta : writer.result()) {
                                                result.add(serializerMeta.serializeToBytes(meta));
                                            }
                                            return result.iterator();
                                        } catch (Exception e) {
                                            writer.abort();
                                            throw e;
                                        }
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

    // Length framing avoids collisions between names, nulls, extra files and embedded indexes.
    static byte[] identifierBytes(ManifestEntry entry) throws IOException {
        ByteArrayOutputStream buffer = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(buffer);
        writeBytes(out, SerializationUtils.serializeBinaryRow(entry.partition()));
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
