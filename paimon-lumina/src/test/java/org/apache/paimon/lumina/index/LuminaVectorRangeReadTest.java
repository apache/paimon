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

package org.apache.paimon.lumina.index;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.GenericArray;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.index.GlobalIndexMeta;
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.io.CompactIncrement;
import org.apache.paimon.io.DataIncrement;
import org.apache.paimon.schema.FileSystemSchemaManager;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.table.source.VectorRangeRead;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.utils.InstantiationUtil;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.apache.paimon.predicate.VectorDistanceRange.atMost;
import static org.assertj.core.api.Assertions.assertThat;

/** Tests the exact vector fallback for Lumina range queries. */
class LuminaVectorRangeReadTest {

    @TempDir java.nio.file.Path tempDir;

    @Test
    void testRangeFallbackUsesPersistedMetric() throws Exception {
        Path tablePath = new Path(tempDir.toString());
        FileIO fileIO = new LocalFileIO();
        TableSchema schema =
                new FileSystemSchemaManager(fileIO, tablePath)
                        .createTable(
                                Schema.newBuilder()
                                        .column("id", DataTypes.INT())
                                        .column("vec", DataTypes.ARRAY(DataTypes.FLOAT()))
                                        .option(CoreOptions.BUCKET.key(), "-1")
                                        .option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true")
                                        .option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true")
                                        .option("lumina.distance.metric", "inner_product")
                                        .build());
        FileStoreTable table = FileStoreTableFactory.create(fileIO, tablePath, schema);
        BatchWriteBuilder writeBuilder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = writeBuilder.newWrite();
                BatchTableCommit commit = writeBuilder.newCommit()) {
            write.write(GenericRow.of(1, new GenericArray(new float[] {2, 0})));
            write.write(GenericRow.of(2, new GenericArray(new float[] {2, 0})));
            commit.commit(write.prepareCommit());
        }

        // Range reads fall back before opening the Lumina file. Only its manifest is needed here.
        Map<String, String> metadata = new HashMap<>();
        metadata.put("index.dimension", "2");
        metadata.put("distance.metric", "l2");
        GlobalIndexMeta meta =
                new GlobalIndexMeta(
                        0,
                        0,
                        table.rowType().getField("vec").id(),
                        null,
                        new LuminaIndexMeta(metadata).serialize());
        IndexFileMeta file =
                new IndexFileMeta(
                        LuminaVectorGlobalIndexerFactory.IDENTIFIER,
                        "lumina.index",
                        0,
                        1,
                        meta,
                        null);
        try (BatchTableCommit commit = table.newBatchWriteBuilder().newCommit()) {
            commit.commit(
                    Collections.singletonList(
                            new CommitMessageImpl(
                                    BinaryRow.EMPTY_ROW,
                                    0,
                                    null,
                                    DataIncrement.indexIncrement(Collections.singletonList(file)),
                                    CompactIncrement.emptyIncrement())));
        }

        VectorRangeRead read =
                table.newVectorSearchBuilder()
                        .withVectorColumn("vec")
                        .newBatchVectorRangeRead(atMost(0.25));
        List<VectorRangeRead.Task> tasks = read.plan();
        assertThat(tasks).hasSize(2);
        byte[] rawTask = InstantiationUtil.serializeObject(tasks.get(1));
        assertThat(new String(rawTask, StandardCharsets.ISO_8859_1).contains(file.fileName()))
                .as("raw task contains the index file descriptor")
                .isFalse();
        List<Long> hits = new ArrayList<>();
        for (VectorRangeRead.Task task : tasks) {
            VectorRangeRead worker = InstantiationUtil.clone(read);
            worker.searchBatch(
                    InstantiationUtil.clone(task),
                    new float[][] {{1, 0}, {2, 0}},
                    (query, ids, scores) -> {
                        assertThat(query).isEqualTo(1);
                        assertThat(scores).containsExactly(1.0F);
                        for (long id : ids) {
                            hits.add(id);
                        }
                    });
        }
        assertThat(hits).containsExactlyInAnyOrder(0L, 1L);
    }
}
