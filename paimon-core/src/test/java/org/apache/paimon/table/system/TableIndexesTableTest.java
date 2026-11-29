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

package org.apache.paimon.table.system;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.GenericArray;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.index.GlobalIndexMeta;
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.io.CompactIncrement;
import org.apache.paimon.io.DataIncrement;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.TableTestBase;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.table.sink.TableCommitImpl;
import org.apache.paimon.types.DataTypes;

import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

import static java.util.Collections.singletonList;
import static org.assertj.core.api.Assertions.assertThat;

/** Tests for {@link TableIndexesTable}. */
class TableIndexesTableTest extends TableTestBase {

    @Test
    void legacyCentroidBitmapDoesNotExposeCentroidIdAsFieldName() throws Exception {
        catalog.createTable(
                identifier(),
                Schema.newBuilder()
                        .column("embedding", DataTypes.ARRAY(DataTypes.FLOAT()))
                        .column("status", DataTypes.INT())
                        .option(CoreOptions.BUCKET.key(), "-1")
                        .option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true")
                        .option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true")
                        .build(),
                false);
        FileStoreTable table = (FileStoreTable) catalog.getTable(identifier());
        write(
                table,
                GenericRow.of(new GenericArray(new float[] {1, 0}), 0),
                GenericRow.of(new GenericArray(new float[] {0, 1}), 1));

        int statusFieldId = table.rowType().getField("status").id();
        int centroidId = statusFieldId;
        // The legacy descriptor stores a centroid ID and has no offsets for a single field.
        byte[] descriptor =
                ByteBuffer.allocate(14)
                        .put("PAIMCENT".getBytes(StandardCharsets.US_ASCII))
                        .put((byte) 1)
                        .put((byte) 'B')
                        .putInt(centroidId)
                        .array();
        GlobalIndexMeta meta =
                new GlobalIndexMeta(
                        0,
                        1,
                        table.rowType().getField("embedding").id(),
                        new int[] {statusFieldId},
                        descriptor);
        IndexFileMeta bitmap =
                new IndexFileMeta(
                        "ivf-flat",
                        "centroid-bitmap-global-index-legacy.index",
                        128,
                        1,
                        meta,
                        null);
        try (TableCommitImpl commit = table.newCommit(commitUser)) {
            commit.commit(
                    singletonList(
                            new CommitMessageImpl(
                                    BinaryRow.EMPTY_ROW,
                                    0,
                                    null,
                                    DataIncrement.indexIncrement(singletonList(bitmap)),
                                    CompactIncrement.emptyIncrement())));
        }

        Table indexes = catalog.getTable(identifier(DEFAULT_TABLE_NAME + "$table_indexes"));
        int roleIndex = indexes.rowType().getFieldIndex("index_file_role");
        int bitmapFieldIndex = indexes.rowType().getFieldIndex("bitmap_field_name");
        assertThat(read(indexes))
                .singleElement()
                .satisfies(
                        row -> {
                            assertThat(row.getString(roleIndex).toString()).isEqualTo("bitmap");
                            assertThat(row.isNullAt(bitmapFieldIndex))
                                    .as(
                                            "The legacy centroid ID must not resolve to the status field")
                                    .isTrue();
                        });
    }
}
