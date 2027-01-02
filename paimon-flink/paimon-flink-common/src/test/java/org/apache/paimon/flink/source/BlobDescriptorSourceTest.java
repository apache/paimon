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

package org.apache.paimon.flink.source;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.data.BlobData;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.flink.FlinkConnectorOptions.SplitAssignMode;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.DataEvolutionTestBase;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.types.DataTypes;

import org.apache.flink.api.connector.source.SplitEnumerator;
import org.apache.flink.connector.testutils.source.reader.TestingSplitEnumeratorContext;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests descriptor split assignment in bounded sources. */
class BlobDescriptorSourceTest extends DataEvolutionTestBase {
    @Test
    void testReaderParallelism() throws Exception {
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("image", DataTypes.BLOB())
                        .option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true")
                        .option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true")
                        .option(CoreOptions.BLOB_TARGET_FILE_SIZE.key(), "1 b")
                        .option(CoreOptions.DELETION_VECTORS_ENABLED.key(), "true")
                        .option(CoreOptions.BLOB_AS_DESCRIPTOR.key(), "true")
                        .build();
        catalog.createTable(identifier(), schema, false);
        FileStoreTable table = getTableDefault();
        BatchWriteBuilder writer = table.newBatchWriteBuilder();
        try (BatchTableWrite write = writer.newWrite();
                BatchTableCommit commit = writer.newCommit()) {
            for (int i = 0; i < 256; i++) {
                write.write(GenericRow.of(i, new BlobData(new byte[] {(byte) i})));
            }
            commit.commit(write.prepareCommit());
        }

        StaticFileStoreSource source =
                new StaticFileStoreSource(
                        table.newReadBuilder(), null, 1, SplitAssignMode.FAIR, true);
        TestingSplitEnumeratorContext<FileStoreSourceSplit> context =
                new TestingSplitEnumeratorContext<>(2);
        try (SplitEnumerator<FileStoreSourceSplit, PendingSplitsCheckpoint> enumerator =
                source.restoreEnumerator(context, null)) {
            for (int i = 0; i < 2; i++) {
                context.registerReader(i, "localhost");
                enumerator.handleSplitRequest(i, "localhost");
                assertThat(context.getSplitAssignments().get(i).getAssignedSplits()).hasSize(1);
            }
        }
    }
}
