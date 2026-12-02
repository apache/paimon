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
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.disk.IOManager;
import org.apache.paimon.mergetree.compact.DeduplicateMergeFunction;
import org.apache.paimon.options.MemorySize;
import org.apache.paimon.options.Options;
import org.apache.paimon.reader.EmptyRecordReader;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowKind;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.IteratorRecordReader;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import static java.util.Collections.singletonList;
import static java.util.Collections.singletonMap;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;

/** Tests for the clustering merge reader. */
class ClusteringMergeReaderTest {

    @TempDir Path tempDir;

    @Test
    void testSpilledIndexMergesEquivalentNaNs() throws Exception {
        RowType keyType = RowType.builder().field("id", DataTypes.DOUBLE()).build();
        RowType valueType = RowType.of(DataTypes.INT());
        CoreOptions options =
                new CoreOptions(singletonMap(CoreOptions.SORT_SPILL_BUFFER_SIZE.key(), "1 b"));
        KeyValue pending =
                new KeyValue()
                        .replace(GenericRow.of(Double.NaN), 2L, RowKind.INSERT, GenericRow.of(2))
                        .setLevel(0);
        KeyValue compacted =
                new KeyValue()
                        .replace(
                                GenericRow.of(Double.longBitsToDouble(0x7ff8000000000001L)),
                                1L,
                                RowKind.INSERT,
                                GenericRow.of(1))
                        .setLevel(1);

        try (IOManager ioManager = IOManager.create(tempDir.toString());
                RecordReader<KeyValue> reader =
                        ClusteringMergeReader.create(
                                options,
                                keyType,
                                valueType,
                                ioManager,
                                DeduplicateMergeFunction.factory().create(valueType),
                                () -> new IteratorRecordReader<>(singletonList(pending).iterator()),
                                () ->
                                        new IteratorRecordReader<>(
                                                singletonList(compacted).iterator()))) {
            List<Integer> values = new ArrayList<>();
            reader.forEachRemaining(record -> values.add(record.value().getInt(0)));
            assertThat(values).containsExactly(2);
        }
    }

    @Test
    void testPendingBatchCanBeHandedOffAfterSkippingRows() throws Exception {
        RowType keyType = RowType.builder().field("id", DataTypes.INT()).build();
        RowType valueType = RowType.of(DataTypes.INT());
        CoreOptions options =
                new CoreOptions(
                        new Options()
                                .set(CoreOptions.READ_BATCH_SIZE, 2)
                                .set(CoreOptions.SORT_SPILL_BUFFER_SIZE, MemorySize.ofBytes(256)));
        List<KeyValue> updates =
                Arrays.asList(
                        new KeyValue().replace(GenericRow.of(1), RowKind.INSERT, GenericRow.of(1)),
                        new KeyValue().replace(GenericRow.of(2), RowKind.INSERT, GenericRow.of(2)),
                        new KeyValue().replace(GenericRow.of(3), RowKind.INSERT, GenericRow.of(3)));

        ExecutorService consumer = Executors.newSingleThreadExecutor();
        try (IOManager ioManager = IOManager.create(tempDir.toString());
                RecordReader<KeyValue> reader =
                        ClusteringMergeReader.create(
                                options,
                                keyType,
                                valueType,
                                ioManager,
                                DeduplicateMergeFunction.factory().create(valueType),
                                () -> new IteratorRecordReader<>(updates.iterator()),
                                EmptyRecordReader::new)) {
            RecordReader.RecordIterator<KeyValue> firstBatch = reader.readBatch();
            assertThat(firstBatch.next().value().getInt(0)).isEqualTo(1);
            List<Integer> remaining =
                    consumer.submit(
                                    () -> {
                                        List<Integer> values = new ArrayList<>();
                                        try {
                                            KeyValue record;
                                            while ((record = firstBatch.next()) != null) {
                                                values.add(record.value().getInt(0));
                                            }
                                        } finally {
                                            firstBatch.releaseBatch();
                                        }
                                        assertThat(values).containsExactly(2);
                                        reader.forEachRemaining(
                                                record -> values.add(record.value().getInt(0)));
                                        return values;
                                    })
                            .get(30, SECONDS);
            assertThat(remaining).containsExactly(2, 3);
        } finally {
            consumer.shutdownNow();
        }
    }
}
