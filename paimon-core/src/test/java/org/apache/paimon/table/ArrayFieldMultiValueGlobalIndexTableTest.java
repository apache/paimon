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

package org.apache.paimon.table;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.data.GenericArray;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.globalindex.IndexedSplit;
import org.apache.paimon.globalindex.ScanResult;
import org.apache.paimon.globalindex.sorted.SortedGlobalIndexScanner;
import org.apache.paimon.globalindex.sorted.SortedGlobalIndexTestUtils;
import org.apache.paimon.io.CompactIncrement;
import org.apache.paimon.io.DataIncrement;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.table.source.TableScan;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests the multivalue global index on Data Evolution tables. */
public class ArrayFieldMultiValueGlobalIndexTableTest extends TableTestBase {

    @Override
    protected Schema schemaDefault() {
        return Schema.newBuilder()
                .column("id", DataTypes.INT())
                .column(
                        "tags",
                        DataTypes.ARRAY(
                                new RowType(
                                        Arrays.asList(
                                                new DataField(10, "key", DataTypes.INT()),
                                                new DataField(11, "value", DataTypes.INT())))))
                .option("bucket", "-1")
                .option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true")
                .option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true")
                .option(CoreOptions.GLOBAL_INDEX_ENABLED.key(), "true")
                .build();
    }

    @Test
    public void testArrayFieldIndexAndIncrementalCoverage() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();
        write(
                table,
                GenericRow.of(1, array(GenericRow.of(1, 2), GenericRow.of(2, 1))),
                GenericRow.of(2, array(GenericRow.of(1, 1))),
                GenericRow.of(3, null),
                GenericRow.of(4, array()),
                GenericRow.of(5, array(null, GenericRow.of(null, 1), GenericRow.of(null, 1))));
        PredicateBuilder builder = new PredicateBuilder(table.rowType());
        Predicate keyOne = builder.arrayFieldContains(1, "key", 1);
        Predicate valueOne = builder.arrayFieldContains(1, "value", 1);
        assertThat(readIdsWithFallback(table, keyOne)).containsExactlyInAnyOrder(1, 2);
        buildIndex(table);
        table = getTableDefault();
        assertThat(readIds(table, keyOne)).containsExactlyInAnyOrder(1, 2);
        assertThat(readIds(table, valueOne)).containsExactlyInAnyOrder(1, 2, 5);
        assertThat(readIds(table, builder.arrayFieldContains(1, "key", 2))).containsExactly(1);
        // Independent existential predicates may match different elements.
        assertThat(readIds(table, PredicateBuilder.and(keyOne, valueOne)))
                .containsExactlyInAnyOrder(1, 2);
        assertThat(readIdsWithFallback(table, builder.isNull(1))).containsExactly(3);
        write(table, GenericRow.of(6, array(GenericRow.of(1, 3))));
        table = getTableDefault();
        assertThat(readIds(table, keyOne)).containsExactlyInAnyOrder(1, 2, 6);
        FileStoreTable fast =
                table.copy(
                        Collections.singletonMap(
                                CoreOptions.GLOBAL_INDEX_SEARCH_MODE.key(), "fast"));
        assertThat(readIds(fast, keyOne)).containsExactlyInAnyOrder(1, 2);
        buildIndex(table);
        assertThat(readIds(getTableDefault(), keyOne)).containsExactlyInAnyOrder(1, 2, 6);
    }

    private void buildIndex(FileStoreTable table) throws Exception {
        SortedGlobalIndexScanner scanner =
                new SortedGlobalIndexScanner(table, "multivalue")
                        .withIndexFields(Collections.singletonList("tags"));
        ScanResult<DataSplit> scanResult =
                scanner.incrementalScan()
                        .orElseThrow(
                                () ->
                                        new IllegalStateException(
                                                "Expected data to build multivalue index."));
        List<CommitMessage> messages = new ArrayList<>();
        for (DataSplit split : scanResult.entries()) {
            messages.addAll(
                    SortedGlobalIndexTestUtils.buildIndex(
                            table, "multivalue", "tags", split, scanResult.scanSnapshotId()));
        }
        scanResult
                .deletedIndexEntries()
                .forEach(
                        entry ->
                                messages.add(
                                        new CommitMessageImpl(
                                                entry.partition(),
                                                entry.bucket(),
                                                null,
                                                DataIncrement.deleteIndexIncrement(
                                                        Collections.singletonList(
                                                                entry.indexFile())),
                                                CompactIncrement.emptyIncrement())));
        try (BatchTableCommit commit = table.newBatchWriteBuilder().newCommit()) {
            commit.commit(messages);
        }
    }

    private List<Integer> readIds(FileStoreTable table, Predicate predicate) throws Exception {
        return readIds(table, predicate, true);
    }

    private List<Integer> readIdsWithFallback(FileStoreTable table, Predicate predicate)
            throws Exception {
        return readIds(table, predicate, false);
    }

    private List<Integer> readIds(
            FileStoreTable table, Predicate predicate, boolean expectIndexedSplits)
            throws Exception {
        ReadBuilder readBuilder = table.newReadBuilder().withFilter(predicate);
        TableScan.Plan plan = readBuilder.newScan().plan();
        if (expectIndexedSplits) {
            assertThat(plan.splits()).allMatch(IndexedSplit.class::isInstance);
        } else {
            assertThat(plan.splits()).noneMatch(IndexedSplit.class::isInstance);
        }

        List<Integer> ids = new ArrayList<>();
        readBuilder
                .newRead()
                .executeFilter()
                .createReader(plan)
                .forEachRemaining(row -> ids.add(row.getInt(0)));
        return ids;
    }

    private GenericArray array(Object... elements) {
        return new GenericArray(elements);
    }
}
