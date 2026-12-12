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
import org.apache.paimon.data.BinaryString;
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
import org.apache.paimon.schema.SchemaChange;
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

/** Synthetic clip metadata with multiple structured collection tags per revision. */
public class ClipMetaMultiValueGlobalIndexTableTest extends TableTestBase {

    @Override
    protected Schema schemaDefault() {
        return Schema.newBuilder()
                .column("clip_id", DataTypes.STRING())
                .column("data_revision", DataTypes.BIGINT())
                .column("data_type", DataTypes.STRING())
                .column(
                        "collection_tag_details",
                        DataTypes.ARRAY(
                                new RowType(
                                        Arrays.asList(
                                                new DataField(10, "id", DataTypes.BIGINT()),
                                                new DataField(11, "key", DataTypes.STRING()),
                                                new DataField(12, "value", DataTypes.STRING()),
                                                new DataField(13, "trigger", DataTypes.STRING()),
                                                new DataField(
                                                        14, "timestamp_ns", DataTypes.BIGINT()),
                                                new DataField(
                                                        15, "description", DataTypes.STRING()),
                                                new DataField(
                                                        16,
                                                        "tagger_version",
                                                        DataTypes.STRING())))))
                .option(
                        "fields.collection_tag_details.index-options",
                        "{\"fields\":\"id,key,value,trigger,timestamp_ns\"}")
                .option("bucket", "-1")
                .option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true")
                .option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true")
                .option(CoreOptions.GLOBAL_INDEX_ENABLED.key(), "true")
                .build();
    }

    @Test
    public void testClipRevisionAndTagLookups() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();
        // Synthetic clip metadata: identical keys across revisions are separate rows.
        write(
                table,
                clip("clip-a", 1L, array(tag(123L, "场景", "厨房"))),
                clip("clip-a", 2L, array(tag(456L, "场景", "客厅"))),
                clip("clip-b", 1L, array(tag(789L, "场景", "客厅"), tag(790L, "地点", "厨房"))),
                clip("clip-c", 1L, array(null, tag(123L, "场景", "厨房"), tag(123L, "场景", "厨房"))),
                clip("clip-d", 1L, null),
                clip("clip-e", 1L, array()),
                clip("clip-f", 1L, array(GenericRow.of(null, null, null, null, null, null, null))));
        PredicateBuilder builder = new PredicateBuilder(table.rowType());
        List<Predicate> predicates =
                Arrays.asList(
                        builder.arrayContains("collection_tag_details.id", 123L),
                        builder.arrayContains("collection_tag_details.key", str("场景")),
                        builder.arrayContains("collection_tag_details.value", str("厨房")),
                        builder.arrayContains("collection_tag_details.trigger", str("采集结束")),
                        builder.arrayContains(
                                "collection_tag_details.timestamp_ns", 1796000000000000000L),
                        builder.arrayContains("collection_tag_details.value", str("不存在")));
        List<List<String>> baseline = new ArrayList<>();
        for (Predicate predicate : predicates) {
            baseline.add(readIdsWithFallback(table, predicate));
        }
        buildIndex(table);
        table = getTableDefault();
        for (int i = 0; i < predicates.size(); i++) {
            assertThat(readIds(table, predicates.get(i)))
                    .containsExactlyInAnyOrderElementsOf(baseline.get(i));
        }
        assertThat(readIds(table, predicates.get(0)))
                .containsExactlyInAnyOrder("clip-a@1", "clip-c@1");
        assertThat(readIds(table, PredicateBuilder.and(predicates.get(0), builder.equal(1, 2L))))
                .isEmpty();
        assertThat(readIds(table, PredicateBuilder.and(predicates.get(1), predicates.get(2))))
                .containsExactlyInAnyOrder("clip-a@1", "clip-b@1", "clip-c@1");
        // clip-b matches two independent existential predicates, not a same-element conjunction.
        write(table, clip("clip-a", 3L, array(tag(123L, "场景", "厨房"))));
        table = getTableDefault();
        assertThat(readIds(table, predicates.get(0)))
                .containsExactlyInAnyOrder("clip-a@1", "clip-a@3", "clip-c@1");
        buildIndex(table);
        assertThat(readIds(getTableDefault(), predicates.get(0)))
                .containsExactlyInAnyOrder("clip-a@1", "clip-a@3", "clip-c@1");
    }

    @Test
    public void testManyClipsWithSparseAndCommonTags() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();
        GenericRow[] rows = new GenericRow[10000];
        for (int i = 0; i < rows.length; i++) {
            rows[i] =
                    clip(
                            "clip-" + (i / 2),
                            i % 2 + 1L,
                            array(
                                    tag(
                                            i,
                                            i == 9999 ? "collection_method.self-collection" : "事件",
                                            "抓取"),
                                    tag(i % 10, "场景", "厨房"),
                                    tag(i % 100, "设备", i == 9999 ? "总部2F" : "机器人")));
        }
        write(table, rows);
        PredicateBuilder builder = new PredicateBuilder(table.rowType());
        List<Predicate> predicates =
                Arrays.asList(
                        builder.arrayContains("collection_tag_details.id", 9999L),
                        builder.arrayContains("collection_tag_details.id", 5L),
                        builder.arrayContains("collection_tag_details.key", str("场景")),
                        PredicateBuilder.and(
                                builder.arrayContains("collection_tag_details.value", str("厨房")),
                                builder.equal(1, 2L)));
        List<List<String>> baseline = new ArrayList<>();
        for (Predicate predicate : predicates) {
            baseline.add(readIdsWithFallback(table, predicate));
        }
        assertThat(baseline.get(0)).containsExactly("clip-4999@2");
        assertThat(baseline.get(2)).hasSize(10000);
        assertThat(baseline.get(3)).hasSize(5000);
        buildIndex(table);
        catalog.alterTable(
                identifier(),
                SchemaChange.removeOption("fields.collection_tag_details.index-options"),
                false);
        table = getTableDefault();
        for (int i = 0; i < predicates.size(); i++) {
            assertThat(readIds(table, predicates.get(i)))
                    .containsExactlyInAnyOrderElementsOf(baseline.get(i));
        }

        // Persisted field IDs still select the exact candidate after resetting build options.
        for (Predicate lookup :
                Arrays.asList(
                        predicates.get(0),
                        builder.arrayContains(
                                "collection_tag_details.key",
                                str("collection_method.self-collection")),
                        builder.arraysOverlap(
                                "collection_tag_details.value",
                                Arrays.asList(str("总部2F"), str("不存在"))),
                        builder.arrayContainsAll(
                                "collection_tag_details.id", Arrays.asList(9999L, 9L)))) {
            TableScan.Plan plan = table.newReadBuilder().withFilter(lookup).newScan().plan();
            assertThat(plan.splits()).hasSize(1);
            assertThat(plan.splits().get(0)).isInstanceOf(IndexedSplit.class);
            assertThat(plan.splits().get(0).rowCount()).isEqualTo(1L);
            assertThat(readIds(table, lookup)).containsExactly("clip-4999@2");
        }
        assertThat(
                        readIds(
                                table,
                                builder.arrayContains(
                                        "collection_tag_details.key", str("self-collection"))))
                .isEmpty();
    }

    private static BinaryString str(String value) {
        return BinaryString.fromString(value);
    }

    private static GenericRow clip(String id, long revision, GenericArray tags) {
        return GenericRow.of(str(id), revision, str("teleop"), tags);
    }

    private static GenericRow tag(long id, String key, String value) {
        return GenericRow.of(
                id,
                str(key),
                str(value),
                str("采集结束"),
                1796000000000000000L,
                str("端侧标签"),
                str("v1"));
    }

    private void buildIndex(FileStoreTable table) throws Exception {
        SortedGlobalIndexScanner scanner =
                new SortedGlobalIndexScanner(table, "multivalue")
                        .withIndexFields(Collections.singletonList("collection_tag_details"));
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
                            table,
                            "multivalue",
                            "collection_tag_details",
                            split,
                            scanResult.scanSnapshotId()));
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

    private List<String> readIds(FileStoreTable table, Predicate predicate) throws Exception {
        return readIds(table, predicate, true);
    }

    private List<String> readIdsWithFallback(FileStoreTable table, Predicate predicate)
            throws Exception {
        return readIds(table, predicate, false);
    }

    private List<String> readIds(
            FileStoreTable table, Predicate predicate, boolean expectIndexedSplits)
            throws Exception {
        ReadBuilder readBuilder = table.newReadBuilder().withFilter(predicate);
        TableScan.Plan plan = readBuilder.newScan().plan();
        if (expectIndexedSplits) {
            assertThat(plan.splits()).allMatch(IndexedSplit.class::isInstance);
        } else {
            assertThat(plan.splits()).noneMatch(IndexedSplit.class::isInstance);
        }

        List<String> ids = new ArrayList<>();
        readBuilder
                .newRead()
                .executeFilter()
                .createReader(plan)
                .forEachRemaining(
                        row -> ids.add(row.getString(0).toString() + "@" + row.getLong(1)));
        return ids;
    }

    private GenericArray array(Object... elements) {
        return new GenericArray(elements);
    }
}
