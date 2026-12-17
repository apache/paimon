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

package org.apache.paimon.table.source;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericArray;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.serializer.InternalRowSerializer;
import org.apache.paimon.globalindex.DataEvolutionGlobalIndexScanner;
import org.apache.paimon.globalindex.GlobalIndexBuilderUtils;
import org.apache.paimon.globalindex.GlobalIndexCache;
import org.apache.paimon.globalindex.GlobalIndexResult;
import org.apache.paimon.globalindex.GlobalIndexSingleColumnWriter;
import org.apache.paimon.globalindex.ResultEntry;
import org.apache.paimon.globalindex.ScoredGlobalIndexResult;
import org.apache.paimon.globalindex.bitmap.BitmapGlobalIndexerFactory;
import org.apache.paimon.globalindex.btree.BTreeGlobalIndexerFactory;
import org.apache.paimon.globalindex.fmindex.FMGlobalIndexOptions;
import org.apache.paimon.globalindex.fmindex.FMGlobalIndexerFactory;
import org.apache.paimon.globalindex.testfulltext.TestFullTextGlobalIndexReader;
import org.apache.paimon.globalindex.testfulltext.TestFullTextGlobalIndexerFactory;
import org.apache.paimon.index.DataEvolutionIndexSourceMeta;
import org.apache.paimon.index.GlobalIndexMeta;
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.index.pk.PrimaryKeyIndexSourceFile;
import org.apache.paimon.index.pk.PrimaryKeyIndexSourceMeta;
import org.apache.paimon.io.CompactIncrement;
import org.apache.paimon.io.DataIncrement;
import org.apache.paimon.options.ExpireConfig;
import org.apache.paimon.options.Options;
import org.apache.paimon.partition.PartitionPredicate;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.table.TableTestBase;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.Range;
import org.apache.paimon.utils.RoaringNavigableMap64;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import javax.annotation.Nullable;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.apache.paimon.globalindex.sorted.SortedGlobalIndexTestUtils.buildArrayIndex;
import static org.apache.paimon.table.source.DeletionVectorTestUtils.commitDeletionVectors;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link FullTextSearchBuilder} using test-only brute-force full-text index. */
public class FullTextSearchBuilderTest extends TableTestBase {

    private static final String TEXT_FIELD_NAME = "content";

    @Override
    protected Schema schemaDefault() {
        return Schema.newBuilder()
                .column("id", DataTypes.INT())
                .column(TEXT_FIELD_NAME, DataTypes.STRING())
                .option(CoreOptions.BUCKET.key(), "-1")
                .option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true")
                .option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true")
                .build();
    }

    @Test
    public void testFullTextSearchEndToEnd() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();

        String[] documents = {
            "Apache Paimon is a lake format",
            "Paimon supports full-text search",
            "Vector search is also supported",
            "Paimon provides streaming and batch processing",
            "Full-text indexing enables fast text queries",
            "The lake format supports ACID transactions"
        };

        writeDocuments(table, documents);
        buildAndCommitIndex(table, documents);

        // Query "Paimon" - should match rows 0, 1, 3
        GlobalIndexResult result =
                table.newFullTextSearchBuilder()
                        .withQuery(TEXT_FIELD_NAME, matchQuery("Paimon"))
                        .withLimit(3)
                        .executeLocal();

        assertThat(result).isInstanceOf(ScoredGlobalIndexResult.class);
        assertThat(result.results().isEmpty()).isFalse();

        // Read using the search result
        ReadBuilder readBuilder = table.newReadBuilder();
        List<Integer> ids = new ArrayList<>();
        TableScan.Plan plan = readBuilder.newScan().withGlobalIndexResult(result).plan();
        try (RecordReader<InternalRow> reader = readBuilder.newRead().createReader(plan)) {
            reader.forEachRemaining(row -> ids.add(row.getInt(0)));
        }

        assertThat(ids).isNotEmpty();
        assertThat(ids.size()).isLessThanOrEqualTo(3);
        // Rows 0, 1, 3 contain "Paimon"
        assertThat(ids).containsAnyOf(0, 1, 3);
    }

    @Test
    public void testDeclaredFullTextIndexOnOrdinaryAppendTable() throws Exception {
        Identifier identifier = identifier("declared_full_text_append");
        catalog.createTable(
                identifier,
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column(TEXT_FIELD_NAME, DataTypes.STRING())
                        .option(CoreOptions.BUCKET.key(), "-1")
                        .option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true")
                        .option("global-index.full-text.index-columns", TEXT_FIELD_NAME)
                        .build(),
                false);
        FileStoreTable table = getTable(identifier);
        String[] documents = {"Apache Paimon", "Paimon lake", "other document"};
        writeDocuments(table, documents);
        buildAndCommitIndex(table, documents);
        GlobalIndexResult result =
                table.newFullTextSearchBuilder()
                        .withQuery(TEXT_FIELD_NAME, matchQuery("Paimon"))
                        .withLimit(10)
                        .executeLocal();
        assertThat(result.results()).containsExactlyInAnyOrder(0L, 1L);
    }

    @ParameterizedTest
    @CsvSource({"full,true", "detail,true", "full,false", "detail,false"})
    public void testPartialCompositeKeepsScalarFilterCoverage(String mode, boolean scalar)
            throws Exception {
        createTableDefault();
        FileStoreTable table =
                getTableDefault()
                        .copy(
                                Collections.singletonMap(
                                        CoreOptions.SCALAR_INDEX_SEARCH_MODE.key(), mode));
        String[] documents = {"alpha keyword", "beta keyword", "gamma keyword"};
        writeDocuments(table, documents);
        buildAndCommitIndex(table, documents);
        if (scalar) {
            buildAndCommitIdBTreeIndex(table, documents.length);
            buildAndCommitBTreeIndex(table, documents);
        }
        List<DataField> fields =
                Arrays.asList(
                        table.rowType().getField(TEXT_FIELD_NAME), table.rowType().getField("id"));
        GlobalIndexSingleColumnWriter writer =
                (GlobalIndexSingleColumnWriter)
                        GlobalIndexBuilderUtils.createIndexWriter(
                                table, "btree", fields, table.coreOptions().toConfiguration());
        writer.write(GenericRow.of(BinaryString.fromString(documents[0]), 0), 0);
        List<IndexFileMeta> files =
                GlobalIndexBuilderUtils.toIndexFileMetas(
                        table.fileIO(),
                        table.coreOptions(),
                        new Range(0, 0),
                        fields,
                        "btree",
                        writer.finish(),
                        null);
        try (BatchTableCommit commit = table.newBatchWriteBuilder().newCommit()) {
            commit.commit(
                    Collections.singletonList(
                            new CommitMessageImpl(
                                    BinaryRow.EMPTY_ROW,
                                    0,
                                    null,
                                    DataIncrement.indexIncrement(files),
                                    CompactIncrement.emptyIncrement())));
        }
        PredicateBuilder predicates = new PredicateBuilder(table.rowType());
        GlobalIndexResult result =
                table.newFullTextSearchBuilder()
                        .withQuery(TEXT_FIELD_NAME, matchQuery("keyword"))
                        .withLimit(1)
                        .withFilter(
                                PredicateBuilder.and(
                                        predicates.equal(0, 1),
                                        predicates.equal(1, BinaryString.fromString(documents[1]))))
                        .executeLocal();
        assertThat(result.results()).containsExactly(1L);
    }

    @Test
    public void testFullTextSearchExcludesDeletedIndexedRows() throws Exception {
        Identifier identifier = identifier("full_text_deleted_indexed_rows");
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column(TEXT_FIELD_NAME, DataTypes.STRING())
                        .option(CoreOptions.BUCKET.key(), "-1")
                        .option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true")
                        .option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true")
                        .option(CoreOptions.DELETION_VECTORS_ENABLED.key(), "true")
                        .build();
        catalog.createTable(identifier, schema, false);
        FileStoreTable table = getTable(identifier);

        String[] documents = {
            "paimon keyword", "paimon keyword", "paimon keyword", "paimon keyword"
        };
        writeDocuments(table, documents);
        buildAndCommitIndex(table, documents);
        commitDeletionVectors(table, 0L, 1L);

        GlobalIndexResult result =
                table.newFullTextSearchBuilder()
                        .withQuery(TEXT_FIELD_NAME, matchQuery("keyword"))
                        .withLimit(2)
                        .executeLocal();

        assertThat(result.results().getLongCardinality()).isEqualTo(2);
        assertThat(result.results()).contains(2L, 3L);
        assertThat(result.results()).doesNotContain(0L, 1L);
        assertThat(readIds(table, result)).containsExactlyInAnyOrder(2, 3);
    }

    @Test
    public void testFullTextSearchPinsLiveRowFilterToPlanSnapshot() throws Exception {
        Identifier identifier = identifier("full_text_pinned_live_rows");
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column(TEXT_FIELD_NAME, DataTypes.STRING())
                        .option(CoreOptions.BUCKET.key(), "-1")
                        .option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true")
                        .option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true")
                        .option(CoreOptions.DELETION_VECTORS_ENABLED.key(), "true")
                        .build();
        catalog.createTable(identifier, schema, false);
        FileStoreTable table = getTable(identifier);

        String[] documents = {
            "paimon keyword", "paimon keyword", "paimon keyword", "paimon keyword"
        };
        writeDocuments(table, documents);
        buildAndCommitIndex(table, documents);

        FullTextSearchBuilder builder =
                table.newFullTextSearchBuilder()
                        .withQuery(TEXT_FIELD_NAME, matchQuery("keyword"))
                        .withLimit(4);
        FullTextScan.Plan plan = builder.newFullTextScan().scan();
        assertThat(plan.snapshot()).isNotNull();

        // Row 0 was live when the index plan was created, so a later DV must not affect this read.
        commitDeletionVectors(table, 0L);

        GlobalIndexResult result = builder.newFullTextRead().read(plan);
        assertThat(result.results()).containsExactlyInAnyOrder(0L, 1L, 2L, 3L);
    }

    @Test
    public void testFullTextRawFallbackPinsDataReadToPlanSnapshot() throws Exception {
        Identifier identifier = identifier("full_text_pinned_raw_fallback");
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column(TEXT_FIELD_NAME, DataTypes.STRING())
                        .option(CoreOptions.BUCKET.key(), "-1")
                        .option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true")
                        .option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true")
                        .option(CoreOptions.DELETION_VECTORS_ENABLED.key(), "true")
                        .option(CoreOptions.FULL_TEXT_INDEX_SEARCH_MODE.key(), "full")
                        .build();
        catalog.createTable(identifier, schema, false);
        FileStoreTable table = getTable(identifier);

        String[] documents = {"indexed keyword", "raw keyword"};
        writeDocuments(table, documents);
        buildAndCommitIndexRange(
                table,
                new String[] {documents[0]},
                Collections.singletonList(table.rowType().getField(TEXT_FIELD_NAME)),
                0);

        FullTextSearchBuilder builder =
                table.newFullTextSearchBuilder()
                        .withQuery(TEXT_FIELD_NAME, matchQuery("keyword"))
                        .withLimit(2);
        FullTextScan.Plan plan = builder.newFullTextScan().scan();
        assertThat(plan.splits()).anyMatch(RawFullTextSearchSplit.class::isInstance);

        // A deletion vector committed after planning must not affect the snapshot pinned by the
        // plan, including its raw fallback side.
        commitDeletionVectors(table, 0L);

        GlobalIndexResult result = builder.newFullTextRead().read(plan);
        assertThat(result.results()).containsExactlyInAnyOrder(0L, 1L);
    }

    @ParameterizedTest
    @ValueSource(strings = {"full", "detail"})
    void testExpiredTaggedSnapshotFallback(String mode) throws Exception {
        FileStoreTable table =
                createTable("tagged_fallback", mode)
                        .copy(
                                Collections.singletonMap(
                                        CoreOptions.FULL_TEXT_INDEX_SEARCH_MODE.key(), mode));
        writeDocuments(table, new String[] {"paimon", "paimon"});
        buildAndCommitIndexRange(
                table,
                new String[] {"paimon"},
                Collections.singletonList(table.rowType().getField(TEXT_FIELD_NAME)),
                0);
        long snapshotId = table.latestSnapshot().get().id();
        table.createTag("saved", snapshotId);
        writeDocuments(table, new String[] {"paimon"});
        table.newExpireSnapshots()
                .config(ExpireConfig.builder().snapshotRetainMax(1).snapshotRetainMin(1).build())
                .expire();
        assertThat(table.snapshotManager().snapshotExists(snapshotId)).isFalse();

        FullTextSearchBuilder builder =
                table.copy(Collections.singletonMap(CoreOptions.SCAN_TAG_NAME.key(), "saved"))
                        .newFullTextSearchBuilder()
                        .withQuery(TEXT_FIELD_NAME, matchQuery("paimon"))
                        .withFilter(new PredicateBuilder(table.rowType()).equal(0, 1))
                        .withLimit(2);
        FullTextScan.Plan plan = builder.newFullTextScan().scan();
        assertThat(plan.splits()).anyMatch(RawFullTextSearchSplit.class::isInstance);
        FullTextRead read = builder.newFullTextRead();
        assertThat(read.read(plan.splits()).results()).containsExactly(1L);
        assertThat(read.read(plan).results()).containsExactly(1L);
    }

    @ParameterizedTest
    @CsvSource({
        "scan.fallback-branch,false",
        "scan.fallback-branch,true",
        "scan.primary-branch,false",
        "scan.primary-branch,true"
    })
    void testBranchFallback(String option, boolean indexed) throws Exception {
        FileStoreTable table = createTable("branch_fallback", "full");
        table.createBranch("other");
        write(
                table.switchToBranch("other"),
                GenericRow.of(1, BinaryString.fromString("paimon")),
                GenericRow.of(0, BinaryString.fromString("other")));
        writeDocuments(table, new String[] {"paimon", "paimon"});
        buildAndCommitIndexRange(
                table,
                indexed ? new String[] {"paimon", "paimon"} : new String[] {"paimon"},
                Collections.singletonList(table.rowType().getField(TEXT_FIELD_NAME)),
                0);
        Options options = new Options();
        options.set(CoreOptions.PATH, table.location().toString());
        options.set(option, "other");
        options.set(CoreOptions.FULL_TEXT_INDEX_SEARCH_MODE.key(), "full");
        FileStoreTable routed = FileStoreTableFactory.create(table.fileIO(), options);
        if (!indexed) {
            TableScan.Plan raw =
                    RawFullTextReadImpl.planRowRanges(
                            routed,
                            null,
                            null,
                            routed.rowType(),
                            Collections.singletonList(new Range(1, 1)));
            List<Integer> ids = new ArrayList<>();
            try (RecordReader<InternalRow> reader = routed.newRead().createReader(raw)) {
                reader.forEachRemaining(row -> ids.add(row.getInt(0)));
            }
            assertThat(ids)
                    .containsExactly(option.equals(CoreOptions.SCAN_PRIMARY_BRANCH.key()) ? 0 : 1);
        }
        Predicate filter = indexed ? new PredicateBuilder(routed.rowType()).equal(0, 1) : null;
        RoaringNavigableMap64 rows = searchWithFilter(routed, filter, 2).results();
        if (option.equals(CoreOptions.SCAN_PRIMARY_BRANCH.key())) {
            assertThat(rows).containsExactly(0L);
        } else if (indexed) {
            assertThat(rows).containsExactly(1L);
        } else {
            assertThat(rows).containsExactly(0L, 1L);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"empty", "scan.timestamp-millis", "scan.watermark"})
    void testIndexOnlySearchWithoutFallbackSnapshot(String selector) throws Exception {
        FileStoreTable table = createTable("index_only", "fast", false);
        table.createBranch("other");
        String[] documents = {"paimon", "paimon"};
        writeDocuments(table, documents);
        buildAndCommitIndex(table, documents);
        buildAndCommitIdBTreeIndex(table, documents.length);
        long timestamp = table.latestSnapshot().get().timeMillis();
        boolean watermark = selector.equals(CoreOptions.SCAN_WATERMARK.key());
        boolean laterCommit = !selector.equals("empty");
        if (laterCommit) {
            FileStoreTable other = table.switchToBranch("other");
            writeDocuments(other, documents);
            if (watermark) {
                other.schemaManager().commitChanges(SchemaChange.setOption(selector, "123"));
            }
            assertThat(other.latestSnapshot().get().timeMillis()).isGreaterThan(timestamp);
        }

        Options options = new Options();
        options.set(CoreOptions.PATH, table.location().toString());
        options.set(CoreOptions.SCAN_FALLBACK_BRANCH, "other");
        if (watermark) {
            table.schemaManager()
                    .commitChanges(
                            SchemaChange.setOption(
                                    CoreOptions.SCAN_TIMESTAMP_MILLIS.key(),
                                    String.valueOf(timestamp)));
        } else {
            options.set(CoreOptions.SCAN_TIMESTAMP_MILLIS, timestamp);
        }
        options.set(CoreOptions.FULL_TEXT_INDEX_SEARCH_MODE.key(), "fast");
        FileStoreTable routed = FileStoreTableFactory.create(table.fileIO(), options);
        assertThat(searchWithFilter(routed, null, 2).results()).containsExactly(0L, 1L);
        Predicate filter = new PredicateBuilder(routed.rowType()).equal(0, 1);
        for (String mode : Arrays.asList("fast", "full", "detail")) {
            FileStoreTable configured =
                    routed.copy(
                            Collections.singletonMap(
                                    CoreOptions.SCALAR_INDEX_PREFILTER_SEARCH_MODE.key(), mode));
            assertThat(searchWithFilter(configured, filter, 2).results()).containsExactly(1L);
        }
        FileStoreTable refine =
                routed.copy(
                        Collections.singletonMap(
                                CoreOptions.GLOBAL_INDEX_FILTER_REFINE_FROM_DATA.key(), "true"));
        assertThat(searchWithFilter(refine, filter, 2).results()).containsExactly(1L);

        FullTextSearchBuilder search =
                routed.copy(
                                Collections.singletonMap(
                                        CoreOptions.SCALAR_INDEX_PREFILTER_SEARCH_MODE.key(),
                                        "full"))
                        .newFullTextSearchBuilder()
                        .withQuery(TEXT_FIELD_NAME, matchQuery("paimon"))
                        .withFilter(
                                new PredicateBuilder(routed.rowType())
                                        .equal(1, BinaryString.fromString("paimon")))
                        .withLimit(2);
        FullTextScan.Plan plan = search.newFullTextScan().scan();
        if (laterCommit) {
            assertThatThrownBy(() -> search.newFullTextRead().read(plan))
                    .isInstanceOf(
                            watermark ? RuntimeException.class : IllegalArgumentException.class)
                    .hasMessageContaining(
                            watermark
                                    ? "watermark[123]"
                                    : "no snapshot earlier than or equal to timestamp");
        } else {
            assertThat(search.newFullTextRead().read(plan).results()).containsExactly(0L, 1L);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testFirstBranchCommitAfterPlanning(boolean allowEarliest) throws Exception {
        FileStoreTable table = createTable("first_commit", "full");
        table.createBranch("other");
        writeDocuments(table, new String[] {"paimon", "other"});
        buildAndCommitIndexRange(
                table,
                new String[] {"other"},
                Collections.singletonList(table.rowType().getField(TEXT_FIELD_NAME)),
                1);

        Options options = new Options();
        options.set(CoreOptions.PATH, table.location().toString());
        options.set(CoreOptions.SCAN_PRIMARY_BRANCH, "other");
        options.set(CoreOptions.SCAN_FALLBACK_BRANCH_ALLOW_EARLIEST_SNAPSHOT, allowEarliest);
        options.set(CoreOptions.FULL_TEXT_INDEX_SEARCH_MODE.key(), "full");
        FullTextSearchBuilder search =
                FileStoreTableFactory.create(table.fileIO(), options)
                        .newFullTextSearchBuilder()
                        .withQuery(TEXT_FIELD_NAME, matchQuery("paimon"))
                        .withLimit(2);
        FullTextScan.Plan plan = search.newFullTextScan().scan();
        FullTextRead read = search.newFullTextRead();
        assertThat(read.read(plan).results()).containsExactly(0L);

        writeDocuments(table.switchToBranch("other"), new String[] {"other", "other"});
        assertThat(read.read(plan).results()).containsExactly(0L);
        if (allowEarliest) {
            assertThat(search.executeLocal().results()).isEmpty();
        } else {
            assertThatThrownBy(search::executeLocal)
                    .hasMessageContaining("is later than the requested snapshot");
        }
    }

    @ParameterizedTest
    @CsvSource({
        "scan.primary-branch,,saved,false",
        "scan.primary-branch,scan.tag-name,saved,false",
        "scan.primary-branch,scan.version,saved,false",
        "scan.fallback-branch,scan.tag-name,saved,false",
        "scan.fallback-branch,scan.version,saved,false",
        "scan.primary-branch,scan.version,123,false",
        "scan.primary-branch,scan.version,123,true",
        "scan.primary-branch,scan.version,2,false",
        "scan.primary-branch,scan.version,2,true",
        "scan.primary-branch,scan.tag-name,2,false"
    })
    void testTagOnlyOnCurrentBranch(String option, String selector, String tag, boolean indexed)
            throws Exception {
        FileStoreTable table = createTable("local_tag", "full", false, true);
        table.createBranch("other");
        FileStoreTable other = table.switchToBranch("other");
        writeDocuments(other, new String[] {"paimon", "other"});
        boolean primary = option.equals(CoreOptions.SCAN_PRIMARY_BRANCH.key());
        writeDocuments(table, new String[] {primary && !indexed ? "other" : "paimon", "other"});
        if (indexed) {
            buildAndCommitIndex(table, new String[] {"paimon", "other"});
        } else {
            buildAndCommitIndexRange(
                    table,
                    new String[] {"other"},
                    Collections.singletonList(table.rowType().getField(TEXT_FIELD_NAME)),
                    1);
        }
        table.createTag(tag, table.latestSnapshot().get().id());

        // The latest snapshot on the other branch no longer contains the matching row.
        commitDeletionVectors(other, 0L);

        Options options = new Options();
        options.set(CoreOptions.PATH, table.location().toString());
        options.set(option, "other");
        options.set(CoreOptions.FULL_TEXT_INDEX_SEARCH_MODE.key(), "full");
        options.set(CoreOptions.SCALAR_INDEX_PREFILTER_SEARCH_MODE.key(), "full");
        if (selector == null) {
            table.schemaManager()
                    .commitChanges(SchemaChange.setOption(CoreOptions.SCAN_TAG_NAME.key(), tag));
        } else {
            options.set(selector, tag);
        }
        FileStoreTable routed = FileStoreTableFactory.create(table.fileIO(), options);
        Predicate filter = indexed ? new PredicateBuilder(routed.rowType()).equal(0, 0) : null;
        assertThat(searchWithFilter(routed, filter, 2).results()).containsExactly(0L);
    }

    @ParameterizedTest
    @CsvSource({
        "scan.fallback-branch,scan.timestamp-millis,false",
        "scan.fallback-branch,scan.timestamp-millis,true",
        "scan.primary-branch,scan.timestamp-millis,false",
        "scan.primary-branch,scan.timestamp-millis,true",
        "scan.fallback-branch,scan.tag-name,false",
        "scan.primary-branch,scan.tag-name,false",
        "scan.fallback-branch,scan.version,true",
        "scan.primary-branch,scan.version,true"
    })
    void testHistoricalReadWithEmptyBranch(String option, String selector, boolean indexed)
            throws Exception {
        FileStoreTable table = createTable("empty_branch", "full");
        table.createBranch("other");
        writeDocuments(table, new String[] {"paimon", "other"});
        if (indexed) {
            buildAndCommitIndex(table, new String[] {"paimon", "other"});
        } else {
            buildAndCommitIndexRange(
                    table,
                    new String[] {"other"},
                    Collections.singletonList(table.rowType().getField(TEXT_FIELD_NAME)),
                    1);
        }

        Options options = new Options();
        options.set(CoreOptions.PATH, table.location().toString());
        options.set(option, "other");
        boolean byTime = selector.equals(CoreOptions.SCAN_TIMESTAMP_MILLIS.key());
        if (byTime) {
            table.switchToBranch("other")
                    .schemaManager()
                    .commitChanges(SchemaChange.addColumn("extra", DataTypes.STRING()));
            options.set(CoreOptions.SCAN_TIMESTAMP_MILLIS, System.currentTimeMillis() + 60000L);
        } else {
            table.createTag("saved", table.latestSnapshot().get().id());
            options.set(selector, "saved");
        }
        options.set(CoreOptions.FULL_TEXT_INDEX_SEARCH_MODE.key(), "full");
        options.set(CoreOptions.SCALAR_INDEX_PREFILTER_SEARCH_MODE.key(), "full");
        FileStoreTable routed = FileStoreTableFactory.create(table.fileIO(), options);
        FullTextSearchBuilder search =
                routed.newFullTextSearchBuilder()
                        .withQuery(TEXT_FIELD_NAME, matchQuery("paimon"))
                        .withLimit(2);
        if (indexed) {
            search.withFilter(new PredicateBuilder(routed.rowType()).equal(0, 0));
        }
        FullTextScan.Plan plan = search.newFullTextScan().scan();
        assertThat(search.newFullTextRead().read(plan).results()).containsExactly(0L);
        if (byTime) {
            write(
                    table.switchToBranch("other"),
                    GenericRow.of(0, BinaryString.fromString("other"), null));
            assertThat(search.newFullTextRead().read(plan).results()).containsExactly(0L);
            FullTextScan.Plan updated = search.newFullTextScan().scan();
            assertThatThrownBy(() -> search.newFullTextRead().read(updated))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("does not have the same row type");
        }
    }

    @ParameterizedTest
    @CsvSource({
        "scan.fallback-branch,scan.tag-name",
        "scan.primary-branch,scan.tag-name",
        "scan.fallback-branch,scan.timestamp-millis",
        "scan.primary-branch,scan.timestamp-millis"
    })
    void testBranchPlanPinsSnapshots(String option, String selector) throws Exception {
        FileStoreTable table = createTable("branch_snapshots", "full", false, true);
        table.createBranch("other");
        FileStoreTable other = table.switchToBranch("other");
        writeDocuments(other, new String[] {"paimon", "paimon"});
        writeDocuments(table, new String[] {"paimon", "paimon"});
        buildAndCommitIndexRange(
                table,
                new String[] {"paimon"},
                Collections.singletonList(table.rowType().getField(TEXT_FIELD_NAME)),
                0);
        Options options = new Options();
        options.set(CoreOptions.PATH, table.location().toString());
        options.set(option, "other");
        options.set(CoreOptions.FULL_TEXT_INDEX_SEARCH_MODE.key(), "full");
        boolean byTag = selector.equals(CoreOptions.SCAN_TAG_NAME.key());
        if (byTag) {
            for (FileStoreTable branch : Arrays.asList(table, other)) {
                branch.createTag("saved", branch.latestSnapshot().get().id());
            }
            options.set(CoreOptions.SCAN_TAG_NAME, "saved");
        } else {
            // Both the original and the subsequent delete commit precede this timestamp.
            options.set(CoreOptions.SCAN_TIMESTAMP_MILLIS, System.currentTimeMillis() + 60000L);
        }
        FileStoreTable routed = FileStoreTableFactory.create(table.fileIO(), options);
        FullTextSearchBuilder builder =
                routed.newFullTextSearchBuilder()
                        .withQuery(TEXT_FIELD_NAME, matchQuery("paimon"))
                        .withFilter(new PredicateBuilder(routed.rowType()).greaterOrEqual(0, 0))
                        .withLimit(2);
        FullTextScan.Plan plan = builder.newFullTextScan().scan();
        FullTextRead read = builder.newFullTextRead();
        assertThat(read.read(plan).results()).containsExactly(0L, 1L);
        FileStoreTable selected =
                option.equals(CoreOptions.SCAN_PRIMARY_BRANCH.key()) ? other : table;
        commitDeletionVectors(selected, 0L, 1L);
        if (byTag) {
            selected.replaceTag("saved", selected.latestSnapshot().get().id(), null);
        }
        assertThat(read.read(plan).results()).containsExactly(0L, 1L);
        assertThat(builder.executeLocal().results()).isEmpty();
    }

    @ParameterizedTest
    @CsvSource({
        "scan.fallback-branch,scan.timestamp-millis,scan.snapshot-id",
        "scan.primary-branch,scan.timestamp-millis,scan.snapshot-id",
        "scan.primary-branch,,scan.snapshot-id",
        "scan.primary-branch,,scan.tag-name",
        "scan.primary-branch,,scan.timestamp-millis",
        "scan.primary-branch,scan.tag-name,scan.snapshot-id",
        "scan.primary-branch,scan.tag-name,scan.tag-name",
        "scan.primary-branch,scan.tag-name,scan.timestamp-millis"
    })
    void testBranchPlanWithIndependentSelectors(
            String option, String selector, String otherSelector) throws Exception {
        FileStoreTable table = createTable("independent_selectors", "full", false, true);
        table.createBranch("other");
        FileStoreTable other = table.switchToBranch("other");
        writeDocuments(other, new String[] {"paimon", "other"});
        Snapshot saved = other.latestSnapshot().get();
        String value = String.valueOf(saved.id());
        if (otherSelector.equals(CoreOptions.SCAN_TAG_NAME.key())) {
            value = "other_saved";
            other.createTag(value, saved.id());
        } else if (otherSelector.equals(CoreOptions.SCAN_TIMESTAMP_MILLIS.key())) {
            value = String.valueOf(saved.timeMillis());
        }
        commitDeletionVectors(other, 0L);
        other.schemaManager().commitChanges(SchemaChange.setOption(otherSelector, value));

        writeDocuments(table, new String[] {"paimon", "other"});
        buildAndCommitIndexRange(
                table,
                new String[] {"other"},
                Collections.singletonList(table.rowType().getField(TEXT_FIELD_NAME)),
                1);
        if (selector != null) {
            String currentValue = String.valueOf(System.currentTimeMillis() + 60000L);
            if (selector.equals(CoreOptions.SCAN_TAG_NAME.key())) {
                // Use the same number as the independent snapshot ID on the other branch.
                currentValue = String.valueOf(saved.id());
                table.createTag(currentValue, table.latestSnapshot().get().id());
            }
            table.schemaManager().commitChanges(SchemaChange.setOption(selector, currentValue));
        }

        Options options = new Options();
        options.set(CoreOptions.PATH, table.location().toString());
        options.set(option, "other");
        options.set(CoreOptions.FULL_TEXT_INDEX_SEARCH_MODE.key(), "full");
        FullTextSearchBuilder builder =
                FileStoreTableFactory.create(table.fileIO(), options)
                        .newFullTextSearchBuilder()
                        .withQuery(TEXT_FIELD_NAME, matchQuery("paimon"))
                        .withLimit(2);
        FullTextScan.Plan plan = builder.newFullTextScan().scan();
        FullTextRead read = builder.newFullTextRead();
        assertThat(read.read(plan).results()).containsExactly(0L);
        commitDeletionVectors(table, 0L);
        assertThat(read.read(plan).results()).containsExactly(0L);
        if (option.equals(CoreOptions.SCAN_FALLBACK_BRANCH.key())) {
            assertThat(builder.executeLocal().results()).isEmpty();
        }
    }

    @Test
    public void testFullTextSearchNonFastModesScanUnindexedData() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();

        String[] indexedDocuments = {
            "Apache Paimon is a lake format", "Paimon supports full-text search"
        };
        writeDocuments(table, indexedDocuments);
        buildAndCommitIndex(table, indexedDocuments);
        writeDocuments(
                table,
                new String[] {
                    "Vector search is also supported", "Fresh Paimon documents should be searchable"
                });

        GlobalIndexResult fastResult =
                table.newFullTextSearchBuilder()
                        .withQuery(TEXT_FIELD_NAME, matchQuery("Fresh"))
                        .withLimit(10)
                        .executeLocal();
        assertThat(readIds(table, fastResult)).isEmpty();

        for (String searchMode : Arrays.asList("full", "detail")) {
            FileStoreTable nonFastModeTable =
                    (FileStoreTable)
                            table.copy(
                                    Collections.singletonMap(
                                            CoreOptions.FULL_TEXT_INDEX_SEARCH_MODE.key(),
                                            searchMode));
            GlobalIndexResult result =
                    nonFastModeTable
                            .newFullTextSearchBuilder()
                            .withQuery(TEXT_FIELD_NAME, matchQuery("Fresh"))
                            .withLimit(10)
                            .executeLocal();

            assertThat(readIds(nonFastModeTable, result)).containsExactly(1);
        }
    }

    @Test
    public void testFullTextSearchRawSearchRespectsPartitionFilter() throws Exception {
        Identifier identifier = identifier("PartitionedTextTable");
        Schema schema =
                Schema.newBuilder()
                        .column("pt", DataTypes.INT())
                        .column("id", DataTypes.INT())
                        .column(TEXT_FIELD_NAME, DataTypes.STRING())
                        .partitionKeys("pt")
                        .option(CoreOptions.BUCKET.key(), "-1")
                        .option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true")
                        .option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true")
                        .build();
        catalog.createTable(identifier, schema, false);
        FileStoreTable table = getTable(identifier);

        RowType partitionType = RowType.of(DataTypes.INT());
        InternalRowSerializer serializer = new InternalRowSerializer(partitionType);
        BinaryRow partition1 = serializer.toBinaryRow(GenericRow.of(1)).copy();

        writePartitionedDocuments(
                table, 1, new String[] {"indexed Paimon document", "another document"});
        buildAndCommitIndexForColumn(
                table,
                TEXT_FIELD_NAME,
                new String[] {"indexed Paimon document", "another document"},
                partition1);
        writePartitionedDocuments(table, 2, new String[] {"fresh Paimon document"});

        PartitionPredicate partitionFilter =
                PartitionPredicate.fromMultiple(
                        partitionType, Collections.singletonList(partition1));
        FileStoreTable fullModeTable =
                (FileStoreTable)
                        table.copy(
                                Collections.singletonMap(
                                        CoreOptions.GLOBAL_INDEX_SEARCH_MODE.key(), "full"));

        GlobalIndexResult result =
                fullModeTable
                        .newFullTextSearchBuilder()
                        .withPartitionFilter(partitionFilter)
                        .withQuery(TEXT_FIELD_NAME, matchQuery("fresh"))
                        .withLimit(10)
                        .executeLocal();

        assertThat(readIds(fullModeTable, result)).isEmpty();
    }

    @Test
    public void testHybridSearchBuilderWithFullTextRoute() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();

        String[] documents = {
            "Apache Paimon is a lake format",
            "Paimon supports full-text search",
            "Vector search is also supported"
        };

        writeDocuments(table, documents);
        buildAndCommitIndex(table, documents);

        ScoredGlobalIndexResult result =
                table.newHybridSearchBuilder()
                        .addFullTextRoute(TEXT_FIELD_NAME, matchQuery("Paimon"), 3, 1.0f)
                        .withLimit(3)
                        .executeLocal();

        assertThat(result.results().isEmpty()).isFalse();
        assertThat(result.scoreGetter().score(result.results().iterator().next())).isGreaterThan(0);
    }

    @Test
    public void testHybridSearchAppliesDataFilterToFullTextRoute() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();

        writeDocuments(table, RANKED_DOCUMENTS);
        buildAndCommitIndex(table, RANKED_DOCUMENTS);
        buildAndCommitIdBTreeIndex(table, RANKED_DOCUMENTS.length);

        Predicate idFilter = new PredicateBuilder(table.rowType()).greaterOrEqual(0, 3);
        ScoredGlobalIndexResult result =
                table.newHybridSearchBuilder()
                        .addFullTextRoute(TEXT_FIELD_NAME, matchQuery("paimon lake"), 2, 1.0f)
                        .withFilter(idFilter)
                        .withLimit(2)
                        .executeLocal();

        // Rows 0-2 score higher, but the filter removes them before the route's top-k.
        assertThat(result.results()).hasSize(2);
        assertThat(result.results()).isSubsetOf(3L, 4L, 5L);
    }

    // ====================== Row filter tests ======================

    /**
     * Rows 0-2 match both query terms of {@code "paimon lake"} (score 1.0) while rows 3-5 match
     * only {@code "paimon"} (score 0.5), so an unfiltered top-k is always taken from rows 0-2.
     */
    private static final String[] RANKED_DOCUMENTS = {
        "paimon lake alpha",
        "paimon lake beta",
        "paimon lake gamma",
        "paimon delta",
        "paimon epsilon",
        "paimon zeta"
    };

    @Test
    public void testFullTextSearchWithFilterRanksOnlyMatchingRows() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();
        writeDocuments(table, RANKED_DOCUMENTS);
        buildAndCommitIndex(table, RANKED_DOCUMENTS);
        buildAndCommitIdBTreeIndex(table, RANKED_DOCUMENTS.length);

        GlobalIndexResult unfiltered = searchWithFilter(table, null, 2);
        assertThat(unfiltered.results()).isSubsetOf(0L, 1L, 2L);

        Predicate idFilter = new PredicateBuilder(table.rowType()).greaterOrEqual(0, 3);
        GlobalIndexResult filtered = searchWithFilter(table, idFilter, 2);
        assertThat(filtered.results()).hasSize(2);
        assertThat(filtered.results()).isSubsetOf(3L, 4L, 5L);
        assertThat(readIds(table, filtered)).allMatch(id -> id >= 3);

        // The scores are the full-text scores of the surviving rows, not rescored.
        ScoredGlobalIndexResult scored = (ScoredGlobalIndexResult) filtered;
        for (long rowId : scored.results()) {
            assertThat(scored.scoreGetter().score(rowId)).isEqualTo(0.5f);
        }
    }

    @Test
    public void testFullTextSearchWithCompoundFilters() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();
        writeDocuments(table, RANKED_DOCUMENTS);
        buildAndCommitIndex(table, RANKED_DOCUMENTS);
        buildAndCommitIdBTreeIndex(table, RANKED_DOCUMENTS.length);

        PredicateBuilder builder = new PredicateBuilder(table.rowType());
        Predicate between =
                PredicateBuilder.and(builder.greaterOrEqual(0, 2), builder.lessOrEqual(0, 4));
        assertThat(searchWithFilter(table, between, 10).results())
                .containsExactlyInAnyOrder(2L, 3L, 4L);

        Predicate either = PredicateBuilder.or(builder.equal(0, 0), builder.equal(0, 5));
        assertThat(searchWithFilter(table, either, 10).results()).containsExactlyInAnyOrder(0L, 5L);

        Predicate in = builder.in(0, Arrays.asList(1, 4));
        assertThat(searchWithFilter(table, in, 10).results()).containsExactlyInAnyOrder(1L, 4L);

        // A filter that matches rows the query does not still yields only query matches.
        Predicate all = builder.greaterOrEqual(0, 0);
        assertThat(searchWithFilter(table, all, 10).results())
                .containsExactlyInAnyOrder(0L, 1L, 2L, 3L, 4L, 5L);
    }

    @Test
    public void testFullTextSearchWithFilterMatchingNoRows() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();
        writeDocuments(table, RANKED_DOCUMENTS);
        buildAndCommitIndex(table, RANKED_DOCUMENTS);
        buildAndCommitIdBTreeIndex(table, RANKED_DOCUMENTS.length);

        Predicate impossible = new PredicateBuilder(table.rowType()).greaterThan(0, 100);
        GlobalIndexResult result = searchWithFilter(table, impossible, 10);
        assertThat(result.results().isEmpty()).isTrue();
        assertThat(readIds(table, result)).isEmpty();
    }

    @Test
    public void testFullTextSearchFastModeExcludesRowsWithoutScalarIndex() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();
        writeDocuments(table, RANKED_DOCUMENTS);
        buildAndCommitIndex(table, RANKED_DOCUMENTS);
        // No scalar index on "id": in fast mode nothing can be verified, so nothing is returned.

        Predicate idFilter = new PredicateBuilder(table.rowType()).greaterOrEqual(0, 3);
        FullTextSearchBuilder builder =
                table.newFullTextSearchBuilder()
                        .withQuery(TEXT_FIELD_NAME, matchQuery("paimon"))
                        .withLimit(10)
                        .withFilter(idFilter);
        FullTextScan.Plan plan = builder.newFullTextScan().scan();
        assertThat(plan.splits()).noneMatch(RawFullTextSearchSplit.class::isInstance);
        assertThat(builder.newFullTextRead().read(plan).results().isEmpty()).isTrue();
    }

    @Test
    public void testFullTextSearchFullModeScansRowsWithoutScalarIndex() throws Exception {
        FileStoreTable table = createTable("full_text_filter_full_mode", "full");
        writeDocuments(table, RANKED_DOCUMENTS);
        buildAndCommitIndex(table, RANKED_DOCUMENTS);
        // No scalar index on "id": scalar-index.search-mode=full routes every row to a raw
        // scan where the predicate is evaluated on the data.

        Predicate idFilter = new PredicateBuilder(table.rowType()).greaterOrEqual(0, 3);
        FullTextSearchBuilder builder =
                table.newFullTextSearchBuilder()
                        .withQuery(TEXT_FIELD_NAME, matchQuery("paimon lake"))
                        .withLimit(2)
                        .withFilter(idFilter);
        FullTextScan.Plan plan = builder.newFullTextScan().scan();
        // The rows stay in the full-text index; the filter is resolved by reading `id`.
        assertThat(plan.splits()).noneMatch(RawFullTextSearchSplit.class::isInstance);

        GlobalIndexResult result = builder.newFullTextRead().read(plan);
        assertThat(result.results()).hasSize(2);
        assertThat(result.results()).isSubsetOf(3L, 4L, 5L);
    }

    @Test
    public void testFullTextSearchFullModeMixesIndexAndDataFilterEvaluation() throws Exception {
        FileStoreTable table = createTable("full_text_filter_partial_scalar", "full");
        writeDocuments(table, RANKED_DOCUMENTS);
        buildAndCommitIndex(table, RANKED_DOCUMENTS);
        // The scalar index covers rows 0-2 only; rows 3-5 are decided by reading `id`.
        buildAndCommitIdBTreeIndexRange(table, new Range(0, 2));

        Predicate idFilter = new PredicateBuilder(table.rowType()).greaterOrEqual(0, 1);
        FullTextSearchBuilder builder =
                table.newFullTextSearchBuilder()
                        .withQuery(TEXT_FIELD_NAME, matchQuery("paimon"))
                        .withLimit(10)
                        .withFilter(idFilter);
        FullTextScan.Plan plan = builder.newFullTextScan().scan();
        assertThat(rawSplits(plan)).isEmpty();
        assertThat(indexSplits(plan)).allMatch(split -> !split.scalarIndexFiles().isEmpty());

        GlobalIndexResult result = builder.newFullTextRead().read(plan);
        assertThat(result.results()).containsExactlyInAnyOrder(1L, 2L, 3L, 4L, 5L);

        FileStoreTable prefilterFast =
                table.copy(
                        Collections.singletonMap(
                                CoreOptions.SCALAR_INDEX_PREFILTER_SEARCH_MODE.key(), "fast"));
        assertThat(searchWithFilter(prefilterFast, idFilter, 10).results())
                .containsExactlyInAnyOrder(1L, 2L);

        ReadBuilder readBuilder = prefilterFast.newReadBuilder().withFilter(idFilter);
        List<Integer> ids = new ArrayList<>();
        try (RecordReader<InternalRow> reader =
                readBuilder.newRead().createReader(readBuilder.newScan().plan())) {
            reader.forEachRemaining(row -> ids.add(row.getInt(0)));
        }
        assertThat(ids).containsExactlyInAnyOrder(1, 2, 3, 4, 5);
    }

    @Test
    public void testFullTextSearchFastModeKeepsDataFilterInsideIndexedRanges() throws Exception {
        // full-text mode fast, scalar mode full: rows outside the full-text coverage stay out
        // even though their filter columns are unindexed; covered rows are filtered from data.
        Identifier identifier = identifier("full_text_fast_scalar_full");
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column(TEXT_FIELD_NAME, DataTypes.STRING())
                        .option(CoreOptions.BUCKET.key(), "-1")
                        .option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true")
                        .option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true")
                        .option(CoreOptions.SCALAR_INDEX_SEARCH_MODE.key(), "full")
                        .build();
        catalog.createTable(identifier, schema, false);
        FileStoreTable table = getTable(identifier);
        writeDocuments(table, RANKED_DOCUMENTS);
        buildAndCommitIndexRange(
                table,
                Arrays.copyOfRange(RANKED_DOCUMENTS, 0, 4),
                Collections.singletonList(table.rowType().getField(TEXT_FIELD_NAME)),
                0);

        Predicate idFilter = new PredicateBuilder(table.rowType()).greaterOrEqual(0, 2);
        FullTextSearchBuilder builder =
                table.newFullTextSearchBuilder()
                        .withQuery(TEXT_FIELD_NAME, matchQuery("paimon"))
                        .withLimit(10)
                        .withFilter(idFilter);
        FullTextScan.Plan plan = builder.newFullTextScan().scan();
        assertThat(rawSplits(plan)).isEmpty();

        assertThat(builder.newFullTextRead().read(plan).results())
                .containsExactlyInAnyOrder(2L, 3L);
    }

    @Test
    public void testFullTextSearchFilterCombinedWithDeletionVectors() throws Exception {
        Identifier identifier = identifier("full_text_filter_dv");
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column(TEXT_FIELD_NAME, DataTypes.STRING())
                        .option(CoreOptions.BUCKET.key(), "-1")
                        .option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true")
                        .option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true")
                        .option(CoreOptions.DELETION_VECTORS_ENABLED.key(), "true")
                        .build();
        catalog.createTable(identifier, schema, false);
        FileStoreTable table = getTable(identifier);
        writeDocuments(table, RANKED_DOCUMENTS);
        buildAndCommitIndex(table, RANKED_DOCUMENTS);
        buildAndCommitIdBTreeIndex(table, RANKED_DOCUMENTS.length);
        commitDeletionVectors(table, 3L);

        Predicate idFilter = new PredicateBuilder(table.rowType()).greaterOrEqual(0, 3);
        GlobalIndexResult result = searchWithFilter(table, idFilter, 10);
        assertThat(result.results()).containsExactlyInAnyOrder(4L, 5L);
    }

    @Test
    public void testFullTextSearchFilterAcrossMultipleIndexRanges() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();
        writeDocuments(table, RANKED_DOCUMENTS);
        List<DataField> textFields =
                Collections.singletonList(table.rowType().getField(TEXT_FIELD_NAME));
        buildAndCommitIndexRange(table, Arrays.copyOfRange(RANKED_DOCUMENTS, 0, 3), textFields, 0);
        buildAndCommitIndexRange(table, Arrays.copyOfRange(RANKED_DOCUMENTS, 3, 6), textFields, 3);
        buildAndCommitIdBTreeIndexRange(table, new Range(0, 2));
        buildAndCommitIdBTreeIndexRange(table, new Range(3, 5));

        Predicate in = new PredicateBuilder(table.rowType()).in(0, Arrays.asList(1, 4));
        FullTextSearchBuilder builder =
                table.newFullTextSearchBuilder()
                        .withQuery(TEXT_FIELD_NAME, matchQuery("paimon"))
                        .withLimit(10)
                        .withFilter(in);
        FullTextScan.Plan plan = builder.newFullTextScan().scan();
        List<IndexFullTextSearchSplit> indexSplits = indexSplits(plan);
        assertThat(indexSplits).hasSize(2);
        // Each split only carries the scalar index file of its own range.
        for (IndexFullTextSearchSplit split : indexSplits) {
            assertThat(split.scalarIndexFiles()).hasSize(1);
            GlobalIndexMeta scalarMeta = split.scalarIndexFiles().get(0).globalIndexMeta();
            assertThat(scalarMeta.rowRangeStart()).isEqualTo(split.rowRangeStart());
            assertThat(scalarMeta.rowRangeEnd()).isEqualTo(split.rowRangeEnd());
        }

        assertThat(builder.newFullTextRead().read(plan).results())
                .containsExactlyInAnyOrder(1L, 4L);
    }

    @Test
    public void testFullTextSearchFilterExtractsPartitionPredicate() throws Exception {
        Identifier identifier = identifier("full_text_filter_partitioned");
        Schema schema =
                Schema.newBuilder()
                        .column("pt", DataTypes.INT())
                        .column("id", DataTypes.INT())
                        .column(TEXT_FIELD_NAME, DataTypes.STRING())
                        .partitionKeys("pt")
                        .option(CoreOptions.BUCKET.key(), "-1")
                        .option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true")
                        .option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true")
                        .build();
        catalog.createTable(identifier, schema, false);
        FileStoreTable table = getTable(identifier);

        RowType partitionType = RowType.of(DataTypes.INT());
        InternalRowSerializer serializer = new InternalRowSerializer(partitionType);
        BinaryRow partition1 = serializer.toBinaryRow(GenericRow.of(1)).copy();
        BinaryRow partition2 = serializer.toBinaryRow(GenericRow.of(2)).copy();

        String[] first = {"paimon one", "paimon two"};
        String[] second = {"paimon three"};
        writePartitionedDocuments(table, 1, first);
        buildAndCommitIndexForColumn(table, TEXT_FIELD_NAME, first, partition1);
        writePartitionedDocuments(table, 2, second);
        buildAndCommitIndexForColumn(table, TEXT_FIELD_NAME, second, partition2, first.length);

        // Only a partition predicate: no scalar index is needed, and no row is dropped.
        Predicate partitionOnly = new PredicateBuilder(table.rowType()).equal(0, 2);
        GlobalIndexResult result = searchWithFilter(table, partitionOnly, 10);
        assertThat(result.results()).containsExactly(2L);

        FullTextScan.Plan plan =
                table.newFullTextSearchBuilder()
                        .withQuery(TEXT_FIELD_NAME, matchQuery("paimon"))
                        .withLimit(10)
                        .withFilter(partitionOnly)
                        .newFullTextScan()
                        .scan();
        assertThat(indexSplits(plan)).hasSize(1);
        assertThat(indexSplits(plan).get(0).scalarIndexFiles()).isEmpty();
    }

    @Test
    public void testFullTextScanAttachesScalarIndexFilesOnlyForFilteredColumns() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();
        writeDocuments(table, RANKED_DOCUMENTS);
        buildAndCommitIndex(table, RANKED_DOCUMENTS);
        buildAndCommitIdBTreeIndex(table, RANKED_DOCUMENTS.length);
        buildAndCommitBTreeIndex(table, RANKED_DOCUMENTS);

        FullTextSearchBuilder noFilter =
                table.newFullTextSearchBuilder()
                        .withQuery(TEXT_FIELD_NAME, matchQuery("paimon"))
                        .withLimit(10);
        for (IndexFullTextSearchSplit split : indexSplits(noFilter.newFullTextScan().scan())) {
            assertThat(split.scalarIndexFiles()).isEmpty();
        }

        // A filter on "id" attaches the id btree, not the btree built on the text column.
        Predicate idFilter = new PredicateBuilder(table.rowType()).greaterOrEqual(0, 3);
        FullTextScan.Plan plan =
                table.newFullTextSearchBuilder()
                        .withQuery(TEXT_FIELD_NAME, matchQuery("paimon"))
                        .withLimit(10)
                        .withFilter(idFilter)
                        .newFullTextScan()
                        .scan();
        List<IndexFullTextSearchSplit> indexSplits = indexSplits(plan);
        assertThat(indexSplits).hasSize(1);
        assertThat(indexSplits.get(0).scalarIndexFiles()).hasSize(1);
        assertThat(indexSplits.get(0).scalarIndexFiles().get(0).globalIndexMeta().indexFieldId())
                .isEqualTo(table.rowType().getField("id").id());
        assertThat(indexSplits.get(0).fullTextIndexFiles())
                .allMatch(f -> f.indexType().equals(TestFullTextGlobalIndexerFactory.IDENTIFIER));
    }

    @Test
    public void testFullTextSearchFilterOnTextColumnBTreeIsNotMistakenForFullText()
            throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();
        writeDocuments(table, RANKED_DOCUMENTS);
        buildAndCommitIndex(table, RANKED_DOCUMENTS);
        buildAndCommitBTreeIndex(table, RANKED_DOCUMENTS);

        // Equality on the text column is evaluated by its btree, the full-text query by the
        // full-text index; both are on the same column.
        Predicate exact =
                new PredicateBuilder(table.rowType())
                        .equal(1, BinaryString.fromString("paimon lake beta"));
        assertThat(searchWithFilter(table, exact, 10).results()).containsExactly(1L);
    }

    @Test
    public void testFullTextSearchAccumulatesFilters() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();
        writeDocuments(table, RANKED_DOCUMENTS);
        buildAndCommitIndex(table, RANKED_DOCUMENTS);
        buildAndCommitIdBTreeIndex(table, RANKED_DOCUMENTS.length);

        PredicateBuilder builder = new PredicateBuilder(table.rowType());
        // Two withFilter calls are AND-ed, exactly like a single conjunction.
        GlobalIndexResult result =
                table.newFullTextSearchBuilder()
                        .withQuery(TEXT_FIELD_NAME, matchQuery("paimon"))
                        .withLimit(10)
                        .withFilter(builder.greaterOrEqual(0, 2))
                        .withFilter(builder.lessOrEqual(0, 4))
                        .executeLocal();
        assertThat(result.results()).containsExactlyInAnyOrder(2L, 3L, 4L);
    }

    @Test
    public void testFullTextSearchRawPathAppliesFilterWithoutShrinkingCorpus() throws Exception {
        // full-text index covers rows 0-2 only, full-text mode full: rows 3-5 are searched raw.
        // The temporary index is built over all raw rows and the filter is applied as a bitmap.
        Identifier identifier = identifier("full_text_raw_prefilter");
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column(TEXT_FIELD_NAME, DataTypes.STRING())
                        .option(CoreOptions.BUCKET.key(), "-1")
                        .option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true")
                        .option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true")
                        .option(CoreOptions.FULL_TEXT_INDEX_SEARCH_MODE.key(), "full")
                        .build();
        catalog.createTable(identifier, schema, false);
        FileStoreTable table = getTable(identifier);
        writeDocuments(table, RANKED_DOCUMENTS);
        buildAndCommitIndexRange(
                table,
                Arrays.copyOfRange(RANKED_DOCUMENTS, 0, 3),
                Collections.singletonList(table.rowType().getField(TEXT_FIELD_NAME)),
                0);
        buildAndCommitIdBTreeIndex(table, RANKED_DOCUMENTS.length);

        Predicate idFilter = new PredicateBuilder(table.rowType()).greaterOrEqual(0, 4);
        FullTextSearchBuilder builder =
                table.newFullTextSearchBuilder()
                        .withQuery(TEXT_FIELD_NAME, matchQuery("paimon"))
                        .withLimit(10)
                        .withFilter(idFilter);
        FullTextScan.Plan plan = builder.newFullTextScan().scan();
        List<RawFullTextSearchSplit> rawSplits = rawSplits(plan);
        assertThat(rawSplits).hasSize(1);
        assertThat(rawSplits.get(0).rowRanges()).containsExactly(new Range(3, 5));

        assertThat(builder.newFullTextRead().read(plan).results())
                .containsExactlyInAnyOrder(4L, 5L);

        // A filter matching no raw row leaves the raw side empty without failing.
        Predicate none = new PredicateBuilder(table.rowType()).greaterOrEqual(0, 100);
        assertThat(searchWithFilter(table, none, 10).results().isEmpty()).isTrue();
    }

    @Test
    public void testFullTextSearchBuilderWithFilterIsOptionalForImplementations() {
        FullTextSearchBuilder minimal =
                new FullTextSearchBuilder() {
                    @Override
                    public FullTextSearchBuilder withLimit(int limit) {
                        return this;
                    }

                    @Override
                    public FullTextSearchBuilder withQuery(String fieldName, String query) {
                        return this;
                    }

                    @Override
                    public FullTextScan newFullTextScan() {
                        throw new UnsupportedOperationException();
                    }

                    @Override
                    public FullTextRead newFullTextRead() {
                        throw new UnsupportedOperationException();
                    }
                };
        assertThatThrownBy(() -> minimal.withFilter(PredicateBuilder.alwaysTrue()))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining("does not support row filters");
    }

    @ParameterizedTest(name = "scalar-index.search-mode={0}, refine-from-data={1}")
    @CsvSource({"fast, true", "full, true", "fast, false", "full, false"})
    public void testFullTextSearchCandidateOnlyIndexResultsAreNeverRanked(
            String scalarMode, boolean refine) throws Exception {
        // BTree answers contains / endsWith / like with every non-null row (a candidate superset).
        // Ranking that superset lets a non-matching, higher-scoring row take the single slot and
        // the matching row is lost before any engine-side filter can run. With refinement the
        // candidates are verified from the data; without it they are excluded.
        FileStoreTable table =
                createTable("full_text_candidate_only_" + scalarMode + refine, scalarMode, refine);
        writeDocuments(table, RANKED_DOCUMENTS);
        buildAndCommitIndex(table, RANKED_DOCUMENTS);

        PredicateBuilder builder = new PredicateBuilder(table.rowType());
        Predicate containsZeta = builder.contains(1, BinaryString.fromString("zeta"));
        Predicate endsWithZeta = builder.endsWith(1, BinaryString.fromString("zeta"));
        Predicate likeZeta = builder.like(1, BinaryString.fromString("%zeta"));

        // Without a scalar index, full mode evaluates the predicate on the data regardless of
        // the refine option: that read is governed by scalar-index.search-mode.
        if (scalarMode.equals("full")) {
            assertThat(searchWithFilter(table, containsZeta, 1).results()).containsExactly(5L);
        }

        buildAndCommitBTreeIndex(table, RANKED_DOCUMENTS);
        for (Predicate candidateOnly : Arrays.asList(containsZeta, endsWithZeta, likeZeta)) {
            for (int limit : new int[] {1, 10}) {
                RoaringNavigableMap64 rows =
                        searchWithFilter(table, candidateOnly, limit).results();
                if (refine) {
                    assertThat(rows).as("%s limit %s", candidateOnly, limit).containsExactly(5L);
                } else {
                    assertThat(rows).as("%s limit %s", candidateOnly, limit).isEmpty();
                }
            }
        }

        // Exact operators on the same btree stay exact either way.
        assertThat(
                        searchWithFilter(
                                        table,
                                        builder.equal(1, BinaryString.fromString("paimon zeta")),
                                        1)
                                .results())
                .containsExactly(5L);
        assertThat(
                        searchWithFilter(
                                        table,
                                        builder.startsWith(1, BinaryString.fromString("paimon z")),
                                        1)
                                .results())
                .containsExactly(5L);
    }

    @ParameterizedTest
    @ValueSource(strings = {"fast", "full", "detail"})
    public void testFullTextSearchWithExactFMContains(String scalarMode) throws Exception {
        Options options = new Options();
        options.set(FMGlobalIndexOptions.SA_SAMPLE_RATE, 1);
        options.set(FMGlobalIndexOptions.LOCATE_COST_RATIO, 1d);
        FileStoreTable table =
                createTable("full_text_fm_" + scalarMode, scalarMode, false).copy(options.toMap());
        writeDocuments(table, RANKED_DOCUMENTS);
        buildAndCommitIndex(table, RANKED_DOCUMENTS);
        buildAndCommitTextColumnIndex(table, RANKED_DOCUMENTS, FMGlobalIndexerFactory.IDENTIFIER);
        buildAndCommitIdBTreeIndex(table, RANKED_DOCUMENTS.length);

        PredicateBuilder builder = new PredicateBuilder(table.rowType());
        Predicate contains = builder.contains(1, BinaryString.fromString("zeta"));
        Predicate filter = PredicateBuilder.and(builder.greaterOrEqual(0, 0), contains);
        assertThat(searchWithFilter(table, contains, 1).results()).containsExactly(5L);
        assertThat(searchWithFilter(table, filter, 1).results()).containsExactly(5L);

        // A union with BTree candidates on the same column still requires refinement.
        buildAndCommitBTreeIndex(table, RANKED_DOCUMENTS);
        assertThat(searchWithFilter(table, contains, 1).results()).isEmpty();
    }

    @Test
    public void testFullTextSearchWithExactBitmapStringPredicates() throws Exception {
        FileStoreTable table = createTable("full_text_bitmap", "fast", false);
        String[] documents = {"paimon alpha", "paimon zeta"};
        writeDocuments(table, documents);
        buildAndCommitIndex(table, documents);
        buildAndCommitTextColumnIndex(table, documents, BitmapGlobalIndexerFactory.IDENTIFIER);
        // A BTree whose schema is unavailable cannot participate in the union.
        buildAndCommitTextColumnIndex(
                table,
                documents,
                BTreeGlobalIndexerFactory.IDENTIFIER,
                new DataEvolutionIndexSourceMeta(1, Long.MAX_VALUE).serialize());

        PredicateBuilder builder = new PredicateBuilder(table.rowType());
        for (Predicate filter :
                Arrays.asList(
                        builder.contains(1, BinaryString.fromString("zet")),
                        builder.endsWith(1, BinaryString.fromString("zeta")),
                        builder.like(1, BinaryString.fromString("%z_ta")))) {
            assertThat(searchWithFilter(table, filter, 1).results()).containsExactly(1L);
        }

        Predicate withNull =
                PredicateBuilder.and(
                        builder.contains(1, BinaryString.fromString("zet")),
                        builder.contains(1, null));
        assertThat(searchWithFilter(table, withNull, 1).results()).isEmpty();
    }

    @Test
    public void testFullTextSearchWithDisabledContentCache() throws Exception {
        Options options = new Options();
        options.set(FMGlobalIndexOptions.SA_SAMPLE_RATE, 1);
        options.set(FMGlobalIndexOptions.LOCATE_COST_RATIO, 1d);
        FileStoreTable table =
                createTable("full_text_fm_no_cache", "full", false).copy(options.toMap());
        table.setGlobalIndexCache(new GlobalIndexCache(1 << 20, 0));
        writeDocuments(table, RANKED_DOCUMENTS);
        buildAndCommitIndex(table, RANKED_DOCUMENTS);
        buildAndCommitTextColumnIndex(table, RANKED_DOCUMENTS, FMGlobalIndexerFactory.IDENTIFIER);

        // Disabling FM locate leaves full mode to evaluate the filter on the data.
        Predicate filter =
                new PredicateBuilder(table.rowType()).contains(1, BinaryString.fromString("zeta"));
        assertThat(searchWithFilter(table, filter, 1).results()).containsExactly(5L);
    }

    @ParameterizedTest(name = "scalar-index.search-mode={0}")
    @CsvSource({"fast", "full", "detail"})
    public void testFullTextSearchReadsFilterColumnsWhenScalarIndexDeclinesFilter(String scalarMode)
            throws Exception {
        // FM covers the filter column but cannot evaluate equality, so no index decides the
        // rows. Like rows without an index, full and detail decide them from the data.
        FileStoreTable table = createTable("full_text_declined_" + scalarMode, scalarMode, false);
        writeDocuments(table, RANKED_DOCUMENTS);
        buildAndCommitIndex(table, RANKED_DOCUMENTS);
        buildAndCommitTextColumnIndex(table, RANKED_DOCUMENTS, FMGlobalIndexerFactory.IDENTIFIER);

        Predicate filter =
                new PredicateBuilder(table.rowType())
                        .equal(1, BinaryString.fromString("paimon zeta"));
        RoaringNavigableMap64 rows = searchWithFilter(table, filter, 1).results();
        if (scalarMode.equals("fast")) {
            assertThat(rows).isEmpty();
        } else {
            assertThat(rows).containsExactly(5L);
        }
    }

    @ParameterizedTest(name = "scalar-index.search-mode={0}, refine-from-data={1}")
    @CsvSource({"fast, true", "full, true", "fast, false", "full, false"})
    public void testFullTextSearchPartiallyIndexedConjunctionIsNeverRankedAsSuperset(
            String scalarMode, boolean refine) throws Exception {
        // Only `id` is indexed. The evaluator drops the conjunct it cannot evaluate, which makes
        // the index result a superset (every row with id >= 0); ranking that superset would let
        // row 0 take the single slot although only row 5 satisfies the whole predicate.
        FileStoreTable table =
                createTable("full_text_partial_and_" + scalarMode + refine, scalarMode, refine);
        writeDocuments(table, RANKED_DOCUMENTS);
        buildAndCommitIndex(table, RANKED_DOCUMENTS);
        buildAndCommitIdBTreeIndex(table, RANKED_DOCUMENTS.length);

        PredicateBuilder builder = new PredicateBuilder(table.rowType());
        Predicate partiallyIndexed =
                PredicateBuilder.and(
                        builder.greaterOrEqual(0, 0),
                        builder.equal(1, BinaryString.fromString("paimon zeta")));
        for (int limit : new int[] {1, 10}) {
            RoaringNavigableMap64 rows = searchWithFilter(table, partiallyIndexed, limit).results();
            if (refine || scalarMode.equals("full")) {
                // full mode decides rows whose filter column is unindexed from the data anyway
                assertThat(rows).containsExactly(5L);
            } else {
                assertThat(rows).isEmpty();
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"fast", "full", "detail"})
    void testEmptyScalarBranchDoesNotExcludeExactOrMatches(String mode) throws Exception {
        FileStoreTable table = createTable("scalar_empty_or_" + mode, mode, false);
        String[] documents = {"paimon alpha", "paimon beta"};
        writeDocuments(table, documents);
        buildAndCommitIndex(table, documents);
        buildAndCommitIdBTreeIndex(table, documents.length);
        buildAndCommitBTreeIndex(table, documents);
        PredicateBuilder b = new PredicateBuilder(table.rowType());
        Predicate empty = b.equal(0, 8);
        Predicate exact = b.equal(0, 0);
        for (Predicate sibling :
                Arrays.asList(
                        b.equal(1, BinaryString.fromString(documents[1])),
                        b.contains(1, BinaryString.fromString("beta")),
                        b.endsWith(1, BinaryString.fromString("beta")),
                        b.like(1, BinaryString.fromString("%beta")))) {
            for (Predicate dead :
                    Arrays.asList(
                            PredicateBuilder.and(empty, sibling),
                            PredicateBuilder.and(sibling, empty))) {
                for (Predicate filter :
                        Arrays.asList(
                                PredicateBuilder.or(dead, exact),
                                PredicateBuilder.or(exact, dead))) {
                    assertThat(searchWithFilter(table, filter, 1).results()).containsExactly(0L);
                }
            }
        }
        Predicate candidate = b.contains(1, BinaryString.fromString("beta"));
        Predicate live =
                PredicateBuilder.or(PredicateBuilder.and(b.greaterOrEqual(0, 0), candidate), empty);
        FileStoreTable refined =
                table.copy(
                        Collections.singletonMap(
                                CoreOptions.GLOBAL_INDEX_FILTER_REFINE_FROM_DATA.key(), "true"));
        for (Predicate needsRefinement :
                Arrays.asList(
                        live,
                        PredicateBuilder.and(
                                b.greaterOrEqual(1, BinaryString.fromString("a")),
                                b.contains(1, BinaryString.fromString("alpha")).negate().get()))) {
            assertThat(searchWithFilter(table, needsRefinement, 1).results()).isEmpty();
            assertThat(searchWithFilter(refined, needsRefinement, 1).results()).containsExactly(1L);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"fast", "full", "detail"})
    void testDeclinedRangeBoundIsRefinedBeforeRanking(String mode) throws Exception {
        FileStoreTable table = createTable("scalar_range_bound_" + mode, mode, true);
        String[] documents = {"paimon lake paimon lake", "paimon beta", "paimon gamma"};
        writeDocuments(table, documents);
        buildAndCommitIndex(table, documents);
        buildAndCommitBTreeIndex(table, documents);
        long budget = buildAndCommitIdBitmapIndex(table);
        table =
                table.copy(
                        Collections.singletonMap(
                                "bitmap-index.fallback-scan-max-size", budget + " b"));
        PredicateBuilder b = new PredicateBuilder(table.rowType());
        Predicate range = PredicateBuilder.and(b.greaterOrEqual(0, 1), b.lessOrEqual(0, 1));
        Predicate empty =
                PredicateBuilder.and(b.equal(0, 8), b.contains(1, BinaryString.fromString("beta")));
        assertThat(searchWithFilter(table, PredicateBuilder.or(range, empty), 1).results())
                .containsExactly(1L);
    }

    @ParameterizedTest
    @ValueSource(strings = {"fast", "full", "detail"})
    void testOrBranchOutsideRankingRange(String mode) throws Exception {
        FileStoreTable table = createTable("scalar_or_outside_" + mode, mode, false);
        String[] documents = {"paimon alpha", "paimon beta"};
        writeDocuments(table, documents);
        buildAndCommitIndexRange(
                table,
                new String[] {documents[0]},
                Collections.singletonList(table.rowType().getField(TEXT_FIELD_NAME)),
                0);
        buildAndCommitIdBTreeIndex(table, documents.length);
        buildAndCommitBTreeIndex(table, documents);
        PredicateBuilder b = new PredicateBuilder(table.rowType());
        Predicate outside =
                PredicateBuilder.and(b.equal(0, 1), b.contains(1, BinaryString.fromString("beta")));
        for (Predicate filter :
                Arrays.asList(
                        PredicateBuilder.or(outside, b.equal(0, 0)),
                        PredicateBuilder.or(b.equal(0, 0), outside))) {
            assertThat(searchWithFilter(table, filter, 1).results()).containsExactly(0L);
        }
    }

    @ParameterizedTest
    @CsvSource({
        "fast,false",
        "full,false",
        "detail,false",
        "fast,true",
        "full,true",
        "detail,true"
    })
    void testDeclinedIndexOutsideRankingRowsDoesNotExcludeExactMatch(String mode, boolean deleted)
            throws Exception {
        FileStoreTable table = createTable("outside_declined_" + mode + deleted, mode, false, true);
        String[] documents = {"paimon alpha", "paimon beta", "paimon gamma"};
        writeDocuments(table, documents);
        if (deleted) {
            buildAndCommitIndex(table, documents);
        } else {
            buildAndCommitIndexRange(
                    table,
                    new String[] {documents[0]},
                    Collections.singletonList(table.rowType().getField(TEXT_FIELD_NAME)),
                    0);
        }
        DataField id = table.rowType().getField("id");
        List<IndexFileMeta> files = new ArrayList<>();
        for (int row : new int[] {0, 1, 2}) {
            String type = row == 0 ? "btree" : "bitmap";
            Range range = row == 0 ? new Range(0, 0) : new Range(1, 2);
            GlobalIndexSingleColumnWriter writer =
                    (GlobalIndexSingleColumnWriter)
                            GlobalIndexBuilderUtils.createIndexWriter(
                                    table,
                                    type,
                                    Collections.singletonList(id),
                                    table.coreOptions().toConfiguration());
            writer.write(row, row - range.from);
            files.addAll(
                    GlobalIndexBuilderUtils.toIndexFileMetas(
                            table.fileIO(),
                            table.coreOptions(),
                            range,
                            id.id(),
                            type,
                            writer.finish()));
        }
        try (BatchTableCommit commit = table.newBatchWriteBuilder().newCommit()) {
            commit.commit(
                    Collections.singletonList(
                            new CommitMessageImpl(
                                    BinaryRow.EMPTY_ROW,
                                    0,
                                    null,
                                    DataIncrement.indexIncrement(files),
                                    CompactIncrement.emptyIncrement())));
        }
        table = table.copy(Collections.singletonMap("bitmap-index.fallback-scan-max-size", "0 b"));
        PredicateBuilder b = new PredicateBuilder(table.rowType());
        try (DataEvolutionGlobalIndexScanner scanner =
                DataEvolutionGlobalIndexScanner.createForScalarFilters(
                                table,
                                table.latestSnapshot().get(),
                                null,
                                files,
                                table.coreOptions().scalarPrefilterSearchMode())
                        .get()) {
            assertThat(scanner.scanWithCoverage(b.equal(0, 2)).get().result().results())
                    .containsExactly(2L);
            for (int row : new int[] {0, 1, 2, 0}) {
                RoaringNavigableMap64 mask =
                        GlobalIndexResult.fromRange(new Range(row, row)).results();
                assertThat(scanner.scanWithCoverage(b.equal(0, row), mask).get().result().results())
                        .containsExactly((long) row);
            }
        }
        if (deleted) {
            commitDeletionVectors(table, 1L, 2L);
        }
        Predicate exact = b.equal(0, 0);
        Predicate range = PredicateBuilder.and(b.greaterOrEqual(0, 1), b.lessOrEqual(0, 1));
        assertThat(searchWithFilter(table, exact, 1).results()).containsExactly(0L);
        for (Predicate filter :
                Arrays.asList(
                        PredicateBuilder.or(range, exact), PredicateBuilder.or(exact, range))) {
            assertThat(searchWithFilter(table, filter, 1).results()).containsExactly(0L);
        }
    }

    private GlobalIndexResult searchWithFilter(
            FileStoreTable table, @Nullable Predicate filter, int limit) {
        FullTextSearchBuilder builder =
                table.newFullTextSearchBuilder()
                        .withQuery(TEXT_FIELD_NAME, matchQuery("paimon lake"))
                        .withLimit(limit);
        if (filter != null) {
            builder.withFilter(filter);
        }
        return builder.executeLocal();
    }

    private FileStoreTable createTable(String name, String scalarSearchMode) throws Exception {
        return createTable(name, scalarSearchMode, true);
    }

    private FileStoreTable createTable(String name, String scalarSearchMode, boolean refine)
            throws Exception {
        return createTable(name, scalarSearchMode, refine, false);
    }

    private FileStoreTable createTable(
            String name, String scalarSearchMode, boolean refine, boolean deletionVectors)
            throws Exception {
        Identifier identifier = identifier(name);
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column(TEXT_FIELD_NAME, DataTypes.STRING())
                        .option(CoreOptions.BUCKET.key(), "-1")
                        .option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true")
                        .option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true")
                        .option(
                                CoreOptions.DELETION_VECTORS_ENABLED.key(),
                                Boolean.toString(deletionVectors))
                        .option(CoreOptions.SCALAR_INDEX_SEARCH_MODE.key(), scalarSearchMode)
                        .option(
                                CoreOptions.GLOBAL_INDEX_FILTER_REFINE_FROM_DATA.key(),
                                Boolean.toString(refine))
                        .build();
        catalog.createTable(identifier, schema, false);
        return getTable(identifier);
    }

    private static List<IndexFullTextSearchSplit> indexSplits(FullTextScan.Plan plan) {
        List<IndexFullTextSearchSplit> splits = new ArrayList<>();
        for (FullTextSearchSplit split : plan.splits()) {
            if (split instanceof IndexFullTextSearchSplit) {
                splits.add((IndexFullTextSearchSplit) split);
            }
        }
        return splits;
    }

    private static List<RawFullTextSearchSplit> rawSplits(FullTextScan.Plan plan) {
        List<RawFullTextSearchSplit> splits = new ArrayList<>();
        for (FullTextSearchSplit split : plan.splits()) {
            if (split instanceof RawFullTextSearchSplit) {
                splits.add((RawFullTextSearchSplit) split);
            }
        }
        return splits;
    }

    @Test
    public void testFullTextSearchMultiTermQuery() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();

        String[] documents = {
            "Apache Paimon lake format",
            "Paimon full-text search support",
            "full-text search in Apache Paimon",
            "Vector search capabilities",
        };

        writeDocuments(table, documents);
        buildAndCommitIndex(table, documents);

        // Query "Paimon search" - row 2 matches both terms, rows 1 matches both, row 0 matches one
        GlobalIndexResult result =
                table.newFullTextSearchBuilder()
                        .withQuery(TEXT_FIELD_NAME, matchQuery("Paimon search"))
                        .withLimit(2)
                        .executeLocal();

        assertThat(result).isInstanceOf(ScoredGlobalIndexResult.class);
        assertThat(result.results().isEmpty()).isFalse();

        ReadBuilder readBuilder = table.newReadBuilder();
        TableScan.Plan plan = readBuilder.newScan().withGlobalIndexResult(result).plan();
        List<Integer> ids = new ArrayList<>();
        try (RecordReader<InternalRow> reader = readBuilder.newRead().createReader(plan)) {
            reader.forEachRemaining(row -> ids.add(row.getInt(0)));
        }

        assertThat(ids).hasSize(2);
        // Rows 1 and 2 contain both "Paimon" and "search"
        assertThat(ids).contains(1, 2);
    }

    @Test
    public void testStructuredFullTextSearchPhraseAndBooleanQuery() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();

        String[] documents = {
            "Apache Paimon lake format",
            "Paimon full-text search support",
            "full-text search in Apache Paimon",
            "Vector search capabilities",
        };

        writeDocuments(table, documents);
        buildAndCommitIndex(table, documents);

        GlobalIndexResult phraseResult =
                table.newFullTextSearchBuilder()
                        .withQuery(TEXT_FIELD_NAME, phraseQuery("full-text search"))
                        .withLimit(10)
                        .executeLocal();

        assertThat(readIds(table, phraseResult)).containsExactlyInAnyOrder(1, 2);

        GlobalIndexResult booleanResult =
                table.newFullTextSearchBuilder()
                        .withQuery(
                                TEXT_FIELD_NAME,
                                booleanMustShouldNotQuery("Paimon", "search", "Vector"))
                        .withLimit(10)
                        .executeLocal();

        // Native boolean search treats should clauses as optional when must clauses exist.
        assertThat(readIds(table, booleanResult)).containsExactlyInAnyOrder(0, 1, 2);
    }

    @Test
    public void testCompoundFullTextSearchUsesFullLeafCandidatesBeforeFinalTopK() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();

        String[] documents = {"paimon vector", "paimon", "paimon", "paimon", "paimon", "paimon"};

        writeDocuments(table, documents);
        buildAndCommitIndex(table, documents);

        ScoredGlobalIndexResult result =
                (ScoredGlobalIndexResult)
                        table.newFullTextSearchBuilder()
                                .withQuery(TEXT_FIELD_NAME, boostQuery("paimon", "vector", 0.1f))
                                .withLimit(3)
                                .executeLocal();

        assertThat(readIds(table, result)).doesNotContain(0);
    }

    @Test
    public void testFullTextSearchEmptyResult() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();

        // Write data but no index - should return empty result
        String[] documents = {"hello world", "foo bar"};
        writeDocuments(table, documents);

        GlobalIndexResult result =
                table.newFullTextSearchBuilder()
                        .withQuery(TEXT_FIELD_NAME, matchQuery("nonexistent"))
                        .withLimit(1)
                        .executeLocal();

        assertThat(result.results().isEmpty()).isTrue();
    }

    @Test
    public void testFullTextSearchTopKLimit() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();

        String[] documents = new String[20];
        for (int i = 0; i < 20; i++) {
            documents[i] = "document number " + i + " with common keyword";
        }

        writeDocuments(table, documents);
        buildAndCommitIndex(table, documents);

        // Search with limit=5
        GlobalIndexResult result =
                table.newFullTextSearchBuilder()
                        .withQuery(TEXT_FIELD_NAME, matchQuery("keyword"))
                        .withLimit(5)
                        .executeLocal();

        ReadBuilder readBuilder = table.newReadBuilder();
        TableScan.Plan plan = readBuilder.newScan().withGlobalIndexResult(result).plan();
        List<Integer> ids = new ArrayList<>();
        try (RecordReader<InternalRow> reader = readBuilder.newRead().createReader(plan)) {
            reader.forEachRemaining(row -> ids.add(row.getInt(0)));
        }

        assertThat(ids.size()).isLessThanOrEqualTo(5);
    }

    @Test
    public void testFullTextSearchRequestsOnlyLimitCandidatesPerSplit() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();
        writeDocuments(table, RANKED_DOCUMENTS);
        List<DataField> textFields =
                Collections.singletonList(table.rowType().getField(TEXT_FIELD_NAME));
        buildAndCommitIndexRange(table, Arrays.copyOfRange(RANKED_DOCUMENTS, 0, 3), textFields, 0);
        buildAndCommitIndexRange(table, Arrays.copyOfRange(RANKED_DOCUMENTS, 3, 6), textFields, 3);

        TestFullTextGlobalIndexReader.REQUESTED_LIMITS.clear();
        GlobalIndexResult result =
                table.newFullTextSearchBuilder()
                        .withQuery(TEXT_FIELD_NAME, matchQuery("paimon"))
                        .withLimit(2)
                        .executeLocal();

        // Each of the two splits (3 rows each) is asked for the user limit, not its row count.
        assertThat(TestFullTextGlobalIndexReader.REQUESTED_LIMITS).containsExactly(2, 2);
        assertThat(result.results()).hasSize(2);
    }

    @Test
    public void testFullTextSearchMergesPerSplitTopKIntoGlobalTopK() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();
        // Split 1 (rows 0-2) holds only 0.5-scored matches; split 2 (rows 3-5) holds the two
        // 1.0-scored matches plus one 0.5. A global top-2 must come entirely from split 2.
        String[] documents = {
            "paimon alpha", "paimon beta", "paimon gamma",
            "paimon lake delta", "paimon lake epsilon", "paimon zeta"
        };
        writeDocuments(table, documents);
        List<DataField> textFields =
                Collections.singletonList(table.rowType().getField(TEXT_FIELD_NAME));
        buildAndCommitIndexRange(table, Arrays.copyOfRange(documents, 0, 3), textFields, 0);
        buildAndCommitIndexRange(table, Arrays.copyOfRange(documents, 3, 6), textFields, 3);

        ScoredGlobalIndexResult top2 =
                (ScoredGlobalIndexResult)
                        table.newFullTextSearchBuilder()
                                .withQuery(TEXT_FIELD_NAME, matchQuery("paimon lake"))
                                .withLimit(2)
                                .executeLocal();
        assertThat(top2.results()).containsExactlyInAnyOrder(3L, 4L);

        ScoredGlobalIndexResult top1 =
                (ScoredGlobalIndexResult)
                        table.newFullTextSearchBuilder()
                                .withQuery(TEXT_FIELD_NAME, matchQuery("paimon lake"))
                                .withLimit(1)
                                .executeLocal();
        assertThat(top1.results()).hasSize(1);
        assertThat(top1.results()).isSubsetOf(3L, 4L);

        // A larger limit still ranks the 1.0 rows first and fills up with 0.5 rows.
        ScoredGlobalIndexResult top4 =
                (ScoredGlobalIndexResult)
                        table.newFullTextSearchBuilder()
                                .withQuery(TEXT_FIELD_NAME, matchQuery("paimon lake"))
                                .withLimit(4)
                                .executeLocal();
        assertThat(top4.results()).hasSize(4);
        assertThat(top4.results()).contains(3L, 4L);
        for (long rowId : top4.results()) {
            assertThat(top4.scoreGetter().score(rowId)).isGreaterThanOrEqualTo(0.5f);
        }
    }

    @Test
    public void testFullTextSearchWithMultipleIndexFiles() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();

        String[] allDocuments = {
            "Apache Paimon lake format", // row 0
            "Paimon supports streaming", // row 1
            "batch processing engine", // row 2
            "Paimon full-text search", // row 3
            "vector similarity search", // row 4
            "Paimon ACID transactions" // row 5
        };

        writeDocuments(table, allDocuments);

        // Build two separate index files covering different row ranges
        buildAndCommitMultipleIndexFiles(table, allDocuments);

        // Query "Paimon" - results should span across both index files
        GlobalIndexResult result =
                table.newFullTextSearchBuilder()
                        .withQuery(TEXT_FIELD_NAME, matchQuery("Paimon"))
                        .withLimit(4)
                        .executeLocal();

        assertThat(result).isInstanceOf(ScoredGlobalIndexResult.class);
        assertThat(result.results().isEmpty()).isFalse();

        ReadBuilder readBuilder = table.newReadBuilder();
        TableScan.Plan plan = readBuilder.newScan().withGlobalIndexResult(result).plan();
        List<Integer> ids = new ArrayList<>();
        try (RecordReader<InternalRow> reader = readBuilder.newRead().createReader(plan)) {
            reader.forEachRemaining(row -> ids.add(row.getInt(0)));
        }

        assertThat(ids).isNotEmpty();
        // Rows 0,1 are in first index file, rows 3,5 are in second
        assertThat(ids).containsAnyOf(0, 1);
        assertThat(ids).containsAnyOf(3, 5);
    }

    @Test
    public void testFullTextSearchIgnoresOtherIndexTypesOnSameColumn() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();

        String[] documents = {"Apache Paimon lake format", "vector search"};

        writeDocuments(table, documents);
        buildAndCommitIndex(table, documents);
        buildAndCommitBTreeIndex(table, documents);

        GlobalIndexResult result =
                table.newFullTextSearchBuilder()
                        .withQuery(TEXT_FIELD_NAME, matchQuery("Paimon"))
                        .withLimit(10)
                        .executeLocal();

        assertThat(readIds(table, result)).containsExactly(0);
    }

    @Test
    public void testFullTextSearchNoMatchingDocuments() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();

        String[] documents = {
            "Apache Paimon lake format", "streaming batch processing", "ACID transactions support"
        };

        writeDocuments(table, documents);
        buildAndCommitIndex(table, documents);

        // Query a term that doesn't exist in any document
        GlobalIndexResult result =
                table.newFullTextSearchBuilder()
                        .withQuery(TEXT_FIELD_NAME, matchQuery("nonexistent"))
                        .withLimit(3)
                        .executeLocal();

        assertThat(result.results().isEmpty()).isTrue();
    }

    @Test
    public void testFullTextSearchCaseInsensitive() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();

        String[] documents = {
            "Apache PAIMON Lake Format", "paimon supports search", "Paimon Is Great"
        };

        writeDocuments(table, documents);
        buildAndCommitIndex(table, documents);

        // Query lowercase "paimon" should match all three (case-insensitive)
        GlobalIndexResult result =
                table.newFullTextSearchBuilder()
                        .withQuery(TEXT_FIELD_NAME, matchQuery("paimon"))
                        .withLimit(3)
                        .executeLocal();

        assertThat(result).isInstanceOf(ScoredGlobalIndexResult.class);

        ReadBuilder readBuilder = table.newReadBuilder();
        TableScan.Plan plan = readBuilder.newScan().withGlobalIndexResult(result).plan();
        List<Integer> ids = new ArrayList<>();
        try (RecordReader<InternalRow> reader = readBuilder.newRead().createReader(plan)) {
            reader.forEachRemaining(row -> ids.add(row.getInt(0)));
        }

        assertThat(ids).hasSize(3);
        assertThat(ids).contains(0, 1, 2);
    }

    @Test
    public void testFullTextSearchServesTextColumnAsExtraField() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();

        String[] documents = {"Apache Paimon", "vector search"};
        writeDocuments(table, documents);
        // Multi-column index: primary is "id", the text column is an EXTRA field. Full-text search
        // on the extra text column is served (matched via extraFieldIds).
        buildAndCommitIndexWithFields(
                table,
                documents,
                Arrays.asList(
                        table.rowType().getField("id"), table.rowType().getField(TEXT_FIELD_NAME)));

        FullTextSearchBuilder searchBuilder =
                table.newFullTextSearchBuilder()
                        .withQuery(TEXT_FIELD_NAME, matchQuery("Paimon"))
                        .withLimit(2);

        assertThat(searchBuilder.newFullTextScan().scan().splits()).isNotEmpty();
        assertThat(searchBuilder.executeLocal().results().isEmpty()).isFalse();
    }

    @Test
    public void testFullTextSearchPrefersDedicatedIndexOverExtraFieldCoverage() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();

        String[] documents = {"Apache Paimon", "vector search"};
        writeDocuments(table, documents);

        // Two full-text-capable indexes cover the same text column over the same row range:
        //  (a) a dedicated full-text index whose PRIMARY field is the text column, and
        //  (b) a multi-column index whose primary is "id" and carries the text column as an EXTRA
        //      field.
        // These are different index definitions and must not be merged into one reader input; the
        // dedicated index (a) takes precedence, so each split carries a single index file.
        buildAndCommitIndex(table, documents); // (a) primary = content
        buildAndCommitIndexWithFields(
                table,
                documents,
                Arrays.asList(
                        table.rowType().getField("id"),
                        table.rowType().getField(TEXT_FIELD_NAME))); // (b) content as extra

        FullTextSearchBuilder searchBuilder =
                table.newFullTextSearchBuilder()
                        .withQuery(TEXT_FIELD_NAME, matchQuery("Paimon"))
                        .withLimit(2);

        List<FullTextSearchSplit> splits = searchBuilder.newFullTextScan().scan().splits();
        assertThat(splits).isNotEmpty();
        int textFieldId = table.rowType().getField(TEXT_FIELD_NAME).id();
        for (FullTextSearchSplit split : splits) {
            IndexFullTextSearchSplit indexSplit = (IndexFullTextSearchSplit) split;
            // Files from different index definitions are never merged into one split ...
            assertThat(indexSplit.fullTextIndexFiles()).hasSize(1);
            // ... and the chosen definition is the dedicated one (text column is its primary
            // field).
            assertThat(indexSplit.fullTextIndexFiles().get(0).globalIndexMeta().indexFieldId())
                    .isEqualTo(textFieldId);
        }
        assertThat(searchBuilder.executeLocal().results().isEmpty()).isFalse();
    }

    @Test
    public void testFullTextSearchKeepsRangeCoveredOnlyByExtraFieldIndex() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();

        String[] documents = {"paimon lake", "vector search", "paimon engine", "streaming"};
        writeDocuments(table, documents);

        // Two index definitions cover DIFFERENT row ranges of the same text column:
        //  - a dedicated full-text index (primary field = content) over rows [0, 1], and
        //  - a multi-column index (primary = id, content as an extra field) over rows [2, 3].
        // Per-column selection would keep only the dedicated identity and drop the extra-field
        // index's [2, 3] file, while raw coverage (computed from all index files) still treats
        // [2, 3] as indexed, so row 2 ("paimon engine") would be silently unsearchable. Per-range
        // selection must keep both ranges searchable.
        buildAndCommitIndexRange(
                table,
                new String[] {"paimon lake", "vector search"},
                Collections.singletonList(table.rowType().getField(TEXT_FIELD_NAME)),
                0);
        buildAndCommitIndexRange(
                table,
                new String[] {"paimon engine", "streaming"},
                Arrays.asList(
                        table.rowType().getField("id"), table.rowType().getField(TEXT_FIELD_NAME)),
                2);

        GlobalIndexResult result =
                table.newFullTextSearchBuilder()
                        .withQuery(TEXT_FIELD_NAME, matchQuery("paimon"))
                        .withLimit(10)
                        .executeLocal();

        // Row 0 is served by the dedicated index over [0,1]; row 2 by the extra-field index over
        // [2,3]. Neither range may be dropped.
        assertThat(readIds(table, result)).containsExactlyInAnyOrder(0, 2);
    }

    @Test
    public void testFullTextSearchAssignsOverlappingRangesOnlyOnce() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();

        String[] documents = {"needle zero", "other", "needle two", "needle three"};
        writeDocuments(table, documents);

        // The dedicated index covers [0, 2], while an index carrying content as an extra field
        // covers [2, 3]. Row 2 is in both physical files, but must be assigned only to the
        // dedicated index. The second file is still read with its physical [2, 3] offset and an
        // include mask for its assigned tail [3, 3].
        buildAndCommitIndexRange(
                table,
                new String[] {documents[0], documents[1], documents[2]},
                Collections.singletonList(table.rowType().getField(TEXT_FIELD_NAME)),
                0);
        buildAndCommitIndexRange(
                table,
                new String[] {documents[2], documents[3]},
                Arrays.asList(
                        table.rowType().getField("id"), table.rowType().getField(TEXT_FIELD_NAME)),
                2);

        FullTextSearchBuilder searchBuilder =
                table.newFullTextSearchBuilder()
                        .withQuery(TEXT_FIELD_NAME, matchQuery("needle"))
                        .withLimit(10);
        List<IndexFullTextSearchSplit> indexSplits = new ArrayList<>();
        for (FullTextSearchSplit split : searchBuilder.newFullTextScan().scan().splits()) {
            indexSplits.add((IndexFullTextSearchSplit) split);
        }

        assertThat(indexSplits).hasSize(2);
        assertThat(indexSplits.get(0).rowRangeStart()).isEqualTo(0);
        assertThat(indexSplits.get(0).rowRangeEnd()).isEqualTo(2);
        assertThat(indexSplits.get(0).searchRowRanges()).containsExactly(new Range(0, 2));
        assertThat(indexSplits.get(1).rowRangeStart()).isEqualTo(2);
        assertThat(indexSplits.get(1).rowRangeEnd()).isEqualTo(3);
        assertThat(indexSplits.get(1).searchRowRanges()).containsExactly(new Range(3, 3));

        assertThat(readIds(table, searchBuilder.executeLocal())).containsExactlyInAnyOrder(0, 2, 3);
    }

    @Test
    public void testFullTextIndexIdentityPreservesExtraFieldOrder() {
        IndexFileMeta titleThenBody =
                new IndexFileMeta(
                        TestFullTextGlobalIndexerFactory.IDENTIFIER,
                        "title-body",
                        1,
                        2,
                        new GlobalIndexMeta(0, 1, 0, new int[] {1, 2}, null),
                        null);
        IndexFileMeta bodyThenTitle =
                new IndexFileMeta(
                        TestFullTextGlobalIndexerFactory.IDENTIFIER,
                        "body-title",
                        1,
                        2,
                        new GlobalIndexMeta(0, 1, 0, new int[] {2, 1}, null),
                        null);

        // The reader's projected row layout follows this order, so these are different index
        // definitions even though they contain the same field-id set.
        assertThat(DataEvolutionFullTextScan.sameIndexIdentity(titleThenBody, bodyThenTitle))
                .isFalse();
    }

    @Test
    public void testFullTextSearchSkipsIndexNotCoveringTextColumn() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();

        String[] documents = {"Apache Paimon", "vector search"};
        writeDocuments(table, documents);
        // The index covers only "id" — the text column is neither the primary nor an extra field —
        // so full-text search on the text column finds no index and returns empty.
        buildAndCommitIndexWithFields(
                table, documents, Arrays.asList(table.rowType().getField("id")));

        FullTextSearchBuilder searchBuilder =
                table.newFullTextSearchBuilder()
                        .withQuery(TEXT_FIELD_NAME, matchQuery("Paimon"))
                        .withLimit(2);

        FullTextScan.Plan plan = searchBuilder.newFullTextScan().scan();
        assertThat(plan.splits()).isEmpty();
        assertThat(searchBuilder.executeLocal().results().isEmpty()).isTrue();
    }

    @Test
    public void testDataEvolutionFullTextScanReadsSourceBackedIndex() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();

        String[] documents = {"Apache Paimon", "vector search"};
        writeDocuments(table, documents);
        buildAndCommitSourceBackedIndex(table, documents);

        FullTextSearchBuilder searchBuilder =
                table.newFullTextSearchBuilder()
                        .withQuery(TEXT_FIELD_NAME, matchQuery("Paimon"))
                        .withLimit(2);
        FullTextScan.Plan plan = searchBuilder.newFullTextScan().scan();

        assertThat(plan.splits()).hasSize(1);
        assertThat(searchBuilder.executeLocal().results().toRangeList())
                .containsExactly(new Range(0, 0));
    }

    @Test
    public void testFullTextSearchSplitSerialization() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();

        String[] documents = {"Apache Paimon", "full-text search"};
        writeDocuments(table, documents);
        buildAndCommitIndex(table, documents);
        buildAndCommitIdBTreeIndex(table, documents.length);

        FullTextScan.Plan plan =
                table.newFullTextSearchBuilder()
                        .withQuery(TEXT_FIELD_NAME, matchQuery("Paimon"))
                        .withLimit(2)
                        .withFilter(new PredicateBuilder(table.rowType()).greaterOrEqual(0, 0))
                        .newFullTextScan()
                        .scan();

        assertThat(plan.splits()).hasSize(1);
        IndexFullTextSearchSplit original = (IndexFullTextSearchSplit) plan.splits().get(0);

        ByteArrayOutputStream bos = new ByteArrayOutputStream();
        try (ObjectOutputStream out = new ObjectOutputStream(bos)) {
            out.writeObject(original);
        }

        IndexFullTextSearchSplit deserialized;
        try (ObjectInputStream in =
                new ObjectInputStream(new ByteArrayInputStream(bos.toByteArray()))) {
            deserialized = (IndexFullTextSearchSplit) in.readObject();
        }

        assertThat(deserialized.columnName()).isEqualTo(original.columnName());
        assertThat(deserialized.rowRangeStart()).isEqualTo(original.rowRangeStart());
        assertThat(deserialized.rowRangeEnd()).isEqualTo(original.rowRangeEnd());
        assertThat(deserialized.searchRowRanges()).isEqualTo(original.searchRowRanges());
        assertThat(deserialized.fullTextIndexFiles()).hasSize(original.fullTextIndexFiles().size());
        for (int i = 0; i < original.fullTextIndexFiles().size(); i++) {
            assertThat(deserialized.fullTextIndexFiles().get(i).fileName())
                    .isEqualTo(original.fullTextIndexFiles().get(i).fileName());
        }
        assertThat(original.scalarIndexFiles()).hasSize(1);
        assertThat(deserialized.scalarIndexFiles()).isEqualTo(original.scalarIndexFiles());
        assertThat(deserialized).isEqualTo(original);

        RawFullTextSearchSplit rawOriginal =
                new RawFullTextSearchSplit(Collections.singletonList(new Range(2, 3)));
        bos = new ByteArrayOutputStream();
        try (ObjectOutputStream out = new ObjectOutputStream(bos)) {
            out.writeObject(rawOriginal);
        }

        RawFullTextSearchSplit rawDeserialized;
        try (ObjectInputStream in =
                new ObjectInputStream(new ByteArrayInputStream(bos.toByteArray()))) {
            rawDeserialized = (RawFullTextSearchSplit) in.readObject();
        }

        assertThat(rawDeserialized.rowRanges()).isEqualTo(rawOriginal.rowRanges());
        assertThat(rawDeserialized).isEqualTo(rawOriginal);
    }

    // ====================== Helper methods ======================

    private static String matchQuery(String terms) {
        return "{\"match\":{\"query\":\"" + terms + "\"}}";
    }

    private static String phraseQuery(String terms) {
        return "{\"match_phrase\":{\"query\":\"" + terms + "\"}}";
    }

    private static String booleanMustShouldNotQuery(String must, String should, String mustNot) {
        return "{\"boolean\":{\"queries\":["
                + "[\"Must\","
                + matchQuery(must)
                + "],"
                + "[\"Should\","
                + matchQuery(should)
                + "],"
                + "[\"MustNot\","
                + matchQuery(mustNot)
                + "]]}}";
    }

    private static String boostQuery(String positive, String negative, float negativeBoost) {
        return "{\"boost\":{\"positive\":"
                + matchQuery(positive)
                + ",\"negative\":"
                + matchQuery(negative)
                + ",\"negative_boost\":"
                + negativeBoost
                + "}}";
    }

    private void writeDocuments(FileStoreTable table, String[] documents) throws Exception {
        BatchWriteBuilder writeBuilder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = writeBuilder.newWrite();
                BatchTableCommit commit = writeBuilder.newCommit()) {
            for (int i = 0; i < documents.length; i++) {
                write.write(GenericRow.of(i, BinaryString.fromString(documents[i])));
            }
            commit.commit(write.prepareCommit());
        }
    }

    private void writePartitionedDocuments(FileStoreTable table, int partition, String[] documents)
            throws Exception {
        BatchWriteBuilder writeBuilder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = writeBuilder.newWrite();
                BatchTableCommit commit = writeBuilder.newCommit()) {
            for (int i = 0; i < documents.length; i++) {
                write.write(GenericRow.of(partition, i, BinaryString.fromString(documents[i])));
            }
            commit.commit(write.prepareCommit());
        }
    }

    private void buildAndCommitIndex(FileStoreTable table, String[] documents) throws Exception {
        buildAndCommitIndexWithFields(
                table,
                documents,
                Collections.singletonList(table.rowType().getField(TEXT_FIELD_NAME)));
    }

    private void buildAndCommitIndexWithFields(
            FileStoreTable table, String[] documents, List<DataField> indexFields)
            throws Exception {
        Options options = table.coreOptions().toConfiguration();
        DataField textField = table.rowType().getField(TEXT_FIELD_NAME);

        GlobalIndexSingleColumnWriter writer =
                (GlobalIndexSingleColumnWriter)
                        GlobalIndexBuilderUtils.createIndexWriter(
                                table,
                                TestFullTextGlobalIndexerFactory.IDENTIFIER,
                                Collections.singletonList(textField),
                                options);
        for (int i = 0; i < documents.length; i++) {
            writer.write(documents[i], i);
        }
        List<ResultEntry> entries = writer.finish();

        Range rowRange = new Range(0, documents.length - 1);
        List<IndexFileMeta> indexFiles =
                GlobalIndexBuilderUtils.toIndexFileMetas(
                        table.fileIO(),
                        table.coreOptions(),
                        rowRange,
                        indexFields,
                        TestFullTextGlobalIndexerFactory.IDENTIFIER,
                        entries,
                        null);

        DataIncrement dataIncrement = DataIncrement.indexIncrement(indexFiles);
        CommitMessage message =
                new CommitMessageImpl(
                        BinaryRow.EMPTY_ROW,
                        0,
                        null,
                        dataIncrement,
                        CompactIncrement.emptyIncrement());
        try (BatchTableCommit commit = table.newBatchWriteBuilder().newCommit()) {
            commit.commit(Collections.singletonList(message));
        }
    }

    private void buildAndCommitSourceBackedIndex(FileStoreTable table, String[] documents)
            throws Exception {
        Options options = table.coreOptions().toConfiguration();
        DataField textField = table.rowType().getField(TEXT_FIELD_NAME);
        GlobalIndexSingleColumnWriter writer =
                (GlobalIndexSingleColumnWriter)
                        GlobalIndexBuilderUtils.createIndexWriter(
                                table,
                                TestFullTextGlobalIndexerFactory.IDENTIFIER,
                                Collections.singletonList(textField),
                                options);
        for (int i = 0; i < documents.length; i++) {
            writer.write(documents[i], i);
        }

        List<IndexFileMeta> indexFiles =
                GlobalIndexBuilderUtils.toIndexFileMetas(
                        table.fileIO(),
                        table.coreOptions(),
                        new Range(0, documents.length - 1),
                        Collections.singletonList(textField),
                        TestFullTextGlobalIndexerFactory.IDENTIFIER,
                        writer.finish(),
                        null);
        byte[] sourceMeta =
                new PrimaryKeyIndexSourceMeta(
                                1, new PrimaryKeyIndexSourceFile("data-file", documents.length))
                        .serialize();
        List<IndexFileMeta> sourceBackedFiles = new ArrayList<>();
        for (IndexFileMeta indexFile : indexFiles) {
            GlobalIndexMeta meta = indexFile.globalIndexMeta();
            sourceBackedFiles.add(
                    new IndexFileMeta(
                            indexFile.indexType(),
                            indexFile.fileName(),
                            indexFile.fileSize(),
                            indexFile.rowCount(),
                            new GlobalIndexMeta(
                                    meta.rowRangeStart(),
                                    meta.rowRangeEnd(),
                                    meta.indexFieldId(),
                                    meta.extraFieldIds(),
                                    meta.indexMeta(),
                                    sourceMeta),
                            indexFile.externalPath()));
        }

        CommitMessage message =
                new CommitMessageImpl(
                        BinaryRow.EMPTY_ROW,
                        0,
                        null,
                        DataIncrement.indexIncrement(sourceBackedFiles),
                        CompactIncrement.emptyIncrement());
        try (BatchTableCommit commit = table.newBatchWriteBuilder().newCommit()) {
            commit.commit(Collections.singletonList(message));
        }
    }

    /**
     * Builds and commits a single full-text index file covering rows [rowStart, rowStart+N-1].
     * {@code indexFields} determines the index identity (primary = first field, the rest are extra
     * fields), letting a test place different index definitions over different row ranges.
     */
    private void buildAndCommitIndexRange(
            FileStoreTable table, String[] documents, List<DataField> indexFields, int rowStart)
            throws Exception {
        Options options = table.coreOptions().toConfiguration();
        DataField textField = table.rowType().getField(TEXT_FIELD_NAME);

        GlobalIndexSingleColumnWriter writer =
                (GlobalIndexSingleColumnWriter)
                        GlobalIndexBuilderUtils.createIndexWriter(
                                table,
                                TestFullTextGlobalIndexerFactory.IDENTIFIER,
                                Collections.singletonList(textField),
                                options);
        // Doc ids are file-local (0-based); the global row offset is carried by rowRange.from,
        // which
        // the OffsetGlobalIndexReader adds back when mapping local doc ids to global row ids.
        for (int i = 0; i < documents.length; i++) {
            writer.write(documents[i], i);
        }
        List<ResultEntry> entries = writer.finish();

        Range rowRange = new Range(rowStart, rowStart + documents.length - 1);
        List<IndexFileMeta> indexFiles =
                GlobalIndexBuilderUtils.toIndexFileMetas(
                        table.fileIO(),
                        table.coreOptions(),
                        rowRange,
                        indexFields,
                        TestFullTextGlobalIndexerFactory.IDENTIFIER,
                        entries,
                        null);

        DataIncrement dataIncrement = DataIncrement.indexIncrement(indexFiles);
        CommitMessage message =
                new CommitMessageImpl(
                        BinaryRow.EMPTY_ROW,
                        0,
                        null,
                        dataIncrement,
                        CompactIncrement.emptyIncrement());
        try (BatchTableCommit commit = table.newBatchWriteBuilder().newCommit()) {
            commit.commit(Collections.singletonList(message));
        }
    }

    private FileStoreTable createMultiTextTable() throws Exception {
        Identifier identifier = identifier("MultiTextTable");
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("title", DataTypes.STRING())
                        .column("body", DataTypes.STRING())
                        .option(CoreOptions.BUCKET.key(), "-1")
                        .option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true")
                        .option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true")
                        .build();
        catalog.createTable(identifier, schema, true);
        return getTable(identifier);
    }

    private void writeMultiTextDocuments(FileStoreTable table, String[][] documents)
            throws Exception {
        BatchWriteBuilder writeBuilder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = writeBuilder.newWrite();
                BatchTableCommit commit = writeBuilder.newCommit()) {
            for (int i = 0; i < documents.length; i++) {
                write.write(
                        GenericRow.of(
                                i,
                                BinaryString.fromString(documents[i][0]),
                                BinaryString.fromString(documents[i][1])));
            }
            commit.commit(write.prepareCommit());
        }
    }

    private void buildAndCommitIndexForColumn(
            FileStoreTable table, String columnName, String[] documents) throws Exception {
        buildAndCommitIndexForColumn(table, columnName, documents, BinaryRow.EMPTY_ROW);
    }

    private void buildAndCommitIndexForColumn(
            FileStoreTable table, String columnName, String[] documents, BinaryRow partition)
            throws Exception {
        buildAndCommitIndexForColumn(table, columnName, documents, partition, 0);
    }

    private void buildAndCommitIndexForColumn(
            FileStoreTable table,
            String columnName,
            String[] documents,
            BinaryRow partition,
            long rowStart)
            throws Exception {
        Options options = table.coreOptions().toConfiguration();
        DataField textField = table.rowType().getField(columnName);

        GlobalIndexSingleColumnWriter writer =
                (GlobalIndexSingleColumnWriter)
                        GlobalIndexBuilderUtils.createIndexWriter(
                                table,
                                TestFullTextGlobalIndexerFactory.IDENTIFIER,
                                Collections.singletonList(textField),
                                options);
        for (int i = 0; i < documents.length; i++) {
            writer.write(documents[i], i);
        }
        List<ResultEntry> entries = writer.finish();

        Range rowRange = new Range(rowStart, rowStart + documents.length - 1);
        List<IndexFileMeta> indexFiles =
                GlobalIndexBuilderUtils.toIndexFileMetas(
                        table.fileIO(),
                        table.coreOptions(),
                        rowRange,
                        textField.id(),
                        TestFullTextGlobalIndexerFactory.IDENTIFIER,
                        entries);

        DataIncrement dataIncrement = DataIncrement.indexIncrement(indexFiles);
        CommitMessage message =
                new CommitMessageImpl(
                        partition, 0, null, dataIncrement, CompactIncrement.emptyIncrement());
        try (BatchTableCommit commit = table.newBatchWriteBuilder().newCommit()) {
            commit.commit(Collections.singletonList(message));
        }
    }

    private long buildAndCommitIdBitmapIndex(FileStoreTable table) throws Exception {
        DataField field = table.rowType().getField("id");
        List<IndexFileMeta> files = new ArrayList<>();
        long firstFileSize = 0;
        for (int[] values : new int[][] {{0, 1}, {2}}) {
            GlobalIndexSingleColumnWriter writer =
                    (GlobalIndexSingleColumnWriter)
                            GlobalIndexBuilderUtils.createIndexWriter(
                                    table,
                                    "bitmap",
                                    Collections.singletonList(field),
                                    table.coreOptions().toConfiguration());
            for (int value : values) {
                writer.write(value, value);
            }
            List<IndexFileMeta> part =
                    GlobalIndexBuilderUtils.toIndexFileMetas(
                            table.fileIO(),
                            table.coreOptions(),
                            new Range(0, 2),
                            field.id(),
                            "bitmap",
                            writer.finish());
            if (files.isEmpty()) {
                firstFileSize = part.get(0).fileSize();
            }
            files.addAll(part);
        }
        CommitMessage message =
                new CommitMessageImpl(
                        BinaryRow.EMPTY_ROW,
                        0,
                        null,
                        DataIncrement.indexIncrement(files),
                        CompactIncrement.emptyIncrement());
        try (BatchTableCommit commit = table.newBatchWriteBuilder().newCommit()) {
            commit.commit(Collections.singletonList(message));
        }
        return firstFileSize;
    }

    private void buildAndCommitIdBTreeIndex(FileStoreTable table, int rowCount) throws Exception {
        buildAndCommitIdBTreeIndexRange(table, new Range(0, rowCount - 1));
    }

    /** Builds a btree index on {@code id} for rows in {@code rowRange}; ids equal row ids. */
    private void buildAndCommitIdBTreeIndexRange(FileStoreTable table, Range rowRange)
            throws Exception {
        Options options = table.coreOptions().toConfiguration();
        DataField idField = table.rowType().getField("id");

        GlobalIndexSingleColumnWriter writer =
                (GlobalIndexSingleColumnWriter)
                        GlobalIndexBuilderUtils.createIndexWriter(
                                table,
                                BTreeGlobalIndexerFactory.IDENTIFIER,
                                Collections.singletonList(idField),
                                options);
        for (long rowId = rowRange.from; rowId <= rowRange.to; rowId++) {
            writer.write((int) rowId, rowId - rowRange.from);
        }
        List<ResultEntry> entries = writer.finish();

        List<IndexFileMeta> indexFiles =
                GlobalIndexBuilderUtils.toIndexFileMetas(
                        table.fileIO(),
                        table.coreOptions(),
                        rowRange,
                        idField.id(),
                        BTreeGlobalIndexerFactory.IDENTIFIER,
                        entries);

        CommitMessage message =
                new CommitMessageImpl(
                        BinaryRow.EMPTY_ROW,
                        0,
                        null,
                        DataIncrement.indexIncrement(indexFiles),
                        CompactIncrement.emptyIncrement());
        try (BatchTableCommit commit = table.newBatchWriteBuilder().newCommit()) {
            commit.commit(Collections.singletonList(message));
        }
    }

    private void buildAndCommitBTreeIndex(FileStoreTable table, String[] documents)
            throws Exception {
        buildAndCommitTextColumnIndex(table, documents, BTreeGlobalIndexerFactory.IDENTIFIER);
    }

    private void buildAndCommitTextColumnIndex(
            FileStoreTable table, String[] documents, String indexType) throws Exception {
        buildAndCommitTextColumnIndex(table, documents, indexType, null);
    }

    private void buildAndCommitTextColumnIndex(
            FileStoreTable table, String[] documents, String indexType, @Nullable byte[] sourceMeta)
            throws Exception {
        Options options = table.coreOptions().toConfiguration();
        DataField textField = table.rowType().getField(TEXT_FIELD_NAME);

        GlobalIndexSingleColumnWriter writer =
                (GlobalIndexSingleColumnWriter)
                        GlobalIndexBuilderUtils.createIndexWriter(
                                table, indexType, Collections.singletonList(textField), options);
        for (int i = 0; i < documents.length; i++) {
            writer.write(BinaryString.fromString(documents[i]), i);
        }
        List<ResultEntry> entries = writer.finish();

        Range rowRange = new Range(0, documents.length - 1);
        List<IndexFileMeta> indexFiles =
                GlobalIndexBuilderUtils.toIndexFileMetas(
                        table.fileIO(),
                        table.coreOptions(),
                        rowRange,
                        Collections.singletonList(textField),
                        indexType,
                        entries,
                        sourceMeta);

        DataIncrement dataIncrement = DataIncrement.indexIncrement(indexFiles);
        CommitMessage message =
                new CommitMessageImpl(
                        BinaryRow.EMPTY_ROW,
                        0,
                        null,
                        dataIncrement,
                        CompactIncrement.emptyIncrement());
        try (BatchTableCommit commit = table.newBatchWriteBuilder().newCommit()) {
            commit.commit(Collections.singletonList(message));
        }
    }

    private List<Integer> readIds(FileStoreTable table, GlobalIndexResult result) throws Exception {
        ReadBuilder readBuilder = table.newReadBuilder();
        TableScan.Plan plan = readBuilder.newScan().withGlobalIndexResult(result).plan();
        List<Integer> ids = new ArrayList<>();
        try (RecordReader<InternalRow> reader = readBuilder.newRead().createReader(plan)) {
            reader.forEachRemaining(row -> ids.add(row.getInt(0)));
        }
        return ids;
    }

    private void buildAndCommitMultipleIndexFiles(FileStoreTable table, String[] documents)
            throws Exception {
        Options options = table.coreOptions().toConfiguration();
        DataField textField = table.rowType().getField(TEXT_FIELD_NAME);
        int mid = documents.length / 2;

        // Build first index file covering rows [0, mid)
        GlobalIndexSingleColumnWriter writer1 =
                (GlobalIndexSingleColumnWriter)
                        GlobalIndexBuilderUtils.createIndexWriter(
                                table,
                                TestFullTextGlobalIndexerFactory.IDENTIFIER,
                                Collections.singletonList(textField),
                                options);
        for (int i = 0; i < mid; i++) {
            writer1.write(documents[i], i);
        }
        List<ResultEntry> entries1 = writer1.finish();
        Range rowRange1 = new Range(0, mid - 1);
        List<IndexFileMeta> indexFiles1 =
                GlobalIndexBuilderUtils.toIndexFileMetas(
                        table.fileIO(),
                        table.coreOptions(),
                        rowRange1,
                        textField.id(),
                        TestFullTextGlobalIndexerFactory.IDENTIFIER,
                        entries1);

        // Build second index file covering rows [mid, end)
        GlobalIndexSingleColumnWriter writer2 =
                (GlobalIndexSingleColumnWriter)
                        GlobalIndexBuilderUtils.createIndexWriter(
                                table,
                                TestFullTextGlobalIndexerFactory.IDENTIFIER,
                                Collections.singletonList(textField),
                                options);
        for (int i = mid; i < documents.length; i++) {
            writer2.write(documents[i], i - mid);
        }
        List<ResultEntry> entries2 = writer2.finish();
        Range rowRange2 = new Range(mid, documents.length - 1);
        List<IndexFileMeta> indexFiles2 =
                GlobalIndexBuilderUtils.toIndexFileMetas(
                        table.fileIO(),
                        table.coreOptions(),
                        rowRange2,
                        textField.id(),
                        TestFullTextGlobalIndexerFactory.IDENTIFIER,
                        entries2);

        // Combine all index files and commit together
        List<IndexFileMeta> allIndexFiles = new ArrayList<>();
        allIndexFiles.addAll(indexFiles1);
        allIndexFiles.addAll(indexFiles2);

        DataIncrement dataIncrement = DataIncrement.indexIncrement(allIndexFiles);
        CommitMessage message =
                new CommitMessageImpl(
                        BinaryRow.EMPTY_ROW,
                        0,
                        null,
                        dataIncrement,
                        CompactIncrement.emptyIncrement());
        try (BatchTableCommit commit = table.newBatchWriteBuilder().newCommit()) {
            commit.commit(Collections.singletonList(message));
        }
    }

    @ParameterizedTest
    @CsvSource({"key,true", "key,false", "'key,value',true", "'key,value',false"})
    public void testArrayFieldPartialIndexFiltersBeforeRanking(String children, boolean refine)
            throws Exception {
        FileStoreTable table =
                createArrayTable("full")
                        .copy(
                                Collections.singletonMap(
                                        CoreOptions.GLOBAL_INDEX_FILTER_REFINE_FROM_DATA.key(),
                                        Boolean.toString(refine)));
        String[] documents = {"paimon alpha", "paimon beta"};
        GenericArray[] tags = {
            new GenericArray(new Object[] {GenericRow.of(1, 8)}),
            new GenericArray(new Object[] {GenericRow.of(1, 7)})
        };
        write(
                table,
                GenericRow.of(0, BinaryString.fromString(documents[0]), tags[0]),
                GenericRow.of(1, BinaryString.fromString(documents[1]), tags[1]));
        buildAndCommitIndex(table, documents);
        PredicateBuilder builder = new PredicateBuilder(table.rowType());
        Predicate filter =
                PredicateBuilder.and(
                        builder.arrayContains("tags.key", 1),
                        builder.arrayContains("tags.value", 7));
        for (int limit : new int[] {1, 10}) {
            assertThat(searchWithFilter(table, filter, limit).results()).containsExactly(1L);
        }
        buildArrayIndex(table, tags, children, 0);
        for (int limit : new int[] {1, 10}) {
            RoaringNavigableMap64 rows = searchWithFilter(table, filter, limit).results();
            if (refine || children.contains("value")) {
                assertThat(rows).containsExactly(1L);
            } else {
                assertThat(rows).isEmpty();
            }
        }
    }

    private FileStoreTable createArrayTable(String mode) throws Exception {
        Identifier identifier = identifier("mixed_array_coverage");
        catalog.createTable(
                identifier,
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column(TEXT_FIELD_NAME, DataTypes.STRING())
                        .column(
                                "tags",
                                DataTypes.ARRAY(
                                        RowType.of(
                                                new DataField(10, "key", DataTypes.INT()),
                                                new DataField(11, "value", DataTypes.INT()))))
                        .option(CoreOptions.BUCKET.key(), "-1")
                        .option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true")
                        .option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true")
                        .option(CoreOptions.SCALAR_INDEX_SEARCH_MODE.key(), mode)
                        .option(CoreOptions.GLOBAL_INDEX_FILTER_REFINE_FROM_DATA.key(), "false")
                        .build(),
                false);
        return getTable(identifier);
    }

    @Test
    void testPartialFullTextArrayDisjunction() throws Exception {
        FileStoreTable table =
                createArrayTable("fast")
                        .copy(
                                Collections.singletonMap(
                                        CoreOptions.FULL_TEXT_INDEX_SEARCH_MODE.key(), "fast"));
        GenericArray tags =
                new GenericArray(new Object[] {GenericRow.of(1, 7), GenericRow.of(2, 8)});
        write(table, GenericRow.of(0, BinaryString.fromString("paimon alpha"), tags));
        buildAndCommitIndex(table, new String[] {"paimon alpha"});
        buildArrayIndex(table, new GenericArray[] {tags}, "key", 0);
        write(table, GenericRow.of(1, BinaryString.fromString("paimon beta"), tags));
        buildArrayIndex(table, new GenericArray[] {tags}, "key,value", 1);

        PredicateBuilder builder = new PredicateBuilder(table.rowType());
        Predicate key = builder.arrayContains("tags.key", 1);
        Predicate missing = builder.arrayContains("tags.value", 99);
        Predicate second = builder.arrayContains("tags.key", 2);
        Predicate other = builder.arrayContains("tags.key", 3);
        assertThat(searchWithFilter(table, key, 1).results()).containsExactly(0L);
        assertThat(searchWithFilter(table, PredicateBuilder.or(key, missing), 1).results())
                .containsExactly(0L);
        assertThat(searchWithFilter(table, PredicateBuilder.or(missing, key), 1).results())
                .containsExactly(0L);
        Predicate partial = PredicateBuilder.and(key, missing);
        assertThat(searchWithFilter(table, PredicateBuilder.or(key, partial), 1).results())
                .containsExactly(0L);
        assertThat(searchWithFilter(table, PredicateBuilder.or(partial, key), 1).results())
                .containsExactly(0L);
        assertThat(searchWithFilter(table, PredicateBuilder.or(other, partial), 1).results())
                .isEmpty();
        assertThat(
                        searchWithFilter(
                                        table,
                                        PredicateBuilder.or(
                                                other, missing, PredicateBuilder.and(key, missing)),
                                        1)
                                .results())
                .isEmpty();
        for (Predicate predicate :
                Arrays.asList(
                        PredicateBuilder.and(second, key),
                        PredicateBuilder.or(
                                PredicateBuilder.and(second, key),
                                PredicateBuilder.and(second, missing)),
                        PredicateBuilder.and(second, PredicateBuilder.or(key, missing)),
                        PredicateBuilder.and(PredicateBuilder.or(missing, key), second),
                        PredicateBuilder.or(
                                other,
                                PredicateBuilder.and(second, PredicateBuilder.or(key, missing))))) {
            assertThat(searchWithFilter(table, predicate, 1).results()).containsExactly(0L);
        }
        assertThat(
                        searchWithFilter(
                                        table,
                                        PredicateBuilder.and(
                                                key, PredicateBuilder.or(other, missing)),
                                        1)
                                .results())
                .isEmpty();
    }

    @ParameterizedTest
    @ValueSource(strings = {"full", "detail"})
    void testUnindexedChildFallback(String mode) throws Exception {
        FileStoreTable table = createArrayTable(mode);
        GenericArray tags = new GenericArray(new Object[] {GenericRow.of(1, 7)});
        write(table, GenericRow.of(0, BinaryString.fromString("paimon"), tags));
        buildAndCommitIndex(table, new String[] {"paimon"});
        buildAndCommitIdBTreeIndex(table, 1);
        PredicateBuilder builder = new PredicateBuilder(table.rowType());
        Predicate id = builder.equal(0, 0);
        Predicate value = builder.arrayContains("tags.value", 7);
        Predicate guard = builder.isNotNull(builder.arrayField(2, "key"));
        Predicate missingKey = builder.arrayContains("tags.key", 99);
        List<Predicate> filters =
                Arrays.asList(
                        PredicateBuilder.or(
                                builder.arrayContains("tags.key", 1),
                                builder.arrayContains("tags.value", 99)),
                        value,
                        PredicateBuilder.and(guard, value),
                        PredicateBuilder.or(guard, value),
                        builder.isNotNull(2),
                        PredicateBuilder.or(missingKey, value));
        for (boolean indexed : new boolean[] {false, true}) {
            if (indexed) {
                buildArrayIndex(table, new GenericArray[] {tags}, "key", 0);
            }
            for (Predicate child : filters) {
                Predicate filter = PredicateBuilder.and(id, child);
                FullTextSearchBuilder search =
                        table.newFullTextSearchBuilder()
                                .withQuery(TEXT_FIELD_NAME, matchQuery("paimon lake"))
                                .withFilter(filter)
                                .withLimit(1);
                FullTextScan.Plan plan = search.newFullTextScan().scan();
                FullTextRead read = search.newFullTextRead();
                RoaringNavigableMap64 expected = read.read(plan).results();
                assertThat(expected).as("%s, indexed=%s", filter, indexed).containsExactly(0L);
                assertThat(read.read(plan.splits()).results())
                        .as("splits: %s, indexed=%s", filter, indexed)
                        .isEqualTo(expected);
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"fast", "full", "detail"})
    void testConfirmedArrayMatches(String mode) throws Exception {
        FileStoreTable table = createArrayTable(mode);
        GenericArray first = new GenericArray(new Object[] {GenericRow.of(1, 7)});
        GenericArray second = new GenericArray(new Object[] {GenericRow.of(2, 8)});
        String[] documents = {"paimon alpha", "paimon beta", "paimon gamma"};
        write(
                table,
                GenericRow.of(0, BinaryString.fromString(documents[0]), first),
                GenericRow.of(1, BinaryString.fromString(documents[1]), second),
                GenericRow.of(2, BinaryString.fromString(documents[2]), null));
        buildAndCommitIndex(table, documents);
        buildAndCommitIdBTreeIndex(table, documents.length);
        buildArrayIndex(table, new GenericArray[] {first, second, null}, "key", 0);
        PredicateBuilder builder = new PredicateBuilder(table.rowType());
        Predicate key = builder.arrayContains("tags.key", 1);
        Predicate partial =
                PredicateBuilder.and(
                        builder.arrayContains("tags.key", 2),
                        builder.arrayContains("tags.value", 99));
        Predicate guard = builder.isNotNull(2);
        Predicate either = PredicateBuilder.or(key, builder.arrayContains("tags.key", 2));
        Predicate guarded = PredicateBuilder.and(guard, either);
        assertThat(searchWithFilter(table, guarded, 2).results()).containsExactly(0L, 1L);

        Predicate nullRow = builder.equal(0, 2);
        Predicate projectedGuard = builder.isNotNull(builder.arrayField(2, "key"));
        Predicate keyOrNullRow = PredicateBuilder.or(key, nullRow);
        Predicate guardOrSecond = PredicateBuilder.or(guard, builder.equal(0, 1));
        Predicate both = PredicateBuilder.and(keyOrNullRow, PredicateBuilder.or(guard, nullRow));
        assertThat(searchWithFilter(table, both, 2).results()).containsExactly(0L, 2L);

        Predicate disjunction = PredicateBuilder.or(builder.equal(0, 0), partial);
        for (Predicate filter :
                Arrays.asList(
                        PredicateBuilder.and(projectedGuard, key),
                        PredicateBuilder.and(guard, keyOrNullRow),
                        PredicateBuilder.and(keyOrNullRow, guardOrSecond),
                        PredicateBuilder.and(guardOrSecond, keyOrNullRow),
                        PredicateBuilder.and(
                                key,
                                PredicateBuilder.or(
                                        PredicateBuilder.and(guard, builder.equal(0, 0)), nullRow)),
                        PredicateBuilder.and(PredicateBuilder.or(projectedGuard, nullRow), key),
                        PredicateBuilder.or(
                                PredicateBuilder.and(guard, key),
                                PredicateBuilder.and(guard, nullRow)),
                        PredicateBuilder.and(disjunction, guard, key),
                        PredicateBuilder.and(guard, key, disjunction),
                        PredicateBuilder.or(
                                PredicateBuilder.and(guard, key, builder.equal(0, 0)), partial),
                        PredicateBuilder.or(key, partial),
                        PredicateBuilder.or(partial, key),
                        PredicateBuilder.and(guard, key),
                        PredicateBuilder.and(
                                guard, builder.arraysOverlap("tags.key", Arrays.asList(1, 3))),
                        PredicateBuilder.and(
                                guard,
                                builder.arrayContainsAll(
                                        "tags.key", Collections.singletonList(1))))) {
            assertThat(searchWithFilter(table, filter, 2).results())
                    .as("%s", filter)
                    .containsExactly(0L);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"fast", "full", "detail"})
    void testMixedArrayChildCoverage(String mode) throws Exception {
        FileStoreTable table = createArrayTable(mode);
        String[] documents = {"paimon alpha", "paimon beta"};
        GenericArray tags = new GenericArray(new Object[] {GenericRow.of(1, 7)});
        write(
                table,
                GenericRow.of(0, BinaryString.fromString(documents[0]), tags),
                GenericRow.of(1, BinaryString.fromString(documents[1]), tags));
        buildAndCommitIndex(table, documents);
        buildArrayIndex(table, new GenericArray[] {tags}, "key", 0);
        buildArrayIndex(table, new GenericArray[] {tags}, "key,value", 1);
        PredicateBuilder builder = new PredicateBuilder(table.rowType());
        Predicate value = builder.arrayContains("tags.value", 7);
        for (Predicate filter :
                new Predicate[] {
                    value, PredicateBuilder.and(builder.arrayContains("tags.key", 1), value)
                }) {
            if (mode.equals("fast")) {
                assertThat(searchWithFilter(table, filter, 10).results()).containsExactly(1L);
            } else {
                assertThat(searchWithFilter(table, filter, 10).results()).containsExactly(0L, 1L);
            }
        }

        Predicate key = builder.arrayContains("tags.key", 1);
        Predicate missingKey = builder.arrayContains("tags.key", 99);
        Predicate missingValue = builder.arrayContains("tags.value", 99);
        for (Predicate filter :
                new Predicate[] {
                    PredicateBuilder.or(key, missingValue),
                    PredicateBuilder.or(missingValue, key),
                    PredicateBuilder.or(key, PredicateBuilder.and(missingKey, missingValue)),
                    PredicateBuilder.or(key, PredicateBuilder.and(missingValue, missingKey))
                }) {
            assertThat(searchWithFilter(table, filter, 10).results()).containsExactly(0L, 1L);
        }
    }

    @ParameterizedTest
    @CsvSource({
        "fast,false,array",
        "full,false,array",
        "detail,false,array",
        "fast,true,array",
        "full,true,array",
        "detail,true,array",
        "fast,false,id",
        "full,false,id",
        "detail,false,id",
        "fast,true,id",
        "full,true,id",
        "detail,true,id",
        "fast,false,contains",
        "full,false,contains",
        "detail,false,contains",
        "fast,true,contains",
        "full,true,contains",
        "detail,true,contains",
        "fast,false,endsWith",
        "full,false,endsWith",
        "detail,false,endsWith",
        "fast,true,endsWith",
        "full,true,endsWith",
        "detail,true,endsWith",
        "fast,false,like",
        "full,false,like",
        "detail,false,like",
        "fast,true,like",
        "full,true,like",
        "detail,true,like"
    })
    void testEmptyAndPreservesOrMatches(String mode, boolean partial, String siblingKind)
            throws Exception {
        FileStoreTable table = createArrayTable(mode);
        String[] documents = {"paimon alpha", "paimon beta"};
        GenericArray tags = new GenericArray(new Object[] {GenericRow.of(1, 7)});
        write(
                table,
                GenericRow.of(0, BinaryString.fromString(documents[0]), tags),
                GenericRow.of(1, BinaryString.fromString(documents[1]), tags));
        buildAndCommitIndex(table, documents);
        buildArrayIndex(table, new GenericArray[] {tags}, partial ? "key" : "value", 0);
        buildArrayIndex(table, new GenericArray[] {tags}, "value", 1);
        if (siblingKind.equals("id")) {
            buildAndCommitIdBTreeIndex(table, 2);
        }
        PredicateBuilder builder = new PredicateBuilder(table.rowType());
        Predicate value = builder.arrayContains("tags.value", 7);
        Predicate empty = builder.arrayContains("tags.value", 8);
        Predicate sibling;
        switch (siblingKind) {
            case "id":
                sibling = builder.equal(0, 0);
                break;
            case "contains":
                sibling = builder.contains(1, BinaryString.fromString("beta"));
                break;
            case "endsWith":
                sibling = builder.endsWith(1, BinaryString.fromString("beta"));
                break;
            case "like":
                sibling = builder.like(1, BinaryString.fromString("%beta"));
                break;
            default:
                sibling = builder.arrayContains("tags.key", 1);
        }
        boolean candidateOnly = !siblingKind.equals("array") && !siblingKind.equals("id");
        if (candidateOnly) {
            buildAndCommitBTreeIndex(table, documents);
        }
        for (Predicate left :
                new Predicate[] {
                    PredicateBuilder.and(empty, sibling), PredicateBuilder.and(sibling, empty)
                }) {
            for (Predicate filter :
                    new Predicate[] {
                        PredicateBuilder.or(left, value), PredicateBuilder.or(value, left)
                    }) {
                assertThat(searchWithFilter(table, filter, 10).results())
                        .containsExactly(
                                partial && mode.equals("fast")
                                        ? new Long[] {1L}
                                        : new Long[] {0L, 1L});
                assertThat(searchWithFilter(table, filter, 1).results())
                        .isEqualTo(searchWithFilter(table, value, 1).results());
            }
        }
        if (candidateOnly) {
            Predicate liveBranch = PredicateBuilder.and(value, sibling);
            Predicate filter = PredicateBuilder.or(liveBranch, empty);
            assertThat(searchWithFilter(table, filter, 1).results()).isEmpty();
            FileStoreTable refined =
                    table.copy(
                            Collections.singletonMap(
                                    CoreOptions.GLOBAL_INDEX_FILTER_REFINE_FROM_DATA.key(),
                                    "true"));
            assertThat(searchWithFilter(refined, filter, 1).results()).containsExactly(1L);
            if (!partial) {
                Predicate exact = builder.equal(1, BinaryString.fromString(documents[0]));
                Predicate deadBranch = PredicateBuilder.and(empty, sibling);
                assertThat(
                                searchWithFilter(table, PredicateBuilder.or(deadBranch, exact), 1)
                                        .results())
                        .containsExactly(0L);
            }
        }
    }
}
