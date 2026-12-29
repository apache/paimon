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

package org.apache.paimon.flink.procedure;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.flink.CatalogITCaseBase;
import org.apache.paimon.flink.globalindex.SortedIndexTopoBuilder;
import org.apache.paimon.fs.Path;
import org.apache.paimon.options.Options;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.utils.Range;

import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.config.TableConfigOptions;
import org.apache.flink.types.Row;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.FileNotFoundException;
import java.util.Collections;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link CompactGlobalIndexProcedure} with sorted and generic indexes. */
public class CompactGlobalIndexProcedureITCase extends CatalogITCaseBase {

    @Test
    public void testCompactBTreeAcrossPartitions() throws Exception {
        tEnv.getConfig().set(TableConfigOptions.TABLE_DML_SYNC, true);
        sql(
                "CREATE TABLE T (id INT, pt INT) PARTITIONED BY (pt) WITH ("
                        + "'row-tracking.enabled'='true', 'data-evolution.enabled'='true', "
                        + "'sorted-index.records-per-file'='3')");
        String args = "('default.T', 'id', 'btree')";
        for (int i = 0; i < 6; i++) {
            sql("INSERT INTO T VALUES (%d, %d)", i, i / 2);
            sql("CALL sys.create_global_index" + args);
        }

        FileStoreTable table = paimonTable("T");
        assertThat(table.store().newIndexFileHandler().scan("btree")).hasSize(6);
        sql("CALL sys.compact_global_index" + args);
        assertThat(table.store().newIndexFileHandler().scan("btree"))
                .extracting(entry -> entry.indexFile().globalIndexMeta().rowRange())
                .containsExactlyInAnyOrder(new Range(0, 1), new Range(2, 3), new Range(4, 5));
    }

    @Test
    public void testSortedCompactionRejectsTimeTravelOnEmptyTable() throws Exception {
        sql("CREATE TABLE T (id INT) WITH ('row-tracking.enabled'='true')");
        FileStoreTable table = paimonTable("T");
        assertThatThrownBy(
                        () ->
                                SortedIndexTopoBuilder.buildIndexAndExecute(
                                        StreamExecutionEnvironment.getExecutionEnvironment(),
                                        table,
                                        Collections.singletonList(Collections.singletonList("id")),
                                        "btree",
                                        null,
                                        new Options().set(CoreOptions.SCAN_SNAPSHOT_ID, 1L),
                                        true))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("does not support time travel");
    }

    @ParameterizedTest
    @ValueSource(strings = {"btree", "fm"})
    public void testCompactOnlyIndexedRanges(String indexType) throws Exception {
        tEnv.getConfig().set(TableConfigOptions.TABLE_DML_SYNC, true);
        sql(
                "CREATE TABLE T (id INT, idx STRING) WITH ("
                        + "'bucket' = '-1', 'row-tracking.enabled' = 'true', "
                        + "'data-evolution.enabled' = 'true', 'global-index.enabled' = 'true', "
                        + "'scalar-index.search-mode' = 'fast', 'sorted-index.records-per-file' = '5')");
        sql("INSERT INTO T VALUES (0, CAST(NULL AS STRING)), (1, 'b')");
        FileStoreTable table = paimonTable("T");
        String args =
                "(`table` => 'default.T', index_column => 'idx', index_type => '"
                        + indexType
                        + "')";
        String create = "CALL sys.create_global_index" + args;
        String compact = "CALL sys.compact_global_index" + args;
        long initialSnapshot = table.snapshotManager().latestSnapshot().id();
        sql(compact);
        assertThat(table.snapshotManager().latestSnapshot().id()).isEqualTo(initialSnapshot);

        sql(create);
        sql("INSERT INTO T VALUES (2, 'b'), (3, CAST(NULL AS STRING))");
        sql(create);
        assertThat(table.snapshotManager().latestSnapshot().commitKind())
                .isEqualTo(Snapshot.CommitKind.APPEND);
        assertThat(table.store().newIndexFileHandler().scan(indexType))
                .extracting(entry -> entry.indexFile().globalIndexMeta().rowRange())
                .containsExactlyInAnyOrder(new Range(0, 1), new Range(2, 3));

        sql("INSERT INTO T VALUES (4, CAST(NULL AS STRING))");
        long before = table.snapshotManager().latestSnapshot().id();
        sql(compact);
        Snapshot snapshot = table.snapshotManager().latestSnapshot();
        assertThat(snapshot.id()).isEqualTo(before + 1);
        assertThat(snapshot.commitKind()).isEqualTo(Snapshot.CommitKind.COMPACT);
        assertThat(snapshot.commitUser()).startsWith("Compact-Global-Index-Procedure-Committer_");
        assertThat(snapshot.deltaRecordCount()).isZero();
        assertThat(table.store().newIndexFileHandler().scan(indexType))
                .extracting(entry -> entry.indexFile().globalIndexMeta().rowRange())
                .containsExactly(new Range(0, 3));
        assertThat(sql("SELECT id FROM T WHERE idx IS NULL"))
                .containsExactlyInAnyOrder(Row.of(0), Row.of(3));
    }

    @ParameterizedTest
    @ValueSource(strings = {"btree", "fm"})
    public void testMissingDataFileAbortsCompaction(String indexType) throws Exception {
        tEnv.getConfig().set(TableConfigOptions.TABLE_DML_SYNC, true);
        sql(
                "CREATE TABLE T (v STRING) WITH ("
                        + "'row-tracking.enabled'='true', 'data-evolution.enabled'='true', "
                        + "'scan.ignore-lost-files'='true')");
        String args = "('default.T', 'v', '" + indexType + "')";
        for (String value : new String[] {"A", "B"}) {
            sql("INSERT INTO T VALUES ('%s')", value);
            sql("CALL sys.create_global_index" + args);
        }

        FileStoreTable table = paimonTable("T");
        long before = table.snapshotManager().latestSnapshot().id();
        Row file = sql("SELECT file_path FROM `T$files` WHERE first_row_id = 0").get(0);
        table.fileIO().delete(new Path((String) file.getField(0)), false);
        assertThatThrownBy(() -> sql("CALL sys.compact_global_index" + args))
                .hasRootCauseInstanceOf(FileNotFoundException.class);
        assertThat(table.snapshotManager().latestSnapshot().id()).isEqualTo(before);
        assertThat(table.store().newIndexFileHandler().scan(indexType)).hasSize(2);
    }

    @Test
    public void testCompactFmIndexWithDedicatedVectorFiles() throws Exception {
        tEnv.getConfig().set(TableConfigOptions.TABLE_DML_SYNC, true);
        sql(
                "CREATE TABLE T (idx STRING, vec ARRAY<FLOAT>) WITH ("
                        + "'row-tracking.enabled'='true', 'data-evolution.enabled'='true', "
                        + "'write-only'='true', 'compaction.min.file-num'='2', "
                        + "'vector-field'='vec', 'field.vec.vector-dim'='2', 'vector.file.format'='parquet')");
        String args = "(`table` => 'default.T', index_column => 'idx', index_type => 'fm')";
        for (int i = 0; i < 3; i++) {
            sql("INSERT INTO T VALUES ('%d', ARRAY[CAST(1 AS FLOAT), CAST(2 AS FLOAT)])", i);
            if (i < 2) {
                sql("CALL sys.create_global_index" + args);
            }
        }

        // The compacted data file spans all three rows, but only two vector files are selected.
        sql("CALL sys.compact(`table` => 'default.T')");
        sql("CALL sys.compact_global_index" + args);
        assertThat(paimonTable("T").store().newIndexFileHandler().scan("fm"))
                .extracting(entry -> entry.indexFile().globalIndexMeta().rowRange())
                .containsExactly(new Range(0, 1));
    }

    @Test
    public void testSkipMultiVectorIndexWithoutDimension() {
        sql(
                "CREATE TABLE T (vec ARRAY<ARRAY<FLOAT>>) WITH ("
                        + "'bucket' = '-1', 'row-tracking.enabled' = 'true', "
                        + "'data-evolution.enabled' = 'true')");
        sql(
                "CALL sys.compact_global_index(`table` => 'default.T', "
                        + "index_column => 'vec', index_type => 'ivf-flat')");
        assertThat(findLatestSnapshot("T")).isNull();
    }
}
