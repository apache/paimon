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

import org.apache.paimon.flink.CatalogITCaseBase;
import org.apache.paimon.table.FileStoreTable;

import org.junit.jupiter.api.Test;

import java.util.Collections;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests the dedicated column statistics procedure. */
public class DropColumnStatsProcedureITCase extends CatalogITCaseBase {

    @Test
    void testDropStats() throws Exception {
        sql(
                "CREATE TABLE T (id INT, payload STRING, retained STRING) WITH ("
                        + "'bucket'='-1', 'write-only'='true', 'metadata.stats-mode'='full')");
        sql("INSERT INTO T VALUES (1, 'one', 'keep'), (2, CAST(NULL AS STRING), 'keep')");
        FileStoreTable table = paimonTable("T");
        long before = table.snapshotManager().latestSnapshot().id();
        assertThatThrownBy(() -> sql("CALL sys.drop_column_stats('default.T', 'payload')"))
                .hasStackTraceContaining("drop-column-stats.readers-upgraded");
        assertThat(table.snapshotManager().latestSnapshot().id()).isEqualTo(before);
        assertThat(
                        sql("CALL sys.drop_column_stats("
                                        + "`table` => 'default.T', `columns` => 'payload, retained', "
                                        + "`options` => 'drop-column-stats.readers-upgraded=true')")
                                .get(0)
                                .getField(0))
                .isEqualTo("success");
        assertThat(table.snapshotManager().latestSnapshot().id()).isEqualTo(before + 1);
        assertThat(table.store().newScan().plan().files().get(0).file().valueStatsCols())
                .containsExactly("id");
        assertThat(sql("SELECT id FROM T WHERE payload = 'one'").toString()).isEqualTo("[+I[1]]");
        assertThat(sql("SELECT id FROM T WHERE payload IS NULL").toString()).isEqualTo("[+I[2]]");
        sql(
                "CALL sys.drop_column_stats(`table` => 'default.T', `columns` => 'payload', "
                        + "`options` => 'drop-column-stats.readers-upgraded=true')");
        assertThat(table.snapshotManager().latestSnapshot().id()).isEqualTo(before + 1);
    }

    @Test
    void testOptionsSelectBranch() throws Exception {
        sql(
                "CREATE TABLE T_BRANCH (id INT, payload STRING) WITH ("
                        + "'bucket'='-1', 'write-only'='true', 'metadata.stats-mode'='full')");
        sql("INSERT INTO T_BRANCH VALUES (1, 'one')");
        FileStoreTable main = paimonTable("T_BRANCH");
        long before = main.snapshotManager().latestSnapshot().id();
        main.createTag("base", before);
        main.createBranch("dev", "base");
        sql(
                "CALL sys.drop_column_stats(`table` => 'default.T_BRANCH', "
                        + "`columns` => 'payload', `options` => 'branch=dev,drop-column-stats.readers-upgraded=true')");
        FileStoreTable dev = main.copy(Collections.singletonMap("branch", "dev"));
        assertThat(dev.snapshotManager().latestSnapshot().id()).isEqualTo(before + 1);
        assertThat(main.snapshotManager().latestSnapshot().id()).isEqualTo(before);
        assertThat(dev.store().newScan().plan().files().get(0).file().valueStatsCols())
                .containsExactly("id");
        assertThat(main.store().newScan().plan().files().get(0).file().valueStatsCols()).isNull();
    }

    @Test
    void testQuotedColumnNames() throws Exception {
        sql(
                "CREATE TABLE T_NAMES (id INT, ` payload` STRING, payload STRING, `payload ` STRING)"
                        + " WITH ('bucket'='-1', 'metadata.stats-mode'='full', 'write-only'='true')");
        sql("INSERT INTO T_NAMES VALUES (1, 'leading', 'plain', 'trailing')");
        sql(
                "CALL sys.drop_column_stats(`table` => 'default.T_NAMES', "
                        + "`columns` => '` payload`, `payload `', "
                        + "`options` => 'drop-column-stats.readers-upgraded=true')");
        assertThat(
                        paimonTable("T_NAMES")
                                .store()
                                .newScan()
                                .plan()
                                .files()
                                .get(0)
                                .file()
                                .valueStatsCols())
                .containsExactly("id", "payload");
        assertThat(
                        sql("SELECT id FROM T_NAMES WHERE ` payload`='leading' "
                                        + "AND payload='plain' AND `payload `='trailing'")
                                .toString())
                .isEqualTo("[+I[1]]");
    }
}
