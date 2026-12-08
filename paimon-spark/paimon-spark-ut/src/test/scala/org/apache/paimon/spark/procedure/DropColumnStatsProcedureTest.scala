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

package org.apache.paimon.spark.procedure

import org.apache.paimon.spark.PaimonSparkTestBase

import org.apache.spark.sql.Row

import java.util.Collections

import scala.collection.JavaConverters._

/** Tests the dedicated column statistics procedure. */
class DropColumnStatsProcedureTest extends PaimonSparkTestBase {

  test("Paimon Procedure: drop column stats on Data Evolution") {
    sql(
      "CREATE TABLE T (id INT, payload STRING, retained STRING) " +
        "TBLPROPERTIES ('bucket'='-1', 'write-only'='true', 'metadata.stats-mode'='full', " +
        "'data-evolution.enabled'='true', 'row-tracking.enabled'='true')")
    sql("INSERT INTO T VALUES (1, 'one', 'keep'), (2, NULL, 'keep')")
    val table = loadTable("T")
    val before = table.snapshotManager().latestSnapshot().id()
    val error = intercept[Exception] {
      sql("CALL sys.drop_column_stats(table => 'T', columns => 'payload')").collect()
    }
    assert(error.getMessage.contains("drop-column-stats.readers-upgraded"))
    assert(table.snapshotManager().latestSnapshot().id() == before)
    checkAnswer(
      sql(
        "CALL sys.drop_column_stats(table => 'T', columns => 'payload, retained', " +
          "options => 'drop-column-stats.readers-upgraded=true')"),
      Seq(Row(true))
    )
    assert(table.snapshotManager().latestSnapshot().id() == before + 1)
    assert(
      table.store().newScan().plan().files().get(0).file().valueStatsCols().asScala.toSeq ==
        Seq("id"))
    checkAnswer(sql("SELECT id FROM T WHERE payload = 'one'"), Seq(Row(1)))
    checkAnswer(sql("SELECT id FROM T WHERE payload IS NULL"), Seq(Row(2)))
    sql(
      "CALL sys.drop_column_stats(table => 'T', columns => 'payload', " +
        "options => 'drop-column-stats.readers-upgraded=true')")
    assert(table.snapshotManager().latestSnapshot().id() == before + 1)
  }

  test("Paimon Procedure: drop column stats on a branch") {
    sql(
      "CREATE TABLE T_BRANCH (id INT, payload STRING) " +
        "TBLPROPERTIES ('bucket'='-1', 'write-only'='true', 'metadata.stats-mode'='full')")
    sql("INSERT INTO T_BRANCH VALUES (1, 'one')")
    val main = loadTable("T_BRANCH")
    val before = main.snapshotManager().latestSnapshot().id()
    main.createTag("base", before)
    main.createBranch("dev", "base")
    sql(
      "CALL sys.drop_column_stats(table => 'T_BRANCH', columns => 'payload', options => 'branch=dev,drop-column-stats.readers-upgraded=true')")
    val dev = main.copy(Collections.singletonMap("branch", "dev"))
    assert(dev.snapshotManager().latestSnapshot().id() == before + 1)
    assert(main.snapshotManager().latestSnapshot().id() == before)
    assert(
      dev.store().newScan().plan().files().get(0).file().valueStatsCols().asScala.toSeq == Seq(
        "id"))
    assert(main.store().newScan().plan().files().get(0).file().valueStatsCols() == null)
  }

  test("Paimon Procedure: quoted column names preserve spaces") {
    sql(
      "CREATE TABLE T_NAMES (id INT, ` payload` STRING, payload STRING, `payload ` STRING) " +
        "TBLPROPERTIES ('bucket'='-1', 'metadata.stats-mode'='full', 'write-only'='true')")
    sql("INSERT INTO T_NAMES VALUES (1, 'leading', 'plain', 'trailing')")
    sql(
      "CALL sys.drop_column_stats(table => 'T_NAMES', columns => '` payload`, `payload `', " +
        "options => 'drop-column-stats.readers-upgraded=true')")
    assert(
      loadTable("T_NAMES")
        .store()
        .newScan()
        .plan()
        .files()
        .get(0)
        .file()
        .valueStatsCols()
        .asScala
        .toSeq == Seq("id", "payload"))
    checkAnswer(
      sql(
        "SELECT id FROM T_NAMES WHERE ` payload`='leading' AND payload='plain' " +
          "AND `payload `='trailing'"),
      Seq(Row(1)))
  }
}
