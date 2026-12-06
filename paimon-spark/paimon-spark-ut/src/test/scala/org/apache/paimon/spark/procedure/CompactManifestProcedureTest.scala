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

import org.apache.spark.sql.streaming.StreamTest
import org.assertj.core.api.Assertions

import scala.collection.JavaConverters._

/** Test compact manifest procedure. See [[CompactManifestProcedure]]. */
class CompactManifestProcedureTest extends PaimonSparkTestBase with StreamTest {

  test("Paimon Procedure: drop selected manifest stats") {
    sql(
      "CREATE TABLE T_DROP (id INT, payload STRING, retained STRING) " +
        "TBLPROPERTIES ('bucket'='-1', 'write-only'='true', 'metadata.stats-mode'='full')")
    sql("INSERT INTO T_DROP VALUES (1, 'one', 'keep'), (2, NULL, 'keep')")
    val table = loadTable("T_DROP")
    val before = table.snapshotManager().latestSnapshot().id()
    sql(
      "CALL sys.compact_manifest(table => 'T_DROP', " +
        "drop_stats_columns => 'payload, retained', dry_run => true)")
    assert(table.snapshotManager().latestSnapshot().id() == before)

    sql(
      "CALL sys.compact_manifest(table => 'T_DROP', " +
        "drop_stats_columns => 'payload, retained')")
    val manifest = table
      .store()
      .manifestListFactory()
      .create()
      .readDataManifests(table.snapshotManager().latestSnapshot())
      .get(0)
    val file = table.store().manifestFileFactory().create().read(manifest.fileName()).get(0).file()
    assert(file.valueStatsCols().asScala.toSeq == Seq("id"))
    checkAnswer(
      sql("SELECT id FROM T_DROP WHERE payload = 'one'"),
      Seq(org.apache.spark.sql.Row(1)))
    checkAnswer(
      sql("SELECT id FROM T_DROP WHERE payload IS NULL"),
      Seq(org.apache.spark.sql.Row(2)))
    Assertions
      .assertThatThrownBy(
        () =>
          sql(
            "CALL sys.compact_manifest(" +
              "table => 'T_DROP', drop_stats_columns => 'missing')"))
      .hasStackTraceContaining("Unknown stats column 'missing'")
  }

  test("Paimon Procedure: compact manifest") {
    spark.sql(s"""
                 |CREATE TABLE T (id INT, value STRING, dt STRING, hh INT)
                 |TBLPROPERTIES ('bucket'='-1', 'write-only'='true', 'compaction.min.file-num'='2')
                 |PARTITIONED BY (dt, hh)
                 |""".stripMargin)

    spark.sql(s"INSERT INTO T VALUES (5, '5', '2024-01-02', 0), (6, '6', '2024-01-02', 1)")
    spark.sql(s"INSERT OVERWRITE T VALUES (5, '5', '2024-01-02', 0), (6, '6', '2024-01-02', 1)")
    spark.sql(s"INSERT OVERWRITE T VALUES (5, '5', '2024-01-02', 0), (6, '6', '2024-01-02', 1)")
    spark.sql(s"INSERT OVERWRITE T VALUES (5, '5', '2024-01-02', 0), (6, '6', '2024-01-02', 1)")

    Thread.sleep(10000);

    var rows = spark.sql("SELECT sum(num_deleted_files) FROM `T$manifests`").collectAsList()
    Assertions.assertThat(rows.get(0).getLong(0)).isEqualTo(6L)
    spark.sql("CALL sys.compact_manifest(table => 'T')")
    rows = spark.sql("SELECT sum(num_deleted_files) FROM `T$manifests`").collectAsList()
    Assertions.assertThat(rows.get(0).getLong(0)).isEqualTo(0L)
  }

  test("Paimon Procedure: compact manifest dry run") {
    spark.sql(s"""
                 |CREATE TABLE T2 (id INT, value STRING, dt STRING, hh INT)
                 |TBLPROPERTIES ('bucket'='-1', 'write-only'='true', 'compaction.min.file-num'='2')
                 |PARTITIONED BY (dt, hh)
                 |""".stripMargin)

    spark.sql(s"INSERT INTO T2 VALUES (5, '5', '2024-01-02', 0), (6, '6', '2024-01-02', 1)")
    spark.sql(s"INSERT OVERWRITE T2 VALUES (5, '5', '2024-01-02', 0), (6, '6', '2024-01-02', 1)")
    spark.sql(s"INSERT OVERWRITE T2 VALUES (5, '5', '2024-01-02', 0), (6, '6', '2024-01-02', 1)")

    var rows = spark.sql("SELECT sum(num_deleted_files) FROM `T2$manifests`").collectAsList()
    val deletedBefore = rows.get(0).getLong(0)
    Assertions.assertThat(deletedBefore).isGreaterThan(0L)

    val dryRunRows = spark
      .sql(
        "CALL sys.compact_manifest(" +
          "table => 'T2', " +
          "dry_run => true, " +
          "manifest_sort_enabled => true, " +
          "manifest_sort_partition_field => 'dt', " +
          "manifest_sort_max_rewrite_size => '1gb')")
      .collectAsList()
    Assertions.assertThat(dryRunRows.get(0).getBoolean(0)).isTrue

    // verify dry run did not actually compact
    rows = spark.sql("SELECT sum(num_deleted_files) FROM `T2$manifests`").collectAsList()
    Assertions.assertThat(rows.get(0).getLong(0)).isEqualTo(deletedBefore)
  }
}
