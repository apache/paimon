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

import org.apache.paimon.spark.PaimonSparkTestWithRestCatalogBase

import org.apache.spark.SparkConf
import org.apache.spark.sql.Row

import java.util.Collections.singletonMap

import scala.collection.JavaConverters._

class PlanCompactionProcedureRestCatalogTest extends PaimonSparkTestWithRestCatalogBase {

  override protected def sparkConf: SparkConf =
    super.sparkConf.set("spark.sql.catalog.paimon.cache-enabled", "false")

  test("compact skips empty REST branches even when main has files to compact") {
    sql("CREATE TABLE T (id INT) TBLPROPERTIES ('bucket'='-1', 'write-only'='true')")
    sql("INSERT INTO T VALUES (1)")
    sql("INSERT INTO T VALUES (2)")
    val main = loadTable("T").snapshotManager()
    val snapshotId = main.latestSnapshotIdFromFileSystem()

    Seq("dev", "MAIN").foreach {
      branch =>
        sql(s"CALL sys.create_branch(table => 'T', branch => '$branch')")
        val target = main.copyWithBranch(branch)
        assert(target.latestSnapshotIdFromFileSystem() == null)
        checkAnswer(
          sql(s"CALL sys.compact(table => 'T', options_map => map('branch', '$branch'))"),
          Row(true))
        assert(target.latestSnapshotIdFromFileSystem() == null)
        assert(main.latestSnapshotIdFromFileSystem() == snapshotId)
        assert(main.latestSnapshotId() == snapshotId)
    }
  }

  test("compaction reads the target branch files when REST branches share a snapshot ID") {
    sql("CREATE TABLE T (id INT) TBLPROPERTIES ('bucket'='-1', 'write-only'='true')")
    sql("CALL sys.create_branch(table => 'T', branch => 'dev')")
    (1 to 2).foreach(id => sql(s"INSERT INTO T VALUES ($id)"))
    (3 to 4).foreach(id => sql(s"INSERT INTO `T$$branch_dev` VALUES ($id)"))

    val main = loadTable("T")
    val dev = loadTable("T$branch_dev")
    val snapshot = dev.latestSnapshot().get()
    assert(main.latestSnapshot().get().id() == snapshot.id())
    val devFiles = dev.newSnapshotReader().readFileIterator().asScala.map(_.file()).toList
    assert(devFiles.size == 2)

    val target = main.copy(singletonMap("branch", "dev"))
    val batch = new CompactProcedure.UnawareBucketCompactionPlan(target, null, null, null)
    val inputs = batch.tasks().asScala.flatMap(_.compactBefore().asScala)
    assert(inputs.map(_.fileName()).toSet == devFiles.map(_.fileName()).toSet)

    checkAnswer(
      sql("CALL sys.plan_compaction(table => '`T$branch_dev`')")
        .select("snapshot_id", "input_file_count", "input_bytes"),
      Row(snapshot.id(), 2L, devFiles.map(_.fileSize()).sum)
    )
  }

  test("compact preserves deletion vector planning for a REST branch override") {
    sql("""
          |CREATE TABLE T (id INT) TBLPROPERTIES (
          |  'bucket'='-1', 'write-only'='true', 'deletion-vectors.enabled'='true')
          |""".stripMargin)
    sql("CALL sys.create_branch(table => 'T', branch => 'dev')")
    sql("INSERT INTO T VALUES (1)")
    sql("INSERT INTO T VALUES (2)")
    sql("""
          |INSERT INTO `T$branch_dev`
          |SELECT /*+ COALESCE(1) */ * FROM VALUES (10), (11), (12) AS v(id)
          |""".stripMargin)
    sql("DELETE FROM `T$branch_dev` WHERE id = 10")

    val main = loadTable("T")
    val dev = loadTable("T$branch_dev")
    val snapshotId = dev.latestSnapshot().get().id()
    assert(main.latestSnapshot().get().id() == snapshotId)
    checkAnswer(
      sql("CALL sys.plan_compaction(table => '`T$branch_dev`')").select("input_file_count"),
      Row(1L))

    // A dynamic override retains the original catalog loader for deletion vector lookups.
    checkAnswer(
      sql("CALL sys.compact(table => 'T', options_map => map('branch', 'dev'))"),
      Row(true))
    assert(main.latestSnapshot().get().id() == snapshotId)
    assert(dev.latestSnapshot().get().id() == snapshotId)
    checkAnswer(sql("SELECT * FROM `T$branch_dev`"), Seq(Row(11), Row(12)))
  }

  test("compact preserves the idle check for a REST branch override") {
    sql("CREATE TABLE T (id INT) TBLPROPERTIES ('bucket'='-1', 'write-only'='true')")
    sql("CALL sys.create_branch(table => 'T', branch => 'dev')")
    (1 to 2).foreach(id => sql(s"INSERT INTO T VALUES ($id)"))
    Thread.sleep(3000)
    (3 to 4).foreach(id => sql(s"INSERT INTO `T$$branch_dev` VALUES ($id)"))

    val main = loadTable("T")
    val dev = loadTable("T$branch_dev")
    val snapshotId = dev.latestSnapshot().get().id()
    assert(main.latestSnapshot().get().id() == snapshotId)
    checkAnswer(
      sql("""
            |CALL sys.compact(table => '`T$branch_dev`', partition_idle_time => '3s',
            |                 options_map => map('branch', 'main'))
            |""".stripMargin),
      Row(true)
    )
    assert(main.latestSnapshot().get().id() == snapshotId)
    assert(dev.latestSnapshot().get().id() == snapshotId)
  }
}
