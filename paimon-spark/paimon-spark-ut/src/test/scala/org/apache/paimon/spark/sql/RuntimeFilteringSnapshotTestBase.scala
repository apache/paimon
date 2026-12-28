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

package org.apache.paimon.spark.sql

import org.apache.paimon.spark.PaimonSparkTestBase
import org.apache.paimon.spark.read.BaseScan

import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.execution.datasources.v2.BatchScanExec

/** A scan filtered by a runtime filter reads the snapshot it was planned on. */
abstract class RuntimeFilteringSnapshotTestBase extends PaimonSparkTestBase {

  import testImplicits._

  private val forcedDpp: Seq[(String, String)] = Seq(
    "spark.sql.optimizer.dynamicPartitionPruning.enabled" -> "true",
    "spark.sql.optimizer.dynamicPartitionPruning.reuseBroadcastOnly" -> "false",
    "spark.sql.optimizer.dynamicPartitionPruning.useStats" -> "false",
    "spark.sql.optimizer.dynamicPartitionPruning.fallbackFilterRatio" -> "100",
    "spark.sql.autoBroadcastJoinThreshold" -> "-1",
    "spark.sql.adaptive.enabled" -> "false"
  )

  private val selfJoin = "SELECT a.id, b.id FROM T a JOIN T b ON a.pt = b.pt WHERE a.flag = 1"

  /**
   * Plans `df`, runs `commit` before the runtime filter is evaluated, then collects. Returns the
   * rows and the scan the runtime filter was pushed to.
   */
  private def collectAfter(df: DataFrame)(commit: => Unit): (Seq[Row], BaseScan) = {
    val plan = df.queryExecution.executedPlan
    commit
    val rows = df.collect().toSeq
    val filtered = plan.collect { case s: BatchScanExec if s.runtimeFilters.nonEmpty => s.scan }
    val scan = filtered match {
      case Seq(s: BaseScan) => s
      case other => fail(s"Expected one runtime-filtered Paimon scan, found $other in $plan")
    }
    assert(scan.pushedRuntimePartitionFilters.nonEmpty, plan)
    (rows, scan)
  }

  test("DPP-filtered side of a self-join reads the snapshot its peer reads") {
    withTable("T") {
      sql("CREATE TABLE T (id INT, flag INT, pt STRING) PARTITIONED BY (pt)")
      // Partition z is planned and then removed by the runtime filter.
      sql("INSERT INTO T VALUES (1, 1, 'a'), (9, 0, 'z')")
      withSparkSQLConf(forcedDpp: _*) {
        val (rows, scan) = collectAfter(sql(selfJoin)) {
          sql("INSERT OVERWRITE T PARTITION (pt = 'a') VALUES (5, 1)")
        }
        assert(rows == Seq(Row(1, 1)))
        assert(scan.inputSplits.length == 1)
      }
    }
  }

  test("bucketed scan filtered by DPP reports no bucket a later commit added") {
    withTable("T") {
      sql("""CREATE TABLE T (id INT, pt STRING) PARTITIONED BY (pt)
            |TBLPROPERTIES ('bucket' = '4', 'bucket-key' = 'id',
            |  'scan.preserve-data-grouping' = 'true')""".stripMargin)
      sql("INSERT INTO T VALUES (1, 'a')")
      withTempView("dim") {
        Seq(("a", 1), ("b", 1), ("c", 0)).toDF("pt", "flag").createOrReplaceTempView("dim")
        withSparkSQLConf(forcedDpp :+ ("spark.sql.sources.v2.bucketing.enabled" -> "true"): _*) {
          val df = sql("SELECT f.id FROM T f JOIN dim d ON f.pt = d.pt WHERE d.flag = 1")
          val (rows, _) = collectAfter(df) {
            sql("INSERT INTO T SELECT CAST(id AS INT), 'b' FROM range(2, 40)")
          }
          assert(rows == Seq(Row(1)))
        }
      }
    }
  }

  test("DPP on a branch-fallback table reads the snapshots of both branches it planned on") {
    for (
      option <- Seq("scan.fallback-branch", "scan.primary-branch"); onOther <- Seq(false, true)
    ) {
      withTable("T") {
        sql("CREATE TABLE T (id INT, flag INT, pt STRING) PARTITIONED BY (pt)")
        sql("CALL sys.create_branch('test.T', 'other')")
        sql(s"ALTER TABLE T SET TBLPROPERTIES ('$option' = 'other')")
        sql("INSERT INTO `T$branch_other` VALUES (2, 1, 'b')")
        sql("INSERT INTO T VALUES (1, 1, 'a'), (9, 0, 'z')")
        withSparkSQLConf(forcedDpp: _*) {
          val (rows, scan) = collectAfter(sql(selfJoin)) {
            if (onOther) sql("INSERT OVERWRITE `T$branch_other` PARTITION (pt = 'b') VALUES (6, 1)")
            else sql("INSERT OVERWRITE T PARTITION (pt = 'a') VALUES (5, 1)")
          }
          assert(rows.sortBy(_.getInt(0)) == Seq(Row(1, 1), Row(2, 2)), s"$option $onOther")
          assert(scan.inputSplits.length == 2, s"$option $onOther")
        }
      }
    }
  }

  test("DPP on a fallback table whose main branch has no snapshot reads the other branch") {
    withTable("T") {
      sql("CREATE TABLE T (id INT, flag INT, pt STRING) PARTITIONED BY (pt)")
      sql("CALL sys.create_branch('test.T', 'other')")
      sql("ALTER TABLE T SET TBLPROPERTIES ('scan.fallback-branch' = 'other')")
      sql("INSERT INTO `T$branch_other` VALUES (2, 1, 'b')")
      assert(loadTable("T").snapshotManager().latestSnapshot() == null)
      withSparkSQLConf(forcedDpp: _*) {
        val (rows, _) = collectAfter(sql(selfJoin)) {
          sql("INSERT OVERWRITE `T$branch_other` PARTITION (pt = 'b') VALUES (6, 1)")
        }
        assert(rows == Seq(Row(2, 2)))
      }
    }
  }
}
