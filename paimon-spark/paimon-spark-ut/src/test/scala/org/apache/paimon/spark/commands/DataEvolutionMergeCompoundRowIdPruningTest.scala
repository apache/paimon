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

package org.apache.paimon.spark.commands

import org.apache.paimon.spark.PaimonSparkTestBase

import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.plans.logical.{Deduplicate, Join, LogicalPlan, MergeRows, SubqueryAlias}
import org.apache.spark.sql.execution.QueryExecution
import org.apache.spark.sql.paimon.Utils
import org.apache.spark.sql.util.QueryExecutionListener

class DataEvolutionMergeCompoundRowIdPruningTest extends PaimonSparkTestBase {

  private def isTargetFilePruningJoinPlan(plan: LogicalPlan): Boolean = {
    plan.collectFirst { case _: Deduplicate => true }.nonEmpty &&
    plan.collectFirst { case _: Join => true }.nonEmpty &&
    plan.collectFirst {
      case SubqueryAlias(identifier, _) if identifier.name == "_left" => true
    }.nonEmpty &&
    plan.collectFirst { case _: MergeRows => true }.isEmpty
  }

  private def executeAndAssertPruningPath(expectShortcut: Boolean)(block: => Unit): Unit = {
    @volatile var hasTargetFilePruningJoin = false
    val listener = new QueryExecutionListener {
      override def onSuccess(funcName: String, qe: QueryExecution, durationNs: Long): Unit = {
        if (isTargetFilePruningJoinPlan(qe.analyzed)) {
          hasTargetFilePruningJoin = true
        }
      }

      override def onFailure(funcName: String, qe: QueryExecution, exception: Exception): Unit = {}
    }
    Utils.waitUntilEventEmpty(spark)
    spark.listenerManager.register(listener)
    try {
      block
      Utils.waitUntilEventEmpty(spark)
    } finally {
      spark.listenerManager.unregister(listener)
    }
    if (expectShortcut) {
      assert(!hasTargetFilePruningJoin, "Expected _ROW_ID pruning shortcut without target join.")
    } else {
      assert(hasTargetFilePruningJoin, "Expected fallback to target file-pruning join.")
    }
  }

  test(
    "Data Evolution MERGE INTO with source filter and _ROW_ID uses shortcut and skips unmatched indexed partition") {
    withTable("t", "s") {
      sql("""CREATE TABLE t (id INT, val INT, pt STRING) TBLPROPERTIES (
            |  'bucket'='-1',
            |  'row-tracking.enabled'='true',
            |  'data-evolution.enabled'='true',
            |  'global-index.column-update-action'='THROW_ERROR'
            |) PARTITIONED BY (pt)""".stripMargin)

      // 'p0' holds row IDs 0..99 with a BTree global index on val; 'p1' holds 100..199 unindexed.
      spark
        .range(0, 100)
        .selectExpr("CAST(id AS INT) AS id", "CAST(id AS INT) AS val", "'p0' AS pt")
        .writeTo("t")
        .append()
      spark
        .range(100, 200)
        .selectExpr("CAST(id AS INT) AS id", "CAST(id AS INT) AS val", "'p1' AS pt")
        .writeTo("t")
        .append()

      sql(
        "CALL sys.create_global_index(table => 'test.t', index_column => 'val', " +
          "index_type => 'btree', partitions => 'pt=\"p0\"')")

      // Source has an inactive row targeting 'p0' (op='noop') and an active update targeting 'p1',
      // plus a NULL _ROW_ID row that triggers INSERT.
      sql("CREATE TABLE s (rid BIGINT, id INT, val INT, op STRING, pt STRING)")
      sql("""INSERT INTO s VALUES
            |  (5L, 5, 8888, 'noop', 'p0'),
            |  (105L, 105, 9999, 'update', 'p1'),
            |  (CAST(NULL AS BIGINT), 900, 9000, 'noop', 'p1')
            |""".stripMargin)

      // Source filter s.op = 'update' alone must be pushed to sourceDss before resolving
      // _FIRST_ROW_IDs so indexed 'p0' is neither rewritten nor rejected by global-index checks.
      executeAndAssertPruningPath(expectShortcut = true) {
        sql(
          """MERGE INTO t
            |USING s
            |ON s.rid = t._ROW_ID AND s.op = 'update'
            |WHEN MATCHED THEN UPDATE SET val = s.val
            |WHEN NOT MATCHED AND s.rid IS NULL THEN INSERT (id, val, pt) VALUES (s.id, s.val, s.pt)
            |""".stripMargin)
      }

      // Combining a source-only filter with a target partition filter also stays on the shortcut.
      sql("""INSERT OVERWRITE s VALUES
            |  (6L, 6, 7777, 'noop', 'p0'),
            |  (106L, 106, 9998, 'update', 'p1')
            |""".stripMargin)
      executeAndAssertPruningPath(expectShortcut = true) {
        sql(
          """MERGE INTO t
            |USING s
            |ON s.rid = t._ROW_ID AND s.op = 'update' AND t.pt = 'p1'
            |WHEN MATCHED THEN UPDATE SET val = s.val
            |WHEN NOT MATCHED AND s.rid IS NULL THEN INSERT (id, val, pt) VALUES (s.id, s.val, s.pt)
            |""".stripMargin)
      }

      checkAnswer(
        sql("SELECT id, val, pt FROM t WHERE id IN (5, 6, 105, 106, 900) ORDER BY id"),
        Seq(
          Row(5, 5, "p0"),
          Row(6, 6, "p0"),
          Row(105, 9999, "p1"),
          Row(106, 9998, "p1"),
          Row(900, 9000, "p1"))
      )
      checkAnswer(sql("SELECT count(*) FROM t"), Seq(Row(201)))
    }
  }

  test(
    "Data Evolution MERGE INTO with cross-table residual condition falls back safely without touching indexed partition") {
    withTable("t", "s") {
      sql("""CREATE TABLE t (id INT, tenant STRING, val INT, pt STRING) TBLPROPERTIES (
            |  'bucket'='-1',
            |  'row-tracking.enabled'='true',
            |  'data-evolution.enabled'='true',
            |  'global-index.column-update-action'='THROW_ERROR'
            |) PARTITIONED BY (pt)""".stripMargin)

      spark
        .range(0, 100)
        .selectExpr(
          "CAST(id AS INT) AS id",
          "'t0' AS tenant",
          "CAST(id AS INT) AS val",
          "'p0' AS pt")
        .writeTo("t")
        .append()
      spark
        .range(100, 200)
        .selectExpr(
          "CAST(id AS INT) AS id",
          "'t1' AS tenant",
          "CAST(id AS INT) AS val",
          "'p1' AS pt")
        .writeTo("t")
        .append()

      sql(
        "CALL sys.create_global_index(table => 'test.t', index_column => 'val', " +
          "index_type => 'btree', partitions => 'pt=\"p0\"')")

      // (rid=0, tenant='other') does not match 'p0' due to t.tenant = s.tenant, so fallback join
      // must filter out 'p0' before DataEvolutionTableDataWrite & global-index conflict checks.
      sql("CREATE TABLE s (rid BIGINT, tenant STRING, val INT)")
      sql("""INSERT INTO s VALUES
            |  (0L, 'other', 10),
            |  (105L, 't1', 2020)
            |""".stripMargin)

      executeAndAssertPruningPath(expectShortcut = false) {
        sql("""MERGE INTO t
              |USING s
              |ON t._ROW_ID = s.rid AND t.tenant = s.tenant
              |WHEN MATCHED THEN UPDATE SET val = s.val
              |""".stripMargin)
      }

      checkAnswer(
        sql("SELECT id, val FROM t WHERE id IN (0, 105) ORDER BY id"),
        Seq(Row(0, 0), Row(105, 2020)))
    }
  }

  test("Data Evolution MERGE INTO compound _ROW_ID DELETE with source filter and OR fallback") {
    withTable("t", "s") {
      sql("""CREATE TABLE t (id INT, tenant STRING, val INT) TBLPROPERTIES (
            |  'bucket'='-1',
            |  'row-tracking.enabled'='true',
            |  'data-evolution.enabled'='true',
            |  'deletion-vectors.enabled'='true'
            |)""".stripMargin)

      for (batch <- 0 until 4) {
        val startId = batch * 50
        spark
          .range(startId, startId + 50)
          .selectExpr("CAST(id AS INT) AS id", s"'t$batch' AS tenant", "CAST(id AS INT) AS val")
          .writeTo("t")
          .append()
      }

      sql("CREATE TABLE s (rid BIGINT, id INT, op STRING, new_val INT)")
      sql("""INSERT INTO s VALUES
            |  (102L, 102, 'delete', 1111),
            |  (103L, 103, 'skip', 2222)
            |""".stripMargin)

      // Source filter first, t._ROW_ID = s.rid second: uses shortcut and deletes only id=102.
      executeAndAssertPruningPath(expectShortcut = true) {
        sql("""MERGE INTO t
              |USING s
              |ON s.op = 'delete' AND t._ROW_ID = s.rid
              |WHEN MATCHED THEN DELETE
              |""".stripMargin)
      }

      checkAnswer(sql("SELECT count(*) FROM t WHERE id IN (102, 103)"), Seq(Row(1)))
      checkAnswer(sql("SELECT id, val FROM t WHERE id = 103"), Seq(Row(103, 103)))

      // OR condition must fall back cleanly instead of treating t._ROW_ID = s.rid as conjunctive.
      sql("INSERT OVERWRITE s VALUES (0L, 160, 'update', 7777)")
      executeAndAssertPruningPath(expectShortcut = false) {
        sql("""MERGE INTO t
              |USING s
              |ON t._ROW_ID = s.rid OR t.id = s.id
              |WHEN MATCHED THEN UPDATE SET val = s.new_val
              |""".stripMargin)
      }
      checkAnswer(
        sql("SELECT id, val FROM t WHERE id IN (0, 160) ORDER BY id"),
        Seq(Row(0, 7777), Row(160, 7777)))
    }
  }

  Seq("THROW_ERROR", "DROP_PARTITION_INDEX").foreach {
    action =>
      test(
        s"Data Evolution MERGE INTO compound _ROW_ID with deletion vectors falls back and retains global index under $action") {
        withTable("t", "s") {
          sql(s"""CREATE TABLE t (id INT, val INT, pt STRING) TBLPROPERTIES (
                 |  'bucket'='-1',
                 |  'row-tracking.enabled'='true',
                 |  'data-evolution.enabled'='true',
                 |  'deletion-vectors.enabled'='true',
                 |  'global-index.column-update-action'='$action'
                 |) PARTITIONED BY (pt)""".stripMargin)

          spark
            .range(0, 100)
            .selectExpr("CAST(id AS INT) AS id", "CAST(id AS INT) AS val", "'p0' AS pt")
            .writeTo("t")
            .append()
          spark
            .range(100, 200)
            .selectExpr("CAST(id AS INT) AS id", "CAST(id AS INT) AS val", "'p1' AS pt")
            .writeTo("t")
            .append()

          sql("DELETE FROM t WHERE _ROW_ID = 5")
          sql(
            "CALL sys.create_global_index(table => 'test.t', index_column => 'val', " +
              "index_type => 'btree', partitions => 'pt=\"p0\"')")

          val indexesBefore =
            sql("SELECT index_type, file_name FROM `t$table_indexes` WHERE index_type = 'btree'")
              .collect()
              .toSeq
          assert(indexesBefore.nonEmpty)

          sql("CREATE TABLE s (rid BIGINT, val INT, op STRING)")
          sql("INSERT INTO s VALUES (5L, 888, 'update'), (105L, 999, 'update')")

          executeAndAssertPruningPath(expectShortcut = false) {
            sql("""MERGE INTO t
                  |USING s
                  |ON s.rid = t._ROW_ID AND s.op = 'update'
                  |WHEN MATCHED THEN UPDATE SET val = s.val
                  |""".stripMargin)
          }

          checkAnswer(
            sql("SELECT index_type, file_name FROM `t$table_indexes` WHERE index_type = 'btree'"),
            indexesBefore)
          checkAnswer(sql("SELECT val FROM t WHERE id = 105"), Seq(Row(999)))
          checkAnswer(sql("SELECT count(*) FROM t WHERE id = 5"), Seq(Row(0)))
          checkAnswer(sql("SELECT count(*) FROM t"), Seq(Row(199)))
        }
      }
  }
}
