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
import org.apache.spark.sql.execution.QueryExecution
import org.apache.spark.sql.paimon.Utils
import org.apache.spark.sql.util.QueryExecutionListener

import java.util.concurrent.atomic.AtomicBoolean

class DataEvolutionMergeInsertAntijoinTest extends PaimonSparkTestBase {

  private val source =
    """(SELECT DISTINCT tenant, id, CAST(NULL AS STRING) AS payload, 'D' AS op FROM batch
      | UNION ALL SELECT tenant, id, payload, 'I' AS op FROM batch) s""".stripMargin

  private def withReplacementTables(body: => Unit): Unit = {
    withSparkSQLConf(
      "spark.paimon.write.use-v2-write" -> "false",
      "spark.sql.adaptive.enabled" -> "true",
      "spark.sql.adaptive.coalescePartitions.enabled" -> "true",
      // In Spark test mode this rule requests V2 statistics before scan pushdown.
      "spark.sql.optimizer.excludedRules" ->
        "org.apache.spark.sql.catalyst.optimizer.PushDownLeftSemiAntiJoin"
    ) {
      withTable("target") {
        withTempView("batch") {
          sql("""CREATE TABLE target (tenant INT, id INT, payload STRING) TBLPROPERTIES (
                |'bucket'='-1', 'row-tracking.enabled'='true', 'data-evolution.enabled'='true',
                |'deletion-vectors.enabled'='true')""".stripMargin)
          sql("INSERT INTO target VALUES (7,1,'old'),(8,1,'outside'),(7,2,'keep')")
          sql("""CREATE TEMPORARY VIEW batch AS SELECT * FROM VALUES
                |(7,1,'new'),(7,1,'new'),(8,1,'appended'),(7,4,'inserted')
                |AS input(tenant,id,payload)""".stripMargin)
          body
        }
      }
    }
  }

  test("disjoint INSERT skips the anti join and publishes replacement in one snapshot") {
    withReplacementTables {
      val before = loadTable("target").snapshotManager().latestSnapshotId()
      val old = sql("SELECT tenant,id,payload,_ROW_ID FROM target").collect().toSet
      val antiJoin = new AtomicBoolean(false)
      val listener = new QueryExecutionListener {
        override def onSuccess(name: String, qe: QueryExecution, nanos: Long): Unit = {
          if (qe.executedPlan.toString.contains("LeftAnti")) antiJoin.set(true)
        }
        override def onFailure(name: String, qe: QueryExecution, e: Exception): Unit = {}
      }
      Utils.waitUntilEventEmpty(spark)
      spark.listenerManager.register(listener)
      try {
        sql(s"""MERGE INTO target t USING $source
               |ON 'D'=s.op AND t.tenant=s.tenant AND t.id=s.id AND t.tenant=7
               |WHEN MATCHED THEN DELETE
               |WHEN NOT MATCHED AND s.op='I' THEN
               |INSERT (tenant,id,payload) VALUES (s.tenant,s.id,s.payload)""".stripMargin).collect()
        Utils.waitUntilEventEmpty(spark)
      } finally {
        spark.listenerManager.unregister(listener)
      }
      checkAnswer(
        sql("SELECT * FROM target"),
        Seq(
          Row(8, 1, "outside"),
          Row(7, 2, "keep"),
          Row(7, 1, "new"),
          Row(7, 1, "new"),
          Row(8, 1, "appended"),
          Row(7, 4, "inserted")))
      val current = sql("SELECT tenant,id,payload,_ROW_ID FROM target").collect()
      assert(
        current.filter(r => Set("outside", "keep").contains(r.getString(2))).forall(old.contains))
      assert(current.map(_.getLong(3)).distinct.length == current.length)
      assert(!current.exists(_.getLong(3) == old.find(_.getString(2) == "old").get.getLong(3)))
      assert(loadTable("target").snapshotManager().latestSnapshotId() == before + 1)
      assert(!antiJoin.get(), "INSERT must not read the target through a LeftAnti join")
    }
  }

  test("overlapping INSERT condition still filters matched source rows") {
    withReplacementTables {
      sql(s"""MERGE INTO target t USING $source
             |ON s.op='D' AND t.tenant=s.tenant AND t.id=s.id AND t.tenant=7
             |WHEN MATCHED THEN DELETE
             |WHEN NOT MATCHED AND s.op='D' THEN
             |INSERT (tenant,id,payload) VALUES (s.tenant,s.id,'unmatched')""".stripMargin).collect()
      checkAnswer(
        sql("SELECT * FROM target"),
        Seq(
          Row(8, 1, "outside"),
          Row(7, 2, "keep"),
          Row(8, 1, "unmatched"),
          Row(7, 4, "unmatched")))
    }
  }

  for ((reuse, persist) <- Seq((false, false), (true, false), (false, true))) {
    test(s"disjoint INSERT preserves UPDATE, join reuse=$reuse, source persist=$persist") {
      withReplacementTables {
        sql(s"""ALTER TABLE target SET TBLPROPERTIES
               |('data-evolution.merge-into.join-reuse'='$reuse',
               | 'data-evolution.merge-into.source-persist'='$persist')""".stripMargin)
        val before = loadTable("target").snapshotManager().latestSnapshotId()
        val originalRowId = sql("SELECT _ROW_ID FROM target WHERE payload='old'").head().getLong(0)
        withInsertPlan(expectAntiJoin = false, expectSharedJoin = reuse) {
          sql("""MERGE INTO target t USING (
                |  SELECT * FROM VALUES (7,1,'updated','U'),(7,1,'fresh','I'),
                |    (7,4,'inserted','J'),(7,2,'ignored',CAST(NULL AS STRING))
                |    AS source(tenant,id,payload,op)
                |) s ON s.op='U' AND t.tenant=s.tenant AND t.id=s.id
                |WHEN MATCHED THEN UPDATE SET payload=s.payload
                |WHEN NOT MATCHED AND s.op='I' THEN INSERT (tenant,id,payload)
                |  VALUES (s.tenant,s.id,s.payload)
                |WHEN NOT MATCHED AND 'J'=s.op THEN INSERT (tenant,id,payload)
                |  VALUES (s.tenant,s.id,s.payload)""".stripMargin).collect()
        }
        checkAnswer(
          sql("SELECT * FROM target"),
          Seq(
            Row(7, 1, "updated"),
            Row(8, 1, "outside"),
            Row(7, 2, "keep"),
            Row(7, 1, "fresh"),
            Row(7, 4, "inserted")))
        checkAnswer(
          sql("SELECT _ROW_ID FROM target WHERE payload='updated'"),
          Seq(Row(originalRowId)))
        assert(loadTable("target").snapshotManager().latestSnapshotId() == before + 1)
      }
    }
  }

  test("one overlapping INSERT action keeps the anti join and action precedence") {
    withReplacementTables {
      withInsertPlan(expectAntiJoin = true) {
        sql("""MERGE INTO target t USING (
              |  SELECT * FROM VALUES (7,1,'updated','U'),(7,1,'fresh','I'),(7,4,'new','U')
              |    AS source(tenant,id,payload,op)
              |) s ON s.op='U' AND t.tenant=s.tenant AND t.id=s.id
              |WHEN MATCHED THEN UPDATE SET payload=s.payload
              |WHEN NOT MATCHED AND s.op='I' THEN INSERT (tenant,id,payload)
              |  VALUES (s.tenant,s.id,s.payload)
              |WHEN NOT MATCHED AND s.op='U' THEN INSERT (tenant,id,payload)
              |  VALUES (s.tenant,s.id,'first')
              |WHEN NOT MATCHED AND s.op='U' THEN INSERT (tenant,id,payload)
              |  VALUES (s.tenant,s.id,'second')""".stripMargin).collect()
      }
      checkAnswer(
        sql("SELECT * FROM target"),
        Seq(
          Row(7, 1, "updated"),
          Row(8, 1, "outside"),
          Row(7, 2, "keep"),
          Row(7, 1, "fresh"),
          Row(7, 4, "first")))
    }
  }

  test("disjoint INSERT skips the anti join without a matched action") {
    withReplacementTables {
      withInsertPlan(expectAntiJoin = false) {
        sql("""MERGE INTO target t USING (
              |  SELECT * FROM VALUES (7,1,'existing','U'),(7,1,'fresh','I')
              |    AS source(tenant,id,payload,op)
              |) s ON s.op='U' AND t.tenant=s.tenant AND t.id=s.id
              |WHEN NOT MATCHED AND s.op='I' THEN INSERT (tenant,id,payload)
              |  VALUES (s.tenant,s.id,s.payload)""".stripMargin).collect()
      }
      checkAnswer(
        sql("SELECT * FROM target"),
        Seq(Row(7, 1, "old"), Row(8, 1, "outside"), Row(7, 2, "keep"), Row(7, 1, "fresh")))
    }
  }

  test("source-only INSERT preserves the not-matched-by-source DELETE") {
    withReplacementTables {
      val before = loadTable("target").snapshotManager().latestSnapshotId()
      sql("""MERGE INTO target t USING (
            |  SELECT * FROM VALUES (7,1,'updated','U'),(8,1,'fresh','I')
            |    AS source(tenant,id,payload,op)
            |) s ON s.op='U' AND t.tenant=s.tenant AND t.id=s.id
            |WHEN MATCHED THEN UPDATE SET payload=s.payload
            |WHEN NOT MATCHED AND s.op='I' THEN INSERT (tenant,id,payload)
            |  VALUES (s.tenant,s.id,s.payload)
            |WHEN NOT MATCHED BY SOURCE AND t.tenant=8 THEN DELETE""".stripMargin).collect()
      checkAnswer(
        sql("SELECT * FROM target"),
        Seq(Row(7, 1, "updated"), Row(7, 2, "keep"), Row(8, 1, "fresh")))
      assert(loadTable("target").snapshotManager().latestSnapshotId() == before + 1)
    }
  }

  private def withInsertPlan(expectAntiJoin: Boolean, expectSharedJoin: Boolean = false)(
      body: => Unit): Unit = {
    val antiJoin = new AtomicBoolean(false)
    val sharedJoin = new AtomicBoolean(false)
    val listener = new QueryExecutionListener {
      override def onSuccess(name: String, qe: QueryExecution, nanos: Long): Unit = {
        val plan = qe.executedPlan.toString
        if (plan.contains("LeftAnti")) antiJoin.set(true)
        if (plan.contains("FullOuter") && plan.contains("InMemoryTableScan")) sharedJoin.set(true)
      }
      override def onFailure(name: String, qe: QueryExecution, e: Exception): Unit = {}
    }
    Utils.waitUntilEventEmpty(spark)
    spark.listenerManager.register(listener)
    try {
      body
      Utils.waitUntilEventEmpty(spark)
      assert(antiJoin.get() == expectAntiJoin)
      assert(sharedJoin.get() == expectSharedJoin)
    } finally {
      spark.listenerManager.unregister(listener)
    }
  }

  test("failed append leaves the original snapshot visible") {
    withReplacementTables {
      val before = loadTable("target").snapshotManager().latestSnapshotId()
      val rows = sql("SELECT *,_ROW_ID FROM target").collect().toSeq
      val error = intercept[Exception] {
        sql(
          s"""MERGE INTO target t USING $source
             |ON s.op='D' AND t.tenant=s.tenant AND t.id=s.id AND t.tenant=7
             |WHEN MATCHED THEN DELETE
             |WHEN NOT MATCHED AND s.op='I' THEN
             |INSERT (tenant,id,payload) VALUES (s.tenant,s.id,
             |CASE WHEN s.id=4 THEN raise_error('append failed') ELSE s.payload END)""".stripMargin)
          .collect()
      }
      assert(
        Iterator
          .iterate[Throwable](error)(_.getCause)
          .takeWhile(_ != null)
          .exists(e => Option(e.getMessage).exists(_.contains("append failed"))))
      assert(loadTable("target").snapshotManager().latestSnapshotId() == before)
      checkAnswer(sql("SELECT *,_ROW_ID FROM target"), rows)
    }
  }
}
