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

import org.apache.paimon.TableType
import org.apache.paimon.utils.ExceptionUtils

import org.apache.spark.sql.Row

import scala.collection.JavaConverters._

class DataEvolutionMaterializedCdcLatestTest extends DataEvolutionMaterializedQueryTestBase {

  private val stageName = "pose_mv__mv_latest"
  private val definition =
    """WITH ranked AS (
      |  SELECT order_id, status, deleted,
      |    ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY revision DESC, id DESC) AS rn
      |  FROM events
      |)
      |SELECT status, COUNT(*) AS n FROM ranked WHERE rn = 1 AND NOT deleted GROUP BY status""".stripMargin

  private def createEvents(): Unit =
    sql(s"""CREATE TABLE events (id INT, order_id INT, revision INT, status STRING, deleted BOOLEAN)
           |PARTITIONED BY (order_id) TBLPROPERTIES ($dataEvolutionOptions)""".stripMargin)

  test("refresh a CDC summary from committed latest rows and resume a failed refresh") {
    withTable("events", "pose_mv", stageName) {
      createEvents()
      createView(definition)
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq.empty[Row])
      val latest = table(stageName)
      assert(latest.coreOptions().`type`() == TableType.TABLE)
      assert(latest.rowType().getFieldNames.asScala.toSeq == Seq("order_id", "status"))

      def latestSnapshot = latest.snapshotManager().latestSnapshot()

      def refresh(): Unit = {
        sql("REFRESH MATERIALIZED VIEW pose_mv")
        checkSourcePositions(latestSnapshot, Seq("events"))
        checkSourcePositions(targetSnapshot, Nil, Some(stageName))
      }

      insertEvents("(1, 10, 1, 'new', false), (2, 10, 2, 'paid', false)")
      insertEvents("(3, 20, 1, 'sent', false), (4, 20, 2, 'sent', false)")
      val history = table("events")
      val otherOrderFile =
        deltaFiles(history, history.snapshotManager().latestSnapshot()).head.fileName()
      refresh()
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row("paid", 1L), Row("sent", 1L)))
      val previousLatest = latestSnapshot
      val previousView = targetSnapshot
      val unchanged = targetSql("SELECT _ROW_ID FROM pose_mv WHERE status = 'sent'").head()

      insertEvents("(5, 10, 1, 'old', false)")
      withUnavailableDataFile(history, otherOrderFile) {
        refresh()
      }
      assert(latestSnapshot.id() == previousLatest.id() + 1L)
      assert(latestSnapshot.nextRowId() == previousLatest.nextRowId())
      assert(targetSnapshot.id() == previousView.id() + 1L)
      assert(targetSnapshot.nextRowId() == previousView.nextRowId())
      checkAnswer(sql("SELECT * FROM pose_mv"), sql(definition))

      insertEvents("(6, 10, 3, NULL, true), (7, 10, 2, 'partial', false)")
      refresh()
      checkAnswer(sql(s"SELECT * FROM $stageName"), Row(20, "sent"))
      checkAnswer(sql("SELECT * FROM pose_mv"), Row("sent", 1L))

      deleteWithDv(6)
      refresh()
      checkAnswer(sql(s"SELECT * FROM $stageName"), Seq(Row(10, "partial"), Row(20, "sent")))
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row("partial", 1L), Row("sent", 1L)))
      val beforeFailure = targetSnapshot
      val beforeLatest = latestSnapshot

      sql("DELETE FROM events WHERE id = 7")
      sql(
        "ALTER TABLE pose_mv SET TBLPROPERTIES ('commit.callbacks'='example.AbsentCommitCallback')")
      val error = intercept[Exception](sql("REFRESH MATERIALIZED VIEW pose_mv"))
      assert(ExceptionUtils.findThrowable(error, classOf[ClassNotFoundException]).isPresent)
      val published = latestSnapshot
      assert(published.id() == beforeLatest.id() + 1L)
      checkSourcePositions(published, Seq("events"))
      assert(targetSnapshot.id() == beforeFailure.id())
      checkAnswer(sql(s"SELECT * FROM $stageName"), Seq(Row(10, "paid"), Row(20, "sent")))

      sql("ALTER TABLE pose_mv UNSET TBLPROPERTIES ('commit.callbacks')")
      spark.newSession().sql(s"REFRESH MATERIALIZED VIEW paimon.$dbName0.pose_mv")
      assert(latestSnapshot.id() == published.id())
      checkSourcePositions(targetSnapshot, Nil, Some(stageName))
      checkAnswer(sql("SELECT * FROM pose_mv"), sql(definition))
      checkAnswer(targetSql("SELECT _ROW_ID FROM pose_mv WHERE status = 'sent'"), unchanged)
      val refreshed = targetSnapshot
      refresh()
      assert(latestSnapshot.id() == published.id())
      assert(targetSnapshot.id() == refreshed.id())
    }
  }

  test("retain the rank bound when filtering a deletion marker") {
    val candidates = "pose_mv__mv_candidates"
    withTable("events", "pose_mv", candidates) {
      createEvents()
      insertEvents("(1, 10, 1, 'new', false), (2, 10, 2, 'paid', false), (3, 10, 3, NULL, true)")
      createView(definition.replace("rn = 1", "rn <= 2"))
      checkSourcePositions(targetSnapshot, Nil, Some(candidates))
      checkAnswer(sql("SELECT * FROM pose_mv"), Row("paid", 1L))

      deleteWithDv(3)
      sql("REFRESH MATERIALIZED VIEW pose_mv")
      checkSourcePositions(table(candidates).snapshotManager().latestSnapshot(), Seq("events"))
      checkSourcePositions(targetSnapshot, Nil, Some(candidates))
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row("new", 1L), Row("paid", 1L)))
    }
  }
}
