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

import org.apache.paimon.{Snapshot, TableType}
import org.apache.paimon.utils.ExceptionUtils

import org.apache.spark.sql.Row

import java.math.BigDecimal

class DataEvolutionMaterializedPreaggregatedJoinTest
  extends DataEvolutionMaterializedQueryTestBase {

  private val stageName = "pose_mv__mv_groups"
  private val definition =
    """WITH customer_totals AS (
      |  SELECT week_id, customer_id, SUM(amount) AS total
      |  FROM events GROUP BY week_id, customer_id
      |)
      |SELECT c.segment, SUM(t.total) AS revenue
      |FROM customers c JOIN customer_totals t ON t.customer_id = c.customer_id
      |GROUP BY c.segment""".stripMargin

  private def createInputs(): Unit = {
    sql(s"""CREATE TABLE events (id INT, week_id INT, customer_id INT, amount DECIMAL(10, 2))
           |TBLPROPERTIES ($dataEvolutionOptions)""".stripMargin)
    sql(
      s"CREATE TABLE customers (customer_id INT, segment STRING) TBLPROPERTIES ($dataEvolutionOptions)")
  }

  test("refresh a preaggregated join after either source changes") {
    withTable("events", "customers", "pose_mv", stageName) {
      createInputs()
      insertEvents(
        "(1, 1, 10, 6.50), (2, 2, 10, 3.50), (3, 1, 20, 5.25), (4, 1, 30, NULL), " +
          "(5, 1, 40, 1.25)")
      sql("INSERT INTO customers VALUES (10, 'north'), (20, 'south'), (30, 'south'), (40, 'east')")
      createView(definition)
      val stage = table(stageName)
      assert(stage.coreOptions().`type`() == TableType.TABLE)

      def stageSnapshot: Snapshot = stage.snapshotManager().latestSnapshot()

      def checkPositions(): Unit = {
        checkSourcePositions(stageSnapshot, Seq("events"))
        checkSourcePositions(targetSnapshot, Seq("customers"), Some(stageName))
      }

      checkPositions()
      checkAnswer(sql("SELECT * FROM pose_mv"), sql(definition))
      val originalStage = stageSnapshot
      val stable = targetSql("SELECT _ROW_ID FROM pose_mv WHERE segment = 'east'").head()
      val facts = table("events")
      val history = deltaFiles(facts, facts.snapshotManager().latestSnapshot()).head.fileName()

      sql("UPDATE customers SET segment = 'south' WHERE customer_id = 10")
      withUnavailableDataFile(facts, history) {
        sql("REFRESH MATERIALIZED VIEW pose_mv")
      }
      assert(stageSnapshot.id() == originalStage.id())
      checkPositions()
      checkAnswer(
        sql("SELECT * FROM pose_mv"),
        Seq(Row("east", new BigDecimal("1.25")), Row("south", new BigDecimal("15.25"))))
      val previous = targetSnapshot

      insertEvents("(6, 1, 10, 2.25)")
      sql("UPDATE customers SET segment = 'west' WHERE customer_id = 10")
      sql(
        "ALTER TABLE pose_mv SET TBLPROPERTIES ('commit.callbacks'='example.AbsentCommitCallback')")
      val failure = intercept[Exception](sql("REFRESH MATERIALIZED VIEW pose_mv"))
      assert(ExceptionUtils.findThrowable(failure, classOf[ClassNotFoundException]).isPresent)
      val published = stageSnapshot
      assert(published.id() == originalStage.id() + 1L)
      checkSourcePositions(published, Seq("events"))
      assert(targetSnapshot.id() == previous.id())
      assert(targetSnapshot.refreshState() == previous.refreshState())

      sql("ALTER TABLE pose_mv UNSET TBLPROPERTIES ('commit.callbacks')")
      spark.newSession().sql(s"REFRESH MATERIALIZED VIEW paimon.$dbName0.pose_mv")
      assert(stageSnapshot.id() == published.id())
      checkPositions()
      checkAnswer(
        sql("SELECT * FROM pose_mv"),
        Seq(
          Row("east", new BigDecimal("1.25")),
          Row("south", new BigDecimal("5.25")),
          Row("west", new BigDecimal("12.25"))))

      sql("INSERT INTO customers VALUES (10, 'west')")
      deleteWithDv(3)
      sql("REFRESH MATERIALIZED VIEW pose_mv")
      checkPositions()
      checkAnswer(
        sql("SELECT * FROM pose_mv"),
        Seq(
          Row("east", new BigDecimal("1.25")),
          Row("south", null),
          Row("west", new BigDecimal("24.50"))))
      checkAnswer(sql("SELECT * FROM pose_mv"), sql(definition))
      checkAnswer(targetSql("SELECT _ROW_ID FROM pose_mv WHERE segment = 'east'"), stable)
      val refreshedStage = stageSnapshot.id()
      val refreshedView = targetSnapshot.id()
      sql("REFRESH MATERIALIZED VIEW pose_mv")
      assert(stageSnapshot.id() == refreshedStage)
      assert(targetSnapshot.id() == refreshedView)
    }
  }

  test("refresh an aggregate over a raw join from both original sources") {
    withTable("events", "customers", "pose_mv", stageName) {
      createInputs()
      insertEvents("(1, 1, 10, 6.50)")
      sql("INSERT INTO customers VALUES (10, 'north')")
      createView("""SELECT c.segment, SUM(e.amount) AS revenue
                   |FROM events e JOIN customers c ON e.customer_id = c.customer_id
                   |GROUP BY c.segment""".stripMargin)
      checkSourcePositions(targetSnapshot, Seq("events", "customers"))
      checkAnswer(sql("SELECT * FROM pose_mv"), Row("north", new BigDecimal("6.50")))
    }
  }

  test("refresh a preaggregated self join from a single source snapshot") {
    withTable("events", "pose_mv", stageName) {
      sql(s"CREATE TABLE events (id INT, g INT) TBLPROPERTIES ($dataEvolutionOptions)")
      insertEvents("(1, 10)")
      val query =
        """WITH totals AS (SELECT g, COUNT(*) AS n FROM events GROUP BY g)
          |SELECT e.id, t.n FROM events e JOIN totals t ON e.g = t.g""".stripMargin
      createView(query)
      checkSourcePositions(targetSnapshot, Seq("events"))

      insertEvents("(2, 10)")
      checkQueryRefresh("*", query, Seq("events"))
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(1, 2L), Row(2, 2L)))
      assert(!paimonCatalog.listTables(dbName0).contains(stageName))
    }
  }
}
