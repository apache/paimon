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

import org.apache.spark.sql.Row

class DataEvolutionMaterializedCteTest extends DataEvolutionMaterializedQueryTestBase {

  test("refresh a chain of CTEs over three sources") {
    withTable("events", "archived_events", "annotations", "pose_mv") {
      Seq("events", "archived_events", "annotations").foreach {
        name =>
          sql(
            s"CREATE TABLE $name (id INT, k INT, value INT) TBLPROPERTIES ($dataEvolutionOptions)")
      }
      sql("INSERT INTO events VALUES (1, 7, 10), (2, 8, 20)")
      sql("INSERT INTO archived_events VALUES (3, 7, -1), (4, 9, 30)")
      sql("INSERT INTO annotations VALUES (11, 7, 100), (12, 8, 200), (13, 9, 300)")
      val definition =
        """WITH combined AS (
          |  SELECT id, k, value FROM events
          |  UNION ALL
          |  SELECT id, k, value FROM archived_events
          |), eligible AS (SELECT * FROM combined WHERE value > 0),
          |labelled AS (
          |  SELECT e.id AS event, a.id AS annotation, e.value + a.value AS total
          |  FROM eligible e JOIN annotations a ON e.k <=> a.k
          |)
          |SELECT event, annotation, total FROM labelled""".stripMargin
      createView(definition)
      val sources = Seq("events", "archived_events", "annotations")
      val first = targetSnapshot
      checkSourcePositions(first, sources)
      checkAnswer(
        sql("SELECT * FROM pose_mv"),
        Seq(Row(1, 11, 110), Row(2, 12, 220), Row(4, 13, 330)))
      val stable = targetSql("SELECT _ROW_ID FROM pose_mv WHERE event = 2").head()

      sql("UPDATE events SET value = 11 WHERE id = 1")
      sql("UPDATE archived_events SET value = 31 WHERE id = 3")
      deleteWithDv(13, "annotations")
      val refreshed = checkQueryRefresh("*", definition, sources)
      assert(refreshed.id() == first.id() + 1L)
      assert(refreshed.nextRowId() == first.nextRowId().longValue() + 2L)
      checkAnswer(
        sql("SELECT * FROM pose_mv"),
        Seq(Row(1, 11, 111), Row(2, 12, 220), Row(3, 11, 131)))
      checkAnswer(targetSql("SELECT _ROW_ID FROM pose_mv WHERE event = 2"), stable)
    }
  }

  test("track repeated references to one CTE with one source cursor") {
    withTable("events", "pose_mv") {
      sql(
        s"CREATE TABLE events (id INT, k INT, enabled BOOLEAN) TBLPROPERTIES ($dataEvolutionOptions)")
      insertEvents("(1, 7, true), (2, 7, true), (3, 7, false), (4, 8, true), (5, 8, true)")
      val definition =
        """WITH visible AS (SELECT id, k FROM events WHERE enabled)
          |SELECT a.id AS left_id, b.id AS right_id
          |FROM visible a JOIN visible b ON a.k = b.k
          |WHERE a.id < b.id""".stripMargin
      createView(definition)
      val first = targetSnapshot
      checkSourcePositions(first, Seq("events"))
      val stable = targetSql("SELECT _ROW_ID FROM pose_mv WHERE left_id = 4").head()

      sql("UPDATE events SET enabled = true WHERE id = 3")
      val added = checkQueryRefresh("*", definition, Seq("events"))
      assert(added.nextRowId() == first.nextRowId().longValue() + 2L)
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(1, 2), Row(1, 3), Row(2, 3), Row(4, 5)))
      checkAnswer(targetSql("SELECT _ROW_ID FROM pose_mv WHERE left_id = 4"), stable)

      deleteWithDv(2)
      val deleted = checkQueryRefresh("*", definition, Seq("events"))
      assert(deleted.nextRowId() == added.nextRowId())
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(1, 3), Row(4, 5)))
      checkAnswer(targetSql("SELECT _ROW_ID FROM pose_mv WHERE left_id = 4"), stable)
    }
  }

  test("resolve nested CTE names separately from qualified physical table names") {
    withSparkSQLConf(
      "spark.sql.caseSensitive" -> "false",
      "spark.sql.legacy.ctePrecedencePolicy" -> "CORRECTED") {
      withTable("events", "archived_events", "pose_mv") {
        Seq("events", "archived_events").foreach {
          name => sql(s"CREATE TABLE $name (id INT) TBLPROPERTIES ($dataEvolutionOptions)")
        }
        insertEvents("(1)")
        sql("INSERT INTO archived_events VALUES (2)")
        val definition =
          s"""WITH EVENTS AS (SELECT id FROM archived_events),
             |nested AS (
             |  WITH events AS (SELECT id FROM paimon.$dbName0.events)
             |  SELECT id FROM EVENTS
             |)
             |SELECT id FROM Events UNION ALL SELECT id FROM nested""".stripMargin
        createView(definition)
        val first = targetSnapshot
        checkAnswer(sql("SELECT id FROM pose_mv"), Seq(Row(1), Row(2)))
        checkSourcePositions(first, Seq("events", "archived_events"))

        insertEvents("(3)")
        sql("INSERT INTO archived_events VALUES (4)")
        val refreshed = checkQueryRefresh("*", definition, Seq("events", "archived_events"))
        assert(refreshed.nextRowId() == first.nextRowId().longValue() + 2L)
        checkAnswer(sql("SELECT id FROM pose_mv"), Seq(Row(1), Row(2), Row(3), Row(4)))
      }
    }
  }

  test("bind only reachable CTE sources and preserve definition order") {
    withTable("events", "annotations", "pose_mv") {
      Seq("events", "annotations").foreach {
        name => sql(s"CREATE TABLE $name (id INT) TBLPROPERTIES ($dataEvolutionOptions)")
      }
      insertEvents("(1)")
      sql("INSERT INTO annotations VALUES (9)")
      val definition =
        """WITH early AS (SELECT id FROM events),
          |     events AS (SELECT id FROM annotations)
          |SELECT id FROM early""".stripMargin
      createView(definition)
      val first = targetSnapshot
      checkAnswer(sql("SELECT id FROM pose_mv"), Row(1))
      checkSourcePositions(first, Seq("events"))
      sql("INSERT INTO annotations VALUES (10)")
      assert(checkQueryRefresh("*", definition, Seq("events")).id() == first.id())

      insertEvents("(2)")
      val refreshed = checkQueryRefresh("*", definition, Seq("events"))
      assert(refreshed.id() == first.id() + 1L)
      checkAnswer(sql("SELECT id FROM pose_mv"), Seq(Row(1), Row(2)))
    }
  }

  test("reject recursive CTEs in a materialized view") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val failure = intercept[IllegalArgumentException] {
        createView("WITH RECURSIVE source AS (SELECT id FROM events) SELECT id FROM source")
      }
      assert(failure.getMessage.contains("nonrecursive CTEs"))
      assert(!spark.catalog.tableExists("pose_mv"))
    }
  }

  test("resolve explicit CTE column aliases at creation and refresh") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, visible BOOLEAN) TBLPROPERTIES ($dataEvolutionOptions)")
      insertEvents("(1, true), (2, false)")
      val definition =
        """WITH selected(event_id, included) AS (SELECT id, visible FROM events)
          |SELECT event_id FROM selected WHERE included""".stripMargin
      createView(definition)
      val first = targetSnapshot
      checkSourcePositions(first, Seq("events"))
      val stable = targetSql("SELECT _ROW_ID FROM pose_mv WHERE event_id = 1").head()
      sql("UPDATE events SET visible = true WHERE id = 2")
      val refreshed = checkQueryRefresh("*", definition, Seq("events"))
      assert(refreshed.nextRowId() == first.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT event_id FROM pose_mv"), Seq(Row(1), Row(2)))
      checkAnswer(targetSql("SELECT _ROW_ID FROM pose_mv WHERE event_id = 1"), stable)
    }
  }

  test("resolve CTE sources in the view namespace on every refresh") {
    val other = "other_cte_namespace"
    val otherEvents = s"paimon.$other.events"
    sql(s"CREATE DATABASE paimon.$other")
    try {
      withTable("events", "pose_mv", otherEvents) {
        sql(s"CREATE TABLE events (id INT) TBLPROPERTIES ($dataEvolutionOptions)")
        sql(s"CREATE TABLE $otherEvents (id INT) TBLPROPERTIES ($dataEvolutionOptions)")
        insertEvents("(1)")
        sql(s"INSERT INTO $otherEvents VALUES (99)")
        val definition = "WITH selected AS (SELECT id FROM events) SELECT id FROM selected"
        createView(definition)
        val first = targetSnapshot
        insertEvents("(2)")

        sql(s"USE paimon.$other")
        try sql(s"REFRESH MATERIALIZED VIEW paimon.$dbName0.pose_mv")
        finally sql(s"USE paimon.$dbName0")

        val refreshed = targetSnapshot
        assert(refreshed.id() == first.id() + 1L)
        checkSourcePositions(refreshed, Seq("events"))
        checkAnswer(sql("SELECT id FROM pose_mv"), Seq(Row(1), Row(2)))
      }
    } finally {
      sql(s"DROP DATABASE paimon.$other")
    }
  }

  test("validate deterministic expressions in unused CTE definitions") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val failure = intercept[IllegalArgumentException] {
        createView("WITH unused AS (SELECT rand() AS value FROM events) SELECT id FROM events")
      }
      assert(failure.getMessage.contains("deterministic built-in expressions"))
      assert(!spark.catalog.tableExists("pose_mv"))
    }
  }
}
