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

import org.apache.paimon.Snapshot
import org.apache.paimon.types.DataTypes

import org.apache.spark.sql.Row

class DataEvolutionMaterializedCompoundGroupTest extends DataEvolutionMaterializedQueryTestBase {

  private def refresh(definition: String, sources: String*): Snapshot =
    checkQueryRefresh("*", definition, sources)

  test("prune unaffected composite groups when the output hides their keys") {
    withTable("events", "pose_mv") {
      sql(s"""CREATE TABLE events (id INT, tenant INT, zone INT, value INT, unused INT)
             |TBLPROPERTIES ($dataEvolutionOptions)""".stripMargin)
      insertEvents("(1, 7, 1, 10, 0), (2, 7, 1, 20, 0)")
      insertEvents("(3, 7, 2, 100, 0), (4, 7, 2, 200, 0)")
      val events = table("events")
      val unrelated = deltaFiles(events, events.latestSnapshot().get()).head.fileName()
      val definition =
        "SELECT count(*) AS n, max(value) AS maximum FROM events GROUP BY tenant, zone"
      createView(definition)
      val first = targetSnapshot
      checkSourcePositions(first, Seq("events"))
      val stable = targetSql("SELECT _ROW_ID FROM pose_mv WHERE maximum = 200").head()
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(2L, 20), Row(2L, 200)))

      sql("UPDATE events SET value = 21 WHERE id = 2")
      val pruned = withUnavailableDataFile(events, unrelated) {
        sql("REFRESH MATERIALIZED VIEW pose_mv")
        targetSnapshot
      }
      assert(pruned.id() == first.id() + 1L)
      assert(pruned.nextRowId() == first.nextRowId().longValue() + 1L)
      assert(refresh(definition, "events").id() == pruned.id())
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(2L, 21), Row(2L, 200)))
      checkAnswer(targetSql("SELECT _ROW_ID FROM pose_mv WHERE maximum = 200"), stable)

      sql("UPDATE events SET unused = 1 WHERE id = 1")
      val unchanged = refresh(definition, "events")
      assert(unchanged.id() == pruned.id() + 1L)
      assert(unchanged.nextRowId() == pruned.nextRowId())
      deleteWithDv(2)
      val smaller = refresh(definition, "events")
      assert(smaller.nextRowId() == unchanged.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(1L, 10), Row(2L, 200)))
      checkAnswer(targetSql("SELECT _ROW_ID FROM pose_mv WHERE maximum = 200"), stable)
    }
  }

  test("refresh counts and extrema over CTEs with an IN predicate and HAVING") {
    withTable("events", "annotations", "pose_mv") {
      sql(s"""CREATE TABLE events (id INT, tenant INT, k INT, score INT)
             |TBLPROPERTIES ($dataEvolutionOptions)""".stripMargin)
      sql(s"""CREATE TABLE annotations (id INT, k INT, enabled BOOLEAN)
             |TBLPROPERTIES ($dataEvolutionOptions)""".stripMargin)
      insertEvents("(1, 7, 9, 10), (2, 7, 9, 20)")
      insertEvents("(3, 8, 9, 30), (4, 8, 9, 40)")
      sql("INSERT INTO annotations VALUES (11, 9, true), (12, 10, false)")
      val definition =
        """WITH keys AS (SELECT k FROM annotations WHERE enabled),
          |     visible AS (SELECT id, tenant, k, score FROM events WHERE k IN (SELECT k FROM keys))
          |SELECT tenant, k, count(*) AS n, min(score) AS minimum, max(score) AS maximum
          |FROM visible GROUP BY tenant, k HAVING count(*) >= 2""".stripMargin
      createView(definition)
      val first = targetSnapshot
      val stable = targetSql("SELECT _ROW_ID FROM pose_mv WHERE tenant = 8").head()
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(7, 9, 2L, 10, 20), Row(8, 9, 2L, 30, 40)))

      sql("UPDATE events SET score = 21 WHERE id = 2")
      val updated = refresh(definition, "events", "annotations")
      assert(updated.nextRowId() == first.nextRowId().longValue() + 1L)
      checkAnswer(targetSql("SELECT _ROW_ID FROM pose_mv WHERE tenant = 8"), stable)
      deleteWithDv(1)
      val hidden = refresh(definition, "events", "annotations")
      assert(hidden.nextRowId() == updated.nextRowId())
      checkAnswer(sql("SELECT * FROM pose_mv"), Row(8, 9, 2L, 30, 40))

      sql("UPDATE annotations SET enabled = false WHERE id = 11")
      val none = refresh(definition, "events", "annotations")
      assert(none.nextRowId() == hidden.nextRowId())
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq.empty)
    }
  }

  test("prune grouping sets by their shared physical key") {
    withTable("events", "pose_mv") {
      sql(s"""CREATE TABLE events (id INT, tenant INT, zone INT, score INT)
             |TBLPROPERTIES ($dataEvolutionOptions)""".stripMargin)
      insertEvents("(1, 7, NULL, 10), (2, 7, 1, 20)")
      insertEvents("(3, 8, 1, 30), (4, 8, NULL, 40)")
      val events = table("events")
      val coldFile = deltaFiles(events, events.latestSnapshot().get()).head.fileName()
      val definition =
        """SELECT tenant, zone, grouping_id(tenant, zone) AS level,
          |       count(*) AS n, max(score) AS maximum
          |FROM events GROUP BY GROUPING SETS ((tenant, zone), (tenant))""".stripMargin
      createView(definition)
      val first = targetSnapshot
      def stableRows =
        targetSql("SELECT zone, level, _ROW_ID FROM pose_mv WHERE tenant = 8")
      val stable = stableRows.collect().toSeq
      checkAnswer(
        sql("SELECT level, n, maximum FROM pose_mv WHERE tenant = 7 AND zone IS NULL"),
        Seq(Row(0L, 1L, 10), Row(1L, 2L, 20)))

      sql("UPDATE events SET score = 21 WHERE id = 2")
      val updated = withUnavailableDataFile(events, coldFile) {
        sql("REFRESH MATERIALIZED VIEW pose_mv")
        targetSnapshot
      }
      assert(updated.nextRowId() == first.nextRowId().longValue() + 2L)
      assert(refresh(definition, "events").id() == updated.id())
      checkAnswer(
        sql("SELECT level, n, maximum FROM pose_mv WHERE tenant = 7 AND zone IS NULL"),
        Seq(Row(0L, 1L, 10), Row(1L, 2L, 21)))
      checkAnswer(stableRows, stable)
    }
  }

  test("refresh rollup counts through group moves, delete vectors, and truncate") {
    withTable("events", "pose_mv") {
      sql(s"""CREATE TABLE events (id INT, tenant INT, zone INT)
             |TBLPROPERTIES ($dataEvolutionOptions)""".stripMargin)
      val definition =
        """SELECT tenant, zone, grouping_id(tenant, zone) AS level, count(*) AS n
          |FROM events GROUP BY ROLLUP(tenant, zone)""".stripMargin
      createView(definition)
      val initial = targetSnapshot
      checkSourcePositions(initial, Seq("events"))
      insertEvents("(1, 7, NULL), (2, 7, 1)")
      insertEvents("(3, 8, 1)")
      val seeded = refresh(definition, "events")
      assert(seeded.id() == initial.id() + 1L)
      checkAnswer(sql("SELECT n FROM pose_mv WHERE level = 3"), Row(3L))
      val stable =
        targetSql("SELECT zone, level, _ROW_ID FROM pose_mv WHERE tenant = 8").collect().toSeq

      sql("UPDATE events SET zone = 2 WHERE id = 1")
      val moved = refresh(definition, "events")
      assert(moved.nextRowId() == seeded.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT n FROM pose_mv WHERE tenant = 7 AND zone = 2"), Row(1L))
      deleteWithDv(2)
      val deleted = refresh(definition, "events")
      assert(deleted.id() == moved.id() + 1L)
      checkAnswer(sql("SELECT n FROM pose_mv WHERE level = 3"), Row(2L))
      checkAnswer(targetSql("SELECT zone, level, _ROW_ID FROM pose_mv WHERE tenant = 8"), stable)

      sql("TRUNCATE TABLE events")
      val emptied = refresh(definition, "events")
      assert(emptied.id() == deleted.id() + 1L)
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq.empty)
    }
  }

  test("refresh CUBE when a real NULL shares the displayed grouping key") {
    withTable("events", "pose_mv") {
      sql(s"""CREATE TABLE events (id INT, tenant INT, zone INT)
             |TBLPROPERTIES ($dataEvolutionOptions)""".stripMargin)
      insertEvents("(1, NULL, NULL), (2, NULL, 1), (3, 7, NULL)")
      val definition =
        """SELECT tenant, zone, grouping_id(tenant, zone) AS level, count(*) AS n
          |FROM events GROUP BY CUBE(tenant, zone)""".stripMargin
      createView(definition)
      val first = targetSnapshot
      def nullGroups = sql("SELECT level, n FROM pose_mv WHERE tenant IS NULL AND zone IS NULL")
      checkAnswer(nullGroups, Seq(Row(0L, 1L), Row(1L, 2L), Row(2L, 2L), Row(3L, 3L)))

      deleteWithDv(1)
      val refreshed = refresh(definition, "events")
      assert(refreshed.nextRowId() == first.nextRowId().longValue() + 3L)
      checkAnswer(nullGroups, Seq(Row(1L, 1L), Row(2L, 1L), Row(3L, 2L)))
    }
  }

  test("keep a grouped COUNT DISTINCT when a duplicate remains after a DV deletion") {
    withTable("events", "pose_mv") {
      sql(s"""CREATE TABLE events (id INT, tenant INT, zone INT, v INT, label STRING)
             |TBLPROPERTIES ($dataEvolutionOptions)""".stripMargin)
      insertEvents("(1, 7, 1, 10, 'x'), (2, 7, 1, 10, 'x'), (3, 7, 1, 20, NULL)")
      insertEvents("(4, 8, 1, 30, 'stable')")
      val definition =
        "SELECT tenant, zone, count(DISTINCT v, label) AS n FROM events GROUP BY tenant, zone"
      createView(definition)
      val first = targetSnapshot
      val before = targetSql("SELECT tenant, _ROW_ID FROM pose_mv").collect().toSeq
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(7, 1, 1L), Row(8, 1, 1L)))

      deleteWithDv(1)
      val duplicate = refresh(definition, "events")
      assert(duplicate.nextRowId() == first.nextRowId())
      checkAnswer(targetSql("SELECT tenant, _ROW_ID FROM pose_mv"), before)
      deleteWithDv(2)
      val last = refresh(definition, "events")
      assert(last.nextRowId() == duplicate.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(7, 1, 0L), Row(8, 1, 1L)))
      checkAnswer(
        targetSql("SELECT tenant, _ROW_ID FROM pose_mv WHERE tenant = 8"),
        before.filter(_.getInt(0) == 8))
    }
  }

  test("refresh groups when only the second UNION ALL branch changes") {
    withTable("events", "annotations", "pose_mv") {
      Seq("events", "annotations").foreach {
        name =>
          sql(s"""CREATE TABLE $name (id INT, tenant INT, zone INT, value INT)
                 |TBLPROPERTIES ($dataEvolutionOptions)""".stripMargin)
      }
      insertEvents("(1, 7, 1, 10), (2, 8, 1, 100)")
      sql("INSERT INTO annotations VALUES (11, 7, 1, 20), (12, 9, 2, 200)")
      val definition =
        """WITH combined AS (
          | SELECT tenant, zone, value FROM events
          | UNION ALL SELECT tenant, zone, value FROM annotations
          |)
          |SELECT tenant, zone, count(*) AS n, max(value) AS maximum
          |FROM combined GROUP BY tenant, zone""".stripMargin
      createView(definition)
      val first = targetSnapshot
      val stable = targetSql("SELECT _ROW_ID FROM pose_mv WHERE tenant = 8").head()

      sql("UPDATE annotations SET value = 21 WHERE id = 11")
      val refreshed = refresh(definition, "events", "annotations")
      assert(refreshed.nextRowId() == first.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT * FROM pose_mv WHERE tenant = 7"), Row(7, 1, 2L, 21))
      checkAnswer(targetSql("SELECT _ROW_ID FROM pose_mv WHERE tenant = 8"), stable)
    }
  }

  test("group timestamp keys at Spark precision") {
    withTable("events", "pose_mv") {
      createTimestampEvents(DataTypes.TIMESTAMP(9))
      val definition =
        "SELECT captured_at, count(*) AS n, max(value) AS maximum FROM events GROUP BY captured_at"
      createView(definition)
      val first = targetSnapshot
      checkAnswer(sql("SELECT n, maximum FROM pose_mv"), Seq(Row(2L, 20), Row(1L, 90)))
      val stable = targetSql("SELECT _ROW_ID FROM pose_mv WHERE maximum = 90").head()
      deleteWithDv(1)
      val refreshed = refresh(definition, "events")
      assert(refreshed.nextRowId() == first.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT n, maximum FROM pose_mv"), Seq(Row(1L, 20), Row(1L, 90)))
      checkAnswer(targetSql("SELECT _ROW_ID FROM pose_mv WHERE maximum = 90"), stable)
    }
  }

  test("replay only affected decimal SUM and AVG groups") {
    withTable("events", "pose_mv") {
      sql(s"""CREATE TABLE events (id INT, tenant INT, zone INT, value DECIMAL(20, 4))
             |TBLPROPERTIES ($dataEvolutionOptions)""".stripMargin)
      insertEvents("(1, 7, 1, 1.0001), (2, 7, 1, NULL)")
      insertEvents("(3, 8, 1, 20.0000)")
      val source = table("events")
      val unrelated = deltaFiles(source, source.snapshotManager().latestSnapshot()).head.fileName()
      val definition =
        """SELECT tenant, zone, sum(value) AS total, avg(value) AS mean
          |FROM events GROUP BY tenant, zone""".stripMargin
      createView(definition)
      val first = targetSnapshot
      val stable = targetSql("SELECT _ROW_ID FROM pose_mv WHERE tenant = 8").head()
      sql("UPDATE events SET value = 2.0002 WHERE id = 2")
      val refreshed = checkQueryRefreshWithoutFile("events", unrelated, definition)
      assert(refreshed.id() == first.id() + 1L)
      assert(refreshed.nextRowId() == first.nextRowId().longValue() + 1L)
      checkAnswer(
        sql("SELECT total = 3.0003 AND mean = 1.500150 FROM pose_mv WHERE tenant = 7"),
        Row(true))
      checkAnswer(targetSql("SELECT _ROW_ID FROM pose_mv WHERE tenant = 8"), stable)
    }
  }

  test("reject unsupported compound aggregate functions") {
    withTable("events", "pose_mv") {
      sql(s"""CREATE TABLE events (id INT, tenant INT, zone INT, value INT)
             |TBLPROPERTIES ($dataEvolutionOptions)""".stripMargin)
      val failure = intercept[IllegalArgumentException] {
        createView("SELECT stddev(value) FROM events GROUP BY tenant, zone")
      }
      assert(failure.getMessage.contains("A compound materialized aggregate requires GROUP BY"))
      assert(!spark.catalog.tableExists("pose_mv"))
    }
  }
}
