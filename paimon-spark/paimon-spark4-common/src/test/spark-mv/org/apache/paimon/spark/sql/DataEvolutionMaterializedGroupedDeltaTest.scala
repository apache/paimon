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

import org.apache.spark.sql.Row

class DataEvolutionMaterializedGroupedDeltaTest extends DataEvolutionMaterializedQueryTestBase {

  test("refresh grouped distinct counts from committed member changes") {
    val stageName = "pose_mv__mv_groups"
    withTable("events", "pose_mv", stageName) {
      sql(s"""CREATE TABLE events (id INT, week_id INT, channel INT, user_id INT)
             |TBLPROPERTIES ($dataEvolutionOptions)""".stripMargin)
      val definition =
        """SELECT week_id AS week, channel, COUNT(DISTINCT user_id) AS n
          |FROM events GROUP BY week_id, channel""".stripMargin
      createView(definition)
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq.empty[Row])

      def stageSnapshot: Snapshot = table(stageName).snapshotManager().latestSnapshot()

      def refresh(): Unit = {
        sql("REFRESH MATERIALIZED VIEW pose_mv")
        checkSourcePositions(stageSnapshot, Seq("events"))
        checkSourcePositions(targetSnapshot, Seq(stageName))
      }

      insertEvents(
        "(1, 10, 1, 7), (2, 10, 1, 7), (3, 10, 1, NULL), (4, 10, 2, NULL), " +
          "(5, 11, 1, 8), (6, NULL, 1, 9)")
      refresh()
      checkAnswer(
        sql("SELECT * FROM pose_mv"),
        Seq(Row(10, 1, 1L), Row(10, 2, 0L), Row(11, 1, 1L), Row(null, 1, 1L)))
      val initial = targetSnapshot
      val untouched =
        targetSql("SELECT _ROW_ID FROM pose_mv WHERE week = 10 AND channel = 2").head()
      val source = table("events")
      val history = deltaFiles(source, source.snapshotManager().latestSnapshot()).head.fileName()

      insertEvents("(7, 10, 1, 7), (8, 11, 1, 8)")
      withUnavailableDataFile(source, history) {
        refresh()
      }
      assert(targetSnapshot.id() == initial.id() + 1L)
      assert(targetSnapshot.nextRowId() == initial.nextRowId())
      checkAnswer(
        sql(
          s"SELECT _paimon_mv_member_count FROM $stageName " +
            "WHERE week_id = 10 AND channel = 1 AND user_id = 7"),
        Row(3L))

      deleteWithDv(1)
      deleteWithDv(2)
      refresh()
      assert(targetSnapshot.nextRowId() == initial.nextRowId())
      checkAnswer(sql("SELECT n FROM pose_mv WHERE week = 10 AND channel = 1"), Row(1L))

      deleteWithDv(7)
      refresh()
      checkAnswer(sql("SELECT n FROM pose_mv WHERE week = 10 AND channel = 1"), Row(0L))
      checkAnswer(
        sql(s"SELECT user_id FROM $stageName WHERE week_id = 10 AND channel = 1"),
        Row(null))

      deleteWithDv(3)
      sql("UPDATE events SET week_id = NULL WHERE id = 5")
      refresh()
      checkAnswer(sql("SELECT * FROM pose_mv"), sql(definition))
      checkAnswer(sql("SELECT n FROM pose_mv WHERE week IS NULL"), Row(2L))
      checkAnswer(
        targetSql("SELECT _ROW_ID FROM pose_mv WHERE week = 10 AND channel = 2"),
        untouched)
      val latestStage = stageSnapshot.id()
      val latestView = targetSnapshot.id()
      refresh()
      assert(stageSnapshot.id() == latestStage)
      assert(targetSnapshot.id() == latestView)
    }
  }

  test("route a single grouping key with a distinct count through an intermediate table") {
    val stageName = "pose_mv__mv_groups"
    withTable("events", "pose_mv", stageName) {
      sql(s"CREATE TABLE events (g INT, user_id INT) TBLPROPERTIES ($dataEvolutionOptions)")
      insertEvents("(1, 7), (1, 7), (1, NULL), (2, NULL)")
      createView("SELECT g, COUNT(DISTINCT user_id) AS n FROM events GROUP BY g")
      checkSourcePositions(targetSnapshot, Seq(stageName))
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(1, 1L), Row(2, 0L)))
      insertEvents("(1, 8)")
      sql("REFRESH MATERIALIZED VIEW pose_mv")
      checkSourcePositions(targetSnapshot, Seq(stageName))
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(1, 2L), Row(2, 0L)))
    }
  }

  test("update grouped sums and averages from projected aggregate values") {
    withTable("events", "pose_mv") {
      sql(s"""CREATE TABLE events (id INT, g INT, zone INT, value INT)
             |TBLPROPERTIES ($dataEvolutionOptions)""".stripMargin)
      insertEvents("(1, 7, 1, -2147483648)")
      val source = table("events")
      val hotFile = deltaFiles(source, source.snapshotManager().latestSnapshot()).head.fileName()
      insertEvents("(2, 7, 1, 2147483647), (3, 9, 1, 8), (4, 9, 1, NULL), (5, 9, 1, NULL)")
      insertEvents("(6, 7, 2, 90)")
      val definition =
        """SELECT g, zone, count(*) AS n, count(value) AS n_values,
          |sum(value) AS total, avg(value) AS mean FROM events GROUP BY g, zone""".stripMargin
      createView(definition)
      val initial = targetSnapshot
      val stable = targetSql("SELECT _ROW_ID FROM pose_mv WHERE zone = 2").head()
      def refreshHot(): Snapshot = checkQueryRefreshWithoutFile("events", hotFile, definition)

      sql("UPDATE events SET value = -1 WHERE id = 2")
      val updated = refreshHot()
      assert(updated.id() == initial.id() + 1L)
      assert(updated.nextRowId() == initial.nextRowId().longValue() + 1L)
      checkAnswer(
        sql("SELECT * FROM pose_mv WHERE g = 7 AND zone = 1"),
        Row(7, 1, 2L, 2L, -2147483649L, -1073741824.5))

      sql("UPDATE events SET g = 9 WHERE id = 2")
      val moved = refreshHot()
      assert(moved.nextRowId() == updated.nextRowId().longValue() + 2L)
      checkAnswer(sql("SELECT * FROM pose_mv WHERE g = 9"), Row(9, 1, 4L, 2L, 7L, 3.5))

      deleteWithDv(3)
      refreshHot()
      deleteWithDv(2)
      refreshHot()
      checkAnswer(sql("SELECT * FROM pose_mv WHERE g = 9"), Row(9, 1, 2L, 0L, null, null))
      checkAnswer(targetSql("SELECT _ROW_ID FROM pose_mv WHERE zone = 2"), stable)
    }
  }

  test("apply filtered count changes and remove the last row of a group") {
    withTable("events", "pose_mv") {
      sql(s"""CREATE TABLE events (id INT, g INT, zone INT, value INT, enabled BOOLEAN)
             |TBLPROPERTIES ($dataEvolutionOptions)""".stripMargin)
      sql("""INSERT INTO events SELECT /*+ COALESCE(1) */ int(id), 7, 1, int(id), true
            |FROM range(1, 17)""".stripMargin)
      val source = table("events")
      val hotFile = deltaFiles(source, source.snapshotManager().latestSnapshot()).head.fileName()
      insertEvents(
        "(20, 7, 1, 20, false), (21, 7, 1, NULL, true), (22, 9, 1, NULL, true), " +
          "(23, NULL, 1, 23, true), (24, 7, 1, NULL, true)")
      val definition =
        """SELECT g, zone, count(*) AS n, count(value) FILTER (WHERE enabled) AS active
          |FROM events GROUP BY g, zone""".stripMargin
      createView(definition)
      val initial = targetSnapshot
      def refreshHot(): Snapshot = checkQueryRefreshWithoutFile("events", hotFile, definition)

      sql("UPDATE events SET enabled = true WHERE id = 20")
      val updated = refreshHot()
      assert(updated.nextRowId() == initial.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT n, active FROM pose_mv WHERE g = 7"), Row(19L, 17L))

      sql("UPDATE events SET g = NULL WHERE id = 21")
      val moved = refreshHot()
      assert(moved.nextRowId() == updated.nextRowId().longValue() + 2L)
      checkAnswer(sql("SELECT n, active FROM pose_mv WHERE g IS NULL"), Row(2L, 1L))

      deleteWithDv(22)
      val deleted = refreshHot()
      assert(deleted.nextRowId() == moved.nextRowId())
      checkAnswer(sql("SELECT n FROM pose_mv WHERE g = 9"), Seq.empty[Row])

      val stable = targetSql("SELECT g, _ROW_ID FROM pose_mv").collect().toSeq
      sql("UPDATE events SET g = CASE WHEN id = 21 THEN 7 ELSE NULL END WHERE id IN (21, 24)")
      val swapped = refreshHot()
      assert(swapped.id() == deleted.id() + 1L)
      assert(swapped.nextRowId() == deleted.nextRowId())
      checkAnswer(targetSql("SELECT g, _ROW_ID FROM pose_mv"), stable)
    }
  }

  test("merge append-only counts, sums, and extrema without a projected row count") {
    withTable("events", "pose_mv") {
      sql(s"""CREATE TABLE events (id INT, g INT, zone INT, value INT, enabled BOOLEAN)
             |TBLPROPERTIES ($dataEvolutionOptions)""".stripMargin)
      sql("""INSERT INTO events SELECT /*+ COALESCE(1) */ int(id), 7, 1, 10, true
            |FROM range(100, 1124)""".stripMargin)
      val source = table("events")
      val hotFile = deltaFiles(source, source.snapshotManager().latestSnapshot()).head.fileName()
      insertEvents("(6, 99, 1, 15, true), (7, NULL, 1, 2, true)")
      val definition =
        """SELECT g, zone, count(value) FILTER (WHERE enabled) AS n,
          |sum(value) FILTER (WHERE enabled) AS total,
          |min(value) FILTER (WHERE enabled) AS lo, max(value) FILTER (WHERE enabled) AS hi
          |FROM events WHERE id > 0 GROUP BY g, zone""".stripMargin
      createView(definition)
      val initial = targetSnapshot
      val stable = targetSql("SELECT _ROW_ID FROM pose_mv WHERE g = 99").head()

      insertEvents(
        "(3, 7, 1, 5, true), (4, 7, 1, 20, true), (8, 7, 1, 100, false), " +
          "(9, 99, 1, NULL, true), (10, 8, 1, NULL, true), (11, NULL, 1, 9, true), " +
          "(-1, 77, 1, 99, true)")
      // An update to a newly allocated row is part of the appended result.
      sql("UPDATE events SET value = 21 WHERE id = 4")
      val appended = checkQueryRefreshWithoutFile("events", hotFile, definition)
      assert(appended.id() == initial.id() + 1L)
      assert(appended.nextRowId() == initial.nextRowId().longValue() + 3L)
      checkAnswer(
        sql("SELECT * FROM pose_mv"),
        Seq(
          Row(7, 1, 1026L, 10266L, 5, 21),
          Row(8, 1, 0L, null, null, null),
          Row(null, 1, 2L, 11L, 2, 9),
          Row(99, 1, 1L, 15L, 15, 15)))
      checkAnswer(targetSql("SELECT _ROW_ID FROM pose_mv WHERE g = 99"), stable)

      deleteWithDv(3)
      checkQueryRefresh("*", definition, Seq("events"))
      checkAnswer(sql("SELECT lo, hi FROM pose_mv WHERE g = 7"), Row(10, 21))
      deleteWithDv(10)
      checkQueryRefresh("*", definition, Seq("events"))
      checkAnswer(sql("SELECT * FROM pose_mv WHERE g = 8"), Seq.empty[Row])
    }
  }

  test("skip unchanged average and HAVING values with hidden grouping keys") {
    withTable("events", "pose_mv") {
      sql(s"""CREATE TABLE events (id INT, g INT, zone INT, value INT, marker INT)
             |TBLPROPERTIES ($dataEvolutionOptions)""".stripMargin)
      insertEvents("(1, 7, 1, 30, 1)")
      val source = table("events")
      val hotFile = deltaFiles(source, source.snapshotManager().latestSnapshot()).head.fileName()
      insertEvents("(2, 7, 1, 10, 1), (3, 7, 1, 20, NULL)")
      insertEvents("(4, 9, 1, 100, 1), (5, 9, 1, 100, 1)")
      val definition =
        "SELECT avg(value) AS mean FROM events GROUP BY g, zone HAVING count(marker) >= 2"
      createView(definition)
      val initial = targetSnapshot
      val stable = targetSql("SELECT _ROW_ID FROM pose_mv WHERE mean = 20").head()

      sql("""UPDATE events SET value = CASE id WHEN 2 THEN 11 WHEN 3 THEN 19 ELSE 102 END
            |WHERE id IN (2, 3, 4)""".stripMargin)
      val updated = checkQueryRefreshWithoutFile("events", hotFile, definition)
      assert(updated.id() == initial.id() + 1L)
      assert(updated.nextRowId() == initial.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT mean FROM pose_mv"), Seq(Row(20.0), Row(101.0)))
      checkAnswer(targetSql("SELECT _ROW_ID FROM pose_mv WHERE mean = 20"), stable)

      sql("UPDATE events SET marker = NULL WHERE id = 2")
      val suppressed = checkQueryRefresh("*", definition, Seq("events"))
      assert(suppressed.nextRowId() == updated.nextRowId())
      checkAnswer(sql("SELECT mean FROM pose_mv"), Row(101.0))
    }
  }

  test("replay complete numeric groups over a LEFT JOIN across changing join keys") {
    withTable("events", "annotations", "pose_mv") {
      sql(s"""CREATE TABLE events (id INT, g INT, zone INT, jkey INT)
             |TBLPROPERTIES ($dataEvolutionOptions)""".stripMargin)
      sql(s"""CREATE TABLE annotations (id INT, jkey INT, value INT)
             |TBLPROPERTIES ($dataEvolutionOptions)""".stripMargin)
      insertEvents("(1, 7, 1, 10), (2, 7, 1, 20)")
      insertEvents("(99, 8, 1, 90)")
      val source = table("events")
      val unrelated = deltaFiles(source, source.snapshotManager().latestSnapshot()).head.fileName()
      sql("INSERT INTO annotations VALUES (11, 10, 4), (12, 10, 6), (13, 20, 10)")
      val definition =
        """SELECT e.g, e.zone, sum(a.value) AS total, avg(a.value) AS mean
          |FROM events e LEFT JOIN annotations a ON e.jkey = a.jkey
          |GROUP BY e.g, e.zone""".stripMargin
      createView(definition)
      val initial = targetSnapshot
      val stable = targetSql("SELECT _ROW_ID FROM pose_mv WHERE g = 8").head()
      val sources = Seq("events", "annotations")

      sql("UPDATE events SET jkey = 10 WHERE id = 2")
      sql("UPDATE annotations SET value = 8 WHERE id = 11")
      sql("INSERT INTO annotations VALUES (14, 20, 30)")
      val updated = withUnavailableDataFile(source, unrelated) {
        sql("REFRESH MATERIALIZED VIEW pose_mv")
        targetSnapshot
      }
      assert(checkQueryRefresh("*", definition, sources).id() == updated.id())
      assert(updated.nextRowId() == initial.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT total, mean FROM pose_mv WHERE g = 7"), Row(28L, 7.0))

      deleteWithDv(11, "annotations")
      deleteWithDv(12, "annotations")
      checkQueryRefresh("*", definition, sources)
      checkAnswer(sql("SELECT total, mean FROM pose_mv WHERE g = 7"), Row(null, null))
      checkAnswer(targetSql("SELECT _ROW_ID FROM pose_mv WHERE g = 8"), stable)
    }
  }

  test("preserve filtered measure semantics when applying signed numeric changes") {
    withTable("events", "pose_mv") {
      sql(s"""CREATE TABLE events (id INT, g INT, zone INT, value INT, enabled BOOLEAN)
             |TBLPROPERTIES ($dataEvolutionOptions)""".stripMargin)
      insertEvents("(1, 7, 1, 50, true)")
      val source = table("events")
      val hotFile = deltaFiles(source, source.snapshotManager().latestSnapshot()).head.fileName()
      insertEvents("(2, 7, 1, 20, true), (3, 7, 1, NULL, false)")
      val definition =
        """SELECT g, zone, count(*) AS n,
          |count(value) FILTER (WHERE enabled) AS n_values,
          |sum(value) FILTER (WHERE enabled) AS total
          |FROM events GROUP BY g, zone""".stripMargin
      createView(definition)
      val initial = targetSnapshot

      sql("UPDATE events SET enabled = false WHERE id = 2")
      val updated = checkQueryRefreshWithoutFile("events", hotFile, definition)
      assert(updated.id() == initial.id() + 1L)
      checkAnswer(sql("SELECT n, n_values, total FROM pose_mv"), Row(3L, 1L, 50L))

      deleteWithDv(3)
      val deleted = checkQueryRefreshWithoutFile("events", hotFile, definition)
      assert(deleted.nextRowId() == updated.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT n, n_values, total FROM pose_mv"), Row(2L, 1L, 50L))
    }
  }

  test("preserve Spark's ANSI evaluation for computed filtered aggregate inputs") {
    withSQLConf("spark.sql.ansi.enabled" -> "true") {
      withTable("events", "pose_mv") {
        sql(s"""CREATE TABLE events (id INT, g INT, zone INT, divisor INT, enabled BOOLEAN)
               |TBLPROPERTIES ($dataEvolutionOptions)""".stripMargin)
        insertEvents("(1, 7, 1, 2, true), (2, 7, 1, 5, false)")
        val definition =
          """SELECT g, zone, count(*) AS n,
            |count(CAST(100 DIV divisor AS INT)) FILTER (WHERE enabled) AS n_values,
            |sum(CAST(100 DIV divisor AS INT)) FILTER (WHERE enabled) AS total
            |FROM events GROUP BY g, zone""".stripMargin
        createView(definition)
        val initial = targetSnapshot
        sql("UPDATE events SET divisor = 0 WHERE id = 2")
        val direct = intercept[ArithmeticException](sql(definition).collect())
        val refreshed =
          intercept[ArithmeticException](sql("REFRESH MATERIALIZED VIEW pose_mv"))
        assert(direct.getMessage.contains("DIVIDE_BY_ZERO"))
        assert(refreshed.getMessage.contains("DIVIDE_BY_ZERO"))
        assert(targetSnapshot.id() == initial.id())
        assert(targetSnapshot.refreshState() == initial.refreshState())
        checkAnswer(sql("SELECT n, n_values, total FROM pose_mv"), Row(2L, 1L, 50L))
      }
    }
  }

  test("apply a distributed batch of grouped changes and preserve an untouched group") {
    withTable("events", "pose_mv") {
      sql(s"""CREATE TABLE events (id INT, g INT, zone INT, value INT)
             |TBLPROPERTIES ($dataEvolutionOptions)""".stripMargin)
      sql("""INSERT INTO events SELECT /*+ COALESCE(1) */ int(id), int(id), 1, 10
            |FROM range(0, 140)""".stripMargin)
      insertEvents("(1000, 1000, 1, 90)")
      val definition =
        """SELECT g, zone, count(*) AS n, count(value) AS n_values, sum(value) AS total
          |FROM events GROUP BY g, zone""".stripMargin
      createView(definition)
      val initial = targetSnapshot
      val stable = targetSql("SELECT _ROW_ID FROM pose_mv WHERE g = 1000").head()

      sql("UPDATE events SET value = 11 WHERE id < 140")
      val updated = checkQueryRefresh("*", definition, Seq("events"))
      assert(updated.nextRowId() == initial.nextRowId().longValue() + 140L)
      checkAnswer(sql("SELECT count(*) FROM pose_mv WHERE total = 11"), Row(140L))
      checkAnswer(targetSql("SELECT _ROW_ID FROM pose_mv WHERE g = 1000"), stable)
    }
  }

  test("replay numeric grouping sets only for the affected shared key") {
    withTable("events", "pose_mv") {
      sql(s"""CREATE TABLE events (id INT, g INT, zone INT, value INT)
             |TBLPROPERTIES ($dataEvolutionOptions)""".stripMargin)
      insertEvents("(1, 7, NULL, 11), (2, 7, 1, 13)")
      insertEvents("(99, 8, 1, 90)")
      val source = table("events")
      val unrelated = deltaFiles(source, source.snapshotManager().latestSnapshot()).head.fileName()
      val definition =
        """SELECT g, zone, grouping_id(g, zone) AS level, sum(value) AS total, avg(value) AS mean
          |FROM events GROUP BY GROUPING SETS ((g, zone), (g))""".stripMargin
      createView(definition)
      val initial = targetSnapshot
      val stable = targetSql("SELECT level, _ROW_ID FROM pose_mv WHERE g = 8").collect().toSeq

      sql("UPDATE events SET value = 15 WHERE id = 2")
      val refreshed = checkQueryRefreshWithoutFile("events", unrelated, definition)
      assert(refreshed.nextRowId() == initial.nextRowId().longValue() + 2L)
      checkAnswer(
        sql("SELECT zone, level, total, mean FROM pose_mv WHERE g = 7"),
        Seq(Row(null, 0L, 11L, 11.0), Row(1, 0L, 15L, 15.0), Row(null, 1L, 26L, 13.0)))
      checkAnswer(targetSql("SELECT level, _ROW_ID FROM pose_mv WHERE g = 8"), stable)
    }
  }

  test("evaluate the original query when the pinned row bound cannot prove exact decimal replay") {
    withTable("events", "pose_mv") {
      sql(s"""CREATE TABLE events (id INT, g INT, zone INT, value DECIMAL(38, 0))
             |TBLPROPERTIES ($dataEvolutionOptions)""".stripMargin)
      insertEvents("(1, 7, 1, 1), (2, 7, 1, 2), (3, 8, 1, 9)")
      val definition = "SELECT g, zone, sum(value) AS total FROM events GROUP BY g, zone"
      createView(definition)
      val initial = targetSnapshot

      sql("UPDATE events SET value = 3 WHERE id = 2")
      val refreshed = checkQueryRefresh("*", definition, Seq("events"))
      assert(refreshed.id() == initial.id() + 1L)
      assert(refreshed.commitKind() == Snapshot.CommitKind.OVERWRITE)
      assert(refreshed.nextRowId() == initial.nextRowId().longValue() + 2L)
      checkAnswer(sql("SELECT total = 4 FROM pose_mv WHERE g = 7"), Row(true))
    }
  }

  for (
    (select, name) <- Seq(
      ("SELECT g, zone FROM grouped", "unused"),
      ("SELECT g, zone, mean FROM grouped WHERE g = 7", "filtered"))
  ) {
    test(s"leave $name ANSI aggregate arguments to the original query") {
      withSQLConf("spark.sql.ansi.enabled" -> "true") {
        withTable("events", "pose_mv") {
          sql(s"""CREATE TABLE events (id INT, g INT, zone INT, raw STRING)
                 |TBLPROPERTIES ($dataEvolutionOptions)""".stripMargin)
          insertEvents("(1, 7, 1, '10'), (2, 8, 1, '20'), (3, 8, 1, '21'), (4, 8, 2, '22')")
          val definition = s"""WITH grouped AS (
                              | SELECT g, zone, avg(CAST(raw AS INT)) AS mean
                              | FROM events GROUP BY g, zone
                              |)
                              |$select""".stripMargin
          createView(definition)
          val initial = targetSnapshot
          val stable = targetSql("SELECT g, _ROW_ID FROM pose_mv").collect().toSeq

          sql("UPDATE events SET zone = 2, raw = 'bad' WHERE id = 2")
          val refreshed = checkQueryRefresh("*", definition, Seq("events"))
          assert(refreshed.id() == initial.id() + 1L)
          assert(refreshed.nextRowId() == initial.nextRowId())
          checkAnswer(targetSql("SELECT g, _ROW_ID FROM pose_mv"), stable)
        }
      }
    }
  }
}
