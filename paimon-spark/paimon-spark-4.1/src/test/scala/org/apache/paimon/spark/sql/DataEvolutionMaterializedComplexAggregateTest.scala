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
import org.apache.paimon.table.source.DataSplit
import org.apache.paimon.types.DataTypes

import org.apache.spark.sql.Row

import scala.collection.JavaConverters._

class DataEvolutionMaterializedComplexAggregateTest extends DataEvolutionMaterializedQueryTestBase {

  test("refresh a filtered scalar sum without evaluating excluded division by zero") {
    withTable("events", "annotations", "pose_mv") {
      Seq("events", "annotations").foreach {
        name =>
          sql(
            s"CREATE TABLE $name (id INT, value INT, enabled BOOLEAN) TBLPROPERTIES ($dataEvolutionOptions)")
      }
      insertEvents("(1, 0, false), (2, 2, true), (3, 4, true)")
      val definition = "SELECT sum(10 DIV value) FILTER (WHERE enabled) AS total " +
        "FROM (SELECT * FROM events UNION ALL SELECT * FROM annotations)"
      createView(definition)
      val initial = checkQueryRefresh("*", definition, Seq("events", "annotations"))
      checkAnswer(sql("SELECT * FROM pose_mv"), Row(7L))
      sql("UPDATE events SET enabled = false WHERE id = 2")
      val updated = checkQueryRefresh("*", definition, Seq("events", "annotations"))
      checkAnswer(sql("SELECT * FROM pose_mv"), Row(2L))
      assert(updated.id() == initial.id() + 1L)
    }
  }

  test("preserve native ANSI errors and progress for computed distinct arguments") {
    withSQLConf("spark.sql.ansi.enabled" -> "true") {
      withTable("events", "annotations", "pose_mv") {
        Seq("events", "annotations").foreach {
          name =>
            sql(
              s"CREATE TABLE $name (value STRING, enabled BOOLEAN) TBLPROPERTIES ($dataEvolutionOptions)")
        }
        insertEvents("('10', true)")
        val definition = "SELECT count(DISTINCT cast(value AS INT)) FILTER (WHERE enabled) AS n " +
          "FROM (SELECT * FROM events UNION ALL SELECT * FROM annotations)"
        createView(definition)
        val initial = checkQueryRefresh("*", definition, Seq("events", "annotations"))
        insertEvents("('invalid', false)")
        assert(
          intercept[Exception](sql(definition).collect()).getMessage.contains("CAST_INVALID_INPUT"))
        assert(
          intercept[Exception](sql("REFRESH MATERIALIZED VIEW pose_mv")).getMessage
            .contains("CAST_INVALID_INPUT"))
        assert(targetSnapshot.id() == initial.id())
        assert(targetSnapshot.refreshState() == initial.refreshState())
      }
    }
  }

  test("append grouped counts and sums without a projected row count") {
    withTable("events", "pose_mv") {
      sql(
        s"CREATE TABLE events (id INT, g INT, value INT, enabled BOOLEAN) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition = """SELECT g, count(value) FILTER (WHERE enabled) AS n,
                         |sum(value) FILTER (WHERE enabled) AS total
                         |FROM events WHERE id > 0 GROUP BY g""".stripMargin
      createView(definition)
      sql("""INSERT INTO events SELECT /*+ COALESCE(1) */ CAST(id AS INT), 7, 10, true
            |FROM range(100, 1124)""".stripMargin)
      val source = table("events")
      val cold = deltaFiles(source, source.snapshotManager().latestSnapshot()).head.fileName()
      insertEvents("(6, 99, 15, true), (7, NULL, 2, true)")

      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events"))
      val initial = refresh()
      val stable = targetSql("SELECT _ROW_ID FROM pose_mv WHERE g = 99").head()
      insertEvents(
        "(3, 7, 5, true), (4, 8, NULL, true), (5, NULL, 7, true), (8, 99, NULL, true), (-1, 77, 9, true)")
      val head = source.snapshotManager().latestSnapshot()
      val observed = withUnavailableDataFile(source, cold)(refreshOutputRows())
      assert(observed > 0 && observed < 500L, s"Refresh processed $observed output rows")
      val appended = refresh()
      assert(appended.id() == initial.id() + 1L)
      assert(appended.nextRowId() == initial.nextRowId().longValue() + 3L)
      checkAnswer(
        sql("SELECT * FROM pose_mv"),
        Seq(Row(7, 1025L, 10245L), Row(8, 0L, null), Row(null, 2L, 9L), Row(99, 1L, 15L)))
      checkAnswer(targetSql("SELECT _ROW_ID FROM pose_mv WHERE g = 99"), stable)

      deleteWithDv(4)
      val deleted = refresh()
      assert(deleted.id() == appended.id() + 1L)
      assert(deleted.nextRowId() == appended.nextRowId())
      checkAnswer(sql("SELECT * FROM pose_mv WHERE g = 8"), Seq.empty[Row])
    }
  }

  test("append grouped extrema without projected counts or sums") {
    withTable("events", "pose_mv") {
      sql(
        s"CREATE TABLE events (id INT, g INT, value INT, enabled BOOLEAN) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition =
        """SELECT g, min(value) FILTER (WHERE enabled) AS lo,
          |max(value) FILTER (WHERE enabled) AS hi FROM events GROUP BY g""".stripMargin
      createView(definition)
      sql("""INSERT INTO events SELECT /*+ COALESCE(1) */ CAST(id AS INT), 7, 10, true
            |FROM range(100, 1124)""".stripMargin)
      val source = table("events")
      val cold = deltaFiles(source, source.snapshotManager().latestSnapshot()).head.fileName()
      insertEvents("(6, 99, 15, true), (7, NULL, 2, true)")

      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events"))
      val initial = refresh()
      val stable = targetSql("SELECT _ROW_ID FROM pose_mv WHERE g = 99").head()
      insertEvents(
        "(3, 7, 5, true), (4, 7, 20, true), (8, 7, 100, false), (9, 99, NULL, true), " +
          "(10, 8, NULL, true), (11, NULL, 9, true)")
      val head = source.snapshotManager().latestSnapshot()
      val observed = withUnavailableDataFile(source, cold)(refreshOutputRows())
      assert(observed > 0 && observed < 500L, s"Refresh processed $observed output rows")
      val appended = refresh()
      assert(appended.id() == initial.id() + 1L)
      assert(appended.nextRowId() == initial.nextRowId().longValue() + 3L)
      checkAnswer(
        sql("SELECT * FROM pose_mv"),
        Seq(Row(7, 5, 20), Row(8, null, null), Row(null, 2, 9), Row(99, 15, 15)))
      checkAnswer(targetSql("SELECT _ROW_ID FROM pose_mv WHERE g = 99"), stable)

      deleteWithDv(3)
      val replaced = refresh()
      assert(replaced.id() == appended.id() + 1L)
      checkAnswer(sql("SELECT lo, hi FROM pose_mv WHERE g = 7"), Row(10, 20))

      deleteWithDv(10)
      val removed = refresh()
      assert(removed.id() == replaced.id() + 1L)
      assert(removed.nextRowId() == replaced.nextRowId())
      checkAnswer(sql("SELECT * FROM pose_mv WHERE g = 8"), Seq.empty[Row])
    }
  }

  test("prune unchanged averages before recomputing groups with hidden state and keys") {
    withTable("events", "pose_mv") {
      sql(
        s"CREATE TABLE events (id INT, g INT, value INT, marker INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition = "SELECT avg(value) AS mean FROM events GROUP BY g HAVING count(marker) >= 2"
      createView(definition)
      insertEvents("(1, 7, 30, 1)")
      val source = table("events")
      val cold = deltaFiles(source, source.snapshotManager().latestSnapshot()).head.fileName()
      insertEvents("(2, 7, 10, 1), (3, 7, 20, NULL)")
      insertEvents("(4, 9, 100, 1), (5, 9, 100, 1)")

      val initial = checkQueryRefresh("*", definition, Seq("events"))
      val stable = targetSql("SELECT _ROW_ID FROM pose_mv WHERE mean = 20").head()
      sql("""UPDATE events SET value = CASE id WHEN 2 THEN 11 WHEN 3 THEN 19 ELSE 102 END
            |WHERE id IN (2, 3, 4)""".stripMargin)
      val updated = checkQueryRefreshWithoutFile("events", cold, definition)
      assert(updated.id() == initial.id() + 1L)
      assert(updated.nextRowId() == initial.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT mean FROM pose_mv"), Seq(Row(20.0), Row(101.0)))
      checkAnswer(targetSql("SELECT _ROW_ID FROM pose_mv WHERE mean = 20"), stable)

      sql("UPDATE events SET marker = NULL WHERE id = 2")
      val suppressed = checkQueryRefresh("*", definition, Seq("events"))
      assert(suppressed.id() == updated.id() + 1L)
      assert(suppressed.nextRowId() == updated.nextRowId())
      checkAnswer(sql("SELECT mean FROM pose_mv"), Row(101.0))
    }
  }

  test("refresh grouped counts without opening untouched files in a hot group") {
    withTable("events", "pose_mv") {
      sql(
        s"CREATE TABLE events (id INT, g INT, value INT, enabled BOOLEAN) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition = """SELECT g, count(*) AS n, count(value) FILTER (WHERE enabled) AS n_values
                         |FROM events GROUP BY g""".stripMargin
      createView(definition)
      sql("""INSERT INTO events SELECT /*+ COALESCE(1) */ CAST(id AS INT), 7, CAST(id AS INT), true
            |FROM range(1, 17)""".stripMargin)
      val source = table("events")
      val hotFile = deltaFiles(source, source.snapshotManager().latestSnapshot()).head.fileName()
      insertEvents(
        "(20, 7, 20, false), (21, 7, NULL, true), (22, 9, NULL, true), (23, NULL, 23, true), (24, 7, NULL, true)")
      insertEvents("(99, 99, 0, true)")
      val initial = checkQueryRefresh("*", definition, Seq("events"))
      def refreshHot(): Snapshot = checkQueryRefreshWithoutFile("events", hotFile, definition)

      sql("UPDATE events SET enabled = true WHERE id = 20")
      val updated = refreshHot()
      assert(updated.nextRowId() == initial.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT n, n_values FROM pose_mv WHERE g = 7"), Row(19L, 17L))

      sql("UPDATE events SET g = NULL WHERE id = 21")
      val moved = refreshHot()
      assert(moved.nextRowId() == updated.nextRowId().longValue() + 2L)
      checkAnswer(sql("SELECT n, n_values FROM pose_mv WHERE g IS NULL"), Row(2L, 1L))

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

  test("refresh a grouped average without a projected sum") {
    withTable("events", "pose_mv") {
      sql(
        s"CREATE TABLE events (id INT, g INT, value INT, enabled BOOLEAN) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition =
        """SELECT g, count(*) AS rows, count(value) FILTER (WHERE enabled) AS n,
          | avg(value) FILTER (WHERE enabled) AS mean FROM events GROUP BY g""".stripMargin
      createView(definition)
      sql("""INSERT INTO events SELECT /*+ COALESCE(1) */ CAST(id AS INT), 7,
            | CASE WHEN id % 2 = 0 THEN -20 ELSE 7 END, true FROM range(100, 614)""".stripMargin)
      val source = table("events")
      val cold = deltaFiles(source, source.snapshotManager().latestSnapshot()).head.fileName()
      insertEvents("(3, 7, -57, true), (4, NULL, NULL, true)")
      val initial = checkQueryRefresh("*", definition, Seq("events"))
      def withoutCold(): Snapshot = checkQueryRefreshWithoutFile("events", cold, definition)
      // Multiplying this stored average by its count produces -3397.9999999999995.
      checkAnswer(sql("SELECT mean FROM pose_mv WHERE g = 7"), Row(-3398.0 / 515.0))

      sql("UPDATE events SET value = 9 WHERE id = 3")
      val head = source.snapshotManager().latestSnapshot()
      val observed = withUnavailableDataFile(source, cold)(refreshOutputRows())
      assert(observed > 0 && observed < 500L, s"Refresh processed $observed output rows")
      val updated = checkQueryRefresh("*", definition, Seq("events"))
      assert(updated.id() == initial.id() + 1L)
      assert(updated.nextRowId() == initial.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT n, mean FROM pose_mv WHERE g = 7"), Row(515L, -3332.0 / 515.0))

      sql("UPDATE events SET value = 5 WHERE id = 4")
      val filled = withoutCold()
      assert(filled.nextRowId() == updated.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT n, mean FROM pose_mv WHERE g IS NULL"), Row(1L, 5.0))

      deleteWithDv(3)
      val deleted = withoutCold()
      assert(deleted.nextRowId() == filled.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT n, mean FROM pose_mv WHERE g = 7"), Row(514L, -6.5))
    }
  }

  test("use an unfiltered non-null count as group presence for an average") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, g INT, value INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition = """SELECT g, count(coalesce(value, 0)) AS n,
                         | avg(coalesce(value, 0)) AS mean FROM events GROUP BY g""".stripMargin
      createView(definition)
      insertEvents("(1, 7, NULL)")
      val source = table("events")
      val cold = deltaFiles(source, source.snapshotManager().latestSnapshot()).head.fileName()
      insertEvents("(2, 7, -5), (3, 7, 1)")
      val initial = checkQueryRefresh("*", definition, Seq("events"))

      sql("UPDATE events SET value = 6 WHERE id = 2")
      val updated = checkQueryRefreshWithoutFile("events", cold, definition)
      assert(updated.id() == initial.id() + 1L)
      assert(updated.nextRowId() == initial.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT * FROM pose_mv"), Row(7, 3L, 7.0 / 3.0))
    }
  }

  test("advance grouped sums and averages from the projected counts and sum") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, g INT, value INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition =
        """SELECT g, count(*) AS n, count(value) AS n_values,
          |sum(value) AS total, avg(value) AS mean FROM events GROUP BY g""".stripMargin
      createView(definition)
      insertEvents("(1, 7, -2147483648)")
      val source = table("events")
      val hotFile = deltaFiles(source, source.snapshotManager().latestSnapshot()).head.fileName()
      insertEvents("(2, 7, 2147483647), (3, 9, 8), (4, 9, NULL), (5, 9, NULL)")
      val initial = checkQueryRefresh("*", definition, Seq("events"))
      def refreshHot(): Snapshot = checkQueryRefreshWithoutFile("events", hotFile, definition)

      sql("UPDATE events SET value = -1 WHERE id = 2")
      val updated = refreshHot()
      assert(updated.nextRowId() == initial.nextRowId().longValue() + 1L)
      checkAnswer(
        sql("SELECT * FROM pose_mv WHERE g = 7"),
        Row(7, 2L, 2L, -2147483649L, -1073741824.5))

      sql("UPDATE events SET g = 9 WHERE id = 2")
      val moved = refreshHot()
      assert(moved.nextRowId() == updated.nextRowId().longValue() + 2L)
      checkAnswer(sql("SELECT * FROM pose_mv WHERE g = 9"), Row(9, 4L, 2L, 7L, 3.5))

      deleteWithDv(3)
      refreshHot()
      deleteWithDv(2)
      refreshHot()
      checkAnswer(sql("SELECT * FROM pose_mv WHERE g = 9"), Row(9, 2L, 0L, null, null))
    }
  }

  test("apply filtered numeric deltas with a computed grouping key") {
    withTable("events", "pose_mv") {
      sql(
        s"CREATE TABLE events (id INT, g INT, value INT, enabled BOOLEAN) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition = """SELECT g + 1 AS g, count(*) AS n,
                         |count(value * 2) FILTER (WHERE enabled) AS n_values,
                         |sum(value * 2) FILTER (WHERE enabled) AS total,
                         |avg(value * 2) FILTER (WHERE enabled) AS mean
                         |FROM events GROUP BY g + 1""".stripMargin
      createView(definition)
      insertEvents("(1, 7, 5, true)")
      val source = table("events")
      val sameGroup = deltaFiles(source, source.snapshotManager().latestSnapshot()).head.fileName()
      insertEvents("(2, 7, 3, true), (3, 7, 2, false)")
      val initial = checkQueryRefresh("*", definition, Seq("events"))
      sql("UPDATE events SET enabled = NULL WHERE id = 2")
      val updated = checkQueryRefreshWithoutFile("events", sameGroup, definition)
      assert(updated.nextRowId() == initial.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT * FROM pose_mv"), Row(8, 3L, 1L, 10L, 10.0))
    }
  }

  test("apply a distributed batch of grouped count and sum deltas") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, g INT, value INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition =
        "SELECT g, count(*) AS n, count(value) AS n_values, sum(value) AS total FROM events GROUP BY g"
      createView(definition)
      sql("INSERT INTO events SELECT CAST(id AS INT), CAST(id AS INT), 2 FROM range(150)")
      insertEvents("(999, 999, 999)")

      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events"))
      val initial = refresh()
      val stable = targetSql("SELECT _ROW_ID FROM pose_mv WHERE g = 999").head()
      sql("INSERT INTO events SELECT CAST(id + 200 AS INT), CAST(id AS INT), 3 FROM range(151)")
      val updated = refresh()
      assert(updated.nextRowId() == initial.nextRowId().longValue() + 151L)
      checkAnswer(
        sql("SELECT * FROM pose_mv WHERE g IN (149, 150)"),
        Seq(Row(149, 2L, 2L, 5L), Row(150, 1L, 1L, 3L)))
      checkAnswer(targetSql("SELECT _ROW_ID FROM pose_mv WHERE g = 999"), stable)
    }
  }

  test("incrementally refresh changed GROUP BY groups and HAVING") {
    withTable("events", "pose_mv") {
      sql(
        s"CREATE TABLE events (id INT, g STRING, k INT, score INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition =
        """SELECT upper(g) AS grp, k, count(*) AS n, sum(score) AS total,
          |avg(score) AS mean, min(score) AS smallest, max(score) AS largest,
          |count(DISTINCT score) AS distinct_scores
          |FROM events GROUP BY upper(g), k HAVING count(*) >= 2""".stripMargin
      createView(definition)
      insertEvents("(10, 'a', 7, 2), (11, 'A', 7, 3)")
      insertEvents("(12, NULL, 7, 4), (13, NULL, 7, NULL)")
      insertEvents("(14, 'stable', 8, 90), (15, 'stable', 8, 91)")

      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events"))

      val initial = refresh()
      val stable = targetSql("SELECT _ROW_ID FROM pose_mv WHERE grp = 'STABLE'").collect().toSeq
      sql("UPDATE events SET score = 13 WHERE id = 10")
      val updated = refresh()
      assert(updated.nextRowId() == initial.nextRowId().longValue() + 1L)
      sql("UPDATE events SET g = NULL WHERE id = 11")
      val moved = refresh()
      assert(moved.nextRowId() == updated.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT n FROM pose_mv WHERE grp IS NULL"), Row(3L))
      sql("DELETE FROM events WHERE id IN (11, 12)")
      val deleted = refresh()
      assert(deleted.nextRowId() == moved.nextRowId())
      checkAnswer(targetSql("SELECT _ROW_ID FROM pose_mv"), stable)
    }
  }

  Seq(
    "TIMESTAMP" -> DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(9),
    "TIMESTAMP_NTZ" -> DataTypes.TIMESTAMP(9)).foreach {
    case (sparkType, sourceType) =>
      test(s"incrementally refresh groups by $sparkType at Spark precision") {
        withTable("events", "pose_mv") {
          withSQLConf("spark.sql.session.timeZone" -> "Asia/Shanghai") {
            createTimestampEvents(sourceType)
            val definition = "SELECT captured_at, count(*) AS n, sum(value) AS total " +
              "FROM events GROUP BY captured_at"
            createView(definition)

            def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events"))

            val initial = refresh()
            checkAnswer(sql("SELECT n, total FROM pose_mv"), Seq(Row(2L, 30L), Row(1L, 90L)))
            val stable = targetSql("SELECT _ROW_ID FROM pose_mv WHERE total = 90").head()
            deleteWithDv(1)
            val deleted = refresh()
            assert(deleted.nextRowId() == initial.nextRowId().longValue() + 1L)
            checkAnswer(sql("SELECT n, total FROM pose_mv"), Seq(Row(1L, 20L), Row(1L, 90L)))
            checkAnswer(targetSql("SELECT _ROW_ID FROM pose_mv WHERE total = 90"), stable)
          }
        }
      }
  }

  test("retain distinct timestamps when another nanosecond copy survives") {
    withTable("events", "pose_mv") {
      createTimestampEvents(DataTypes.TIMESTAMP(9))
      val definition = "SELECT DISTINCT captured_at FROM events"
      createView(definition)

      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events"))

      val initial = refresh()
      val stable = targetSql("SELECT _ROW_ID FROM pose_mv").collect().toSeq
      assert(stable.size == 2)
      deleteWithDv(1)
      val oneCopy = refresh()
      assert(oneCopy.id() == initial.id() + 1L)
      assert(oneCopy.nextRowId() == initial.nextRowId())
      checkAnswer(targetSql("SELECT _ROW_ID FROM pose_mv"), stable)
      sql("DELETE FROM events WHERE id = 2")
      assert(refresh().nextRowId() == oneCopy.nextRowId())
    }
  }

  test("retain scalar timestamp extrema while a nanosecond copy survives") {
    withTable("events", "pose_mv") {
      createTimestampEvents(DataTypes.TIMESTAMP(9))
      val definition = "SELECT min(captured_at) AS minimum, max(captured_at) AS maximum, " +
        "count(DISTINCT captured_at) AS n FROM events"
      createView(definition)

      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events"))

      val initial = refresh()
      val stable = targetSql("SELECT _ROW_ID FROM pose_mv").head()
      deleteWithDv(1)
      val oneCopy = refresh()
      assert(oneCopy.id() == initial.id() + 1L)
      assert(oneCopy.nextRowId() == initial.nextRowId())
      checkAnswer(targetSql("SELECT _ROW_ID FROM pose_mv"), stable)
      sql("DELETE FROM events WHERE id = 2")
      assert(refresh().nextRowId() == oneCopy.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT n, minimum = maximum FROM pose_mv"), Row(1L, true))
    }
  }

  test("incrementally refresh grouping sets with real and subtotal NULL keys") {
    withTable("events", "pose_mv") {
      sql(
        s"CREATE TABLE events (id INT, g STRING, k INT, value INT, unused INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition =
        """SELECT g, k, grouping_id(g, k) AS level, count(*) AS n, sum(value) AS total
          |FROM events GROUP BY GROUPING SETS ((g, k), (g), ())
          |""".stripMargin
      createView(definition)
      insertEvents("(1, 'a', NULL, 10, 0), (2, 'a', NULL, 20, 0)")
      insertEvents("(3, NULL, 7, 5, 0)")
      insertEvents("(4, 'stable', NULL, 100, 0)")

      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events"))
      def stableRows = targetSql("SELECT level, _ROW_ID FROM pose_mv WHERE g = 'stable'")

      val initial = refresh()
      assert(!initial.refreshState().scalarAggregates().isEmpty)
      val stable = stableRows.collect().toSeq
      checkAnswer(
        sql("SELECT level, total FROM pose_mv WHERE g = 'a' AND k IS NULL"),
        Seq(Row(0L, 30L), Row(1L, 30L)))
      sql("UPDATE events SET unused = 1 WHERE id = 1")
      assert(refresh().nextRowId() == initial.nextRowId())

      sql("UPDATE events SET g = NULL, k = 7 WHERE id = 1")
      refresh()
      checkAnswer(sql("SELECT n, total FROM pose_mv WHERE g IS NULL AND k = 7"), Row(2L, 15L))
      checkAnswer(stableRows, stable)

      deleteWithDv(2)
      refresh()
      checkAnswer(sql("SELECT n, total FROM pose_mv WHERE level = 3"), Row(3L, 115L))
      checkAnswer(stableRows, stable)
      sql("TRUNCATE TABLE events")
      refresh()
    }
  }

  test("reuse ROLLUP total state without opening an unchanged group file") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, g INT, value INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition =
        """SELECT g, grouping_id(g) AS level, sum(value) AS total, avg(value) AS mean
          |FROM events GROUP BY ROLLUP(g) HAVING count(*) >= 2""".stripMargin
      createView(definition)
      insertEvents("(1, 1, 10), (2, 1, 20)")
      insertEvents("(3, 2, 100), (4, 2, 50)")
      val source = table("events")
      val unrelatedFile =
        deltaFiles(source, source.snapshotManager().latestSnapshot()).head.fileName()

      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events"))
      def stableRow = targetSql("SELECT _ROW_ID FROM pose_mv WHERE g = 2")

      val initial = refresh()
      assert(!initial.refreshState().scalarAggregates().isEmpty)
      val stable = stableRow.head()
      sql("UPDATE events SET value = 11 WHERE id = 1")
      val refreshed = withUnavailableDataFile(source, unrelatedFile) {
        sql("REFRESH MATERIALIZED VIEW pose_mv")
        table("pose_mv").snapshotManager().latestSnapshot()
      }
      assert(refreshed.id() == initial.id() + 1L)
      assert(refreshed.nextRowId() == initial.nextRowId().longValue() + 2L)
      assert(refresh().id() == refreshed.id())
      checkAnswer(sql("SELECT total, mean FROM pose_mv WHERE level = 1"), Row(181L, 45.25d))
      checkAnswer(stableRow, stable)

      deleteWithDv(1)
      val afterDelete = refresh()
      assert(afterDelete.nextRowId() == refreshed.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT g, total FROM pose_mv"), Seq(Row(null, 170L), Row(2, 150L)))
      checkAnswer(stableRow, stable)
    }
  }

  test("prune unchanged input for multiple GROUPING SETS detail levels") {
    withTable("events", "pose_mv") {
      sql(
        s"CREATE TABLE events (id INT, g INT, k INT, value INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition = """SELECT g, k, grouping_id(g, k) AS gid, count(*) AS n, sum(value) AS total
                         |FROM events GROUP BY GROUPING SETS ((g, k), (g), ())""".stripMargin
      createView(definition)
      insertEvents("(1, 7, 1, 10), (2, 7, 2, 20)")
      insertEvents("(3, 99, 1, 30)")
      val source = table("events")
      val cold = deltaFiles(source, source.snapshotManager().latestSnapshot()).head.fileName()
      val initial = checkQueryRefresh("*", definition, Seq("events"))
      val stable = targetSql("SELECT gid, _ROW_ID FROM pose_mv WHERE g = 99").collect().toSeq
      assert(!initial.refreshState().scalarAggregates().isEmpty)

      sql("UPDATE events SET value = 12 WHERE id = 1")
      val updated = checkQueryRefreshWithoutFile("events", cold, definition)
      assert(updated.nextRowId() == initial.nextRowId().longValue() + 3L)
      checkAnswer(sql("SELECT total FROM pose_mv WHERE gid = 3"), Row(62L))
      checkAnswer(targetSql("SELECT gid, _ROW_ID FROM pose_mv WHERE g = 99"), stable)
    }
  }

  test("reconcile identical CUBE detail and total copies when the source empties") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, g INT, value INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition =
        "SELECT count(*) AS n, count(DISTINCT value) AS d, min(value) AS low FROM events GROUP BY CUBE(g)"
      createView(definition)

      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events"))

      val initial = refresh()
      assert(!initial.refreshState().scalarAggregates().isEmpty)
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq.empty[Row])
      insertEvents("(1, NULL, 7), (2, NULL, 7)")
      val populated = refresh()
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq.fill(2)(Row(2L, 1L, 7)))

      deleteWithDv(1)
      val oneCopy = refresh()
      assert(oneCopy.nextRowId() == populated.nextRowId().longValue() + 2L)
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq.fill(2)(Row(1L, 1L, 7)))
      sql("TRUNCATE TABLE events")
      val empty = refresh()
      assert(empty.nextRowId() == oneCopy.nextRowId())
      assert(empty.refreshState().scalarAggregates().get(0).count() == 0L)
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq.empty[Row])
    }
  }

  test("refresh many changed GROUP BY keys without rewriting identical results") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, k INT, score INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition = "SELECT k, max(score) AS high FROM events GROUP BY k"
      createView(definition)
      sql("""
            |INSERT INTO events
            |SELECT CAST(id AS INT), CAST(id % 150 AS INT), IF(id < 150, 10, 20)
            |FROM range(300)
            |""".stripMargin)

      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events"))

      val initial = refresh()
      val stable = targetSql("SELECT k, _ROW_ID FROM pose_mv WHERE k <> 0").collect().toSeq
      assert(stable.size == 149)
      sql("UPDATE events SET score = CASE WHEN k = 0 THEN 30 ELSE 11 END WHERE id < 150")
      val updated = refresh()
      assert(updated.nextRowId() == initial.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT high FROM pose_mv WHERE k = 0"), Row(30))
      checkAnswer(targetSql("SELECT k, _ROW_ID FROM pose_mv WHERE k <> 0"), stable)

      val allRows = targetSql("SELECT k, _ROW_ID FROM pose_mv").collect().toSeq
      sql("UPDATE events SET score = 12 WHERE id < 150 AND k <> 0")
      val unchanged = refresh()
      assert(unchanged.id() == updated.id() + 1L)
      assert(unchanged.nextRowId() == updated.nextRowId())
      checkAnswer(targetSql("SELECT k, _ROW_ID FROM pose_mv"), allRows)
    }
  }

  test("prune unrelated composite groups and target partitions during refresh") {
    withTable("events", "pose_mv") {
      sql(
        s"CREATE TABLE events (id INT, g INT, h INT, value INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition = "SELECT g, h, max(value) AS high FROM events GROUP BY g, h"
      sql(s"CREATE MATERIALIZED VIEW pose_mv PARTITIONED BY (g, h) AS $definition")
      insertEvents("(1, 1, 1, 10), (2, 2, NULL, 20)")
      insertEvents("(3, 2, 1, 30)")
      val source = table("events")
      val target = table("pose_mv")
      val sourceFile = deltaFiles(source, source.snapshotManager().latestSnapshot()).head.fileName()
      val initial = checkQueryRefresh("*", definition, Seq("events"))
      val stable = targetSql("SELECT _ROW_ID FROM pose_mv WHERE g = 2 AND h = 1").head()
      val targetFile = target
        .newReadBuilder()
        .newScan()
        .plan()
        .splits()
        .asScala
        .collectFirst {
          case split: DataSplit
              if split.partition().getInt(0) == 2 && !split.partition().isNullAt(1) &&
                split.partition().getInt(1) == 1 =>
            split.dataFiles().get(0).fileName()
        }
        .get

      sql("UPDATE events SET value = value + 2 WHERE id IN (1, 2)")
      val refreshed = withUnavailableDataFile(source, sourceFile) {
        withUnavailableDataFile(target, targetFile) {
          val head = source.snapshotManager().latestSnapshot()
          sql("REFRESH MATERIALIZED VIEW pose_mv")
          target.snapshotManager().latestSnapshot()
        }
      }
      assert(refreshed.nextRowId() == initial.nextRowId().longValue() + 2L)
      assert(checkQueryRefresh("*", definition, Seq("events")).id() == refreshed.id())
      checkAnswer(targetSql("SELECT _ROW_ID FROM pose_mv WHERE g = 2 AND h = 1"), stable)
    }
  }

  test("incrementally refresh scalar aggregates over GROUP BY and HAVING") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, g INT, score INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition =
        """WITH totals AS (
          |  SELECT sum(score) AS total FROM events GROUP BY g HAVING count(*) >= 2
          |)
          |SELECT count(*) AS n, count(DISTINCT total) AS d, min(total) AS low FROM totals
          |""".stripMargin
      createView(definition)
      insertEvents("(1, 7, 4), (2, 7, 6)")
      insertEvents("(3, NULL, 3), (4, NULL, 7)")
      insertEvents("(5, 80, 15), (6, 80, 15)")

      def refresh(expected: Row): Snapshot = {
        val current = checkQueryRefresh("*", definition, Seq("events"))
        checkAnswer(sql("SELECT * FROM pose_mv"), expected)
        assert(current.refreshState().scalarAggregates().size() == 3)
        current
      }

      val initial = refresh(Row(3L, 2L, 10L))
      val stable = targetSql("SELECT _ROW_ID FROM pose_mv").head()
      sql("UPDATE events SET score = 10 - score WHERE id IN (1, 2)")
      assert(refresh(Row(3L, 2L, 10L)).nextRowId() == initial.nextRowId())
      checkAnswer(targetSql("SELECT _ROW_ID FROM pose_mv"), stable)

      sql("UPDATE events SET g = NULL WHERE id = 2")
      refresh(Row(2L, 2L, 14L))
      deleteWithDv(3)
      refresh(Row(2L, 2L, 11L))
      sql("DELETE FROM events WHERE id = 4")
      refresh(Row(1L, 1L, 30L))
    }
  }

  test("refresh aggregate groups spanning several join keys") {
    withTable("events", "annotations", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, k INT, score INT) TBLPROPERTIES ($dataEvolutionOptions)")
      sql(
        s"CREATE TABLE annotations (id INT, k INT, region STRING) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition =
        """SELECT a.region, sum(e.score) AS total, count(*) AS n
          |FROM events e JOIN annotations a ON e.k = a.k GROUP BY a.region""".stripMargin
      createView(definition)
      insertEvents("(10, 7, 10), (11, 7, 20)")
      insertEvents("(12, 9, 5)")
      insertEvents("(13, 80, 300)")
      sql("INSERT INTO annotations VALUES (20, 7, 'west')")
      sql("INSERT INTO annotations VALUES (21, 9, 'west')")
      sql("INSERT INTO annotations VALUES (22, 80, 'stable')")

      def refresh(): Snapshot =
        checkQueryRefresh("*", definition, Seq("events", "annotations"))

      val initial = refresh()
      val stable = targetSql("SELECT _ROW_ID FROM pose_mv WHERE region = 'stable'").collect().toSeq
      sql("UPDATE events SET score = 11 WHERE id = 10")
      val updated = refresh()
      assert(updated.nextRowId() == initial.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT total FROM pose_mv WHERE region = 'west'"), Row(36L))
      sql("UPDATE annotations SET region = 'east' WHERE id = 20")
      refresh()
      sql("DELETE FROM annotations WHERE id = 20")
      refresh()
      checkAnswer(targetSql("SELECT _ROW_ID FROM pose_mv WHERE region = 'stable'"), stable)
    }
  }

  test("refresh aggregate groups over a CTE chain with three join inputs") {
    withTable("events", "annotations", "regions", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, k INT, score INT) TBLPROPERTIES ($dataEvolutionOptions)")
      sql(s"CREATE TABLE annotations (id INT, k INT, r INT) TBLPROPERTIES ($dataEvolutionOptions)")
      sql(s"CREATE TABLE regions (r INT, name STRING) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition =
        """WITH eligible AS (SELECT k, score FROM events WHERE score > 0),
          | matched AS (
          |  SELECT e.score, a.r FROM eligible e JOIN annotations a ON e.k = a.k
          | )
          |SELECT r.name, count(*) AS n, sum(m.score) AS total
          |FROM matched m JOIN regions r ON m.r = r.r GROUP BY r.name""".stripMargin
      createView(definition)
      insertEvents("(1, 7, 10), (2, 7, -1)")
      insertEvents("(3, 9, 20)")
      insertEvents("(4, 80, 300)")
      sql("INSERT INTO annotations VALUES (10, 7, 100)")
      sql("INSERT INTO annotations VALUES (11, 9, 200)")
      sql("INSERT INTO annotations VALUES (12, 80, 300)")
      sql("INSERT INTO regions VALUES (100, 'west')")
      sql("INSERT INTO regions VALUES (200, 'west')")
      sql("INSERT INTO regions VALUES (300, 'stable')")

      def refresh(): Snapshot =
        checkQueryRefresh("*", definition, Seq("events", "annotations", "regions"))

      val first = refresh()
      val stable = targetSql("SELECT _ROW_ID FROM pose_mv WHERE name = 'stable'").collect().toSeq
      sql("UPDATE events SET score = 17 WHERE id = 1")
      val updated = refresh()
      assert(updated.nextRowId() == first.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT total FROM pose_mv WHERE name = 'west'"), Row(37L))
      sql("UPDATE annotations SET r = 100 WHERE id = 11")
      sql("UPDATE regions SET name = 'east' WHERE r = 100")
      val moved = refresh()
      assert(moved.nextRowId() == updated.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT name, total FROM pose_mv WHERE name <> 'stable'"), Row("east", 37L))
      sql("DELETE FROM annotations WHERE id = 10")
      refresh()
      checkAnswer(targetSql("SELECT _ROW_ID FROM pose_mv WHERE name = 'stable'"), stable)
    }
  }

  test("find changed aggregate groups when only the second UNION ALL branch changes") {
    withTable("events", "annotations", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, k INT, score INT) TBLPROPERTIES ($dataEvolutionOptions)")
      sql(
        s"CREATE TABLE annotations (id INT, k INT, score INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition =
        """WITH combined AS (
          | SELECT k, score FROM events UNION ALL SELECT k, score FROM annotations
          |)
          |SELECT k, count(*) AS n, sum(score) AS total FROM combined GROUP BY k""".stripMargin
      createView(definition)
      insertEvents("(1, 7, 10), (2, 80, 50)")
      sql("INSERT INTO annotations VALUES (10, 7, 10)")
      val first = checkQueryRefresh("*", definition, Seq("events", "annotations"))
      val stable = targetSql("SELECT _ROW_ID FROM pose_mv WHERE k = 80").collect().toSeq

      sql("UPDATE annotations SET score = 20 WHERE id = 10")
      val refreshed = checkQueryRefresh("*", definition, Seq("events", "annotations"))
      assert(refreshed.nextRowId() == first.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT n, total FROM pose_mv WHERE k = 7"), Row(2L, 30L))
      checkAnswer(targetSql("SELECT _ROW_ID FROM pose_mv WHERE k = 80"), stable)
    }
  }

  Seq(
    "EXISTS (SELECT 1 FROM annotations a WHERE a.k = e.k AND a.enabled)",
    "NOT EXISTS (SELECT 1 FROM annotations a WHERE a.k = e.k AND a.enabled)",
    "e.k IN (SELECT k FROM annotations WHERE enabled)"
  ).foreach {
    predicate =>
      test(s"refresh a rewritten predicate subquery $predicate") {
        withTable("events", "annotations", "pose_mv") {
          sql(s"CREATE TABLE events (id INT, k INT) TBLPROPERTIES ($dataEvolutionOptions)")
          sql(
            s"CREATE TABLE annotations (id INT, k INT, enabled BOOLEAN) TBLPROPERTIES ($dataEvolutionOptions)")
          val definition = s"SELECT e.id, e.k FROM events e WHERE $predicate"
          createView(definition)
          insertEvents("(1, 7), (2, 9), (3, 80), (4, 81), (5, NULL)")
          sql("INSERT INTO annotations VALUES (10, 7, true)")
          sql("INSERT INTO annotations VALUES (11, 9, false)")
          sql("INSERT INTO annotations VALUES (12, 80, true)")
          sql("INSERT INTO annotations VALUES (13, NULL, true)")

          def refresh(): Snapshot =
            checkQueryRefresh("*", definition, Seq("events", "annotations"))

          refresh()
          val stable =
            targetSql("SELECT _ROW_ID FROM pose_mv WHERE k IN (80, 81)").collect().toSeq
          assert(stable.size == 1)
          sql("UPDATE annotations SET enabled = true WHERE id = 11")
          refresh()
          sql("DELETE FROM annotations WHERE id = 10")
          refresh()
          checkAnswer(targetSql("SELECT _ROW_ID FROM pose_mv WHERE k IN (80, 81)"), stable)
        }
      }
  }

  test("refresh a scalar count of a hot equi join without expanding pair rows") {
    withTable("events", "annotations", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, k INT, tag INT) TBLPROPERTIES ($dataEvolutionOptions)")
      sql(
        s"CREATE TABLE annotations (id INT, k INT, tag INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition = """SELECT count(*) AS n FROM events e JOIN annotations a
                         |ON e.k <=> a.k AND e.tag = a.tag""".stripMargin
      createView(definition)
      Seq("events", "annotations").foreach {
        side =>
          sql(s"""INSERT INTO $side SELECT /*+ COALESCE(1) */ CAST(id AS INT), CAST(NULL AS INT), 7
                 |FROM range(1024)""".stripMargin)
      }

      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events", "annotations"))
      val initial = refresh()
      assert(initial.refreshState().scalarAggregates().get(0).count() == 1024L * 1024L)
      Seq("events", "annotations").foreach {
        side =>
          sql(s"""INSERT INTO $side SELECT /*+ COALESCE(1) */ CAST(id AS INT), CAST(NULL AS INT), 7
                 |FROM range(1024, 1536)""".stripMargin)
      }

      val observed = refreshOutputRows()
      assert(observed > 0 && observed < 100000L, s"Refresh processed $observed output rows")
      val appended = table("pose_mv").snapshotManager().latestSnapshot()
      assert(appended.id() == initial.id() + 1L)
      assert(refresh().id() == appended.id())
      checkAnswer(sql("SELECT n FROM pose_mv"), Row(1536L * 1536L))

      deleteWithDv(0)
      sql("UPDATE annotations SET tag = NULL WHERE id = 10")
      refresh()
      checkAnswer(sql("SELECT n FROM pose_mv"), Row(1535L * 1535L))
    }
  }

  test("refresh a factored join count from sources without initial snapshots") {
    withTable("events", "annotations", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, k INT) TBLPROPERTIES ($dataEvolutionOptions)")
      sql(s"CREATE TABLE annotations (id INT, k INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition = "SELECT count(*) AS n FROM events e JOIN annotations a ON e.k = a.k"
      createView(definition)
      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events", "annotations"))

      val empty = refresh()
      sql("INSERT INTO annotations SELECT CAST(id AS INT), 7 FROM range(256)")
      val right = refresh()
      assert(right.id() == empty.id() + 1L)
      assert(right.nextRowId() == empty.nextRowId())
      insertEvents("(1, 7), (2, NULL), (3, 9)")
      val matched = refresh()
      assert(matched.nextRowId() == right.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT n FROM pose_mv"), Row(256L))
      deleteWithDv(1)
      refresh()
      checkAnswer(sql("SELECT n FROM pose_mv"), Row(0L))
    }
  }

  test("retain the extra join predicate when incrementally counting matches") {
    withTable("events", "annotations", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, k INT, value INT) TBLPROPERTIES ($dataEvolutionOptions)")
      sql(
        s"CREATE TABLE annotations (id INT, k INT, value INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition = """SELECT count(*) AS n FROM events e JOIN annotations a
                         |ON e.k = a.k AND e.value < a.value""".stripMargin
      createView(definition)
      sql("INSERT INTO events SELECT CAST(id AS INT), 7, 3 FROM range(256)")
      sql("INSERT INTO annotations VALUES (1, 7, 4)")
      checkQueryRefresh("*", definition, Seq("events", "annotations"))
      checkAnswer(sql("SELECT n FROM pose_mv"), Row(256L))

      sql("UPDATE annotations SET value = 2 WHERE id = 1")
      checkQueryRefresh("*", definition, Seq("events", "annotations"))
      checkAnswer(sql("SELECT n FROM pose_mv"), Row(0L))
    }
  }

  test("apply scalar aggregate deltas once when both join inputs change") {
    withTable("events", "annotations", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, value INT) TBLPROPERTIES ($dataEvolutionOptions)")
      sql(s"CREATE TABLE annotations (id INT, weight INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition =
        """SELECT sum(e.value + a.weight) AS total
          |FROM events e JOIN annotations a ON e.id < a.id
          |HAVING count(*) > 0""".stripMargin
      createView(definition)
      insertEvents("(1, 10)")
      insertEvents("(2, 20), (3, 30)")
      sql("INSERT INTO annotations VALUES (2, 100)")
      sql("INSERT INTO annotations VALUES (4, 200)")

      def refresh(): Snapshot =
        checkQueryRefresh("*", definition, Seq("events", "annotations"))

      val initial = refresh()
      assert(!initial.refreshState().scalarAggregates().isEmpty)
      sql("UPDATE events SET value = 15 WHERE id = 1")
      sql("UPDATE annotations SET weight = 300 WHERE id = 4")
      val updated = refresh()
      assert(updated.refreshState().scalarAggregates().get(0).sum() == "1080")
      sql("DELETE FROM annotations WHERE id >= 2")
      val empty = refresh()
      assert(empty.nextRowId() == updated.nextRowId())
      assert(empty.refreshState().scalarAggregates().get(0).count() == 0L)
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq.empty[Row])
      sql("INSERT INTO annotations VALUES (3, 500)")
      val restored = refresh()
      assert(restored.refreshState().scalarAggregates().get(0).count() == 2L)
      assert(restored.nextRowId() == empty.nextRowId().longValue() + 1L)
    }
  }
}
