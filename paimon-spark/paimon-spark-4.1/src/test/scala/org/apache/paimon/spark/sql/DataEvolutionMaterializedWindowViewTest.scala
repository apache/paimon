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

class DataEvolutionMaterializedWindowViewTest extends DataEvolutionMaterializedQueryTestBase {

  test("refresh peer-stable rank and aggregate windows without reading unrelated partitions") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, g INT, score INT) TBLPROPERTIES ($dataEvolutionOptions)")
      insertEvents("(1, 7, 10), (2, 7, 10), (3, 7, 8)")
      insertEvents("(4, 80, 4), (5, 80, 5)")
      val input = table("events")
      val other = deltaFiles(input, input.snapshotManager().latestSnapshot()).head.fileName()
      val definition =
        """SELECT id, rank() OVER w AS r, dense_rank() OVER w AS dr,
          |  percent_rank() OVER w AS pr, cume_dist() OVER w AS cd,
          |  count(*) OVER (PARTITION BY g ORDER BY score DESC ROWS BETWEEN
          |    UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS n
          |FROM events WINDOW w AS (PARTITION BY g ORDER BY score DESC)""".stripMargin
      createView(definition)

      val initial = targetSnapshot
      deleteWithDv(2)
      val updated = checkQueryRefreshWithoutFile("events", other, definition)
      assert(updated.id() == initial.id() + 1L)
      assert(updated.nextRowId() == initial.nextRowId().longValue() + 2L)
    }
  }

  test("remove a deleted winner from a tied window with a hidden partition key") {
    withSQLConf("spark.sql.adaptive.enabled" -> "false", "spark.sql.shuffle.partitions" -> "3") {
      withTable("events", "annotations", "pose_mv") {
        val properties = s"TBLPROPERTIES ($dataEvolutionOptions, 'source.split.target-size' = '1b')"
        sql(s"CREATE TABLE events (id INT, g INT, k INT) $properties")
        sql(s"CREATE TABLE annotations (aid INT, k INT) $properties")
        insertEvents("(1, 1, 7), (2, 1, 7)")
        sql(
          "INSERT INTO events SELECT CAST(id AS INT), CAST(id AS INT), 7 FROM RANGE(3, 512, 1, 10)")
        sql("INSERT INTO annotations SELECT /*+ COALESCE(1) */ * FROM VALUES (1, 7), (2, 7)")
        sql("INSERT INTO annotations SELECT CAST(id AS INT), 80 FROM RANGE(3, 256, 1, 3)")
        val definition =
          """SELECT id, aid FROM (
            |  SELECT id, aid, ROW_NUMBER() OVER (PARTITION BY g ORDER BY e.k) AS rn
            |  FROM events e JOIN annotations a ON e.k = a.k
            |) ranked WHERE rn = 1""".stripMargin
        createView(definition)
        val initial = targetSnapshot
        val winner = sql("SELECT id FROM pose_mv WHERE id <= 2").head().getInt(0)
        deleteWithDv(winner)
        sql("REFRESH MATERIALIZED VIEW pose_mv")
        checkAnswer(sql(s"SELECT id FROM pose_mv WHERE id <= 2"), Row(3 - winner))
        checkAnswer(sql("SELECT count(*), count(DISTINCT id) FROM pose_mv"), Row(510L, 510L))
        assert(targetSnapshot.id() == initial.id() + 1L)
        checkSourcePositions(targetSnapshot, Seq("events", "annotations"))
      }
    }
  }

  test("refresh current-row global windows without opening unrelated source files") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, score INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val frame = "ROWS BETWEEN CURRENT ROW AND CURRENT ROW"
      val definition = s"""SELECT * FROM (
                          | SELECT id, score, sum(score) OVER ($frame) AS row_sum,
                          | count(score) OVER (ROWS BETWEEN 0 PRECEDING AND 0 FOLLOWING) AS n,
                          | lag(score, 0, 99) IGNORE NULLS OVER (ORDER BY id) AS lag_value,
                          | nth_value(score, 1) OVER (ORDER BY id $frame) AS nth_value
                          | FROM events
                          |) w WHERE n = 1""".stripMargin
      createView(definition)
      insertEvents("(1, 10), (2, NULL)")
      insertEvents("(3, 80)")
      val source = table("events")
      val unrelatedFile =
        deltaFiles(source, source.snapshotManager().latestSnapshot()).head.fileName()

      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events"))

      val initial = refresh()
      val stable = targetSql("SELECT id, _ROW_ID FROM pose_mv").collect().toSeq
      sql("UPDATE events SET score = 22 WHERE id = 2")
      val head = source.snapshotManager().latestSnapshot()
      val updated = withUnavailableDataFile(source, unrelatedFile) {
        sql("REFRESH MATERIALIZED VIEW pose_mv")
        table("pose_mv").snapshotManager().latestSnapshot()
      }
      assert(updated.nextRowId() == initial.nextRowId().longValue() + 1L)
      assert(refresh().id() == updated.id())
      checkAnswer(sql("SELECT * FROM pose_mv WHERE id = 2"), Row(2, 22, 22L, 1L, 22, 22))
      checkAnswer(targetSql("SELECT id, _ROW_ID FROM pose_mv WHERE id IN (1, 3)"), stable)

      deleteWithDv(1)
      assert(refresh().nextRowId() == updated.nextRowId())
      checkAnswer(
        targetSql("SELECT id, _ROW_ID FROM pose_mv WHERE id = 3"),
        stable.filter(_.getInt(0) == 3))
    }
  }

  test("refresh global RANGE CURRENT ROW windows by their complete peer tuple") {
    withTable("events", "pose_mv") {
      sql(
        s"CREATE TABLE events (id INT, k INT, tag INT, value INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val frame =
        "ORDER BY k DESC NULLS LAST, tag ASC NULLS FIRST RANGE BETWEEN CURRENT ROW AND CURRENT ROW"
      val definition = s"""SELECT id, count(*) OVER ($frame) AS peers,
                          | min(value) OVER ($frame) AS low, max(value) OVER ($frame) AS high
                          | FROM events""".stripMargin
      createView(definition)
      insertEvents("(1, 7, 1, 10), (2, 7, 1, 20)")
      insertEvents("(3, 7, 2, 40)")
      val source = table("events")
      val otherPeerFile =
        deltaFiles(source, source.snapshotManager().latestSnapshot()).head.fileName()
      insertEvents("(4, NULL, 1, 7), (5, NULL, 1, 8)")
      insertEvents("(6, 80, NULL, 90)")

      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events"))
      def stableRows = targetSql("SELECT id, _ROW_ID FROM pose_mv WHERE id IN (3, 6)")

      val initial = refresh()
      val stable = stableRows.collect().toSeq
      sql("UPDATE events SET k = NULL WHERE id = 1")
      val head = source.snapshotManager().latestSnapshot()
      val moved = withUnavailableDataFile(source, otherPeerFile) {
        sql("REFRESH MATERIALIZED VIEW pose_mv")
        table("pose_mv").snapshotManager().latestSnapshot()
      }
      assert(moved.nextRowId() == initial.nextRowId().longValue() + 4L)
      assert(refresh().id() == moved.id())
      checkAnswer(
        sql("SELECT * FROM pose_mv WHERE id IN (1, 2)"),
        Seq(Row(1, 3L, 7, 10), Row(2, 1L, 20, 20)))
      checkAnswer(stableRows, stable)

      deleteWithDv(4)
      assert(refresh().nextRowId() == moved.nextRowId().longValue() + 2L)
      checkAnswer(
        sql("SELECT * FROM pose_mv WHERE id IN (1, 5)"),
        Seq(Row(1, 2L, 8, 10), Row(5, 2L, 8, 10)))
      checkAnswer(stableRows, stable)
    }
  }

  test("refresh bounded global RANGE frames without opening distant input files") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, k INT, value INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val frame = "ORDER BY k RANGE BETWEEN 2 PRECEDING AND 1 FOLLOWING"
      val definition = s"""SELECT id, count(*) OVER ($frame) AS members,
                          | sum(value) OVER ($frame) AS total FROM events""".stripMargin
      createView(definition)
      insertEvents("(1, 7, 7), (2, 8, 8)")
      insertEvents("(3, 9, 9), (4, 10, 10), (5, 10, 100), (6, 11, 11), (7, 12, 12)")
      insertEvents("(8, 13, 13)")
      insertEvents("(9, 1000, 1000)")
      val source = table("events")
      val distant = deltaFiles(source, source.snapshotManager().latestSnapshot()).head.fileName()

      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events"))
      def refreshWithoutDistantFile(): Snapshot =
        checkQueryRefreshWithoutFile("events", distant, definition)
      def stableRows = targetSql("SELECT id, _ROW_ID FROM pose_mv WHERE id IN (1, 2, 8, 9)")

      val initial = refresh()
      val stable = stableRows.collect().toSeq
      sql("UPDATE events SET value = 25 WHERE id = 4")
      val updated = refreshWithoutDistantFile()
      assert(updated.nextRowId() == initial.nextRowId().longValue() + 5L)
      checkAnswer(sql("SELECT * FROM pose_mv WHERE id = 3"), Row(3, 5L, 149L))
      checkAnswer(stableRows, stable)

      deleteWithDv(4)
      val deleted = refreshWithoutDistantFile()
      assert(deleted.nextRowId() == updated.nextRowId().longValue() + 4L)
      checkAnswer(sql("SELECT * FROM pose_mv WHERE id = 3"), Row(3, 4L, 124L))
      checkAnswer(stableRows, stable)
    }
  }

  test("coalesce a batch of changed RANGE keys without opening distant input files") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, k INT, value INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition = """SELECT id, sum(value) OVER (
                         | ORDER BY k RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING
                         |) AS total FROM events""".stripMargin
      createView(definition)
      sql("""INSERT INTO events SELECT /*+ COALESCE(1) */ int(id), int(id), int(id)
            |FROM range(1, 131)""".stripMargin)
      insertEvents("(1000, 10000, 10000)")
      val source = table("events")
      val distant = deltaFiles(source, source.snapshotManager().latestSnapshot()).head.fileName()
      val initial = checkQueryRefresh("*", definition, Seq("events"))
      val stable = targetSql("SELECT _ROW_ID FROM pose_mv WHERE id = 1000").head()

      sql("UPDATE events SET value = value + 1 WHERE id <= 129")
      val updated = checkQueryRefreshWithoutFile("events", distant, definition)
      assert(updated.nextRowId() == initial.nextRowId().longValue() + 130L)
      checkAnswer(sql("SELECT total FROM pose_mv WHERE id = 130"), Row(260L))
      checkAnswer(targetSql("SELECT _ROW_ID FROM pose_mv WHERE id = 1000"), stable)
    }
  }

  test("refresh descending bounded RANGE frames after an order key moves into NULL peers") {
    withTable("events", "pose_mv") {
      sql(
        s"CREATE TABLE events (id INT, k BIGINT, value INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val order = "ORDER BY k DESC NULLS LAST RANGE BETWEEN"
      val definition =
        s"""SELECT id, sum(value) OVER ($order 1 PRECEDING AND 2 FOLLOWING) AS total,
           | count(*) OVER ($order 2 FOLLOWING AND 3 FOLLOWING) AS members FROM events""".stripMargin
      createView(definition)
      insertEvents("(1, 10, 5), (2, 10, 8), (3, 9, 12), (4, 8, 20)")
      insertEvents("(5, NULL, 30), (6, NULL, 40), (7, 11, 50), (8, 100, 1)")

      checkQueryRefresh("*", definition, Seq("events"))
      val stable = targetSql("SELECT _ROW_ID FROM pose_mv WHERE id = 8").head()
      sql("UPDATE events SET k = NULL WHERE id = 2")
      checkQueryRefresh("*", definition, Seq("events"))
      checkAnswer(
        sql("SELECT * FROM pose_mv WHERE id IN (2, 5, 6)"),
        Seq(Row(2, 78L, 3L), Row(5, 78L, 3L), Row(6, 78L, 3L)))
      checkAnswer(targetSql("SELECT _ROW_ID FROM pose_mv WHERE id = 8"), stable)
    }
  }

  test("rebuild a bounded RANGE window when Spark can overflow its frame bounds") {
    withSQLConf("spark.sql.ansi.enabled" -> "false") {
      withTable("events", "pose_mv") {
        sql(s"CREATE TABLE events (id INT, k INT, value INT) TBLPROPERTIES ($dataEvolutionOptions)")
        val definition = """SELECT id, min(value) OVER (
                           | ORDER BY k NULLS LAST RANGE BETWEEN 3 PRECEDING AND 3 PRECEDING
                           |) AS low FROM events""".stripMargin
        createView(definition)
        insertEvents("(1, -2147483648, 10), (2, 2147483645, 20), (3, NULL, 30)")
        val initial = checkQueryRefresh("*", definition, Seq("events"))
        val target = table("pose_mv")
        val initialFiles = deltaFiles(target, initial).map(_.fileName()).toSet
        sql("UPDATE events SET value = 25 WHERE id = 2")
        val updated = checkQueryRefresh("*", definition, Seq("events"))
        // A rebuilding overwrite removes old data files, while incrementally deleting rows uses DVs.
        assert(deltaFiles(target, updated).exists(file => initialFiles.contains(file.fileName())))
      }
    }
  }

  test("refresh bounded global ROWS frames without opening distant input files") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, k INT, value INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val near = "ORDER BY k ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING"
      val ahead = "ORDER BY k ROWS BETWEEN 2 FOLLOWING AND 3 FOLLOWING"
      val definition =
        s"""SELECT id, sum(value) OVER ($near) AS neighbors,
           | sum(value) OVER ($ahead) AS next_rows, first_value(value) OVER ($near) AS first,
           | last_value(value) IGNORE NULLS OVER ($near) AS last,
           | nth_value(value, 2) IGNORE NULLS OVER ($near) AS second
           | FROM events""".stripMargin
      createView(definition)
      insertEvents("(1, 10, 10), (2, 20, 20), (3, 30, 30)")
      insertEvents("(4, 40, 40), (5, 50, 50), (6, 60, 60)")
      insertEvents(
        "(7, 70, NULL), (8, 80, 80), (9, 90, 90), (10, 100, 100), (11, 110, 110), (12, 120, 120)")
      insertEvents("(99, 10000, 10000)")
      val source = table("events")
      val distant = deltaFiles(source, source.snapshotManager().latestSnapshot()).head.fileName()

      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events"))
      def refreshWithoutDistantFile(previous: Snapshot): Snapshot = {
        val refreshed = checkQueryRefreshWithoutFile("events", distant, definition)
        assert(refreshed.id() == previous.id() + 1L)
        refreshed
      }
      def stableRows = targetSql("SELECT id, _ROW_ID FROM pose_mv WHERE id IN (11, 12, 99)")
      def third = sql("SELECT * FROM pose_mv WHERE id = 3")

      val initial = refresh()
      val stable = stableRows.collect().toSeq
      checkAnswer(third, Row(3, 90L, 110L, 20, 40, 30))

      // The inserted row becomes the first successor of 30, outside the second frame.
      insertEvents("(13, 35, 35), (14, 65, 65)")
      val appended = refreshWithoutDistantFile(initial)
      checkAnswer(third, Row(3, 85L, 90L, 20, 35, 30))

      sql("UPDATE events SET value = 45 WHERE id = 4")
      val updated = refreshWithoutDistantFile(appended)
      checkAnswer(third, Row(3, 85L, 95L, 20, 35, 30))

      deleteWithDv(13)
      val deleted = refreshWithoutDistantFile(updated)
      checkAnswer(third, Row(3, 95L, 110L, 20, 45, 30))
      sql("UPDATE events SET k = 75 WHERE id = 14")
      refreshWithoutDistantFile(deleted)
      checkAnswer(stableRows, stable)
    }
  }

  test("prune the gap between bounded ROWS frames for simultaneous changes") {
    withTable("events", "pose_mv") {
      sql(
        s"CREATE TABLE events (id INT, k BIGINT, value INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition = """SELECT id, sum(value) OVER (
                         | ORDER BY k ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING
                         |) AS total FROM events""".stripMargin
      createView(definition)
      insertEvents("(1, 5, 5), (2, 10, 10)")
      insertEvents("(3, 15, 15)")
      insertEvents("(4, 20, 20), (5, 25, 25)")
      insertEvents("(99, 5000, 5000)")
      val source = table("events")
      val gap = deltaFiles(source, source.snapshotManager().latestSnapshot()).head.fileName()
      insertEvents("(11, 10005, 5), (12, 10010, 10)")
      insertEvents("(13, 10015, 15)")
      insertEvents("(14, 10020, 20), (15, 10025, 25)")
      val initial = checkQueryRefresh("*", definition, Seq("events"))
      val stable = targetSql("SELECT _ROW_ID FROM pose_mv WHERE id = 99").head()

      sql("UPDATE events SET value = value + 1 WHERE id IN (3, 13)")
      val updated = checkQueryRefreshWithoutFile("events", gap, definition)
      assert(updated.nextRowId() == initial.nextRowId().longValue() + 6L)
      checkAnswer(sql("SELECT total FROM pose_mv WHERE id IN (3, 13)"), Seq(Row(46L), Row(46L)))
      checkAnswer(targetSql("SELECT _ROW_ID FROM pose_mv WHERE id = 99"), stable)
    }
  }

  test("preserve the NULL neighbor of a descending ROWS frame") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, k INT, value INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition = """SELECT id, sum(value) OVER (
                         | ORDER BY k DESC NULLS LAST ROWS BETWEEN 1 PRECEDING AND CURRENT ROW
                         |) AS total FROM events""".stripMargin
      createView(definition)
      insertEvents("(1, 20, 20), (2, 10, 10), (3, NULL, 100)")
      checkQueryRefresh("*", definition, Seq("events"))
      checkAnswer(sql("SELECT total FROM pose_mv WHERE id = 3"), Row(110L))

      sql("UPDATE events SET value = 11 WHERE id = 2")
      checkQueryRefresh("*", definition, Seq("events"))
      checkAnswer(sql("SELECT total FROM pose_mv WHERE id = 3"), Row(111L))
    }
  }

  test("refresh a descending ROWS frame at the input edge with a neighbor in another file") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, score INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition =
        "SELECT id, sum(score) OVER (ORDER BY id DESC ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) " +
          "AS total FROM events"
      createView(definition)
      insertEvents("(100, 10), (300, 20)")
      insertEvents("(500, 30)")

      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events"))
      def unchanged = targetSql("SELECT _ROW_ID FROM pose_mv WHERE id = 100")

      val initial = refresh()
      val stable = unchanged.head()
      sql("UPDATE events SET score = 31 WHERE id = 500")
      val updated = refresh()
      assert(updated.nextRowId() == initial.nextRowId().longValue() + 2L)
      checkAnswer(sql("SELECT total FROM pose_mv WHERE id = 300"), Row(51L))
      checkAnswer(unchanged, stable)
    }
  }

  test("rebuild a bounded ROWS window with a tied neighbor order") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, score INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition =
        "SELECT id, sum(score) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) " +
          "AS total FROM events"
      createView(definition)
      insertEvents("(1, 10), (2, 20), (3, 30)")
      val initial = checkQueryRefresh("*", definition, Seq("events"))
      val target = table("pose_mv")
      val initialFiles = deltaFiles(target, initial).map(_.fileName()).toSet
      insertEvents("(2, 20)")
      val updated = checkQueryRefresh("*", definition, Seq("events"))
      assert(deltaFiles(target, updated).exists(file => initialFiles.contains(file.fileName())))
      checkAnswer(sql("SELECT total FROM pose_mv WHERE id = 2"), Seq(Row(30L), Row(40L)))
    }
  }

  test("rebuild a bounded global window over a grouped FIRST result") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, k INT, value INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition = """SELECT k, selected, sum(selected) OVER (
                         | ORDER BY k ROWS BETWEEN 1 PRECEDING AND CURRENT ROW
                         |) AS total
                         |FROM (SELECT k, first(value) AS selected FROM events GROUP BY k) g
                         |""".stripMargin
      createView(definition)
      insertEvents("(1, 10, 5), (2, 10, 9), (3, 20, 10), (4, 30, 30)")
      val source = table("events")
      val head = source.snapshotManager().latestSnapshot()
      sql("REFRESH MATERIALIZED VIEW pose_mv")
      val target = table("pose_mv")
      val initial = target.snapshotManager().latestSnapshot()
      checkCheckpoint(initial, head)
      val initialFiles = deltaFiles(target, initial).map(_.fileName()).toSet
      val chosen = sql("SELECT selected FROM pose_mv WHERE k = 10").head().getInt(0)
      assert(Set(5, 9).contains(chosen))

      deleteWithDv(if (chosen == 5) 1 else 2)
      val updated = checkQueryRefresh("*", definition, Seq("events"))
      assert(deltaFiles(target, updated).exists(file => initialFiles.contains(file.fileName())))
      checkAnswer(sql("SELECT total FROM pose_mv WHERE k = 20"), Row(24L - chosen))
    }
  }

  test("keep a global row-number prefix for changes strictly after its cutoff") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, score INT, tag INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition = """SELECT id, score, tag, rn FROM (
                         | SELECT id, score, tag, row_number() OVER (
                         |   ORDER BY score DESC NULLS LAST, tag ASC NULLS LAST, id ASC) AS rn
                         | FROM events
                         |) w WHERE rn <= 2""".stripMargin
      createView(definition)
      insertEvents("(1, 90, 1)")
      val source = table("events")
      val topFile = deltaFiles(source, source.snapshotManager().latestSnapshot()).head.fileName()

      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events"))
      def rankedRowIds = targetSql("SELECT rn, _ROW_ID FROM pose_mv")

      refresh()
      insertEvents("(2, 80, 2), (3, 80, NULL)")
      val filled = refresh()
      assert(filled.commitKind() == Snapshot.CommitKind.APPEND)
      val stable = rankedRowIds.collect().toSeq

      insertEvents("(4, 80, 3), (5, NULL, 1), (6, NULL, 2)")
      val head = source.snapshotManager().latestSnapshot()
      val appended = withUnavailableDataFile(source, topFile) {
        sql("REFRESH MATERIALIZED VIEW pose_mv")
        table("pose_mv").snapshotManager().latestSnapshot()
      }
      assert(appended.id() == filled.id() + 1L)
      assert(appended.nextRowId() == filled.nextRowId())
      assert(refresh().id() == appended.id())
      checkAnswer(rankedRowIds, stable)

      deleteWithDv(4)
      assert(refresh().nextRowId() == appended.nextRowId())
      checkAnswer(rankedRowIds, stable)
      insertEvents("(2, 80, 2)")
      val tied = refresh()
      assert(tied.nextRowId() == appended.nextRowId())
      checkAnswer(rankedRowIds, stable)

      sql("UPDATE events SET score = 95 WHERE id = 5")
      val promoted = refresh()
      // Incremental target deletions also produce an OVERWRITE snapshot.
      assert(promoted.indexManifest() != null)
      checkAnswer(sql("SELECT id, rn FROM pose_mv"), Seq(Row(5, 1), Row(1, 2)))
      deleteWithDv(5)
      val refilled = refresh()
      assert(
        refilled.indexManifest() != null && refilled.indexManifest() != promoted.indexManifest())
      checkAnswer(sql("SELECT id, rn FROM pose_mv"), Seq(Row(1, 1), Row(2, 2)))
    }
  }

  test("repair a global row-number prefix without reading payloads beyond its cutoff") {
    withTable("events", "pose_mv") {
      sql(
        s"CREATE TABLE events (id INT, score INT, value INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition = """SELECT id, score, value, rn FROM (
                         | SELECT id, score, value,
                         |   row_number() OVER (ORDER BY score DESC NULLS LAST, id) AS rn
                         | FROM events
                         |) ranked WHERE rn <= 2""".stripMargin
      createView(definition)
      insertEvents("(1, 99, 10), (2, 95, 20)")
      insertEvents("(3, 90, 30)")
      insertEvents("(90, 0, 100)")
      val source = table("events")
      val coldFile = deltaFiles(source, source.snapshotManager().latestSnapshot()).head.fileName()
      sql("UPDATE events SET value = 999 WHERE id = 90")
      val payloadFile = deltaFiles(source, source.snapshotManager().latestSnapshot()).head
      assert(payloadFile.writeCols().asScala.toSeq == Seq("value"))

      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events"))
      def refreshWithout(file: String): Snapshot = withUnavailableDataFile(source, file) {
        val head = source.snapshotManager().latestSnapshot()
        sql("REFRESH MATERIALIZED VIEW pose_mv")
        table("pose_mv").snapshotManager().latestSnapshot()
      }
      def stableRowId = targetSql("SELECT _ROW_ID FROM pose_mv WHERE rn = 1")

      val initial = refresh()
      val stable = stableRowId.head()
      insertEvents("(4, 98, 40), (5, 85, 50)")
      val promoted = refreshWithout(coldFile)
      assert(promoted.id() == initial.id() + 1L)
      assert(promoted.nextRowId() == initial.nextRowId().longValue() + 1L)
      assert(refresh().id() == promoted.id())
      checkAnswer(sql("SELECT id, rn FROM pose_mv"), Seq(Row(1, 1), Row(4, 2)))
      checkAnswer(stableRowId, stable)

      deleteWithDv(4)
      val refilled = refreshWithout(payloadFile.fileName())
      assert(refilled.id() == promoted.id() + 1L)
      assert(refilled.nextRowId() == promoted.nextRowId().longValue() + 1L)
      assert(refresh().id() == refilled.id())
      checkAnswer(sql("SELECT id, rn FROM pose_mv"), Seq(Row(1, 1), Row(2, 2)))
      checkAnswer(stableRowId, stable)
    }
  }

  test("repair a tied row-number cutoff using the previously materialized member") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, score INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition =
        """SELECT id, score, rn FROM (
          | SELECT id, score, row_number() OVER (ORDER BY score DESC NULLS LAST) AS rn
          | FROM events
          |) ranked WHERE rn <= 2""".stripMargin
      createView(definition)
      insertEvents("(1, 99), (2, 90), (3, 90), (4, NULL)")
      val head = table("events").snapshotManager().latestSnapshot()
      sql("REFRESH MATERIALIZED VIEW pose_mv")
      val initial = table("pose_mv").snapshotManager().latestSnapshot()
      checkCheckpoint(initial, head)
      val selected = sql("SELECT id FROM pose_mv WHERE rn = 2").head().getInt(0)
      assert(Set(2, 3).contains(selected))
      val stable = targetSql("SELECT _ROW_ID FROM pose_mv WHERE rn = 1").head()

      deleteWithDv(selected)
      val untied = checkQueryRefresh("*", definition, Seq("events"))
      assert(untied.nextRowId() == initial.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT id FROM pose_mv WHERE rn = 2"), Row(5 - selected))
      deleteWithDv(5 - selected)
      val refilled = checkQueryRefresh("*", definition, Seq("events"))
      assert(refilled.nextRowId() == untied.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT id, score FROM pose_mv WHERE rn = 2"), Row(4, null))
      checkAnswer(targetSql("SELECT _ROW_ID FROM pose_mv WHERE rn = 1"), stable)

      deleteWithDv(4)
      val short = checkQueryRefresh("*", definition, Seq("events"))
      assert(short.nextRowId() == refilled.nextRowId())
      checkAnswer(sql("SELECT id, rn FROM pose_mv"), Row(1, 1))
      checkAnswer(targetSql("SELECT _ROW_ID FROM pose_mv WHERE rn = 1"), stable)
    }
  }

  test("refresh only affected window partitions behind a CTE filter") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, g INT, score INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition =
        """WITH ranked AS (
          | SELECT id, g, score, row_number() OVER (PARTITION BY g ORDER BY score DESC, id) AS rn
          | FROM events
          |)
          |SELECT id, g, score, rn FROM ranked WHERE rn <= 2""".stripMargin
      createView(definition)
      insertEvents("(1, 7, 30), (2, 7, 20), (3, 7, 10)")
      insertEvents("(4, NULL, 5), (5, NULL, 6)")
      insertEvents("(6, 80, 10), (7, 80, 20)")

      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events"))

      val first = refresh()
      val stable = targetSql("SELECT _ROW_ID FROM pose_mv WHERE g = 80").collect().toSeq
      sql("UPDATE events SET score = 40 WHERE id = 3")
      val updated = refresh()
      assert(updated.nextRowId() == first.nextRowId().longValue() + 2L)
      sql("UPDATE events SET g = NULL WHERE id = 1")
      val moved = refresh()
      assert(moved.nextRowId() == updated.nextRowId().longValue() + 4L)
      sql("DELETE FROM events WHERE id = 3")
      refresh()
      checkAnswer(targetSql("SELECT _ROW_ID FROM pose_mv WHERE g = 80"), stable)
    }
  }

  test("incrementally refresh a join over partitioned window results") {
    withTable("events", "annotations", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, k INT, score INT) TBLPROPERTIES ($dataEvolutionOptions)")
      sql(
        s"CREATE TABLE annotations (id INT, k INT, label STRING) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition =
        """WITH ranked AS (
          |  SELECT id, k, score, row_number() OVER (PARTITION BY k ORDER BY score DESC, id) AS rn
          |  FROM events
          |)
          |SELECT w.id AS event_id, w.score, a.label
          |FROM ranked w JOIN annotations a ON w.k <=> a.k WHERE w.rn = 1
          |""".stripMargin
      createView(definition)
      insertEvents("(1, 7, 30), (2, 7, 20), (3, 7, 10)")
      insertEvents("(4, NULL, 5), (5, NULL, 6)")
      insertEvents("(6, 80, 10)")
      sql(
        "INSERT INTO annotations VALUES (11, 7, 'first'), (12, NULL, 'unknown'), (13, 80, 'stable')")

      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events", "annotations"))

      val initial = refresh()
      val stable = targetSql("SELECT _ROW_ID FROM pose_mv WHERE event_id = 6").head()
      sql("UPDATE events SET score = 40 WHERE id = 3")
      sql("UPDATE annotations SET label = 'edited' WHERE id = 11")
      val updated = refresh()
      assert(updated.nextRowId() == initial.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT * FROM pose_mv WHERE label = 'edited'"), Row(3, 40, "edited"))

      sql("UPDATE events SET k = NULL WHERE id = 3")
      val moved = refresh()
      assert(moved.nextRowId() == updated.nextRowId().longValue() + 2L)
      deleteWithDv(3)
      val deleted = refresh()
      assert(deleted.nextRowId() == moved.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT * FROM pose_mv WHERE label = 'unknown'"), Row(5, 6, "unknown"))
      checkAnswer(targetSql("SELECT _ROW_ID FROM pose_mv WHERE event_id = 6"), stable)
    }
  }

  test("track partition moves through a window with an unused result column") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, k INT, value INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition =
        """SELECT sum(value) AS total FROM (
          |  SELECT value, row_number() OVER (PARTITION BY k ORDER BY id) AS rn FROM events
          |) ranked
          |""".stripMargin
      createView(definition)
      insertEvents("(1, 1, 10)")
      insertEvents("(2, 2, 20)")
      checkQueryRefresh("*", definition, Seq("events"))
      sql("UPDATE events SET value = 11 WHERE id = 1")
      sql("UPDATE events SET k = 1 WHERE id = 2")
      val refreshed = checkQueryRefresh("*", definition, Seq("events"))
      assert(refreshed.refreshState().scalarAggregates().get(0).sum() == "31")
    }
  }

  test("refresh duplicate projected windows without the partition key") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, g INT, score INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition =
        """WITH ranking AS (
          | SELECT score, row_number() OVER (PARTITION BY g ORDER BY score DESC, id) AS rn
          | FROM events
          |)
          |SELECT score, rn FROM ranking WHERE rn <= 2""".stripMargin
      createView(definition)
      insertEvents("(1, 7, 100), (2, 7, 90), (3, 7, 5)")
      insertEvents("(4, 8, 100), (5, 8, 90)")
      insertEvents("(6, NULL, 20), (7, NULL, 10)")
      insertEvents("(8, 80, 500), (9, 80, 400)")

      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events"))

      val initial = refresh()
      val stable = targetSql("SELECT _ROW_ID FROM pose_mv WHERE score >= 400").collect().toSeq
      sql("UPDATE events SET score = 110 WHERE id = 3")
      val updated = refresh()
      assert(updated.nextRowId() == initial.nextRowId().longValue() + 2L)
      checkAnswer(sql("SELECT * FROM pose_mv WHERE score = 100 AND rn = 1"), Row(100, 1))
      sql("UPDATE events SET g = NULL WHERE id = 1")
      refresh()
      sql("DELETE FROM events WHERE id = 3")
      refresh()
      checkAnswer(targetSql("SELECT _ROW_ID FROM pose_mv WHERE score >= 400"), stable)
    }
  }
}
