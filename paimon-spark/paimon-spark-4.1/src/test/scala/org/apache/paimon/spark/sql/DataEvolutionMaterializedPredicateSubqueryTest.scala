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

class DataEvolutionMaterializedPredicateSubqueryTest
  extends DataEvolutionMaterializedQueryTestBase {

  test("incrementally refresh NOT IN as the first and last right NULL change") {
    withTable("events", "annotations", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, k INT) TBLPROPERTIES ($dataEvolutionOptions)")
      sql(s"CREATE TABLE annotations (id INT, k INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition = "SELECT id, k FROM events WHERE k NOT IN (SELECT k FROM annotations)"
      createView(definition)
      insertEvents("(1, 7), (2, 9), (3, NULL), (4, 80)")
      sql("INSERT INTO annotations VALUES (10, 7)")

      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events", "annotations"))

      val initial = refresh()
      sql("INSERT INTO annotations VALUES (11, NULL), (12, NULL), (13, 99)")
      val suppressed = refresh()
      assert(suppressed.nextRowId() == initial.nextRowId())
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq.empty[Row])

      deleteWithDv(11, "annotations")
      val oneNull = refresh()
      assert(oneNull.id() == suppressed.id() + 1L)
      assert(oneNull.nextRowId() == suppressed.nextRowId())
      deleteWithDv(12, "annotations")
      val restored = refresh()
      assert(restored.nextRowId() == oneNull.nextRowId().longValue() + 2L)
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(2, 9), Row(4, 80)))

      val stable = targetSql("SELECT _ROW_ID FROM pose_mv WHERE id = 4").head()
      sql("UPDATE annotations SET k = 9 WHERE id = 10")
      assert(refresh().nextRowId() == restored.nextRowId().longValue() + 1L)
      checkAnswer(targetSql("SELECT _ROW_ID FROM pose_mv WHERE id = 4"), stable)
    }
  }

  test("incrementally refresh NOT IN for empty inputs and duplicate right keys") {
    withTable("events", "annotations", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, k INT) TBLPROPERTIES ($dataEvolutionOptions)")
      sql(
        s"CREATE TABLE annotations (id INT, k INT, enabled BOOLEAN) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition =
        "SELECT id, k FROM events WHERE k NOT IN (SELECT k FROM annotations WHERE enabled)"
      createView(definition)
      insertEvents("(1, 7), (2, 9), (3, NULL), (4, 80), (5, 99), (6, 7)")

      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events", "annotations"))

      val initial = refresh()
      val stable = targetSql("SELECT id, _ROW_ID FROM pose_mv WHERE id IN (2, 4)").collect().toSeq
      sql(
        "INSERT INTO annotations VALUES (11, 7, true), (12, 7, true), (13, 99, true), (14, NULL, false)")
      val nonempty = refresh()
      assert(nonempty.nextRowId() == initial.nextRowId())
      checkAnswer(targetSql("SELECT id, _ROW_ID FROM pose_mv"), stable)

      deleteWithDv(11, "annotations")
      val oneCopy = refresh()
      assert(oneCopy.nextRowId() == nonempty.nextRowId())
      checkAnswer(targetSql("SELECT id, _ROW_ID FROM pose_mv"), stable)
      deleteWithDv(12, "annotations")
      val noCopies = refresh()
      assert(noCopies.nextRowId() == oneCopy.nextRowId().longValue() + 2L)
      checkAnswer(targetSql("SELECT id, _ROW_ID FROM pose_mv WHERE id IN (2, 4)"), stable)

      sql("UPDATE events SET k = 99 WHERE id = 2")
      val leftChanged = refresh()
      assert(leftChanged.nextRowId() == noCopies.nextRowId())
      val remaining = targetSql("SELECT id, _ROW_ID FROM pose_mv").collect().toSeq
      sql("UPDATE annotations SET enabled = false WHERE id = 13")
      val empty = refresh()
      assert(empty.nextRowId() == leftChanged.nextRowId().longValue() + 3L)
      checkAnswer(targetSql("SELECT id, _ROW_ID FROM pose_mv WHERE id IN (1, 4, 6)"), remaining)
    }
  }

  test("clear a partitioned NOT IN target without reading source or target rows") {
    withTable("events", "annotations", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, k INT, p INT) TBLPROPERTIES ($dataEvolutionOptions)")
      sql(s"CREATE TABLE annotations (id INT, k INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition = "SELECT id, k, p FROM events WHERE k NOT IN (SELECT k FROM annotations)"
      sql(s"CREATE MATERIALIZED VIEW pose_mv PARTITIONED BY (p) AS $definition")
      insertEvents("(1, 1, 1), (2, 2, 1), (3, NULL, 2), (4, 4, 2)")
      val source = table("events")
      val target = table("pose_mv")
      val sourceFile = deltaFiles(source, source.snapshotManager().latestSnapshot()).head.fileName()

      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events", "annotations"))

      val initial = refresh()
      val targetFile = deltaFiles(target, initial).head.fileName()
      deleteWithDv(1)
      val withDv = refresh()
      assert(withDv.indexManifest() != initial.indexManifest())

      sql("INSERT INTO annotations SELECT /*+ COALESCE(1) */ * FROM VALUES (10, NULL), (11, 4)")
      val cleared = withUnavailableDataFile(source, sourceFile) {
        withUnavailableDataFile(target, targetFile) {
          sql("REFRESH MATERIALIZED VIEW pose_mv")
          target.snapshotManager().latestSnapshot()
        }
      }
      assert(cleared.id() == withDv.id() + 1L)
      assert(cleared.commitKind() == Snapshot.CommitKind.OVERWRITE)
      assert(cleared.totalRecordCount() == 0L)
      assert(cleared.nextRowId() == withDv.nextRowId())
      assert(refresh().id() == cleared.id())

      deleteWithDv(10, "annotations")
      val restored = refresh()
      assert(restored.nextRowId() == cleared.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT * FROM pose_mv"), Row(2, 2, 1))
    }
  }

  test("refresh a NOT IN branch when its filtered right input loses its last NULL") {
    withTable("events", "annotations", "kept_rows", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, k INT) TBLPROPERTIES ($dataEvolutionOptions)")
      sql(
        s"CREATE TABLE annotations (id INT, k INT, enabled BOOLEAN) TBLPROPERTIES ($dataEvolutionOptions)")
      sql(s"CREATE TABLE kept_rows (id INT, k INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition =
        "SELECT id, k FROM events WHERE k NOT IN (SELECT k FROM annotations WHERE enabled) " +
          "UNION ALL SELECT id, k FROM kept_rows"
      createView(definition)
      insertEvents("(1, NULL), (2, 8)")
      sql("INSERT INTO kept_rows VALUES (99, 99)")

      def refresh(): Snapshot =
        checkQueryRefresh("*", definition, Seq("events", "annotations", "kept_rows"))
      def keptRow = targetSql("SELECT _ROW_ID FROM pose_mv WHERE id = 99")

      val initial = refresh()
      val stable = keptRow.head()
      sql(
        "INSERT INTO annotations SELECT /*+ COALESCE(1) */ * FROM VALUES (10, NULL, true), (11, 8, false)")
      val suppressed = refresh()
      assert(suppressed.nextRowId() == initial.nextRowId())
      checkAnswer(sql("SELECT * FROM pose_mv"), Row(99, 99))
      checkAnswer(keptRow, stable)

      deleteWithDv(10, "annotations")
      sql("UPDATE events SET k = 12 WHERE id = 2")
      assert(refresh().nextRowId() == suppressed.nextRowId().longValue() + 2L)
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(1, null), Row(2, 12), Row(99, 99)))
      checkAnswer(keptRow, stable)
    }
  }

  test("scope NOT IN to changed left keys when a large right input stays unchanged") {
    withTable("events", "annotations", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, k INT) TBLPROPERTIES ($dataEvolutionOptions)")
      sql(s"CREATE TABLE annotations (id INT, k INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition = "SELECT id, k FROM events WHERE k NOT IN (SELECT k FROM annotations)"
      createView(definition)
      insertEvents("(1, 7), (2, 300), (3, NULL), (4, 999)")
      sql("INSERT INTO annotations SELECT CAST(id AS INT), CAST(id AS INT) FROM range(256)")
      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events", "annotations"))
      def stableRow = targetSql("SELECT _ROW_ID FROM pose_mv WHERE id = 4")
      val initial = refresh()
      val stable = stableRow.head()

      sql("UPDATE events SET k = CASE WHEN id = 1 THEN 400 ELSE 16 END WHERE id IN (1, 2)")
      withSQLConf(
        "spark.sql.autoBroadcastJoinThreshold" -> "-1",
        "spark.sql.adaptive.autoBroadcastJoinThreshold" -> "-1",
        "spark.sql.maxBroadcastTableSize" -> "1k") {
        sql("REFRESH MATERIALIZED VIEW pose_mv")
      }
      val updated = refresh()
      assert(updated.id() == initial.id() + 1L)
      assert(updated.nextRowId() == initial.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(1, 400), Row(4, 999)))
      checkAnswer(stableRow, stable)

      sql("INSERT INTO annotations VALUES (300, NULL)")
      val suppressed = refresh()
      insertEvents("(5, 500)")
      val stillSuppressed = refresh()
      assert(stillSuppressed.id() == suppressed.id() + 1L)
      assert(stillSuppressed.nextRowId() == suppressed.nextRowId())
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq.empty[Row])

      sql("TRUNCATE TABLE annotations")
      val unblocked = refresh()
      insertEvents("(6, NULL)")
      assert(refresh().nextRowId() == unblocked.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT id FROM pose_mv WHERE k IS NULL"), Seq(Row(3), Row(6)))
    }
  }

  test("skip the left input for NOT IN when another right copy survives a DV delete") {
    withTable("events", "annotations", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, k INT) TBLPROPERTIES ($dataEvolutionOptions)")
      sql(s"CREATE TABLE annotations (id INT, k INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition = "SELECT id, k FROM events WHERE k NOT IN (SELECT k FROM annotations)"
      createView(definition)
      insertEvents("(1, 7), (2, 7)")
      val source = table("events")
      val hidden = deltaFiles(source, source.snapshotManager().latestSnapshot()).head.fileName()
      insertEvents("(3, 99), (4, NULL)")
      sql("INSERT INTO annotations SELECT /*+ COALESCE(1) */ * FROM VALUES (10, 7), (11, 8)")
      sql("INSERT INTO annotations SELECT /*+ COALESCE(1) */ * FROM VALUES (12, 7), (13, 9)")
      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events", "annotations"))
      val initial = refresh()
      val stable = targetSql("SELECT _ROW_ID FROM pose_mv WHERE id = 3").head()

      deleteWithDv(10, "annotations")
      val same = withUnavailableDataFile(source, hidden) {
        sql("REFRESH MATERIALIZED VIEW pose_mv")
        table("pose_mv").snapshotManager().latestSnapshot()
      }
      assert(same.id() == initial.id() + 1L)
      assert(same.nextRowId() == initial.nextRowId())
      assert(refresh().id() == same.id())

      deleteWithDv(12, "annotations")
      val unblocked = refresh()
      assert(unblocked.nextRowId() == same.nextRowId().longValue() + 2L)
      checkAnswer(sql("SELECT id FROM pose_mv"), Seq(Row(1), Row(2), Row(3)))
      checkAnswer(targetSql("SELECT _ROW_ID FROM pose_mv WHERE id = 3"), stable)
    }
  }

  test("refresh NOT IN across wide right input transitions") {
    withTable("events", "annotations", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, k INT) TBLPROPERTIES ($dataEvolutionOptions)")
      sql(s"CREATE TABLE annotations (id INT, k INT) TBLPROPERTIES ($dataEvolutionOptions)")
      sql("INSERT INTO events SELECT CAST(id AS INT), CAST(id AS INT) FROM range(300)")
      insertEvents("(998, NULL), (999, 999)")
      val definition = "SELECT id, k FROM events WHERE k NOT IN (SELECT k FROM annotations)"
      createView(definition)

      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events", "annotations"))
      def unmatchedRowId: Row = targetSql("SELECT _ROW_ID FROM pose_mv WHERE id = 999").head()

      val initial = refresh()
      val stable = unmatchedRowId
      sql("INSERT INTO annotations SELECT CAST(id AS INT), CAST(id AS INT) FROM range(300)")
      val nonempty = refresh()
      assert(nonempty.nextRowId() == initial.nextRowId())
      checkAnswer(sql("SELECT * FROM pose_mv"), Row(999, 999))
      assert(unmatchedRowId == stable)

      sql(
        """INSERT INTO annotations SELECT /*+ COALESCE(1) */ CAST(id AS INT),
          |CASE WHEN id = 600 THEN NULL ELSE CAST(id AS INT) END FROM range(300, 601)""".stripMargin)
      val suppressed = refresh()
      assert(suppressed.nextRowId() == nonempty.nextRowId())
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq.empty[Row])

      deleteWithDv(600, "annotations")
      withSQLConf(
        "spark.sql.autoBroadcastJoinThreshold" -> "-1",
        "spark.sql.adaptive.autoBroadcastJoinThreshold" -> "-1",
        "spark.sql.maxBroadcastTableSize" -> "1k") {
        sql("REFRESH MATERIALIZED VIEW pose_mv")
      }
      val restored = refresh()
      assert(restored.id() == suppressed.id() + 1L)
      assert(restored.nextRowId() == suppressed.nextRowId().longValue() + 1L)
      val restoredRowId = unmatchedRowId
      sql("TRUNCATE TABLE annotations")
      val empty = refresh()
      assert(empty.nextRowId() == restored.nextRowId().longValue() + 301L)
      checkAnswer(sql("SELECT * FROM pose_mv WHERE k IS NULL"), Row(998, null))
      assert(unmatchedRowId == restoredRowId)
    }
  }

  test("match wide NOT IN changes on both inputs and preserve unchanged output rows") {
    withTable("events", "annotations", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, k INT) TBLPROPERTIES ($dataEvolutionOptions)")
      sql(s"CREATE TABLE annotations (id INT, k INT) TBLPROPERTIES ($dataEvolutionOptions)")
      sql("INSERT INTO events SELECT CAST(id AS INT), CAST(id AS INT) FROM range(302)")
      insertEvents("(998, NULL), (999, 999)")
      sql("INSERT INTO annotations SELECT CAST(id AS INT), CAST(id AS INT) FROM range(300)")
      val definition = "SELECT id, k FROM events WHERE k NOT IN (SELECT k FROM annotations)"
      createView(definition)

      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events", "annotations"))

      val initial = refresh()
      val stable = targetSql("SELECT _ROW_ID FROM pose_mv WHERE id = 999").head()
      sql("UPDATE annotations SET k = CASE WHEN id = 0 THEN 300 ELSE k END")
      sql("UPDATE events SET k = 1 WHERE id = 301")
      val changedRight = refresh()
      assert(changedRight.nextRowId() == initial.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(0, 0), Row(999, 999)))

      sql("UPDATE annotations SET k = 0 WHERE id = 0")
      sql("UPDATE events SET k = id")
      val changedLeft = refresh()
      assert(changedLeft.nextRowId() == changedRight.nextRowId().longValue() + 3L)
      checkAnswer(targetSql("SELECT _ROW_ID FROM pose_mv WHERE id = 999"), stable)
    }
  }

  test("incrementally refresh scalar aggregates over NOT IN") {
    withTable("events", "annotations", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, k INT, value INT) TBLPROPERTIES ($dataEvolutionOptions)")
      sql(
        s"CREATE TABLE annotations (id INT, k INT, enabled BOOLEAN) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition =
        """SELECT count(*) AS n, count(DISTINCT value) AS distinct_values, min(value) AS minimum
          |FROM events WHERE k NOT IN (SELECT k FROM annotations WHERE enabled)""".stripMargin
      createView(definition)
      insertEvents("(1, 7, 10), (2, 9, 10), (3, 80, 30), (4, NULL, 20), (5, 7, 5)")
      sql("INSERT INTO annotations VALUES (11, 8, true)")

      def refresh(expected: Row): Snapshot = {
        val snapshot = checkQueryRefresh("*", definition, Seq("events", "annotations"))
        checkAnswer(sql("SELECT * FROM pose_mv"), expected)
        snapshot
      }

      refresh(Row(4L, 3L, 5))
      sql("INSERT INTO annotations VALUES (12, 7, true)")
      refresh(Row(2L, 2L, 10))
      sql("INSERT INTO annotations VALUES (13, NULL, true)")
      refresh(Row(0L, 0L, null))
      sql("UPDATE annotations SET enabled = false WHERE id = 13")
      val restored = refresh(Row(2L, 2L, 10))
      assert(restored.refreshState().scalarAggregates().size() == 3)

      val stable = targetSql("SELECT _ROW_ID FROM pose_mv").head()
      sql("INSERT INTO annotations VALUES (14, 100, true)")
      assert(refresh(Row(2L, 2L, 10)).nextRowId() == restored.nextRowId())
      checkAnswer(targetSql("SELECT _ROW_ID FROM pose_mv"), stable)
    }
  }
}
