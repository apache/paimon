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

class DataEvolutionMaterializedComplexJoinTest extends DataEvolutionMaterializedQueryTestBase {

  test("refresh only the joined pairs involving changed source rows") {
    withTable("events", "annotations", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, k INT, score INT) TBLPROPERTIES ($dataEvolutionOptions)")
      sql(
        s"CREATE TABLE annotations (id INT, k INT, weight INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition =
        "SELECT e.id AS event, a.id AS annotation, e.score + a.weight AS value " +
          "FROM events e JOIN annotations a ON e.k = a.k"
      createView(definition)
      insertEvents("(10, 7, 1), (11, 7, 2), (12, 7, 3)")
      sql(
        "INSERT INTO annotations SELECT /*+ COALESCE(1) */ * FROM VALUES (20, 7, 100), (21, 7, 200), (22, 7, 300)")
      sql("INSERT INTO annotations VALUES (29, 9, 900)")

      def refresh(): Snapshot =
        checkQueryRefresh("event, annotation, value", definition, Seq("events", "annotations"))

      val initial = refresh()
      val stable =
        targetSql("SELECT _ROW_ID FROM pose_mv WHERE event <> 10 AND annotation <> 20")
          .collect()
          .toSeq
      assert(stable.size == 4)
      sql("UPDATE events SET score = 42 WHERE id = 10")
      sql("UPDATE annotations SET weight = 400 WHERE id = 20")
      val updated = refresh()
      assert(updated.nextRowId() == initial.nextRowId().longValue() + 5L)
      checkAnswer(
        targetSql("SELECT _ROW_ID FROM pose_mv WHERE event <> 10 AND annotation <> 20"),
        stable)

      sql("UPDATE events SET k = 9 WHERE id = 12")
      val moved = refresh()
      assert(moved.nextRowId() == updated.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT annotation FROM pose_mv WHERE event = 12"), Row(29))
      sql("DELETE FROM annotations WHERE id = 21")
      val afterDelete = refresh()
      assert(afterDelete.nextRowId() == moved.nextRowId())
    }
  }

  test("refresh a hot-key join after appends and DV deletes on both sides") {
    withTable("events", "annotations", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, k INT) TBLPROPERTIES ($dataEvolutionOptions)")
      sql(s"CREATE TABLE annotations (id INT, k INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition =
        "SELECT e.id * 100 + a.id AS hot_pair FROM events e JOIN annotations a ON e.k = a.k"
      createView(definition)
      sql("INSERT INTO events SELECT /*+ COALESCE(1) */ CAST(id AS INT), 7 FROM range(16)")
      sql("INSERT INTO annotations SELECT /*+ COALESCE(1) */ CAST(id AS INT), 7 FROM range(16)")

      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events", "annotations"))

      val initial = refresh()
      val stable = targetSql("SELECT hot_pair, _ROW_ID FROM pose_mv").collect().toSeq
      assert(stable.size == 256)
      insertEvents("(16, 7)")
      sql("INSERT INTO annotations VALUES (16, 7)")
      val updated = refresh()
      assert(updated.nextRowId() == initial.nextRowId().longValue() + 33L)
      checkAnswer(
        targetSql(
          "SELECT hot_pair, _ROW_ID FROM pose_mv WHERE hot_pair < 1600 AND hot_pair % 100 < 16"),
        stable)
      assert(refresh().id() == updated.id())

      deleteWithDv(0)
      deleteWithDv(0, "annotations")
      assert(refresh().nextRowId() == updated.nextRowId())
      checkAnswer(
        targetSql(
          "SELECT hot_pair, _ROW_ID FROM pose_mv WHERE hot_pair < 1600 AND hot_pair % 100 < 16"),
        stable.filter(row => row.getInt(0) >= 100 && row.getInt(0) % 100 != 0)
      )
    }
  }

  test("refresh only new or removed pairs when an inner join projects its hot key") {
    withTable("events", "annotations", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, k INT) TBLPROPERTIES ($dataEvolutionOptions)")
      sql(s"CREATE TABLE annotations (id INT, k INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition = """SELECT e.k, e.id AS event_id, a.id AS annotation_id
                         |FROM events e JOIN annotations a ON e.k = a.k""".stripMargin
      createView(definition)
      sql("INSERT INTO events SELECT /*+ COALESCE(1) */ CAST(id AS INT), 7 FROM range(16)")
      sql("INSERT INTO annotations SELECT /*+ COALESCE(1) */ CAST(id AS INT), 7 FROM range(16)")

      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events", "annotations"))
      def originalPairs =
        targetSql(
          "SELECT event_id, annotation_id, _ROW_ID FROM pose_mv WHERE event_id < 16 AND annotation_id < 16")

      val initial = refresh()
      val stable = originalPairs.collect().toSeq
      assert(stable.size == 256)
      insertEvents("(16, 7)")
      sql("INSERT INTO annotations VALUES (16, 7)")
      val appended = refresh()
      assert(appended.nextRowId() == initial.nextRowId().longValue() + 33L)
      checkAnswer(originalPairs, stable)

      deleteWithDv(0)
      deleteWithDv(0, "annotations")
      val deleted = refresh()
      assert(deleted.nextRowId() == appended.nextRowId())
      checkAnswer(originalPairs, stable.filter(row => row.getInt(0) != 0 && row.getInt(1) != 0))
    }
  }

  test("prune unchanged files at a hot join key after fragmented DV deletes") {
    withTable("events", "annotations", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, k INT) TBLPROPERTIES ($dataEvolutionOptions)")
      sql(s"CREATE TABLE annotations (id INT, k INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition = """SELECT e.id AS event_id, a.id AS annotation_id
                         |FROM events e JOIN annotations a ON e.k = a.k""".stripMargin
      createView(definition)
      sql("INSERT INTO events SELECT /*+ COALESCE(1) */ CAST(id AS INT), 7 FROM range(260)")
      insertEvents("(1000, 7)")
      val source = table("events")
      val unaffected = deltaFiles(source, source.snapshotManager().latestSnapshot()).head.fileName()
      sql("INSERT INTO annotations VALUES (10, 7), (11, 7)")

      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events", "annotations"))
      def stableRows = targetSql("SELECT annotation_id, _ROW_ID FROM pose_mv WHERE event_id = 1000")
      val initial = refresh()
      val stable = stableRows.collect().toSeq
      val before = source.snapshotManager().latestSnapshot()
      sql("DELETE FROM events WHERE id < 260 AND id % 2 = 0")
      val after = source.snapshotManager().latestSnapshot()
      assert(deltaFiles(source, after).isEmpty && after.indexManifest() != before.indexManifest())
      val refreshed = withUnavailableDataFile(source, unaffected) {
        sql("REFRESH MATERIALIZED VIEW pose_mv")
        table("pose_mv").snapshotManager().latestSnapshot()
      }
      assert(refreshed.id() == initial.id() + 1L)
      assert(refreshed.nextRowId() == initial.nextRowId())
      assert(refresh().id() == refreshed.id())
      checkAnswer(stableRows, stable)
    }
  }

  test("refresh full outer join results by their complete coalesced key") {
    withTable("events", "annotations", "pose_mv") {
      Seq("events", "annotations").foreach {
        name =>
          sql(s"CREATE TABLE $name (id INT, k INT, tag INT) TBLPROPERTIES ($dataEvolutionOptions)")
      }
      val definition =
        """SELECT coalesce(e.k, a.k) AS k, coalesce(e.tag, a.tag) AS tag,
          |       e.id AS event_id, a.id AS annotation_id
          |FROM events e FULL OUTER JOIN annotations a ON e.k = a.k AND e.tag <=> a.tag
          |""".stripMargin
      createView(definition)
      insertEvents("(1, 7, 1)")
      insertEvents("(2, 7, 2), (3, NULL, 8), (4, 7, NULL)")
      sql("INSERT INTO annotations VALUES (12, 7, 2), (13, NULL, 8), (14, 7, 9)")

      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events", "annotations"))
      def stableRows =
        targetSql("SELECT event_id, annotation_id, _ROW_ID FROM pose_mv WHERE tag IN (2, 8, 9)")

      val initial = refresh()
      val stable = stableRows.collect().toSeq
      sql("INSERT INTO annotations VALUES (11, 7, 1), (15, 7, NULL)")
      val matched = refresh()
      assert(matched.nextRowId() == initial.nextRowId().longValue() + 2L)
      checkAnswer(stableRows, stable)

      sql("UPDATE events SET k = NULL WHERE id = 1")
      val unmatched = refresh()
      assert(unmatched.nextRowId() == matched.nextRowId().longValue() + 2L)
      checkAnswer(
        sql("SELECT * FROM pose_mv WHERE tag = 1"),
        Seq(Row(null, 1, 1, null), Row(7, 1, null, 11)))
      checkAnswer(stableRows, stable)
    }
  }

  test("refresh a hot full outer join by changed pairs and skip stable same-key rows") {
    withTable("events", "annotations", "pose_mv") {
      Seq("events", "annotations").foreach {
        side =>
          sql(
            s"CREATE TABLE $side (id INT, k INT, tag INT, value INT) TBLPROPERTIES ($dataEvolutionOptions)")
          sql(
            s"""INSERT INTO $side SELECT /*+ COALESCE(1) */ CAST(id AS INT), 7, CAST(NULL AS INT), 0
               |FROM range(48)""".stripMargin)
      }
      val definition =
        """SELECT coalesce(e.k, a.k) AS k, coalesce(e.tag, a.tag) AS tag,
          | e.id AS event_id, a.id AS annotation_id,
          | coalesce(e.value, 0) + coalesce(a.value, 0) AS total
          |FROM events e FULL OUTER JOIN annotations a ON e.k = a.k AND e.tag <=> a.tag
          |""".stripMargin
      createView(definition)
      val events = table("events")
      val cold = deltaFiles(events, events.snapshotManager().latestSnapshot()).head.fileName()
      insertEvents("(48, 7, NULL, 10)")
      sql("INSERT INTO annotations VALUES (48, 7, NULL, 20)")

      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events", "annotations"))
      def stablePairs =
        targetSql(
          "SELECT event_id, annotation_id, _ROW_ID FROM pose_mv WHERE event_id < 48 AND annotation_id < 48")
      val initial = refresh()
      val stable = stablePairs.collect().toSeq

      sql("UPDATE events SET value = 11 WHERE id = 48")
      sql("UPDATE annotations SET value = 21 WHERE id = 48")
      val (observed, splits) = refreshRowsAndSplits()
      assert(observed > 0 && observed < 2000L, s"Refresh processed $observed output rows")
      assert(splits > 0 && splits < 20L, s"Refresh read $splits Paimon splits")
      val updated = refresh()
      assert(updated.id() == initial.id() + 1L)
      assert(updated.nextRowId() == initial.nextRowId().longValue() + 97L)
      checkAnswer(stablePairs, stable)

      sql("UPDATE events SET value = 12 WHERE id = 48")
      val pruned = withUnavailableDataFile(events, cold) {
        sql("REFRESH MATERIALIZED VIEW pose_mv")
        table("pose_mv").snapshotManager().latestSnapshot()
      }
      assert(refresh().id() == pruned.id())
      assert(pruned.nextRowId() == updated.nextRowId().longValue() + 49L)
      checkAnswer(stablePairs, stable)
    }
  }

  test("refresh first and last matches on both sides of a full outer join") {
    withTable("events", "annotations", "pose_mv") {
      Seq("events", "annotations").foreach {
        side =>
          sql(s"CREATE TABLE $side (id INT, k INT, tag INT) TBLPROPERTIES ($dataEvolutionOptions)")
      }
      val definition =
        """SELECT e.id AS event_id, a.id AS annotation_id
          |FROM events e FULL OUTER JOIN annotations a ON e.k = a.k AND e.tag <=> a.tag
          |""".stripMargin
      createView(definition)
      insertEvents("(1, 7, NULL)")
      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events", "annotations"))
      val first = refresh()
      checkAnswer(sql("SELECT * FROM pose_mv"), Row(1, null))

      sql(
        "INSERT INTO annotations SELECT /*+ COALESCE(1) */ * FROM VALUES (11, 8, NULL), (12, NULL, NULL)")
      val seeded = refresh()
      assert(seeded.nextRowId() == first.nextRowId().longValue() + 2L)
      insertEvents("(2, 8, NULL), (3, 9, NULL), (4, NULL, NULL)")
      sql(
        "INSERT INTO annotations SELECT /*+ COALESCE(1) */ * FROM VALUES (13, 7, NULL), (14, 9, NULL), (15, NULL, NULL)")
      val matched = refresh()
      assert(matched.nextRowId() == seeded.nextRowId().longValue() + 5L)
      checkAnswer(
        sql("SELECT * FROM pose_mv"),
        Seq(Row(1, 13), Row(2, 11), Row(3, 14), Row(4, null), Row(null, 12), Row(null, 15)))
      val stable =
        targetSql("SELECT event_id, annotation_id, _ROW_ID FROM pose_mv WHERE event_id = 3").head()

      deleteWithDv(2)
      deleteWithDv(13, "annotations")
      val unmatched = refresh()
      assert(unmatched.nextRowId() == matched.nextRowId().longValue() + 2L)
      checkAnswer(
        sql("SELECT * FROM pose_mv"),
        Seq(Row(1, null), Row(null, 11), Row(3, 14), Row(4, null), Row(null, 12), Row(null, 15)))
      checkAnswer(
        targetSql("SELECT event_id, annotation_id, _ROW_ID FROM pose_mv WHERE event_id = 3"),
        stable)

      sql("UPDATE events SET id = 103 WHERE id = 3")
      sql("UPDATE annotations SET id = id + 100 WHERE id IN (14, 15)")
      val changed = refresh()
      assert(changed.id() == unmatched.id() + 1L)
      assert(changed.nextRowId() == unmatched.nextRowId().longValue() + 2L)
      checkAnswer(
        sql("SELECT * FROM pose_mv"),
        Seq(
          Row(1, null),
          Row(null, 11),
          Row(103, 114),
          Row(4, null),
          Row(null, 12),
          Row(null, 115)))
    }
  }

  test("apply a filter on null-extended rows during full outer refresh") {
    withTable("events", "annotations", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, k INT) TBLPROPERTIES ($dataEvolutionOptions)")
      sql(s"CREATE TABLE annotations (id INT, k INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition = """SELECT a.id FROM events e FULL OUTER JOIN annotations a ON e.k = a.k
                         |WHERE e.id IS NULL""".stripMargin
      createView(definition)
      sql("INSERT INTO annotations VALUES (11, 8), (12, 99)")
      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events", "annotations"))
      val initial = refresh()
      val stable = targetSql("SELECT _ROW_ID FROM pose_mv WHERE id = 12").head()

      insertEvents("(1, 8), (2, 7)")
      val matched = refresh()
      assert(matched.nextRowId() == initial.nextRowId())
      checkAnswer(sql("SELECT id FROM pose_mv"), Row(12))
      deleteWithDv(1)
      assert(refresh().nextRowId() == matched.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT id FROM pose_mv"), Seq(Row(11), Row(12)))
      checkAnswer(targetSql("SELECT _ROW_ID FROM pose_mv WHERE id = 12"), stable)
    }
  }

  test("reuse a distributed full outer key summary for first and last matches") {
    withTable("events", "annotations", "pose_mv") {
      Seq("events", "annotations").foreach {
        side =>
          sql(s"CREATE TABLE $side (id INT, k INT, tag INT) TBLPROPERTIES ($dataEvolutionOptions)")
      }
      val definition =
        """SELECT e.id AS event_id, a.id AS annotation_id
          |FROM events e FULL OUTER JOIN annotations a ON e.k = a.k AND e.tag <=> a.tag
          |""".stripMargin
      createView(definition)
      sql("INSERT INTO events SELECT CAST(id AS INT), CAST(id AS INT), NULL FROM range(260)")
      insertEvents("(999, 999, NULL)")
      sql(
        "INSERT INTO annotations SELECT CAST(id + 1000 AS INT), CAST(id AS INT), NULL FROM range(130)")

      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events", "annotations"))
      val initial = refresh()
      val unaffected = targetSql("SELECT _ROW_ID FROM pose_mv WHERE event_id = 999").head()
      sql("UPDATE annotations SET k = k + 130")
      val moved = refresh()
      assert(moved.id() == initial.id() + 1L)
      assert(moved.nextRowId() == initial.nextRowId().longValue() + 260L)
      checkAnswer(targetSql("SELECT _ROW_ID FROM pose_mv WHERE event_id = 999"), unaffected)

      insertEvents("(300, NULL, NULL)")
      sql("INSERT INTO annotations VALUES (1300, NULL, NULL)")
      val appended = refresh()
      assert(appended.id() == moved.id() + 1L)
      assert(appended.nextRowId() == moved.nextRowId().longValue() + 2L)
      checkAnswer(
        sql("SELECT * FROM pose_mv WHERE event_id = 300 OR annotation_id = 1300"),
        Seq(Row(300, null), Row(null, 1300)))
    }
  }

  test("refresh many composite join tuples without rewriting other rows at a hot key") {
    withTable("events", "annotations", "pose_mv") {
      Seq("events", "annotations").foreach {
        name =>
          sql(
            s"CREATE TABLE $name (id INT, k INT, frame INT, value INT) TBLPROPERTIES ($dataEvolutionOptions)")
      }
      val definition =
        """SELECT e.k, e.frame, e.value + a.value AS score
          |FROM events e JOIN annotations a ON e.k = a.k AND e.frame = a.frame
          |""".stripMargin
      createView(definition)
      sql("INSERT INTO events SELECT CAST(id AS INT), 7, CAST(id AS INT), 10 FROM range(150)")
      sql("INSERT INTO annotations SELECT CAST(id AS INT), 7, CAST(id AS INT), 1 FROM range(150)")
      insertEvents("(999, 7, 999, 99)")
      sql("INSERT INTO annotations VALUES (999, 7, 999, 1)")

      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events", "annotations"))

      val initial = refresh()
      val stable = targetSql("SELECT _ROW_ID FROM pose_mv WHERE frame = 999").head()
      sql("UPDATE events SET value = 20 WHERE id < 150")
      val updated = refresh()
      assert(updated.nextRowId() == initial.nextRowId().longValue() + 150L)
      assert(updated.indexManifest() != initial.indexManifest())
      checkAnswer(targetSql("SELECT _ROW_ID FROM pose_mv WHERE frame = 999"), stable)
    }
  }

  test("refresh a wide single-key join change without rewriting identical matches") {
    withTable("events", "annotations", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, k INT, value INT) TBLPROPERTIES ($dataEvolutionOptions)")
      sql(s"CREATE TABLE annotations (k INT, weight INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition =
        """SELECT e.k, e.value + a.weight AS score
          |FROM events e JOIN annotations a ON e.k = a.k
          |""".stripMargin
      createView(definition)
      sql("INSERT INTO events SELECT CAST(id AS INT), CAST(id AS INT), 10 FROM range(150)")
      sql("INSERT INTO annotations SELECT CAST(id AS INT), 1 FROM range(150)")

      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events", "annotations"))
      def stableRows = targetSql("SELECT k, _ROW_ID FROM pose_mv WHERE k <> 0")

      val initial = refresh()
      val stable = stableRows.collect().toSeq
      sql("UPDATE events SET value = IF(id = 0, 20, value) WHERE id < 150")
      val updated = refresh()
      assert(updated.nextRowId() == initial.nextRowId().longValue() + 1L)
      checkAnswer(stableRows, stable)
    }
  }

  test("refresh many affected single keys in a left anti join with a hidden key") {
    withTable("events", "annotations", "pose_mv") {
      sql(s"CREATE TABLE events (k INT, value INT) TBLPROPERTIES ($dataEvolutionOptions)")
      sql(s"CREATE TABLE annotations (k INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition = "SELECT e.value FROM events e LEFT ANTI JOIN annotations a ON e.k = a.k"
      createView(definition)
      sql("INSERT INTO events SELECT CAST(id AS INT), CAST(id AS INT) FROM range(150)")
      insertEvents("(999, 999), (NULL, 1000)")

      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events", "annotations"))

      val initial = refresh()
      val stable =
        targetSql("SELECT value, _ROW_ID FROM pose_mv WHERE value >= 999").collect().toSeq
      sql("INSERT INTO annotations SELECT CAST(id AS INT) FROM range(150)")
      sql("INSERT INTO annotations VALUES (NULL)")
      val blocked = refresh()
      assert(blocked.nextRowId() == initial.nextRowId())
      checkAnswer(targetSql("SELECT value, _ROW_ID FROM pose_mv"), stable)
    }
  }

  Seq("LEFT SEMI" -> true, "LEFT ANTI" -> false).foreach {
    case (kind, projectKey) =>
      test(s"skip the hot left input when a $kind match retains another right copy") {
        withTable("events", "annotations", "pose_mv") {
          sql(s"CREATE TABLE events (id INT, k INT, tag INT) TBLPROPERTIES ($dataEvolutionOptions)")
          sql(
            s"CREATE TABLE annotations (id INT, k INT, tag INT) TBLPROPERTIES ($dataEvolutionOptions)")
          val fields = if (projectKey) "e.k, e.tag, e.id" else "e.id"
          val definition = s"""SELECT $fields FROM events e $kind JOIN annotations a
                              |ON e.k <=> a.k AND e.tag = a.tag""".stripMargin
          val target = if (projectKey) "k INT, tag INT, id INT" else "id INT"
          createView(definition)
          insertEvents("(1, NULL, 1), (2, NULL, 1)")
          val source = table("events")
          val hidden = deltaFiles(source, source.snapshotManager().latestSnapshot()).head.fileName()
          insertEvents("(3, 99, 1), (4, NULL, NULL)")
          sql(
            "INSERT INTO annotations SELECT /*+ COALESCE(1) */ * FROM VALUES (11, NULL, 1), (12, 99, 1)")
          sql(
            "INSERT INTO annotations SELECT /*+ COALESCE(1) */ * FROM VALUES (13, NULL, 1), (14, NULL, NULL)")

          def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events", "annotations"))
          val initial = refresh()
          val stable = targetSql("SELECT id, _ROW_ID FROM pose_mv").collect().toSeq
          deleteWithDv(11, "annotations")
          val noChange = withUnavailableDataFile(source, hidden) {
            sql("REFRESH MATERIALIZED VIEW pose_mv")
            table("pose_mv").snapshotManager().latestSnapshot()
          }
          assert(noChange.id() == initial.id() + 1L)
          assert(noChange.nextRowId() == initial.nextRowId())
          assert(refresh().id() == noChange.id())
          checkAnswer(targetSql("SELECT id, _ROW_ID FROM pose_mv"), stable)

          deleteWithDv(13, "annotations")
          refresh()
          val expected = if (kind == "LEFT SEMI") Seq(Row(3)) else Seq(Row(1), Row(2), Row(4))
          checkAnswer(sql("SELECT id FROM pose_mv"), expected)
        }
      }
  }

  test("refresh a full outer join without projecting its key") {
    withTable("events", "annotations", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, k INT, score INT) TBLPROPERTIES ($dataEvolutionOptions)")
      sql(
        s"CREATE TABLE annotations (id INT, k INT, weight INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition =
        """SELECT coalesce(e.score, a.weight) AS value
          |FROM events e FULL OUTER JOIN annotations a ON e.k = a.k""".stripMargin
      createView(definition)
      insertEvents("(1, 7, 10), (2, 8, 10), (3, 80, 999), (4, NULL, 5)")
      sql("INSERT INTO annotations VALUES (12, 9, 20), (13, 80, 800), (14, NULL, 5)")

      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events", "annotations"))

      val initial = refresh()
      val stable = targetSql("SELECT _ROW_ID FROM pose_mv").collect().toSeq
      sql("INSERT INTO annotations VALUES (11, 7, 100)")
      val matched = refresh()
      assert(matched.nextRowId() == initial.nextRowId())
      checkAnswer(targetSql("SELECT _ROW_ID FROM pose_mv"), stable)

      deleteWithDv(1)
      val unmatched = refresh()
      assert(unmatched.nextRowId() == matched.nextRowId().longValue() + 1L)
      checkAnswer(
        sql("SELECT value FROM pose_mv"),
        Seq(Row(5), Row(5), Row(10), Row(20), Row(100), Row(999)))

      val beforeMove = targetSql("SELECT _ROW_ID FROM pose_mv").collect().toSeq
      sql("UPDATE annotations SET k = NULL WHERE id = 12")
      assert(refresh().nextRowId() == unmatched.nextRowId())
      checkAnswer(targetSql("SELECT _ROW_ID FROM pose_mv"), beforeMove)
    }
  }

  test("refresh an outer join on timestamps after deleting a match") {
    withTable("events", "annotations", "pose_mv") {
      createTimestampEvents(DataTypes.TIMESTAMP(9))
      sql(
        s"CREATE TABLE annotations (id INT, captured_at TIMESTAMP_NTZ, label INT) TBLPROPERTIES ($dataEvolutionOptions)")
      sql("""INSERT INTO annotations SELECT /*+ COALESCE(1) */ * FROM VALUES
            |(10, CAST('1970-01-01 00:00:00' AS TIMESTAMP_NTZ), 10),
            |(11, CAST('1970-01-01 00:00:01' AS TIMESTAMP_NTZ), 20)""".stripMargin)
      val definition = "SELECT e.id, a.label FROM events e LEFT JOIN annotations a " +
        "ON e.captured_at = a.captured_at"
      createView(definition)

      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events", "annotations"))

      val initial = refresh()
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(1, 10), Row(2, 10), Row(3, 20)))
      val stable = targetSql("SELECT _ROW_ID FROM pose_mv WHERE id = 3").head()
      deleteWithDv(10, "annotations")
      val refreshed = refresh()
      assert(refreshed.nextRowId() == initial.nextRowId().longValue() + 2L)
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(1, null), Row(2, null), Row(3, 20)))
      checkAnswer(targetSql("SELECT _ROW_ID FROM pose_mv WHERE id = 3"), stable)
    }
  }
}
