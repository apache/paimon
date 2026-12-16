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

class DataEvolutionMaterializedComplexJoinTest extends DataEvolutionMaterializedQueryTestBase {

  test("refresh an inner join after changes on both sides and a moved key") {
    withTable("events", "annotations", "pose_mv") {
      sql(
        s"CREATE TABLE events (id INT, k INT, tag INT, score INT) TBLPROPERTIES ($dataEvolutionOptions)")
      sql(
        s"CREATE TABLE annotations (id INT, k INT, tag INT, weight INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition =
        "SELECT e.id AS event, a.id AS annotation, e.score + a.weight AS value " +
          "FROM events e JOIN annotations a ON e.k = a.k AND e.tag <=> a.tag"
      createView(definition)
      insertEvents("(10, 7, 7, 1), (11, 7, 7, 2), (12, 7, 7, 3)")
      sql(
        "INSERT INTO annotations SELECT /*+ COALESCE(1) */ * FROM VALUES " +
          "(20, 7, 7, 100), (21, 7, 7, 200), (22, 7, 7, 300)")
      sql("INSERT INTO annotations VALUES (29, 7, 9, 900)")
      val annotations = table("annotations")
      val unrelated = deltaFiles(annotations, annotations.latestSnapshot().get()).head.fileName()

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
      val pruned = withUnavailableDataFile(annotations, unrelated) {
        sql("REFRESH MATERIALIZED VIEW pose_mv")
        targetSnapshot
      }
      val updated = refresh()
      assert(updated.id() == pruned.id())
      assert(updated.nextRowId() == initial.nextRowId().longValue() + 5L)
      checkAnswer(
        targetSql("SELECT _ROW_ID FROM pose_mv WHERE event <> 10 AND annotation <> 20"),
        stable)

      sql("UPDATE events SET tag = 9 WHERE id = 12")
      val moved = refresh()
      assert(moved.nextRowId() == updated.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT annotation FROM pose_mv WHERE event = 12"), Row(29))
      deleteWithDv(21, "annotations")
      val afterDelete = refresh()
      assert(afterDelete.nextRowId() == moved.nextRowId())
    }
  }

  test("prune files by the fixed-width part of a mixed join key") {
    withTable("events", "annotations", "pose_mv") {
      sql(
        s"CREATE TABLE events (id INT, k INT, tag STRING, score INT) TBLPROPERTIES ($dataEvolutionOptions)")
      sql(
        s"CREATE TABLE annotations (id INT, k INT, tag STRING) TBLPROPERTIES ($dataEvolutionOptions)")
      // Keep the changed and unchanged keys in separate source row-ID ranges.
      insertEvents("(1, 7, 'match', 10)")
      insertEvents("(2, 8, 'match', 20)")
      sql("INSERT INTO annotations VALUES (11, 7, 'match'), (12, 7, 'different')")
      sql("INSERT INTO annotations VALUES (13, 8, 'match')")
      val annotations = table("annotations")
      val unrelated = deltaFiles(annotations, annotations.latestSnapshot().get()).head.fileName()
      val definition =
        """SELECT e.id AS event, a.id AS annotation, e.score
          |FROM events e JOIN annotations a ON e.tag <=> a.tag AND e.k = a.k""".stripMargin
      createView(definition)
      val initial = targetSnapshot
      val stable = targetSql("SELECT _ROW_ID FROM pose_mv WHERE event = 2").head()

      sql("UPDATE events SET score = 11 WHERE id = 1")
      val refreshed = withUnavailableDataFile(annotations, unrelated) {
        sql("REFRESH MATERIALIZED VIEW pose_mv")
        targetSnapshot
      }
      assert(refreshed.id() == initial.id() + 1L)
      assert(refreshed.nextRowId() == initial.nextRowId().longValue() + 1L)
      assert(
        checkQueryRefresh("*", definition, Seq("events", "annotations")).id() == refreshed.id())
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(1, 11, 11), Row(2, 13, 20)))
      checkAnswer(targetSql("SELECT _ROW_ID FROM pose_mv WHERE event = 2"), stable)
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
      val definition = """SELECT a.id FROM events e FULL OUTER JOIN annotations a ON e.k <=> a.k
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

  Seq("LEFT SEMI" -> true, "LEFT ANTI" -> false).foreach {
    case (kind, projectKey) =>
      test(s"retain $kind results when a duplicate right match is deleted") {
        withTable("events", "annotations", "pose_mv") {
          sql(s"CREATE TABLE events (id INT, k INT, tag INT) TBLPROPERTIES ($dataEvolutionOptions)")
          sql(
            s"CREATE TABLE annotations (id INT, k INT, tag INT) TBLPROPERTIES ($dataEvolutionOptions)")
          val fields = if (projectKey) "e.k, e.tag, e.id" else "e.id"
          val definition = s"""SELECT $fields FROM events e $kind JOIN annotations a
                              |ON e.k <=> a.k AND e.tag = a.tag""".stripMargin
          createView(definition)
          insertEvents("(1, NULL, 1), (2, NULL, 1)")
          insertEvents("(3, 99, 1), (4, NULL, NULL)")
          sql(
            "INSERT INTO annotations SELECT /*+ COALESCE(1) */ * FROM VALUES (11, NULL, 1), (12, 99, 1)")
          sql(
            "INSERT INTO annotations SELECT /*+ COALESCE(1) */ * FROM VALUES (13, NULL, 1), (14, NULL, NULL)")

          def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events", "annotations"))
          val initial = refresh()
          val stable = targetSql("SELECT id, _ROW_ID FROM pose_mv").collect().toSeq
          deleteWithDv(11, "annotations")
          val noChange = refresh()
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
      sql(
        s"CREATE TABLE events (id INT, k INT, score INT, tag INT) TBLPROPERTIES ($dataEvolutionOptions)")
      sql(
        s"CREATE TABLE annotations (id INT, k INT, weight INT, tag INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition =
        """SELECT coalesce(e.score, a.weight) AS value
          |FROM events e FULL OUTER JOIN annotations a ON e.k = a.k AND e.tag = a.tag""".stripMargin
      createView(definition)
      insertEvents("(1, 7, 10, 1), (2, 8, 10, 1), (3, 80, 999, 1), (4, NULL, 5, 1)")
      sql("INSERT INTO annotations VALUES (12, 9, 20, 1), (13, 80, 800, 1), (14, NULL, 5, 1)")

      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events", "annotations"))

      val initial = refresh()
      val stable = targetSql("SELECT _ROW_ID FROM pose_mv").collect().toSeq
      sql("INSERT INTO annotations VALUES (11, 7, 100, 1)")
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

  Seq("LEFT OUTER" -> true, "RIGHT OUTER" -> false).foreach {
    case (kind, leftPreserved) =>
      test(s"refresh unmatched ordinary NULL keys on the preserved side of a $kind join") {
        withTable("events", "annotations", "pose_mv") {
          Seq("events", "annotations").foreach {
            name =>
              sql(
                s"CREATE TABLE $name (id INT, k INT, tag INT) TBLPROPERTIES ($dataEvolutionOptions)")
          }
          val definition =
            s"""SELECT e.id AS event_id, a.id AS annotation_id
               |FROM events e $kind JOIN annotations a ON e.k = a.k AND e.tag <=> a.tag
               |""".stripMargin
          insertEvents("(1, 7, NULL), (2, NULL, NULL)")
          sql("INSERT INTO annotations VALUES (11, 7, NULL), (12, NULL, NULL)")
          createView(definition)
          val initial = targetSnapshot
          checkSourcePositions(initial, Seq("events", "annotations"))
          val stable = targetSql(
            "SELECT _ROW_ID FROM pose_mv WHERE event_id = 1 AND annotation_id = 11").head()

          val preserved = if (leftPreserved) "events" else "annotations"
          sql(
            s"INSERT INTO $preserved SELECT /*+ COALESCE(1) */ * FROM VALUES (3, NULL, NULL), (4, NULL, NULL)")
          val appended = checkQueryRefresh("*", definition, Seq("events", "annotations"))
          assert(appended.nextRowId() == initial.nextRowId().longValue() + 2L)
          checkAnswer(
            sql("SELECT * FROM pose_mv WHERE event_id = 3 OR annotation_id = 3"),
            if (leftPreserved) Row(3, null) else Row(null, 3))
          deleteWithDv(3, preserved)
          val deleted = checkQueryRefresh("*", definition, Seq("events", "annotations"))
          assert(deleted.nextRowId() == appended.nextRowId())
          checkAnswer(
            targetSql("SELECT _ROW_ID FROM pose_mv WHERE event_id = 1 AND annotation_id = 11"),
            stable)
        }
      }
  }

  test("refresh a join of a union and a third source at their pinned snapshots") {
    withTable("events", "archived_events", "annotations", "pose_mv") {
      val sources = Seq("events", "archived_events", "annotations")
      sources.foreach {
        name =>
          sql(
            s"CREATE TABLE $name (id INT, k INT, active BOOLEAN) TBLPROPERTIES ($dataEvolutionOptions)")
      }
      insertEvents("(1, 7, true), (2, 8, true)")
      sql(
        "INSERT INTO archived_events SELECT /*+ COALESCE(1) */ * FROM VALUES (3, 7, true), (4, 9, false), (5, 10, true)")
      sql("INSERT INTO annotations VALUES (11, 7, true), (12, 8, true), (13, 10, true)")
      val definition =
        """SELECT e.id AS event_id, a.id AS annotation_id
          |FROM (
          |  SELECT id, k FROM events WHERE active
          |  UNION ALL SELECT id, k FROM archived_events WHERE active
          |) e INNER JOIN annotations a ON e.k <=> a.k""".stripMargin
      createView(definition)
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(1, 11), Row(2, 12), Row(3, 11), Row(5, 13)))
      val initial = targetSnapshot
      checkSourcePositions(initial, sources)
      val stable = targetSql("SELECT _ROW_ID FROM pose_mv WHERE event_id = 5").head()

      sql("UPDATE events SET k = 9 WHERE id = 1")
      deleteWithDv(3, "archived_events")
      sql("INSERT INTO annotations VALUES (14, 9, true)")
      val refreshed = checkQueryRefresh("*", definition, sources)
      assert(refreshed.id() == initial.id() + 1L)
      assert(refreshed.nextRowId() == initial.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(1, 14), Row(2, 12), Row(5, 13)))
      checkAnswer(targetSql("SELECT _ROW_ID FROM pose_mv WHERE event_id = 5"), stable)
    }
  }

  test("use the original query for a computed join key guarded by a filter") {
    withSparkSQLConf("spark.sql.ansi.enabled" -> "true") {
      withTable("events", "annotations", "pose_mv") {
        sql(
          s"CREATE TABLE events (id INT, label STRING, enabled BOOLEAN) TBLPROPERTIES ($dataEvolutionOptions)")
        sql(s"CREATE TABLE annotations (id INT, k INT) TBLPROPERTIES ($dataEvolutionOptions)")
        insertEvents("(1, '7', true), (2, '8', true)")
        sql("INSERT INTO annotations VALUES (11, 7), (12, 8)")
        val definition =
          """SELECT e.id AS event_id, a.id AS annotation_id FROM
            |  (SELECT id, CAST(label AS INT) AS k, enabled FROM events) e
            |  LEFT OUTER JOIN annotations a ON e.k <=> a.k
            |WHERE e.enabled""".stripMargin
        createView(definition)
        val initial = targetSnapshot
        insertEvents("(3, 'invalid', false)")
        val updated = checkQueryRefresh("*", definition, Seq("events", "annotations"))
        assert(updated.id() == initial.id() + 1L)
      }
    }
  }

  test("refresh a join with an empty peer without evaluating an unused computed key") {
    withSparkSQLConf("spark.sql.ansi.enabled" -> "true") {
      withTable("events", "annotations", "pose_mv", "fresh_mv") {
        sql(s"CREATE TABLE events (id INT, label STRING) TBLPROPERTIES ($dataEvolutionOptions)")
        sql(s"CREATE TABLE annotations (k INT) TBLPROPERTIES ($dataEvolutionOptions)")
        val definition =
          """SELECT e.id FROM (SELECT id, CAST(label AS INT) AS k FROM events) e
            |LEFT ANTI JOIN annotations a ON e.k <=> a.k""".stripMargin
        insertEvents("(1, '7')")
        createView(definition)
        val initial = targetSnapshot

        insertEvents("(2, 'invalid')")
        sql(s"CREATE MATERIALIZED VIEW fresh_mv AS $definition")
        val expected = sql("SELECT id FROM fresh_mv").collect().toSeq
        assert(expected.toSet == Set(Row(1), Row(2)))
        sql("REFRESH MATERIALIZED VIEW pose_mv")
        checkAnswer(sql("SELECT id FROM pose_mv"), expected)
        checkSourcePositions(targetSnapshot, Seq("events", "annotations"))
        assert(targetSnapshot.id() == initial.id() + 1L)

        val refreshed = targetSnapshot
        sql("INSERT INTO annotations VALUES (7)")
        val failure = intercept[Exception] {
          sql("REFRESH MATERIALIZED VIEW pose_mv")
        }
        assert(failure.getMessage.contains("CAST_INVALID_INPUT"))
        assert(targetSnapshot.id() == refreshed.id())
        checkAnswer(sql("SELECT id FROM pose_mv"), expected)
      }
    }
  }
}
