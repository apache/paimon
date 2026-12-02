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

class DataEvolutionMaterializedHotJoinTest extends DataEvolutionMaterializedQueryTestBase {

  for (kind <- Seq("INNER", "FULL OUTER")) {
    test(s"$kind refresh skips unchanged source rows at the same hot key") {
      withTable("events", "annotations", "pose_mv") {
        val schema = s"(id INT, k INT, tag INT, value INT) TBLPROPERTIES ($dataEvolutionOptions)"
        sql(s"CREATE TABLE events $schema")
        sql(s"CREATE TABLE annotations $schema")
        insertEvents("(1, 7, NULL, 10), (2, 7, NULL, 20)")
        val source = table("events")
        val stableFile =
          deltaFiles(source, source.snapshotManager().latestSnapshot()).head.fileName()
        insertEvents("(3, 7, NULL, 30)")
        sql("INSERT INTO annotations VALUES (11, 7, NULL, 1), (12, 7, NULL, 2)")
        val definition = s"""SELECT e.id AS eid, a.id AS aid, e.value AS v
                            |FROM events e $kind JOIN annotations a
                            |ON e.k = a.k AND e.tag <=> a.tag""".stripMargin
        createView(definition)
        val initial = targetSnapshot
        val stable =
          targetSql("SELECT eid, aid, _ROW_ID FROM pose_mv WHERE eid <> 3").collect().toSeq

        sql("UPDATE events SET value = 31 WHERE id = 3")
        val updated = withUnavailableDataFile(source, stableFile) {
          sql("REFRESH MATERIALIZED VIEW pose_mv")
          targetSnapshot
        }
        assert(
          checkQueryRefresh("*", definition, Seq("events", "annotations")).id() == updated.id())
        assert(updated.nextRowId() == initial.nextRowId().longValue() + 2L)
        checkAnswer(targetSql("SELECT eid, aid, _ROW_ID FROM pose_mv WHERE eid <> 3"), stable)
      }
    }
  }

  for (kind <- Seq("LEFT", "RIGHT")) {
    test(s"skip ordinary NULL changes on the non-preserved side of a $kind join") {
      withTable("events", "annotations", "pose_mv") {
        val schema = s"(id INT, k INT) TBLPROPERTIES ($dataEvolutionOptions)"
        sql(s"CREATE TABLE events $schema")
        sql(s"CREATE TABLE annotations $schema")
        insertEvents("(1, NULL)")
        sql("INSERT INTO annotations VALUES (11, 7)")
        val (left, right) =
          if (kind == "LEFT") ("events", "annotations") else ("annotations", "events")
        val definition =
          s"SELECT l.id AS lid, r.id AS rid FROM $left l $kind JOIN $right r ON l.k = r.k"
        createView(definition)
        val initial = targetSnapshot
        val source = table("events")
        val preserved =
          deltaFiles(source, source.snapshotManager().latestSnapshot()).head.fileName()

        sql("INSERT INTO annotations VALUES (12, NULL)")
        val updated = withUnavailableDataFile(source, preserved) {
          sql("REFRESH MATERIALIZED VIEW pose_mv")
          targetSnapshot
        }
        assert(
          checkQueryRefresh("*", definition, Seq("events", "annotations")).id() == updated.id())
        assert(updated.id() == initial.id() + 1L)
        assert(updated.nextRowId() == initial.nextRowId())
      }
    }
  }

  test("refresh full outer first and last matches with both sources changed") {
    withTable("events", "annotations", "pose_mv") {
      val schema = s"(id INT, k INT, tag INT) TBLPROPERTIES ($dataEvolutionOptions)"
      sql(s"CREATE TABLE events $schema")
      sql(s"CREATE TABLE annotations $schema")
      insertEvents("(1, 7, NULL), (2, 8, 8), (3, NULL, 8)")
      sql("INSERT INTO annotations VALUES (11, 8, 8), (12, 9, 9), (13, NULL, 8)")
      val definition = """SELECT e.id AS eid, a.id AS aid
                         |FROM events e FULL OUTER JOIN annotations a
                         |ON e.k = a.k AND e.tag <=> a.tag""".stripMargin
      createView(definition)
      val initial = targetSnapshot
      val stable = targetSql("SELECT eid, aid, _ROW_ID FROM pose_mv WHERE eid = 3 OR aid = 13")
        .collect()
        .toSeq

      deleteWithDv(2)
      sql("INSERT INTO annotations VALUES (14, 7, NULL)")
      val updated = checkQueryRefresh("*", definition, Seq("events", "annotations"))
      assert(updated.nextRowId() == initial.nextRowId().longValue() + 2L)
      checkAnswer(
        sql("SELECT * FROM pose_mv"),
        Seq(Row(1, 14), Row(null, 11), Row(null, 12), Row(3, null), Row(null, 13)))
      checkAnswer(
        targetSql("SELECT eid, aid, _ROW_ID FROM pose_mv WHERE eid = 3 OR aid = 13"),
        stable)
    }
  }

  for (kind <- Seq("SEMI", "ANTI")) {
    test(s"LEFT $kind skip a right-side duplicate deletion until membership changes") {
      withTable("events", "annotations", "pose_mv") {
        val schema = s"(id INT, k INT, tag INT) TBLPROPERTIES ($dataEvolutionOptions)"
        sql(s"CREATE TABLE events $schema")
        sql(s"CREATE TABLE annotations $schema")
        insertEvents("(1, 7, NULL), (2, NULL, NULL)")
        val source = table("events")
        val leftFile = deltaFiles(source, source.snapshotManager().latestSnapshot()).head.fileName()
        sql("INSERT INTO annotations VALUES (11, 7, NULL), (12, 7, NULL), (13, NULL, NULL)")
        val definition = s"""SELECT e.id FROM events e LEFT $kind JOIN annotations a
                            |ON e.k = a.k AND e.tag <=> a.tag""".stripMargin
        createView(definition)
        val initial = targetSnapshot

        deleteWithDv(11, "annotations")
        deleteWithDv(13, "annotations")
        val duplicate = withUnavailableDataFile(source, leftFile) {
          sql("REFRESH MATERIALIZED VIEW pose_mv")
          targetSnapshot
        }
        assert(duplicate.id() == initial.id() + 1L)
        assert(duplicate.nextRowId() == initial.nextRowId())
        checkSourcePositions(duplicate, Seq("events", "annotations"))

        deleteWithDv(12, "annotations")
        checkQueryRefresh("*", definition, Seq("events", "annotations"))
        val expected = if (kind == "SEMI") Seq.empty else Seq(Row(1), Row(2))
        checkAnswer(sql("SELECT * FROM pose_mv"), expected)
      }
    }
  }

  test("update a scalar inner join count from changed key frequencies") {
    withTable("events", "annotations", "pose_mv") {
      val schema = s"(id INT, k INT, tag INT, v INT) TBLPROPERTIES ($dataEvolutionOptions)"
      sql(s"CREATE TABLE events $schema")
      sql(s"CREATE TABLE annotations $schema")
      insertEvents("(1, 7, NULL, 10), (2, 7, NULL, 20), (3, NULL, NULL, 30)")
      sql(
        "INSERT INTO annotations VALUES (11, 7, NULL, 10), (12, 8, NULL, 20), (13, NULL, NULL, 30)")
      val source = table("annotations")
      val peerFile = deltaFiles(source, source.snapshotManager().latestSnapshot()).head.fileName()
      val definition = """SELECT count(*) AS n FROM events e JOIN annotations a
                         |ON e.k = a.k AND e.tag <=> a.tag""".stripMargin
      createView(definition)
      val initial = targetSnapshot
      checkAnswer(sql("SELECT n FROM pose_mv"), Row(2L))

      deleteWithDv(1)
      insertEvents("(4, 7, NULL, 11)")
      val unchanged = withUnavailableDataFile(source, peerFile) {
        sql("REFRESH MATERIALIZED VIEW pose_mv")
        targetSnapshot
      }
      assert(unchanged.id() == initial.id() + 1L)
      assert(unchanged.nextRowId() == initial.nextRowId())
      checkSourcePositions(unchanged, Seq("events", "annotations"))

      sql("UPDATE events SET k = 8 WHERE id = 2")
      sql("INSERT INTO annotations VALUES (14, 7, NULL, 15), (15, 8, NULL, 16)")
      val changed = checkQueryRefresh("*", definition, Seq("events", "annotations"))
      assert(changed.nextRowId() == unchanged.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT n FROM pose_mv"), Row(4L))

      deleteWithDv(12, "annotations")
      checkQueryRefresh("*", definition, Seq("events", "annotations"))
      checkAnswer(sql("SELECT n FROM pose_mv"), Row(3L))
    }
  }

  test("count an inner join with a repeated column in its key tuple") {
    withTable("events", "annotations", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, k1 INT, k2 INT) TBLPROPERTIES ($dataEvolutionOptions)")
      sql(s"CREATE TABLE annotations (id INT, k INT) TBLPROPERTIES ($dataEvolutionOptions)")
      insertEvents("(1, 7, 7), (2, 7, 8), (3, 8, 8), (4, NULL, NULL)")
      sql("INSERT INTO annotations VALUES (11, 7), (12, 7), (13, NULL)")
      val definition = """SELECT count(*) AS n FROM events e JOIN annotations a
                         |ON e.k1 = a.k AND e.k2 = a.k""".stripMargin
      createView(definition)
      val initial = targetSnapshot
      checkAnswer(sql("SELECT n FROM pose_mv"), Row(2L))

      sql("UPDATE events SET k2 = 7 WHERE id = 2")
      sql("INSERT INTO annotations VALUES (14, 8), (15, 7)")
      val updated = checkQueryRefresh("*", definition, Seq("events", "annotations"))
      assert(updated.id() == initial.id() + 1L)
      assert(updated.nextRowId() == initial.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT n FROM pose_mv"), Row(7L))

      deleteWithDv(11, "annotations")
      checkQueryRefresh("*", definition, Seq("events", "annotations"))
      checkAnswer(sql("SELECT n FROM pose_mv"), Row(5L))
    }
  }

  test("clear a NOT IN result without scanning the previous left or target rows") {
    withTable("events", "annotations", "pose_mv") {
      val schema = s"(id INT, k INT) TBLPROPERTIES ($dataEvolutionOptions)"
      sql(s"CREATE TABLE events $schema")
      sql(s"CREATE TABLE annotations $schema")
      insertEvents("(1, 7), (2, 8), (3, NULL)")
      sql("INSERT INTO annotations VALUES (11, 7)")
      val definition = "SELECT id FROM events WHERE k NOT IN (SELECT k FROM annotations)"
      createView(definition)
      checkAnswer(sql("SELECT id FROM pose_mv"), Row(2))
      val source = table("events")
      val sourceFile = deltaFiles(source, source.snapshotManager().latestSnapshot()).head.fileName()
      val target = table("pose_mv")
      val initial = targetSnapshot
      val targetFile = deltaFiles(target, initial).head.fileName()

      sql("INSERT INTO annotations VALUES (12, NULL)")
      withUnavailableDataFile(source, sourceFile) {
        withUnavailableDataFile(target, targetFile) {
          sql("REFRESH MATERIALIZED VIEW pose_mv")
        }
      }
      val blocked = targetSnapshot
      assert(blocked.id() == initial.id() + 1L)
      assert(blocked.commitKind() == Snapshot.CommitKind.OVERWRITE)
      checkSourcePositions(blocked, Seq("events", "annotations"))
      checkAnswer(sql("SELECT id FROM pose_mv"), Seq.empty[Row])

      deleteWithDv(12, "annotations")
      checkQueryRefresh("*", definition, Seq("events", "annotations"))
      checkAnswer(sql("SELECT id FROM pose_mv"), Row(2))
    }
  }
}
