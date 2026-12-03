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

class AppendMaterializedViewTest extends DataEvolutionMaterializedQueryTestBase {

  private val appendOptions = "'write-only' = 'true'"

  for (bucketed <- Seq(false, true)) {
    test(s"read only appended files for a projection with bucketed=$bucketed") {
      withTable("events", "pose_mv") {
        val options =
          if (bucketed) s"$appendOptions, 'bucket' = '2', 'bucket-key' = 'id'"
          else appendOptions
        sql(s"CREATE TABLE events (id INT, v INT) TBLPROPERTIES ($options)")
        val where = if (bucketed) "" else " WHERE id > 0"
        val definition = s"SELECT v + 1 AS n FROM events$where"
        createView(definition)
        checkAnswer(sql("SELECT * FROM pose_mv"), Seq.empty[Row])
        checkSourcePositions(targetSnapshot, Seq("events"))

        insertEvents("(1, 10)")
        val first = checkQueryRefresh("*", definition, Seq("events"))
        val source = table("events")
        assert(!source.coreOptions().rowTrackingEnabled())
        assert(!source.coreOptions().dataEvolutionEnabled())
        val oldFile = deltaFiles(source, source.latestSnapshot().get()).head.fileName()
        insertEvents("(2, 20), (2, 20), (-1, 30)")
        val added = checkQueryRefreshWithoutFile("events", oldFile, definition)
        checkAnswer(
          sql("SELECT * FROM pose_mv"),
          Seq(Row(11), Row(21), Row(21)) ++ (if (bucketed) Seq(Row(31)) else Nil))
        assert(added.nextRowId() == first.nextRowId().longValue() + (if (bucketed) 3 else 2))
      }
    }
  }

  test("refresh through compaction and rebuild if an appended file has expired") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT) TBLPROPERTIES ($appendOptions)")
      insertEvents("(1)")
      val definition = "SELECT id FROM events"
      createView(definition)
      val firstRow = targetSql("SELECT id, _ROW_ID FROM pose_mv").head()

      insertEvents("(2)")
      compactEvents()
      checkQueryRefresh("*", definition, Seq("events"))
      checkAnswer(targetSql("SELECT id, _ROW_ID FROM pose_mv WHERE id = 1"), firstRow)

      insertEvents("(3)")
      val appended = checkQueryRefresh("*", definition, Seq("events"))
      compactEvents()
      val progress = checkQueryRefresh("*", definition, Seq("events"))
      assert(progress.id() == appended.id() + 1L)
      assert(progress.nextRowId() == appended.nextRowId())

      insertEvents("(4)")
      val source = table("events")
      val expiredFile = deltaFiles(source, source.latestSnapshot().get()).head.fileName()
      compactEvents()
      val rebuilt = checkQueryRefreshWithoutFile("events", expiredFile, definition)
      assert(rebuilt.id() == progress.id() + 1L)
      checkAnswer(sql("SELECT id FROM pose_mv"), Seq(Row(1), Row(2), Row(3), Row(4)))
    }
  }

  test("merge grouped counts, sums and extrema from new rows and the previous result") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (g INT, v INT) TBLPROPERTIES ($appendOptions)")
      insertEvents("(7, 10), (7, 10)")
      val source = table("events")
      val oldGroupFile = deltaFiles(source, source.latestSnapshot().get()).head.fileName()
      insertEvents("(99, 15), (NULL, 2)")
      val definition =
        "SELECT g, COUNT(v) AS n, SUM(v) AS total, MIN(v) AS lo, MAX(v) AS hi FROM events GROUP BY g"
      createView(definition)
      val unchanged = targetSql("SELECT g, _ROW_ID FROM pose_mv WHERE g = 99").head()
      insertEvents("(7, 5), (7, 20), (8, NULL), (NULL, 9)")
      checkQueryRefreshWithoutFile("events", oldGroupFile, definition)
      checkAnswer(
        sql("SELECT * FROM pose_mv"),
        Seq(
          Row(7, 4L, 45L, 5, 20),
          Row(8, 0L, null, null, null),
          Row(null, 2L, 11L, 2, 9),
          Row(99, 1L, 15L, 15, 15)))
      checkAnswer(targetSql("SELECT g, _ROW_ID FROM pose_mv WHERE g = 99"), unchanged)
    }
  }

  test("replay affected groups for average, distinct count and HAVING") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (v INT, g INT) PARTITIONED BY (g) TBLPROPERTIES ($appendOptions)")
      insertEvents("(8, 99), (10, 99)")
      val source = table("events")
      val unaffectedFile = deltaFiles(source, source.latestSnapshot().get()).head.fileName()
      insertEvents("(10, 7), (10, 7), (50, 8)")
      val definition = """SELECT g, AVG(v) AS mean, COUNT(DISTINCT v) AS n
                         |FROM events GROUP BY g HAVING COUNT(*) > 1""".stripMargin
      createView(definition)
      insertEvents("(40, 7), (50, 8)")
      checkQueryRefreshWithoutFile("events", unaffectedFile, definition)
      checkAnswer(
        sql("SELECT * FROM pose_mv"),
        Seq(Row(7, 20.0, 2L), Row(8, 50.0, 1L), Row(99, 9.0, 2L)))
    }
  }

  test("add each new inner join pair once when both ordinary sources append") {
    withTable("events", "annotations", "pose_mv") {
      val schema = s"(k INT, tag INT, v INT) TBLPROPERTIES ($appendOptions)"
      sql(s"CREATE TABLE events $schema")
      sql(s"CREATE TABLE annotations $schema")
      insertEvents("(99, NULL, 100)")
      val left = table("events")
      val unrelated = deltaFiles(left, left.latestSnapshot().get()).head.fileName()
      insertEvents("(7, NULL, 10)")
      sql("INSERT INTO annotations VALUES (7, NULL, 20), (99, NULL, 200)")
      val definition = """SELECT e.k, e.v AS ev, a.v AS av FROM events e
                         |INNER JOIN annotations a ON e.k = a.k AND e.tag <=> a.tag""".stripMargin
      createView(definition)
      val first = targetSnapshot
      insertEvents("(7, NULL, 10), (NULL, NULL, 11)")
      sql("INSERT INTO annotations VALUES (7, NULL, 20), (NULL, NULL, 21)")
      val added = withUnavailableDataFile(left, unrelated) {
        sql("REFRESH MATERIALIZED VIEW pose_mv")
        targetSnapshot
      }
      assert(checkQueryRefresh("*", definition, Seq("events", "annotations")).id() == added.id())
      assert(added.nextRowId() == first.nextRowId().longValue() + 3L)
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq.fill(4)(Row(7, 10, 20)) :+ Row(99, 100, 200))
    }
  }

  test("apply retractions from a Data Evolution peer of an ordinary append source") {
    withTable("events", "annotations", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, k INT) TBLPROPERTIES ($appendOptions)")
      sql(s"CREATE TABLE annotations (id INT, k INT, v INT) TBLPROPERTIES ($dataEvolutionOptions)")
      insertEvents("(1, 7)")
      sql("INSERT INTO annotations VALUES (11, 7, 100), (12, 7, 120)")
      val definition = """SELECT e.id AS eid, a.id AS aid, a.v FROM events e
                         |INNER JOIN annotations a ON e.k = a.k""".stripMargin
      createView(definition)
      insertEvents("(2, 7)")
      deleteWithDv(11, "annotations")
      sql("UPDATE annotations SET v = 121 WHERE id = 12")
      checkQueryRefresh("*", definition, Seq("events", "annotations"))
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(1, 12, 121), Row(2, 12, 121)))
    }
  }

  test("refresh every appended, overwritten or dropped partition with a projection filter") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, p INT) PARTITIONED BY (p) TBLPROPERTIES ($appendOptions)")
      insertEvents("(90, 9)")
      val source = table("events")
      val unrelated = deltaFiles(source, source.latestSnapshot().get()).head.fileName()
      insertEvents("(10, 1), (20, 2), (30, 3)")
      val definition = "SELECT p, id + 1 AS n FROM events WHERE p >= 1 AND id > 0"
      createView(definition)
      val unchanged = targetSql("SELECT p, _ROW_ID FROM pose_mv WHERE p = 9").head()
      sql("INSERT OVERWRITE TABLE events PARTITION (p = 1) SELECT * FROM VALUES (11), (11), (-1)")
      insertEvents("(21, 2), (40, 4)")
      sql("ALTER TABLE events DROP PARTITION (p = 3)")
      checkQueryRefreshWithoutFile("events", unrelated, definition)
      checkAnswer(
        sql("SELECT * FROM pose_mv"),
        Seq(Row(1, 12), Row(1, 12), Row(2, 21), Row(2, 22), Row(4, 41), Row(9, 91)))
      checkAnswer(targetSql("SELECT p, _ROW_ID FROM pose_mv WHERE p = 9"), unchanged)
    }
  }

  test("replay affected groups across source partitions after overwrite") {
    withTable("events", "pose_mv") {
      sql(
        s"CREATE TABLE events (v INT, k INT, p INT) PARTITIONED BY (p) TBLPROPERTIES ($appendOptions)")
      insertEvents("(7, 9, 3)")
      val source = table("events")
      val unrelated = deltaFiles(source, source.latestSnapshot().get()).head.fileName()
      insertEvents("(10, 1, 1), (20, 2, 1), (90, 1, 2)")
      val definition = "SELECT k, AVG(v) AS mean, COUNT(DISTINCT v) AS n FROM events GROUP BY k"
      createView(definition)
      sql(
        "INSERT OVERWRITE TABLE events PARTITION (p = 1) SELECT * FROM VALUES (30, 1), (30, 1), (5, 3)")
      checkQueryRefreshWithoutFile("events", unrelated, definition)
      checkAnswer(
        sql("SELECT * FROM pose_mv"),
        Seq(Row(1, 50.0, 2L), Row(3, 5.0, 1L), Row(9, 7.0, 1L)))
    }
  }

  test("retract and add matching pairs across partitions when both join sources overwrite") {
    withTable("events", "annotations", "pose_mv") {
      val schema = s"(k INT, v INT, p INT) PARTITIONED BY (p) TBLPROPERTIES ($appendOptions)"
      sql(s"CREATE TABLE events $schema")
      sql(s"CREATE TABLE annotations $schema")
      insertEvents("(99, 14, 99)")
      val left = table("events")
      val unrelated = deltaFiles(left, left.latestSnapshot().get()).head.fileName()
      insertEvents("(7, 10, 1), (8, 11, 1), (7, 12, 2), (6, 13, 2)")
      sql(
        "INSERT INTO annotations VALUES (7, 20, 1), (6, 21, 1), (7, 22, 3), (8, 23, 3), (99, 24, 88)")
      val definition = """SELECT e.k, e.v AS ev, a.v AS av FROM events e
                         |INNER JOIN annotations a ON e.k = a.k""".stripMargin
      createView(definition)
      sql(
        "INSERT OVERWRITE TABLE events PARTITION (p = 1) SELECT * FROM VALUES (7, 30), (7, 30), (9, 31)")
      sql(
        "INSERT OVERWRITE TABLE annotations PARTITION (p = 3) SELECT * FROM VALUES (7, 40), (9, 41)")
      val refreshed = withUnavailableDataFile(left, unrelated) {
        sql("REFRESH MATERIALIZED VIEW pose_mv")
        targetSnapshot
      }
      assert(
        checkQueryRefresh("*", definition, Seq("events", "annotations")).id() == refreshed.id())
      checkAnswer(
        sql("SELECT * FROM pose_mv"),
        Seq(Row(7, 12, 20), Row(7, 12, 40), Row(6, 13, 21), Row(9, 31, 41), Row(99, 14, 24)) ++
          Seq.fill(2)(Row(7, 30, 20)) ++ Seq.fill(2)(Row(7, 30, 40))
      )
    }
  }

  test("refresh partitions affected by overwrite and deletion-vector changes") {
    withTable("events", "pose_mv") {
      sql(s"""CREATE TABLE events (id INT, p INT) PARTITIONED BY (p)
             |TBLPROPERTIES ($appendOptions, 'deletion-vectors.enabled' = 'true')""".stripMargin)
      insertEvents("(2, 2)")
      val source = table("events")
      val unrelated = deltaFiles(source, source.latestSnapshot().get()).head.fileName()
      insertEvents("(1, 1)")
      val definition = "SELECT id, p FROM events"
      createView(definition)
      sql("INSERT OVERWRITE TABLE events PARTITION (p = 1) SELECT * FROM VALUES (3), (4)")
      checkQueryRefreshWithoutFile("events", unrelated, definition)
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(2, 2), Row(3, 1), Row(4, 1)))
      deleteWithDv(3)
      checkQueryRefreshWithoutFile("events", unrelated, definition)
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(2, 2), Row(4, 1)))
    }
  }

  test("retry a failed refresh without advancing the source position") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT) TBLPROPERTIES ($appendOptions)")
      insertEvents("(1)")
      val definition = "SELECT id FROM events"
      createView(definition)
      val previous = targetSnapshot
      insertEvents("(2)")
      val source = table("events")
      val missing = deltaFiles(source, source.latestSnapshot().get()).head.fileName()
      withUnavailableDataFile(source, missing) {
        intercept[Exception](sql("REFRESH MATERIALIZED VIEW pose_mv"))
        assert(targetSnapshot.id() == previous.id())
        assert(targetSnapshot.refreshState() == previous.refreshState())
        checkAnswer(sql("SELECT * FROM pose_mv"), Row(1))
      }
      val retried = checkQueryRefresh("*", definition, Seq("events"))
      assert(retried.id() == previous.id() + 1L)
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(1), Row(2)))
    }
  }

  test("reject a LIMIT over an ordinary append source during creation") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT) TBLPROPERTIES ($appendOptions)")
      val error =
        intercept[IllegalArgumentException](createView("SELECT id FROM events LIMIT 1"))
      assert(error.getMessage.contains("ordinary Append table"))
      assert(!spark.catalog.tableExists("pose_mv"))
    }
  }

  private def compactEvents(): Unit = {
    sql("CALL sys.compact(table => 'events', options => 'compaction.min.file-num=2')")
    assert(table("events").latestSnapshot().get().commitKind() == Snapshot.CommitKind.COMPACT)
  }
}
