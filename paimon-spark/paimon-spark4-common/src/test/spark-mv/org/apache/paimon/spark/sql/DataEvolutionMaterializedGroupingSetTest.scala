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

class DataEvolutionMaterializedGroupingSetTest extends DataEvolutionMaterializedQueryTestBase {

  test("update a hidden rollup total from projected counts and averages") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, g INT, v INT) TBLPROPERTIES ($dataEvolutionOptions)")
      insertEvents("(1, 99, -10), (2, 99, NULL)")
      val source = table("events")
      val cold = deltaFiles(source, source.snapshotManager().latestSnapshot()).head.fileName()
      insertEvents("(3, 7, 1), (4, 7, 9), (5, NULL, 10)")
      val definition =
        """SELECT g, count(*) n, count(v) seen, avg(v) mean
          |FROM events GROUP BY ROLLUP(g)""".stripMargin
      createView(definition)
      val initial = targetSnapshot
      val stable = targetSql("SELECT _ROW_ID FROM pose_mv WHERE g = 99").head()

      sql("UPDATE events SET v = 5 WHERE id = 3")
      val updated = checkQueryRefreshWithoutFile("events", cold, definition)
      assert(updated.nextRowId() == initial.nextRowId().longValue() + 2L)
      checkAnswer(
        sql("SELECT n, seen, mean FROM pose_mv WHERE g IS NULL"),
        Seq(Row(1L, 1L, 10.0), Row(5L, 4L, 3.5)))

      deleteWithDv(4)
      val deleted = checkQueryRefreshWithoutFile("events", cold, definition)
      assert(deleted.nextRowId() == updated.nextRowId().longValue() + 2L)
      checkAnswer(
        sql("SELECT n, seen, mean FROM pose_mv WHERE g IS NULL"),
        Seq(Row(1L, 1L, 10.0), Row(4L, 3L, 5.0 / 3.0)))
      checkAnswer(targetSql("SELECT _ROW_ID FROM pose_mv WHERE g = 99"), stable)
    }
  }

  test("scope cube subtotals across different grouping sets with hidden keys") {
    withTable("events", "pose_mv") {
      sql(s"""CREATE TABLE events (id INT, g INT, zone INT, v INT)
             |TBLPROPERTIES ($dataEvolutionOptions)""".stripMargin)
      insertEvents("(1, 99, 99, 5), (2, 99, 99, NULL)")
      val source = table("events")
      val cold = deltaFiles(source, source.snapshotManager().latestSnapshot()).head.fileName()
      insertEvents("(3, 7, 1, 10), (4, 7, 1, NULL), (5, NULL, 1, 7)")
      val definition = "SELECT count(*) n, sum(v) total FROM events GROUP BY CUBE(g, zone)"
      createView(definition)
      val initial = targetSnapshot
      val stable =
        targetSql("SELECT _ROW_ID FROM pose_mv WHERE n = 2 AND total = 5").collect().toSeq
      assert(stable.size == 3)

      sql("UPDATE events SET v = 30 WHERE id = 3")
      val updated = checkQueryRefreshWithoutFile("events", cold, definition)
      assert(updated.nextRowId() == initial.nextRowId().longValue() + 4L)
      checkAnswer(sql("SELECT n, total FROM pose_mv WHERE n = 5"), Row(5L, 42L))
      checkAnswer(targetSql("SELECT _ROW_ID FROM pose_mv WHERE n = 2 AND total = 5"), stable)
    }
  }

  test("skip an unprojected grouping total when a group move preserves its inputs") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, g INT, v INT) TBLPROPERTIES ($dataEvolutionOptions)")
      insertEvents("(1, 99, 200)")
      val source = table("events")
      val cold = deltaFiles(source, source.snapshotManager().latestSnapshot()).head.fileName()
      insertEvents("(2, 7, 10), (3, 7, 20), (4, 8, 50)")
      val definition = "SELECT g, sum(v) + 1 AS total FROM events GROUP BY ROLLUP(g)"
      createView(definition)
      val initial = targetSnapshot
      val totalId = targetSql("SELECT _ROW_ID FROM pose_mv WHERE g IS NULL").head()

      sql("UPDATE events SET g = 8 WHERE id = 2")
      val moved = checkQueryRefreshWithoutFile("events", cold, definition)
      assert(moved.nextRowId() == initial.nextRowId().longValue() + 2L)
      checkAnswer(sql("SELECT total FROM pose_mv WHERE g IS NULL"), Row(281L))
      checkAnswer(targetSql("SELECT _ROW_ID FROM pose_mv WHERE g IS NULL"), totalId)
    }
  }

  test("read a projected grand total without scanning unrelated target groups") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, g INT, v INT) TBLPROPERTIES ($dataEvolutionOptions)")
      insertEvents("(1, 7, 10), (2, 7, 20), (3, 99, 50)")
      val definition =
        """SELECT g, grouping_id() AS level, count(*) n, sum(v) total
          |FROM events GROUP BY ROLLUP(g)""".stripMargin
      createView(definition)

      sql("UPDATE events SET g = 100 WHERE id = 3")
      val moved = checkQueryRefresh("*", definition, Seq("events"))
      val target = table("pose_mv")
      val detailFiles = deltaFiles(target, moved)
      assert(detailFiles.size == 1)
      val stable = targetSql("SELECT _ROW_ID FROM pose_mv WHERE g = 100").head()

      sql("UPDATE events SET v = 15 WHERE id = 1")
      val updated = withUnavailableDataFile(target, detailFiles.head.fileName()) {
        sql("REFRESH MATERIALIZED VIEW pose_mv")
        targetSnapshot
      }
      assert(checkQueryRefresh("*", definition, Seq("events")).id() == updated.id())
      assert(updated.nextRowId() == moved.nextRowId().longValue() + 2L)
      checkAnswer(sql("SELECT n, total FROM pose_mv WHERE level = 1"), Row(3L, 85L))
      checkAnswer(targetSql("SELECT _ROW_ID FROM pose_mv WHERE g = 100"), stable)
    }
  }

  test("add and remove the total at the first and last input row") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, g INT, v INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition = "SELECT g, count(*) n, sum(v) total FROM events GROUP BY ROLLUP(g)"
      createView(definition)
      val empty = targetSnapshot
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq.empty[Row])

      insertEvents("(1, NULL, NULL)")
      val seeded = checkQueryRefresh("*", definition, Seq("events"))
      assert(seeded.nextRowId() == empty.nextRowId().longValue() + 2L)
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(null, 1L, null), Row(null, 1L, null)))

      sql("DELETE FROM events WHERE id = 1")
      val removed = checkQueryRefresh("*", definition, Seq("events"))
      assert(removed.nextRowId() == seeded.nextRowId())
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq.empty[Row])
    }
  }
}
