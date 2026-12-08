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

import org.apache.spark.sql.{AnalysisException, Row}

import scala.collection.JavaConverters._

class DataEvolutionMaterializedScalarDeltaTest extends DataEvolutionMaterializedQueryTestBase {

  test("keep scalar AVG state internal without a maintenance property") {
    withTable("events", "pose_mv", "consumer_mv", "average_copy") {
      sql(s"CREATE TABLE events (id INT, v INT) TBLPROPERTIES ($dataEvolutionOptions)")
      insertEvents("(1, 10), (2, NULL)")
      val source = table("events")
      val oldFile = deltaFiles(source, source.latestSnapshot().get()).head.fileName()
      val definition = "SELECT AVG(v) AS mean FROM events"
      createView(definition)

      val view = table("pose_mv")
      assert(!view.options().containsKey("materialized-table.maintenance-columns"))
      val hidden = view.rowType().getFieldNames().asScala.filterNot(_ == "mean")
      assert(hidden.size == 2)
      assert(sql("SELECT * FROM pose_mv").columns.toSeq == Seq("mean"))
      intercept[AnalysisException] {
        sql(s"SELECT ${hidden.head} FROM pose_mv")
      }
      sql("CREATE MATERIALIZED VIEW consumer_mv AS SELECT * FROM pose_mv")
      sql("CREATE TABLE average_copy LIKE pose_mv")
      assert(sql("SELECT * FROM average_copy").columns.toSeq == Seq("mean"))

      insertEvents("(3, 30)")
      checkQueryRefreshWithoutFile("events", oldFile, definition)
      checkAnswer(sql("SELECT * FROM pose_mv"), Row(20.0))
      sql("REFRESH MATERIALIZED VIEW consumer_mv")
      checkAnswer(sql("SELECT * FROM consumer_mv"), Row(20.0))

      sql("TRUNCATE TABLE events")
      checkQueryRefresh("*", definition, Seq("events"))
      checkAnswer(sql("SELECT * FROM pose_mv"), Row(null))
    }
  }

  test("reject a materialized view output using the reserved internal column prefix") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (v INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val error = intercept[IllegalArgumentException] {
        createView("SELECT AVG(v) AS _PAIMON_MV_STATE_0 FROM events")
      }
      assert(error.getMessage.contains("reserved for materialized view refreshes"))
      assert(!spark.catalog.tableExists("pose_mv"))
    }
  }

  test("apply scalar counts, sums, and averages without reading unchanged rows") {
    withTable("events", "pose_mv") {
      sql(s"""CREATE TABLE events (id INT, v INT, enabled BOOLEAN)
             |TBLPROPERTIES ($dataEvolutionOptions)""".stripMargin)
      insertEvents("(1, -7, true), (2, 10, false), (3, NULL, true)")
      val source = table("events")
      val cold = deltaFiles(source, source.snapshotManager().latestSnapshot()).head.fileName()
      insertEvents("(4, 8, true), (5, 10, true)")
      val definition =
        """SELECT count(*) AS n, sum(v) AS total,
          |count(v) FILTER (WHERE enabled) AS seen,
          |avg(v) FILTER (WHERE enabled) AS mean FROM events""".stripMargin
      createView(definition)
      val initial = targetSnapshot

      sql("UPDATE events SET v = -12 WHERE id = 4")
      val updated = checkQueryRefreshWithoutFile("events", cold, definition)
      assert(updated.nextRowId() == initial.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT * FROM pose_mv"), Row(5L, 1L, 3L, -3.0))

      deleteWithDv(5)
      val deleted = checkQueryRefreshWithoutFile("events", cold, definition)
      assert(deleted.nextRowId() == updated.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT * FROM pose_mv"), Row(4L, -9L, 2L, -9.5))
    }
  }

  test("retain NULL semantics when the only projected sum becomes zero") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, v INT) TBLPROPERTIES ($dataEvolutionOptions)")
      insertEvents("(1, 0), (2, NULL), (3, 7)")
      val definition = "SELECT sum(v) AS total FROM events"
      createView(definition)

      deleteWithDv(3)
      val zero = checkQueryRefresh("*", definition, Seq("events"))
      checkAnswer(sql("SELECT * FROM pose_mv"), Row(0L))

      deleteWithDv(1)
      val empty = checkQueryRefresh("*", definition, Seq("events"))
      assert(empty.nextRowId() == zero.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(null)))
    }
  }

  test("probe the surviving extreme before scanning for a replacement") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, v INT) TBLPROPERTIES ($dataEvolutionOptions)")
      insertEvents("(1, 100), (2, 900)")
      val source = table("events")
      val cold = deltaFiles(source, source.snapshotManager().latestSnapshot()).head.fileName()
      insertEvents("(3, 3), (4, 3)")
      val definition = "SELECT min(v) AS lo, min(v) AS repeated_lo FROM events"
      createView(definition)
      val initial = targetSnapshot

      deleteWithDv(3)
      val duplicate = checkQueryRefreshWithoutFile("events", cold, definition)
      assert(duplicate.nextRowId() == initial.nextRowId())
      checkAnswer(sql("SELECT * FROM pose_mv"), Row(3, 3))

      sql("UPDATE events SET v = 5 WHERE id = 4")
      val replaced = checkQueryRefreshWithoutFile("events", cold, definition)
      assert(replaced.nextRowId() == duplicate.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT * FROM pose_mv"), Row(5, 5))

      deleteWithDv(4)
      checkQueryRefresh("*", definition, Seq("events"))
      checkAnswer(sql("SELECT * FROM pose_mv"), Row(100, 100))
    }
  }

  test("incrementally count distinct non-NULL tuples across two branches") {
    withTable("events", "annotations", "pose_mv") {
      val schema = s"(id INT, k INT, v INT) TBLPROPERTIES ($dataEvolutionOptions)"
      sql(s"CREATE TABLE events $schema")
      sql(s"CREATE TABLE annotations $schema")
      insertEvents("(1, 900, 1), (2, 901, 1)")
      val source = table("events")
      val cold = deltaFiles(source, source.snapshotManager().latestSnapshot()).head.fileName()
      insertEvents("(3, 7, 8), (4, 7, 8), (5, 7, NULL)")
      sql("INSERT INTO annotations VALUES (11, 7, 8), (12, 7, 9)")
      val definition =
        """SELECT count(DISTINCT k, v) AS n FROM
          |(SELECT k, v FROM events UNION ALL SELECT k, v FROM annotations) q""".stripMargin
      createView(definition)
      val initial = targetSnapshot

      def refresh(): Snapshot = {
        val result = withUnavailableDataFile(source, cold) {
          sql("REFRESH MATERIALIZED VIEW pose_mv")
          targetSnapshot
        }
        assert(checkQueryRefresh("*", definition, Seq("events", "annotations")).id() == result.id())
        result
      }

      deleteWithDv(3)
      deleteWithDv(11, "annotations")
      val duplicate = refresh()
      assert(duplicate.nextRowId() == initial.nextRowId())
      checkAnswer(sql("SELECT * FROM pose_mv"), Row(4L))

      deleteWithDv(4)
      sql("UPDATE annotations SET v = NULL WHERE id = 12")
      val removed = refresh()
      assert(removed.nextRowId() == duplicate.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT * FROM pose_mv"), Row(2L))
    }
  }

  test("skip unchanged inputs when a wide distinct tuple has no changed candidates") {
    withTable("events", "pose_mv") {
      sql(s"""CREATE TABLE events (id INT, name STRING, enabled BOOLEAN)
             |TBLPROPERTIES ($dataEvolutionOptions)""".stripMargin)
      insertEvents("(1, 'unchanged', true)")
      val source = table("events")
      val cold = deltaFiles(source, source.snapshotManager().latestSnapshot()).head.fileName()
      insertEvents("(2, 'before', false), (3, 'active', true)")
      val definition = "SELECT count(DISTINCT name) FILTER (WHERE enabled) AS n FROM events"
      createView(definition)
      val initial = targetSnapshot

      sql("UPDATE events SET name = 'after' WHERE id = 2")
      val unchanged = checkQueryRefreshWithoutFile("events", cold, definition)
      assert(unchanged.id() == initial.id() + 1L)
      assert(unchanged.nextRowId() == initial.nextRowId())
      checkAnswer(sql("SELECT n FROM pose_mv"), Row(2L))
    }
  }

  test("skip unchanged inputs for a single-source scalar HAVING") {
    withTable("events", "pose_mv") {
      sql(s"""CREATE TABLE events (id INT, v INT, enabled BOOLEAN)
             |TBLPROPERTIES ($dataEvolutionOptions)""".stripMargin)
      insertEvents("(1, 2, true), (2, 8, true)")
      val source = table("events")
      val cold = deltaFiles(source, source.snapshotManager().latestSnapshot()).head.fileName()
      insertEvents("(3, 4, true), (4, 6, true), (5, 100, false)")
      val definition = "SELECT avg(v) AS mean FROM events WHERE enabled HAVING count(v) > 3"
      createView(definition)
      val initial = targetSnapshot
      val stable = targetSql("SELECT _ROW_ID FROM pose_mv").head()

      sql("UPDATE events SET v = 10 - v WHERE id IN (3, 4)")
      val unchanged = checkQueryRefreshWithoutFile("events", cold, definition)
      assert(unchanged.id() == initial.id() + 1L)
      assert(unchanged.nextRowId() == initial.nextRowId())
      checkAnswer(targetSql("SELECT _ROW_ID FROM pose_mv"), stable)
      checkAnswer(sql("SELECT * FROM pose_mv"), Row(5.0))

      deleteWithDv(3)
      checkQueryRefresh("*", definition, Seq("events"))
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq.empty[Row])

      insertEvents("(6, 9, true)")
      checkQueryRefresh("*", definition, Seq("events"))
      checkAnswer(sql("SELECT * FROM pose_mv"), Row(5.75))
    }
  }

  test("reuse scalar results under HAVING when all measured values are unchanged") {
    withTable("events", "annotations", "pose_mv") {
      val schema = s"(id INT, v INT) TBLPROPERTIES ($dataEvolutionOptions)"
      sql(s"CREATE TABLE events $schema")
      sql(s"CREATE TABLE annotations $schema")
      insertEvents("(1, 4), (2, 6)")
      val source = table("events")
      val cold = deltaFiles(source, source.snapshotManager().latestSnapshot()).head.fileName()
      sql("INSERT INTO annotations VALUES (11, 4), (12, 6)")
      val definition =
        """SELECT avg(v) AS mean FROM
          |(SELECT v FROM events UNION ALL SELECT v FROM annotations) q
          |HAVING count(v) > 3""".stripMargin
      createView(definition)
      val initial = targetSnapshot

      sql("UPDATE annotations SET v = 10 - v")
      val unchanged = withUnavailableDataFile(source, cold) {
        sql("REFRESH MATERIALIZED VIEW pose_mv")
        targetSnapshot
      }
      checkSourcePositions(unchanged, Seq("events", "annotations"))
      assert(unchanged.id() == initial.id() + 1L)
      assert(unchanged.nextRowId() == initial.nextRowId())
      checkAnswer(sql("SELECT * FROM pose_mv"), Row(5.0))

      deleteWithDv(11, "annotations")
      checkQueryRefresh("*", definition, Seq("events", "annotations"))
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq.empty[Row])

      sql("INSERT INTO annotations VALUES (13, 9)")
      checkQueryRefresh("*", definition, Seq("events", "annotations"))
      checkAnswer(sql("SELECT * FROM pose_mv"), Row(5.75))
    }
  }
}
