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
import org.apache.paimon.spark.SparkCatalog

import org.apache.spark.sql.Row

class DataEvolutionMaterializedCascadeTest extends DataEvolutionMaterializedQueryTestBase {
  test("reject RTAS reading the materialized view through another catalog") {
    val alias = "materialized_alias"
    val catalogConf = s"spark.sql.catalog.$alias"
    withSparkSQLConf(
      catalogConf -> classOf[SparkCatalog].getName,
      s"$catalogConf.warehouse" -> ("file://" + tempDBDir.getCanonicalPath)) {
      withTable("events", "pose_mv") {
        sql(s"CREATE TABLE events (id INT, value INT) TBLPROPERTIES ($dataEvolutionOptions)")
        insertEvents("(1, 10), (2, 20)")
        createView("SELECT id, value FROM events")
        val before = targetSnapshot.id()
        val source = s"SELECT * FROM $alias.test.pose_mv"
        val rows = Seq(Row(1, 10), Row(2, 20))
        checkAnswer(sql(source), rows)

        val rejected = intercept[Exception] {
          sql(s"REPLACE TABLE pose_mv USING paimon AS $source")
        }
        assert(
          Iterator.iterate[Throwable](rejected)(_.getCause).takeWhile(_ != null).exists {
            cause =>
              Option(cause.getMessage).exists(_.contains("requires a non-atomic drop-and-create"))
          },
          rejected.toString
        )
        checkAnswer(sql("SELECT * FROM pose_mv"), rows)
        assert(targetSnapshot.id() == before)
      }
    }
  }

  test("refresh a projection from another materialized view") {
    withTable("events", "event_values", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, value INT) TBLPROPERTIES ($dataEvolutionOptions)")
      insertEvents("(1, 10), (2, 20)")
      sql("CREATE MATERIALIZED VIEW event_values AS SELECT id, value AS v FROM events")
      val definition = "SELECT id, v + 1 AS result FROM event_values"
      createView(definition)
      checkSourcePositions(targetSnapshot, Seq("event_values"))
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(1, 11), Row(2, 21)))
      val rowIds = targetSql("SELECT id, _ROW_ID FROM pose_mv").collect().toSeq

      sql("UPDATE events SET value = 25 WHERE id = 2")
      sql("REFRESH MATERIALIZED VIEW event_values")
      checkQueryRefresh("*", definition, Seq("event_values"))
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(1, 11), Row(2, 26)))
      checkAnswer(targetSql("SELECT id, _ROW_ID FROM pose_mv"), rowIds)
    }
  }

  test("incrementally refresh Top-K across several upstream view snapshots") {
    withTable("events", "group_counts", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, g INT) TBLPROPERTIES ($dataEvolutionOptions)")
      insertEvents("(1, 10), (2, 10), (3, 10), (4, 20), (5, 20), (6, 30), (7, 40)")
      sql("CREATE MATERIALIZED VIEW group_counts AS SELECT g, COUNT(*) AS n FROM events GROUP BY g")
      val definition = "SELECT g, n FROM group_counts ORDER BY n DESC, g LIMIT 2"
      createView(definition)
      val initial = targetSnapshot
      checkSourcePositions(initial, Seq("group_counts"))
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(10, 3L), Row(20, 2L)))

      def refresh() = checkQueryRefresh("*", definition, Seq("group_counts"))
      def rowId(group: Int): Row = targetSql(s"SELECT _ROW_ID FROM pose_mv WHERE g = $group").head()
      val firstRowId = rowId(10)

      insertEvents("(8, 40)")
      assert(refresh().id() == initial.id())
      sql("REFRESH MATERIALIZED VIEW group_counts")
      val outside = refresh()
      assert(outside.id() == initial.id() + 1L)
      assert(outside.nextRowId() == initial.nextRowId())

      insertEvents("(9, 40)")
      sql("REFRESH MATERIALIZED VIEW group_counts")
      // The last snapshot changes only a group outside the previous cutoff.
      insertEvents("(10, 30)")
      sql("REFRESH MATERIALIZED VIEW group_counts")
      val promoted = refresh()
      assert(promoted.nextRowId() == outside.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(10, 3L), Row(40, 3L)))
      assert(rowId(10) == firstRowId)
      val promotedRowId = rowId(40)

      sql("DELETE FROM events WHERE g = 10")
      sql("REFRESH MATERIALIZED VIEW group_counts")
      val refilled = refresh()
      assert(refilled.nextRowId() == promoted.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(40, 3L), Row(20, 2L)))
      assert(rowId(40) == promotedRowId)
      assert(refresh().id() == refilled.id())
    }
  }

  test("publish only changed groups after recomputing an upstream view") {
    withTable("events", "pose_mv", "top_groups") {
      sql(s"CREATE TABLE events (g INT) TBLPROPERTIES ($dataEvolutionOptions)")
      insertEvents("(10), (10), (10), (20), (20), (30), (40), (NULL)")
      val definition = "SELECT g, COUNT(*) AS n FROM events GROUP BY g"
      createView(definition)
      sql(
        "CREATE MATERIALIZED VIEW top_groups AS SELECT g, n FROM pose_mv " +
          "ORDER BY n DESC, g ASC NULLS LAST LIMIT 2")
      val initial = targetSnapshot
      val top = table("top_groups").snapshotManager().latestSnapshot()
      def stableRows = targetSql("SELECT g, _ROW_ID FROM pose_mv WHERE g IS NULL OR g IN (10, 20)")
      val stable = stableRows.collect().toSeq

      sql("ALTER TABLE events ADD COLUMNS (extra INT)")
      sql(
        "INSERT OVERWRITE events VALUES (10, 1), (10, 2), (10, 3), (20, 4), (20, 5), " +
          "(30, 6), (30, 7), (50, 8), (NULL, 9)")
      val refreshed = checkQueryRefresh("*", definition, Seq("events"))
      assert(refreshed.nextRowId() == initial.nextRowId().longValue() + 2L)
      checkAnswer(stableRows, stable)
      checkAnswer(
        sql("SELECT * FROM pose_mv"),
        Seq(Row(10, 3L), Row(20, 2L), Row(30, 2L), Row(50, 1L), Row(null, 1L)))

      sql("REFRESH MATERIALIZED VIEW top_groups")
      val topAfter = table("top_groups").snapshotManager().latestSnapshot()
      checkSourcePositions(topAfter, Seq("pose_mv"))
      assert(topAfter.id() == top.id() + 1L)
      assert(topAfter.nextRowId() == top.nextRowId())
      checkAnswer(sql("SELECT * FROM top_groups"), Seq(Row(10, 3L), Row(20, 2L)))

      sql("ALTER TABLE events ADD COLUMNS (unused INT)")
      sql("UPDATE events SET unused = 1 WHERE g = 10")
      val unchanged = checkQueryRefresh("*", definition, Seq("events"))
      assert(unchanged.id() == refreshed.id() + 1L)
      assert(unchanged.nextRowId() == refreshed.nextRowId())
      checkAnswer(stableRows, stable)
    }
  }

  test("overwrite recomputed groups when their previous result is unavailable") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (g INT) TBLPROPERTIES ($dataEvolutionOptions)")
      insertEvents("(1), (2)")
      val definition = "SELECT g, COUNT(*) AS n FROM events GROUP BY g"
      createView(definition)
      val target = table("pose_mv")
      val initial = targetSnapshot
      val oldFile = deltaFiles(target, initial).head.fileName()

      sql("ALTER TABLE events ADD COLUMNS (extra INT)")
      insertEvents("(1, NULL)")
      val refreshed = withUnavailableDataFile(target, oldFile) {
        checkQueryRefresh("*", definition, Seq("events"))
      }
      assert(refreshed.id() == initial.id() + 1L)
      assert(refreshed.commitKind() == Snapshot.CommitKind.OVERWRITE)
      assert(refreshed.nextRowId() == initial.nextRowId().longValue() + 2L)
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(1, 2L), Row(2, 1L)))
    }
  }

  test("publish changes after recomputing a HAVING result with a renamed grouping key") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (g INT, marker INT) TBLPROPERTIES ($dataEvolutionOptions)")
      insertEvents("(10, 1), (10, 1), (20, 1), (20, NULL), (30, NULL), (40, NULL), (NULL, 1)")
      val definition = """WITH counted AS (
                         |  SELECT g AS bucket, COUNT(*) AS n FROM events
                         |  GROUP BY g HAVING COUNT(marker) > 0
                         |)
                         |SELECT n, bucket AS g FROM counted""".stripMargin
      createView(definition)
      val initial = targetSnapshot
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(2L, 10), Row(2L, 20), Row(1L, null)))

      sql("UPDATE events SET marker = 1 WHERE g = 30")
      val incremental = checkQueryRefresh("*", definition, Seq("events"))
      assert(incremental.nextRowId() == initial.nextRowId().longValue() + 1L)
      checkAnswer(
        sql("SELECT * FROM pose_mv"),
        Seq(Row(2L, 10), Row(2L, 20), Row(1L, 30), Row(1L, null)))
      def stableRows = targetSql("SELECT g, _ROW_ID FROM pose_mv WHERE g IS NULL OR g IN (10, 30)")
      val stable = stableRows.collect().toSeq

      sql("ALTER TABLE events ADD COLUMNS (extra INT)")
      sql(
        "INSERT OVERWRITE events VALUES (10, 1, 1), (10, 1, 2), (20, NULL, 3), (20, NULL, 4), " +
          "(30, 1, 5), (40, 1, 6), (NULL, 1, 7)")
      val recomputed = checkQueryRefresh("*", definition, Seq("events"))
      assert(recomputed.nextRowId() == incremental.nextRowId().longValue() + 1L)
      checkAnswer(
        sql("SELECT * FROM pose_mv"),
        Seq(Row(2L, 10), Row(1L, 30), Row(1L, 40), Row(1L, null)))
      checkAnswer(stableRows, stable)
    }
  }

  test("omit a fully deleted partition when recomputing a HAVING result") {
    withTable("events", "pose_mv") {
      sql(s"""CREATE TABLE events (id INT, g INT)
             |PARTITIONED BY (g) TBLPROPERTIES ($dataEvolutionOptions)""".stripMargin)
      insertEvents("(1, 1), (2, 2), (3, 2)")
      createView("SELECT g, COUNT(*) AS n FROM events GROUP BY g HAVING COUNT(*) < 10")
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(1, 1L), Row(2, 2L)))

      sql("ALTER TABLE events ADD COLUMNS (extra INT)")
      deleteWithDv(1)
      sql("REFRESH MATERIALIZED VIEW pose_mv")

      checkAnswer(sql("SELECT * FROM pose_mv"), Row(2, 2L))
      checkSourcePositions(targetSnapshot, Seq("events"))
    }
  }

  test("overwrite a recomputed HAVING result when a grouping key is hidden") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (g INT, zone INT) TBLPROPERTIES ($dataEvolutionOptions)")
      insertEvents("(10, 1), (10, 1), (10, 2), (10, 2), (20, 1)")
      val definition = """WITH counted AS (
                         |  SELECT g, zone, COUNT(*) AS n FROM events
                         |  GROUP BY g, zone HAVING COUNT(*) > 1
                         |)
                         |SELECT n, g AS k FROM counted""".stripMargin
      createView(definition)
      val initial = targetSnapshot
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(2L, 10), Row(2L, 10)))

      sql("ALTER TABLE events ADD COLUMNS (extra INT)")
      insertEvents("(20, 1, NULL)")
      val recomputed = checkQueryRefresh("*", definition, Seq("events"))
      assert(recomputed.commitKind() == Snapshot.CommitKind.OVERWRITE)
      assert(recomputed.nextRowId() == initial.nextRowId().longValue() + 3L)
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(2L, 10), Row(2L, 10), Row(2L, 20)))
    }
  }

  test("refresh a predicate subquery from another materialized view") {
    withTable("events", "enabled_events", "event_ids", "pose_mv") {
      val schema = s"(id INT) TBLPROPERTIES ($dataEvolutionOptions)"
      sql(s"CREATE TABLE events $schema")
      sql(s"CREATE TABLE enabled_events $schema")
      insertEvents("(1), (2), (3)")
      sql("INSERT INTO enabled_events VALUES (1), (2)")
      sql("CREATE MATERIALIZED VIEW event_ids AS SELECT id FROM enabled_events")
      val definition = "SELECT id FROM events WHERE id IN (SELECT id FROM event_ids)"
      createView(definition)
      val sources = Seq("events", "event_ids")
      checkSourcePositions(targetSnapshot, sources)
      checkAnswer(sql("SELECT id FROM pose_mv"), Seq(Row(1), Row(2)))
      val kept = targetSql("SELECT _ROW_ID FROM pose_mv WHERE id = 1").head()

      sql("DELETE FROM enabled_events WHERE id = 2")
      sql("INSERT INTO enabled_events VALUES (3)")
      sql("REFRESH MATERIALIZED VIEW event_ids")
      checkQueryRefresh("*", definition, sources)
      checkAnswer(sql("SELECT id FROM pose_mv"), Seq(Row(1), Row(3)))
      checkAnswer(targetSql("SELECT _ROW_ID FROM pose_mv WHERE id = 1"), kept)
    }
  }
}
