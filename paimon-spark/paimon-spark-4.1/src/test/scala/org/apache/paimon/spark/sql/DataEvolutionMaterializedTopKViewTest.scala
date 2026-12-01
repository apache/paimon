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

import scala.collection.JavaConverters._

class DataEvolutionMaterializedTopKViewTest extends DataEvolutionMaterializedQueryTestBase {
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
      sql("REFRESH MATERIALIZED VIEW pose_mv")
      val initial = table("pose_mv").snapshotManager().latestSnapshot()
      checkSourcePositions(initial, Seq("events"))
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

  test("skip payloads of previously ranked rows that fall below the new boundary") {
    withTable("events", "pose_mv") {
      sql(
        s"CREATE TABLE events (id INT, score INT, value INT) TBLPROPERTIES ($dataEvolutionOptions)")
      insertEvents("(1, 99, 10)")
      insertEvents("(2, 90, 20)")
      insertEvents("(3, 30, 30)")
      sql("UPDATE events SET value = 21 WHERE id = 2")
      val source = table("events")
      val payload = deltaFiles(source, source.snapshotManager().latestSnapshot()).head
      assert(payload.writeCols().asScala.toSeq == Seq("value"))
      val definition =
        """SELECT id, score, value, rn FROM (
          | SELECT id, score, value, row_number() OVER (ORDER BY score DESC, id) AS rn
          | FROM events
          |) ranked WHERE rn <= 2""".stripMargin
      createView(definition)
      val initial = targetSnapshot
      val stableId = targetSql("SELECT _ROW_ID FROM pose_mv WHERE id = 1").head()

      insertEvents("(4, 98, 40)")
      val refreshed = checkQueryRefreshWithoutFile("events", payload.fileName(), definition)
      assert(refreshed.id() == initial.id() + 1)
      assert(refreshed.nextRowId() == initial.nextRowId().longValue() + 1)
      checkAnswer(sql("SELECT id, rn FROM pose_mv"), Seq(Row(1, 1), Row(4, 2)))
      checkAnswer(targetSql("SELECT _ROW_ID FROM pose_mv WHERE id = 1"), stableId)
    }
  }

  test("refill a row-number prefix when the rank and order keys are hidden") {
    withTable("events", "pose_mv") {
      sql(
        s"CREATE TABLE events (id INT, score INT, tag INT, value INT) TBLPROPERTIES ($dataEvolutionOptions)")
      insertEvents("(1, 100, 0, 10), (2, 90, NULL, 20), (3, 90, 2, 30)")
      insertEvents("(4, NULL, 0, 40)")
      val definition = """SELECT id, value FROM (
                         | SELECT *, row_number() OVER (
                         |  ORDER BY score DESC NULLS LAST, tag ASC NULLS FIRST, id
                         | ) AS rn FROM events
                         |) ranked WHERE rn < 3""".stripMargin
      createView(definition)
      val initial = targetSnapshot
      val stableId = targetSql("SELECT _ROW_ID FROM pose_mv WHERE id = 1").head()
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(1, 10), Row(2, 20)))

      sql("UPDATE events SET value = 44 WHERE id = 4")
      val source = table("events")
      val payload = deltaFiles(source, source.snapshotManager().latestSnapshot()).head
      assert(payload.writeCols().asScala.toSeq == Seq("value"))
      val outside = checkQueryRefreshWithoutFile("events", payload.fileName(), definition)
      assert(outside.id() == initial.id() + 1)
      assert(outside.nextRowId() == initial.nextRowId())

      deleteWithDv(2)
      val refilled = checkQueryRefreshWithoutFile("events", payload.fileName(), definition)
      assert(refilled.id() == outside.id() + 1)
      assert(refilled.nextRowId() == outside.nextRowId().longValue() + 1)
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(1, 10), Row(3, 30)))
      checkAnswer(targetSql("SELECT _ROW_ID FROM pose_mv WHERE id = 1"), stableId)
    }
  }

  test("refresh an ordered LIMIT when the order key is absent from the result") {
    withTable("events", "pose_mv") {
      sql(
        s"CREATE TABLE events (id INT, score INT, value INT) TBLPROPERTIES ($dataEvolutionOptions)")
      insertEvents("(1, 70, 11), (2, 60, 22), (3, 50, 33)")
      insertEvents("(9, NULL, 99)")
      sql("UPDATE events SET value = 999 WHERE id = 9")
      val source = table("events")
      val payload = deltaFiles(source, source.snapshotManager().latestSnapshot()).head
      assert(payload.writeCols().asScala.toSeq == Seq("value"))
      val definition = """WITH candidates AS (SELECT id, score, value FROM events)
                         |SELECT id, value FROM candidates
                         |ORDER BY score DESC NULLS LAST, id LIMIT 2""".stripMargin
      createView(definition)
      val initial = targetSnapshot
      checkSourcePositions(initial, Seq("events"))
      val stableId = targetSql("SELECT _ROW_ID FROM pose_mv WHERE id = 1").head()

      insertEvents("(4, 65, 44), (5, 55, 55)")
      val promoted = checkQueryRefreshWithoutFile("events", payload.fileName(), definition)
      assert(promoted.nextRowId() == initial.nextRowId().longValue() + 1)
      checkAnswer(sql("SELECT id FROM pose_mv"), Seq(Row(1), Row(4)))

      deleteWithDv(4)
      val refilled = checkQueryRefreshWithoutFile("events", payload.fileName(), definition)
      assert(refilled.nextRowId() == promoted.nextRowId().longValue() + 1)
      checkAnswer(sql("SELECT id FROM pose_mv"), Seq(Row(1), Row(2)))
      checkAnswer(targetSql("SELECT _ROW_ID FROM pose_mv WHERE id = 1"), stableId)
    }
  }

  test("skip changes beyond an ordered LIMIT with aliased output keys") {
    withTable("events", "pose_mv") {
      sql(
        s"CREATE TABLE events (id INT, score DECIMAL(9, 2)) TBLPROPERTIES ($dataEvolutionOptions)")
      insertEvents("(1, 10.01), (2, 11.01)")
      val source = table("events")
      val prefix = deltaFiles(source, source.snapshotManager().latestSnapshot()).head.fileName()
      val definition = """SELECT id AS event_id, score AS sort_score FROM events
                         |ORDER BY sort_score ASC NULLS LAST, event_id LIMIT 2""".stripMargin
      createView(definition)
      val initial = targetSnapshot
      val stableIds = targetSql("SELECT event_id, _ROW_ID FROM pose_mv").collect().toSeq

      insertEvents("(3, 12.01), (4, NULL)")
      val outside = checkQueryRefreshWithoutFile("events", prefix, definition)
      assert(outside.id() == initial.id() + 1)
      assert(outside.nextRowId() == initial.nextRowId())
      checkAnswer(targetSql("SELECT event_id, _ROW_ID FROM pose_mv"), stableIds)

      sql("UPDATE events SET score = 8.01 WHERE id = 3")
      val promoted = checkQueryRefresh("*", definition, Seq("events"))
      assert(promoted.nextRowId() == outside.nextRowId().longValue() + 1)
      checkAnswer(sql("SELECT event_id FROM pose_mv"), Seq(Row(3), Row(1)))
    }
  }

  test("refresh one ordered LIMIT across simultaneous changes to both sources") {
    withTable("events", "annotations", "pose_mv") {
      val schema = s"(id INT, score INT) TBLPROPERTIES ($dataEvolutionOptions)"
      sql(s"CREATE TABLE events $schema")
      sql(s"CREATE TABLE annotations $schema")
      insertEvents("(1, 100), (2, 60), (3, 40)")
      sql("INSERT INTO annotations VALUES (4, 90), (5, 85), (6, 50)")
      val definition = """SELECT id, score FROM (
                         |  SELECT id, score FROM events
                         |  UNION ALL SELECT id, score FROM annotations
                         |) candidates ORDER BY score DESC, id LIMIT 3""".stripMargin
      createView(definition)
      val initial = targetSnapshot
      val sources = Seq("events", "annotations")
      checkSourcePositions(initial, sources)
      def stableRows = targetSql("SELECT id, _ROW_ID FROM pose_mv WHERE id IN (1, 4)")
      val stableIds = stableRows.collect().toSeq

      sql("UPDATE events SET score = 98 WHERE id = 2")
      deleteWithDv(5, "annotations")
      val first = checkQueryRefresh("*", definition, sources)
      assert(first.nextRowId() == initial.nextRowId().longValue() + 1)
      checkAnswer(sql("SELECT id FROM pose_mv"), Seq(Row(1), Row(2), Row(4)))

      sql("UPDATE annotations SET score = 95 WHERE id = 6")
      deleteWithDv(2)
      val second = checkQueryRefresh("*", definition, sources)
      assert(second.nextRowId() == first.nextRowId().longValue() + 1)
      checkAnswer(sql("SELECT id FROM pose_mv"), Seq(Row(1), Row(4), Row(6)))
      checkAnswer(stableRows, stableIds)
    }
  }

  test("evaluate a computed order key with the original ordered LIMIT plan") {
    withSQLConf("spark.sql.ansi.enabled" -> "true") {
      withTable("events", "pose_mv") {
        sql(
          s"CREATE TABLE events (id INT, label STRING, enabled BOOLEAN) TBLPROPERTIES ($dataEvolutionOptions)")
        insertEvents("(1, '10', true), (2, '20', true)")
        val definition =
          "SELECT id FROM events WHERE enabled ORDER BY CAST(label AS INT) LIMIT 2"
        createView(definition)
        insertEvents("(3, 'invalid', false), (4, '15', true)")
        val refreshed = checkQueryRefresh("*", definition, Seq("events"))
        assert(refreshed.commitKind() == Snapshot.CommitKind.OVERWRITE)
        checkAnswer(sql("SELECT id FROM pose_mv"), Seq(Row(1), Row(4)))
      }
    }
  }

  test("incrementally refresh an ordered LIMIT with a foldable integer") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT) TBLPROPERTIES ($dataEvolutionOptions)")
      insertEvents("(1), (2), (3)")
      val source = table("events")
      val oldPrefix = deltaFiles(source, source.snapshotManager().latestSnapshot()).head.fileName()
      val definition = "SELECT id FROM events ORDER BY id LIMIT 1 + 1"
      checkAnswer(sql(definition), Seq(Row(1), Row(2)))
      createView(definition)
      val initial = targetSnapshot
      checkSourcePositions(initial, Seq("events"))
      val stable = targetSql("SELECT _ROW_ID FROM pose_mv WHERE id = 1").head()

      insertEvents("(4)")
      val unchanged = checkQueryRefreshWithoutFile("events", oldPrefix, definition)
      assert(unchanged.id() == initial.id() + 1)
      assert(unchanged.nextRowId() == initial.nextRowId())

      insertEvents("(0)")
      val promoted = checkQueryRefresh("*", definition, Seq("events"))
      assert(promoted.nextRowId() == unchanged.nextRowId().longValue() + 1)
      checkAnswer(sql("SELECT id FROM pose_mv"), Seq(Row(0), Row(1)))
      checkAnswer(targetSql("SELECT _ROW_ID FROM pose_mv WHERE id = 1"), stable)
    }
  }

  test("require a top-level global order for materialized LIMIT") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val unsupported = Seq(
        "SELECT id FROM events LIMIT 2",
        "SELECT id FROM events SORT BY id LIMIT 2",
        "SELECT id FROM events ORDER BY id LIMIT 2 OFFSET 1",
        "SELECT id FROM (SELECT id FROM events ORDER BY id LIMIT 2) limited WHERE id > 0"
      )
      unsupported.foreach {
        query =>
          val error = intercept[IllegalArgumentException](createView(query))
          assert(error.getMessage.contains("Data Evolution"))
      }
    }
  }
}
