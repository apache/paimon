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

class DataEvolutionMaterializedSetAndExpansionTest extends DataEvolutionMaterializedQueryTestBase {

  test("refresh both sources and preserve unchanged projected copies") {
    withTable("events", "annotations", "pose_mv") {
      Seq("events", "annotations").foreach {
        name =>
          sql(
            s"CREATE TABLE $name (id INT, value INT, enabled BOOLEAN) TBLPROPERTIES ($dataEvolutionOptions)")
      }
      insertEvents("(1, 10, true), (2, 20, false), (3, NULL, true)")
      val definition = "SELECT id, value FROM events WHERE enabled UNION ALL " +
        "SELECT id, value FROM annotations WHERE enabled"
      createView(definition)
      val initial = targetSnapshot
      checkSourcePositions(initial, Seq("events", "annotations"))
      val stable = targetSql("SELECT id, _ROW_ID FROM pose_mv").collect().toSeq

      sql("INSERT INTO annotations VALUES (1, 10, true), (4, 40, false)")
      deleteWithDv(1)
      val moved = checkQueryRefresh("*", definition, Seq("events", "annotations"))
      assert(moved.id() == initial.id() + 1L)
      assert(moved.nextRowId() == initial.nextRowId())
      checkAnswer(targetSql("SELECT id, _ROW_ID FROM pose_mv"), stable)

      sql("UPDATE events SET enabled = true WHERE id = 2")
      sql("UPDATE annotations SET value = 11 WHERE id = 1")
      val updated = checkQueryRefresh("*", definition, Seq("events", "annotations"))
      assert(updated.id() == moved.id() + 1L)
      assert(updated.nextRowId() == moved.nextRowId().longValue() + 2L)
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(1, 11), Row(2, 20), Row(3, null)))
      assert(checkQueryRefresh("*", definition, Seq("events", "annotations")).id() == updated.id())
    }
  }

  test("apply large projected deletions without reallocating surviving rows") {
    withTable("events", "annotations", "pose_mv") {
      Seq("events", "annotations").foreach {
        name => sql(s"CREATE TABLE $name (id INT) TBLPROPERTIES ($dataEvolutionOptions)")
      }
      sql("INSERT INTO events SELECT /*+ COALESCE(1) */ CAST(id AS INT) FROM range(1, 401)")
      sql("INSERT INTO annotations SELECT CAST(id AS INT) FROM range(301, 501)")
      val definition = "SELECT id FROM events UNION ALL SELECT id FROM annotations"
      createView(definition)
      val initial = targetSnapshot
      val stable =
        targetSql("SELECT id, _ROW_ID FROM pose_mv WHERE id > 400").collect().toSeq

      sql("DELETE FROM events WHERE id <= 300")
      val deleted = checkQueryRefresh("*", definition, Seq("events", "annotations"))
      assert(deleted.id() == initial.id() + 1L)
      assert(deleted.nextRowId() == initial.nextRowId())
      assert(deleted.indexManifest() != initial.indexManifest())
      checkAnswer(targetSql("SELECT id, _ROW_ID FROM pose_mv WHERE id > 400"), stable)
    }
  }

  test("rebuild from pinned sources when old data files are unavailable") {
    withTable("events", "annotations", "pose_mv") {
      Seq("events", "annotations").foreach {
        name => sql(s"CREATE TABLE $name (id INT) TBLPROPERTIES ($dataEvolutionOptions)")
      }
      insertEvents("(1)")
      sql("INSERT INTO annotations VALUES (2)")
      val definition = "SELECT id FROM events UNION ALL SELECT id FROM annotations"
      createView(definition)
      val initial = targetSnapshot
      val source = table("events")
      val oldFile = deltaFiles(source, source.snapshotManager().latestSnapshot()).head.fileName()

      sql("INSERT OVERWRITE TABLE events VALUES (3)")
      sql("INSERT INTO annotations VALUES (4)")
      withUnavailableDataFile(source, oldFile) {
        sql("REFRESH MATERIALIZED VIEW pose_mv")
      }
      val rebuilt = targetSnapshot
      assert(rebuilt.id() == initial.id() + 1L)
      assert(rebuilt.commitKind() == Snapshot.CommitKind.OVERWRITE)
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(2), Row(3), Row(4)))
      checkSourcePositions(rebuilt, Seq("events", "annotations"))
      assert(checkQueryRefresh("*", definition, Seq("events", "annotations")).id() == rebuilt.id())
    }
  }

  test("track projected fields through UNION ALL over bare TABLE inputs") {
    withTable("events", "annotations", "pose_mv") {
      Seq("events", "annotations").foreach {
        name =>
          sql(
            s"CREATE TABLE $name (id INT, value INT, tag STRING) TBLPROPERTIES ($dataEvolutionOptions)")
      }
      val definition = "TABLE events UNION ALL TABLE annotations"
      createView(definition)
      insertEvents("(1, 7, 'stable')")
      sql("INSERT INTO annotations VALUES (2, 10, 'changed'), (3, 20, 'stable')")

      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events", "annotations"))

      val initial = refresh()
      val stable = targetSql("SELECT id, _ROW_ID FROM pose_mv WHERE id <> 2").collect().toSeq
      sql("UPDATE annotations SET value = 11 WHERE id = 2")
      val updated = refresh()
      assert(updated.nextRowId() == initial.nextRowId().longValue() + 1L)
      checkAnswer(targetSql("SELECT id, _ROW_ID FROM pose_mv WHERE id <> 2"), stable)
    }
  }

  test("reject source metadata referenced inside a compound query projection") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val failure = intercept[IllegalArgumentException] {
        createView(
          "SELECT id FROM (SELECT id, _ROW_ID AS source_id FROM events) e UNION ALL SELECT id FROM events")
      }
      assert(failure.getMessage.contains("can use only physical source columns"))
    }
  }
}
