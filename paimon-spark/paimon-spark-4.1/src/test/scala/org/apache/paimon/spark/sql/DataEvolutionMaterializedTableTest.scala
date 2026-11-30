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
import org.apache.paimon.catalog.Identifier
import org.apache.paimon.data.{GenericRow, Timestamp}
import org.apache.paimon.format.blob.BlobFileFormat.isBlobFile
import org.apache.paimon.fs.Path
import org.apache.paimon.io.DataFileMeta
import org.apache.paimon.schema.Schema
import org.apache.paimon.spark.PaimonSparkTestBase
import org.apache.paimon.table.FileStoreTable
import org.apache.paimon.table.source.DataSplit
import org.apache.paimon.types.{DataType, DataTypes}
import org.apache.paimon.types.VectorType.isVectorStoreFile
import org.apache.paimon.utils.DataEvolutionUtils

import org.apache.spark.scheduler.{SparkListener, SparkListenerTaskEnd}
import org.apache.spark.sql.Row
import org.apache.spark.sql.paimon.Utils

import java.util.concurrent.atomic.AtomicLong

import scala.collection.JavaConverters._

class DataEvolutionMaterializedTableTest extends PaimonSparkTestBase {

  test("refresh a ROW materialized table after partial updates and a DV-only delete") {
    withTable("events", "pose_mv") {
      sql(s"""
             |CREATE TABLE events (id INT, payload VARIANT, enabled BOOLEAN)
             |TBLPROPERTIES ($dataEvolutionOptions)
             |""".stripMargin)
      val select =
        """SELECT e.id, try_variant_get(e.payload, '$.pose', 'array<float>') AS pose_200
          |FROM events AS e WHERE e.enabled""".stripMargin
      val definition = select.replace("'", "\\'")
      sql(s"""
             |CREATE TABLE pose_mv (source_row_id BIGINT, id INT, pose_200 ARRAY<FLOAT>)
             |TBLPROPERTIES (
             |  $dataEvolutionOptions,
             |  'file.format' = 'row',
             |  'materialized-table.definition-query' = '$definition')
             |""".stripMargin)
      sql("""INSERT INTO events VALUES (10, parse_json('{"pose":[10.5,null]}'), true)""")
      sql("""
            |INSERT INTO events SELECT /*+ COALESCE(1) */ * FROM VALUES
            |  (11, parse_json('{"pose":[20.5,null]}'), true),
            |  (12, parse_json('{"pose":[30.5,null]}'), true),
            |  (13, parse_json('{"pose":[40.5,null]}'), false)
            |""".stripMargin)

      val source = table("events")
      val target = table("pose_mv")
      val first = source.snapshotManager().latestSnapshot()
      val call = s"CALL paimon.sys.refresh_materialized_table(table => '$dbName0.pose_mv')"
      sql("USE paimon.default")
      try {
        checkAnswer(sql(call), Row(first.id()))
      } finally {
        sql(s"USE paimon.$dbName0")
      }
      val bootstrap = target.snapshotManager().latestSnapshot()
      checkAnswer(
        sql("SELECT source_row_id, id, pose_200 FROM pose_mv"),
        Seq(
          Row(0L, 10, Seq(10.5f, null)),
          Row(1L, 11, Seq(20.5f, null)),
          Row(2L, 12, Seq(30.5f, null))))
      assert(
        target
          .newReadBuilder()
          .newScan()
          .plan()
          .splits()
          .asScala
          .flatMap(_.asInstanceOf[DataSplit].dataFiles().asScala)
          .forall(_.fileName().endsWith(".row")))
      val untouchedRowId = sql("SELECT _ROW_ID FROM pose_mv WHERE id = 12").head().getLong(0)

      sql("""UPDATE events SET payload = parse_json('{"pose":[11.5,null]}') WHERE id = 10""")
      val payloadUpdate = source.snapshotManager().latestSnapshot()
      assert(
        writtenColumns(source, payloadUpdate) == Set(source.rowType().getField("payload").id()))
      sql("UPDATE events SET enabled = true WHERE id = 13")
      val updated = source.snapshotManager().latestSnapshot()
      assert(writtenColumns(source, updated) == Set(source.rowType().getField("enabled").id()))
      assert(updated.nextRowId() == first.nextRowId())
      sql("DELETE FROM events WHERE id = 11")
      val deleted = source.snapshotManager().latestSnapshot()
      assert(source.store().manifestListFactory().create().readDeltaManifests(deleted).isEmpty)
      assert(deleted.indexManifest() != updated.indexManifest())

      checkAnswer(sql(call), Row(deleted.id()))
      checkAnswer(
        sql("SELECT source_row_id, id, pose_200 FROM pose_mv"),
        Seq(
          Row(0L, 10, Seq(11.5f, null)),
          Row(2L, 12, Seq(30.5f, null)),
          Row(3L, 13, Seq(40.5f, null))))
      checkAnswer(sql("SELECT _ROW_ID FROM pose_mv WHERE id = 12"), Row(untouchedRowId))
      val refreshed = target.snapshotManager().latestSnapshot()
      assert(refreshed.id() == bootstrap.id() + 1)
      assert(refreshed.nextRowId() == bootstrap.nextRowId().longValue() + 2)

      checkCheckpoint(refreshed, deleted)
      checkAnswer(sql(call), Row(deleted.id()))
      assert(target.snapshotManager().latestSnapshot() == refreshed)
    }
  }

  test("refresh a single-source projection with no stored source row ID") {
    withTable("events", "pose_mv") {
      sql(
        s"CREATE TABLE events (id INT, value INT, enabled BOOLEAN) TBLPROPERTIES ($dataEvolutionOptions)")
      insertEvents("(1, 7, true), (2, 7, true), (3, 9, true), (4, 9, false)")
      val definition = "SELECT value FROM events WHERE enabled"
      createQueryTarget("value INT", definition)

      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events"))

      val initial = refresh()
      val stable = sql("SELECT _ROW_ID FROM pose_mv WHERE value = 9").head()
      sql("UPDATE events SET value = 8 WHERE id = 1")
      val updated = refresh()
      assert(updated.nextRowId() == initial.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(7), Row(8), Row(9)))

      deleteWithDv(2)
      val deleted = refresh()
      assert(deleted.nextRowId() == updated.nextRowId())
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(8), Row(9)))
      checkAnswer(sql("SELECT _ROW_ID FROM pose_mv WHERE value = 9"), stable)
    }
  }

  test("refresh a ROW inner join after changes on both sides, key updates and DV deletes") {
    withTable("events", "annotations", "pose_mv") {
      sql(s"""
             |CREATE TABLE events (event_id INT, clip_id INT, score INT, enabled BOOLEAN)
             |TBLPROPERTIES ($dataEvolutionOptions)
             |""".stripMargin)
      sql(s"""
             |CREATE TABLE annotations (annotation_id INT, match_id INT, label STRING)
             |TBLPROPERTIES ($dataEvolutionOptions)
             |""".stripMargin)
      val columns = "e.event_id, a.annotation_id, e.score, a.label"
      val definition =
        s"SELECT $columns FROM events e INNER JOIN annotations a ON a.match_id = e.clip_id WHERE e.enabled"
      sql(s"""
             |CREATE TABLE pose_mv (
             |  event_id INT, source_join_key INT, annotation_id INT, score INT, label STRING)
             |TBLPROPERTIES (
             |  $dataEvolutionOptions,
             |  'file.format' = 'row',
             |  'materialized-table.definition-query' = '$definition')
             |""".stripMargin)
      insertEvents("(10, 7, 1, true), (11, 7, 2, true), (15, 7, 5, false)")
      insertEvents("(12, 9, 3, true)")
      insertEvents("(13, 80, 4, true), (14, NULL, 5, true)")
      sql(
        "INSERT INTO annotations SELECT /*+ COALESCE(1) */ * FROM VALUES (20, 7, 'x'), (21, 7, 'y')")
      sql("INSERT INTO annotations VALUES (22, 9, 'z')")
      sql("INSERT INTO annotations VALUES (23, 80, 'stable')")
      sql("INSERT INTO annotations VALUES (24, NULL, 'n')")

      val events = table("events")
      val annotations = table("annotations")
      val target = table("pose_mv")
      val call = s"CALL paimon.sys.refresh_materialized_table(table => '$dbName0.pose_mv')"

      def refreshAndCheckJoin(): Snapshot = {
        val eventHead = events.snapshotManager().latestSnapshot()
        val annotationHead = annotations.snapshotManager().latestSnapshot()
        val previous = Option(target.snapshotManager().latestSnapshot())
        checkAnswer(sql(call), Row(null))
        checkAnswer(
          sql("SELECT event_id, annotation_id, score, label, source_join_key FROM pose_mv"),
          sql(s"""
                 |SELECT $columns, e.clip_id FROM events VERSION AS OF ${eventHead.id()} AS e
                 |INNER JOIN annotations VERSION AS OF ${annotationHead.id()} AS a
                 |ON a.match_id = e.clip_id WHERE e.enabled
                 |""".stripMargin).collect().toSeq
        )
        val refreshed = target.snapshotManager().latestSnapshot()
        previous.foreach(snapshot => assert(refreshed.id() == snapshot.id() + 1L))
        checkAnswer(
          sql("""
                |SELECT snapshot_id, refresh_state.source_snapshots
                |FROM `pose_mv$snapshots` ORDER BY snapshot_id DESC LIMIT 1
                |""".stripMargin),
          Row(
            refreshed.id(),
            Map(
              sourceIdentity(events) -> eventHead.id(),
              sourceIdentity(annotations) -> annotationHead.id()))
        )
        refreshed
      }

      val initial = refreshAndCheckJoin()
      assert(deltaFiles(target, initial).forall(_.fileName().endsWith(".row")))
      val stableRows = sql("SELECT _ROW_ID FROM pose_mv WHERE source_join_key = 80").collect().toSeq

      sql("UPDATE events SET score = 42 WHERE event_id = 10")
      sql("UPDATE annotations SET label = 'updated' WHERE annotation_id = 22")
      val bothUpdated = refreshAndCheckJoin()
      assert(bothUpdated.nextRowId() == initial.nextRowId().longValue() + 3L)
      checkAnswer(sql("SELECT _ROW_ID FROM pose_mv WHERE source_join_key = 80"), stableRows)

      sql("UPDATE events SET clip_id = 9 WHERE event_id = 11")
      val keyUpdated = refreshAndCheckJoin()
      assert(keyUpdated.nextRowId() == bothUpdated.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT source_join_key FROM pose_mv WHERE event_id = 11"), Row(9))

      val beforeDelete = annotations.snapshotManager().latestSnapshot()
      sql("DELETE FROM annotations WHERE annotation_id = 22")
      val deleted = annotations.snapshotManager().latestSnapshot()
      assert(deltaFiles(annotations, deleted).isEmpty)
      assert(deleted.indexManifest() != beforeDelete.indexManifest())
      val afterDelete = refreshAndCheckJoin()
      assert(afterDelete.nextRowId() == keyUpdated.nextRowId())
      checkAnswer(sql("SELECT _ROW_ID FROM pose_mv WHERE source_join_key = 80"), stableRows)

      sql("INSERT INTO annotations VALUES (25, NULL, 'unmatched')")
      val checkpointOnly = refreshAndCheckJoin()
      assert(checkpointOnly.nextRowId() == afterDelete.nextRowId())
      assert(deltaFiles(target, checkpointOnly).isEmpty)
      checkAnswer(sql(call), Row(null))
      assert(target.snapshotManager().latestSnapshot() == checkpointOnly)
    }
  }

  test("refresh only the joined pairs involving changed source rows") {
    withTable("events", "annotations", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, k INT, score INT) TBLPROPERTIES ($dataEvolutionOptions)")
      sql(
        s"CREATE TABLE annotations (id INT, k INT, weight INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition =
        "SELECT e.id AS event, a.id AS annotation, e.score + a.weight AS value " +
          "FROM events e JOIN annotations a ON e.k = a.k"
      createQueryTarget(
        "source_left_row_id BIGINT, source_right_row_id BIGINT, event INT, annotation INT, value INT",
        definition)
      insertEvents("(10, 7, 1), (11, 7, 2), (12, 7, 3)")
      sql(
        "INSERT INTO annotations SELECT /*+ COALESCE(1) */ * FROM VALUES (20, 7, 100), (21, 7, 200), (22, 7, 300)")
      sql("INSERT INTO annotations VALUES (29, 9, 900)")

      def refresh(): Snapshot =
        checkQueryRefresh("event, annotation, value", definition, Seq("events", "annotations"))

      val initial = refresh()
      val stable =
        sql("SELECT _ROW_ID FROM pose_mv WHERE event <> 10 AND annotation <> 20").collect().toSeq
      assert(stable.size == 4)
      sql("UPDATE events SET score = 42 WHERE id = 10")
      sql("UPDATE annotations SET weight = 400 WHERE id = 20")
      val updated = refresh()
      assert(updated.nextRowId() == initial.nextRowId().longValue() + 5L)
      checkAnswer(sql("SELECT _ROW_ID FROM pose_mv WHERE event <> 10 AND annotation <> 20"), stable)

      sql("UPDATE events SET k = 9 WHERE id = 12")
      val moved = refresh()
      assert(moved.nextRowId() == updated.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT annotation FROM pose_mv WHERE event = 12"), Row(29))
      sql("DELETE FROM annotations WHERE id = 21")
      val afterDelete = refresh()
      assert(afterDelete.nextRowId() == moved.nextRowId())
    }
  }

  test("refresh wide lineage join changes without rewriting unchanged pairs") {
    withTable("events", "annotations", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, k INT, score INT) TBLPROPERTIES ($dataEvolutionOptions)")
      sql(
        s"CREATE TABLE annotations (id INT, k INT, weight INT) TBLPROPERTIES ($dataEvolutionOptions)")
      sql("INSERT INTO events SELECT CAST(id AS INT), 7, CAST(id AS INT) FROM range(150)")
      insertEvents("(999, 8, 100)")
      sql(
        "INSERT INTO annotations SELECT /*+ COALESCE(1) */ * FROM VALUES (1000, 7, 10), (1001, 7, 20), (1002, 8, 30)")
      val from = "FROM events e JOIN annotations a ON e.k = a.k"
      val definition =
        s"SELECT e.id AS event, a.id AS annotation, e.score + a.weight AS value $from"
      createQueryTarget(
        "source_left_row_id BIGINT, source_right_row_id BIGINT, event INT, annotation INT, value INT",
        definition)

      def refresh(): Snapshot =
        checkQueryRefresh("event, annotation, value", definition, Seq("events", "annotations"))
      def stablePairs =
        sql(
          "SELECT event, annotation, _ROW_ID FROM pose_mv WHERE event <> 0 AND annotation <> 1001")

      val initial = refresh()
      val stable = stablePairs.collect().toSeq
      sql("UPDATE events SET score = CASE WHEN id = 0 THEN score + 1000 ELSE score END WHERE k = 7")
      deleteWithDv(1001, "annotations")
      val updated = refresh()
      assert(updated.nextRowId() == initial.nextRowId().longValue() + 1L)
      checkAnswer(stablePairs, stable)
      checkAnswer(
        sql(
          "SELECT source_left_row_id, source_right_row_id, event, annotation, value FROM pose_mv"),
        sql(s"SELECT e._ROW_ID, a._ROW_ID, e.id, a.id, e.score + a.weight $from").collect().toSeq
      )
    }
  }

  test("refresh an inner join without projecting its key") {
    withTable("events", "annotations", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, k INT, score INT) TBLPROPERTIES ($dataEvolutionOptions)")
      sql(
        s"CREATE TABLE annotations (id INT, k INT, weight INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition =
        """SELECT e.score + a.weight AS value
          |FROM events e JOIN annotations a ON e.k = a.k WHERE e.score > 0""".stripMargin
      createQueryTarget("value INT", definition)
      insertEvents("(1, 7, 10), (2, 8, 9), (3, 80, 900)")
      sql("INSERT INTO annotations VALUES (11, 7, 1), (12, 8, 2), (13, 80, 99)")

      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events", "annotations"))

      val initial = refresh()
      val oldCopies = sql("SELECT _ROW_ID FROM pose_mv WHERE value = 11").collect().toSet
      val stable = sql("SELECT _ROW_ID FROM pose_mv WHERE value = 999").head()
      assert(oldCopies.size == 2)

      sql("UPDATE events SET score = 20 WHERE id = 1")
      sql("UPDATE annotations SET weight = 2 WHERE id = 11")
      val updated = refresh()
      assert(updated.nextRowId() == initial.nextRowId().longValue() + 1L)
      val remaining = sql("SELECT _ROW_ID FROM pose_mv WHERE value = 11").collect().toSeq
      assert(remaining.size == 1 && oldCopies.contains(remaining.head))

      val beforeExchange = sql("SELECT _ROW_ID FROM pose_mv").collect().toSeq
      sql("UPDATE events SET score = 21 WHERE id = 1")
      sql("UPDATE annotations SET weight = 1 WHERE id = 11")
      val exchanged = refresh()
      assert(exchanged.id() == updated.id() + 1L)
      assert(exchanged.nextRowId() == updated.nextRowId())
      checkAnswer(sql("SELECT _ROW_ID FROM pose_mv"), beforeExchange)

      sql("UPDATE events SET k = 8 WHERE id = 1")
      val moved = refresh()
      assert(moved.nextRowId() == exchanged.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT value FROM pose_mv"), Seq(Row(11), Row(23), Row(999)))
      deleteWithDv(2)
      assert(refresh().nextRowId() == moved.nextRowId())
      checkAnswer(sql("SELECT _ROW_ID FROM pose_mv WHERE value = 999"), stable)
    }
  }

  test("refresh a hot-key join after appends and DV deletes on both sides") {
    withTable("events", "annotations", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, k INT) TBLPROPERTIES ($dataEvolutionOptions)")
      sql(s"CREATE TABLE annotations (id INT, k INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition =
        "SELECT e.id * 100 + a.id AS hot_pair FROM events e JOIN annotations a ON e.k = a.k"
      createQueryTarget("hot_pair INT", definition)
      sql("INSERT INTO events SELECT /*+ COALESCE(1) */ CAST(id AS INT), 7 FROM range(16)")
      sql("INSERT INTO annotations SELECT /*+ COALESCE(1) */ CAST(id AS INT), 7 FROM range(16)")

      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events", "annotations"))

      val initial = refresh()
      val stable = sql("SELECT hot_pair, _ROW_ID FROM pose_mv").collect().toSeq
      assert(stable.size == 256)
      insertEvents("(16, 7)")
      sql("INSERT INTO annotations VALUES (16, 7)")
      val updated = refresh()
      assert(updated.nextRowId() == initial.nextRowId().longValue() + 33L)
      checkAnswer(
        sql("SELECT hot_pair, _ROW_ID FROM pose_mv WHERE hot_pair < 1600 AND hot_pair % 100 < 16"),
        stable)
      assert(refresh().id() == updated.id())

      deleteWithDv(0)
      deleteWithDv(0, "annotations")
      assert(refresh().nextRowId() == updated.nextRowId())
      checkAnswer(
        sql("SELECT hot_pair, _ROW_ID FROM pose_mv WHERE hot_pair < 1600 AND hot_pair % 100 < 16"),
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
      createQueryTarget("k INT, event_id INT, annotation_id INT", definition)
      sql("INSERT INTO events SELECT /*+ COALESCE(1) */ CAST(id AS INT), 7 FROM range(16)")
      sql("INSERT INTO annotations SELECT /*+ COALESCE(1) */ CAST(id AS INT), 7 FROM range(16)")

      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events", "annotations"))
      def originalPairs =
        sql(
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
      createQueryTarget("event_id INT, annotation_id INT", definition)
      sql("INSERT INTO events SELECT /*+ COALESCE(1) */ CAST(id AS INT), 7 FROM range(260)")
      insertEvents("(1000, 7)")
      val source = table("events")
      val unaffected = deltaFiles(source, source.snapshotManager().latestSnapshot()).head.fileName()
      sql("INSERT INTO annotations VALUES (10, 7), (11, 7)")

      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events", "annotations"))
      def stableRows = sql("SELECT annotation_id, _ROW_ID FROM pose_mv WHERE event_id = 1000")
      val initial = refresh()
      val stable = stableRows.collect().toSeq
      val before = source.snapshotManager().latestSnapshot()
      sql("DELETE FROM events WHERE id < 260 AND id % 2 = 0")
      val after = source.snapshotManager().latestSnapshot()
      assert(deltaFiles(source, after).isEmpty && after.indexManifest() != before.indexManifest())
      val refreshed = withUnavailableDataFile(source, unaffected) {
        checkAnswer(
          sql(s"CALL paimon.sys.refresh_materialized_table(table => '$dbName0.pose_mv')"),
          Row(null))
        table("pose_mv").snapshotManager().latestSnapshot()
      }
      assert(refreshed.id() == initial.id() + 1L)
      assert(refreshed.nextRowId() == initial.nextRowId())
      assert(refresh().id() == refreshed.id())
      checkAnswer(stableRows, stable)
    }
  }

  test("probe each inner join side with only the other side's changed keys") {
    withTable("events", "annotations", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, k INT, value INT) TBLPROPERTIES ($dataEvolutionOptions)")
      sql(
        s"CREATE TABLE annotations (id INT, k INT, value INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition =
        """SELECT e.k, e.id AS event_id, a.id AS annotation_id, e.value + a.value AS total
          |FROM events e JOIN annotations a ON e.k = a.k""".stripMargin
      createQueryTarget("k INT, event_id INT, annotation_id INT, total INT", definition)
      insertEvents("(1, 1, 10)")
      insertEvents("(2, 2, 20)")
      insertEvents("(3, 1, 30)")
      val events = table("events")
      val leftCold = deltaFiles(events, events.snapshotManager().latestSnapshot()).head.fileName()
      sql("INSERT INTO annotations VALUES (11, 1, 100)")
      sql("INSERT INTO annotations VALUES (12, 2, 200)")
      sql("INSERT INTO annotations VALUES (13, 2, 300)")
      val annotations = table("annotations")
      val rightCold =
        deltaFiles(annotations, annotations.snapshotManager().latestSnapshot()).head.fileName()

      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events", "annotations"))
      def stablePairs =
        sql(
          "SELECT event_id, annotation_id, _ROW_ID FROM pose_mv WHERE event_id = 3 OR annotation_id = 13")
      val initial = refresh()
      val stable = stablePairs.collect().toSeq
      sql("UPDATE events SET value = 11 WHERE id = 1")
      sql("UPDATE annotations SET value = 201 WHERE id = 12")
      val refreshed = withUnavailableDataFile(events, leftCold) {
        withUnavailableDataFile(annotations, rightCold) {
          checkAnswer(
            sql(s"CALL paimon.sys.refresh_materialized_table(table => '$dbName0.pose_mv')"),
            Row(null))
          table("pose_mv").snapshotManager().latestSnapshot()
        }
      }
      assert(refreshed.id() == initial.id() + 1L)
      assert(refreshed.nextRowId() == initial.nextRowId().longValue() + 2L)
      assert(refresh().id() == refreshed.id())
      checkAnswer(stablePairs, stable)
    }
  }

  Seq("projected keys", "projected rows", "source row IDs").foreach {
    mode =>
      test(s"refresh only the changed tuples of a composite inner join using $mode") {
        withTable("events", "annotations", "pose_mv") {
          sql(
            s"CREATE TABLE events (id INT, k INT, tag INT, score INT) TBLPROPERTIES ($dataEvolutionOptions)")
          sql(
            s"CREATE TABLE annotations (id INT, k INT, tag INT, weight INT) TBLPROPERTIES ($dataEvolutionOptions)")
          val withKeys = mode == "projected keys"
          val selectKeys = if (withKeys) "e.k, e.tag, " else ""
          val targetKeys = mode match {
            case "projected keys" => "k INT, tag INT, "
            case "source row IDs" => "source_left_row_id BIGINT, source_right_row_id BIGINT, "
            case _ => ""
          }
          val definition =
            s"""SELECT ${selectKeys}e.id AS event_id, a.id AS annotation_id, e.score + a.weight AS total
               |FROM events e JOIN annotations a ON e.k = a.k AND a.tag <=> e.tag AND e.score > a.weight
               |""".stripMargin
          createQueryTarget(s"${targetKeys}event_id INT, annotation_id INT, total INT", definition)
          insertEvents("(1, 7, 1, 10), (2, 7, 1, 20)")
          insertEvents("(3, 7, 2, 50)")
          insertEvents("(4, 7, NULL, 40)")
          sql("INSERT INTO annotations VALUES (11, 7, 1, 15), (14, 7, 1, 35)")
          sql("INSERT INTO annotations VALUES (12, 7, 2, 30)")
          sql("INSERT INTO annotations VALUES (13, 7, NULL, 25)")

          def refresh(): Snapshot = checkQueryRefresh(
            if (withKeys) "*" else "event_id, annotation_id, total",
            definition,
            Seq("events", "annotations"))
          def stableRows = sql("SELECT event_id, _ROW_ID FROM pose_mv WHERE event_id IN (3, 4)")

          val initial = refresh()
          val stable = stableRows.collect().toSeq
          sql("UPDATE events SET score = 30 WHERE id = 1")
          sql("UPDATE annotations SET weight = 16 WHERE id = 11")
          val updated = refresh()
          assert(updated.nextRowId() == initial.nextRowId().longValue() + 2L)
          checkAnswer(stableRows, stable)

          sql("UPDATE events SET tag = NULL WHERE id = 1")
          val moved = refresh()
          checkAnswer(
            sql("SELECT event_id FROM pose_mv WHERE annotation_id = 13"),
            Seq(Row(1), Row(4)))
          deleteWithDv(2)
          assert(refresh().nextRowId() == moved.nextRowId())
          checkAnswer(
            sql("SELECT event_id, _ROW_ID FROM pose_mv WHERE event_id = 3"),
            stable.filter(_.getInt(0) == 3))
        }
      }
  }

  Seq("LEFT" -> "events e LEFT JOIN annotations a", "RIGHT" -> "annotations a RIGHT JOIN events e")
    .foreach {
      case (kind, from) =>
        test(s"refresh only changed retained rows in a $kind outer join with an unchanged peer") {
          withTable("events", "annotations", "pose_mv") {
            sql(
              s"CREATE TABLE events (id INT, k INT, value INT) TBLPROPERTIES ($dataEvolutionOptions)")
            sql(s"CREATE TABLE annotations (id INT, k INT) TBLPROPERTIES ($dataEvolutionOptions)")
            val definition = s"""SELECT e.k, e.id, a.id AS annotation_id, e.value
                                |FROM $from ON e.k = a.k""".stripMargin
            createQueryTarget("k INT, id INT, annotation_id INT, value INT", definition)
            insertEvents("(1, 7, 10), (2, NULL, 20)")
            val source = table("events")
            val cold = deltaFiles(source, source.snapshotManager().latestSnapshot()).head.fileName()
            insertEvents("(3, 7, 30), (4, 9, 40)")
            sql("INSERT INTO annotations VALUES (11, 7), (12, 7)")

            def refresh(): Snapshot =
              checkQueryRefresh("*", definition, Seq("events", "annotations"))
            def refreshWithoutCold(): Snapshot = {
              val published = withUnavailableDataFile(source, cold) {
                checkAnswer(
                  sql(s"CALL paimon.sys.refresh_materialized_table(table => '$dbName0.pose_mv')"),
                  Row(null))
                table("pose_mv").snapshotManager().latestSnapshot()
              }
              assert(refresh().id() == published.id())
              published
            }
            def stableRows =
              sql("SELECT id, annotation_id, _ROW_ID FROM pose_mv WHERE id IN (1, 2, 4)")
            val initial = refresh()
            val stable = stableRows.collect().toSeq

            sql("UPDATE events SET value = 31 WHERE id = 3")
            val updated = refreshWithoutCold()
            assert(updated.nextRowId() == initial.nextRowId().longValue() + 2L)
            sql("UPDATE events SET k = 9 WHERE id = 3")
            val moved = refreshWithoutCold()
            assert(moved.nextRowId() == updated.nextRowId().longValue() + 1L)
            checkAnswer(sql("SELECT k, annotation_id FROM pose_mv WHERE id = 3"), Row(9, null))
            deleteWithDv(3)
            assert(refreshWithoutCold().nextRowId() == moved.nextRowId())
            checkAnswer(stableRows, stable)
          }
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
      createQueryTarget("k INT, tag INT, event_id INT, annotation_id INT", definition)
      insertEvents("(1, 7, 1)")
      insertEvents("(2, 7, 2), (3, NULL, 8), (4, 7, NULL)")
      sql("INSERT INTO annotations VALUES (12, 7, 2), (13, NULL, 8), (14, 7, 9)")

      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events", "annotations"))
      def stableRows =
        sql("SELECT event_id, annotation_id, _ROW_ID FROM pose_mv WHERE tag IN (2, 8, 9)")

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
      createQueryTarget("k INT, tag INT, event_id INT, annotation_id INT, total INT", definition)
      val events = table("events")
      val cold = deltaFiles(events, events.snapshotManager().latestSnapshot()).head.fileName()
      insertEvents("(48, 7, NULL, 10)")
      sql("INSERT INTO annotations VALUES (48, 7, NULL, 20)")

      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events", "annotations"))
      def stablePairs =
        sql(
          "SELECT event_id, annotation_id, _ROW_ID FROM pose_mv WHERE event_id < 48 AND annotation_id < 48")
      val initial = refresh()
      val stable = stablePairs.collect().toSeq

      sql("UPDATE events SET value = 11 WHERE id = 48")
      sql("UPDATE annotations SET value = 21 WHERE id = 48")
      val (observed, splits) = refreshRowsAndSplits(Row(null))
      assert(observed > 0 && observed < 2000L, s"Refresh processed $observed output rows")
      assert(splits > 0 && splits < 20L, s"Refresh read $splits Paimon splits")
      val updated = refresh()
      assert(updated.id() == initial.id() + 1L)
      assert(updated.nextRowId() == initial.nextRowId().longValue() + 97L)
      checkAnswer(stablePairs, stable)

      sql("UPDATE events SET value = 12 WHERE id = 48")
      val pruned = withUnavailableDataFile(events, cold) {
        checkAnswer(
          sql(s"CALL paimon.sys.refresh_materialized_table(table => '$dbName0.pose_mv')"),
          Row(null))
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
      createQueryTarget("event_id INT, annotation_id INT", definition)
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
        sql("SELECT event_id, annotation_id, _ROW_ID FROM pose_mv WHERE event_id = 3").head()

      deleteWithDv(2)
      deleteWithDv(13, "annotations")
      val unmatched = refresh()
      assert(unmatched.nextRowId() == matched.nextRowId().longValue() + 2L)
      checkAnswer(
        sql("SELECT * FROM pose_mv"),
        Seq(Row(1, null), Row(null, 11), Row(3, 14), Row(4, null), Row(null, 12), Row(null, 15)))
      checkAnswer(
        sql("SELECT event_id, annotation_id, _ROW_ID FROM pose_mv WHERE event_id = 3"),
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
      createQueryTarget("id INT", definition)
      sql("INSERT INTO annotations VALUES (11, 8), (12, 99)")
      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events", "annotations"))
      val initial = refresh()
      val stable = sql("SELECT _ROW_ID FROM pose_mv WHERE id = 12").head()

      insertEvents("(1, 8), (2, 7)")
      val matched = refresh()
      assert(matched.nextRowId() == initial.nextRowId())
      checkAnswer(sql("SELECT id FROM pose_mv"), Row(12))
      deleteWithDv(1)
      assert(refresh().nextRowId() == matched.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT id FROM pose_mv"), Seq(Row(11), Row(12)))
      checkAnswer(sql("SELECT _ROW_ID FROM pose_mv WHERE id = 12"), stable)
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
      createQueryTarget("event_id INT, annotation_id INT", definition)
      sql("INSERT INTO events SELECT CAST(id AS INT), CAST(id AS INT), NULL FROM range(260)")
      insertEvents("(999, 999, NULL)")
      sql(
        "INSERT INTO annotations SELECT CAST(id + 1000 AS INT), CAST(id AS INT), NULL FROM range(130)")

      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events", "annotations"))
      val initial = refresh()
      val unaffected = sql("SELECT _ROW_ID FROM pose_mv WHERE event_id = 999").head()
      sql("UPDATE annotations SET k = k + 130")
      val moved = refresh()
      assert(moved.id() == initial.id() + 1L)
      assert(moved.nextRowId() == initial.nextRowId().longValue() + 260L)
      checkAnswer(sql("SELECT _ROW_ID FROM pose_mv WHERE event_id = 999"), unaffected)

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

  test("refresh a composite left anti join with a single stored join key") {
    withTable("events", "annotations", "pose_mv") {
      Seq("events", "annotations").foreach {
        name =>
          sql(s"CREATE TABLE $name (id INT, k INT, tag INT) TBLPROPERTIES ($dataEvolutionOptions)")
      }
      val from = "FROM events e LEFT ANTI JOIN annotations a ON e.k = a.k AND e.tag <=> a.tag"
      createQueryTarget("source_join_key INT, event_id INT", s"SELECT e.id AS event_id $from")
      insertEvents("(1, 7, 1), (2, 7, 2), (3, 7, NULL)")

      def refresh(): Snapshot =
        checkQueryRefresh(
          "*",
          s"SELECT e.k AS source_join_key, e.id AS event_id $from",
          Seq("events", "annotations"))

      val initial = refresh()
      val stable = sql("SELECT _ROW_ID FROM pose_mv WHERE event_id = 2").head()
      sql("INSERT INTO annotations VALUES (11, 7, 1)")
      val blocked = refresh()
      assert(blocked.nextRowId() == initial.nextRowId())
      sql("UPDATE annotations SET tag = NULL WHERE id = 11")
      val moved = refresh()
      assert(moved.nextRowId() == blocked.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT event_id FROM pose_mv"), Seq(Row(1), Row(2)))
      checkAnswer(sql("SELECT _ROW_ID FROM pose_mv WHERE event_id = 2"), stable)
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
      createQueryTarget("k INT, frame INT, score INT", definition)
      sql("INSERT INTO events SELECT CAST(id AS INT), 7, CAST(id AS INT), 10 FROM range(150)")
      sql("INSERT INTO annotations SELECT CAST(id AS INT), 7, CAST(id AS INT), 1 FROM range(150)")
      insertEvents("(999, 7, 999, 99)")
      sql("INSERT INTO annotations VALUES (999, 7, 999, 1)")

      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events", "annotations"))

      val initial = refresh()
      val stable = sql("SELECT _ROW_ID FROM pose_mv WHERE frame = 999").head()
      sql("UPDATE events SET value = 20 WHERE id < 150")
      val updated = refresh()
      assert(updated.nextRowId() == initial.nextRowId().longValue() + 150L)
      assert(updated.indexManifest() != initial.indexManifest())
      checkAnswer(sql("SELECT _ROW_ID FROM pose_mv WHERE frame = 999"), stable)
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
      createQueryTarget("k INT, score INT", definition)
      sql("INSERT INTO events SELECT CAST(id AS INT), CAST(id AS INT), 10 FROM range(150)")
      sql("INSERT INTO annotations SELECT CAST(id AS INT), 1 FROM range(150)")

      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events", "annotations"))
      def stableRows = sql("SELECT k, _ROW_ID FROM pose_mv WHERE k <> 0")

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
      createQueryTarget("value INT", definition)
      sql("INSERT INTO events SELECT CAST(id AS INT), CAST(id AS INT) FROM range(150)")
      insertEvents("(999, 999), (NULL, 1000)")

      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events", "annotations"))

      val initial = refresh()
      val stable = sql("SELECT value, _ROW_ID FROM pose_mv WHERE value >= 999").collect().toSeq
      sql("INSERT INTO annotations SELECT CAST(id AS INT) FROM range(150)")
      sql("INSERT INTO annotations VALUES (NULL)")
      val blocked = refresh()
      assert(blocked.nextRowId() == initial.nextRowId())
      checkAnswer(sql("SELECT value, _ROW_ID FROM pose_mv"), stable)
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
          createQueryTarget(target, definition)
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
          val stable = sql("SELECT id, _ROW_ID FROM pose_mv").collect().toSeq
          deleteWithDv(11, "annotations")
          val noChange = withUnavailableDataFile(source, hidden) {
            checkAnswer(
              sql(s"CALL paimon.sys.refresh_materialized_table(table => '$dbName0.pose_mv')"),
              Row(null))
            table("pose_mv").snapshotManager().latestSnapshot()
          }
          assert(noChange.id() == initial.id() + 1L)
          assert(noChange.nextRowId() == initial.nextRowId())
          assert(refresh().id() == noChange.id())
          checkAnswer(sql("SELECT id, _ROW_ID FROM pose_mv"), stable)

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
      createQueryTarget("value INT", definition)
      insertEvents("(1, 7, 10), (2, 8, 10), (3, 80, 999), (4, NULL, 5)")
      sql("INSERT INTO annotations VALUES (12, 9, 20), (13, 80, 800), (14, NULL, 5)")

      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events", "annotations"))

      val initial = refresh()
      val stable = sql("SELECT _ROW_ID FROM pose_mv").collect().toSeq
      sql("INSERT INTO annotations VALUES (11, 7, 100)")
      val matched = refresh()
      assert(matched.nextRowId() == initial.nextRowId())
      checkAnswer(sql("SELECT _ROW_ID FROM pose_mv"), stable)

      deleteWithDv(1)
      val unmatched = refresh()
      assert(unmatched.nextRowId() == matched.nextRowId().longValue() + 1L)
      checkAnswer(
        sql("SELECT value FROM pose_mv"),
        Seq(Row(5), Row(5), Row(10), Row(20), Row(100), Row(999)))

      val beforeMove = sql("SELECT _ROW_ID FROM pose_mv").collect().toSeq
      sql("UPDATE annotations SET k = NULL WHERE id = 12")
      assert(refresh().nextRowId() == unmatched.nextRowId())
      checkAnswer(sql("SELECT _ROW_ID FROM pose_mv"), beforeMove)
    }
  }

  test("refresh a UNION ALL with a non-equality inner join") {
    withTable("events", "annotations", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, k INT, score INT) TBLPROPERTIES ($dataEvolutionOptions)")
      sql(
        s"CREATE TABLE annotations (id INT, k INT, weight INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition =
        """SELECT score AS value FROM events WHERE k >= 80
          |UNION ALL
          |SELECT e.score + a.weight AS value FROM events e JOIN annotations a ON e.k < a.k""".stripMargin
      createQueryTarget("value INT", definition)
      insertEvents("(1, 1, 10), (2, 2, 5), (3, 80, 999)")
      sql("INSERT INTO annotations VALUES (11, 2, 5), (12, 3, 10)")

      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events", "annotations"))

      val initial = refresh()
      val stable = sql("SELECT _ROW_ID FROM pose_mv WHERE value = 999").head()
      sql("UPDATE events SET score = 20 WHERE id = 1")
      sql("UPDATE annotations SET weight = 11 WHERE id = 12")
      val both = refresh()
      assert(both.nextRowId() == initial.nextRowId().longValue() + 3L)

      sql("UPDATE annotations SET weight = 6 WHERE id = 11")
      val secondBranch = refresh()
      assert(secondBranch.nextRowId() == both.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT _ROW_ID FROM pose_mv WHERE value = 999"), stable)

      sql("UPDATE events SET score = 26 WHERE id = 3")
      val duplicate = refresh()
      checkAnswer(sql("SELECT value FROM pose_mv WHERE value = 26"), Seq(Row(26), Row(26)))
      deleteWithDv(3)
      assert(refresh().nextRowId() == duplicate.nextRowId())
      checkAnswer(sql("SELECT value FROM pose_mv WHERE value = 26"), Row(26))
    }
  }

  Seq(false, true).foreach {
    bitmap64 =>
      test(s"refresh large projected deletions with bitmap64=$bitmap64") {
        withTable("events", "annotations", "pose_mv") {
          val layout = "id INT, p INT, q INT, k INT, value INT, enabled BOOLEAN"
          Seq("events", "annotations").foreach {
            name => sql(s"CREATE TABLE $name ($layout) TBLPROPERTIES ($dataEvolutionOptions)")
          }
          val projection = "k, array(value, CAST(NULL AS INT)) AS readings, p, q"
          val definition = s"SELECT $projection FROM events WHERE enabled " +
            s"UNION ALL SELECT $projection FROM annotations WHERE enabled"
          sql(s"""
                 |CREATE TABLE pose_mv (k INT, readings ARRAY<INT>, p INT, q INT)
                 |PARTITIONED BY (q, p)
                 |TBLPROPERTIES (
                 |  $dataEvolutionOptions,
                 |  'file.format' = 'row',
                 |  'deletion-vectors.bitmap64' = '$bitmap64',
                 |  'materialized-table.definition-query' = '$definition')
                 |""".stripMargin)
          val input = "CAST(id AS INT), IF(id % 2 = 0, CAST(NULL AS INT), 1), " +
            "IF(id % 2 = 0, 7, 8), CAST(id % 150 AS INT), " +
            "IF(id % 5 = 0, CAST(NULL AS INT), CAST(id % 150 AS INT)), true"
          sql(s"INSERT INTO events SELECT $input FROM range(300)")
          sql(s"INSERT INTO annotations SELECT $input FROM range(150)")
          insertEvents(
            "(996, NULL, 8, 996, 99, true), (997, 1, 7, 997, NULL, true), " +
              "(998, NULL, 7, 998, 99, true), (999, 1, 8, 999, NULL, true)")

          def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events", "annotations"))

          val initial = refresh()
          val stable = sql("SELECT k, _ROW_ID FROM pose_mv WHERE k >= 996").collect().toSeq
          deleteWithDv(149)
          val small = refresh()
          assert(small.nextRowId() == initial.nextRowId())
          assert(small.indexManifest() != initial.indexManifest())

          sql("UPDATE events SET enabled = false WHERE id < 300")
          val deleted = refresh()
          assert(deleted.nextRowId() == small.nextRowId())
          assert(deleted.indexManifest() != small.indexManifest())
          checkAnswer(
            sql("SELECT count(*), count(DISTINCT k) FROM pose_mv WHERE k < 150"),
            Row(150L, 150L))
          checkAnswer(sql("SELECT k, _ROW_ID FROM pose_mv WHERE k >= 996"), stable)

          sql("UPDATE annotations SET value = coalesce(value, 0) + 1000 WHERE id < 150")
          val replaced = refresh()
          assert(replaced.nextRowId() == deleted.nextRowId().longValue() + 150L)
          assert(replaced.indexManifest() != deleted.indexManifest())
          checkAnswer(sql("SELECT k, _ROW_ID FROM pose_mv WHERE k >= 996"), stable)
          assert(refresh().id() == replaced.id())
        }
      }
  }

  test("refresh projected deletions spanning more than 128 target partitions") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (p INT, value INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition = "SELECT p, max(value) AS high FROM events GROUP BY p"
      sql(s"""
             |CREATE TABLE pose_mv (p INT, high INT) PARTITIONED BY (p)
             |TBLPROPERTIES (
             |  $dataEvolutionOptions,
             |  'file.format' = 'row',
             |  'write-max-writers-to-spill' = '1',
             |  'materialized-table.definition-query' = '$definition')
             |""".stripMargin)
      sql("INSERT INTO events SELECT CAST(id AS INT), 10 FROM range(129)")
      insertEvents("(999, 20)")

      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events"))

      val initial = refresh()
      val stable = sql("SELECT _ROW_ID FROM pose_mv WHERE p = 999").head()
      sql("UPDATE events SET value = 11 WHERE p < 129")
      val updated = refresh()
      assert(updated.nextRowId() == initial.nextRowId().longValue() + 129L)
      checkAnswer(sql("SELECT _ROW_ID FROM pose_mv WHERE p = 999"), stable)
    }
  }

  Seq(
    "SELECT id, explode_outer(items) AS value FROM events",
    "SELECT id, value FROM events LATERAL VIEW OUTER explode(items) e AS value").foreach {
    definition =>
      val syntax =
        if (definition.contains("LATERAL VIEW")) "LATERAL VIEW OUTER" else "explode_outer"
      test(s"incrementally refresh rows produced by $syntax") {
        withTable("events", "pose_mv") {
          sql(
            s"CREATE TABLE events (id INT, items ARRAY<INT>) TBLPROPERTIES ($dataEvolutionOptions)")
          createQueryTarget("id INT, value INT", definition)
          insertEvents("(1, array(1, 1, 2)), (2, CAST(array() AS ARRAY<INT>)), (3, NULL)")
          insertEvents("(4, array(99))")

          def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events"))

          val initial = refresh()
          val stable = sql("SELECT id, _ROW_ID FROM pose_mv WHERE value = 2 OR id <> 1")
            .collect()
            .toSeq
          sql("UPDATE events SET items = array(2, 3) WHERE id = 1")
          val changed = refresh()
          assert(changed.nextRowId() == initial.nextRowId().longValue() + 1L)
          checkAnswer(sql("SELECT id, _ROW_ID FROM pose_mv WHERE value = 2 OR id <> 1"), stable)

          deleteWithDv(1)
          assert(refresh().nextRowId() == changed.nextRowId())
          checkAnswer(
            sql("SELECT id, value FROM pose_mv"),
            Seq(Row(2, null), Row(3, null), Row(4, 99)))
        }
      }
  }

  Seq("variant_explode", "variant_explode_outer").foreach {
    function =>
      test(s"incrementally refresh rows produced by LATERAL $function") {
        withTable("events", "pose_mv") {
          sql(
            s"CREATE TABLE events (id INT, payload VARIANT) TBLPROPERTIES ($dataEvolutionOptions)")
          val lateral = if (function == "variant_explode") {
            s", LATERAL $function(e.payload) AS x"
          } else {
            s"INNER JOIN LATERAL $function(e.payload) AS x(position, key, value) ON TRUE"
          }
          val select = "SELECT e.id, x.key AS metric, CAST(x.value AS INT) AS reading FROM events e"
          val definition = s"$select $lateral"
          // Spark's regular lateral rewrite requires no join condition for a VARIANT input.
          val expected = s"$select, LATERAL $function(e.payload) AS x"
          createQueryTarget("id INT, metric STRING, reading INT", definition)
          insertEvents("""(1, parse_json('{"temperature":10,"load":20}')),
                         |(2, parse_json('[]')), (3, NULL), (4, parse_json('[99]'))""".stripMargin)

          def refresh(): Snapshot = checkQueryRefresh("*", expected, Seq("events"))
          def stableRows =
            sql("SELECT id, _ROW_ID FROM pose_mv WHERE id >= 3 OR metric = 'temperature'")

          val initial = refresh()
          if (function == "variant_explode_outer") {
            checkAnswer(
              sql("SELECT * FROM pose_mv WHERE id IN (2, 3)"),
              Seq(Row(2, null, null), Row(3, null, null)))
          } else {
            checkAnswer(sql("SELECT * FROM pose_mv WHERE id IN (2, 3)"), Seq.empty[Row])
          }
          val stable = stableRows.collect().toSeq
          sql(
            """UPDATE events SET payload = parse_json('{"temperature":10,"rpm":21}') WHERE id = 1""")
          val changed = refresh()
          assert(changed.nextRowId() == initial.nextRowId().longValue() + 1L)
          checkAnswer(stableRows, stable)

          sql("UPDATE events SET payload = parse_json('[30,30]') WHERE id = 2")
          val expanded = refresh()
          assert(expanded.nextRowId() == changed.nextRowId().longValue() + 2L)
          checkAnswer(sql("SELECT * FROM pose_mv WHERE id = 2"), Seq.fill(2)(Row(2, null, 30)))
          deleteWithDv(1)
          assert(refresh().nextRowId() == expanded.nextRowId())
          checkAnswer(stableRows, stable.filter(_.getInt(0) != 1))
        }
      }
  }

  test("incrementally refresh JSON_TUPLE in a lateral view") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, payload STRING) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition = "SELECT id, first, second FROM events " +
        "LATERAL VIEW json_tuple(payload, 'a', 'b') x AS first, second"
      createQueryTarget("id INT, first STRING, second STRING", definition)
      insertEvents("""(1, '{"a":"1","b":"2"}'), (2, '{"b":"3"}')""")

      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events"))

      val initial = refresh()
      val stable = sql("SELECT _ROW_ID FROM pose_mv WHERE id = 2").head()
      sql("""UPDATE events SET payload = '{"a":"4"}' WHERE id = 1""")
      assert(refresh().nextRowId() == initial.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT * FROM pose_mv WHERE id = 1"), Row(1, "4", null))
      checkAnswer(sql("SELECT _ROW_ID FROM pose_mv WHERE id = 2"), stable)
    }
  }

  test("incrementally refresh UNPIVOT as values enter and leave its NULL filter") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, x INT, y INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition =
        "SELECT id, metric, reading FROM events UNPIVOT (reading FOR metric IN (x, y))"
      createQueryTarget("id INT, metric STRING, reading INT", definition)
      insertEvents("(1, 4, NULL), (2, 3, 7)")

      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events"))

      val initial = refresh()
      val stable = sql("SELECT _ROW_ID FROM pose_mv WHERE id = 1 AND metric = 'x'").head()
      sql("UPDATE events SET y = 6 WHERE id = 1")
      val added = refresh()
      assert(added.nextRowId() == initial.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT _ROW_ID FROM pose_mv WHERE id = 1 AND metric = 'x'"), stable)
      sql("UPDATE events SET x = NULL WHERE id = 1")
      assert(refresh().nextRowId() == added.nextRowId())
      checkAnswer(sql("SELECT metric, reading FROM pose_mv WHERE id = 1"), Row("y", 6))
    }
  }

  test("incrementally refresh PIVOT when rows change cells or are removed") {
    withTable("events", "pose_mv") {
      sql(
        s"CREATE TABLE events (id INT, g INT, kind STRING, value INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition =
        """SELECT g, positive, negative
          |FROM (SELECT g, kind, value FROM events)
          |PIVOT (sum(value) FOR kind IN ('positive' AS positive, 'negative' AS negative))
          |""".stripMargin
      createQueryTarget("g INT, positive BIGINT, negative BIGINT", definition)
      insertEvents("(1, 7, 'positive', 4), (2, 7, 'negative', 10)")
      insertEvents("(3, 9, 'positive', 99)")

      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events"))

      val initial = refresh()
      val stable = sql("SELECT _ROW_ID FROM pose_mv WHERE g = 9").head()
      sql("UPDATE events SET kind = 'negative' WHERE id = 1")
      val moved = refresh()
      assert(moved.nextRowId() == initial.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT positive, negative FROM pose_mv WHERE g = 7"), Row(null, 14L))
      deleteWithDv(2)
      refresh()
      checkAnswer(sql("SELECT positive, negative FROM pose_mv WHERE g = 7"), Row(null, 4L))
      checkAnswer(sql("SELECT _ROW_ID FROM pose_mv WHERE g = 9"), stable)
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
      createQueryTarget("id INT, value INT, tag STRING", definition)
      insertEvents("(1, 7, 'stable')")
      sql("INSERT INTO annotations VALUES (2, 10, 'changed'), (3, 20, 'stable')")

      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events", "annotations"))

      val initial = refresh()
      val stable = sql("SELECT id, _ROW_ID FROM pose_mv WHERE id <> 2").collect().toSeq
      sql("UPDATE annotations SET value = 11 WHERE id = 2")
      val updated = refresh()
      assert(updated.nextRowId() == initial.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT id, _ROW_ID FROM pose_mv WHERE id <> 2"), stable)
    }
  }

  test("reject source metadata referenced inside a compound query projection") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT) TBLPROPERTIES ($dataEvolutionOptions)")
      createQueryTarget(
        "id INT",
        "SELECT id FROM (SELECT id, _ROW_ID AS source_id FROM events) e UNION ALL SELECT id FROM events")
      assertRefreshRejected("can use only physical source columns")
    }
  }

  test("refresh DISTINCT after DV deletes across source files") {
    withTable("events", "pose_mv") {
      sql(
        s"CREATE TABLE events (id INT, value INT, label STRING, enabled BOOLEAN) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition = "SELECT DISTINCT value, label FROM events WHERE enabled"
      createQueryTarget("value INT, label STRING", definition)
      insertEvents("(1, NULL, 'a', true), (2, 5, NULL, true), (3, 999, 'stable', true)")
      insertEvents("(4, NULL, 'a', true), (5, 5, NULL, false), (6, NULL, NULL, true)")

      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events"))

      val initial = refresh()
      val stable = sql("SELECT value, label, _ROW_ID FROM pose_mv").collect().toSeq
      deleteWithDv(1)
      val duplicate = refresh()
      assert(duplicate.nextRowId() == initial.nextRowId())
      checkAnswer(sql("SELECT value, label, _ROW_ID FROM pose_mv"), stable)

      deleteWithDv(4)
      val removed = refresh()
      assert(removed.nextRowId() == duplicate.nextRowId())
      checkAnswer(sql("SELECT * FROM pose_mv WHERE value IS NULL"), Row(null, null))

      sql("UPDATE events SET enabled = true WHERE id = 5")
      val enabled = refresh()
      assert(enabled.nextRowId() == removed.nextRowId())
      deleteWithDv(2)
      assert(refresh().nextRowId() == enabled.nextRowId())
      sql("UPDATE events SET value = 8 WHERE id = 5")
      val moved = refresh()
      assert(moved.nextRowId() == enabled.nextRowId().longValue() + 1L)
      checkAnswer(
        sql("SELECT value FROM pose_mv WHERE label IS NULL AND value IS NOT NULL"),
        Row(8))
    }
  }

  test("incrementally refresh scalar aggregates over a distinct subquery") {
    withTable("events", "pose_mv") {
      sql(
        s"CREATE TABLE events (id INT, value INT, tag STRING, enabled BOOLEAN) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition =
        """SELECT count(*) AS n, count(DISTINCT value) AS d, min(value) AS low
          |FROM (SELECT DISTINCT value, tag FROM events WHERE enabled) values_by_tag
          |""".stripMargin
      createQueryTarget("n BIGINT, d BIGINT, low INT", definition)
      insertEvents("(1, 10, 'same', true), (2, 10, 'same', true)")
      insertEvents("(3, 10, 'other', true), (4, NULL, 'unknown', true), (5, 30, 'stable', true)")

      def refresh(expected: Row): Snapshot = {
        val snapshot = checkQueryRefresh("*", definition, Seq("events"))
        assert(snapshot.refreshState().scalarAggregates().size() == 3)
        checkAnswer(sql("SELECT * FROM pose_mv"), expected)
        snapshot
      }

      val initial = refresh(Row(4L, 2L, 10))
      val stable = sql("SELECT _ROW_ID FROM pose_mv").head()
      deleteWithDv(1)
      val oneCopy = refresh(Row(4L, 2L, 10))
      assert(oneCopy.nextRowId() == initial.nextRowId())
      checkAnswer(sql("SELECT _ROW_ID FROM pose_mv"), stable)

      sql("UPDATE events SET enabled = false WHERE id = 2")
      refresh(Row(3L, 2L, 10))
      sql("UPDATE events SET value = 15 WHERE id = 3")
      refresh(Row(3L, 2L, 15))
    }
  }

  test("refresh DISTINCT over changed inner join pairs") {
    withTable("events", "annotations", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, k INT, score INT) TBLPROPERTIES ($dataEvolutionOptions)")
      sql(
        s"CREATE TABLE annotations (id INT, k INT, weight INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition =
        "SELECT DISTINCT e.score + a.weight AS value FROM events e JOIN annotations a ON e.k = a.k"
      createQueryTarget("value INT", definition)
      insertEvents("(1, 7, 10), (2, 7, 20), (3, 8, 100), (4, 9, 30)")
      sql("INSERT INTO annotations VALUES (11, 7, 1), (12, 7, 2), (13, 8, 99), (14, 9, -19)")

      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events", "annotations"))

      val initial = refresh()
      val original = sql("SELECT value, _ROW_ID FROM pose_mv").collect().toSeq
      insertEvents("(5, 7, 10)")
      sql("INSERT INTO annotations VALUES (15, 7, 1)")
      val existing = refresh()
      assert(existing.nextRowId() == initial.nextRowId())
      checkAnswer(sql("SELECT value, _ROW_ID FROM pose_mv"), original)

      deleteWithDv(1)
      sql("DELETE FROM events WHERE id = 5")
      val otherKey = refresh()
      assert(otherKey.nextRowId() == existing.nextRowId())
      checkAnswer(
        sql("SELECT value, _ROW_ID FROM pose_mv WHERE value IN (11, 12)"),
        original.filter(_.getInt(0) == 11))
      deleteWithDv(4)
      assert(refresh().nextRowId() == otherKey.nextRowId())
      checkAnswer(sql("SELECT value FROM pose_mv"), Seq(Row(21), Row(22), Row(199)))
    }
  }

  test("refresh UNION DISTINCT when copies move between inputs") {
    withTable("events", "annotations", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, value INT) TBLPROPERTIES ($dataEvolutionOptions)")
      sql(s"CREATE TABLE annotations (id INT, weight INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition = "SELECT value FROM events UNION DISTINCT SELECT weight FROM annotations"
      createQueryTarget("value INT", definition)
      insertEvents("(1, 7), (2, 999)")
      sql("INSERT INTO annotations VALUES (11, 7), (12, 9), (13, NULL)")

      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events", "annotations"))

      val initial = refresh()
      val seven = sql("SELECT _ROW_ID FROM pose_mv WHERE value = 7").head()
      val missing = sql("SELECT _ROW_ID FROM pose_mv WHERE value IS NULL").head()
      sql("UPDATE annotations SET weight = 8 WHERE id = 11")
      val oneCopy = refresh()
      assert(oneCopy.nextRowId() == initial.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT _ROW_ID FROM pose_mv WHERE value = 7"), seven)

      deleteWithDv(1)
      val removed = refresh()
      assert(removed.nextRowId() == oneCopy.nextRowId())
      insertEvents("(3, NULL)")
      sql("UPDATE annotations SET weight = 11 WHERE id = 13")
      val moved = refresh()
      assert(moved.nextRowId() == removed.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT _ROW_ID FROM pose_mv WHERE value IS NULL"), missing)

      sql("INSERT INTO annotations SELECT CAST(id AS INT), CAST(id AS INT) FROM range(100, 250)")
      val large = refresh()
      assert(large.nextRowId() == moved.nextRowId().longValue() + 150L)
      assert(refresh().id() == large.id())
    }
  }

  for (operator <- Seq("INTERSECT", "EXCEPT"); quantifier <- Seq("DISTINCT", "ALL")) {
    test(s"incrementally refresh $operator $quantifier with duplicate and NULL tuples") {
      withTable("events", "annotations", "pose_mv") {
        sql(
          s"CREATE TABLE events (id INT, value INT, label STRING) TBLPROPERTIES ($dataEvolutionOptions)")
        sql(
          s"CREATE TABLE annotations (id INT, weight INT, tag STRING) TBLPROPERTIES ($dataEvolutionOptions)")
        val definition =
          s"SELECT value, label FROM events $operator $quantifier SELECT weight, tag FROM annotations"
        createQueryTarget("value INT, label STRING", definition)
        insertEvents(
          "(1, 7, 'duplicate'), (2, 7, 'duplicate'), (3, 7, 'duplicate'), (4, NULL, 'missing'), " +
            "(5, NULL, 'missing'), (6, 8, 'left'), (7, 999, 'stable'), (8, 999, 'stable'), " +
            "(9, 1000, 'unmatched')")
        sql("""
              |INSERT INTO annotations SELECT /*+ COALESCE(1) */ * FROM VALUES
              |(11, 7, 'duplicate'), (12, 7, 'duplicate'), (13, NULL, 'missing'),
              |(14, 8, 'right'), (15, 999, 'stable')
              |""".stripMargin)

        val intersect = operator == "INTERSECT"
        val all = quantifier == "ALL"
        val copies = (intersect, all) match {
          case (true, true) => Seq(2L, 1L, 0L, 1L)
          case (true, false) => Seq(1L, 1L, 0L, 1L)
          case (false, true) => Seq(1L, 2L, 3L, 1L)
          case (false, false) => Seq(0L, 0L, 1L, 0L)
        }

        def refresh(round: Int): Snapshot = {
          val snapshot = checkQueryRefresh("*", definition, Seq("events", "annotations"))
          checkAnswer(sql("SELECT count(*) FROM pose_mv WHERE value = 7"), Row(copies(round)))
          snapshot
        }

        val initial = refresh(0)
        def stableRows = sql("SELECT value, _ROW_ID FROM pose_mv WHERE value >= 999")
        val stable = stableRows.collect().toSeq
        assert(stable.nonEmpty)
        val before = sql("SELECT _ROW_ID FROM pose_mv WHERE value = 7").collect().toSet

        deleteWithDv(11, "annotations")
        val oneRemoved = refresh(1)
        val after = sql("SELECT _ROW_ID FROM pose_mv WHERE value = 7").collect().toSet
        assert(after.intersect(before).size.toLong == math.min(copies(0), copies(1)))
        assert(
          oneRemoved.nextRowId() == initial.nextRowId().longValue() +
            math.max(copies(1) - copies(0), 0L))

        deleteWithDv(12, "annotations")
        refresh(2)
        sql("UPDATE events SET value = NULL, label = 'missing' WHERE id = 1")
        sql("UPDATE annotations SET weight = 7, tag = 'duplicate' WHERE id = 13")
        val bothChanged = refresh(3)
        checkAnswer(stableRows, stable)
        val nullCopies = if (intersect) 0L else if (all) 3L else 1L
        checkAnswer(sql("SELECT count(*) FROM pose_mv WHERE value IS NULL"), Row(nullCopies))
        assert(refresh(3).id() == bothChanged.id())
      }
    }
  }

  test("incrementally refresh scalar aggregates over INTERSECT ALL with many changed tuples") {
    withTable("events", "annotations", "pose_mv") {
      sql(
        s"CREATE TABLE events (id INT, value INT, label STRING) TBLPROPERTIES ($dataEvolutionOptions)")
      sql(
        s"CREATE TABLE annotations (id INT, weight INT, tag STRING) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition =
        """SELECT count(*) AS n, count(DISTINCT value) AS d, min(value) AS low
          |FROM (
          |  SELECT value, label FROM events INTERSECT ALL SELECT weight, tag FROM annotations
          |) tuples""".stripMargin
      createQueryTarget("n BIGINT, d BIGINT, low INT", definition)
      insertEvents("(1, 5, 'stable'), (2, 5, 'temporary'), (3, 999, 'stable')")
      sql("""
            |INSERT INTO annotations SELECT /*+ COALESCE(1) */ * FROM VALUES
            |(11, 5, 'stable'), (12, 5, 'temporary'), (13, 999, 'stable')
            |""".stripMargin)

      def refresh(expected: Row): Unit = {
        checkQueryRefresh("*", definition, Seq("events", "annotations"))
        checkAnswer(sql("SELECT * FROM pose_mv"), expected)
      }

      refresh(Row(3L, 2L, 5))
      deleteWithDv(12, "annotations")
      refresh(Row(2L, 2L, 5))
      sql("INSERT INTO events SELECT CAST(id AS INT), CAST(id AS INT), 'bulk' FROM range(100, 250)")
      sql(
        "INSERT INTO annotations SELECT CAST(id AS INT), CAST(id AS INT), 'bulk' FROM range(100, 250)")
      refresh(Row(152L, 152L, 5))

      val stable = sql("SELECT _ROW_ID FROM pose_mv").head()
      sql("UPDATE events SET label = 'no match' WHERE id = 2")
      refresh(Row(152L, 152L, 5))
      checkAnswer(sql("SELECT _ROW_ID FROM pose_mv"), stable)
    }
  }

  test("refresh INTERSECT ALL over UNION ALL when an unprojected tuple field changes") {
    withTable("events", "more_events", "annotations", "pose_mv") {
      Seq("events", "more_events", "annotations").foreach {
        name =>
          sql(
            s"CREATE TABLE $name (id INT, value INT, label STRING) TBLPROPERTIES ($dataEvolutionOptions)")
      }
      val definition =
        """SELECT value FROM (
          |  (TABLE events UNION ALL TABLE more_events) INTERSECT ALL TABLE annotations
          |) tuples""".stripMargin
      createQueryTarget("value INT", definition)
      insertEvents("(1, 7, 'first'), (2, 999, 'stable')")
      sql("INSERT INTO more_events VALUES (3, 8, 'old')")
      sql("INSERT INTO annotations VALUES (1, 7, 'first'), (2, 999, 'stable'), (3, 8, 'old')")

      def refresh(): Snapshot =
        checkQueryRefresh("*", definition, Seq("events", "more_events", "annotations"))

      val initial = refresh()
      val stable = sql("SELECT _ROW_ID FROM pose_mv WHERE value = 999").head()
      sql("UPDATE more_events SET label = 'new' WHERE id = 3")
      assert(refresh().nextRowId() == initial.nextRowId())
      checkAnswer(sql("SELECT value FROM pose_mv"), Seq(Row(7), Row(999)))
      sql("UPDATE annotations SET label = 'new' WHERE id = 3")
      assert(refresh().nextRowId() == initial.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT _ROW_ID FROM pose_mv WHERE value = 999"), stable)
    }
  }

  Seq("LEFT OUTER", "RIGHT OUTER", "FULL OUTER", "LEFT SEMI", "LEFT ANTI").foreach {
    kind =>
      test(s"refresh a $kind join as matches appear and disappear") {
        withTable("events", "annotations", "pose_mv") {
          sql(s"CREATE TABLE events (id INT, k INT, tag INT) TBLPROPERTIES ($dataEvolutionOptions)")
          sql(
            s"CREATE TABLE annotations (id INT, k INT, tag INT) TBLPROPERTIES ($dataEvolutionOptions)")
          val oneSide = kind == "LEFT SEMI" || kind == "LEFT ANTI"
          val left = "e.id AS event"
          val columns = if (oneSide) left else s"$left, a.id AS annotation"
          val target =
            if (oneSide) "source_join_key INT, event INT"
            else "source_join_key INT, event INT, annotation INT"
          val from = s"FROM events e $kind JOIN annotations a ON e.k = a.k AND e.tag = a.tag"
          createQueryTarget(target, s"SELECT $columns $from")
          insertEvents("(10, 7, 1), (11, 7, 2), (12, NULL, 1), (13, 80, 1)")
          val key = kind match {
            case "RIGHT OUTER" => "a.k"
            case "FULL OUTER" => "coalesce(e.k, a.k)"
            case _ => "e.k"
          }
          val fields =
            if (oneSide) "source_join_key, event" else "source_join_key, event, annotation"

          def refresh(): Snapshot =
            checkQueryRefresh(fields, s"SELECT $key, $columns $from", Seq("events", "annotations"))

          refresh()
          sql("INSERT INTO annotations VALUES (20, 7, 1), (21, NULL, 1), (22, 9, 1)")
          refresh()
          sql("UPDATE annotations SET tag = 2 WHERE id = 20")
          refresh()
          sql("DELETE FROM annotations WHERE id = 20")
          refresh()
        }
      }
  }

  test("append grouped counts and sums without a projected row count") {
    withTable("events", "pose_mv") {
      sql(
        s"CREATE TABLE events (id INT, g INT, value INT, enabled BOOLEAN) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition = """SELECT g, count(value) FILTER (WHERE enabled) AS n,
                         |sum(value) FILTER (WHERE enabled) AS total
                         |FROM events WHERE id > 0 GROUP BY g""".stripMargin
      createQueryTarget("g INT, n BIGINT, total BIGINT", definition)
      sql("""INSERT INTO events SELECT /*+ COALESCE(1) */ CAST(id AS INT), 7, 10, true
            |FROM range(100, 1124)""".stripMargin)
      val source = table("events")
      val cold = deltaFiles(source, source.snapshotManager().latestSnapshot()).head.fileName()
      insertEvents("(6, 99, 15, true), (7, NULL, 2, true)")

      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events"))
      val initial = refresh()
      val stable = sql("SELECT _ROW_ID FROM pose_mv WHERE g = 99").head()
      insertEvents(
        "(3, 7, 5, true), (4, 8, NULL, true), (5, NULL, 7, true), (8, 99, NULL, true), (-1, 77, 9, true)")
      val head = source.snapshotManager().latestSnapshot()
      val observed = withUnavailableDataFile(source, cold)(refreshOutputRows(Row(head.id())))
      assert(observed > 0 && observed < 500L, s"Refresh processed $observed output rows")
      val appended = refresh()
      assert(appended.id() == initial.id() + 1L)
      assert(appended.nextRowId() == initial.nextRowId().longValue() + 3L)
      checkAnswer(
        sql("SELECT * FROM pose_mv"),
        Seq(Row(7, 1025L, 10245L), Row(8, 0L, null), Row(null, 2L, 9L), Row(99, 1L, 15L)))
      checkAnswer(sql("SELECT _ROW_ID FROM pose_mv WHERE g = 99"), stable)

      deleteWithDv(4)
      val deleted = refresh()
      assert(deleted.id() == appended.id() + 1L)
      assert(deleted.nextRowId() == appended.nextRowId())
      checkAnswer(sql("SELECT * FROM pose_mv WHERE g = 8"), Seq.empty[Row])
    }
  }

  test("append grouped extrema without projected counts or sums") {
    withTable("events", "pose_mv") {
      sql(
        s"CREATE TABLE events (id INT, g INT, value INT, enabled BOOLEAN) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition =
        """SELECT g, min(value) FILTER (WHERE enabled) AS lo,
          |max(value) FILTER (WHERE enabled) AS hi FROM events GROUP BY g""".stripMargin
      createQueryTarget("g INT, lo INT, hi INT", definition)
      sql("""INSERT INTO events SELECT /*+ COALESCE(1) */ CAST(id AS INT), 7, 10, true
            |FROM range(100, 1124)""".stripMargin)
      val source = table("events")
      val cold = deltaFiles(source, source.snapshotManager().latestSnapshot()).head.fileName()
      insertEvents("(6, 99, 15, true), (7, NULL, 2, true)")

      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events"))
      val initial = refresh()
      val stable = sql("SELECT _ROW_ID FROM pose_mv WHERE g = 99").head()
      insertEvents(
        "(3, 7, 5, true), (4, 7, 20, true), (8, 7, 100, false), (9, 99, NULL, true), " +
          "(10, 8, NULL, true), (11, NULL, 9, true)")
      val head = source.snapshotManager().latestSnapshot()
      val observed = withUnavailableDataFile(source, cold)(refreshOutputRows(Row(head.id())))
      assert(observed > 0 && observed < 500L, s"Refresh processed $observed output rows")
      val appended = refresh()
      assert(appended.id() == initial.id() + 1L)
      assert(appended.nextRowId() == initial.nextRowId().longValue() + 3L)
      checkAnswer(
        sql("SELECT * FROM pose_mv"),
        Seq(Row(7, 5, 20), Row(8, null, null), Row(null, 2, 9), Row(99, 15, 15)))
      checkAnswer(sql("SELECT _ROW_ID FROM pose_mv WHERE g = 99"), stable)

      deleteWithDv(3)
      val replaced = refresh()
      assert(replaced.id() == appended.id() + 1L)
      checkAnswer(sql("SELECT lo, hi FROM pose_mv WHERE g = 7"), Row(10, 20))

      deleteWithDv(10)
      val removed = refresh()
      assert(removed.id() == replaced.id() + 1L)
      assert(removed.nextRowId() == replaced.nextRowId())
      checkAnswer(sql("SELECT * FROM pose_mv WHERE g = 8"), Seq.empty[Row])
    }
  }

  test("prune unchanged averages before recomputing groups with hidden state and keys") {
    withTable("events", "pose_mv") {
      sql(
        s"CREATE TABLE events (id INT, g INT, value INT, marker INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition = "SELECT avg(value) AS mean FROM events GROUP BY g HAVING count(marker) >= 2"
      createQueryTarget("mean DOUBLE", definition)
      insertEvents("(1, 7, 30, 1)")
      val source = table("events")
      val cold = deltaFiles(source, source.snapshotManager().latestSnapshot()).head.fileName()
      insertEvents("(2, 7, 10, 1), (3, 7, 20, NULL)")
      insertEvents("(4, 9, 100, 1), (5, 9, 100, 1)")

      val initial = checkQueryRefresh("*", definition, Seq("events"))
      val stable = sql("SELECT _ROW_ID FROM pose_mv WHERE mean = 20").head()
      sql("""UPDATE events SET value = CASE id WHEN 2 THEN 11 WHEN 3 THEN 19 ELSE 102 END
            |WHERE id IN (2, 3, 4)""".stripMargin)
      val updated = checkQueryRefreshWithoutFile("events", cold, definition)
      assert(updated.id() == initial.id() + 1L)
      assert(updated.nextRowId() == initial.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT mean FROM pose_mv"), Seq(Row(20.0), Row(101.0)))
      checkAnswer(sql("SELECT _ROW_ID FROM pose_mv WHERE mean = 20"), stable)

      sql("UPDATE events SET marker = NULL WHERE id = 2")
      val suppressed = checkQueryRefresh("*", definition, Seq("events"))
      assert(suppressed.id() == updated.id() + 1L)
      assert(suppressed.nextRowId() == updated.nextRowId())
      checkAnswer(sql("SELECT mean FROM pose_mv"), Row(101.0))
    }
  }

  test("refresh grouped counts without opening untouched files in a hot group") {
    withTable("events", "pose_mv") {
      sql(
        s"CREATE TABLE events (id INT, g INT, value INT, enabled BOOLEAN) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition = """SELECT g, count(*) AS n, count(value) FILTER (WHERE enabled) AS n_values
                         |FROM events GROUP BY g""".stripMargin
      createQueryTarget("g INT, n BIGINT, n_values BIGINT", definition)
      sql("""INSERT INTO events SELECT /*+ COALESCE(1) */ CAST(id AS INT), 7, CAST(id AS INT), true
            |FROM range(1, 17)""".stripMargin)
      val source = table("events")
      val hotFile = deltaFiles(source, source.snapshotManager().latestSnapshot()).head.fileName()
      insertEvents(
        "(20, 7, 20, false), (21, 7, NULL, true), (22, 9, NULL, true), (23, NULL, 23, true), (24, 7, NULL, true)")
      insertEvents("(99, 99, 0, true)")
      val initial = checkQueryRefresh("*", definition, Seq("events"))
      def refreshHot(): Snapshot = checkQueryRefreshWithoutFile("events", hotFile, definition)

      sql("UPDATE events SET enabled = true WHERE id = 20")
      val updated = refreshHot()
      assert(updated.nextRowId() == initial.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT n, n_values FROM pose_mv WHERE g = 7"), Row(19L, 17L))

      sql("UPDATE events SET g = NULL WHERE id = 21")
      val moved = refreshHot()
      assert(moved.nextRowId() == updated.nextRowId().longValue() + 2L)
      checkAnswer(sql("SELECT n, n_values FROM pose_mv WHERE g IS NULL"), Row(2L, 1L))

      deleteWithDv(22)
      val deleted = refreshHot()
      assert(deleted.nextRowId() == moved.nextRowId())
      checkAnswer(sql("SELECT n FROM pose_mv WHERE g = 9"), Seq.empty[Row])

      val stable = sql("SELECT g, _ROW_ID FROM pose_mv").collect().toSeq
      sql("UPDATE events SET g = CASE WHEN id = 21 THEN 7 ELSE NULL END WHERE id IN (21, 24)")
      val swapped = refreshHot()
      assert(swapped.id() == deleted.id() + 1L)
      assert(swapped.nextRowId() == deleted.nextRowId())
      checkAnswer(sql("SELECT g, _ROW_ID FROM pose_mv"), stable)
    }
  }

  test("refresh a grouped average without a projected sum") {
    withTable("events", "pose_mv") {
      sql(
        s"CREATE TABLE events (id INT, g INT, value INT, enabled BOOLEAN) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition =
        """SELECT g, count(*) AS rows, count(value) FILTER (WHERE enabled) AS n,
          | avg(value) FILTER (WHERE enabled) AS mean FROM events GROUP BY g""".stripMargin
      createQueryTarget("g INT, rows BIGINT, n BIGINT, mean DOUBLE", definition)
      sql("""INSERT INTO events SELECT /*+ COALESCE(1) */ CAST(id AS INT), 7,
            | CASE WHEN id % 2 = 0 THEN -20 ELSE 7 END, true FROM range(100, 614)""".stripMargin)
      val source = table("events")
      val cold = deltaFiles(source, source.snapshotManager().latestSnapshot()).head.fileName()
      insertEvents("(3, 7, -57, true), (4, NULL, NULL, true)")
      val initial = checkQueryRefresh("*", definition, Seq("events"))
      def withoutCold(): Snapshot = checkQueryRefreshWithoutFile("events", cold, definition)
      // Multiplying this stored average by its count produces -3397.9999999999995.
      checkAnswer(sql("SELECT mean FROM pose_mv WHERE g = 7"), Row(-3398.0 / 515.0))

      sql("UPDATE events SET value = 9 WHERE id = 3")
      val head = source.snapshotManager().latestSnapshot()
      val observed = withUnavailableDataFile(source, cold)(refreshOutputRows(Row(head.id())))
      assert(observed > 0 && observed < 500L, s"Refresh processed $observed output rows")
      val updated = checkQueryRefresh("*", definition, Seq("events"))
      assert(updated.id() == initial.id() + 1L)
      assert(updated.nextRowId() == initial.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT n, mean FROM pose_mv WHERE g = 7"), Row(515L, -3332.0 / 515.0))

      sql("UPDATE events SET value = 5 WHERE id = 4")
      val filled = withoutCold()
      assert(filled.nextRowId() == updated.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT n, mean FROM pose_mv WHERE g IS NULL"), Row(1L, 5.0))

      deleteWithDv(3)
      val deleted = withoutCold()
      assert(deleted.nextRowId() == filled.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT n, mean FROM pose_mv WHERE g = 7"), Row(514L, -6.5))
    }
  }

  test("use an unfiltered non-null count as group presence for an average") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, g INT, value INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition = """SELECT g, count(coalesce(value, 0)) AS n,
                         | avg(coalesce(value, 0)) AS mean FROM events GROUP BY g""".stripMargin
      createQueryTarget("g INT, n BIGINT, mean DOUBLE", definition)
      insertEvents("(1, 7, NULL)")
      val source = table("events")
      val cold = deltaFiles(source, source.snapshotManager().latestSnapshot()).head.fileName()
      insertEvents("(2, 7, -5), (3, 7, 1)")
      val initial = checkQueryRefresh("*", definition, Seq("events"))

      sql("UPDATE events SET value = 6 WHERE id = 2")
      val updated = checkQueryRefreshWithoutFile("events", cold, definition)
      assert(updated.id() == initial.id() + 1L)
      assert(updated.nextRowId() == initial.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT * FROM pose_mv"), Row(7, 3L, 7.0 / 3.0))
    }
  }

  test("advance grouped sums and averages from the projected counts and sum") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, g INT, value INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition =
        """SELECT g, count(*) AS n, count(value) AS n_values,
          |sum(value) AS total, avg(value) AS mean FROM events GROUP BY g""".stripMargin
      createQueryTarget("g INT, n BIGINT, n_values BIGINT, total BIGINT, mean DOUBLE", definition)
      insertEvents("(1, 7, -2147483648)")
      val source = table("events")
      val hotFile = deltaFiles(source, source.snapshotManager().latestSnapshot()).head.fileName()
      insertEvents("(2, 7, 2147483647), (3, 9, 8), (4, 9, NULL), (5, 9, NULL)")
      val initial = checkQueryRefresh("*", definition, Seq("events"))
      def refreshHot(): Snapshot = checkQueryRefreshWithoutFile("events", hotFile, definition)

      sql("UPDATE events SET value = -1 WHERE id = 2")
      val updated = refreshHot()
      assert(updated.nextRowId() == initial.nextRowId().longValue() + 1L)
      checkAnswer(
        sql("SELECT * FROM pose_mv WHERE g = 7"),
        Row(7, 2L, 2L, -2147483649L, -1073741824.5))

      sql("UPDATE events SET g = 9 WHERE id = 2")
      val moved = refreshHot()
      assert(moved.nextRowId() == updated.nextRowId().longValue() + 2L)
      checkAnswer(sql("SELECT * FROM pose_mv WHERE g = 9"), Row(9, 4L, 2L, 7L, 3.5))

      deleteWithDv(3)
      refreshHot()
      deleteWithDv(2)
      refreshHot()
      checkAnswer(sql("SELECT * FROM pose_mv WHERE g = 9"), Row(9, 2L, 0L, null, null))
    }
  }

  test("apply filtered numeric deltas with a computed grouping key") {
    withTable("events", "pose_mv") {
      sql(
        s"CREATE TABLE events (id INT, g INT, value INT, enabled BOOLEAN) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition = """SELECT g + 1 AS g, count(*) AS n,
                         |count(value * 2) FILTER (WHERE enabled) AS n_values,
                         |sum(value * 2) FILTER (WHERE enabled) AS total,
                         |avg(value * 2) FILTER (WHERE enabled) AS mean
                         |FROM events GROUP BY g + 1""".stripMargin
      createQueryTarget("g INT, n BIGINT, n_values BIGINT, total BIGINT, mean DOUBLE", definition)
      insertEvents("(1, 7, 5, true)")
      val source = table("events")
      val sameGroup = deltaFiles(source, source.snapshotManager().latestSnapshot()).head.fileName()
      insertEvents("(2, 7, 3, true), (3, 7, 2, false)")
      val initial = checkQueryRefresh("*", definition, Seq("events"))
      sql("UPDATE events SET enabled = NULL WHERE id = 2")
      val updated = checkQueryRefreshWithoutFile("events", sameGroup, definition)
      assert(updated.nextRowId() == initial.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT * FROM pose_mv"), Row(8, 3L, 1L, 10L, 10.0))
    }
  }

  test("apply a distributed batch of grouped count and sum deltas") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, g INT, value INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition =
        "SELECT g, count(*) AS n, count(value) AS n_values, sum(value) AS total FROM events GROUP BY g"
      createQueryTarget("g INT, n BIGINT, n_values BIGINT, total BIGINT", definition)
      sql("INSERT INTO events SELECT CAST(id AS INT), CAST(id AS INT), 2 FROM range(150)")
      insertEvents("(999, 999, 999)")

      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events"))
      val initial = refresh()
      val stable = sql("SELECT _ROW_ID FROM pose_mv WHERE g = 999").head()
      sql("INSERT INTO events SELECT CAST(id + 200 AS INT), CAST(id AS INT), 3 FROM range(151)")
      val updated = refresh()
      assert(updated.nextRowId() == initial.nextRowId().longValue() + 151L)
      checkAnswer(
        sql("SELECT * FROM pose_mv WHERE g IN (149, 150)"),
        Seq(Row(149, 2L, 2L, 5L), Row(150, 1L, 1L, 3L)))
      checkAnswer(sql("SELECT _ROW_ID FROM pose_mv WHERE g = 999"), stable)
    }
  }

  test("incrementally refresh changed GROUP BY groups and HAVING") {
    withTable("events", "pose_mv") {
      sql(
        s"CREATE TABLE events (id INT, g STRING, k INT, score INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition =
        """SELECT upper(g) AS grp, k, count(*) AS n, sum(score) AS total,
          |avg(score) AS mean, min(score) AS smallest, max(score) AS largest,
          |count(DISTINCT score) AS distinct_scores
          |FROM events GROUP BY upper(g), k HAVING count(*) >= 2""".stripMargin
      createQueryTarget(
        "grp STRING, k INT, n BIGINT, total BIGINT, mean DOUBLE, smallest INT, largest INT, distinct_scores BIGINT",
        definition)
      insertEvents("(10, 'a', 7, 2), (11, 'A', 7, 3)")
      insertEvents("(12, NULL, 7, 4), (13, NULL, 7, NULL)")
      insertEvents("(14, 'stable', 8, 90), (15, 'stable', 8, 91)")

      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events"))

      val initial = refresh()
      val stable = sql("SELECT _ROW_ID FROM pose_mv WHERE grp = 'STABLE'").collect().toSeq
      sql("UPDATE events SET score = 13 WHERE id = 10")
      val updated = refresh()
      assert(updated.nextRowId() == initial.nextRowId().longValue() + 1L)
      sql("UPDATE events SET g = NULL WHERE id = 11")
      val moved = refresh()
      assert(moved.nextRowId() == updated.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT n FROM pose_mv WHERE grp IS NULL"), Row(3L))
      sql("DELETE FROM events WHERE id IN (11, 12)")
      val deleted = refresh()
      assert(deleted.nextRowId() == moved.nextRowId())
      checkAnswer(sql("SELECT _ROW_ID FROM pose_mv"), stable)
    }
  }

  Seq(
    "TIMESTAMP" -> DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(9),
    "TIMESTAMP_NTZ" -> DataTypes.TIMESTAMP(9)).foreach {
    case (sparkType, sourceType) =>
      test(s"incrementally refresh groups by $sparkType at Spark precision") {
        withTable("events", "pose_mv") {
          withSQLConf("spark.sql.session.timeZone" -> "Asia/Shanghai") {
            createTimestampEvents(sourceType)
            val definition = "SELECT captured_at, count(*) AS n, sum(value) AS total " +
              "FROM events GROUP BY captured_at"
            createQueryTarget(s"captured_at $sparkType, n BIGINT, total BIGINT", definition)

            def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events"))

            val initial = refresh()
            checkAnswer(sql("SELECT n, total FROM pose_mv"), Seq(Row(2L, 30L), Row(1L, 90L)))
            val stable = sql("SELECT _ROW_ID FROM pose_mv WHERE total = 90").head()
            deleteWithDv(1)
            val deleted = refresh()
            assert(deleted.nextRowId() == initial.nextRowId().longValue() + 1L)
            checkAnswer(sql("SELECT n, total FROM pose_mv"), Seq(Row(1L, 20L), Row(1L, 90L)))
            checkAnswer(sql("SELECT _ROW_ID FROM pose_mv WHERE total = 90"), stable)
          }
        }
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
      createQueryTarget("id INT, label INT", definition)

      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events", "annotations"))

      val initial = refresh()
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(1, 10), Row(2, 10), Row(3, 20)))
      val stable = sql("SELECT _ROW_ID FROM pose_mv WHERE id = 3").head()
      deleteWithDv(10, "annotations")
      val refreshed = refresh()
      assert(refreshed.nextRowId() == initial.nextRowId().longValue() + 2L)
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(1, null), Row(2, null), Row(3, 20)))
      checkAnswer(sql("SELECT _ROW_ID FROM pose_mv WHERE id = 3"), stable)
    }
  }

  test("retain distinct timestamps when another nanosecond copy survives") {
    withTable("events", "pose_mv") {
      createTimestampEvents(DataTypes.TIMESTAMP(9))
      val definition = "SELECT DISTINCT captured_at FROM events"
      createQueryTarget("captured_at TIMESTAMP_NTZ", definition)

      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events"))

      val initial = refresh()
      val stable = sql("SELECT _ROW_ID FROM pose_mv").collect().toSeq
      assert(stable.size == 2)
      deleteWithDv(1)
      val oneCopy = refresh()
      assert(oneCopy.id() == initial.id() + 1L)
      assert(oneCopy.nextRowId() == initial.nextRowId())
      checkAnswer(sql("SELECT _ROW_ID FROM pose_mv"), stable)
      sql("DELETE FROM events WHERE id = 2")
      assert(refresh().nextRowId() == oneCopy.nextRowId())
    }
  }

  test("retain scalar timestamp extrema while a nanosecond copy survives") {
    withTable("events", "pose_mv") {
      createTimestampEvents(DataTypes.TIMESTAMP(9))
      val definition = "SELECT min(captured_at) AS minimum, max(captured_at) AS maximum, " +
        "count(DISTINCT captured_at) AS n FROM events"
      createQueryTarget("minimum TIMESTAMP_NTZ, maximum TIMESTAMP_NTZ, n BIGINT", definition)

      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events"))

      val initial = refresh()
      val stable = sql("SELECT _ROW_ID FROM pose_mv").head()
      deleteWithDv(1)
      val oneCopy = refresh()
      assert(oneCopy.id() == initial.id() + 1L)
      assert(oneCopy.nextRowId() == initial.nextRowId())
      checkAnswer(sql("SELECT _ROW_ID FROM pose_mv"), stable)
      sql("DELETE FROM events WHERE id = 2")
      assert(refresh().nextRowId() == oneCopy.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT n, minimum = maximum FROM pose_mv"), Row(1L, true))
    }
  }

  test("incrementally refresh grouping sets with real and subtotal NULL keys") {
    withTable("events", "pose_mv") {
      sql(
        s"CREATE TABLE events (id INT, g STRING, k INT, value INT, unused INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition =
        """SELECT g, k, grouping_id(g, k) AS level, count(*) AS n, sum(value) AS total
          |FROM events GROUP BY GROUPING SETS ((g, k), (g), ())
          |""".stripMargin
      createQueryTarget("g STRING, k INT, level BIGINT, n BIGINT, total BIGINT", definition)
      insertEvents("(1, 'a', NULL, 10, 0), (2, 'a', NULL, 20, 0)")
      insertEvents("(3, NULL, 7, 5, 0)")
      insertEvents("(4, 'stable', NULL, 100, 0)")

      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events"))
      def stableRows = sql("SELECT level, _ROW_ID FROM pose_mv WHERE g = 'stable'")

      val initial = refresh()
      assert(!initial.refreshState().scalarAggregates().isEmpty)
      val stable = stableRows.collect().toSeq
      checkAnswer(
        sql("SELECT level, total FROM pose_mv WHERE g = 'a' AND k IS NULL"),
        Seq(Row(0L, 30L), Row(1L, 30L)))
      sql("UPDATE events SET unused = 1 WHERE id = 1")
      assert(refresh().nextRowId() == initial.nextRowId())

      sql("UPDATE events SET g = NULL, k = 7 WHERE id = 1")
      refresh()
      checkAnswer(sql("SELECT n, total FROM pose_mv WHERE g IS NULL AND k = 7"), Row(2L, 15L))
      checkAnswer(stableRows, stable)

      deleteWithDv(2)
      refresh()
      checkAnswer(sql("SELECT n, total FROM pose_mv WHERE level = 3"), Row(3L, 115L))
      checkAnswer(stableRows, stable)
      sql("TRUNCATE TABLE events")
      refresh()
    }
  }

  test("reuse ROLLUP total state without opening an unchanged group file") {
    withTable("events", "pose_mv") {
      sql(
        s"CREATE TABLE events (id INT, g STRING, value INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition =
        """SELECT g, grouping_id(g) AS level, sum(value) AS total, avg(value) AS mean
          |FROM events GROUP BY ROLLUP(g) HAVING count(*) >= 2""".stripMargin
      createQueryTarget("g STRING, level BIGINT, total BIGINT, mean DOUBLE", definition)
      insertEvents("(1, 'changed', 10), (2, 'changed', 20)")
      insertEvents("(3, 'stable', 100), (4, 'stable', 50)")
      val source = table("events")
      val unrelatedFile =
        deltaFiles(source, source.snapshotManager().latestSnapshot()).head.fileName()

      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events"))
      def stableRow = sql("SELECT _ROW_ID FROM pose_mv WHERE g = 'stable'")

      val initial = refresh()
      assert(!initial.refreshState().scalarAggregates().isEmpty)
      val stable = stableRow.head()
      sql("UPDATE events SET value = 11 WHERE id = 1")
      val head = source.snapshotManager().latestSnapshot()
      val refreshed = withUnavailableDataFile(source, unrelatedFile) {
        checkAnswer(
          sql(s"CALL paimon.sys.refresh_materialized_table(table => '$dbName0.pose_mv')"),
          Row(head.id()))
        table("pose_mv").snapshotManager().latestSnapshot()
      }
      assert(refreshed.id() == initial.id() + 1L)
      assert(refreshed.nextRowId() == initial.nextRowId().longValue() + 2L)
      assert(refresh().id() == refreshed.id())
      checkAnswer(sql("SELECT total, mean FROM pose_mv WHERE level = 1"), Row(181L, 45.25d))
      checkAnswer(stableRow, stable)

      deleteWithDv(1)
      val afterDelete = refresh()
      assert(afterDelete.nextRowId() == refreshed.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT g, total FROM pose_mv"), Seq(Row(null, 170L), Row("stable", 150L)))
      checkAnswer(stableRow, stable)
    }
  }

  test("prune unchanged input for multiple GROUPING SETS detail levels") {
    withTable("events", "pose_mv") {
      sql(
        s"CREATE TABLE events (id INT, g INT, k INT, value INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition = """SELECT g, k, grouping_id(g, k) AS gid, count(*) AS n, sum(value) AS total
                         |FROM events GROUP BY GROUPING SETS ((g, k), (g), ())""".stripMargin
      createQueryTarget("g INT, k INT, gid BIGINT, n BIGINT, total BIGINT", definition)
      insertEvents("(1, 7, 1, 10), (2, 7, 2, 20)")
      insertEvents("(3, 99, 1, 30)")
      val source = table("events")
      val cold = deltaFiles(source, source.snapshotManager().latestSnapshot()).head.fileName()
      val initial = checkQueryRefresh("*", definition, Seq("events"))
      val stable = sql("SELECT gid, _ROW_ID FROM pose_mv WHERE g = 99").collect().toSeq
      assert(!initial.refreshState().scalarAggregates().isEmpty)

      sql("UPDATE events SET value = 12 WHERE id = 1")
      val updated = checkQueryRefreshWithoutFile("events", cold, definition)
      assert(updated.nextRowId() == initial.nextRowId().longValue() + 3L)
      checkAnswer(sql("SELECT total FROM pose_mv WHERE gid = 3"), Row(62L))
      checkAnswer(sql("SELECT gid, _ROW_ID FROM pose_mv WHERE g = 99"), stable)
    }
  }

  test("reconcile identical CUBE detail and total copies when the source empties") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, g INT, value INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition =
        "SELECT count(*) AS n, count(DISTINCT value) AS d, min(value) AS low FROM events GROUP BY CUBE(g)"
      createQueryTarget("n BIGINT, d BIGINT, low INT", definition)

      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events"))

      val initial = refresh()
      assert(!initial.refreshState().scalarAggregates().isEmpty)
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq.empty[Row])
      insertEvents("(1, NULL, 7), (2, NULL, 7)")
      val populated = refresh()
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq.fill(2)(Row(2L, 1L, 7)))

      deleteWithDv(1)
      val oneCopy = refresh()
      assert(oneCopy.nextRowId() == populated.nextRowId().longValue() + 2L)
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq.fill(2)(Row(1L, 1L, 7)))
      sql("TRUNCATE TABLE events")
      val empty = refresh()
      assert(empty.nextRowId() == oneCopy.nextRowId())
      assert(empty.refreshState().scalarAggregates().get(0).count() == 0L)
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq.empty[Row])
    }
  }

  test("refresh many changed GROUP BY keys without rewriting identical results") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, k INT, score INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition = "SELECT k, max(score) AS high FROM events GROUP BY k"
      createQueryTarget("k INT, high INT", definition)
      sql("""
            |INSERT INTO events
            |SELECT CAST(id AS INT), CAST(id % 150 AS INT), IF(id < 150, 10, 20)
            |FROM range(300)
            |""".stripMargin)

      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events"))

      val initial = refresh()
      val stable = sql("SELECT k, _ROW_ID FROM pose_mv WHERE k <> 0").collect().toSeq
      assert(stable.size == 149)
      sql("UPDATE events SET score = CASE WHEN k = 0 THEN 30 ELSE 11 END WHERE id < 150")
      val updated = refresh()
      assert(updated.nextRowId() == initial.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT high FROM pose_mv WHERE k = 0"), Row(30))
      checkAnswer(sql("SELECT k, _ROW_ID FROM pose_mv WHERE k <> 0"), stable)

      val allRows = sql("SELECT k, _ROW_ID FROM pose_mv").collect().toSeq
      sql("UPDATE events SET score = 12 WHERE id < 150 AND k <> 0")
      val unchanged = refresh()
      assert(unchanged.id() == updated.id() + 1L)
      assert(unchanged.nextRowId() == updated.nextRowId())
      checkAnswer(sql("SELECT k, _ROW_ID FROM pose_mv"), allRows)
    }
  }

  test("prune unrelated composite groups and target partitions during refresh") {
    withTable("events", "pose_mv") {
      sql(
        s"CREATE TABLE events (id INT, g INT, h INT, value INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition = "SELECT g, h, max(value) AS high FROM events GROUP BY g, h"
      sql(s"""CREATE TABLE pose_mv (g INT, h INT, high INT) PARTITIONED BY (g, h)
             |TBLPROPERTIES ($dataEvolutionOptions, 'file.format' = 'row',
             |'materialized-table.definition-query' = '$definition')""".stripMargin)
      insertEvents("(1, 1, 1, 10), (2, 2, NULL, 20)")
      insertEvents("(3, 2, 1, 30)")
      val source = table("events")
      val target = table("pose_mv")
      val sourceFile = deltaFiles(source, source.snapshotManager().latestSnapshot()).head.fileName()
      val initial = checkQueryRefresh("*", definition, Seq("events"))
      val stable = sql("SELECT _ROW_ID FROM pose_mv WHERE g = 2 AND h = 1").head()
      val targetFile = target
        .newReadBuilder()
        .newScan()
        .plan()
        .splits()
        .asScala
        .collectFirst {
          case split: DataSplit
              if split.partition().getInt(0) == 2 && !split.partition().isNullAt(1) &&
                split.partition().getInt(1) == 1 =>
            split.dataFiles().get(0).fileName()
        }
        .get

      sql("UPDATE events SET value = value + 2 WHERE id IN (1, 2)")
      val refreshed = withUnavailableDataFile(source, sourceFile) {
        withUnavailableDataFile(target, targetFile) {
          val head = source.snapshotManager().latestSnapshot()
          checkAnswer(
            sql(s"CALL paimon.sys.refresh_materialized_table(table => '$dbName0.pose_mv')"),
            Row(head.id()))
          target.snapshotManager().latestSnapshot()
        }
      }
      assert(refreshed.nextRowId() == initial.nextRowId().longValue() + 2L)
      assert(checkQueryRefresh("*", definition, Seq("events")).id() == refreshed.id())
      checkAnswer(sql("SELECT _ROW_ID FROM pose_mv WHERE g = 2 AND h = 1"), stable)
    }
  }

  test("prune irrelevant files in filtered distinct and extremum probes") {
    withTable("events", "pose_mv") {
      sql(
        s"CREATE TABLE events (id INT, value INT, enabled BOOLEAN) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition = """SELECT count(DISTINCT value) FILTER (WHERE enabled) AS n,
                         |min(value) FILTER (WHERE enabled) AS low FROM events""".stripMargin
      createQueryTarget("n BIGINT, low INT", definition)
      insertEvents("(1, 10, true), (2, 11, false)")
      insertEvents("(3, 10, true), (4, 9, false)")
      insertEvents("(5, 999, true)")
      val source = table("events")
      val cold = deltaFiles(source, source.snapshotManager().latestSnapshot()).head.fileName()
      val initial = checkQueryRefresh("*", definition, Seq("events"))

      deleteWithDv(1)
      val retained = checkQueryRefreshWithoutFile("events", cold, definition)
      assert(retained.nextRowId() == initial.nextRowId())
      checkAnswer(sql("SELECT * FROM pose_mv"), Row(2L, 10))

      sql("UPDATE events SET value = 12 WHERE id = 3")
      val replaced = checkQueryRefreshWithoutFile("events", cold, definition)
      assert(replaced.nextRowId() == retained.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT * FROM pose_mv"), Row(2L, 12))
    }
  }

  test("prune unrelated tuples when probing changed COUNT DISTINCT keys") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, g INT, h INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition = "SELECT count(DISTINCT g, h) AS n FROM events"
      createQueryTarget("n BIGINT", definition)
      insertEvents("(1, 1, 1), (2, 2, 2), (4, 9, 9)")
      insertEvents("(3, 2, 1)")
      val source = table("events")
      val unrelated = deltaFiles(source, source.snapshotManager().latestSnapshot()).head.fileName()
      val initial = checkQueryRefresh("*", definition, Seq("events"))
      sql("DELETE FROM events WHERE id IN (1, 2)")
      val updated = checkQueryRefreshWithoutFile("events", unrelated, definition)
      assert(updated.nextRowId() == initial.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT n FROM pose_mv"), Row(2L))
    }
  }

  test("incrementally refresh scalar aggregates over GROUP BY and HAVING") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, g INT, score INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition =
        """WITH totals AS (
          |  SELECT sum(score) AS total FROM events GROUP BY g HAVING count(*) >= 2
          |)
          |SELECT count(*) AS n, count(DISTINCT total) AS d, min(total) AS low FROM totals
          |""".stripMargin
      createQueryTarget("n BIGINT, d BIGINT, low BIGINT", definition)
      insertEvents("(1, 7, 4), (2, 7, 6)")
      insertEvents("(3, NULL, 3), (4, NULL, 7)")
      insertEvents("(5, 80, 15), (6, 80, 15)")

      def refresh(expected: Row): Snapshot = {
        val current = checkQueryRefresh("*", definition, Seq("events"))
        checkAnswer(sql("SELECT * FROM pose_mv"), expected)
        assert(current.refreshState().scalarAggregates().size() == 3)
        current
      }

      val initial = refresh(Row(3L, 2L, 10L))
      val stable = sql("SELECT _ROW_ID FROM pose_mv").head()
      sql("UPDATE events SET score = 10 - score WHERE id IN (1, 2)")
      assert(refresh(Row(3L, 2L, 10L)).nextRowId() == initial.nextRowId())
      checkAnswer(sql("SELECT _ROW_ID FROM pose_mv"), stable)

      sql("UPDATE events SET g = NULL WHERE id = 2")
      refresh(Row(2L, 2L, 14L))
      deleteWithDv(3)
      refresh(Row(2L, 2L, 11L))
      sql("DELETE FROM events WHERE id = 4")
      refresh(Row(1L, 1L, 30L))
    }
  }

  test("refresh aggregate groups spanning several join keys") {
    withTable("events", "annotations", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, k INT, score INT) TBLPROPERTIES ($dataEvolutionOptions)")
      sql(
        s"CREATE TABLE annotations (id INT, k INT, region STRING) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition =
        """SELECT a.region, sum(e.score) AS total, count(*) AS n
          |FROM events e JOIN annotations a ON e.k = a.k GROUP BY a.region""".stripMargin
      createQueryTarget("region STRING, total BIGINT, n BIGINT", definition)
      insertEvents("(10, 7, 10), (11, 7, 20)")
      insertEvents("(12, 9, 5)")
      insertEvents("(13, 80, 300)")
      sql("INSERT INTO annotations VALUES (20, 7, 'west')")
      sql("INSERT INTO annotations VALUES (21, 9, 'west')")
      sql("INSERT INTO annotations VALUES (22, 80, 'stable')")

      def refresh(): Snapshot =
        checkQueryRefresh("*", definition, Seq("events", "annotations"))

      val initial = refresh()
      val stable = sql("SELECT _ROW_ID FROM pose_mv WHERE region = 'stable'").collect().toSeq
      sql("UPDATE events SET score = 11 WHERE id = 10")
      val updated = refresh()
      assert(updated.nextRowId() == initial.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT total FROM pose_mv WHERE region = 'west'"), Row(36L))
      sql("UPDATE annotations SET region = 'east' WHERE id = 20")
      refresh()
      sql("DELETE FROM annotations WHERE id = 20")
      refresh()
      checkAnswer(sql("SELECT _ROW_ID FROM pose_mv WHERE region = 'stable'"), stable)
    }
  }

  test("refresh aggregate groups over a CTE chain with three join inputs") {
    withTable("events", "annotations", "regions", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, k INT, score INT) TBLPROPERTIES ($dataEvolutionOptions)")
      sql(s"CREATE TABLE annotations (id INT, k INT, r INT) TBLPROPERTIES ($dataEvolutionOptions)")
      sql(s"CREATE TABLE regions (r INT, name STRING) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition =
        """WITH eligible AS (SELECT k, score FROM events WHERE score > 0),
          | matched AS (
          |  SELECT e.score, a.r FROM eligible e JOIN annotations a ON e.k = a.k
          | )
          |SELECT r.name, count(*) AS n, sum(m.score) AS total
          |FROM matched m JOIN regions r ON m.r = r.r GROUP BY r.name""".stripMargin
      createQueryTarget("name STRING, n BIGINT, total BIGINT", definition)
      insertEvents("(1, 7, 10), (2, 7, -1)")
      insertEvents("(3, 9, 20)")
      insertEvents("(4, 80, 300)")
      sql("INSERT INTO annotations VALUES (10, 7, 100)")
      sql("INSERT INTO annotations VALUES (11, 9, 200)")
      sql("INSERT INTO annotations VALUES (12, 80, 300)")
      sql("INSERT INTO regions VALUES (100, 'west')")
      sql("INSERT INTO regions VALUES (200, 'west')")
      sql("INSERT INTO regions VALUES (300, 'stable')")

      def refresh(): Snapshot =
        checkQueryRefresh("*", definition, Seq("events", "annotations", "regions"))

      val first = refresh()
      val stable = sql("SELECT _ROW_ID FROM pose_mv WHERE name = 'stable'").collect().toSeq
      sql("UPDATE events SET score = 17 WHERE id = 1")
      val updated = refresh()
      assert(updated.nextRowId() == first.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT total FROM pose_mv WHERE name = 'west'"), Row(37L))
      sql("UPDATE annotations SET r = 100 WHERE id = 11")
      sql("UPDATE regions SET name = 'east' WHERE r = 100")
      val moved = refresh()
      assert(moved.nextRowId() == updated.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT name, total FROM pose_mv WHERE name <> 'stable'"), Row("east", 37L))
      sql("DELETE FROM annotations WHERE id = 10")
      refresh()
      checkAnswer(sql("SELECT _ROW_ID FROM pose_mv WHERE name = 'stable'"), stable)
    }
  }

  test("find changed aggregate groups when only the second UNION ALL branch changes") {
    withTable("events", "annotations", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, k INT, score INT) TBLPROPERTIES ($dataEvolutionOptions)")
      sql(
        s"CREATE TABLE annotations (id INT, k INT, score INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition =
        """WITH combined AS (
          | SELECT k, score FROM events UNION ALL SELECT k, score FROM annotations
          |)
          |SELECT k, count(*) AS n, sum(score) AS total FROM combined GROUP BY k""".stripMargin
      createQueryTarget("k INT, n BIGINT, total BIGINT", definition)
      insertEvents("(1, 7, 10), (2, 80, 50)")
      sql("INSERT INTO annotations VALUES (10, 7, 10)")
      val first = checkQueryRefresh("*", definition, Seq("events", "annotations"))
      val stable = sql("SELECT _ROW_ID FROM pose_mv WHERE k = 80").collect().toSeq

      sql("UPDATE annotations SET score = 20 WHERE id = 10")
      val refreshed = checkQueryRefresh("*", definition, Seq("events", "annotations"))
      assert(refreshed.nextRowId() == first.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT n, total FROM pose_mv WHERE k = 7"), Row(2L, 30L))
      checkAnswer(sql("SELECT _ROW_ID FROM pose_mv WHERE k = 80"), stable)
    }
  }

  Seq(
    "EXISTS (SELECT 1 FROM annotations a WHERE a.k = e.k AND a.enabled)",
    "NOT EXISTS (SELECT 1 FROM annotations a WHERE a.k = e.k AND a.enabled)",
    "e.k IN (SELECT k FROM annotations WHERE enabled)"
  ).foreach {
    predicate =>
      test(s"refresh a rewritten predicate subquery $predicate") {
        withTable("events", "annotations", "pose_mv") {
          sql(s"CREATE TABLE events (id INT, k INT) TBLPROPERTIES ($dataEvolutionOptions)")
          sql(
            s"CREATE TABLE annotations (id INT, k INT, enabled BOOLEAN) TBLPROPERTIES ($dataEvolutionOptions)")
          val definition = s"SELECT e.id, e.k FROM events e WHERE $predicate"
          createQueryTarget("id INT, k INT", definition)
          insertEvents("(1, 7), (2, 9), (3, 80), (4, 81), (5, NULL)")
          sql("INSERT INTO annotations VALUES (10, 7, true)")
          sql("INSERT INTO annotations VALUES (11, 9, false)")
          sql("INSERT INTO annotations VALUES (12, 80, true)")
          sql("INSERT INTO annotations VALUES (13, NULL, true)")

          def refresh(): Snapshot =
            checkQueryRefresh("*", definition, Seq("events", "annotations"))

          refresh()
          val stable =
            sql("SELECT _ROW_ID FROM pose_mv WHERE k IN (80, 81)").collect().toSeq
          assert(stable.size == 1)
          sql("UPDATE annotations SET enabled = true WHERE id = 11")
          refresh()
          sql("DELETE FROM annotations WHERE id = 10")
          refresh()
          checkAnswer(sql("SELECT _ROW_ID FROM pose_mv WHERE k IN (80, 81)"), stable)
        }
      }
  }

  test("incrementally refresh NOT IN as the first and last right NULL change") {
    withTable("events", "annotations", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, k INT) TBLPROPERTIES ($dataEvolutionOptions)")
      sql(s"CREATE TABLE annotations (id INT, k INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition = "SELECT id, k FROM events WHERE k NOT IN (SELECT k FROM annotations)"
      createQueryTarget("id INT, k INT", definition)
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

      val stable = sql("SELECT _ROW_ID FROM pose_mv WHERE id = 4").head()
      sql("UPDATE annotations SET k = 9 WHERE id = 10")
      assert(refresh().nextRowId() == restored.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT _ROW_ID FROM pose_mv WHERE id = 4"), stable)
    }
  }

  test("incrementally refresh NOT IN for empty inputs and duplicate right keys") {
    withTable("events", "annotations", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, k INT) TBLPROPERTIES ($dataEvolutionOptions)")
      sql(
        s"CREATE TABLE annotations (id INT, k INT, enabled BOOLEAN) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition =
        "SELECT id, k FROM events WHERE k NOT IN (SELECT k FROM annotations WHERE enabled)"
      createQueryTarget("id INT, k INT", definition)
      insertEvents("(1, 7), (2, 9), (3, NULL), (4, 80), (5, 99), (6, 7)")

      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events", "annotations"))

      val initial = refresh()
      val stable = sql("SELECT id, _ROW_ID FROM pose_mv WHERE id IN (2, 4)").collect().toSeq
      sql(
        "INSERT INTO annotations VALUES (11, 7, true), (12, 7, true), (13, 99, true), (14, NULL, false)")
      val nonempty = refresh()
      assert(nonempty.nextRowId() == initial.nextRowId())
      checkAnswer(sql("SELECT id, _ROW_ID FROM pose_mv"), stable)

      deleteWithDv(11, "annotations")
      val oneCopy = refresh()
      assert(oneCopy.nextRowId() == nonempty.nextRowId())
      checkAnswer(sql("SELECT id, _ROW_ID FROM pose_mv"), stable)
      deleteWithDv(12, "annotations")
      val noCopies = refresh()
      assert(noCopies.nextRowId() == oneCopy.nextRowId().longValue() + 2L)
      checkAnswer(sql("SELECT id, _ROW_ID FROM pose_mv WHERE id IN (2, 4)"), stable)

      sql("UPDATE events SET k = 99 WHERE id = 2")
      val leftChanged = refresh()
      assert(leftChanged.nextRowId() == noCopies.nextRowId())
      val remaining = sql("SELECT id, _ROW_ID FROM pose_mv").collect().toSeq
      sql("UPDATE annotations SET enabled = false WHERE id = 13")
      val empty = refresh()
      assert(empty.nextRowId() == leftChanged.nextRowId().longValue() + 3L)
      checkAnswer(sql("SELECT id, _ROW_ID FROM pose_mv WHERE id IN (1, 4, 6)"), remaining)
    }
  }

  test("clear a partitioned NOT IN target without reading source or target rows") {
    withTable("events", "annotations", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, k INT, p INT) TBLPROPERTIES ($dataEvolutionOptions)")
      sql(s"CREATE TABLE annotations (id INT, k INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition = "SELECT id, k, p FROM events WHERE k NOT IN (SELECT k FROM annotations)"
      sql(s"""CREATE TABLE pose_mv (id INT, k INT, p INT) PARTITIONED BY (p)
             |TBLPROPERTIES ($dataEvolutionOptions, 'file.format' = 'row',
             |'materialized-table.definition-query' = '$definition')""".stripMargin)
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
          checkAnswer(
            sql(s"CALL paimon.sys.refresh_materialized_table(table => '$dbName0.pose_mv')"),
            Row(null))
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
      createQueryTarget("id INT, k INT", definition)
      insertEvents("(1, NULL), (2, 8)")
      sql("INSERT INTO kept_rows VALUES (99, 99)")

      def refresh(): Snapshot =
        checkQueryRefresh("*", definition, Seq("events", "annotations", "kept_rows"))
      def keptRow = sql("SELECT _ROW_ID FROM pose_mv WHERE id = 99")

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
      createQueryTarget("id INT, k INT", definition)
      insertEvents("(1, 7), (2, 300), (3, NULL), (4, 999)")
      sql("INSERT INTO annotations SELECT CAST(id AS INT), CAST(id AS INT) FROM range(256)")
      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events", "annotations"))
      def stableRow = sql("SELECT _ROW_ID FROM pose_mv WHERE id = 4")
      val initial = refresh()
      val stable = stableRow.head()

      sql("UPDATE events SET k = CASE WHEN id = 1 THEN 400 ELSE 16 END WHERE id IN (1, 2)")
      withSQLConf(
        "spark.sql.autoBroadcastJoinThreshold" -> "-1",
        "spark.sql.adaptive.autoBroadcastJoinThreshold" -> "-1",
        "spark.sql.maxBroadcastTableSize" -> "1k") {
        checkAnswer(
          sql(s"CALL paimon.sys.refresh_materialized_table(table => '$dbName0.pose_mv')"),
          Row(null))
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
      createQueryTarget("id INT, k INT", definition)
      insertEvents("(1, 7), (2, 7)")
      val source = table("events")
      val hidden = deltaFiles(source, source.snapshotManager().latestSnapshot()).head.fileName()
      insertEvents("(3, 99), (4, NULL)")
      sql("INSERT INTO annotations SELECT /*+ COALESCE(1) */ * FROM VALUES (10, 7), (11, 8)")
      sql("INSERT INTO annotations SELECT /*+ COALESCE(1) */ * FROM VALUES (12, 7), (13, 9)")
      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events", "annotations"))
      val initial = refresh()
      val stable = sql("SELECT _ROW_ID FROM pose_mv WHERE id = 3").head()

      deleteWithDv(10, "annotations")
      val same = withUnavailableDataFile(source, hidden) {
        checkAnswer(
          sql(s"CALL paimon.sys.refresh_materialized_table(table => '$dbName0.pose_mv')"),
          Row(null))
        table("pose_mv").snapshotManager().latestSnapshot()
      }
      assert(same.id() == initial.id() + 1L)
      assert(same.nextRowId() == initial.nextRowId())
      assert(refresh().id() == same.id())

      deleteWithDv(12, "annotations")
      val unblocked = refresh()
      assert(unblocked.nextRowId() == same.nextRowId().longValue() + 2L)
      checkAnswer(sql("SELECT id FROM pose_mv"), Seq(Row(1), Row(2), Row(3)))
      checkAnswer(sql("SELECT _ROW_ID FROM pose_mv WHERE id = 3"), stable)
    }
  }

  test("refresh NOT IN across wide right input transitions") {
    withTable("events", "annotations", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, k INT) TBLPROPERTIES ($dataEvolutionOptions)")
      sql(s"CREATE TABLE annotations (id INT, k INT) TBLPROPERTIES ($dataEvolutionOptions)")
      sql("INSERT INTO events SELECT CAST(id AS INT), CAST(id AS INT) FROM range(300)")
      insertEvents("(998, NULL), (999, 999)")
      val definition = "SELECT id, k FROM events WHERE k NOT IN (SELECT k FROM annotations)"
      createQueryTarget("id INT, k INT", definition)

      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events", "annotations"))
      def unmatchedRowId: Row = sql("SELECT _ROW_ID FROM pose_mv WHERE id = 999").head()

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
        checkAnswer(
          sql(s"CALL paimon.sys.refresh_materialized_table(table => '$dbName0.pose_mv')"),
          Row(null))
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
      createQueryTarget("id INT, k INT", definition)

      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events", "annotations"))

      val initial = refresh()
      val stable = sql("SELECT _ROW_ID FROM pose_mv WHERE id = 999").head()
      sql("UPDATE annotations SET k = CASE WHEN id = 0 THEN 300 ELSE k END")
      sql("UPDATE events SET k = 1 WHERE id = 301")
      val changedRight = refresh()
      assert(changedRight.nextRowId() == initial.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(0, 0), Row(999, 999)))

      sql("UPDATE annotations SET k = 0 WHERE id = 0")
      sql("UPDATE events SET k = id")
      val changedLeft = refresh()
      assert(changedLeft.nextRowId() == changedRight.nextRowId().longValue() + 3L)
      checkAnswer(sql("SELECT _ROW_ID FROM pose_mv WHERE id = 999"), stable)
    }
  }

  test("prune files in large gaps between fragmented DV changes") {
    withTable("events", "annotations", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, value INT) TBLPROPERTIES ($dataEvolutionOptions)")
      sql(s"CREATE TABLE annotations (id INT, value INT) TBLPROPERTIES ($dataEvolutionOptions)")
      insertEvents("(0, 0), (1, 1), (2, 2)")
      sql("""INSERT INTO events SELECT /*+ COALESCE(1) */ CAST(id AS INT), CAST(id AS INT)
            |FROM range(1000, 1512)""".stripMargin)
      val source = table("events")
      val unrelatedFile =
        deltaFiles(source, source.snapshotManager().latestSnapshot()).head.fileName()
      sql("""INSERT INTO events SELECT /*+ COALESCE(1) */ CAST(id AS INT), CAST(id AS INT)
            |FROM range(10, 268)""".stripMargin)
      val definition = "SELECT id, value FROM events UNION ALL SELECT id, value FROM annotations"
      createQueryTarget("id INT, value INT", definition)
      val initial = checkQueryRefresh("*", definition, Seq("events", "annotations"))
      val stable = sql("SELECT id, _ROW_ID FROM pose_mv WHERE id >= 1000").collect().toSeq

      // The DV changes cover 130 ranges. The gap after IDs 0 and 1 spans an untouched file.
      sql("DELETE FROM events WHERE id IN (0, 1) OR (id BETWEEN 10 AND 267 AND id % 2 = 0)")
      assert(deltaFiles(source, source.snapshotManager().latestSnapshot()).isEmpty)
      val refreshed = withUnavailableDataFile(source, unrelatedFile) {
        checkAnswer(
          sql(s"CALL paimon.sys.refresh_materialized_table(table => '$dbName0.pose_mv')"),
          Row(null))
        table("pose_mv").snapshotManager().latestSnapshot()
      }
      assert(refreshed.id() == initial.id() + 1L)
      assert(refreshed.nextRowId() == initial.nextRowId())
      assert(
        checkQueryRefresh("*", definition, Seq("events", "annotations")).id() == refreshed.id())
      checkAnswer(sql("SELECT id, _ROW_ID FROM pose_mv WHERE id >= 1000"), stable)
    }
  }

  test("prune target lineage lookups across a large unchanged row ID gap") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, value INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition = "SELECT id, value FROM events"
      createQueryTarget("source_row_id BIGINT, id INT, value INT", definition)

      def refresh(): Snapshot = checkQueryRefresh("id, value", definition, Seq("events"))

      insertEvents("(0, 0), (1, 1), (2, 2)")
      refresh()
      sql("""INSERT INTO events SELECT /*+ COALESCE(1) */ CAST(id AS INT), CAST(id AS INT)
            |FROM range(1000, 1512)""".stripMargin)
      val stableSnapshot = refresh()
      val target = table("pose_mv")
      val unrelatedFile = deltaFiles(target, stableSnapshot).head.fileName()
      sql("""INSERT INTO events SELECT /*+ COALESCE(1) */ CAST(id AS INT), CAST(id AS INT)
            |FROM range(10, 268)""".stripMargin)
      val initial = refresh()
      val stable = sql("SELECT id, _ROW_ID FROM pose_mv WHERE id >= 1000").collect().toSeq

      sql("DELETE FROM events WHERE id IN (0, 1) OR (id BETWEEN 10 AND 267 AND id % 2 = 0)")
      val source = table("events")
      val head = source.snapshotManager().latestSnapshot()
      assert(deltaFiles(source, head).isEmpty)
      val refreshed = withUnavailableDataFile(target, unrelatedFile) {
        checkAnswer(
          sql(s"CALL paimon.sys.refresh_materialized_table(table => '$dbName0.pose_mv')"),
          Row(head.id()))
        target.snapshotManager().latestSnapshot()
      }
      assert(refreshed.id() == initial.id() + 1L)
      assert(refreshed.nextRowId() == initial.nextRowId())
      assert(refresh().id() == refreshed.id())
      checkAnswer(sql("SELECT id, _ROW_ID FROM pose_mv WHERE id >= 1000"), stable)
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
      createQueryTarget("n BIGINT, distinct_values BIGINT, minimum INT", definition)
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

      val stable = sql("SELECT _ROW_ID FROM pose_mv").head()
      sql("INSERT INTO annotations VALUES (14, 100, true)")
      assert(refresh(Row(2L, 2L, 10)).nextRowId() == restored.nextRowId())
      checkAnswer(sql("SELECT _ROW_ID FROM pose_mv"), stable)
    }
  }

  test("refresh current-row global windows without opening unrelated source files") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, score INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val frame = "ROWS BETWEEN CURRENT ROW AND CURRENT ROW"
      val definition = s"""SELECT * FROM (
                          | SELECT id, score, sum(score) OVER ($frame) AS row_sum,
                          | count(score) OVER (ROWS BETWEEN 0 PRECEDING AND 0 FOLLOWING) AS n,
                          | lag(score, 0, 99) IGNORE NULLS OVER (ORDER BY id) AS lag_value,
                          | nth_value(score, 1) OVER (ORDER BY id $frame) AS nth_value
                          | FROM events
                          |) w WHERE n = 1""".stripMargin
      createQueryTarget(
        "id INT, score INT, row_sum BIGINT, n BIGINT, lag_value INT, nth_value INT",
        definition)
      insertEvents("(1, 10), (2, NULL)")
      insertEvents("(3, 80)")
      val source = table("events")
      val unrelatedFile =
        deltaFiles(source, source.snapshotManager().latestSnapshot()).head.fileName()

      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events"))

      val initial = refresh()
      val stable = sql("SELECT id, _ROW_ID FROM pose_mv").collect().toSeq
      sql("UPDATE events SET score = 22 WHERE id = 2")
      val head = source.snapshotManager().latestSnapshot()
      val updated = withUnavailableDataFile(source, unrelatedFile) {
        checkAnswer(
          sql(s"CALL paimon.sys.refresh_materialized_table(table => '$dbName0.pose_mv')"),
          Row(head.id()))
        table("pose_mv").snapshotManager().latestSnapshot()
      }
      assert(updated.nextRowId() == initial.nextRowId().longValue() + 1L)
      assert(refresh().id() == updated.id())
      checkAnswer(sql("SELECT * FROM pose_mv WHERE id = 2"), Row(2, 22, 22L, 1L, 22, 22))
      checkAnswer(sql("SELECT id, _ROW_ID FROM pose_mv WHERE id IN (1, 3)"), stable)

      deleteWithDv(1)
      assert(refresh().nextRowId() == updated.nextRowId())
      checkAnswer(
        sql("SELECT id, _ROW_ID FROM pose_mv WHERE id = 3"),
        stable.filter(_.getInt(0) == 3))
    }
  }

  test("refresh global RANGE CURRENT ROW windows by their complete peer tuple") {
    withTable("events", "pose_mv") {
      sql(
        s"CREATE TABLE events (id INT, k INT, tag INT, value INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val frame =
        "ORDER BY k DESC NULLS LAST, tag ASC NULLS FIRST RANGE BETWEEN CURRENT ROW AND CURRENT ROW"
      val definition = s"""SELECT id, count(*) OVER ($frame) AS peers,
                          | min(value) OVER ($frame) AS low, max(value) OVER ($frame) AS high
                          | FROM events""".stripMargin
      createQueryTarget("id INT, peers BIGINT, low INT, high INT", definition)
      insertEvents("(1, 7, 1, 10), (2, 7, 1, 20)")
      insertEvents("(3, 7, 2, 40)")
      val source = table("events")
      val otherPeerFile =
        deltaFiles(source, source.snapshotManager().latestSnapshot()).head.fileName()
      insertEvents("(4, NULL, 1, 7), (5, NULL, 1, 8)")
      insertEvents("(6, 80, NULL, 90)")

      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events"))
      def stableRows = sql("SELECT id, _ROW_ID FROM pose_mv WHERE id IN (3, 6)")

      val initial = refresh()
      val stable = stableRows.collect().toSeq
      sql("UPDATE events SET k = NULL WHERE id = 1")
      val head = source.snapshotManager().latestSnapshot()
      val moved = withUnavailableDataFile(source, otherPeerFile) {
        checkAnswer(
          sql(s"CALL paimon.sys.refresh_materialized_table(table => '$dbName0.pose_mv')"),
          Row(head.id()))
        table("pose_mv").snapshotManager().latestSnapshot()
      }
      assert(moved.nextRowId() == initial.nextRowId().longValue() + 4L)
      assert(refresh().id() == moved.id())
      checkAnswer(
        sql("SELECT * FROM pose_mv WHERE id IN (1, 2)"),
        Seq(Row(1, 3L, 7, 10), Row(2, 1L, 20, 20)))
      checkAnswer(stableRows, stable)

      deleteWithDv(4)
      assert(refresh().nextRowId() == moved.nextRowId().longValue() + 2L)
      checkAnswer(
        sql("SELECT * FROM pose_mv WHERE id IN (1, 5)"),
        Seq(Row(1, 2L, 8, 10), Row(5, 2L, 8, 10)))
      checkAnswer(stableRows, stable)
    }
  }

  test("refresh bounded global RANGE frames without opening distant input files") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, k INT, value INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val frame = "ORDER BY k RANGE BETWEEN 2 PRECEDING AND 1 FOLLOWING"
      val definition = s"""SELECT id, count(*) OVER ($frame) AS members,
                          | sum(value) OVER ($frame) AS total FROM events""".stripMargin
      createQueryTarget("id INT, members BIGINT, total BIGINT", definition)
      insertEvents("(1, 7, 7), (2, 8, 8)")
      insertEvents("(3, 9, 9), (4, 10, 10), (5, 10, 100), (6, 11, 11), (7, 12, 12)")
      insertEvents("(8, 13, 13)")
      insertEvents("(9, 1000, 1000)")
      val source = table("events")
      val distant = deltaFiles(source, source.snapshotManager().latestSnapshot()).head.fileName()

      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events"))
      def refreshWithoutDistantFile(): Snapshot =
        checkQueryRefreshWithoutFile("events", distant, definition)
      def stableRows = sql("SELECT id, _ROW_ID FROM pose_mv WHERE id IN (1, 2, 8, 9)")

      val initial = refresh()
      val stable = stableRows.collect().toSeq
      sql("UPDATE events SET value = 25 WHERE id = 4")
      val updated = refreshWithoutDistantFile()
      assert(updated.nextRowId() == initial.nextRowId().longValue() + 5L)
      checkAnswer(sql("SELECT * FROM pose_mv WHERE id = 3"), Row(3, 5L, 149L))
      checkAnswer(stableRows, stable)

      deleteWithDv(4)
      val deleted = refreshWithoutDistantFile()
      assert(deleted.nextRowId() == updated.nextRowId().longValue() + 4L)
      checkAnswer(sql("SELECT * FROM pose_mv WHERE id = 3"), Row(3, 4L, 124L))
      checkAnswer(stableRows, stable)
    }
  }

  test("coalesce a batch of changed RANGE keys without opening distant input files") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, k INT, value INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition = """SELECT id, sum(value) OVER (
                         | ORDER BY k RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING
                         |) AS total FROM events""".stripMargin
      createQueryTarget("id INT, total BIGINT", definition)
      sql("""INSERT INTO events SELECT /*+ COALESCE(1) */ int(id), int(id), int(id)
            |FROM range(1, 131)""".stripMargin)
      insertEvents("(1000, 10000, 10000)")
      val source = table("events")
      val distant = deltaFiles(source, source.snapshotManager().latestSnapshot()).head.fileName()
      val initial = checkQueryRefresh("*", definition, Seq("events"))
      val stable = sql("SELECT _ROW_ID FROM pose_mv WHERE id = 1000").head()

      sql("UPDATE events SET value = value + 1 WHERE id <= 129")
      val updated = checkQueryRefreshWithoutFile("events", distant, definition)
      assert(updated.nextRowId() == initial.nextRowId().longValue() + 130L)
      checkAnswer(sql("SELECT total FROM pose_mv WHERE id = 130"), Row(260L))
      checkAnswer(sql("SELECT _ROW_ID FROM pose_mv WHERE id = 1000"), stable)
    }
  }

  test("refresh descending bounded RANGE frames after an order key moves into NULL peers") {
    withTable("events", "pose_mv") {
      sql(
        s"CREATE TABLE events (id INT, k BIGINT, value INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val order = "ORDER BY k DESC NULLS LAST RANGE BETWEEN"
      val definition =
        s"""SELECT id, sum(value) OVER ($order 1 PRECEDING AND 2 FOLLOWING) AS total,
           | count(*) OVER ($order 2 FOLLOWING AND 3 FOLLOWING) AS members FROM events""".stripMargin
      createQueryTarget("id INT, total BIGINT, members BIGINT", definition)
      insertEvents("(1, 10, 5), (2, 10, 8), (3, 9, 12), (4, 8, 20)")
      insertEvents("(5, NULL, 30), (6, NULL, 40), (7, 11, 50), (8, 100, 1)")

      checkQueryRefresh("*", definition, Seq("events"))
      val stable = sql("SELECT _ROW_ID FROM pose_mv WHERE id = 8").head()
      sql("UPDATE events SET k = NULL WHERE id = 2")
      checkQueryRefresh("*", definition, Seq("events"))
      checkAnswer(
        sql("SELECT * FROM pose_mv WHERE id IN (2, 5, 6)"),
        Seq(Row(2, 78L, 3L), Row(5, 78L, 3L), Row(6, 78L, 3L)))
      checkAnswer(sql("SELECT _ROW_ID FROM pose_mv WHERE id = 8"), stable)
    }
  }

  test("rebuild a bounded RANGE window when Spark can overflow its frame bounds") {
    withSQLConf("spark.sql.ansi.enabled" -> "false") {
      withTable("events", "pose_mv") {
        sql(s"CREATE TABLE events (id INT, k INT, value INT) TBLPROPERTIES ($dataEvolutionOptions)")
        val definition = """SELECT id, min(value) OVER (
                           | ORDER BY k NULLS LAST RANGE BETWEEN 3 PRECEDING AND 3 PRECEDING
                           |) AS low FROM events""".stripMargin
        createQueryTarget("id INT, low INT", definition)
        insertEvents("(1, -2147483648, 10), (2, 2147483645, 20), (3, NULL, 30)")
        val initial = checkQueryRefresh("*", definition, Seq("events"))
        val target = table("pose_mv")
        val initialFiles = deltaFiles(target, initial).map(_.fileName()).toSet
        sql("UPDATE events SET value = 25 WHERE id = 2")
        val updated = checkQueryRefresh("*", definition, Seq("events"))
        // A rebuilding overwrite removes old data files, while incrementally deleting rows uses DVs.
        assert(deltaFiles(target, updated).exists(file => initialFiles.contains(file.fileName())))
      }
    }
  }

  test("refresh bounded global ROWS frames without opening distant input files") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, k INT, value INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val near = "ORDER BY k ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING"
      val ahead = "ORDER BY k ROWS BETWEEN 2 FOLLOWING AND 3 FOLLOWING"
      val definition =
        s"""SELECT id, sum(value) OVER ($near) AS neighbors,
           | sum(value) OVER ($ahead) AS next_rows, first_value(value) OVER ($near) AS first,
           | last_value(value) IGNORE NULLS OVER ($near) AS last,
           | nth_value(value, 2) IGNORE NULLS OVER ($near) AS second
           | FROM events""".stripMargin
      createQueryTarget(
        "id INT, neighbors BIGINT, next_rows BIGINT, first INT, last INT, second INT",
        definition)
      insertEvents("(1, 10, 10), (2, 20, 20), (3, 30, 30)")
      insertEvents("(4, 40, 40), (5, 50, 50), (6, 60, 60)")
      insertEvents(
        "(7, 70, NULL), (8, 80, 80), (9, 90, 90), (10, 100, 100), (11, 110, 110), (12, 120, 120)")
      insertEvents("(99, 10000, 10000)")
      val source = table("events")
      val distant = deltaFiles(source, source.snapshotManager().latestSnapshot()).head.fileName()

      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events"))
      def refreshWithoutDistantFile(previous: Snapshot): Snapshot = {
        val refreshed = checkQueryRefreshWithoutFile("events", distant, definition)
        assert(refreshed.id() == previous.id() + 1L)
        refreshed
      }
      def stableRows = sql("SELECT id, _ROW_ID FROM pose_mv WHERE id IN (11, 12, 99)")
      def third = sql("SELECT * FROM pose_mv WHERE id = 3")

      val initial = refresh()
      val stable = stableRows.collect().toSeq
      checkAnswer(third, Row(3, 90L, 110L, 20, 40, 30))

      // The inserted row becomes the first successor of 30, outside the second frame.
      insertEvents("(13, 35, 35), (14, 65, 65)")
      val appended = refreshWithoutDistantFile(initial)
      checkAnswer(third, Row(3, 85L, 90L, 20, 35, 30))

      sql("UPDATE events SET value = 45 WHERE id = 4")
      val updated = refreshWithoutDistantFile(appended)
      checkAnswer(third, Row(3, 85L, 95L, 20, 35, 30))

      deleteWithDv(13)
      val deleted = refreshWithoutDistantFile(updated)
      checkAnswer(third, Row(3, 95L, 110L, 20, 45, 30))
      sql("UPDATE events SET k = 75 WHERE id = 14")
      refreshWithoutDistantFile(deleted)
      checkAnswer(stableRows, stable)
    }
  }

  test("prune the gap between bounded ROWS frames for simultaneous changes") {
    withTable("events", "pose_mv") {
      sql(
        s"CREATE TABLE events (id INT, k BIGINT, value INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition = """SELECT id, sum(value) OVER (
                         | ORDER BY k ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING
                         |) AS total FROM events""".stripMargin
      createQueryTarget("id INT, total BIGINT", definition)
      insertEvents("(1, 5, 5), (2, 10, 10)")
      insertEvents("(3, 15, 15)")
      insertEvents("(4, 20, 20), (5, 25, 25)")
      insertEvents("(99, 5000, 5000)")
      val source = table("events")
      val gap = deltaFiles(source, source.snapshotManager().latestSnapshot()).head.fileName()
      insertEvents("(11, 10005, 5), (12, 10010, 10)")
      insertEvents("(13, 10015, 15)")
      insertEvents("(14, 10020, 20), (15, 10025, 25)")
      val initial = checkQueryRefresh("*", definition, Seq("events"))
      val stable = sql("SELECT _ROW_ID FROM pose_mv WHERE id = 99").head()

      sql("UPDATE events SET value = value + 1 WHERE id IN (3, 13)")
      val updated = checkQueryRefreshWithoutFile("events", gap, definition)
      assert(updated.nextRowId() == initial.nextRowId().longValue() + 6L)
      checkAnswer(sql("SELECT total FROM pose_mv WHERE id IN (3, 13)"), Seq(Row(46L), Row(46L)))
      checkAnswer(sql("SELECT _ROW_ID FROM pose_mv WHERE id = 99"), stable)
    }
  }

  test("preserve the NULL neighbor of a descending ROWS frame") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, k INT, value INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition = """SELECT id, sum(value) OVER (
                         | ORDER BY k DESC NULLS LAST ROWS BETWEEN 1 PRECEDING AND CURRENT ROW
                         |) AS total FROM events""".stripMargin
      createQueryTarget("id INT, total BIGINT", definition)
      insertEvents("(1, 20, 20), (2, 10, 10), (3, NULL, 100)")
      checkQueryRefresh("*", definition, Seq("events"))
      checkAnswer(sql("SELECT total FROM pose_mv WHERE id = 3"), Row(110L))

      sql("UPDATE events SET value = 11 WHERE id = 2")
      checkQueryRefresh("*", definition, Seq("events"))
      checkAnswer(sql("SELECT total FROM pose_mv WHERE id = 3"), Row(111L))
    }
  }

  test("refresh a descending ROWS frame at the input edge with a neighbor in another file") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, score INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition =
        "SELECT id, sum(score) OVER (ORDER BY id DESC ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) " +
          "AS total FROM events"
      createQueryTarget("id INT, total BIGINT", definition)
      insertEvents("(100, 10), (300, 20)")
      insertEvents("(500, 30)")

      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events"))
      def unchanged = sql("SELECT _ROW_ID FROM pose_mv WHERE id = 100")

      val initial = refresh()
      val stable = unchanged.head()
      sql("UPDATE events SET score = 31 WHERE id = 500")
      val updated = refresh()
      assert(updated.nextRowId() == initial.nextRowId().longValue() + 2L)
      checkAnswer(sql("SELECT total FROM pose_mv WHERE id = 300"), Row(51L))
      checkAnswer(unchanged, stable)
    }
  }

  test("rebuild a bounded ROWS window with a tied neighbor order") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, score INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition =
        "SELECT id, sum(score) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) " +
          "AS total FROM events"
      createQueryTarget("id INT, total BIGINT", definition)
      insertEvents("(1, 10), (2, 20), (3, 30)")
      val initial = checkQueryRefresh("*", definition, Seq("events"))
      val target = table("pose_mv")
      val initialFiles = deltaFiles(target, initial).map(_.fileName()).toSet
      insertEvents("(2, 20)")
      val updated = checkQueryRefresh("*", definition, Seq("events"))
      assert(deltaFiles(target, updated).exists(file => initialFiles.contains(file.fileName())))
      checkAnswer(sql("SELECT total FROM pose_mv WHERE id = 2"), Seq(Row(30L), Row(40L)))
    }
  }

  test("rebuild a bounded global window over a grouped FIRST result") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, k INT, value INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition = """SELECT k, selected, sum(selected) OVER (
                         | ORDER BY k ROWS BETWEEN 1 PRECEDING AND CURRENT ROW
                         |) AS total
                         |FROM (SELECT k, first(value) AS selected FROM events GROUP BY k) g
                         |""".stripMargin
      createQueryTarget("k INT, selected INT, total BIGINT", definition)
      insertEvents("(1, 10, 5), (2, 10, 9), (3, 20, 10), (4, 30, 30)")
      val source = table("events")
      val head = source.snapshotManager().latestSnapshot()
      checkAnswer(
        sql(s"CALL paimon.sys.refresh_materialized_table(table => '$dbName0.pose_mv')"),
        Row(head.id()))
      val target = table("pose_mv")
      val initial = target.snapshotManager().latestSnapshot()
      checkCheckpoint(initial, head)
      val initialFiles = deltaFiles(target, initial).map(_.fileName()).toSet
      val chosen = sql("SELECT selected FROM pose_mv WHERE k = 10").head().getInt(0)
      assert(Set(5, 9).contains(chosen))

      deleteWithDv(if (chosen == 5) 1 else 2)
      val updated = checkQueryRefresh("*", definition, Seq("events"))
      assert(deltaFiles(target, updated).exists(file => initialFiles.contains(file.fileName())))
      checkAnswer(sql("SELECT total FROM pose_mv WHERE k = 20"), Row(24L - chosen))
    }
  }

  test("keep a global row-number prefix for changes strictly after its cutoff") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, score INT, tag INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition = """SELECT id, score, tag, rn FROM (
                         | SELECT id, score, tag, row_number() OVER (
                         |   ORDER BY score DESC NULLS LAST, tag ASC NULLS LAST, id ASC) AS rn
                         | FROM events
                         |) w WHERE rn <= 2""".stripMargin
      createQueryTarget("id INT, score INT, tag INT, rn INT", definition)
      insertEvents("(1, 90, 1)")
      val source = table("events")
      val topFile = deltaFiles(source, source.snapshotManager().latestSnapshot()).head.fileName()

      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events"))
      def rankedRowIds = sql("SELECT rn, _ROW_ID FROM pose_mv")

      refresh()
      insertEvents("(2, 80, 2), (3, 80, NULL)")
      val filled = refresh()
      assert(filled.commitKind() == Snapshot.CommitKind.APPEND)
      val stable = rankedRowIds.collect().toSeq

      insertEvents("(4, 80, 3), (5, NULL, 1), (6, NULL, 2)")
      val head = source.snapshotManager().latestSnapshot()
      val appended = withUnavailableDataFile(source, topFile) {
        checkAnswer(
          sql(s"CALL paimon.sys.refresh_materialized_table(table => '$dbName0.pose_mv')"),
          Row(head.id()))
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
      createQueryTarget("id INT, score INT, value INT, rn INT", definition)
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
        val head = source.snapshotManager().latestSnapshot()
        checkAnswer(
          sql(s"CALL paimon.sys.refresh_materialized_table(table => '$dbName0.pose_mv')"),
          Row(head.id()))
        table("pose_mv").snapshotManager().latestSnapshot()
      }
      def stableRowId = sql("SELECT _ROW_ID FROM pose_mv WHERE rn = 1")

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
      createQueryTarget("id INT, score INT, rn INT", definition)
      insertEvents("(1, 99), (2, 90), (3, 90), (4, NULL)")
      val head = table("events").snapshotManager().latestSnapshot()
      checkAnswer(
        sql(s"CALL paimon.sys.refresh_materialized_table(table => '$dbName0.pose_mv')"),
        Row(head.id()))
      val initial = table("pose_mv").snapshotManager().latestSnapshot()
      checkCheckpoint(initial, head)
      val selected = sql("SELECT id FROM pose_mv WHERE rn = 2").head().getInt(0)
      assert(Set(2, 3).contains(selected))
      val stable = sql("SELECT _ROW_ID FROM pose_mv WHERE rn = 1").head()

      deleteWithDv(selected)
      val untied = checkQueryRefresh("*", definition, Seq("events"))
      assert(untied.nextRowId() == initial.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT id FROM pose_mv WHERE rn = 2"), Row(5 - selected))
      deleteWithDv(5 - selected)
      val refilled = checkQueryRefresh("*", definition, Seq("events"))
      assert(refilled.nextRowId() == untied.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT id, score FROM pose_mv WHERE rn = 2"), Row(4, null))
      checkAnswer(sql("SELECT _ROW_ID FROM pose_mv WHERE rn = 1"), stable)

      deleteWithDv(4)
      val short = checkQueryRefresh("*", definition, Seq("events"))
      assert(short.nextRowId() == refilled.nextRowId())
      checkAnswer(sql("SELECT id, rn FROM pose_mv"), Row(1, 1))
      checkAnswer(sql("SELECT _ROW_ID FROM pose_mv WHERE rn = 1"), stable)
    }
  }

  test("refresh only affected window partitions behind a CTE filter") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, g INT, score INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition =
        """WITH ranked AS (
          | SELECT id, g, score, row_number() OVER (PARTITION BY g ORDER BY score DESC, id) AS rn
          | FROM events
          |)
          |SELECT id, g, score, rn FROM ranked WHERE rn <= 2""".stripMargin
      createQueryTarget("id INT, g INT, score INT, rn INT", definition)
      insertEvents("(1, 7, 30), (2, 7, 20), (3, 7, 10)")
      insertEvents("(4, NULL, 5), (5, NULL, 6)")
      insertEvents("(6, 80, 10), (7, 80, 20)")

      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events"))

      val first = refresh()
      val stable = sql("SELECT _ROW_ID FROM pose_mv WHERE g = 80").collect().toSeq
      sql("UPDATE events SET score = 40 WHERE id = 3")
      val updated = refresh()
      assert(updated.nextRowId() == first.nextRowId().longValue() + 2L)
      sql("UPDATE events SET g = NULL WHERE id = 1")
      val moved = refresh()
      assert(moved.nextRowId() == updated.nextRowId().longValue() + 4L)
      sql("DELETE FROM events WHERE id = 3")
      refresh()
      checkAnswer(sql("SELECT _ROW_ID FROM pose_mv WHERE g = 80"), stable)
    }
  }

  test("incrementally refresh a join over partitioned window results") {
    withTable("events", "annotations", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, k INT, score INT) TBLPROPERTIES ($dataEvolutionOptions)")
      sql(
        s"CREATE TABLE annotations (id INT, k INT, label STRING) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition =
        """WITH ranked AS (
          |  SELECT id, k, score, row_number() OVER (PARTITION BY k ORDER BY score DESC, id) AS rn
          |  FROM events
          |)
          |SELECT w.id AS event_id, w.score, a.label
          |FROM ranked w JOIN annotations a ON w.k <=> a.k WHERE w.rn = 1
          |""".stripMargin
      createQueryTarget("event_id INT, score INT, label STRING", definition)
      insertEvents("(1, 7, 30), (2, 7, 20), (3, 7, 10)")
      insertEvents("(4, NULL, 5), (5, NULL, 6)")
      insertEvents("(6, 80, 10)")
      sql(
        "INSERT INTO annotations VALUES (11, 7, 'first'), (12, NULL, 'unknown'), (13, 80, 'stable')")

      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events", "annotations"))

      val initial = refresh()
      val stable = sql("SELECT _ROW_ID FROM pose_mv WHERE event_id = 6").head()
      sql("UPDATE events SET score = 40 WHERE id = 3")
      sql("UPDATE annotations SET label = 'edited' WHERE id = 11")
      val updated = refresh()
      assert(updated.nextRowId() == initial.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT * FROM pose_mv WHERE label = 'edited'"), Row(3, 40, "edited"))

      sql("UPDATE events SET k = NULL WHERE id = 3")
      val moved = refresh()
      assert(moved.nextRowId() == updated.nextRowId().longValue() + 2L)
      deleteWithDv(3)
      val deleted = refresh()
      assert(deleted.nextRowId() == moved.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT * FROM pose_mv WHERE label = 'unknown'"), Row(5, 6, "unknown"))
      checkAnswer(sql("SELECT _ROW_ID FROM pose_mv WHERE event_id = 6"), stable)
    }
  }

  test("track partition moves through a window with an unused result column") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, k INT, value INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition =
        """SELECT sum(value) AS total FROM (
          |  SELECT value, row_number() OVER (PARTITION BY k ORDER BY id) AS rn FROM events
          |) ranked
          |""".stripMargin
      createQueryTarget("total BIGINT", definition)
      insertEvents("(1, 1, 10)")
      insertEvents("(2, 2, 20)")
      checkQueryRefresh("*", definition, Seq("events"))
      sql("UPDATE events SET value = 11 WHERE id = 1")
      sql("UPDATE events SET k = 1 WHERE id = 2")
      val refreshed = checkQueryRefresh("*", definition, Seq("events"))
      assert(refreshed.refreshState().scalarAggregates().get(0).sum() == "31")
    }
  }

  test("reject nondeterministic predicates inside a subquery") {
    withTable("events", "annotations", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, k INT) TBLPROPERTIES ($dataEvolutionOptions)")
      sql(s"CREATE TABLE annotations (k INT) TBLPROPERTIES ($dataEvolutionOptions)")
      createQueryTarget(
        "id INT, k INT",
        "SELECT id, k FROM events e WHERE EXISTS " +
          "(SELECT 1 FROM annotations a WHERE a.k = e.k AND rand() > 0.5)")
      assertRefreshRejected("requires deterministic built-in expressions")
    }
  }

  test("rebuild affected groups from the current snapshot when an old data file expires") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, g INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition = "SELECT g, count(*) AS n FROM events GROUP BY g"
      createQueryTarget("g INT, n BIGINT", definition)
      insertEvents("(1, 7), (2, 7)")
      val source = table("events")
      val previous = source.snapshotManager().latestSnapshot()
      val initial = checkQueryRefresh("*", definition, Seq("events"))
      val file = deltaFiles(source, previous).head.fileName()
      val path = source
        .fileIO()
        .listFiles(source.location(), true)
        .find(_.getPath.getName == file)
        .get
        .getPath

      sql("INSERT OVERWRITE events VALUES (3, 9)")
      source.fileIO().deleteQuietly(path)
      val refreshed = checkQueryRefresh("*", definition, Seq("events"))
      assert(refreshed.id() == initial.id() + 1L)
      checkAnswer(sql("SELECT * FROM pose_mv"), Row(9, 1L))
    }
  }

  test("incrementally refresh scalar counts, sums and averages with null inputs") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, value INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition =
        """SELECT count(*) AS n, count(value) AS nn, sum(value) AS total,
          |avg(value) AS mean, avg(CAST(value AS DECIMAL(10, 2))) AS decimal_mean,
          |sum(CAST(value AS DECIMAL(10, 2))) AS decimal_total
          |FROM events""".stripMargin
      createQueryTarget(
        "n BIGINT, nn BIGINT, total BIGINT, mean DOUBLE, " +
          "decimal_mean DECIMAL(14, 6), decimal_total DECIMAL(20, 2)",
        definition)

      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events"))

      val initial = refresh()
      checkAnswer(sql("SELECT n, nn, total, mean FROM pose_mv"), Row(0L, 0L, null, null))
      assert(initial.refreshState().scalarAggregates().size() == 6)

      insertEvents("(1, 10), (2, 20), (3, NULL)")
      val populated = refresh()
      assert(populated.refreshState().scalarAggregates().get(2).sum() == "30")
      assert(populated.refreshState().scalarAggregates().get(5).sum() == "3000")
      val rowId = sql("SELECT _ROW_ID FROM pose_mv").head()
      sql("UPDATE events SET value = 30 - value WHERE id IN (1, 2)")
      val exchanged = refresh()
      assert(exchanged.nextRowId() == populated.nextRowId())
      checkAnswer(sql("SELECT _ROW_ID FROM pose_mv"), rowId)

      sql("DELETE FROM events WHERE id = 1")
      val oneValue = refresh()
      assert(oneValue.refreshState().scalarAggregates().get(2).sum() == "10")
      checkAnswer(sql("SELECT n, nn, total, mean FROM pose_mv"), Row(2L, 1L, 10L, 10d))
      sql("DELETE FROM events WHERE id = 2")
      val allNull = refresh()
      assert(allNull.refreshState().scalarAggregates().get(2).count() == 0L)
      checkAnswer(sql("SELECT n, nn, total, mean FROM pose_mv"), Row(1L, 0L, null, null))
    }
  }

  test("refresh a scalar count of a hot equi join without expanding pair rows") {
    withTable("events", "annotations", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, k INT, tag INT) TBLPROPERTIES ($dataEvolutionOptions)")
      sql(
        s"CREATE TABLE annotations (id INT, k INT, tag INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition = """SELECT count(*) AS n FROM events e JOIN annotations a
                         |ON e.k <=> a.k AND e.tag = a.tag""".stripMargin
      createQueryTarget("n BIGINT", definition)
      Seq("events", "annotations").foreach {
        side =>
          sql(s"""INSERT INTO $side SELECT /*+ COALESCE(1) */ CAST(id AS INT), CAST(NULL AS INT), 7
                 |FROM range(1024)""".stripMargin)
      }

      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events", "annotations"))
      val initial = refresh()
      assert(initial.refreshState().scalarAggregates().get(0).count() == 1024L * 1024L)
      Seq("events", "annotations").foreach {
        side =>
          sql(s"""INSERT INTO $side SELECT /*+ COALESCE(1) */ CAST(id AS INT), CAST(NULL AS INT), 7
                 |FROM range(1024, 1536)""".stripMargin)
      }

      val observed = refreshOutputRows(Row(null))
      assert(observed > 0 && observed < 100000L, s"Refresh processed $observed output rows")
      val appended = table("pose_mv").snapshotManager().latestSnapshot()
      assert(appended.id() == initial.id() + 1L)
      assert(refresh().id() == appended.id())
      checkAnswer(sql("SELECT n FROM pose_mv"), Row(1536L * 1536L))

      deleteWithDv(0)
      sql("UPDATE annotations SET tag = NULL WHERE id = 10")
      refresh()
      checkAnswer(sql("SELECT n FROM pose_mv"), Row(1535L * 1535L))
    }
  }

  test("refresh a factored join count from sources without initial snapshots") {
    withTable("events", "annotations", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, k INT) TBLPROPERTIES ($dataEvolutionOptions)")
      sql(s"CREATE TABLE annotations (id INT, k INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition = "SELECT count(*) AS n FROM events e JOIN annotations a ON e.k = a.k"
      createQueryTarget("n BIGINT", definition)
      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events", "annotations"))

      val empty = refresh()
      sql("INSERT INTO annotations SELECT CAST(id AS INT), 7 FROM range(256)")
      val right = refresh()
      assert(right.id() == empty.id() + 1L)
      assert(right.nextRowId() == empty.nextRowId())
      insertEvents("(1, 7), (2, NULL), (3, 9)")
      val matched = refresh()
      assert(matched.nextRowId() == right.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT n FROM pose_mv"), Row(256L))
      deleteWithDv(1)
      refresh()
      checkAnswer(sql("SELECT n FROM pose_mv"), Row(0L))
    }
  }

  test("retain the extra join predicate when incrementally counting matches") {
    withTable("events", "annotations", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, k INT, value INT) TBLPROPERTIES ($dataEvolutionOptions)")
      sql(
        s"CREATE TABLE annotations (id INT, k INT, value INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition = """SELECT count(*) AS n FROM events e JOIN annotations a
                         |ON e.k = a.k AND e.value < a.value""".stripMargin
      createQueryTarget("n BIGINT", definition)
      sql("INSERT INTO events SELECT CAST(id AS INT), 7, 3 FROM range(256)")
      sql("INSERT INTO annotations VALUES (1, 7, 4)")
      checkQueryRefresh("*", definition, Seq("events", "annotations"))
      checkAnswer(sql("SELECT n FROM pose_mv"), Row(256L))

      sql("UPDATE annotations SET value = 2 WHERE id = 1")
      checkQueryRefresh("*", definition, Seq("events", "annotations"))
      checkAnswer(sql("SELECT n FROM pose_mv"), Row(0L))
    }
  }

  test("apply scalar aggregate deltas once when both join inputs change") {
    withTable("events", "annotations", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, value INT) TBLPROPERTIES ($dataEvolutionOptions)")
      sql(s"CREATE TABLE annotations (id INT, weight INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition =
        """SELECT sum(e.value + a.weight) AS total
          |FROM events e JOIN annotations a ON e.id < a.id
          |HAVING count(*) > 0""".stripMargin
      createQueryTarget("total BIGINT", definition)
      insertEvents("(1, 10)")
      insertEvents("(2, 20), (3, 30)")
      sql("INSERT INTO annotations VALUES (2, 100)")
      sql("INSERT INTO annotations VALUES (4, 200)")

      def refresh(): Snapshot =
        checkQueryRefresh("*", definition, Seq("events", "annotations"))

      val initial = refresh()
      assert(!initial.refreshState().scalarAggregates().isEmpty)
      sql("UPDATE events SET value = 15 WHERE id = 1")
      sql("UPDATE annotations SET weight = 300 WHERE id = 4")
      val updated = refresh()
      assert(updated.refreshState().scalarAggregates().get(0).sum() == "1080")
      sql("DELETE FROM annotations WHERE id >= 2")
      val empty = refresh()
      assert(empty.nextRowId() == updated.nextRowId())
      assert(empty.refreshState().scalarAggregates().get(0).count() == 0L)
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq.empty[Row])
      sql("INSERT INTO annotations VALUES (3, 500)")
      val restored = refresh()
      assert(restored.refreshState().scalarAggregates().get(0).count() == 2L)
      assert(restored.nextRowId() == empty.nextRowId().longValue() + 1L)
    }
  }

  test("rebuild a scalar average outside the exact incremental range") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, value BIGINT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition = "SELECT avg(value) AS mean FROM events"
      createQueryTarget("mean DOUBLE", definition)
      insertEvents("(1, 9007199254740992L)")

      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events"))

      assert(!refresh().refreshState().scalarAggregates().isEmpty)
      insertEvents("(2, 1L)")
      assert(refresh().refreshState().scalarAggregates().isEmpty)
      sql("DELETE FROM events WHERE id = 1")
      val recovered = refresh()
      assert(recovered.refreshState().scalarAggregates().get(0).sum() == "1")

      insertEvents("(3, 1L)")
      val sameMean = refresh()
      assert(sameMean.refreshState().scalarAggregates().get(0).count() == 2L)
      assert(sameMean.nextRowId() == recovered.nextRowId())
      assert(refresh().id() == sameMean.id())
      sql("UPDATE events SET value = 3L WHERE id = 3")
      refresh()
      checkAnswer(sql("SELECT * FROM pose_mv"), Row(2d))
    }
  }

  test("find multiple scalar extremum replacements in one pass over unchanged rows") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, value INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition = "SELECT min(value) AS low, max(value) AS high FROM events"
      createQueryTarget("low INT, high INT", definition)
      insertEvents("(-1, -1), (10000, 10000), (20000, 5000)")
      sql(
        "INSERT INTO events SELECT /*+ COALESCE(1) */ CAST(id AS INT), CAST(id AS INT) FROM range(8192)")
      val initial = checkQueryRefresh("*", definition, Seq("events"))
      sql("DELETE FROM events WHERE id IN (-1, 10000)")
      val head = table("events").snapshotManager().latestSnapshot()

      val observed = refreshOutputRows(Row(head.id()))
      assert(observed > 0 && observed < 25000L, s"Refresh processed $observed output rows")
      val updated = checkQueryRefresh("*", definition, Seq("events"))
      assert(updated.id() == initial.id() + 1L)
      assert(updated.nextRowId() == initial.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT * FROM pose_mv"), Row(0, 8191))
    }
  }

  test("keep separate candidate bounds for batched scalar extrema") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, value INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition = "SELECT min(value) AS low, max(value) AS high FROM events"
      createQueryTarget("low INT, high INT", definition)
      insertEvents("(1, -1), (2, 10000)")
      insertEvents("(3, 20), (4, 30)")
      checkQueryRefresh("*", definition, Seq("events"))

      sql("UPDATE events SET value = CASE WHEN id = 1 THEN 8 ELSE 9 END WHERE id IN (1, 2)")
      checkQueryRefresh("*", definition, Seq("events"))
      checkAnswer(sql("SELECT * FROM pose_mv"), Row(8, 30))
    }
  }

  test("incrementally replace scalar extrema after DV deletes") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, value INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition = "SELECT min(value) AS minimum, max(value) AS maximum FROM events"
      createQueryTarget("minimum INT, maximum INT", definition)

      def refresh(minimum: Any, maximum: Any): Snapshot = {
        val snapshot = checkQueryRefresh("*", definition, Seq("events"))
        checkAnswer(sql("SELECT * FROM pose_mv"), Row(minimum, maximum))
        snapshot
      }

      refresh(null, null)
      insertEvents("(1, -10), (2, 7), (3, 100), (4, 42)")
      insertEvents("(5, -10), (6, 100), (7, NULL)")
      val initial = refresh(-10, 100)
      val stable = sql("SELECT _ROW_ID FROM pose_mv").head()

      deleteWithDv(1)
      val oneMinimum = refresh(-10, 100)
      assert(oneMinimum.id() == initial.id() + 1L)
      assert(oneMinimum.nextRowId() == initial.nextRowId())
      checkAnswer(sql("SELECT _ROW_ID FROM pose_mv"), stable)

      deleteWithDv(5)
      val newMinimum = refresh(7, 100)
      assert(newMinimum.nextRowId() == oneMinimum.nextRowId().longValue() + 1L)

      deleteWithDv(3)
      val oneMaximum = refresh(7, 100)
      assert(oneMaximum.nextRowId() == newMinimum.nextRowId())

      deleteWithDv(6)
      val newMaximum = refresh(7, 42)
      assert(newMaximum.nextRowId() == oneMaximum.nextRowId().longValue() + 1L)

      sql("UPDATE events SET value = 75 WHERE id = 2")
      refresh(42, 75)
      sql("DELETE FROM events WHERE value IS NOT NULL")
      refresh(null, null)
    }
  }

  test("incrementally count distinct values after deleting one or all copies") {
    withTable("events", "pose_mv") {
      sql(s"""CREATE TABLE events (id INT, value INT, label STRING, enabled BOOLEAN)
             |TBLPROPERTIES ($dataEvolutionOptions)""".stripMargin)
      val definition =
        """SELECT count(DISTINCT value) AS distinct_values,
          |count(DISTINCT value, label) FILTER (WHERE enabled) AS distinct_pairs,
          |min(label) FILTER (WHERE enabled AND value IS NOT NULL) AS minimum_label
          |FROM events""".stripMargin
      createQueryTarget(
        "distinct_values BIGINT, distinct_pairs BIGINT, minimum_label STRING",
        definition)
      insertEvents(
        "(1, 7, 'a', true), (2, 9, 'b', true), (3, NULL, 'a', true), (4, 13, NULL, true)")
      insertEvents("(5, 7, 'a', true), (6, 9, 'z', false), (7, NULL, 'b', false)")

      def refresh(values: Long, pairs: Long, minimumLabel: String): Snapshot = {
        val snapshot = checkQueryRefresh("*", definition, Seq("events"))
        checkAnswer(sql("SELECT * FROM pose_mv"), Row(values, pairs, minimumLabel))
        snapshot
      }

      val initial = refresh(3L, 2L, "a")
      val stable = sql("SELECT _ROW_ID FROM pose_mv").head()
      deleteWithDv(1)
      val oneCopy = refresh(3L, 2L, "a")
      assert(oneCopy.id() == initial.id() + 1L)
      assert(oneCopy.nextRowId() == initial.nextRowId())
      checkAnswer(sql("SELECT _ROW_ID FROM pose_mv"), stable)

      deleteWithDv(5)
      val noCopies = refresh(2L, 1L, "b")
      assert(noCopies.nextRowId() == oneCopy.nextRowId().longValue() + 1L)
      sql("UPDATE events SET value = 13, enabled = true WHERE id = 6")
      refresh(2L, 2L, "b")

      sql(
        "INSERT INTO events SELECT CAST(id AS INT), CAST(id AS INT), 'a', true FROM range(100, 250)")
      val largeBatch = refresh(152L, 152L, "a")
      assert(refresh(152L, 152L, "a").id() == largeBatch.id())
    }
  }

  test("refresh duplicate projected aggregates without the grouping key") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, g INT, value INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition = "SELECT sum(value) AS total FROM events GROUP BY g"
      createQueryTarget("total BIGINT", definition)
      insertEvents("(1, 7, 10)")
      insertEvents("(2, 8, 10)")
      insertEvents("(3, NULL, 20)")
      insertEvents("(4, 80, 999)")

      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events"))

      val initial = refresh()
      val stable = sql("SELECT _ROW_ID FROM pose_mv WHERE total = 999").head()
      val oldCopies = sql("SELECT _ROW_ID FROM pose_mv WHERE total = 10").collect().toSet
      sql("UPDATE events SET value = 20 WHERE id = 1")
      val updated = refresh()
      assert(updated.nextRowId() == initial.nextRowId().longValue() + 1L)
      val remaining = sql("SELECT _ROW_ID FROM pose_mv WHERE total = 10").collect().toSeq
      assert(remaining.size == 1 && oldCopies.contains(remaining.head))
      checkAnswer(sql("SELECT total FROM pose_mv WHERE total = 20"), Seq(Row(20L), Row(20L)))

      sql("UPDATE events SET g = NULL WHERE id = 1")
      val moved = refresh()
      assert(moved.nextRowId() == updated.nextRowId().longValue() + 1L)
      sql("DELETE FROM events WHERE id = 3")
      refresh()
      checkAnswer(sql("SELECT _ROW_ID FROM pose_mv WHERE total = 999"), stable)
    }
  }

  test("refresh duplicate projected windows without the partition key") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, g INT, score INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition =
        """WITH ranking AS (
          | SELECT score, row_number() OVER (PARTITION BY g ORDER BY score DESC, id) AS rn
          | FROM events
          |)
          |SELECT score, rn FROM ranking WHERE rn <= 2""".stripMargin
      createQueryTarget("score INT, rn INT", definition)
      insertEvents("(1, 7, 100), (2, 7, 90), (3, 7, 5)")
      insertEvents("(4, 8, 100), (5, 8, 90)")
      insertEvents("(6, NULL, 20), (7, NULL, 10)")
      insertEvents("(8, 80, 500), (9, 80, 400)")

      def refresh(): Snapshot = checkQueryRefresh("*", definition, Seq("events"))

      val initial = refresh()
      val stable = sql("SELECT _ROW_ID FROM pose_mv WHERE score >= 400").collect().toSeq
      sql("UPDATE events SET score = 110 WHERE id = 3")
      val updated = refresh()
      assert(updated.nextRowId() == initial.nextRowId().longValue() + 2L)
      checkAnswer(sql("SELECT * FROM pose_mv WHERE score = 100 AND rn = 1"), Row(100, 1))
      sql("UPDATE events SET g = NULL WHERE id = 1")
      refresh()
      sql("DELETE FROM events WHERE id = 3")
      refresh()
      checkAnswer(sql("SELECT _ROW_ID FROM pose_mv WHERE score >= 400"), stable)
    }
  }

  test("reject a nondeterministic SELECT before publishing target data") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT) TBLPROPERTIES ($dataEvolutionOptions)")
      sql(s"""
             |CREATE TABLE pose_mv (source_row_id BIGINT, value DOUBLE)
             |TBLPROPERTIES (
             |  $dataEvolutionOptions,
             |  'file.format' = 'row',
             |  'materialized-table.definition-query' = 'SELECT rand() AS value FROM events')
             |""".stripMargin)

      assertRefreshRejected("requires deterministic built-in expressions")
    }
  }

  test("reject session variables and SQL substitution in a stored definition") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT) TBLPROPERTIES ($dataEvolutionOptions)")
      sql("INSERT INTO events VALUES (1)")
      sql("DECLARE VARIABLE mv_bias INT DEFAULT 10")
      try {
        createRowTarget("value INT", "id + session.mv_bias AS value", "true")
        assertRefreshRejected("requires deterministic built-in expressions")
      } finally {
        sql("DROP TEMPORARY VARIABLE IF EXISTS session.mv_bias")
      }

      val definition = "SELECT id + ${mv.bias} AS value FROM events"
      withSQLConf("spark.sql.variable.substitute" -> "false") {
        sql(s"""
               |ALTER TABLE pose_mv SET TBLPROPERTIES (
               |  'materialized-table.definition-query' = '$definition')
               |""".stripMargin)
      }
      withSQLConf("spark.sql.variable.substitute" -> "true", "mv.bias" -> "10") {
        assertRefreshRejected("cannot use SQL variable substitution")
      }
    }
  }

  test("refresh deterministic Spark runtime replacements") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, x INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val projection = "id, try_add(x, 5) AS value"
      val predicate = "nvl(try_add(x, 1), 0) >= 0"
      createRowTarget("id INT, value INT", projection, predicate)
      insertEvents("(1, 1), (2, 2147483647), (3, NULL)")
      refreshAndCheck(projection, predicate)

      sql("UPDATE events SET x = -5 WHERE id = 1")
      sql("UPDATE events SET x = 4 WHERE id = 2")
      insertEvents("(4, 5)")
      refreshAndCheck(projection, predicate)
    }
  }

  test("refresh Spark read-side CHAR expressions") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, code CHAR(4)) TBLPROPERTIES ($dataEvolutionOptions)")
      val projection = "id, length(code) AS code_length"
      val predicate = "length(code) = 4"
      createRowTarget("id INT, code_length INT", projection, predicate)
      sql("INSERT INTO events VALUES (1, 'a')")
      refreshAndCheck(projection, predicate)
      checkAnswer(sql("SELECT * FROM pose_mv"), Row(0L, 1, 4))

      sql("INSERT INTO events VALUES (2, 'ab')")
      refreshAndCheck(projection, predicate)
    }
  }

  test("reject catalog functions that are folded during analysis") {
    withTable("events", "pose_mv") {
      sql(s"""
             |CREATE TABLE events (id INT, ds STRING) PARTITIONED BY (ds)
             |TBLPROPERTIES ($dataEvolutionOptions)
             |""".stripMargin)
      sql("INSERT INTO events VALUES (1, 'a')")
      createRowTarget("id INT", "id", s"ds = sys.max_pt('$dbName0.events')")
      assertRefreshRejected("requires Spark built-in functions")
    }
  }

  test("reject sources using an incremental batch scan mode") {
    withTable("events", "pose_mv") {
      sql(s"""
             |CREATE TABLE events (id INT)
             |TBLPROPERTIES ($dataEvolutionOptions, 'scan.mode' = 'latest-delta')
             |""".stripMargin)
      sql("INSERT INTO events VALUES (1)")
      sql("INSERT INTO events VALUES (2)")
      checkAnswer(sql("SELECT id FROM events"), Row(2))
      createRowTarget("id INT", "id", "true")
      assertRefreshRejected("must read the current branch head")
    }
  }

  test("bootstrap with the latest source schema after DDL alone") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT) TBLPROPERTIES ($dataEvolutionOptions)")
      sql("INSERT INTO events VALUES (1)")
      val head = table("events").snapshotManager().latestSnapshot()

      sql("ALTER TABLE events ALTER COLUMN id COMMENT 'event identifier'")
      sql("ALTER TABLE events ADD COLUMNS (extra INT)")
      createRowTarget("id INT, extra INT", "id, extra", "true")
      assert(table("events").snapshotManager().latestSnapshot() == head)

      val call = s"CALL paimon.sys.refresh_materialized_table(table => '$dbName0.pose_mv')"
      checkAnswer(sql(call), Row(head.id()))
      checkAnswer(
        sql("SELECT * FROM pose_mv"),
        sql("SELECT _ROW_ID, id, extra FROM events").collect().toSeq)
      val bootstrap = table("pose_mv").snapshotManager().latestSnapshot()
      checkCheckpoint(bootstrap, head)
      checkAnswer(sql(call), Row(head.id()))
      assert(table("pose_mv").snapshotManager().latestSnapshot() == bootstrap)
    }
  }

  test("reject materialization into a target column with a default") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT) TBLPROPERTIES ($dataEvolutionOptions)")
      sql("INSERT INTO events VALUES (1)")
      createRowTarget("value INT DEFAULT 7", "CAST(NULL AS INT) AS value", "true")
      assertRefreshRejected("cannot use column defaults or generated columns")
    }
  }

  test("reject projections over BLOB descriptors") {
    withTable("events", "pose_mv") {
      sql(s"""
             |CREATE TABLE events (id INT, picture BINARY)
             |TBLPROPERTIES ($dataEvolutionOptions, 'blob-field' = 'picture',
             |  'blob-as-descriptor' = 'true')
             |""".stripMargin)
      sql("INSERT INTO events VALUES (1, X'CAFE')")
      createRowTarget("id INT, value INT", "id, length(picture) AS value", "true")
      assertRefreshRejected("cannot read BLOB descriptors")
      sql("""
            |ALTER TABLE pose_mv SET TBLPROPERTIES (
            |  'materialized-table.definition-query' = 'SELECT id, id AS value FROM events')
            |""".stripMargin)
      refreshAndCheck("id, id AS value", "true")
    }
  }

  test("reject definitions that read a BLOB view referencing a different table") {
    withTable("raw", "events", "pose_mv") {
      sql(s"""
             |CREATE TABLE raw (id INT, picture BINARY)
             |TBLPROPERTIES ($dataEvolutionOptions, 'blob-field' = 'picture')
             |""".stripMargin)
      sql("INSERT INTO raw VALUES (1, X'CAFE')")
      sql(s"""
             |CREATE TABLE events (id INT, picture BINARY)
             |TBLPROPERTIES ($dataEvolutionOptions, 'blob-field' = 'picture',
             |  'blob-view-field' = 'picture')
             |""".stripMargin)
      sql(s"""
             |INSERT INTO events
             |SELECT id, sys.blob_view('$dbName0.raw', 'picture', _ROW_ID) FROM raw
             |""".stripMargin)
      createRowTarget("value INT", "length(picture) AS value", "true")
      assertRefreshRejected("BLOB views")
    }
  }

  test("refresh sparse DV deletes with bounded target lookup predicates") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT) TBLPROPERTIES ($dataEvolutionOptions)")
      createRowTarget("id INT", "id", "true")
      sql("INSERT INTO events SELECT /*+ COALESCE(1) */ CAST(id AS INT) FROM range(384)")
      val initial = refreshAndCheck("id", "true")
      val targetIds = rowIds("pose_mv")
      sql("DELETE FROM events WHERE id % 2 = 0")
      val refreshed = refreshAndCheck("id", "true")
      assert(refreshed.nextRowId() == initial.nextRowId())
      assert(rowIds("pose_mv") == targetIds.filter { case (id, _) => id % 2 == 1 })
    }
  }

  test("refresh after MERGE, partition overwrite, partition drop, and truncate") {
    withTable("events", "changes", "pose_mv") {
      createScalarMaterialization(partitioned = true)
      insertEvents("(1, 10, 'a'), (2, 20, 'a')")
      insertEvents("(3, 30, 'b'), (4, 40, 'b')")
      val initial = refreshScalars()
      val initialIds = rowIds("pose_mv")

      sql("CREATE TABLE changes (id INT, x INT, ds STRING, op STRING)")
      sql("INSERT INTO changes VALUES (1, 11, 'a', 'u'), (3, 0, 'b', 'd'), (5, 50, 'b', 'i')")
      sql("""
            |MERGE INTO events AS t
            |USING changes AS s
            |ON t.id = s.id AND t.ds = s.ds
            |WHEN MATCHED AND s.op = 'd' THEN DELETE
            |WHEN MATCHED THEN UPDATE SET t.x = s.x
            |WHEN NOT MATCHED THEN INSERT (id, x, ds) VALUES (s.id, s.x, s.ds)
            |""".stripMargin)
      val merged = refreshScalars()
      val mergedIds = rowIds("pose_mv")
      assert(mergedIds.keySet == Set(1, 2, 4, 5))
      assert(mergedIds(2) == initialIds(2) && mergedIds(4) == initialIds(4))
      assert(merged.nextRowId() == initial.nextRowId().longValue() + 2L)
      checkAnswer(sql("SELECT score FROM pose_mv WHERE id = 1"), Row(22))

      sql("INSERT OVERWRITE events PARTITION (ds = 'a') VALUES (6, 60), (7, 70)")
      val overwritten = refreshScalars()
      val overwrittenIds = rowIds("pose_mv")
      assert(overwrittenIds.keySet == Set(4, 5, 6, 7))
      assert(overwrittenIds(4) == mergedIds(4) && overwrittenIds(5) == mergedIds(5))
      assert(overwritten.nextRowId() == merged.nextRowId().longValue() + 2L)

      sql("ALTER TABLE events DROP PARTITION (ds = 'b')")
      val dropped = refreshScalars()
      assert(rowIds("pose_mv") == Map(6 -> overwrittenIds(6), 7 -> overwrittenIds(7)))
      assert(dropped.nextRowId() == overwritten.nextRowId())

      sql("TRUNCATE TABLE events")
      val truncated = refreshScalars()
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq.empty[Row])
      assert(truncated.nextRowId() == dropped.nextRowId())
    }
  }

  test("rebuild after DV materialization and range sorting allocate new source row IDs") {
    withTable("events", "pose_mv") {
      createScalarMaterialization(partitioned = false)
      insertEvents("(1, 30, 'a'), (2, 20, 'a'), (3, 10, 'a')")
      insertEvents("(4, 40, 'a'), (5, 50, 'a')")
      refreshScalars()

      sql("DELETE FROM events WHERE id = 2")
      val deleted = refreshScalars()
      val sourceIdsBeforeRewrite = rowIds("events")

      sql(s"CALL paimon.sys.materialize_deletion_vectors(table => '$dbName0.events')")
      val materialized = refreshScalars()
      val sourceIdsAfterRewrite = rowIds("events")
      assert(sourceIdsAfterRewrite(1) != sourceIdsBeforeRewrite(1))
      assert(sourceIdsAfterRewrite(4) == sourceIdsBeforeRewrite(4))
      assert(rowIds("pose_mv")(4) >= deleted.nextRowId().longValue())

      val range = sql("SELECT min(_ROW_ID), max(_ROW_ID) FROM events WHERE id IN (1, 3)").head()
      sql(s"""
             |CALL paimon.sys.sort_data_evolution(
             |  table => '$dbName0.events',
             |  range => '[${range.getLong(0)},${range.getLong(1)}]',
             |  order_by => 'x')
             |""".stripMargin)
      refreshScalars()
      val sourceIdsAfterSort = rowIds("events")
      assert(sourceIdsAfterSort(1) > sourceIdsAfterSort(3))
      assert(sourceIdsAfterSort(1) > sourceIdsAfterRewrite(1))
      assert(sourceIdsAfterSort(4) == sourceIdsAfterRewrite(4))
      assert(rowIds("pose_mv")(4) >= materialized.nextRowId().longValue())
    }
  }

  test("rebuild when reassign_row_id changes row IDs without a data delta") {
    withTable("events", "pose_mv") {
      createScalarMaterialization(partitioned = true)
      insertEvents("(1, 10, 'a')")
      insertEvents("(2, 20, 'b')")
      insertEvents("(3, 30, 'a')")
      val initial = refreshScalars()
      val originalIds = rowIds("events")

      sql(s"CALL paimon.sys.reassign_row_id(table => '$dbName0.events')")
      val source = table("events")
      assert(deltaFiles(source, source.snapshotManager().latestSnapshot()).isEmpty)
      val reassignedIds = rowIds("events")
      assert(reassignedIds.keySet == originalIds.keySet && reassignedIds != originalIds)

      refreshScalars()
      assert(rowIds("pose_mv").values.forall(_ >= initial.nextRowId().longValue()))
    }
  }

  test("refresh nested subfields and dedicated BLOB and vector files across source snapshots") {
    withTable("events", "pose_mv") {
      sql(s"""
             |CREATE TABLE events (
             |  id INT,
             |  detail STRUCT<label:STRING, weight:INT>,
             |  picture BINARY,
             |  embedding ARRAY<FLOAT>
             |) TBLPROPERTIES (
             |  $dataEvolutionOptions,
             |  'data-evolution.nested-field.enabled' = 'true',
             |  'blob-field' = 'picture',
             |  'blob.target-file-size' = '1 b',
             |  'vector.file.format' = 'parquet',
             |  'vector-field' = 'embedding',
             |  'field.embedding.vector-dim' = '2')
             |""".stripMargin)
      val projection =
        "id, detail.label AS label, detail.weight AS weight, hex(picture) AS picture_hex, embedding"
      val predicate = "detail.weight >= 0"
      createRowTarget(
        "id INT, label STRING, weight INT, picture_hex STRING, embedding ARRAY<FLOAT>",
        projection,
        predicate)

      // Keep the four changes in different row-ID ranges so none can hide a missed delta.
      Seq(1, 3, 5, 7).foreach {
        first =>
          val rows = Seq(first, first + 1).map {
            id =>
              s"($id, named_struct('label','v$id','weight',${id * 10}), X'0$id', " +
                s"array($id.0f,${id * 10}.0f))"
          }
          insertEvents(rows.mkString(", "))
      }
      val initial = refreshAndCheck(projection, predicate)
      val initialIds = rowIds("pose_mv")
      val source = table("events")
      val before = source.snapshotManager().latestSnapshot()

      sql("""
            |MERGE INTO events AS t
            |USING (SELECT 1 AS id, 'new' AS label) AS s
            |ON t.id = s.id
            |WHEN MATCHED THEN UPDATE SET t.detail.label = s.label
            |""".stripMargin)
      val nested = deltaFiles(source, source.snapshotManager().latestSnapshot())
      assert(nested.flatMap(_.writeCols().asScala).toSet == Set("detail.label"))

      sql("UPDATE events SET picture = X'CAFE' WHERE id = 3")
      val blobs = deltaFiles(source, source.snapshotManager().latestSnapshot())
      assert(blobs.nonEmpty && blobs.forall(file => isBlobFile(file.fileName())))

      sql("UPDATE events SET embedding = array(501.0f, 502.0f) WHERE id = 5")
      val vectors = deltaFiles(source, source.snapshotManager().latestSnapshot())
      assert(vectors.nonEmpty && vectors.forall(file => isVectorStoreFile(file.fileName())))

      val beforeDelete = source.snapshotManager().latestSnapshot()
      sql("DELETE FROM events WHERE id = 7")
      val head = source.snapshotManager().latestSnapshot()
      assert(head.id() == before.id() + 4L)
      assert(head.nextRowId() == before.nextRowId())
      assert(
        deltaFiles(source, head).isEmpty && head.indexManifest() != beforeDelete.indexManifest())
      checkCheckpoint(initial, before)

      val refreshed = refreshAndCheck(projection, predicate)
      val updatedIds = rowIds("pose_mv")
      Seq(2, 4, 6, 8).foreach(id => assert(updatedIds(id) == initialIds(id)))
      assert(refreshed.nextRowId() == initial.nextRowId().longValue() + 3L)
      checkAnswer(sql("SELECT label, weight FROM pose_mv WHERE id = 1"), Row("new", 10))
      checkAnswer(sql("SELECT picture_hex FROM pose_mv WHERE id = 3"), Row("CAFE"))
      checkAnswer(sql("SELECT embedding FROM pose_mv WHERE id = 5"), Row(Seq(501.0f, 502.0f)))
      checkAnswer(sql("SELECT id FROM pose_mv WHERE id = 7"), Seq.empty[Row])
    }
  }

  private val scalarProjection = "id, x * 2 AS score, ds"
  private val scalarPredicate = "x >= 0"

  private def createScalarMaterialization(partitioned: Boolean): Unit = {
    val partitions = if (partitioned) "PARTITIONED BY (ds)" else ""
    sql(s"""
           |CREATE TABLE events (id INT, x INT, ds STRING)
           |$partitions TBLPROPERTIES ($dataEvolutionOptions)
           |""".stripMargin)
    createRowTarget("id INT, score INT, ds STRING", scalarProjection, scalarPredicate)
  }

  private def createRowTarget(columns: String, projection: String, predicate: String): Unit = {
    val definition = s"SELECT $projection FROM events WHERE $predicate".replace("'", "\\'")
    sql(s"""
           |CREATE TABLE pose_mv (source_row_id BIGINT, $columns)
           |TBLPROPERTIES (
           |  $dataEvolutionOptions,
           |  'file.format' = 'row',
           |  'materialized-table.definition-query' = '$definition')
           |""".stripMargin)
  }

  private def createQueryTarget(columns: String, definition: String): Unit = {
    val escaped = definition.replace("'", "\\'")
    sql(s"""
           |CREATE TABLE pose_mv ($columns)
           |TBLPROPERTIES (
           |  $dataEvolutionOptions,
           |  'file.format' = 'row',
           |  'materialized-table.definition-query' = '$escaped')
           |""".stripMargin)
  }

  private def checkQueryRefresh(
      fields: String,
      definition: String,
      sources: Seq[String]): Snapshot = {
    val current = sources.map {
      name =>
        val source = table(name)
        sourceIdentity(source) -> Option(source.snapshotManager().latestSnapshot()).fold(0L)(_.id())
    }
    val returned = if (sources.size == 1) Row(current.head._2) else Row(null)
    checkAnswer(
      sql(s"CALL paimon.sys.refresh_materialized_table(table => '$dbName0.pose_mv')"),
      returned)
    checkAnswer(sql(s"SELECT $fields FROM pose_mv"), sql(definition).collect().toSeq)
    val snapshot = table("pose_mv").snapshotManager().latestSnapshot()
    checkAnswer(
      sql("""
            |SELECT snapshot_id, refresh_state.source_snapshots
            |FROM `pose_mv$snapshots` ORDER BY snapshot_id DESC LIMIT 1
            |""".stripMargin),
      Row(snapshot.id(), current.toMap)
    )
    snapshot
  }

  private def checkQueryRefreshWithoutFile(
      source: String,
      file: String,
      definition: String): Snapshot = {
    val input = table(source)
    val head = input.snapshotManager().latestSnapshot()
    val refreshed = withUnavailableDataFile(input, file) {
      checkAnswer(
        sql(s"CALL paimon.sys.refresh_materialized_table(table => '$dbName0.pose_mv')"),
        Row(head.id()))
      table("pose_mv").snapshotManager().latestSnapshot()
    }
    assert(checkQueryRefresh("*", definition, Seq(source)).id() == refreshed.id())
    refreshed
  }

  private def refreshOutputRows(expected: Row): Long = refreshRowsAndSplits(expected)._1

  private def refreshRowsAndSplits(expected: Row): (Long, Long) = {
    val outputRows = new AtomicLong()
    val splits = new AtomicLong()
    val listener = new SparkListener {
      override def onTaskEnd(event: SparkListenerTaskEnd): Unit = {
        event.taskInfo.accumulables.foreach {
          metric =>
            if (metric.name.contains("number of output rows")) {
              metric.update.foreach(value => outputRows.addAndGet(value.toString.toLong))
            } else if (metric.name.contains("number of splits read")) {
              metric.update.foreach(value => splits.addAndGet(value.toString.toLong))
            }
        }
      }
    }
    Utils.waitUntilEventEmpty(spark)
    spark.sparkContext.addSparkListener(listener)
    try {
      checkAnswer(
        sql(s"CALL paimon.sys.refresh_materialized_table(table => '$dbName0.pose_mv')"),
        expected)
      Utils.waitUntilEventEmpty(spark)
    } finally {
      spark.sparkContext.removeSparkListener(listener)
    }
    (outputRows.get(), splits.get())
  }

  private def insertEvents(rows: String): Unit = {
    sql(s"INSERT INTO events SELECT /*+ COALESCE(1) */ * FROM VALUES $rows")
  }

  private def withUnavailableDataFile[A](table: FileStoreTable, name: String)(f: => A): A = {
    val fileIO = table.fileIO()
    val original =
      fileIO.listFiles(table.location(), true).find(_.getPath.getName == name).get.getPath
    val saved = new Path(table.location(), "unrelated-data-backup")
    assert(fileIO.rename(original, saved))
    try {
      f
    } finally {
      assert(fileIO.rename(saved, original))
    }
  }

  private def createTimestampEvents(timestampType: DataType): Unit = {
    val schema = Schema
      .newBuilder()
      .column("id", DataTypes.INT())
      .column("captured_at", timestampType)
      .column("value", DataTypes.INT())
      .option("file.format", "row")
      .option("bucket", "-1")
      .option("row-tracking.enabled", "true")
      .option("data-evolution.enabled", "true")
      .option("deletion-vectors.enabled", "true")
      .option("write-only", "true")
      .build()
    paimonCatalog.createTable(Identifier.create(dbName0, "events"), schema, false)
    val builder = table("events").newBatchWriteBuilder()
    def append(rows: GenericRow*): Unit = {
      val write = builder.newWrite()
      val commit = builder.newCommit()
      try {
        rows.foreach(row => write.write(row))
        commit.commit(write.prepareCommit())
      } finally {
        write.close()
        commit.close()
      }
    }
    // The first two IDs share a Spark microsecond but have different physical timestamp values.
    append(
      GenericRow.of(Int.box(1), Timestamp.fromEpochMillis(0, 100), Int.box(10)),
      GenericRow.of(Int.box(3), Timestamp.fromEpochMillis(1000, 300), Int.box(90)))
    append(GenericRow.of(Int.box(2), Timestamp.fromEpochMillis(0, 700), Int.box(20)))
  }

  private def deleteWithDv(id: Int, name: String = "events"): Unit = {
    val source = table(name)
    val before = source.snapshotManager().latestSnapshot()
    sql(s"DELETE FROM $name WHERE id = $id")
    val after = source.snapshotManager().latestSnapshot()
    assert(deltaFiles(source, after).isEmpty)
    assert(after.indexManifest() != before.indexManifest())
  }

  private def refreshScalars(): Snapshot = refreshAndCheck(scalarProjection, scalarPredicate)

  private def assertRefreshRejected(message: String): Unit = {
    val failure = intercept[Exception] {
      sql(s"CALL paimon.sys.refresh_materialized_table(table => '$dbName0.pose_mv')").collect()
    }
    assert(
      Iterator
        .iterate[Throwable](failure)(_.getCause)
        .takeWhile(_ != null)
        .exists(error => Option(error.getMessage).exists(_.contains(message))))
    assert(table("pose_mv").snapshotManager().latestSnapshot() == null)
  }

  private def refreshAndCheck(projection: String, predicate: String): Snapshot = {
    val head = table("events").snapshotManager().latestSnapshot()
    val target = table("pose_mv")
    val previous = Option(target.snapshotManager().latestSnapshot())
    checkAnswer(
      sql(s"CALL paimon.sys.refresh_materialized_table(table => '$dbName0.pose_mv')"),
      Row(head.id()))
    val expected = sql(
      s"SELECT _ROW_ID, $projection FROM events VERSION AS OF ${head.id()} WHERE $predicate")
    checkAnswer(sql("SELECT * FROM pose_mv"), expected.collect().toSeq)

    val refreshed = target.snapshotManager().latestSnapshot()
    previous.foreach(snapshot => assert(refreshed.id() == snapshot.id() + 1L))
    checkCheckpoint(refreshed, head)
    refreshed
  }

  private def checkCheckpoint(target: Snapshot, source: Snapshot): Unit = {
    checkAnswer(
      sql("""
            |SELECT snapshot_id, refresh_state.source_snapshots
            |FROM `pose_mv$snapshots` ORDER BY snapshot_id DESC LIMIT 1
            |""".stripMargin),
      Row(target.id(), Map(sourceIdentity(table("events")) -> source.id()))
    )
  }

  private def sourceIdentity(source: FileStoreTable): String =
    s"${source.uuid()}@${source.snapshotManager().branch()}"

  private def rowIds(name: String): Map[Int, Long] =
    sql(s"SELECT id, _ROW_ID FROM $name")
      .collect()
      .map(row => row.getInt(0) -> row.getLong(1))
      .toMap

  private val dataEvolutionOptions = """
                                       |'bucket' = '-1',
                                       |'row-tracking.enabled' = 'true',
                                       |'data-evolution.enabled' = 'true',
                                       |'deletion-vectors.enabled' = 'true',
                                       |'write-only' = 'true'
                                       |""".stripMargin

  private def table(name: String): FileStoreTable =
    paimonCatalog.getTable(Identifier.create(dbName0, name)).asInstanceOf[FileStoreTable]

  private def writtenColumns(table: FileStoreTable, snapshot: Snapshot): Set[Int] = {
    deltaFiles(table, snapshot)
      .flatMap(
        file => DataEvolutionUtils.fileFieldIds(table.schema(), file).asScala.map(_.intValue()))
      .toSet
  }

  private def deltaFiles(table: FileStoreTable, snapshot: Snapshot): Seq[DataFileMeta] = {
    val manifest = table.store().manifestFileFactory().create()
    table
      .store()
      .manifestListFactory()
      .create()
      .readDeltaManifests(snapshot)
      .asScala
      .flatMap(
        meta =>
          manifest.read(meta.fileName(), meta.fileSize(), null, null, _ => true, _ => true).asScala)
      .map(_.file())
      .toList
  }
}
