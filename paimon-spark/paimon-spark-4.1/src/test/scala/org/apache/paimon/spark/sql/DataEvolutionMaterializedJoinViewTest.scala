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
import org.apache.paimon.fs.Path
import org.apache.paimon.reader.RecordReaderIterator
import org.apache.paimon.spark.PaimonSparkTestBase
import org.apache.paimon.table.FileStoreTable
import org.apache.paimon.table.SpecialFields.{rowTypeWithRowId, ROW_ID}
import org.apache.paimon.utils.Range

import org.apache.spark.sql.Row

import java.util.Collections

import scala.collection.JavaConverters._

class DataEvolutionMaterializedJoinViewTest extends PaimonSparkTestBase {

  test("refresh an inner join after both sides change, a key moves and a DV removes matches") {
    withTable("events", "annotations", "pose_mv") {
      createSources("INT")
      sql("INSERT INTO events VALUES (10, 7, 10), (11, 7, 20)")
      sql("INSERT INTO events VALUES (12, 9, 30)")
      sql("INSERT INTO events VALUES (13, 80, 40)")
      sql("INSERT INTO annotations VALUES (20, 7, 1), (21, 7, 2)")
      sql("INSERT INTO annotations VALUES (22, 9, 3)")
      sql("INSERT INTO annotations VALUES (23, 80, 4)")
      val annotations = table("annotations")
      val coldId = annotations.snapshotManager().latestSnapshot().nextRowId().longValue() - 1L
      val unrelatedFile = annotations
        .store()
        .newScan()
        .withRowRanges(Collections.singletonList(new Range(coldId, coldId)))
        .plan()
        .files()
        .get(0)
        .file()
        .fileName()
      val query =
        """SELECT e.id AS event_id, a.id AS annotation_id, e.value + a.value AS score
          |FROM events e INNER JOIN annotations a ON a.k = e.k WHERE e.value > 0""".stripMargin
      val initial = createAndCheck(query)
      assert(
        table("pose_mv").rowType().getFieldNames.asScala.toSeq ==
          Seq("event_id", "annotation_id", "score"))
      val stable = rowIds("event_id").collect { case (13, rowId) => rowId }
      assert(stable.size == 1)

      sql("UPDATE events SET value = 42 WHERE id = 10")
      sql("UPDATE annotations SET value = 5 WHERE id = 22")
      withUnavailableFile(annotations, unrelatedFile) {
        sql("REFRESH MATERIALIZED VIEW pose_mv").collect()
      }
      val updated = checkResultAndProgress(query)
      assert(updated.id() == initial.id() + 1L)
      assert(updated.nextRowId() == initial.nextRowId().longValue() + 3L)

      sql("UPDATE events SET k = 9 WHERE id = 11")
      val moved = refreshAndCheck(query)
      assert(moved.nextRowId() == updated.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT annotation_id FROM pose_mv WHERE event_id = 11"), Row(22))

      val beforeDelete = annotations.snapshotManager().latestSnapshot()
      sql("DELETE FROM annotations WHERE id = 22")
      val deleted = annotations.snapshotManager().latestSnapshot()
      assert(deleted.indexManifest() != beforeDelete.indexManifest())
      assert(annotations.store().manifestListFactory().create().readDeltaManifests(deleted).isEmpty)
      val afterDelete = refreshAndCheck(query)
      assert(afterDelete.nextRowId() == moved.nextRowId())
      assert(rowIds("event_id").collect { case (13, rowId) => rowId } == stable)

      sql("INSERT INTO annotations VALUES (24, NULL, 99)")
      val progressOnly = refreshAndCheck(query)
      assert(progressOnly.nextRowId() == afterDelete.nextRowId())
      sql("REFRESH MATERIALIZED VIEW pose_mv")
      assert(table("pose_mv").snapshotManager().latestSnapshot() == progressOnly)
    }
  }

  test("preserve projected multiplicities when the join key is absent from the result") {
    withTable("events", "annotations", "pose_mv") {
      createSources("STRING")
      sql("INSERT INTO events VALUES (1, 'a', 10), (2, 'b', 9)")
      sql("INSERT INTO annotations VALUES (11, 'a', 1), (12, 'b', 2)")
      val query =
        "SELECT e.value + a.value AS value FROM events e JOIN annotations a ON e.k = a.k"
      val initial = createAndCheck(query)
      val duplicates = rowIds("value").collect { case (11, rowId) => rowId }.toSet
      assert(duplicates.size == 2)

      sql("UPDATE events SET value = 20 WHERE id = 1")
      sql("UPDATE annotations SET value = 2 WHERE id = 11")
      val updated = refreshAndCheck(query)
      assert(updated.nextRowId() == initial.nextRowId().longValue() + 1L)
      val remaining = rowIds("value").collect { case (11, rowId) => rowId }
      assert(remaining.size == 1 && duplicates.contains(remaining.head))

      val before = rowIds("value").toSet
      sql("UPDATE events SET value = 21 WHERE id = 1")
      sql("UPDATE annotations SET value = 1 WHERE id = 11")
      val exchanged = refreshAndCheck(query)
      assert(exchanged.nextRowId() == updated.nextRowId())
      assert(rowIds("value").toSet == before)
    }
  }

  test("rebuild a join with the current read schema after schema-only source changes") {
    withTable("events", "annotations", "pose_mv") {
      createSources("INT")
      sql("ALTER TABLE events ADD COLUMNS (replacement INT)")
      sql("INSERT INTO events VALUES (1, 7, 10, 20)")
      sql("INSERT INTO annotations VALUES (11, 7, 1)")
      val query = "SELECT e.value AS _row_kind_ FROM events e JOIN annotations a ON e.k = a.k"
      val initial = createAndCheck(query)
      val head = table("events").snapshotManager().latestSnapshot()
      sql("ALTER TABLE events RENAME COLUMN value TO old_value")
      sql("ALTER TABLE events RENAME COLUMN replacement TO value")
      assert(table("events").snapshotManager().latestSnapshot() == head)
      val refreshed = refreshAndCheck(query)
      assert(refreshed.commitKind() == Snapshot.CommitKind.OVERWRITE)
      assert(refreshed.refreshState().sourceSnapshots() == initial.refreshState().sourceSnapshots())
      checkAnswer(sql("SELECT * FROM pose_mv"), Row(20))
    }
  }

  test("apply partition filters to the pinned splits of both inputs") {
    withTable("events", "annotations", "pose_mv") {
      createSources("INT", partitioned = true)
      sql("INSERT INTO events VALUES (1, 7, 10, 1), (2, 7, 20, 2)")
      sql("INSERT INTO annotations VALUES (11, 7, 1, 1), (12, 7, 2, 2)")
      val query =
        """SELECT e.id, a.id AS annotation_id, e.value + a.value AS score
          |FROM events e JOIN annotations a ON e.k = a.k WHERE e.p = 1 AND a.p = 1""".stripMargin
      val initial = createAndCheck(query)

      sql(
        "INSERT INTO events SELECT CAST(id AS INT), CAST(id AS INT), 100, 2 FROM range(1000, 1129)")
      val excluded = refreshAndCheck(query)
      assert(excluded.nextRowId() == initial.nextRowId())

      sql("UPDATE events SET value = 30 WHERE id = 2")
      val progressOnly = refreshAndCheck(query)
      assert(progressOnly.nextRowId() == excluded.nextRowId())

      sql("UPDATE annotations SET value = 3 WHERE id = 11")
      val updated = refreshAndCheck(query)
      assert(updated.nextRowId() == progressOnly.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT * FROM pose_mv"), Row(1, 11, 13))
    }
  }

  test("prune files using a source WHERE predicate together with the join key") {
    withTable("events", "annotations", "pose_mv") {
      createSources("INT")
      sql("INSERT INTO events VALUES (1, 7, 10)")
      sql("INSERT INTO events VALUES (2, 7, -10)")
      sql("INSERT INTO annotations VALUES (11, 7, 1)")
      val events = table("events")
      val excludedFile = events
        .store()
        .newScan()
        .withRowRanges(Collections.singletonList(new Range(1L, 1L)))
        .plan()
        .files()
        .get(0)
        .file()
        .fileName()
      val query =
        """SELECT e.id, e.value + a.value AS score FROM events e JOIN annotations a ON e.k = a.k
          |WHERE e.value > 0 AND e.value + a.value < 25""".stripMargin
      withUnavailableFile(events, excludedFile) {
        val initial = createAndCheck(query)
        sql("UPDATE annotations SET value = 3 WHERE id = 11")
        val updated = refreshAndCheck(query)
        assert(updated.nextRowId() == initial.nextRowId().longValue() + 1L)
        checkAnswer(sql("SELECT * FROM pose_mv"), Row(1, 13))

        sql("UPDATE annotations SET value = 30 WHERE id = 11")
        val deleted = refreshAndCheck(query)
        assert(deleted.nextRowId() == updated.nextRowId())
        checkAnswer(sql("SELECT * FROM pose_mv"), Seq.empty[Row])
      }
    }
  }

  test("keep signed-zero matches when Spark evaluates the WHERE condition") {
    // Keep the WHERE above the join to exercise the refresher's own file pruning.
    val rules = Seq(
      "org.apache.spark.sql.catalyst.optimizer.PushDownPredicates",
      "org.apache.spark.sql.catalyst.optimizer.InferFiltersFromConstraints").mkString(",")
    withSparkSQLConf("spark.sql.optimizer.excludedRules" -> rules) {
      withTable("events", "annotations", "pose_mv") {
        createSources("INT")
        sql("ALTER TABLE events ADD COLUMNS (measure DOUBLE)")
        sql("INSERT INTO events VALUES (1, 7, 10, -0.0D)")
        sql("INSERT INTO events VALUES (2, 7, 20, 0.0D)")
        sql("INSERT INTO annotations VALUES (11, 7, 1)")
        val query =
          """SELECT e.id, e.value + a.value AS score FROM events e JOIN annotations a ON e.k = a.k
            |WHERE e.measure = 0.0D""".stripMargin
        createAndCheck(query)
        checkAnswer(sql("SELECT id FROM pose_mv"), Seq(Row(1), Row(2)))

        sql("UPDATE annotations SET value = 2 WHERE id = 11")
        refreshAndCheck(query)
        checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(1, 12), Row(2, 22)))
      }
    }
  }

  test("preserve string bytes through full and incremental join writes") {
    withTable("events", "annotations", "pose_mv") {
      createSources("INT")
      sql("ALTER TABLE events ADD COLUMNS (payload BINARY)")
      sql("INSERT INTO events VALUES (1, 7, 10, X'80')")
      sql("INSERT INTO annotations VALUES (11, 7, 1)")
      val query =
        """SELECT e.id, CAST(e.payload AS STRING) AS payload
          |FROM events e JOIN annotations a ON e.k = a.k""".stripMargin
      createAndCheck(query)
      checkAnswer(sql("SELECT id, hex(payload) FROM pose_mv"), Row(1, "80"))

      sql("INSERT INTO events VALUES (2, 7, 20, X'81')")
      assert(refreshAndCheck(query).commitKind() == Snapshot.CommitKind.APPEND)
      checkAnswer(sql("SELECT id, hex(payload) FROM pose_mv"), Seq(Row(1, "80"), Row(2, "81")))
    }
  }

  test("match old map projections after a full join write") {
    withTable("events", "annotations", "pose_mv") {
      createSources("INT")
      sql("INSERT INTO events VALUES (1, 7, 10), (2, 8, 20)")
      sql("INSERT INTO annotations VALUES (11, 7, 1), (12, 8, 2)")
      val query =
        """SELECT e.id, map(5, e.value, 4, 4, 3, 3, 2, 2, 1, 1, 0, 0) AS tags
          |FROM events e JOIN annotations a ON e.k = a.k""".stripMargin
      val initial = createAndCheck(query)
      val stable = rowIds("id").filter(_._1 == 2)

      sql("UPDATE events SET value = 30 WHERE id = 1")
      val updated = refreshAndCheck(query)
      assert(updated.indexManifest() != initial.indexManifest())
      assert(updated.nextRowId() == initial.nextRowId().longValue() + 1L)
      assert(rowIds("id").filter(_._1 == 2) == stable)
    }
  }

  test("rebuild when repeated projections exceed the driver delta budget") {
    withTable("events", "annotations", "pose_mv") {
      createSources("INT")
      sql("INSERT INTO events VALUES (1, 8, 0)")
      sql("INSERT INTO annotations SELECT CAST(id AS INT), 7, 0 FROM range(8192)")
      val query =
        """SELECT repeat('x', 4096) AS payload
          |FROM events e JOIN annotations a ON e.k = a.k""".stripMargin
      val initial = createAndCheck(query)

      sql("UPDATE events SET k = 7 WHERE id = 1")
      sql("REFRESH MATERIALIZED VIEW pose_mv")
      checkAnswer(
        sql("SELECT count(*), min(length(payload)), max(length(payload)) FROM pose_mv"),
        Row(8192L, 4096, 4096))
      val updated = checkProgress()
      assert(updated.id() == initial.id() + 1L)
      assert(updated.commitKind() == Snapshot.CommitKind.OVERWRITE)
    }
  }

  private def createSources(keyType: String, partitioned: Boolean = false): Unit = {
    val properties = """
                       |'row-tracking.enabled' = 'true',
                       |'data-evolution.enabled' = 'true',
                       |'deletion-vectors.enabled' = 'true',
                       |'write-only' = 'true'
                       |""".stripMargin
    val fields =
      if (partitioned) s"id INT, k $keyType, value INT, p INT"
      else
        s"id INT, k $keyType, value INT"
    val partitionSpec = if (partitioned) " PARTITIONED BY (p)" else ""
    Seq("events", "annotations").foreach {
      name => sql(s"CREATE TABLE $name ($fields)$partitionSpec TBLPROPERTIES ($properties)")
    }
  }

  private def createAndCheck(query: String): Snapshot = {
    sql(s"CREATE MATERIALIZED VIEW pose_mv AS $query")
    checkResultAndProgress(query)
  }

  private def refreshAndCheck(query: String): Snapshot = {
    val previous = table("pose_mv").snapshotManager().latestSnapshot()
    sql("REFRESH MATERIALIZED VIEW pose_mv")
    val result = checkResultAndProgress(query)
    assert(result.id() == previous.id() + 1L)
    result
  }

  private def checkResultAndProgress(query: String): Snapshot = {
    checkAnswer(sql("SELECT * FROM pose_mv"), sql(query).collect().toSeq)
    checkProgress()
  }

  private def checkProgress(): Snapshot = {
    val snapshot = table("pose_mv").snapshotManager().latestSnapshot()
    val sources = Seq(table("events"), table("annotations")).map {
      source =>
        val manager = source.snapshotManager()
        s"${source.uuid()}@${manager.branch()}" -> manager.latestSnapshot()
    }.toMap
    val state = snapshot.refreshState()
    assert(state.sourceSnapshots().asScala.toMap == sources.map {
      case (key, value) => key -> Long.box(value.id())
    })
    assert(state.sourceSnapshotUuids().asScala.toMap == sources.map {
      case (key, value) => key -> value.uuid()
    })
    assert(state.sourceSchemaVersions().asScala.keySet == sources.keySet)
    snapshot
  }

  private def table(name: String): FileStoreTable =
    paimonCatalog.getTable(Identifier.create(dbName0, name)).asInstanceOf[FileStoreTable]

  private def rowIds(field: String): Seq[(Int, Long)] = {
    val target = table("pose_mv")
    val readType = rowTypeWithRowId(target.rowType()).project(Seq(field, ROW_ID.name()).asJava)
    val reader = target.newReadBuilder().withReadType(readType)
    val rows = new RecordReaderIterator(reader.newRead().createReader(reader.newScan().plan()))
    try rows.asScala.map(row => row.getInt(0) -> row.getLong(1)).toList
    finally rows.close()
  }

  private def withUnavailableFile(table: FileStoreTable, name: String)(read: => Unit): Unit = {
    val io = table.fileIO()
    val original = io.listFiles(table.location(), true).find(_.getPath.getName == name).get.getPath
    val saved = new Path(table.location(), "unrelated-data-backup")
    assert(io.rename(original, saved))
    try read
    finally assert(io.rename(saved, original))
  }
}
