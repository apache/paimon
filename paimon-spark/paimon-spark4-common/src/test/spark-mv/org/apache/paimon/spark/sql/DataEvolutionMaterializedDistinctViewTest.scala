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
import org.apache.paimon.table.SpecialFields.rowTypeWithRowId
import org.apache.paimon.utils.Range

import org.apache.spark.sql.Row

import java.util.Collections

import scala.collection.JavaConverters._

class DataEvolutionMaterializedDistinctViewTest extends PaimonSparkTestBase {

  test("maintain distinct projected tuples through partial updates and DV deletions") {
    withTable("events", "distinct_mv") {
      createEvents()
      val query = "SELECT DISTINCT v, marker FROM events WHERE enabled"
      val empty = createAndCheck(query)
      checkAnswer(sql("SELECT * FROM distinct_mv"), Seq.empty)

      sql("""INSERT INTO events
            |SELECT CAST(id AS INT), NULL, 1, true FROM range(1, 4, 1, 1)
            |""".stripMargin)
      sql("INSERT INTO events VALUES (4, NULL, 1, false), (5, 20, 2, true)")
      val initial = refreshAndCheck(query, empty)
      checkAnswer(sql("SELECT * FROM distinct_mv"), Seq(Row(null, 1), Row(20, 2)))
      val rowIds = ids()

      val beforeDv = table("events").snapshotManager().latestSnapshot().indexManifest()
      sql("DELETE FROM events WHERE id = 1 OR id = 2")
      assert(table("events").snapshotManager().latestSnapshot().indexManifest() != beforeDv)
      val duplicate = refreshAndCheck(query, initial)
      assert(duplicate.nextRowId() == initial.nextRowId())
      assert(ids() == rowIds)

      sql("UPDATE events SET v = 10, marker = 3 WHERE id = 3")
      val moved = refreshAndCheck(query, duplicate)
      checkAnswer(sql("SELECT * FROM distinct_mv"), Seq(Row(10, 3), Row(20, 2)))
      assert(moved.nextRowId() == duplicate.nextRowId() + 1L)
      assert(ids()(Row(20, 2)) == rowIds(Row(20, 2)))

      sql("UPDATE events SET enabled = true WHERE id = 4")
      val visible = refreshAndCheck(query, moved)
      checkAnswer(sql("SELECT * FROM distinct_mv"), Seq(Row(null, 1), Row(10, 3), Row(20, 2)))
      sql("TRUNCATE TABLE events")
      refreshAndCheck(query, visible)
      checkAnswer(sql("SELECT * FROM distinct_mv"), Seq.empty)
    }
  }

  test("prune unrelated source files when probing surviving distinct membership") {
    withTable("events", "distinct_mv") {
      createEvents()
      sql("""INSERT INTO events
            |SELECT CAST(id AS INT), 10, 1, true FROM range(1, 4, 1, 1)
            |""".stripMargin)
      sql("INSERT INTO events VALUES (4, 500, 5, true)")
      val query = "SELECT DISTINCT v, marker FROM events"
      val initial = createAndCheck(query)
      val source = table("events")
      val file = source
        .store()
        .newScan()
        .withRowRanges(Collections.singletonList(new Range(3L, 3L)))
        .plan()
        .files()
        .get(0)
        .file()
        .fileName()
      val io = source.fileIO()
      val original =
        io.listFiles(source.location(), true).find(_.getPath.getName == file).get.getPath
      val saved = new Path(source.location(), "unavailable-data-backup")
      sql("DELETE FROM events WHERE id = 1")
      assert(io.rename(original, saved))
      try sql("REFRESH MATERIALIZED VIEW distinct_mv")
      finally assert(io.rename(saved, original))
      val refreshed = checkResultAndProgress(query)
      assert(refreshed.id() == initial.id() + 1)
      assert(refreshed.nextRowId() == initial.nextRowId())
    }
  }

  test("preserve Spark distinct equality for distributed floating point results") {
    withTable("events", "distinct_mv") {
      createEvents("DOUBLE")
      sql("INSERT INTO events VALUES (1, -0.0D, 1, true), (2, double('NaN'), 2, true)")
      val query = "SELECT DISTINCT v FROM events"
      val initial = createAndCheck(query)
      sql("INSERT INTO events VALUES (3, 0.0D, 3, true), (4, double('NaN'), 4, true)")
      val appended = refreshAndCheck(query, initial)
      assert(appended.commitKind() == Snapshot.CommitKind.OVERWRITE)
      sql("DELETE FROM events WHERE id IN (1, 4)")
      refreshAndCheck(query, appended)
    }
  }

  test("maintain distinct binary strings through partial updates and duplicate deletion") {
    withTable("events", "distinct_mv") {
      createEvents("STRING")
      sql(
        """INSERT INTO events VALUES (1, 'x', 1, true), (2, 'x', 1, true), (3, 'X', 1, true),
          |(4, CAST(X'FF' AS STRING), 1, true), (5, CAST(X'FE' AS STRING), 1, true)""".stripMargin)
      val query = "SELECT DISTINCT v FROM events"
      val initial = createAndCheck(query)

      sql("DELETE FROM events WHERE id = 1")
      val survivor = refreshAndCheck(query, initial)
      assert(survivor.nextRowId() == initial.nextRowId())
      checkAnswer(
        sql("SELECT hex(v) FROM distinct_mv"),
        Seq(Row("78"), Row("58"), Row("FF"), Row("FE")))

      sql("UPDATE events SET v = 'x ' WHERE id = 2")
      val moved = refreshAndCheck(query, survivor)
      assert(moved.nextRowId() == survivor.nextRowId() + 1L)

      sql("DELETE FROM events WHERE id = 4")
      refreshAndCheck(query, moved)
      checkAnswer(sql("SELECT hex(v) FROM distinct_mv"), Seq(Row("7820"), Row("58"), Row("FE")))
    }
  }

  private def createEvents(valueType: String = "INT"): Unit =
    sql(s"""CREATE TABLE events (id INT, v $valueType, marker INT, enabled BOOLEAN)
           |TBLPROPERTIES ('data-evolution.enabled'='true', 'row-tracking.enabled'='true',
           |'deletion-vectors.enabled'='true', 'write-only'='true')""".stripMargin)

  private def createAndCheck(query: String): Snapshot = {
    sql(s"CREATE MATERIALIZED VIEW distinct_mv AS $query")
    checkResultAndProgress(query)
  }

  private def refreshAndCheck(query: String, previous: Snapshot): Snapshot = {
    sql("REFRESH MATERIALIZED VIEW distinct_mv")
    val latest = checkResultAndProgress(query)
    assert(latest.id() == previous.id() + 1)
    latest
  }

  private def checkResultAndProgress(query: String): Snapshot = {
    checkAnswer(sql("SELECT * FROM distinct_mv"), sql(query).collect().toSeq)
    val source = table("events")
    val manager = source.snapshotManager()
    val head = Option(manager.latestSnapshot())
    val identity = source.name()
    val target = table("distinct_mv").snapshotManager().latestSnapshot()
    val state = target.refreshState()
    assert(state.sourceSnapshots().get(identity) == head.map(_.id()).getOrElse(0L))
    target
  }

  private def ids(): Map[Row, Long] = {
    val target = table("distinct_mv")
    val builder = target.newReadBuilder().withReadType(rowTypeWithRowId(target.rowType()))
    val rows = new RecordReaderIterator(builder.newRead().createReader(builder.newScan().plan()))
    try
      rows.asScala.map {
        row =>
          val value = if (row.isNullAt(0)) null else Int.box(row.getInt(0))
          val marker = if (row.isNullAt(1)) null else Int.box(row.getInt(1))
          Row(value, marker) -> row.getLong(2)
      }.toMap
    finally rows.close()
  }

  private def table(name: String): FileStoreTable =
    paimonCatalog.getTable(Identifier.create(dbName0, name)).asInstanceOf[FileStoreTable]
}
