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
import org.apache.paimon.globalindex.IndexQuerySplit
import org.apache.paimon.predicate.PredicateBuilder
import org.apache.paimon.reader.RecordReaderIterator
import org.apache.paimon.spark.PaimonSparkTestBase
import org.apache.paimon.table.FileStoreTable
import org.apache.paimon.table.SpecialFields.{rowTypeWithRowId, ROW_ID}
import org.apache.paimon.table.materialized.DataEvolutionMaterializedGroupRefresh.planSourceSplits
import org.apache.paimon.utils.Range

import org.apache.spark.sql.Row

import java.util.Collections

import scala.collection.JavaConverters._

class DataEvolutionMaterializedGroupViewTest extends PaimonSparkTestBase {

  private val dataEvolutionProperties =
    "TBLPROPERTIES ('data-evolution.enabled'='true', 'row-tracking.enabled'='true', " +
      "'deletion-vectors.enabled'='true', 'write-only'='true')"

  test("refresh aggregates after partial updates, grouping-key moves and deletion vectors") {
    withTable("events", "group_mv") {
      createEvents()
      sql("""INSERT INTO events VALUES
            |(1, 7, 10, true, 1, 0), (2, 7, 10, true, 1, 0), (3, 7, 30, true, 1, 0),
            |(4, NULL, 5, true, 1, 0), (5, 9, 40, true, 1, 0), (6, 8, NULL, true, 1, 0),
            |(7, 8, 99, true, 1, 0), (8, 7, 3, false, 1, 0)""".stripMargin)
      val query =
        """SELECT g, COUNT(*) AS n, SUM(v) AS total, AVG(v) AS mean, MIN(v) AS low,
          |       MAX(v) AS high, COUNT(DISTINCT v) AS unique_values
          |FROM events WHERE enabled GROUP BY g""".stripMargin
      val initial = createAndCheck(query)
      val stableId = groupRowIds(9)

      sql("UPDATE events SET v = 20 WHERE id = 3")
      val updated = refreshAndCheck(query, initial, 1)

      sql("UPDATE events SET g = NULL WHERE id = 3")
      val moved = refreshAndCheck(query, updated, 2)

      val index = table("events").snapshotManager().latestSnapshot().indexManifest()
      sql("DELETE FROM events WHERE id = 1")
      assert(table("events").snapshotManager().latestSnapshot().indexManifest() != index)
      val deleted = refreshAndCheck(query, moved, 1)
      checkAnswer(sql("SELECT * FROM group_mv WHERE g = 7"), Row(7, 1L, 10L, 10.0, 10, 10, 1L))

      sql("DELETE FROM events WHERE id = 2")
      val removed = refreshAndCheck(query, deleted, 0)

      sql("DELETE FROM events WHERE id = 7")
      val allNull = refreshAndCheck(query, removed, 1)
      checkAnswer(sql("SELECT * FROM group_mv WHERE g = 8"), Row(8, 1L, null, null, null, null, 0L))

      val ids = groupRowIds
      sql("UPDATE events SET unrelated = 42 WHERE id = 5")
      refreshAndCheck(query, allNull, 0)
      assert(groupRowIds == ids)
      assert(groupRowIds(9) == stableId)
    }
  }

  test("refresh hidden HAVING dependencies and duplicate output without the grouping key") {
    withTable("events", "group_mv") {
      createEvents()
      sql("""INSERT INTO events VALUES (1, 7, 10, true, 1, 0), (2, 8, 10, true, 1, 0),
            |(3, 9, 99, true, 1, 0), (4, 7, 11, false, 1, 0)""".stripMargin)
      val query =
        """SELECT SUM(v) AS total
          |FROM events WHERE enabled GROUP BY g HAVING COUNT(marker) > 0""".stripMargin
      val initial = createAndCheck(query)
      checkAnswer(sql("SELECT * FROM group_mv"), Seq(Row(10L), Row(10L), Row(99L)))

      sql("UPDATE events SET marker = NULL WHERE id = 1")
      val hidden = refreshAndCheck(query, initial, 0)
      checkAnswer(sql("SELECT * FROM group_mv"), Seq(Row(10L), Row(99L)))

      sql("UPDATE events SET enabled = true WHERE id = 4")
      val included = refreshAndCheck(query, hidden, 1)
      checkAnswer(sql("SELECT * FROM group_mv"), Seq(Row(10L), Row(21L), Row(99L)))

      sql("UPDATE events SET g = 11 WHERE id = 2")
      refreshAndCheck(query, included, 0)
    }
  }

  test("refresh complete NULL and non-NULL groups while skipping unrelated source files") {
    withTable("events", "group_mv") {
      createEvents()
      sql("INSERT INTO events VALUES (1, NULL, 10, true, 1, 0)")
      sql("INSERT INTO events VALUES (2, NULL, 20, true, 1, 0)")
      sql("INSERT INTO events VALUES (3, 7, 30, true, 1, 0)")
      sql("INSERT INTO events VALUES (4, 9, 50, true, 1, 0)")
      val query =
        """SELECT g, SUM(v) AS total, MAX(v) FILTER (WHERE marker > 0) AS high
          |FROM events GROUP BY g""".stripMargin
      val initial = createAndCheck(query)
      val stableId = groupRowIds(9)
      val source = table("events")
      val unrelated = source
        .store()
        .newScan()
        .withRowRanges(Collections.singletonList(new Range(3, 3)))
        .plan()
        .files()
        .get(0)
        .file()
        .fileName()

      sql("UPDATE events SET g = NULL WHERE id = 3")
      val moved = withUnreadableFile(source, unrelated) {
        sql("REFRESH MATERIALIZED VIEW group_mv")
        checkProgress()
      }
      assert(moved.id() == initial.id() + 1)
      assert(moved.nextRowId() == initial.nextRowId().longValue() + 1)
      checkAnswer(sql("SELECT * FROM group_mv"), Seq(Row(null, 60L, 30), Row(9, 50L, 50)))
      checkResult(query)

      sql("UPDATE events SET marker = 0 WHERE id = 3")
      withUnreadableFile(source, unrelated) {
        sql("REFRESH MATERIALIZED VIEW group_mv")
      }
      val filtered = checkProgress()
      assert(filtered.id() == moved.id() + 1)
      assert(filtered.nextRowId() == moved.nextRowId().longValue() + 1)
      checkAnswer(sql("SELECT * FROM group_mv"), Seq(Row(null, 60L, 20), Row(9, 50L, 50)))
      assert(groupRowIds(9) == stableId)
    }
  }

  test("record an empty source and refresh its first append") {
    withTable("events", "group_mv") {
      createEvents()
      val query = "SELECT g, COUNT(*) AS n FROM events GROUP BY g"
      val empty = createAndCheck(query)

      sql("INSERT INTO events VALUES (1, 7, 10, true, 1, 0), (2, NULL, 20, true, 1, 0)")
      val populated = refreshAndCheck(query, empty, 2)
      sql("REFRESH MATERIALIZED VIEW group_mv")
      assert(checkProgress().id() == populated.id())
    }
  }

  test("refresh decimal sums and averages in the affected group") {
    withTable("events", "group_mv") {
      createEvents("DECIMAL(10,2)")
      sql("INSERT INTO events VALUES (1, 7, 1.10, true, 1, 0), (2, 9, 9.25, true, 1, 0)")
      val query = "SELECT g, SUM(v) AS total, AVG(v) AS mean FROM events GROUP BY g"
      val initial = createAndCheck(query)
      val stableId = groupRowIds(9)
      sql("INSERT INTO events VALUES (3, 7, 3.21, true, 1, 0)")
      refreshAndCheck(query, initial, 1)
      assert(groupRowIds(9) == stableId)
    }
  }

  test("track aggregate and repeated WHERE references through Spark CHAR projections") {
    withTable("events", "group_mv") {
      sql(s"CREATE TABLE events (id INT, g INT, v CHAR(4), flag CHAR(4)) $dataEvolutionProperties")
      sql("""INSERT INTO events VALUES (1, 7, 'a', 'ok'), (2, 7, 'a', 'ok'),
            |(3, 9, 'z', 'ok')""".stripMargin)
      val query =
        """SELECT g, COUNT(DISTINCT v) AS n, MIN(v) AS smallest
          |FROM events WHERE flag >= 'a' AND flag <> 'bad'
          |GROUP BY g HAVING COUNT(v) > 0""".stripMargin
      val initial = createAndCheck(query)
      checkAnswer(sql("SELECT * FROM group_mv"), Seq(Row(7, 1L, "a   "), Row(9, 1L, "z   ")))
      val stableId = groupRowIds(9)

      sql("UPDATE events SET v = 'bc' WHERE id = 2")
      val updated = refreshAndCheck(query, initial, 1)
      checkAnswer(sql("SELECT * FROM group_mv"), Seq(Row(7, 2L, "a   "), Row(9, 1L, "z   ")))

      sql("UPDATE events SET flag = 'bad' WHERE id = 2")
      refreshAndCheck(query, updated, 1)
      checkAnswer(sql("SELECT * FROM group_mv"), Seq(Row(7, 1L, "a   "), Row(9, 1L, "z   ")))
      assert(groupRowIds(9) == stableId)
    }
  }

  test("refresh repeated lateral references to an aggregate result") {
    withTable("events", "group_mv") {
      createEvents()
      sql("INSERT INTO events VALUES (1, 7, 9, true, 1, 0), (2, 9, 25, true, 1, 0)")
      val query =
        """SELECT g, SUM(v) AS total, SQRT(total) AS magnitude, magnitude * magnitude AS squared
          |FROM events GROUP BY g""".stripMargin
      val initial = createAndCheck(query)
      val stableId = groupRowIds(9)

      sql("UPDATE events SET v = 16 WHERE id = 1")
      refreshAndCheck(query, initial, 1)
      checkAnswer(
        sql("SELECT * FROM group_mv"),
        Seq(Row(7, 16L, 4.0, 16.0), Row(9, 25L, 5.0, 25.0)))
      assert(groupRowIds(9) == stableId)
    }
  }

  test("rebuild when floating-point aggregates cannot reproduce previous results exactly") {
    withTable("events", "group_mv") {
      createEvents("DOUBLE")
      sql("INSERT INTO events VALUES (1, 7, 1.25, true, 1, 0), (2, 9, 9.5, true, 1, 0)")
      val query = "SELECT g, SUM(v) AS total, AVG(v) AS mean FROM events GROUP BY g"
      val initial = createAndCheck(query)
      val stableId = groupRowIds(9)
      sql("UPDATE events SET unrelated = 12 WHERE id = 1")
      val progressOnly = refreshAndCheck(query, initial, 0)
      assert(groupRowIds(9) == stableId)

      val source = table("events")
      val oldDataFile = source.store().newScan().plan().files().get(0).file().fileName()
      sql("""INSERT OVERWRITE TABLE events VALUES (1, 7, 1.25, true, 1, 0),
            |(2, 9, 9.5, true, 1, 0), (3, 7, 2.5, true, 1, 0)""".stripMargin)
      withUnreadableFile(source, oldDataFile, corrupt = true) {
        sql("REFRESH MATERIALIZED VIEW group_mv")
      }
      checkResult(query)
      assert(checkProgress().id() == progressOnly.id() + 1)
      assert(groupRowIds(9) != stableId)
    }
  }

  test("advance the cursor without rebuilding when a WHERE predicate prunes all changes") {
    withTable("events", "group_mv") {
      sql(s"""CREATE TABLE events (id INT, g INT, v DOUBLE, enabled BOOLEAN, region STRING)
             |PARTITIONED BY (region) $dataEvolutionProperties""".stripMargin)
      sql("""INSERT INTO events VALUES (1, 7, 1.25, true, 'us'), (2, 9, 9.5, true, 'us'),
            |(3, 7, 2.5, true, 'eu')""".stripMargin)
      val query =
        "SELECT g, SUM(v) AS total FROM events WHERE region = 'us' AND enabled GROUP BY g"
      val initial = createAndCheck(query)
      val rowIds = groupRowIds

      sql("UPDATE events SET v = 5.5 WHERE region = 'eu'")
      val progressOnly = refreshAndCheck(query, initial, 0)
      assert(groupRowIds == rowIds)

      sql("UPDATE events SET enabled = false WHERE id = 1 AND region = 'us'")
      sql("REFRESH MATERIALIZED VIEW group_mv")
      checkResult(query)
      checkAnswer(sql("SELECT * FROM group_mv"), Row(9, 9.5))
      assert(checkProgress().id() == progressOnly.id() + 1)
    }
  }

  test("replay exact median for affected groups and preserve other groups") {
    withTable("events", "group_mv") {
      createEvents("DECIMAL(12, 2)")
      sql("""INSERT INTO events VALUES (1, 7, 10, true, 1, 0), (2, 7, 10, true, 1, 0),
            |(3, 7, 30, true, 1, 0), (4, NULL, 40, true, 1, 0),
            |(5, 7, NULL, true, 1, 0), (6, 8, NULL, true, 1, 0)""".stripMargin)
      sql("INSERT INTO events VALUES (7, 9, 50, true, 1, 0)")
      val query = "SELECT g, MEDIAN(v) AS p50 FROM events WHERE enabled GROUP BY g"
      val initial = createAndCheck(query)
      val originalIds = groupRowIds
      val source = table("events")
      val unrelated = source
        .store()
        .newScan()
        .withRowRanges(Collections.singletonList(new Range(6, 6)))
        .plan()
        .files()
        .get(0)
        .file()
        .fileName()

      sql("UPDATE events SET g = NULL, v = 20 WHERE id = 3")
      val moved = withUnreadableFile(source, unrelated, corrupt = true) {
        sql("REFRESH MATERIALIZED VIEW group_mv")
        checkProgress()
      }
      checkResult(query)
      checkAnswer(sql("SELECT * FROM group_mv WHERE g IS NULL"), Row(null, 30.0))
      assert(moved.nextRowId() == initial.nextRowId().longValue() + 1L)
      assert(groupRowIds == originalIds)

      sql("DELETE FROM events WHERE id = 2")
      val deleted = refreshAndCheck(query, moved, 0)
      assert(groupRowIds == originalIds)
      sql("DELETE FROM events WHERE id = 1")
      refreshAndCheck(query, deleted, 1)
      checkAnswer(sql("SELECT * FROM group_mv WHERE g = 7"), Row(7, null))
      assert(groupRowIds(9) == originalIds(9))
    }
  }

  test("rebuild broad group changes when replay scans substantially more data") {
    withTable("events", "group_mv") {
      createEvents()
      sql("ALTER TABLE events SET TBLPROPERTIES ('source.split.target-size' = '1 kb')")
      sql("""INSERT INTO events
            |SELECT /*+ COALESCE(1) */ CAST(id AS INT), CAST(id % 8 AS INT), CAST(id AS INT),
            |       true, 1, 0 FROM range(4096)""".stripMargin)
      val query =
        """SELECT g, COUNT(DISTINCT v) AS n, MAX(v) FILTER (WHERE enabled) AS peak
          |FROM events GROUP BY g""".stripMargin
      val initial = createAndCheck(query)
      val stableId = groupRowIds(1)

      val narrow = (4096 until 4105).foldLeft(initial) {
        (previous, id) =>
          sql(s"INSERT INTO events VALUES ($id, 0, $id, true, 1, 0)")
          refreshAndCheck(query, previous, 1)
      }
      assert(groupRowIds(1) == stableId)
      assert(narrow.totalRecordCount() > 16)

      sql("""INSERT INTO events
            |SELECT /*+ COALESCE(1) */ CAST(id AS INT), CAST(id % 8 AS INT), CAST(id AS INT),
            |       true, 1, 0 FROM range(4112, 4120)""".stripMargin)
      sql("REFRESH MATERIALIZED VIEW group_mv")
      checkResult(query)
      val rebuilt = checkProgress()
      assert(rebuilt.id() == narrow.id() + 1L)
      assert(rebuilt.commitKind() == Snapshot.CommitKind.OVERWRITE)
    }
  }

  for (queryInReader <- Seq(false, true)) {
    test(s"prune indexed rows and retain unindexed rows with query-in-reader=$queryInReader") {
      withTable("events", "group_mv") {
        createEvents()
        sql(s"""ALTER TABLE events SET TBLPROPERTIES (
               |  'global-index.query-in-reader.enabled' = '$queryInReader',
               |  'scalar-index.search-mode' = 'fast')""".stripMargin)
        sql("INSERT INTO events VALUES (1, 10, 10, true, 1, 0)")
        sql("""INSERT INTO events SELECT /*+ COALESCE(1) */ * FROM VALUES
              |(2, 0, 20, true, 1, 0), (3, 100, 30, true, 1, 0)""".stripMargin)
        sql(
          s"CALL sys.create_global_index(table => '$dbName0.events', index_column => 'g', " +
            "index_type => 'btree')")
        sql("INSERT INTO events VALUES (4, 10, 35, true, 1, 0)")
        val query = "SELECT g, MEDIAN(v) AS p50 FROM events GROUP BY g"
        val initial = createAndCheck(query)
        val source = table("events")
        val predicate = new PredicateBuilder(source.rowType())
          .equal(source.rowType().getFieldIndex("g"), Int.box(10))
        val splits = planSourceSplits(source, source.rowType(), predicate).asScala
        assert(splits.exists(_.isInstanceOf[IndexQuerySplit]) == queryInReader)
        val unrelated = source
          .store()
          .newScan()
          .withRowRanges(Collections.singletonList(new Range(1, 2)))
          .plan()
          .files()
          .get(0)
          .file()
          .fileName()

        sql("UPDATE events SET v = 15 WHERE id = 1")
        withUnreadableFile(source, unrelated, corrupt = true) {
          sql("REFRESH MATERIALIZED VIEW group_mv")
        }
        checkResult(query)
        val latest = checkProgress()
        assert(latest.nextRowId() == initial.nextRowId().longValue() + 1L)

        if (!queryInReader) {
          val index =
            source.store().newIndexFileHandler().scan("btree").get(0).indexFile().fileName()
          sql("UPDATE events SET v = 17 WHERE id = 1")
          withUnreadableFile(source, index) {
            sql("REFRESH MATERIALIZED VIEW group_mv")
          }
          checkResult(query)
          assert(checkProgress().nextRowId() == latest.nextRowId().longValue() + 1L)
        }
      }
    }
  }

  test("keep affected group replay when large source column files are unreferenced") {
    withTable("events", "group_mv") {
      sql(s"""CREATE TABLE events (id INT, v INT, padding STRING, g INT)
             |PARTITIONED BY (g) $dataEvolutionProperties""".stripMargin)
      sql("ALTER TABLE events SET TBLPROPERTIES ('source.split.target-size' = '1 kb')")
      sql("INSERT INTO events VALUES (1, 10, NULL, 0), (2, 20, NULL, 1)")
      sql("""INSERT INTO events
            |SELECT CAST(id AS INT), CAST(id AS INT), CAST(NULL AS STRING), CAST(id % 2 AS INT) + 2
            |FROM range(4096)""".stripMargin)
      sql("""UPDATE events SET padding = concat_ws('', transform(
            |  sequence(1, 2048), seed -> sha2(concat_ws(':', id, seed), 256)
            |)) WHERE g IN (0, 1)""".stripMargin)
      val query = "SELECT g, COUNT(DISTINCT v) AS n, MIN(v) AS low FROM events GROUP BY g"
      val initial = createAndCheck(query)
      val stableId = groupRowIds(2)

      sql("INSERT INTO events VALUES (4097, 11, NULL, 0), (4098, 21, NULL, 1)")
      refreshAndCheck(query, initial, 2)
      assert(groupRowIds(2) == stableId)
    }
  }

  test("refresh a grouping expression that needs the original guarded input") {
    withTable("events", "group_mv") {
      withSparkSQLConf("spark.sql.ansi.enabled" -> "true") {
        createEvents("STRING")
        sql("INSERT INTO events VALUES (1, 1, '10', true, 1, 0), (2, 2, 'bad', false, 1, 0)")
        val query = """SELECT CAST(v AS INT) AS k, COUNT(*) AS n FROM events
                      |WHERE enabled GROUP BY CAST(v AS INT)""".stripMargin
        createAndCheck(query)
        sql("INSERT INTO events VALUES (3, 1, '20', true, 1, 0), (4, 2, 'bad', false, 1, 0)")
        sql("REFRESH MATERIALIZED VIEW group_mv")
        checkResult(query)
        assert(checkProgress().commitKind() == Snapshot.CommitKind.OVERWRITE)
        checkAnswer(sql("SELECT * FROM group_mv"), Seq(Row(10, 1L), Row(20, 1L)))
      }
    }
  }

  test("reject grouping shapes and aggregate functions outside the supported scope") {
    withTable("events", "group_mv") {
      createEvents()
      val unsupported = Seq(
        "SELECT CAST(g AS DOUBLE), COUNT(*) FROM events GROUP BY CAST(g AS DOUBLE)",
        "SELECT g, FIRST(v) FROM events GROUP BY g",
        "SELECT g, SUM(DISTINCT v) FROM events GROUP BY g"
      )
      unsupported.foreach {
        query =>
          val failure = intercept[IllegalArgumentException] {
            sql(s"CREATE MATERIALIZED VIEW group_mv AS $query")
          }
          assert(failure.getMessage.contains("materialized"))
          assert(!spark.catalog.tableExists("group_mv"))
      }
    }
  }

  private def createEvents(valueType: String = "INT"): Unit =
    sql(s"""CREATE TABLE events (
           |  id INT, g INT, v $valueType, enabled BOOLEAN, marker INT, unrelated INT
           |) $dataEvolutionProperties""".stripMargin)

  private def createAndCheck(query: String): Snapshot = {
    sql(s"CREATE MATERIALIZED VIEW group_mv AS $query")
    checkResult(query)
    checkProgress()
  }

  private def refreshAndCheck(query: String, previous: Snapshot, added: Long): Snapshot = {
    sql("REFRESH MATERIALIZED VIEW group_mv")
    checkResult(query)
    val snapshot = checkProgress()
    assert(snapshot.id() == previous.id() + 1L)
    assert(snapshot.nextRowId() == previous.nextRowId().longValue() + added)
    snapshot
  }

  private def checkResult(query: String): Unit =
    checkAnswer(sql("SELECT * FROM group_mv"), sql(query).collect().toSeq)

  private def checkProgress(): Snapshot = {
    val source = table("events")
    val manager = source.snapshotManager()
    val latest = Option(manager.latestSnapshot())
    val identity = source.name()
    val snapshot = table("group_mv").snapshotManager().latestSnapshot()
    val state = snapshot.refreshState()
    assert(
      state.sourceSnapshots().asScala.toMap == Map(identity -> latest.map(_.id()).getOrElse(0L)))
    snapshot
  }

  private def table(name: String): FileStoreTable =
    paimonCatalog.getTable(Identifier.create(dbName0, name)).asInstanceOf[FileStoreTable]

  private def groupRowIds: Map[Int, Long] = {
    val target = table("group_mv")
    val readType = rowTypeWithRowId(target.rowType()).project(Seq("g", ROW_ID.name()).asJava)
    val reader = target.newReadBuilder().withReadType(readType)
    val rows = new RecordReaderIterator(reader.newRead().createReader(reader.newScan().plan()))
    try rows.asScala.filterNot(_.isNullAt(0)).map(row => row.getInt(0) -> row.getLong(1)).toMap
    finally rows.close()
  }

  private def withUnreadableFile[T](table: FileStoreTable, name: String, corrupt: Boolean = false)(
      read: => T): T = {
    val io = table.fileIO()
    val original = io.listFiles(table.location(), true).find(_.getPath.getName == name).get.getPath
    val saved = new Path(table.location(), "unrelated-data-backup")
    assert(io.rename(original, saved))
    try {
      if (corrupt) io.newOutputStream(original, false).close()
      read
    } finally {
      if (corrupt) io.deleteQuietly(original)
      assert(io.rename(saved, original))
    }
  }
}
