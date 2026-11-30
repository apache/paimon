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

import org.apache.paimon.{CoreOptions, Snapshot}
import org.apache.paimon.catalog.Identifier
import org.apache.paimon.fs.Path
import org.apache.paimon.predicate.PredicateBuilder
import org.apache.paimon.reader.RecordReaderIterator
import org.apache.paimon.spark.{PaimonSparkTestBase, SparkCatalog}
import org.apache.paimon.spark.catalog.WithPaimonCatalog
import org.apache.paimon.table.FileStoreTable
import org.apache.paimon.table.SpecialFields.{rowTypeWithRowId, ROW_ID}
import org.apache.paimon.table.source.DataSplit
import org.apache.paimon.utils.Range

import org.apache.spark.SparkConf
import org.apache.spark.sql.Row

import java.nio.file.{Files, Paths}
import java.nio.file.attribute.FileTime
import java.util.Collections

import scala.collection.JavaConverters._

class DataEvolutionMaterializedJoinViewTest extends PaimonSparkTestBase {

  override protected def sparkConf: SparkConf =
    super.sparkConf.set("spark.driver.maxResultSize", "512k")

  Seq(
    ("LEFT OUTER", "events", "annotations", "e", "a"),
    ("RIGHT OUTER", "annotations", "events", "a", "e")).foreach {
    case (join, preserved, peer, primary, secondary) =>
      test(s"refresh a $join join with an empty peer and changes to unmatched rows") {
        withTable("events", "annotations", "pose_mv") {
          createSources("INT")
          sql(s"INSERT INTO $preserved VALUES (1, 7, 10), (2, NULL, 20), (3, 9, 30)")
          val query = s"SELECT $primary.id AS id, $primary.value AS value, " +
            s"$secondary.id AS peer_id FROM events e $join JOIN annotations a ON e.k = a.k"
          val initial = createAndCheck(query)
          checkAnswer(
            sql("SELECT * FROM pose_mv"),
            Seq(Row(1, 10, null), Row(2, 20, null), Row(3, 30, null)))

          val stable = rowIds("id").find(_._1 == 3).get

          sql(s"INSERT INTO $peer VALUES (11, 20, 1), (12, 7, 2), (13, NULL, 3)")
          val matched = refreshAndCheck(query)
          assert(matched.nextRowId() == initial.nextRowId().longValue() + 1L)
          assert(rowIds("id").contains(stable))
          checkAnswer(
            sql("SELECT * FROM pose_mv"),
            Seq(Row(1, 10, 12), Row(2, 20, null), Row(3, 30, null)))

          sql(s"UPDATE $preserved SET value = 21 WHERE id = 2")
          val updatedNull = refreshAndCheck(query)
          assert(updatedNull.nextRowId() == matched.nextRowId().longValue() + 1L)
          val beforeNullPeerDelete = rowIds("id").toMap
          sql(s"DELETE FROM $peer WHERE id = 13")
          val nullPeerDeleted = refreshAndCheck(query)
          assert(nullPeerDeleted.nextRowId() == updatedNull.nextRowId())
          assert(rowIds("id").toMap == beforeNullPeerDelete)

          val beforeDelete = table(peer).latestSnapshot().get()
          sql(s"DELETE FROM $peer WHERE id = 12")
          assert(table(peer).latestSnapshot().get().indexManifest() != beforeDelete.indexManifest())
          val unmatched = refreshAndCheck(query)
          assert(unmatched.nextRowId() == nullPeerDeleted.nextRowId().longValue() + 1L)
          checkAnswer(
            sql("SELECT * FROM pose_mv"),
            Seq(Row(1, 10, null), Row(2, 21, null), Row(3, 30, null)))
          assert(rowIds("id").contains(stable))
        }
      }
  }

  test("refresh FULL OUTER NULL keys without reading an unaffected NULL group") {
    withTable("events", "annotations", "pose_mv") {
      createSources("INT")
      sql("INSERT INTO events VALUES (1, NULL, 10)")
      sql("INSERT INTO events VALUES (3, NULL, 30)")
      sql("INSERT INTO events VALUES (2, 7, 20)")
      sql("INSERT INTO annotations VALUES (11, NULL, 1)")
      sql("INSERT INTO annotations VALUES (13, NULL, 3)")
      sql("INSERT INTO annotations VALUES (12, 7, 2)")
      val query =
        """SELECT e.id AS event_id, a.id AS annotation_id, coalesce(e.value, a.value) AS value
          |FROM events e FULL OUTER JOIN annotations a ON e.k = a.k""".stripMargin

      def fileAtRowId(input: FileStoreTable, rowId: Long): String = input
        .store()
        .newScan()
        .withRowRanges(Collections.singletonList(new Range(rowId, rowId)))
        .plan()
        .files()
        .get(0)
        .file()
        .fileName()

      val events = table("events")
      val annotations = table("annotations")
      val leftNullFile = fileAtRowId(events, 0L)
      val stableLeftNullFile = fileAtRowId(events, 1L)
      val rightNullFile = fileAtRowId(annotations, 0L)
      val stableRightNullFile = fileAtRowId(annotations, 1L)
      val initial = createAndCheck(query)
      val originalRightId = rowIds("annotation_id").find(_._1 == 11).get

      sql("UPDATE events SET value = 11 WHERE id = 1")
      withUnavailableFile(annotations, rightNullFile) {
        withUnavailableFile(events, stableLeftNullFile) {
          sql("REFRESH MATERIALIZED VIEW pose_mv")
        }
      }
      val refreshed = checkResultAndProgress(query)
      assert(refreshed.id() == initial.id() + 1L)
      assert(refreshed.nextRowId() == initial.nextRowId().longValue() + 1L)
      assert(rowIds("annotation_id").contains(originalRightId))
      val originalLeftId = rowIds("event_id").find(_._1 == 1).get

      sql("UPDATE annotations SET k = NULL WHERE id = 12")
      withUnavailableFile(events, leftNullFile) {
        withUnavailableFile(annotations, stableRightNullFile) {
          sql("REFRESH MATERIALIZED VIEW pose_mv")
        }
      }
      val moved = checkResultAndProgress(query)
      assert(moved.id() == refreshed.id() + 1L)
      assert(moved.nextRowId() == refreshed.nextRowId().longValue() + 2L)
      assert(rowIds("event_id").contains(originalLeftId))
      assert(rowIds("annotation_id").contains(originalRightId))
    }
  }

  test("refresh a FULL OUTER join through first matches and moves to NULL on both inputs") {
    withTable("events", "annotations", "pose_mv") {
      createSources("INT")
      sql("INSERT INTO events VALUES (1, 7, 10), (2, NULL, 20), (3, 9, 30)")
      sql("INSERT INTO annotations VALUES (11, 8, 1), (12, NULL, 2), (13, 9, 3)")
      val query =
        """SELECT e.id AS event_id, a.id AS annotation_id
          |FROM events e FULL OUTER JOIN annotations a ON e.k = a.k""".stripMargin
      val initial = createAndCheck(query)
      val stable = rowIds("event_id").find(_._1 == 3).get
      checkAnswer(
        sql("SELECT * FROM pose_mv"),
        Seq(Row(1, null), Row(2, null), Row(null, 11), Row(null, 12), Row(3, 13)))

      sql("INSERT INTO events VALUES (4, 8, 40)")
      sql("INSERT INTO annotations VALUES (14, 7, 4)")
      val paired = refreshAndCheck(query)
      assert(paired.nextRowId() == initial.nextRowId().longValue() + 2L)
      checkAnswer(
        sql("SELECT * FROM pose_mv"),
        Seq(Row(1, 14), Row(4, 11), Row(2, null), Row(null, 12), Row(3, 13)))

      sql("UPDATE events SET k = NULL WHERE id = 4")
      sql("UPDATE annotations SET k = NULL WHERE id = 14")
      val unpaired = refreshAndCheck(query)
      assert(unpaired.nextRowId() == paired.nextRowId().longValue() + 4L)
      checkAnswer(
        sql("SELECT * FROM pose_mv"),
        Seq(
          Row(1, null),
          Row(2, null),
          Row(4, null),
          Row(null, 11),
          Row(null, 12),
          Row(null, 14),
          Row(3, 13)))

      sql("DELETE FROM events WHERE id = 2")
      sql("DELETE FROM annotations WHERE id = 12")
      val deleted = refreshAndCheck(query)
      assert(deleted.nextRowId() == unpaired.nextRowId())
      assert(rowIds("event_id").contains(stable))
    }
  }

  Seq("LEFT OUTER", "FULL OUTER").foreach {
    join =>
      test(s"evaluate WHERE against the null-extended rows of a $join join") {
        withTable("events", "annotations", "pose_mv") {
          createSources("INT")
          sql("INSERT INTO events VALUES (1, 7, 10), (2, 8, 20)")
          sql("INSERT INTO annotations VALUES (11, 7, 1)")
          val query =
            s"""SELECT e.id FROM events e $join JOIN annotations a ON e.k = a.k
               |WHERE a.value IS NULL""".stripMargin
          val initial = createAndCheck(query)
          checkAnswer(sql("SELECT * FROM pose_mv"), Row(2))
          val stable = rowIds("id").head

          sql("UPDATE annotations SET value = NULL WHERE id = 11")
          val included = refreshAndCheck(query)
          assert(included.nextRowId() == initial.nextRowId().longValue() + 1L)
          checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(1), Row(2)))
          sql("UPDATE annotations SET value = 1 WHERE id = 11")
          val excluded = refreshAndCheck(query)
          assert(excluded.nextRowId() == included.nextRowId())
          assert(rowIds("id") == Seq(stable))
        }
      }
  }

  test("preserve duplicate projected FULL OUTER results without the join key") {
    withTable("events", "annotations", "pose_mv") {
      createSources("INT")
      sql("INSERT INTO events VALUES (1, 7, 10), (2, 8, 10), (3, 80, 999), (4, NULL, 5)")
      sql("INSERT INTO annotations VALUES (12, 9, 20), (13, 80, 800), (14, NULL, 5)")
      val query = """SELECT coalesce(e.value, a.value) AS value
                    |FROM events e FULL OUTER JOIN annotations a ON e.k = a.k""".stripMargin
      val initial = createAndCheck(query)
      val initialIds = rowIds("value").toSet

      sql("INSERT INTO annotations VALUES (11, 7, 100)")
      val matched = refreshAndCheck(query)
      assert(matched.nextRowId() == initial.nextRowId())
      assert(rowIds("value").toSet == initialIds)

      sql("DELETE FROM events WHERE id = 1")
      val unmatched = refreshAndCheck(query)
      assert(unmatched.nextRowId() == matched.nextRowId().longValue() + 1L)
      checkAnswer(
        sql("SELECT * FROM pose_mv"),
        Seq(Row(5), Row(5), Row(10), Row(20), Row(100), Row(999)))

      val beforeMove = rowIds("value").toSet
      sql("UPDATE annotations SET k = NULL WHERE id = 12")
      assert(refreshAndCheck(query).nextRowId() == unmatched.nextRowId())
      assert(rowIds("value").toSet == beforeMove)
    }
  }

  Seq("LEFT SEMI", "LEFT ANTI").foreach {
    join =>
      test(s"refresh a $join join when peer membership changes") {
        withTable("events", "annotations", "pose_mv") {
          createSources("INT")
          sql("INSERT INTO events VALUES (1, 7, 10), (2, 8, 20), (3, NULL, 30), (4, 9, 40)")
          sql("INSERT INTO annotations VALUES (11, 7, 1), (12, 7, 2), (13, NULL, 3), (14, 9, 4)")
          val semi = join == "LEFT SEMI"
          val query =
            s"SELECT e.id, e.value FROM events e $join JOIN annotations a ON e.k = a.k"
          val initial = createAndCheck(query)
          val initialIds = rowIds("id").toMap
          checkAnswer(
            sql("SELECT * FROM pose_mv"),
            if (semi) Seq(Row(1, 10), Row(4, 40)) else Seq(Row(2, 20), Row(3, 30)))

          sql("DELETE FROM annotations WHERE id = 11")
          val duplicate = refreshAndCheck(query)
          assert(duplicate.nextRowId() == initial.nextRowId())
          assert(rowIds("id").toMap == initialIds)

          sql("DELETE FROM annotations WHERE id = 12")
          val last = refreshAndCheck(query)
          assert(last.nextRowId() == duplicate.nextRowId().longValue() + (if (semi) 0L else 1L))
          sql("INSERT INTO annotations VALUES (15, 7, 5)")
          val first = refreshAndCheck(query)
          assert(first.nextRowId() == last.nextRowId().longValue() + (if (semi) 1L else 0L))

          sql("UPDATE annotations SET k = 8 WHERE id = 15")
          val moved = refreshAndCheck(query)
          assert(moved.nextRowId() == first.nextRowId().longValue() + 1L)
          val stableId = if (semi) 4 else 3
          assert(rowIds("id").toMap.apply(stableId) == initialIds(stableId))

          sql("UPDATE events SET value = 31 WHERE id = 3")
          val updated = refreshAndCheck(query)
          assert(updated.nextRowId() == moved.nextRowId().longValue() + (if (semi) 0L else 1L))
          checkAnswer(
            sql("SELECT * FROM pose_mv"),
            if (semi) Seq(Row(2, 20), Row(4, 40)) else Seq(Row(1, 10), Row(3, 31)))
        }
      }
  }

  test("require one ordinary equality for an outer or existence join") {
    withTable("events", "annotations", "pose_mv") {
      createSources("INT")
      val joins = Seq(
        "LEFT OUTER JOIN annotations a ON e.k <=> a.k",
        "FULL OUTER JOIN annotations a ON e.k = a.k AND e.id = a.id",
        "LEFT ANTI JOIN annotations a ON e.k < a.k"
      )
      joins.foreach {
        join =>
          val failure = intercept[IllegalArgumentException] {
            sql(s"CREATE MATERIALIZED VIEW pose_mv AS SELECT e.id FROM events e $join")
          }
          assert(failure.getMessage.contains("an equality JOIN of two Paimon tables"))
          assert(!spark.catalog.tableExists("pose_mv"))
      }
    }
  }

  test("require recreating the materialized view to change its join") {
    withTable("events", "annotations", "pose_mv") {
      createSources("INT")
      sql("INSERT INTO events VALUES (1, 7, 10), (2, 8, 20)")
      sql("INSERT INTO annotations VALUES (11, 7, 1)")
      val query = "SELECT e.id FROM events e INNER JOIN annotations a ON e.k = a.k"
      val initial = createAndCheck(query)
      val outer = "SELECT e.id FROM events e LEFT OUTER JOIN annotations a ON e.k = a.k"
      val property = CoreOptions.MATERIALIZED_TABLE_DEFINITION_QUERY.key()
      Seq(s"SET TBLPROPERTIES ('$property' = '$outer')", s"UNSET TBLPROPERTIES ('$property')")
        .foreach {
          change =>
            val failure = intercept[Exception] {
              sql(s"ALTER TABLE pose_mv $change")
            }
            assert(
              Iterator
                .iterate[Throwable](failure)(_.getCause)
                .takeWhile(_ != null)
                .exists(
                  error =>
                    Option(error.getMessage).exists(
                      _.contains("Recreate the materialized view to change its query definition"))))
        }

      sql("REFRESH MATERIALIZED VIEW pose_mv")
      checkAnswer(sql("SELECT * FROM pose_mv"), Row(1))
      assert(checkProgress() == initial)
    }
  }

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

  test("prune changed nonpartition files before counting affected keys") {
    withTable("events", "annotations", "pose_mv") {
      createSources("INT")
      sql("INSERT INTO events VALUES (1, 7, 10)")
      sql("INSERT INTO annotations VALUES (11, 7, 1)")
      val query =
        """SELECT e.id, e.value + a.value AS score FROM events e JOIN annotations a ON e.k = a.k
          |WHERE e.value > 0""".stripMargin
      val first = createAndCheck(query)
      val initialIds = rowIds("id")
      sql(
        "INSERT INTO events SELECT /*+ COALESCE(1) */ CAST(id + 3 AS INT), " +
          "CAST(id + 8 AS INT), -10 FROM range(129)")
      sql("INSERT INTO events VALUES (2, 7, -10)")
      val excluded = refreshAndCheck(query)
      assert(excluded.nextRowId() == first.nextRowId())
      assert(rowIds("id") == initialIds)

      sql("UPDATE events SET value = 20 WHERE id = 2")
      val included = refreshAndCheck(query)
      assert(included.nextRowId() == excluded.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(1, 11), Row(2, 21)))

      sql("UPDATE events SET value = -10 WHERE id = 2")
      val removed = refreshAndCheck(query)
      assert(removed.nextRowId() == included.nextRowId())
      assert(rowIds("id") == initialIds)
    }
  }

  Seq(("a leading constant", 1, "1 AS marker, "), ("more than 128 old rows", 129, "")).foreach {
    case (scenario, fanout, prefix) =>
      test(s"prune unrelated target files with $scenario") {
        withTable("events", "annotations", "pose_mv") {
          createSources(
            "INT",
            splitOptions = ", 'source.split.target-size' = '1 b', 'scan.max-splits-per-task' = '1'")
          sql("INSERT INTO events VALUES (1, 8, 20), (2, 7, 10)")
          sql("INSERT INTO annotations VALUES (11, 8, 1)")
          sql(s"INSERT INTO annotations SELECT CAST(id + 20 AS INT), 7, 1 FROM range($fanout)")
          val query =
            s"SELECT ${prefix}e.id, a.id AS annotation_id, e.value FROM events e " +
              "JOIN annotations a ON e.k = a.k"
          val initial = createAndCheck(query)
          val stableId = rowIds("id").find(_._1 == 1).get._2
          val target = table("pose_mv")
          val idIndex = target.rowType().getFieldIndex("id")
          val stableFile = target
            .store()
            .newScan()
            .plan()
            .files()
            .asScala
            .map(_.file())
            .find(_.valueStats().minValues().getInt(idIndex) == 1)
            .get
          assert(stableFile.rowCount() == 1L)
          val filter = new PredicateBuilder(target.rowType()).equal(idIndex, Int.box(2))
          val candidates = target
            .newReadBuilder()
            .withFilter(filter)
            .newScan()
            .plan()
            .splits()
            .asScala
            .flatMap(_.asInstanceOf[DataSplit].dataFiles().asScala.map(_.fileName()))
          assert(candidates.nonEmpty && !candidates.contains(stableFile.fileName()))

          sql("UPDATE events SET value = 30 WHERE id = 2")
          val refreshed = withUnavailableFile(target, stableFile.fileName()) {
            sql("REFRESH MATERIALIZED VIEW pose_mv")
            checkProgress()
          }
          assert(refreshed.nextRowId() == initial.nextRowId().longValue() + fanout)
          checkResultAndProgress(query)
          assert(rowIds("id").contains(1 -> stableId))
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

  test("apply Spark equality to both signed-zero source partitions") {
    withTable("events", "annotations", "pose_mv") {
      createSources("INT", partitioned = true, partitionType = "DOUBLE")
      sql("INSERT INTO events VALUES (1, 7, 10, -0.0D)")
      sql("INSERT INTO events VALUES (2, 7, 20, 0.0D)")
      sql("INSERT INTO events VALUES (3, 8, 30, 0.0D)")
      sql("INSERT INTO annotations VALUES (11, 7, 1, 0.0D), (12, 8, 3, 0.0D)")
      val query =
        """SELECT e.id, e.value + a.value AS score FROM events e JOIN annotations a ON e.k = a.k
          |WHERE e.p = 0.0D""".stripMargin
      sql(s"CREATE MATERIALIZED VIEW pose_mv AS $query")
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(1, 11), Row(2, 21), Row(3, 33)))
      val first = checkProgress()
      val stable = rowIds("id").find(_._1 == 3).get

      sql("UPDATE annotations SET value = 2 WHERE id = 11")
      sql("REFRESH MATERIALIZED VIEW pose_mv")
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(1, 12), Row(2, 22), Row(3, 33)))
      val refreshed = checkProgress()
      assert(refreshed.id() == first.id() + 1L)
      assert(refreshed.nextRowId() == first.nextRowId().longValue() + 2L)
      assert(rowIds("id").contains(stable))
    }
  }

  test("refresh a join on exact string bytes outside Parquet string bounds") {
    withTable("events", "annotations", "pose_mv") {
      createSources("STRING")
      sql("INSERT INTO events VALUES (1, CAST(X'FF' AS STRING), 10)")
      sql("INSERT INTO events VALUES (2, 'steady', 20)")
      sql("INSERT INTO annotations VALUES (11, CAST(X'FF' AS STRING), 1)")
      sql("INSERT INTO annotations VALUES (12, 'steady', 2)")
      val query =
        "SELECT e.id, e.value + a.value AS score FROM events e JOIN annotations a ON e.k = a.k"
      val first = createAndCheck(query)
      val stable = rowIds("id").find(_._1 == 2).get

      sql("UPDATE events SET value = 20 WHERE id = 1")
      val refreshed = refreshAndCheck(query)
      assert(refreshed.nextRowId() == first.nextRowId().longValue() + 1L)
      assert(rowIds("id").contains(stable))
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(1, 21), Row(2, 22)))
    }
  }

  test("track same-named filesystem sources in different warehouses independently") {
    withTempDir {
      warehouse =>
        withSparkSQLConf(
          "spark.sql.catalog.other" -> classOf[SparkCatalog].getName,
          "spark.sql.catalog.other.warehouse" -> warehouse.getCanonicalPath) {
          sql(s"CREATE DATABASE other.$dbName0")
          val remote = s"other.$dbName0.events"
          withTable("events", remote, "pose_mv") {
            createSources("INT", names = Seq("events", remote))
            sql("INSERT INTO events VALUES (1, 7, 10), (2, 8, 20)")
            sql(s"INSERT INTO $remote VALUES (11, 7, 1), (12, 8, 2)")
            val left = table("events")
            val right = spark.sessionState.catalogManager
              .catalog("other")
              .asInstanceOf[WithPaimonCatalog]
              .paimonCatalog()
              .getTable(Identifier.create(dbName0, "events"))
              .asInstanceOf[FileStoreTable]
            val schema = Paths.get(right.location().toUri.getPath, "schema", "schema-0")
            Files.setLastModifiedTime(
              schema,
              FileTime.fromMillis(left.schemaManager().earliestCreationTime()))
            assert(left.uuid() == right.uuid())
            val query =
              s"SELECT e.id, e.value + a.value AS score FROM events e JOIN $remote a ON e.k = a.k"
            sql(s"CREATE MATERIALIZED VIEW pose_mv AS $query")
            checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(1, 11), Row(2, 22)))
            val first = table("pose_mv").latestSnapshot().get()
            val state = first.refreshState()
            val cursors = state.sourceSnapshotUuids().asScala.map(_.swap).toMap
            val leftCursor = cursors(left.latestSnapshot().get().uuid())
            val rightCursor = cursors(right.latestSnapshot().get().uuid())
            assert(leftCursor != rightCursor)
            val stable = rowIds("id").find(_._1 == 2).get

            sql(s"UPDATE $remote SET value = 3 WHERE id = 11")
            sql("REFRESH MATERIALIZED VIEW pose_mv")
            checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(1, 13), Row(2, 22)))
            val refreshed = table("pose_mv").latestSnapshot().get()
            assert(refreshed.id() == first.id() + 1L)
            assert(refreshed.nextRowId() == first.nextRowId().longValue() + 1L)
            assert(rowIds("id").contains(stable))
            val progress = refreshed.refreshState()
            assert(progress.sourceSnapshots().get(leftCursor) == left.latestSnapshot().get().id())
            assert(progress.sourceSnapshots().get(rightCursor) == right.latestSnapshot().get().id())
            assert(
              progress
                .sourceSnapshotUuids()
                .get(rightCursor) == right.latestSnapshot().get().uuid())
          }
        }
    }
  }

  test("reject the same source reached through two local warehouse paths") {
    withSparkSQLConf(
      "spark.sql.catalog.path_alias" -> classOf[SparkCatalog].getName,
      "spark.sql.catalog.path_alias.warehouse" -> tempDBDir.getCanonicalFile.toURI.toString) {
      withTable("events", "pose_mv") {
        createSources("INT", names = Seq("events"))
        val failure = intercept[IllegalArgumentException] {
          sql(
            s"CREATE MATERIALIZED VIEW pose_mv AS SELECT e.id FROM events e " +
              s"JOIN path_alias.$dbName0.events a ON e.k = a.k")
        }
        assert(failure.getMessage.contains("two distinct sources"))
        assert(!spark.catalog.tableExists("pose_mv"))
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

  test("rebuild before collecting a delta that exceeds the Spark driver result limit") {
    withTable("events", "annotations", "pose_mv") {
      createSources("INT")
      sql("ALTER TABLE events ADD COLUMNS (payload STRING)")
      sql("""
            |INSERT INTO events
            |SELECT CAST(id AS INT), 7, CAST(id AS INT),
            |  concat_ws('', transform(sequence(0, 23), i -> sha2(concat(id, '/', i), 256)))
            |FROM range(2048)
            |""".stripMargin)
      sql("INSERT INTO annotations VALUES (11, 7, 1)")
      sql("""
            |CREATE MATERIALIZED VIEW pose_mv AS
            |SELECT e.id, e.payload, a.id AS version FROM events e JOIN annotations a ON e.k = a.k
            |""".stripMargin)
      val first = checkProgress()
      checkAnswer(sql("SELECT count(*) FROM pose_mv"), Row(2048L))

      sql("INSERT INTO annotations VALUES (12, 7, 2)")
      sql("REFRESH MATERIALIZED VIEW pose_mv")
      checkAnswer(
        sql("SELECT version, count(*) FROM pose_mv GROUP BY version"),
        Seq(Row(11, 2048L), Row(12, 2048L)))
      val rebuilt = checkProgress()
      assert(rebuilt.id() == first.id() + 1L)
      assert(rebuilt.commitKind() == Snapshot.CommitKind.OVERWRITE)
      assert(rebuilt.nextRowId() == first.nextRowId().longValue() + 4096L)
    }
  }

  private def createSources(
      keyType: String,
      partitioned: Boolean = false,
      splitOptions: String = "",
      partitionType: String = "INT",
      names: Seq[String] = Seq("events", "annotations")): Unit = {
    val properties = """
                       |'row-tracking.enabled' = 'true',
                       |'data-evolution.enabled' = 'true',
                       |'deletion-vectors.enabled' = 'true',
                       |'write-only' = 'true'
                       |""".stripMargin
    val fields =
      if (partitioned) s"id INT, k $keyType, value INT, p $partitionType"
      else
        s"id INT, k $keyType, value INT"
    val partitionSpec = if (partitioned) " PARTITIONED BY (p)" else ""
    names.foreach {
      name =>
        sql(s"CREATE TABLE $name ($fields)$partitionSpec TBLPROPERTIES ($properties$splitOptions)")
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
      case (key, value) => key -> Long.box(Option(value).map(_.id()).getOrElse(0L))
    })
    assert(state.sourceSnapshotUuids().asScala.toMap == sources.collect {
      case (key, value) if value != null => key -> value.uuid()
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
    try rows.asScala.filterNot(_.isNullAt(0)).map(row => row.getInt(0) -> row.getLong(1)).toList
    finally rows.close()
  }

  private def withUnavailableFile[T](table: FileStoreTable, name: String)(read: => T): T = {
    val io = table.fileIO()
    val original = io.listFiles(table.location(), true).find(_.getPath.getName == name).get.getPath
    val saved = new Path(table.location(), "unrelated-data-backup")
    assert(io.rename(original, saved))
    try read
    finally assert(io.rename(saved, original))
  }
}
