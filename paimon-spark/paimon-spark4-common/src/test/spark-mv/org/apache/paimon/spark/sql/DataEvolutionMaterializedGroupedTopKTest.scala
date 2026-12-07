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

import org.apache.paimon.{Snapshot, TableType}
import org.apache.paimon.fs.Path
import org.apache.paimon.spark.PaimonSparkTestWithRestCatalogBase
import org.apache.paimon.table.FileStoreTable
import org.apache.paimon.utils.ExceptionUtils

import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.analysis.TableAlreadyExistsException

import scala.collection.JavaConverters._

class DataEvolutionMaterializedGroupedTopKTest extends DataEvolutionMaterializedQueryTestBase {

  private val stageName = "pose_mv__mv_groups"
  private val definition =
    "SELECT g, COUNT(*) AS n FROM events GROUP BY g ORDER BY n DESC, g ASC NULLS LAST LIMIT 2"

  test("incrementally refresh through a catalog intermediate") {
    withTable("events", "pose_mv", stageName) {
      sql(s"CREATE TABLE events (id INT, g INT) TBLPROPERTIES ($dataEvolutionOptions)")
      createView(definition)
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq.empty[Row])
      val target = table("pose_mv")
      val stage = table(stageName)
      assert(paimonCatalog.listTables(dbName0).contains(stageName))
      assert(stage.coreOptions().`type`() == TableType.TABLE)
      assert(stage.coreOptions().dataEvolutionEnabled())
      assert(stage.location().getParent == target.location().getParent)

      def refresh(): Unit = {
        sql("REFRESH MATERIALIZED VIEW pose_mv")
        checkSourcePositions(snapshot(stage), Seq("events"))
        checkIntermediatePosition(stage)
      }

      insertEvents("(1, 10), (2, 10), (3, 10), (4, 20), (5, 20), (6, 30), (7, 40)")
      refresh()
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(10, 3L), Row(20, 2L)))
      checkAnswer(
        sql(s"SELECT * FROM $stageName"),
        Seq(Row(10, 3L), Row(20, 2L), Row(30, 1L), Row(40, 1L)))
      val initialStage = snapshot(stage)
      val initialTarget = targetSnapshot
      val source = table("events")
      val originalFile = deltaFiles(source, snapshot(source)).head.fileName()

      insertEvents("(8, 40)")
      withUnavailableDataFile(source, originalFile) {
        refresh()
      }
      val outsideStage = snapshot(stage)
      val outsideTarget = targetSnapshot
      assert(outsideStage.nextRowId() == initialStage.nextRowId().longValue() + 1L)
      assert(outsideTarget.id() == initialTarget.id() + 1L)
      assert(outsideTarget.nextRowId() == initialTarget.nextRowId())
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(10, 3L), Row(20, 2L)))

      val kept = targetSql("SELECT _ROW_ID FROM pose_mv WHERE g = 10").head()
      insertEvents("(9, 40)")
      refresh()
      val promoted = targetSnapshot
      assert(promoted.nextRowId() == outsideTarget.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(10, 3L), Row(40, 3L)))
      checkAnswer(targetSql("SELECT _ROW_ID FROM pose_mv WHERE g = 10"), kept)

      sql("DELETE FROM events WHERE g = 10")
      refresh()
      val refilled = targetSnapshot
      assert(refilled.nextRowId() == promoted.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT * FROM pose_mv"), sql(definition).collect().toSeq)
      val lastStage = snapshot(stage)
      refresh()
      assert(targetSnapshot.id() == refilled.id())
      assert(snapshot(stage).id() == lastStage.id())
    }
  }

  Seq(false, true).foreach {
    failFinal =>
      test(s"refresh cached intermediate rows when the final commit fails = $failFinal") {
        withTable("events", "pose_mv", stageName) {
          sql(s"CREATE TABLE events (g INT) TBLPROPERTIES ($dataEvolutionOptions)")
          insertEvents("(1), (1), (2)")
          createView("SELECT g, COUNT(*) AS n FROM events GROUP BY g ORDER BY n DESC, g LIMIT 1")
          if (failFinal) {
            sql(
              "ALTER TABLE pose_mv SET TBLPROPERTIES ('commit.callbacks'='example.AbsentCommitCallback')")
          }
          val stage = table(stageName)
          val initialStage = snapshot(stage)
          val initialTarget = targetSnapshot
          def countFromStage(): Long =
            sql(s"SELECT n FROM $stageName WHERE g = 2").head().getLong(0)

          val cachedWithRowId = sql(s"SELECT _ROW_ID, n FROM $stageName WHERE g = 2").cache()
          val cachedCounts =
            try {
              assert(cachedWithRowId.head().getLong(1) == 1L)
              sql(s"CACHE TABLE $stageName")
              assert(countFromStage() == 1L)
              insertEvents("(2), (2)")
              if (failFinal) {
                val error = intercept[Exception](sql("REFRESH MATERIALIZED VIEW pose_mv"))
                assert(
                  ExceptionUtils.findThrowable(error, classOf[ClassNotFoundException]).isPresent)
                assert(targetSnapshot.id() == initialTarget.id())
                checkAnswer(sql("SELECT * FROM pose_mv"), Row(1, 2L))
              } else {
                sql("REFRESH MATERIALIZED VIEW pose_mv")
                assert(targetSnapshot.id() == initialTarget.id() + 1L)
                checkAnswer(sql("SELECT * FROM pose_mv"), Row(2, 3L))
              }
              assert(snapshot(stage).id() == initialStage.id() + 1L)
              (countFromStage(), cachedWithRowId.head().getLong(1))
            } finally {
              cachedWithRowId.unpersist()
              sql(s"UNCACHE TABLE IF EXISTS $stageName")
            }
          assert(countFromStage() == 3L)
          assert(cachedCounts == (3L, 3L))
        }
      }
  }

  test("retry the terminal refresh from the committed intermediate snapshot") {
    withTable("events", "pose_mv", stageName) {
      sql(s"CREATE TABLE events (g INT) TBLPROPERTIES ($dataEvolutionOptions)")
      insertEvents("(1), (1), (1), (2), (2), (3), (3)")
      createView(definition)
      val initial = targetSnapshot
      val stage = table(stageName)
      val initialStage = snapshot(stage)

      insertEvents("(3), (3)")
      sql(
        "ALTER TABLE pose_mv SET TBLPROPERTIES ('commit.callbacks'='example.AbsentCommitCallback')")
      val error = intercept[Exception](sql("REFRESH MATERIALIZED VIEW pose_mv"))
      assert(ExceptionUtils.findThrowable(error, classOf[ClassNotFoundException]).isPresent)
      val publishedStage = snapshot(stage)
      assert(publishedStage.id() == initialStage.id() + 1L)
      checkSourcePositions(publishedStage, Seq("events"))
      assert(targetSnapshot.id() == initial.id())
      assert(targetSnapshot.refreshState() == initial.refreshState())
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(1, 3L), Row(2, 2L)))

      sql("ALTER TABLE pose_mv UNSET TBLPROPERTIES ('commit.callbacks')")
      spark.newSession().sql(s"REFRESH MATERIALIZED VIEW paimon.$dbName0.pose_mv")
      assert(snapshot(stage).id() == publishedStage.id())
      assert(targetSnapshot.id() == initial.id() + 1L)
      assert(targetSnapshot.nextRowId() == initial.nextRowId().longValue() + 1L)
      checkIntermediatePosition(stage)
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(1, 3L), Row(3, 4L)))
    }
  }

  test("refresh partitioned Top-K from committed changes to grouped rows") {
    withTable("events", "pose_mv", stageName) {
      sql(
        s"CREATE TABLE events (id INT, region INT, sku INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val partitioned =
        """WITH products AS (
          |  SELECT region, sku, COUNT(*) AS n FROM events GROUP BY region, sku
          |), ranked AS (
          |  SELECT region, sku, n, ROW_NUMBER() OVER (PARTITION BY region ORDER BY n DESC, sku) AS rn
          |  FROM products
          |)
          |SELECT region, sku, n FROM ranked WHERE rn <= 2""".stripMargin
      createView(partitioned)
      val stage = table(stageName)
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq.empty[Row])

      def refresh(): Unit = {
        sql("REFRESH MATERIALIZED VIEW pose_mv")
        checkSourcePositions(snapshot(stage), Seq("events"))
        checkIntermediatePosition(stage)
      }

      insertEvents(
        "(1, 1, 10), (2, 1, 10), (3, 1, 20), (4, 1, 20), (5, 1, 30), (6, 1, 40), " +
          "(7, 2, 10), (8, 2, 20), (9, NULL, 50)")
      refresh()
      checkAnswer(sql("SELECT * FROM pose_mv"), sql(partitioned))
      val initial = targetSnapshot
      val otherRegion = targetSql("SELECT _ROW_ID FROM pose_mv WHERE region = 2").collect().toSeq
      val source = table("events")
      val history = deltaFiles(source, snapshot(source)).head.fileName()

      insertEvents("(10, 1, 30)")
      withUnavailableDataFile(source, history) {
        refresh()
      }
      val outside = targetSnapshot
      assert(outside.id() == initial.id() + 1L)
      assert(outside.nextRowId() == initial.nextRowId())
      checkAnswer(sql(s"SELECT n FROM $stageName WHERE region = 1 AND sku = 30"), Row(2L))
      checkAnswer(sql("SELECT * FROM pose_mv"), sql(partitioned))

      deleteWithDv(1)
      deleteWithDv(2)
      refresh()
      checkAnswer(sql("SELECT sku FROM pose_mv WHERE region = 1"), Seq(Row(20), Row(30)))
      checkAnswer(sql(s"SELECT sku FROM $stageName WHERE region = 1 AND sku = 10"), Seq.empty[Row])
      val beforeMove = targetSnapshot
      val beforeMoveStage = snapshot(stage)

      sql("UPDATE events SET region = NULL WHERE id = 5")
      sql(
        "ALTER TABLE pose_mv SET TBLPROPERTIES ('commit.callbacks'='example.AbsentCommitCallback')")
      val error = intercept[Exception](sql("REFRESH MATERIALIZED VIEW pose_mv"))
      assert(ExceptionUtils.findThrowable(error, classOf[ClassNotFoundException]).isPresent)
      val publishedStage = snapshot(stage)
      assert(publishedStage.id() == beforeMoveStage.id() + 1L)
      checkSourcePositions(publishedStage, Seq("events"))
      assert(targetSnapshot.id() == beforeMove.id())

      sql("ALTER TABLE pose_mv UNSET TBLPROPERTIES ('commit.callbacks')")
      refresh()
      assert(snapshot(stage).id() == publishedStage.id())
      checkAnswer(sql("SELECT * FROM pose_mv"), sql(partitioned))
      checkAnswer(targetSql("SELECT _ROW_ID FROM pose_mv WHERE region = 2"), otherRegion)
      val refreshed = targetSnapshot
      refresh()
      assert(targetSnapshot.id() == refreshed.id())
      assert(snapshot(stage).id() == publishedStage.id())
    }
  }

  test("refresh a partitioned top-K with a reserved intermediate alias directly") {
    withTable("events", "pose_mv", stageName) {
      sql(s"CREATE TABLE events (g INT, h INT) TBLPROPERTIES ($dataEvolutionOptions)")
      insertEvents("(1, 10), (1, 20), (1, 20), (2, 30)")
      val definition =
        """WITH counts AS (
          |  SELECT g AS rowkind, h, COUNT(*) AS n FROM events GROUP BY g,h
          |), ranked AS (
          |  SELECT h, n, ROW_NUMBER() OVER (PARTITION BY rowkind ORDER BY n DESC, h) AS rn
          |  FROM counts
          |)
          |SELECT h, n FROM ranked WHERE rn <= 1""".stripMargin
      createView(definition)
      checkSourcePositions(targetSnapshot, Seq("events"))
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(20, 2L), Row(30, 1L)))

      insertEvents("(1, 10), (1, 10)")
      checkQueryRefresh("*", definition, Seq("events"))
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(10, 3L), Row(30, 1L)))
      assert(!paimonCatalog.listTables(dbName0).contains(stageName))
    }
  }

  test("remove the catalog intermediate when initial MV population fails") {
    withTable("events", "pose_mv", stageName) {
      sql(s"CREATE TABLE events (g INT) TBLPROPERTIES ($dataEvolutionOptions)")
      insertEvents("(1), (2)")
      val source = table("events")
      val targetPath = new Path(source.location().getParent, "pose_mv")
      val stagePath = new Path(targetPath.getParent, stageName)
      withSparkSQLConf(
        s"spark.paimon.paimon.$dbName0.pose_mv.commit.callbacks" -> "example.AbsentCommitCallback") {
        val error = intercept[Exception](createView(definition))
        assert(ExceptionUtils.findThrowable(error, classOf[ClassNotFoundException]).isPresent)
      }
      assert(!source.fileIO().exists(stagePath))
      assert(!source.fileIO().exists(targetPath))
      assert(!paimonCatalog.listTables(dbName0).contains(stageName))

      createView(definition)
      checkIntermediatePosition(table(stageName))
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(1, 1L), Row(2, 1L)))
    }
  }

  test("preserve a table occupying the generated intermediate name") {
    withTable("events", "pose_mv", stageName) {
      sql(s"CREATE TABLE events (g INT) TBLPROPERTIES ($dataEvolutionOptions)")
      insertEvents("(1)")
      sql(s"CREATE TABLE $stageName (sentinel INT)")
      sql(s"INSERT INTO $stageName VALUES (42)")

      intercept[TableAlreadyExistsException](createView(definition))
      assert(!paimonCatalog.listTables(dbName0).contains("pose_mv"))
      checkAnswer(sql(s"SELECT sentinel FROM $stageName"), Row(42))
    }
  }

  test("check the recorded snapshot source before refreshing the intermediate") {
    withTable("events", "pose_mv", stageName) {
      sql(s"CREATE TABLE events (g INT) TBLPROPERTIES ($dataEvolutionOptions)")
      insertEvents("(1)")
      createView(definition)
      val initial = targetSnapshot
      sql(s"DROP TABLE $stageName")
      sql(
        s"CREATE TABLE $stageName (g INT, n BIGINT NOT NULL) TBLPROPERTIES ($dataEvolutionOptions)")
      sql(s"INSERT INTO $stageName VALUES (42, 9)")

      val error = intercept[Exception](sql("REFRESH MATERIALIZED VIEW pose_mv"))
      assert(error.toString.contains("does not match the view's source snapshot"))
      assert(targetSnapshot.id() == initial.id())
      checkAnswer(sql(s"SELECT * FROM $stageName"), Row(42, 9L))
    }
  }

  private def snapshot(table: FileStoreTable): Snapshot = table.snapshotManager().latestSnapshot()

  private def checkIntermediatePosition(stage: FileStoreTable): Unit =
    assert(
      targetSnapshot.refreshState().sourceSnapshots().asScala.toMap ==
        Map(stageName -> Long.box(snapshot(stage).id())))
}

class DataEvolutionMaterializedGroupedTopKRestTest extends PaimonSparkTestWithRestCatalogBase {

  test("refresh through an intermediate in a REST catalog") {
    withTable("events", "pose_mv", "pose_mv__mv_groups") {
      sql("""CREATE TABLE events (g INT) TBLPROPERTIES (
            |'bucket'='-1', 'row-tracking.enabled'='true',
            |'data-evolution.enabled'='true', 'deletion-vectors.enabled'='true')""".stripMargin)
      sql("INSERT INTO events VALUES (1), (1), (2)")
      sql(
        "CREATE MATERIALIZED VIEW pose_mv AS SELECT g, COUNT(*) AS n FROM events " +
          "GROUP BY g ORDER BY n DESC, g LIMIT 1")
      checkAnswer(sql("SELECT * FROM pose_mv__mv_groups"), Seq(Row(1, 2L), Row(2, 1L)))
      checkAnswer(sql("SELECT * FROM pose_mv"), Row(1, 2L))

      sql("INSERT INTO events VALUES (2), (2)")
      sql("REFRESH MATERIALIZED VIEW pose_mv")
      checkAnswer(sql("SELECT * FROM pose_mv__mv_groups"), Seq(Row(1, 2L), Row(2, 3L)))
      checkAnswer(sql("SELECT * FROM pose_mv"), Row(2, 3L))
    }
  }
}
