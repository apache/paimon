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

import org.apache.paimon.{CoreOptions, Snapshot, TableType}
import org.apache.paimon.catalog.Identifier
import org.apache.paimon.fs.Path
import org.apache.paimon.schema.Schema
import org.apache.paimon.spark.{PaimonSparkTestWithRestCatalogBase, Spark41MaterializedViewPlanner, SparkMaterializedQueryRefresh}
import org.apache.paimon.spark.SparkMaterializedViewIntermediateTable.INTERMEDIATE_OWNER
import org.apache.paimon.table.FileStoreTable
import org.apache.paimon.types.DataTypes
import org.apache.paimon.utils.ExceptionUtils

import org.apache.spark.sql.{PaimonUtils, Row}

import scala.collection.JavaConverters._

class DataEvolutionMaterializedGroupedTopKTest extends DataEvolutionMaterializedQueryTestBase {

  private val stageName = "pose_mv__mv_groups"
  private val definition =
    "SELECT g, COUNT(*) AS n FROM events GROUP BY g ORDER BY n DESC, g ASC NULLS LAST LIMIT 2"

  test("incrementally refresh and drop the catalog intermediate through MV SQL") {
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

      sql("DROP TABLE pose_mv")
      assert(!paimonCatalog.listTables(dbName0).contains(stageName))
      assert(!target.fileIO().exists(stage.location()))
      assert(!target.fileIO().exists(target.location()))
      checkAnswer(sql("SELECT COUNT(*) FROM events"), Row(6L))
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

  test("initialize the grouped input of an existing direct top-K view on refresh") {
    withTable("events", "pose_mv", stageName) {
      sql(s"CREATE TABLE events (g INT) TBLPROPERTIES ($dataEvolutionOptions)")
      insertEvents("(1), (1), (1), (2), (2), (3)")
      val schema = Schema
        .newBuilder()
        .column("g", DataTypes.INT())
        .column("n", DataTypes.BIGINT().notNull())
        .option("bucket", "-1")
        .option("row-tracking.enabled", "true")
        .option("data-evolution.enabled", "true")
        .option("deletion-vectors.enabled", "true")
        .option(CoreOptions.TYPE.key(), TableType.MATERIALIZED_TABLE.toString)
        .option(CoreOptions.MATERIALIZED_TABLE_DEFINITION_QUERY.key(), definition)
        .build()
      paimonCatalog.createTable(Identifier.create(dbName0, "pose_mv"), schema, false)
      val parsed = PaimonUtils.parseQueryCompat(spark.sessionState.sqlParser, definition)
      val (plan, _) =
        new Spark41MaterializedViewPlanner().analyze(spark, "paimon", Seq(dbName0), parsed)
      SparkMaterializedQueryRefresh.bind(spark, plan)(table("pose_mv"))
      val legacy = targetSnapshot
      checkSourcePositions(legacy, Seq("events"))

      sql("REFRESH MATERIALIZED VIEW pose_mv")
      val stage = table(stageName)
      checkSourcePositions(snapshot(stage), Seq("events"))
      checkIntermediatePosition(stage)
      val migrated = targetSnapshot
      assert(migrated.id() == legacy.id() + 1L)

      insertEvents("(3)")
      sql("REFRESH MATERIALIZED VIEW pose_mv")
      checkIntermediatePosition(stage)
      assert(targetSnapshot.nextRowId() == migrated.nextRowId())
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(1, 3L), Row(2, 2L)))
    }
  }

  test("use a separate catalog intermediate when data tokens are configured") {
    withTable("events", "pose_mv", stageName) {
      sql(s"CREATE TABLE events (g INT) TBLPROPERTIES ($dataEvolutionOptions)")
      insertEvents("(1), (1), (2)")
      val session = spark.newSession()
      session.conf.set("spark.sql.catalog.paimon.data-token.enabled", "true")
      session.sql(s"CREATE MATERIALIZED VIEW paimon.$dbName0.pose_mv AS $definition")

      checkIntermediatePosition(table(stageName))
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(1, 2L), Row(2, 1L)))
    }
  }

  test("preserve a table occupying the generated intermediate name") {
    withTable("events", "pose_mv", stageName) {
      sql(s"CREATE TABLE events (g INT) TBLPROPERTIES ($dataEvolutionOptions)")
      insertEvents("(1)")
      sql(s"CREATE TABLE $stageName (sentinel INT)")
      sql(s"INSERT INTO $stageName VALUES (42)")

      val error = intercept[Exception](createView(definition))
      assert(
        error.toString.contains(s"Intermediate table name $dbName0.$stageName is already in use"))
      assert(!paimonCatalog.listTables(dbName0).contains("pose_mv"))
      checkAnswer(sql(s"SELECT sentinel FROM $stageName"), Row(42))
    }
  }

  test("preserve an unrelated replacement when dropping the materialized view") {
    withTable("events", "pose_mv", stageName, "copied_groups") {
      sql(s"CREATE TABLE events (g INT) TBLPROPERTIES ($dataEvolutionOptions)")
      insertEvents("(1)")
      createView(definition)
      sql(s"CREATE TABLE copied_groups LIKE $stageName")
      assert(!table("copied_groups").schema().options().containsKey(INTERMEDIATE_OWNER))
      sql(s"DROP TABLE $stageName")
      sql(s"ALTER TABLE copied_groups RENAME TO $stageName")
      sql(s"INSERT INTO $stageName VALUES (42, 9)")

      val error = intercept[Exception](sql("REFRESH MATERIALIZED VIEW pose_mv"))
      assert(
        error.toString.contains(s"Intermediate table name $dbName0.$stageName is already in use"))
      sql("DROP TABLE pose_mv")
      checkAnswer(sql(s"SELECT * FROM $stageName"), Row(42, 9L))
    }
  }

  test("refresh and clean up the linked table after renaming the materialized view") {
    withTable("events", "pose_mv", stageName, "renamed_mv", "renamed_mv__mv_groups") {
      sql(s"CREATE TABLE events (g INT) TBLPROPERTIES ($dataEvolutionOptions)")
      insertEvents("(1), (2)")
      createView(definition)
      val stage = table(stageName)
      val initial = snapshot(stage)

      sql("ALTER TABLE pose_mv RENAME TO renamed_mv")
      insertEvents("(2)")
      sql("REFRESH MATERIALIZED VIEW renamed_mv")
      assert(snapshot(stage).id() == initial.id() + 1L)
      checkAnswer(sql("SELECT * FROM renamed_mv"), Seq(Row(1, 1L), Row(2, 2L)))
      assert(!paimonCatalog.listTables(dbName0).contains("renamed_mv__mv_groups"))

      sql("DROP TABLE renamed_mv")
      assert(!paimonCatalog.listTables(dbName0).contains(stageName))
      assert(!stage.fileIO().exists(stage.location()))
    }
  }

  private def snapshot(table: FileStoreTable): Snapshot = table.snapshotManager().latestSnapshot()

  private def checkIntermediatePosition(stage: FileStoreTable): Unit =
    assert(
      targetSnapshot.refreshState().sourceSnapshots().asScala.toMap ==
        Map(sourceIdentity(stage) -> Long.box(snapshot(stage).id())))
}

class DataEvolutionMaterializedGroupedTopKRestTest extends PaimonSparkTestWithRestCatalogBase {

  test("maintain and drop the intermediate through a REST catalog") {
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
      checkAnswer(sql("SELECT * FROM pose_mv"), Row(2, 3L))

      sql("DROP TABLE pose_mv")
      assert(!paimonCatalog.listTables(dbName0).contains("pose_mv__mv_groups"))
      checkAnswer(sql("SELECT COUNT(*) FROM events"), Row(5L))
    }
  }
}
