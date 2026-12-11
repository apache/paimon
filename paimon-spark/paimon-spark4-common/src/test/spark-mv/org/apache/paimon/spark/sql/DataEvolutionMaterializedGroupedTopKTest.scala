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
import org.apache.paimon.catalog.Identifier
import org.apache.paimon.fs.Path
import org.apache.paimon.manifest.ManifestCommittable
import org.apache.paimon.schema.SchemaChange
import org.apache.paimon.spark.{PaimonSparkTestWithRestCatalogBase, Spark4MaterializedViewPlanner, SparkCatalog, SparkMaterializedIntermediateRefresh}
import org.apache.paimon.table.FileStoreTable
import org.apache.paimon.table.sink.CommitCallback
import org.apache.paimon.utils.ExceptionUtils

import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.catalyst.analysis.TableAlreadyExistsException
import org.apache.spark.sql.connector.catalog.{Identifier => SparkIdentifier, StagingTableCatalog}
import org.apache.spark.sql.execution.columnar.InMemoryRelation
import org.apache.spark.sql.types.{IntegerType, LongType}

import java.lang.reflect.{InvocationTargetException, Proxy}
import java.util.concurrent.{Callable, CountDownLatch, Executors, TimeUnit}

import scala.collection.JavaConverters._

class DataEvolutionMaterializedGroupedTopKTest extends DataEvolutionMaterializedQueryTestBase {

  private val stageName = "pose_mv__mv_groups"
  private val definition =
    "SELECT g, COUNT(*) AS n FROM events GROUP BY g ORDER BY n DESC, g ASC NULLS LAST LIMIT 2"
  private val rankedCandidatesQuery =
    """WITH ranked AS (
      |  SELECT id, shard, score,
      |    ROW_NUMBER() OVER (PARTITION BY shard ORDER BY score DESC NULLS FIRST, id) AS rn
      |  FROM events
      |)
      |SELECT id FROM ranked WHERE rn <= 2 ORDER BY score DESC NULLS FIRST, id LIMIT 2""".stripMargin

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
              assert(isCachedColumnBuffersLoaded(cachedWithRowId))
              assert(isCachedColumnBuffersLoaded(sql(s"SELECT * FROM $stageName")))

              // An unchanged refresh should leave materialized intermediate caches warm.
              sql("REFRESH MATERIALIZED VIEW pose_mv")
              assert(snapshot(stage).id() == initialStage.id())
              assert(targetSnapshot.id() == initialTarget.id())
              assert(isCachedColumnBuffersLoaded(cachedWithRowId))
              assert(isCachedColumnBuffersLoaded(sql(s"SELECT * FROM $stageName")))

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

  test("invalidate intermediate cache only when failure occurs after publication") {
    withTable("events", "pose_mv", stageName) {
      sql(s"CREATE TABLE events (g INT) TBLPROPERTIES ($dataEvolutionOptions)")
      insertEvents("(1), (1), (2)")
      createView("SELECT g, COUNT(*) AS n FROM events GROUP BY g ORDER BY n DESC, g LIMIT 1")
      val stage = table(stageName)
      val initialStage = snapshot(stage)
      val initialTarget = targetSnapshot
      def countFromStage(): Long =
        sql(s"SELECT n FROM $stageName WHERE g = 2").head().getLong(0)
      // Spark SQL ALTER TABLE can invalidate these caches before the MV refresh runs.
      def setCommitCallback(callback: String): Unit =
        paimonCatalog.alterTable(
          Identifier.create(dbName0, stageName),
          Seq(SchemaChange.setOption("commit.callbacks", callback)).asJava,
          false)

      val cachedWithRowId = sql(s"SELECT _ROW_ID, n FROM $stageName WHERE g = 2").cache()
      val cachedCounts =
        try {
          assert(cachedWithRowId.head().getLong(1) == 1L)
          sql(s"CACHE TABLE $stageName")
          assert(countFromStage() == 1L)
          assert(isCachedColumnBuffersLoaded(cachedWithRowId))
          assert(isCachedColumnBuffersLoaded(sql(s"SELECT * FROM $stageName")))

          // Failure before intermediate publication leaves warm caches intact.
          setCommitCallback("example.AbsentCommitCallback")
          insertEvents("(2), (2)")
          val preCommitError = intercept[Exception](sql("REFRESH MATERIALIZED VIEW pose_mv"))
          assert(
            ExceptionUtils.findThrowable(preCommitError, classOf[ClassNotFoundException]).isPresent)
          assert(snapshot(stage).id() == initialStage.id())
          assert(targetSnapshot.id() == initialTarget.id())
          assert(isCachedColumnBuffersLoaded(cachedWithRowId))
          assert(isCachedColumnBuffersLoaded(sql(s"SELECT * FROM $stageName")))

          // Failure after intermediate publication still invalidates intermediate caches.
          setCommitCallback(classOf[FailingIntermediatePostCommitCallback].getName)
          val postCommitError = intercept[Exception](sql("REFRESH MATERIALIZED VIEW pose_mv"))
          assert(postCommitError.getMessage.contains("Injected post-commit failure"))
          assert(snapshot(stage).id() == initialStage.id() + 1L)
          assert(targetSnapshot.id() == initialTarget.id())
          (countFromStage(), cachedWithRowId.head().getLong(1))
        } finally {
          cachedWithRowId.unpersist()
          sql(s"UNCACHE TABLE IF EXISTS $stageName")
        }
      assert(cachedCounts == (3L, 3L))
    }
  }

  test("invalidate intermediate caches when catalog alter fails after publishing the schema") {
    val candidatesStage = "pose_mv__mv_candidates"
    withTable("events", "pose_mv", candidatesStage) {
      sql(s"""CREATE TABLE events (id INT, shard INT, score INT NOT NULL)
             |TBLPROPERTIES ($dataEvolutionOptions)""".stripMargin)
      insertEvents("(1, 1, 20), (2, 1, 10), (3, 2, 1)")
      createView(rankedCandidatesQuery)
      val stage = table(candidatesStage)
      val initialSnapshotId = snapshot(stage).id()
      val initialSchemaId = stage.schema().id()
      val catalog = spark.sessionState.catalogManager.catalog("paimon")
      val failure = new RuntimeException("Injected post-alter failure")
      val failingPostAlterCatalog = Proxy
        .newProxyInstance(
          classOf[StagingTableCatalog].getClassLoader,
          Array(classOf[StagingTableCatalog]),
          (_, method, args) => {
            val result =
              try {
                method.invoke(catalog, Option(args).getOrElse(Array.empty[AnyRef]): _*)
              } catch {
                case error: InvocationTargetException => throw error.getCause
              }
            if (method.getName == "alterTable") throw failure
            result
          }
        )
        .asInstanceOf[StagingTableCatalog]

      val cachedDerived = sql(s"SELECT id, score FROM $candidatesStage WHERE id = 1").cache()
      try {
        assert(cachedDerived.head().getInt(1) == 20)
        sql(s"CACHE TABLE $candidatesStage")
        val cachedTable = sql(s"SELECT * FROM $candidatesStage")
        sql("ALTER TABLE events ALTER COLUMN score TYPE BIGINT")
        assert(isCachedColumnBuffersLoaded(cachedDerived))
        assert(isCachedColumnBuffersLoaded(cachedTable))

        val (plan, _) = new Spark4MaterializedViewPlanner().analyze(
          spark,
          "paimon",
          Seq(dbName0),
          spark.sessionState.sqlParser.parsePlan(rankedCandidatesQuery))
        val error = intercept[RuntimeException] {
          SparkMaterializedIntermediateRefresh.bind(
            spark,
            plan,
            failingPostAlterCatalog,
            SparkIdentifier.of(Array(dbName0), "pose_mv"),
            creating = false)(table("pose_mv"))
        }
        assert(error eq failure)
        val refreshedStage = table(candidatesStage)
        assert(snapshot(refreshedStage).id() == initialSnapshotId)
        assert(refreshedStage.schema().id() > initialSchemaId)
        assert(!isCachedColumnBuffersLoaded(cachedDerived))
        assert(!isCachedColumnBuffersLoaded(cachedTable))

        val refreshed = sql(s"SELECT id, score FROM $candidatesStage WHERE id = 1")
        assert(refreshed.schema("score").dataType == LongType)
        checkAnswer(refreshed, Row(1, 20L))
      } finally {
        cachedDerived.unpersist()
        sql(s"UNCACHE TABLE IF EXISTS $candidatesStage")
      }
    }
  }

  test("retry intermediate cache invalidation when only intermediate schema advances") {
    val candidatesStage = "pose_mv__mv_candidates"
    withTable("events", "pose_mv", candidatesStage) {
      sql(s"""CREATE TABLE events (id INT, shard INT, score INT NOT NULL)
             |TBLPROPERTIES ($dataEvolutionOptions)""".stripMargin)
      insertEvents("(1, 1, 20), (2, 1, 10), (3, 2, 1)")
      createView(rankedCandidatesQuery)
      val stage = table(candidatesStage)
      val initialStage = snapshot(stage)
      val initialSchemaId = stage.schema().id()
      val initialTarget = targetSnapshot

      val cachedDerived = sql(s"SELECT id, score FROM $candidatesStage WHERE id = 1").cache()
      try {
        assert(cachedDerived.head().getInt(1) == 20)
        sql(s"CACHE TABLE $candidatesStage")
        val cachedTable = sql(s"SELECT * FROM $candidatesStage")
        assert(cachedTable.schema("score").dataType == IntegerType)
        assert(isCachedColumnBuffersLoaded(cachedDerived))
        assert(isCachedColumnBuffersLoaded(cachedTable))

        sql("ALTER TABLE events ALTER COLUMN score TYPE BIGINT")
        assertCacheRefreshFailure(rankedCandidatesQuery)
        assert(snapshot(stage).id() == initialStage.id())
        val publishedSchemaId = table(candidatesStage).schema().id()
        assert(publishedSchemaId > initialSchemaId)
        assert(targetSnapshot.id() == initialTarget.id())
        assert(isCachedColumnBuffersLoaded(cachedDerived))
        assert(isCachedColumnBuffersLoaded(cachedTable))
        assert(cachedDerived.head().getInt(1) == 20)

        val retrySession = spark.newSession()
        val qualifiedStage = s"paimon.$dbName0.$candidatesStage"
        retrySession.sql(s"REFRESH MATERIALIZED VIEW paimon.$dbName0.pose_mv")
        assert(snapshot(stage).id() == initialStage.id())
        assert(table(candidatesStage).schema().id() == publishedSchemaId)
        assert(cachedDerived.schema("score").dataType == IntegerType)
        assert(!isCachedColumnBuffersLoaded(cachedDerived))
        assert(!isCachedColumnBuffersLoaded(cachedTable))
        val refreshedTable = sql(s"SELECT * FROM $candidatesStage")
        assert(!isCachedColumnBuffersLoaded(refreshedTable))
        Seq(spark, retrySession).foreach {
          session =>
            val refreshed = session.sql(s"SELECT id, score FROM $qualifiedStage WHERE id = 1")
            assert(refreshed.schema("score").dataType == LongType)
            checkAnswer(refreshed, Row(1, 20L))
        }
        assert(isCachedColumnBuffersLoaded(refreshedTable))

        val refreshedTarget = targetSnapshot
        sql("REFRESH MATERIALIZED VIEW pose_mv")
        assert(targetSnapshot.id() == refreshedTarget.id())
        assert(snapshot(stage).id() == initialStage.id())
        assert(table(candidatesStage).schema().id() == publishedSchemaId)
        assert(isCachedColumnBuffersLoaded(sql(s"SELECT * FROM $candidatesStage")))
      } finally {
        cachedDerived.unpersist()
        sql(s"UNCACHE TABLE IF EXISTS $candidatesStage")
      }
    }
  }

  Seq(false, true).foreach {
    caseSensitiveRetry =>
      test(
        s"retry intermediate cache invalidation after a previous invalidation failure " +
          s"(caseSensitiveRetry = $caseSensitiveRetry)") {
        withSparkSQLConf("spark.sql.caseSensitive" -> "false") {
          val view = "MixedCaseMv"
          val mixedStage = s"${view}__mv_groups"
          withTable("events", view, mixedStage) {
            sql(s"CREATE TABLE events (g INT) TBLPROPERTIES ($dataEvolutionOptions)")
            insertEvents("(1), (1), (2)")
            val query = "SELECT g, COUNT(*) AS n FROM events GROUP BY g ORDER BY n DESC, g LIMIT 1"
            sql(s"CREATE MATERIALIZED VIEW $view AS $query")
            val stage = table(mixedStage)
            val initialStage = snapshot(stage)
            val initialTarget = snapshot(table(view))
            def countFromStage(): Long =
              sql(s"SELECT n FROM $mixedStage WHERE g = 2").head().getLong(0)

            val cachedWithRowId = sql(s"SELECT _ROW_ID, n FROM $mixedStage WHERE g = 2").cache()
            try {
              assert(cachedWithRowId.head().getLong(1) == 1L)
              sql(s"CACHE TABLE $mixedStage")
              assert(countFromStage() == 1L)

              insertEvents("(2), (2)")
              assertCacheRefreshFailure(query, view)
              assert(snapshot(stage).id() == initialStage.id() + 1L)
              assert(snapshot(table(view)).id() == initialTarget.id())
              assert(countFromStage() == 1L)
              assert(cachedWithRowId.head().getLong(1) == 1L)

              // Retrying without new source changes still invalidates the stale intermediate cache,
              // even when the retry session toggles spark.sql.caseSensitive.
              val retrySession = spark.newSession()
              retrySession.conf.set("spark.sql.caseSensitive", caseSensitiveRetry.toString)
              retrySession.sql(s"REFRESH MATERIALIZED VIEW paimon.$dbName0.$view")
              assert(snapshot(stage).id() == initialStage.id() + 1L)
              assert(snapshot(table(view)).id() == initialTarget.id() + 1L)
              assert(countFromStage() == 3L)
              assert(cachedWithRowId.head().getLong(1) == 3L)
              assert(isCachedColumnBuffersLoaded(cachedWithRowId))
              assert(isCachedColumnBuffersLoaded(sql(s"SELECT * FROM $mixedStage")))

              // Once invalidation succeeds, a subsequent unchanged refresh keeps caches warm again.
              sql(s"REFRESH MATERIALIZED VIEW $view")
              assert(isCachedColumnBuffersLoaded(cachedWithRowId))
              assert(isCachedColumnBuffersLoaded(sql(s"SELECT * FROM $mixedStage")))
            } finally {
              cachedWithRowId.unpersist()
              sql(s"UNCACHE TABLE IF EXISTS $mixedStage")
            }
          }
        }
      }
  }

  test("retry original catalog cache invalidation after refreshing through a catalog alias") {
    val alias = "paimon_alias"
    withTable("events", "pose_mv", stageName) {
      sql(s"CREATE TABLE events (g INT) TBLPROPERTIES ($dataEvolutionOptions)")
      insertEvents("(1), (1), (2)")
      val query = "SELECT g, COUNT(*) AS n FROM events GROUP BY g ORDER BY n DESC, g LIMIT 1"
      createView(query)
      val stage = table(stageName)
      val initialStage = snapshot(stage)
      val initialTarget = targetSnapshot
      def countFromStage(): Long =
        sql(s"SELECT n FROM $stageName WHERE g = 2").head().getLong(0)

      val cachedWithRowId = sql(s"SELECT _ROW_ID, n FROM $stageName WHERE g = 2").cache()
      try {
        assert(cachedWithRowId.head().getLong(1) == 1L)
        sql(s"CACHE TABLE $stageName")
        assert(countFromStage() == 1L)

        insertEvents("(2), (2)")
        assertCacheRefreshFailure(query)
        assert(snapshot(stage).id() == initialStage.id() + 1L)
        assert(targetSnapshot.id() == initialTarget.id())
        assert(countFromStage() == 1L)
        assert(cachedWithRowId.head().getLong(1) == 1L)

        // Refreshing through an alias must not clear the original catalog's pending invalidation.
        val aliasSession = spark.newSession()
        aliasSession.conf.set(s"spark.sql.catalog.$alias", classOf[SparkCatalog].getName)
        aliasSession.conf.set(s"spark.sql.catalog.$alias.warehouse", tempDBDir.getCanonicalPath)
        aliasSession.sql(s"REFRESH MATERIALIZED VIEW $alias.$dbName0.pose_mv")
        assert(snapshot(stage).id() == initialStage.id() + 1L)
        assert(targetSnapshot.id() == initialTarget.id() + 1L)
        checkAnswer(sql("SELECT * FROM pose_mv"), Row(2, 3L))

        spark.newSession().sql(s"REFRESH MATERIALIZED VIEW paimon.$dbName0.pose_mv")
        assert(snapshot(stage).id() == initialStage.id() + 1L)
        assert(targetSnapshot.id() == initialTarget.id() + 1L)
        assert(countFromStage() == 3L)
        assert(cachedWithRowId.head().getLong(1) == 3L)
        assert(isCachedColumnBuffersLoaded(cachedWithRowId))
        assert(isCachedColumnBuffersLoaded(sql(s"SELECT * FROM $stageName")))

        sql("REFRESH MATERIALIZED VIEW pose_mv")
        assert(isCachedColumnBuffersLoaded(cachedWithRowId))
        assert(isCachedColumnBuffersLoaded(sql(s"SELECT * FROM $stageName")))
      } finally {
        cachedWithRowId.unpersist()
        sql(s"UNCACHE TABLE IF EXISTS $stageName")
      }
    }
  }

  test("invalidate intermediate cache before an overlapping refresh returns") {
    withTable("events", "pose_mv", stageName) {
      sql(s"CREATE TABLE events (g INT) TBLPROPERTIES ($dataEvolutionOptions)")
      insertEvents("(1), (1), (2)")
      createView("SELECT g, COUNT(*) AS n FROM events GROUP BY g ORDER BY n DESC, g LIMIT 1")
      val stage = table(stageName)
      val initialStage = snapshot(stage)
      val initialTarget = targetSnapshot
      val callbackName = classOf[BlockingIntermediateCommitCallback].getName
      sql(s"ALTER TABLE $stageName SET TBLPROPERTIES ('commit.callbacks'='$callbackName')")
      BlockingIntermediateCommitCallback.reset()

      val qualifiedStage = s"paimon.$dbName0.$stageName"
      val refreshSql = s"REFRESH MATERIALIZED VIEW paimon.$dbName0.pose_mv"
      def countFromStage(): Long =
        sql(s"SELECT n FROM $qualifiedStage WHERE g = 2").head().getLong(0)

      val cachedWithRowId = sql(s"SELECT _ROW_ID, n FROM $qualifiedStage WHERE g = 2").cache()
      val executor = Executors.newSingleThreadExecutor()
      try {
        assert(cachedWithRowId.head().getLong(1) == 1L)
        sql(s"CACHE TABLE $qualifiedStage")
        assert(countFromStage() == 1L)
        insertEvents("(2), (2)")

        val firstSession = spark.newSession()
        val secondSession = spark.newSession()
        val first = executor.submit(new Callable[Unit] {
          override def call(): Unit = {
            firstSession.sql(refreshSql).collect()
            ()
          }
        })
        val observed =
          try {
            assert(BlockingIntermediateCommitCallback.published.await(60, TimeUnit.SECONDS))
            assert(snapshot(stage).id() == initialStage.id() + 1L)
            assert(targetSnapshot.id() == initialTarget.id())

            secondSession.sql(refreshSql).collect()
            assert(!first.isDone)
            assert(snapshot(stage).id() == initialStage.id() + 1L)
            assert(targetSnapshot.id() == initialTarget.id() + 1L)
            checkAnswer(sql("SELECT * FROM pose_mv"), Row(2, 3L))
            (countFromStage(), cachedWithRowId.head().getLong(1))
          } finally {
            BlockingIntermediateCommitCallback.resume.countDown()
            first.get(60, TimeUnit.SECONDS)
          }
        assert(observed == (3L, 3L))
        assert(isCachedColumnBuffersLoaded(cachedWithRowId))
        assert(isCachedColumnBuffersLoaded(sql(s"SELECT * FROM $qualifiedStage")))
        assert(countFromStage() == 3L)
        assert(cachedWithRowId.head().getLong(1) == 3L)
      } finally {
        executor.shutdownNow()
        cachedWithRowId.unpersist()
        sql(s"UNCACHE TABLE IF EXISTS $qualifiedStage")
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

  private def assertCacheRefreshFailure(query: String, viewName: String = "pose_mv"): Unit = {
    val catalog = spark.sessionState.catalogManager
      .catalog("paimon")
      .asInstanceOf[StagingTableCatalog]
    val (plan, _) = new Spark4MaterializedViewPlanner()
      .analyze(spark, "paimon", Seq(dbName0), spark.sessionState.sqlParser.parsePlan(query))
    val failure = new RuntimeException("simulated cache refresh failure")
    val refresh = SparkMaterializedIntermediateRefresh.bind(
      spark,
      plan,
      catalog,
      SparkIdentifier.of(Array(dbName0), viewName),
      creating = false,
      (_, _) => throw failure)
    assert(intercept[RuntimeException](refresh(table(viewName))) eq failure)
  }

  private def snapshot(table: FileStoreTable): Snapshot = table.snapshotManager().latestSnapshot()

  private def isCachedColumnBuffersLoaded(df: DataFrame): Boolean = {
    val cached = df.queryExecution.withCachedData.collect {
      case relation: InMemoryRelation => relation.cacheBuilder.isCachedColumnBuffersLoaded
    }
    assert(cached.nonEmpty)
    cached.forall(identity)
  }

  private def checkIntermediatePosition(stage: FileStoreTable): Unit =
    assert(
      targetSnapshot.refreshState().sourceSnapshots().asScala.toMap ==
        Map(stageName -> Long.box(snapshot(stage).id())))
}

class FailingIntermediatePostCommitCallback extends CommitCallback {

  override def call(context: CommitCallback.Context): Unit =
    throw new RuntimeException("Injected post-commit failure")

  override def retry(committable: ManifestCommittable): Unit = {}

  override def close(): Unit = {}
}

object BlockingIntermediateCommitCallback {
  @volatile var published: CountDownLatch = new CountDownLatch(1)
  @volatile var resume: CountDownLatch = new CountDownLatch(1)

  def reset(): Unit = {
    published = new CountDownLatch(1)
    resume = new CountDownLatch(1)
  }
}

class BlockingIntermediateCommitCallback extends CommitCallback {

  override def call(context: CommitCallback.Context): Unit = {
    BlockingIntermediateCommitCallback.published.countDown()
    require(
      BlockingIntermediateCommitCallback.resume.await(60, TimeUnit.SECONDS),
      "Timed out waiting to resume the first intermediate refresh")
  }

  override def retry(committable: ManifestCommittable): Unit = {}

  override def close(): Unit = {}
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
