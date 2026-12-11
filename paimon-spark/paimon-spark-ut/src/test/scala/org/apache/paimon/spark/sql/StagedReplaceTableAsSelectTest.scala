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
import org.apache.paimon.catalog.{Catalog, CatalogLoader, DelegateCatalog, Identifier => PaimonIdentifier}
import org.apache.paimon.data.{BinaryString, GenericRow}
import org.apache.paimon.fs.local.LocalFileIO
import org.apache.paimon.schema.SchemaChange
import org.apache.paimon.spark.{PaimonSparkTestBase, SparkCatalog}
import org.apache.paimon.table.FileStoreTable

import org.apache.spark.sql.Row
import org.apache.spark.sql.connector.catalog.Identifier
import org.apache.spark.sql.connector.expressions.Transform
import org.apache.spark.sql.execution.PaimonTableAsSelectHelper
import org.apache.spark.sql.types.{IntegerType, StringType, StructField, StructType}
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.junit.jupiter.api.Assertions

import java.nio.file.{Files, Path, Paths}
import java.util.Collections
import java.util.concurrent.{CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.AtomicBoolean

import scala.collection.JavaConverters._

object StagedReplaceTestHooks {
  @volatile var task0FinishedLatch: CountDownLatch = new CountDownLatch(1)
  val sideEffectTriggered = new AtomicBoolean(false)
  @volatile var sideEffectAction: () => Unit = () => ()

  def resetLatch(): Unit = {
    task0FinishedLatch = new CountDownLatch(1)
  }

  def resetSideEffect(action: () => Unit): Unit = {
    sideEffectTriggered.set(false)
    sideEffectAction = action
  }
}

class NonStagingDelegateCatalog(wrapped: Catalog) extends DelegateCatalog(wrapped) {
  override def supportsStagedReplace(): Boolean = false

  override def catalogLoader(): CatalogLoader = {
    val innerLoader = wrapped.catalogLoader()
    () => new NonStagingDelegateCatalog(innerLoader.load())
  }
}

class CustomNonStagingSparkCatalog extends SparkCatalog {
  override def initialize(name: String, options: CaseInsensitiveStringMap): Unit = {
    super.initialize(name, options)
    this.catalog = new NonStagingDelegateCatalog(this.catalog)
  }
}

/** End-to-end failure-safety and concurrency tests for staged REPLACE TABLE AS SELECT. */
class StagedReplaceTableAsSelectTest extends PaimonSparkTestBase {

  import testImplicits._

  private def localTableRoot(table: FileStoreTable): Path = {
    LocalFileIO.create().toFile(table.location()).toPath
  }

  private def assertNoStagedArtifacts(tableRoot: Path, expectedMaxSchemaId: Long): Unit = {
    val stream = Files.walk(tableRoot)
    try {
      val paths = stream.iterator().asScala.toSeq
      val leakedDataFiles =
        paths.filter(_.getFileName.toString.contains("rtas-")).map(_.toString)
      Assertions.assertTrue(
        leakedDataFiles.isEmpty,
        s"Found leaked staged RTAS files: ${leakedDataFiles.mkString(", ")}")

      val leakedBranches =
        paths.filter(_.toString.contains("__paimon_rtas_stage_")).map(_.toString)
      Assertions.assertTrue(
        leakedBranches.isEmpty,
        s"Found leaked staging branch paths: ${leakedBranches.mkString(", ")}")

      val schemaFiles = paths
        .filter(p => p.getParent != null && p.getParent.getFileName.toString == "schema")
        .map(_.getFileName.toString)
        .filter(_.startsWith("schema-"))
      val unexpectedSchemas = schemaFiles.filter {
        name =>
          val id = name.stripPrefix("schema-").toLong
          id > expectedMaxSchemaId
      }
      Assertions.assertTrue(
        unexpectedSchemas.isEmpty,
        s"Found unexpected schema files: ${unexpectedSchemas.mkString(", ")}")
    } finally {
      stream.close()
    }
  }

  private def hasExceptionContaining(err: Throwable, snippet: String): Boolean = {
    var cur = err
    while (cur != null) {
      if (cur.getMessage != null && cur.getMessage.contains(snippet)) {
        return true
      }
      cur = cur.getCause
    }
    false
  }

  private def hasExceptionType(err: Throwable, cls: Class[_]): Boolean = {
    var cur = err
    while (cur != null) {
      if (cls.isInstance(cur)) {
        return true
      }
      cur = cur.getCause
    }
    false
  }

  test("Staged RTAS: mid-write task failure preserves live table and cleans up staged files") {
    val tableSpecs = Seq(
      ("append", "'bucket' = '-1'", "'bucket' = '-1'"),
      ("fixed-pk", "'primary-key' = 'id', 'bucket' = '2'", "'primary-key' = 'id', 'bucket' = '3'"),
      (
        "dynamic-pk",
        "'primary-key' = 'id', 'bucket' = '-1'",
        "'primary-key' = 'id', 'bucket' = '-1'")
    )

    for (useV2Write <- Seq("true", "false"); (_, createProps, replaceProps) <- tableSpecs) {
      withSparkSQLConf("spark.paimon.write.use-v2-write" -> useV2Write) {
        withTable("t") {
          sql(s"CREATE TABLE t (id INT, data STRING) TBLPROPERTIES ($createProps)")
          sql("INSERT INTO t VALUES (1, 'keep1'), (2, 'keep2')")

          val beforeTable = loadTable("t")
          val oldSchemaId = beforeTable.schema().id()
          val oldSnapshotId = beforeTable.snapshotManager().latestSnapshotId()
          val tableRoot = localTableRoot(beforeTable)

          // Partition 0 finishes writing staged files first; partition 1 waits for partition 0
          // and then throws so partial-task staged files must be cleaned up.
          spark.udf.register(
            "maybe_fail_rtas",
            (partId: Int, v: Int) => {
              if (partId == 0) {
                if (v == 14) {
                  StagedReplaceTestHooks.task0FinishedLatch.countDown()
                }
                s"new_$v"
              } else {
                StagedReplaceTestHooks.task0FinishedLatch.await(10, TimeUnit.SECONDS)
                throw new RuntimeException("simulated executor failure")
              }
            }
          )

          spark
            .range(10, 20, 1, 2)
            .selectExpr(
              "CAST(id AS INT) AS id",
              "CASE WHEN id < 15 THEN 0 ELSE 1 END AS part_id"
            )
            .repartition(2, $"part_id")
            .createOrReplaceTempView("failing_src")

          for (ddlPrefix <- Seq("REPLACE TABLE", "CREATE OR REPLACE TABLE")) {
            StagedReplaceTestHooks.resetLatch()
            val ex = intercept[Exception] {
              sql(s"""
                     |$ddlPrefix t
                     |TBLPROPERTIES ($replaceProps)
                     |AS SELECT id, maybe_fail_rtas(part_id, id) AS data FROM failing_src
                     |""".stripMargin)
            }
            Assertions.assertTrue(hasExceptionContaining(ex, "simulated executor failure"))

            val afterFail = loadTable("t")
            Assertions.assertEquals(oldSchemaId, afterFail.schema().id())
            Assertions.assertEquals(oldSnapshotId, afterFail.snapshotManager().latestSnapshotId())
            checkAnswer(sql("SELECT * FROM t ORDER BY id"), Seq(Row(1, "keep1"), Row(2, "keep2")))
            assertNoStagedArtifacts(tableRoot, oldSchemaId)
          }

          // Subsequent valid RTAS succeeds cleanly and preserves old snapshots for time travel
          sql(s"""
                 |REPLACE TABLE t
                 |TBLPROPERTIES ($replaceProps)
                 |AS SELECT 100 AS id, 'replaced' AS data
                 |""".stripMargin)
          checkAnswer(sql("SELECT * FROM t"), Seq(Row(100, "replaced")))
          checkAnswer(
            sql(s"SELECT * FROM t VERSION AS OF $oldSnapshotId ORDER BY id"),
            Seq(Row(1, "keep1"), Row(2, "keep2")))
        }
      }
    }
  }

  test("Staged RTAS: pre-execution schema validation failure does not truncate live table") {
    withTable("t") {
      sql("CREATE TABLE t (id INT, data STRING) TBLPROPERTIES ('bucket' = '-1')")
      sql("INSERT INTO t VALUES (1, 'keep')")
      val oldSnapshotId = loadTable("t").snapshotManager().latestSnapshotId()

      // Bucketed append without bucket-key is rejected by SchemaValidation
      intercept[Exception] {
        sql("""
              |CREATE OR REPLACE TABLE t
              |TBLPROPERTIES ('bucket' = '2')
              |AS SELECT 2 AS id, 'invalid' AS data
              |""".stripMargin)
      }

      val after = loadTable("t")
      Assertions.assertEquals(0L, after.schema().id())
      Assertions.assertEquals(oldSnapshotId, after.snapshotManager().latestSnapshotId())
      checkAnswer(sql("SELECT * FROM t"), Seq(Row(1, "keep")))
    }
  }

  test("Staged RTAS: concurrent INSERT and ALTER TABLE during query execution fail safely") {
    for (useV2Write <- Seq("true", "false")) {
      withSparkSQLConf("spark.paimon.write.use-v2-write" -> useV2Write) {
        withTable("t") {
          sql("""
                |CREATE TABLE t (id INT, data STRING)
                |TBLPROPERTIES ('primary-key' = 'id', 'bucket' = '1')
                |""".stripMargin)
          sql("INSERT INTO t VALUES (1, 'initial')")
          val tableRoot = localTableRoot(loadTable("t"))

          spark.udf.register(
            "trigger_concurrent_change",
            (v: Int) => {
              if (StagedReplaceTestHooks.sideEffectTriggered.compareAndSet(false, true)) {
                StagedReplaceTestHooks.sideEffectAction()
              }
              s"rtas_$v"
            }
          )

          // 1. Concurrent data commit while staged RTAS is executing
          StagedReplaceTestHooks.resetSideEffect(
            () => {
              val liveTable = loadTable("t")
              val wb = liveTable.newBatchWriteBuilder()
              val write = wb.newWrite()
              val commit = wb.newCommit()
              try {
                write.write(
                  GenericRow.of(Integer.valueOf(99), BinaryString.fromString("concurrent")))
                commit.commit(write.prepareCommit())
              } finally {
                write.close()
                commit.close()
              }
              paimonCatalog.invalidateTable(PaimonIdentifier.create(dbName0, "t"))
            })

          val writeConflict = intercept[Exception] {
            sql("""
                  |REPLACE TABLE t
                  |TBLPROPERTIES ('primary-key' = 'id', 'bucket' = '2')
                  |AS SELECT 10 AS id, trigger_concurrent_change(10) AS data
                  |""".stripMargin)
          }
          Assertions.assertTrue(
            hasExceptionType(writeConflict, classOf[java.util.ConcurrentModificationException]),
            s"Expected ConcurrentModificationException, got: $writeConflict"
          )

          Assertions.assertEquals("1", loadTable("t").options().get("bucket"))
          checkAnswer(
            sql("SELECT * FROM t ORDER BY id"),
            Seq(Row(1, "initial"), Row(99, "concurrent")))
          assertNoStagedArtifacts(tableRoot, 0L)

          // 2. Concurrent schema modification while staged RTAS is executing
          StagedReplaceTestHooks.resetSideEffect(
            () => {
              paimonCatalog.alterTable(
                PaimonIdentifier.create(dbName0, "t"),
                SchemaChange.setOption("concurrent.opt", "kept"),
                false)
            })

          val schemaConflict = intercept[Exception] {
            sql("""
                  |REPLACE TABLE t
                  |TBLPROPERTIES ('primary-key' = 'id', 'bucket' = '2')
                  |AS SELECT 20 AS id, trigger_concurrent_change(20) AS data
                  |""".stripMargin)
          }
          Assertions.assertTrue(
            hasExceptionType(schemaConflict, classOf[java.util.ConcurrentModificationException]),
            s"Expected ConcurrentModificationException, got: $schemaConflict"
          )

          val preserved = loadTable("t")
          Assertions.assertEquals(1L, preserved.schema().id())
          Assertions.assertEquals("kept", preserved.options().get("concurrent.opt"))
          checkAnswer(
            sql("SELECT * FROM t ORDER BY id"),
            Seq(Row(1, "initial"), Row(99, "concurrent")))
          assertNoStagedArtifacts(tableRoot, 1L)
        }
      }
    }
  }

  test("Staged RTAS: 0-row SELECT replaces populated table cleanly and preserves time travel") {
    for (useV2Write <- Seq("true", "false")) {
      withSparkSQLConf("spark.paimon.write.use-v2-write" -> useV2Write) {
        withTable("t", "src") {
          sql("""
                |CREATE TABLE t (id INT, data STRING)
                |TBLPROPERTIES (
                |  'primary-key' = 'id',
                |  'bucket' = '1',
                |  'deletion-vectors.enabled' = 'true'
                |)
                |""".stripMargin)
          sql("INSERT INTO t VALUES (1, 'v1'), (2, 'v1')")
          sql("INSERT INTO t VALUES (1, 'v2')")
          val oldSnapshotId = loadTable("t").snapshotManager().latestSnapshotId()

          sql("CREATE TABLE src (id INT, label STRING)")
          sql("""
                |REPLACE TABLE t
                |TBLPROPERTIES (
                |  'primary-key' = 'id',
                |  'bucket' = '1',
                |  'deletion-vectors.enabled' = 'true'
                |)
                |AS SELECT * FROM src WHERE 1 = 0
                |""".stripMargin)

          val replaced = loadTable("t")
          Assertions.assertEquals(
            Snapshot.Operation.REPLACE_TABLE_AS_SELECT,
            replaced.snapshotManager().latestSnapshot().operation())
          checkAnswer(sql("SELECT * FROM t"), Seq.empty[Row])
          checkAnswer(
            sql(s"SELECT id, data FROM t VERSION AS OF $oldSnapshotId ORDER BY id"),
            Seq(Row(1, "v2"), Row(2, "v1")))

          sql("INSERT INTO t VALUES (50, 'fresh')")
          checkAnswer(sql("SELECT * FROM t"), Seq(Row(50, "fresh")))
        }
      }
    }
  }

  test("Staged RTAS: write.merge-schema = true does not mutate live schema on failure") {
    for (useV2Write <- Seq("true", "false")) {
      withSparkSQLConf(
        "spark.paimon.write.use-v2-write" -> useV2Write,
        "spark.paimon.write.merge-schema" -> "true") {
        withTable("t") {
          sql("CREATE TABLE t (id INT, data STRING) TBLPROPERTIES ('bucket' = '-1')")
          sql("INSERT INTO t VALUES (1, 'keep')")
          val tableRoot = localTableRoot(loadTable("t"))

          spark.udf.register(
            "always_fail_merge_schema",
            (v: Int) => throw new RuntimeException(s"merge schema write fail $v")
          )

          intercept[Exception] {
            sql("""
                  |REPLACE TABLE t
                  |TBLPROPERTIES ('bucket' = '-1')
                  |AS SELECT 2 AS id, always_fail_merge_schema(2) AS data, 100 AS extra
                  |""".stripMargin)
          }

          val afterFail = loadTable("t")
          Assertions.assertEquals(0L, afterFail.schema().id())
          checkAnswer(sql("SELECT * FROM t"), Seq(Row(1, "keep")))
          assertNoStagedArtifacts(tableRoot, 0L)

          sql("""
                |REPLACE TABLE t
                |TBLPROPERTIES ('bucket' = '-1')
                |AS SELECT 2 AS id, 'ok' AS data, 100 AS extra
                |""".stripMargin)
          checkAnswer(sql("SELECT * FROM t"), Seq(Row(2, "ok", 100)))
        }
      }
    }
  }

  test(
    "Staged RTAS: postpone-bucket (bucket = -2) preserves live table on failure and replaces on success") {
    withTable("t") {
      sql("""
            |CREATE TABLE t (id INT, data STRING)
            |TBLPROPERTIES (
            |  'primary-key' = 'id',
            |  'bucket' = '-2',
            |  'postpone.default-bucket-num' = '2'
            |)
            |""".stripMargin)
      sql("INSERT INTO t VALUES (1, 'old1'), (2, 'old2')")
      val oldSnapshotId = loadTable("t").snapshotManager().latestSnapshotId()
      val tableRoot = localTableRoot(loadTable("t"))

      spark.udf.register(
        "fail_postpone_rtas",
        (v: Int) => {
          if (v > 12) {
            throw new RuntimeException("postpone rtas task failure")
          }
          s"p_$v"
        }
      )

      intercept[Exception] {
        sql("""
              |CREATE OR REPLACE TABLE t
              |TBLPROPERTIES (
              |  'primary-key' = 'id',
              |  'bucket' = '-2',
              |  'postpone.default-bucket-num' = '2'
              |)
              |AS SELECT CAST(id AS INT) AS id, fail_postpone_rtas(CAST(id AS INT)) AS data
              |FROM RANGE(10, 16, 1, 2)
              |""".stripMargin)
      }

      Assertions.assertEquals(oldSnapshotId, loadTable("t").snapshotManager().latestSnapshotId())
      checkAnswer(sql("SELECT * FROM t ORDER BY id"), Seq(Row(1, "old1"), Row(2, "old2")))
      assertNoStagedArtifacts(tableRoot, 0L)

      sql("""
            |CREATE OR REPLACE TABLE t
            |TBLPROPERTIES (
            |  'primary-key' = 'id',
            |  'bucket' = '-2',
            |  'postpone.default-bucket-num' = '2'
            |)
            |AS SELECT 10 AS id, 'new10' AS data
            |""".stripMargin)
      checkAnswer(sql("SELECT * FROM t"), Seq(Row(10, "new10")))
      checkAnswer(
        sql(s"SELECT * FROM t VERSION AS OF $oldSnapshotId ORDER BY id"),
        Seq(Row(1, "old1"), Row(2, "old2")))
    }
  }

  test("Staged RTAS: unsupported catalog disables canStageReplace and rejects direct stageReplace") {
    withTempDir {
      dir =>
        val customCatalog = new CustomNonStagingSparkCatalog()
        customCatalog.initialize(
          "non_staging",
          new CaseInsensitiveStringMap(
            Map("warehouse" -> dir.getCanonicalPath).asJava
          )
        )
        customCatalog.createNamespace(Array("db"), Collections.emptyMap())
        val ident = Identifier.of(Array("db"), "t")
        val schema = new StructType(
          Array(
            StructField("id", IntegerType, nullable = true),
            StructField("data", StringType, nullable = true)
          ))
        customCatalog.createTable(
          ident,
          schema,
          Array.empty[Transform],
          Map("bucket" -> "-1").asJava)

        val paimonTable = customCatalog
          .paimonCatalog()
          .getTable(PaimonIdentifier.create("db", "t"))
          .asInstanceOf[FileStoreTable]
        val wb = paimonTable.newBatchWriteBuilder()
        val write = wb.newWrite()
        val commit = wb.newCommit()
        try {
          write.write(GenericRow.of(Integer.valueOf(1), BinaryString.fromString("safe")))
          commit.commit(write.prepareCommit())
        } finally {
          write.close()
          commit.close()
        }

        Assertions.assertFalse(
          PaimonTableAsSelectHelper
            .canStageReplace(customCatalog, ident, None, Map.empty, None, Seq.empty))

        Assertions.assertThrows(
          classOf[UnsupportedOperationException],
          () =>
            customCatalog.stageReplace(
              ident,
              schema,
              Array.empty[Transform],
              Map("bucket" -> "-1").asJava)
        )

        val intact = customCatalog
          .paimonCatalog()
          .getTable(PaimonIdentifier.create("db", "t"))
          .asInstanceOf[FileStoreTable]
        Assertions.assertEquals(0L, intact.schema().id())
        Assertions.assertEquals(1L, intact.snapshotManager().latestSnapshotId())

        // End-to-end SQL through non-staging catalog falls back to non-atomic execution for
        // both existing and missing target tables.
        withSparkSQLConf(
          "spark.sql.catalog.non_staging" -> classOf[CustomNonStagingSparkCatalog].getName,
          "spark.sql.catalog.non_staging.warehouse" -> dir.getCanonicalPath
        ) {
          sql("REPLACE TABLE non_staging.db.t AS SELECT 2 AS id, 'non_staged_ok' AS data")
          checkAnswer(sql("SELECT * FROM non_staging.db.t"), Seq(Row(2, "non_staged_ok")))

          sql(
            "CREATE OR REPLACE TABLE non_staging.db.new_cor_rtas AS SELECT 10 AS id, 'created' AS data")
          checkAnswer(sql("SELECT * FROM non_staging.db.new_cor_rtas"), Seq(Row(10, "created")))

          sql("CREATE OR REPLACE TABLE non_staging.db.new_cor_ddl (id INT, data STRING)")
          checkAnswer(sql("SELECT * FROM non_staging.db.new_cor_ddl"), Seq.empty[Row])

          val missingEx = intercept[Exception] {
            sql("REPLACE TABLE non_staging.db.missing_tbl AS SELECT 1 AS id")
          }
          Assertions.assertFalse(missingEx.isInstanceOf[UnsupportedOperationException])
        }
    }
  }

  test("Staged RTAS: replaces an existing empty table (0 snapshots) cleanly") {
    for (useV2Write <- Seq("true", "false")) {
      withSparkSQLConf("spark.paimon.write.use-v2-write" -> useV2Write) {
        withTable("t", "src") {
          sql("CREATE TABLE src (id INT, label STRING)")
          sql("CREATE TABLE t (id INT, data STRING) TBLPROPERTIES ('bucket' = '-1')")
          Assertions.assertNull(loadTable("t").snapshotManager().latestSnapshotId())

          // 1. 0-row staged RTAS on an already-empty table
          sql("REPLACE TABLE t TBLPROPERTIES ('bucket' = '-1') AS SELECT * FROM src WHERE 1 = 0")
          val afterEmptyRtas = loadTable("t")
          Assertions.assertEquals(1L, afterEmptyRtas.schema().id())
          Assertions.assertEquals(
            Snapshot.Operation.REPLACE_TABLE_AS_SELECT,
            afterEmptyRtas.snapshotManager().latestSnapshot().operation())
          checkAnswer(sql("SELECT * FROM t"), Seq.empty[Row])

          // 2. Non-empty staged CREATE OR REPLACE TABLE AS SELECT on a freshly created empty table
          sql("DROP TABLE t")
          sql("CREATE TABLE t (id INT, data STRING) TBLPROPERTIES ('bucket' = '-1')")
          Assertions.assertNull(loadTable("t").snapshotManager().latestSnapshotId())

          sql("""
                |CREATE OR REPLACE TABLE t
                |TBLPROPERTIES ('primary-key' = 'id', 'bucket' = '2')
                |AS SELECT 10 AS id, 'populated' AS label
                |""".stripMargin)
          val populated = loadTable("t")
          Assertions.assertEquals(1L, populated.schema().id())
          Assertions.assertEquals(
            Snapshot.Operation.CREATE_OR_REPLACE_TABLE_AS_SELECT,
            populated.snapshotManager().latestSnapshot().operation())
          checkAnswer(sql("SELECT * FROM t"), Seq(Row(10, "populated")))
        }
      }
    }
  }

  test("Staged RTAS: mid-task failure after rolling files cleans up rolled data-rtas files") {
    for (useV2Write <- Seq("true", "false")) {
      withSparkSQLConf("spark.paimon.write.use-v2-write" -> useV2Write) {
        withTable("t") {
          sql("CREATE TABLE t (id INT, payload STRING) TBLPROPERTIES ('bucket' = '-1')")
          sql("INSERT INTO t VALUES (1, 'safe')")
          val beforeTable = loadTable("t")
          val tableRoot = localTableRoot(beforeTable)

          spark.udf.register(
            "fail_after_rolling",
            (v: Int) => {
              if (v == 199) {
                throw new RuntimeException("mid-task fail after rolling files")
              }
              "x" * 4096 + s"_$v"
            }
          )

          val ex = intercept[Exception] {
            sql("""
                  |REPLACE TABLE t
                  |TBLPROPERTIES ('bucket' = '-1', 'target-file-size' = '1 b')
                  |AS SELECT CAST(id AS INT) AS id, fail_after_rolling(CAST(id AS INT)) AS payload
                  |FROM RANGE(0, 200, 1, 1)
                  |""".stripMargin)
          }
          Assertions.assertTrue(hasExceptionContaining(ex, "mid-task fail after rolling files"))

          val afterFail = loadTable("t")
          Assertions.assertEquals(0L, afterFail.schema().id())
          Assertions.assertEquals(1L, afterFail.snapshotManager().latestSnapshotId())
          checkAnswer(sql("SELECT * FROM t"), Seq(Row(1, "safe")))
          assertNoStagedArtifacts(tableRoot, 0L)
        }
      }
    }
  }

  test("Staged RTAS: TBLPROPERTIES and OPTIONS partition and path routing") {
    withTempDir {
      customDir =>
        withTable("t") {
          sql("""
                |CREATE TABLE t (id INT, pt STRING)
                |PARTITIONED BY (pt)
                |TBLPROPERTIES ('bucket' = '-1')
                |""".stripMargin)
          sql("INSERT INTO t VALUES (1, 'p1')")
          val oldSnapshotId = loadTable("t").snapshotManager().latestSnapshotId()

          // Matching partition via TBLPROPERTIES ('partition' = 'pt') stages in place and keeps snapshots
          sql("""
                |REPLACE TABLE t
                |TBLPROPERTIES ('partition' = 'pt', 'bucket' = '-1')
                |AS SELECT 2 AS id, 'p2' AS pt
                |""".stripMargin)
          checkAnswer(sql("SELECT * FROM t"), Seq(Row(2, "p2")))
          checkAnswer(sql(s"SELECT * FROM t VERSION AS OF $oldSnapshotId"), Seq(Row(1, "p1")))

          // Matching partition via SQL OPTIONS ('partition' = 'pt') also stages in place and keeps snapshots
          sql("""
                |REPLACE TABLE t
                |OPTIONS ('partition' = 'pt', 'bucket' = '-1')
                |AS SELECT 20 AS id, 'p20' AS pt
                |""".stripMargin)
          checkAnswer(sql("SELECT * FROM t"), Seq(Row(20, "p20")))
          checkAnswer(sql(s"SELECT * FROM t VERSION AS OF $oldSnapshotId"), Seq(Row(1, "p1")))

          // Changing partition via SQL OPTIONS ('partition' = 'id') routes to drop-and-create,
          // and self-referencing RTAS with changed OPTIONS partition fails at planning time.
          val selfRefEx = intercept[UnsupportedOperationException] {
            sql("""
                  |REPLACE TABLE t
                  |OPTIONS ('partition' = 'id', 'bucket' = '-1')
                  |AS SELECT * FROM t
                  |""".stripMargin)
          }
          Assertions.assertTrue(
            selfRefEx.getMessage.contains("requires a non-atomic drop-and-create"))
          checkAnswer(sql("SELECT * FROM t"), Seq(Row(20, "p20")))

          sql("""
                |REPLACE TABLE t
                |OPTIONS ('partition' = 'id', 'bucket' = '-1')
                |AS SELECT 3 AS id, 'p3' AS pt
                |""".stripMargin)
          Assertions.assertEquals(Seq("id"), loadTable("t").partitionKeys().asScala.toSeq)
          checkAnswer(sql("SELECT * FROM t"), Seq(Row(3, "p3")))

          // Changing partition via TBLPROPERTIES ('partition' = 'pt') also routes to drop-and-create
          sql("""
                |REPLACE TABLE t
                |TBLPROPERTIES ('partition' = 'pt', 'bucket' = '-1')
                |AS SELECT 30 AS id, 'p30' AS pt
                |""".stripMargin)
          Assertions.assertEquals(Seq("pt"), loadTable("t").partitionKeys().asScala.toSeq)
          checkAnswer(sql("SELECT * FROM t"), Seq(Row(30, "p30")))

          // On FileSystemCatalog, custom TBLPROPERTIES ('path' = '<newDir>') fails fast during
          // stageReplace without dropping the live table.
          val newLoc = customDir.getCanonicalPath.replace("\\", "/")
          val pathEx = intercept[UnsupportedOperationException] {
            sql(s"""
                   |REPLACE TABLE t
                   |TBLPROPERTIES ('partition' = 'pt', 'bucket' = '-1', 'path' = '$newLoc')
                   |AS SELECT 4 AS id, 'p4' AS pt
                   |""".stripMargin)
          }
          Assertions.assertTrue(
            pathEx.getMessage.contains("does not support specifying the table path"))
          checkAnswer(sql("SELECT * FROM t"), Seq(Row(30, "p30")))
        }
    }
  }

  test(
    "Staged RTAS: primary-key table with in-writer lookup compaction publishes APPEND and COMPACT snapshots") {
    for (useV2Write <- Seq("true", "false")) {
      withSparkSQLConf("spark.paimon.write.use-v2-write" -> useV2Write) {
        withTable("t", "src") {
          sql("CREATE TABLE src (id INT, v STRING)")
          sql("INSERT INTO src VALUES (10, 'ten'), (20, 'twenty')")

          sql("""
                |CREATE TABLE t (id INT, v STRING)
                |TBLPROPERTIES (
                |  'primary-key' = 'id',
                |  'bucket' = '1',
                |  'changelog-producer' = 'lookup'
                |)
                |""".stripMargin)
          sql("INSERT INTO t VALUES (1, 'old')")

          sql("""
                |REPLACE TABLE t
                |TBLPROPERTIES (
                |  'primary-key' = 'id',
                |  'bucket' = '1',
                |  'changelog-producer' = 'lookup'
                |)
                |AS SELECT id, v FROM src
                |""".stripMargin)

          val replaced = loadTable("t")
          val latest = replaced.snapshotManager().latestSnapshot()
          Assertions.assertEquals(5L, latest.id())
          val appendSnap = replaced.snapshotManager().snapshot(4L)
          Assertions.assertEquals(Snapshot.CommitKind.APPEND, appendSnap.commitKind())
          Assertions.assertEquals(
            Snapshot.Operation.REPLACE_TABLE_AS_SELECT,
            appendSnap.operation())
          Assertions.assertEquals(Snapshot.CommitKind.COMPACT, latest.commitKind())
          Assertions.assertEquals(Snapshot.Operation.REPLACE_TABLE_AS_SELECT, latest.operation())
          // Overwrite/replace writes set ignorePreviousFiles = true, upgrading files above level 0
          // without emitting lookup changelog files against truncated state.
          Assertions.assertNull(latest.changelogManifestList())
          val dataFiles = replaced
            .newSnapshotReader()
            .read()
            .dataSplits()
            .asScala
            .flatMap(_.dataFiles().asScala)
          Assertions.assertTrue(dataFiles.nonEmpty && dataFiles.forall(_.level() > 0))
          checkAnswer(
            sql("SELECT id, v FROM t ORDER BY id"),
            Seq(Row(10, "ten"), Row(20, "twenty")))
        }
      }
    }
  }
}
