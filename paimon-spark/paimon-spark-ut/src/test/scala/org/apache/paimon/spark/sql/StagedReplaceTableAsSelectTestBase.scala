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
import org.apache.paimon.catalog.{CachingCatalog, Catalog, CatalogLoader, Database, DelegateCatalog, Identifier => PaimonIdentifier, PropertyChange, StagedTableReplace, TableQueryAuthResult}
import org.apache.paimon.data.{BinaryString, GenericRow}
import org.apache.paimon.fs.local.LocalFileIO
import org.apache.paimon.operation.Lock
import org.apache.paimon.options.Options
import org.apache.paimon.partition.Partition
import org.apache.paimon.schema.{Schema, SchemaChange}
import org.apache.paimon.spark.{PaimonSparkTestBase, PaimonTableAsSelectWrite, SparkCatalog, SparkTable, StagedReplaceFileStoreTable}
import org.apache.paimon.table.{FileStoreTable, Table}
import org.apache.paimon.types.{DataField, DataTypes, RowType}

import org.apache.spark.TaskContext
import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.connector.catalog.Identifier
import org.apache.spark.sql.connector.expressions.Transform
import org.apache.spark.sql.execution.PaimonTableAsSelectHelper
import org.apache.spark.sql.types.{IntegerType, StringType, StructField, StructType}
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.junit.jupiter.api.Assertions

import java.nio.file.{Files, Path}
import java.util.{Arrays, Collections, Locale}
import java.util.concurrent.{CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.AtomicBoolean

import scala.collection.JavaConverters._

object StagedReplaceTestHooks {
  @volatile var task0FinishedLatch: CountDownLatch = new CountDownLatch(1)
  @volatile var stagedTableRoot: Path = _
  val task0ListenerRegistered = new AtomicBoolean(false)
  val observedStagedFilesBeforeFailure = new AtomicBoolean(false)
  val observedSidecarFilesBeforeFailure = new AtomicBoolean(false)
  val sideEffectTriggered = new AtomicBoolean(false)
  @volatile var sideEffectAction: () => Unit = () => ()

  def resetLatch(tableRoot: Path = null): Unit = {
    task0FinishedLatch = new CountDownLatch(1)
    stagedTableRoot = tableRoot
    task0ListenerRegistered.set(false)
    observedStagedFilesBeforeFailure.set(false)
    observedSidecarFilesBeforeFailure.set(false)
  }

  def recordStagedFilesIfPresent(): Unit = {
    val root = stagedTableRoot
    if (root != null && Files.exists(root)) {
      val stream = Files.walk(root)
      try {
        val names = stream.iterator().asScala.map(_.getFileName.toString).toSeq
        if (names.exists(_.contains("rtas-"))) {
          observedStagedFilesBeforeFailure.set(true)
        }
        if (names.exists(n => n.startsWith("data-rtas-") && n.endsWith(".index"))) {
          observedSidecarFilesBeforeFailure.set(true)
        }
      } finally {
        stream.close()
      }
    }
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

/**
 * Enforces Linux-like case-sensitive directory/table resolution even on case-insensitive OS
 * filesystems (e.g. Windows NTFS / macOS APFS) by verifying exact case against `listDatabases` and
 * `listTables`.
 */
class StrictCaseCheckingDelegateCatalog(wrapped: Catalog) extends DelegateCatalog(wrapped) {
  private def ensureExactDatabaseCase(databaseName: String): Unit = {
    if (!wrapped.listDatabases().contains(databaseName)) {
      throw new Catalog.DatabaseNotExistException(databaseName)
    }
  }

  private def ensureExactTableCase(identifier: PaimonIdentifier): Unit = {
    if (
      !wrapped.listDatabases().contains(identifier.getDatabaseName) ||
      !wrapped.listTables(identifier.getDatabaseName).contains(identifier.getTableName)
    ) {
      throw new Catalog.TableNotExistException(identifier)
    }
  }

  override def getDatabase(name: String): Database = {
    ensureExactDatabaseCase(name)
    super.getDatabase(name)
  }

  override def listTables(databaseName: String): java.util.List[String] = {
    ensureExactDatabaseCase(databaseName)
    super.listTables(databaseName)
  }

  override def getTable(identifier: PaimonIdentifier): Table = {
    ensureExactTableCase(identifier)
    super.getTable(identifier)
  }

  override def dropTable(identifier: PaimonIdentifier, ignoreIfNotExists: Boolean): Unit = {
    if (!ignoreIfNotExists) {
      ensureExactTableCase(identifier)
    }
    super.dropTable(identifier, ignoreIfNotExists)
  }

  override def alterTable(
      identifier: PaimonIdentifier,
      changes: java.util.List[SchemaChange],
      ignoreIfNotExists: Boolean): Unit = {
    if (!ignoreIfNotExists) {
      ensureExactTableCase(identifier)
    }
    super.alterTable(identifier, changes, ignoreIfNotExists)
  }

  override def replaceTable(
      identifier: PaimonIdentifier,
      newSchema: Schema,
      ignoreIfNotExists: Boolean): Unit = {
    if (!ignoreIfNotExists) {
      ensureExactTableCase(identifier)
    }
    super.replaceTable(identifier, newSchema, ignoreIfNotExists)
  }

  override def prepareStagedReplace(
      identifier: PaimonIdentifier,
      newSchema: Schema): java.util.Optional[StagedTableReplace] = {
    ensureExactTableCase(identifier)
    super.prepareStagedReplace(identifier, newSchema)
  }

  override def commitStagedReplace(
      identifier: PaimonIdentifier,
      staged: StagedTableReplace,
      dataPublisher: Catalog.StagedDataPublisher): Unit = {
    ensureExactTableCase(identifier)
    super.commitStagedReplace(identifier, staged, dataPublisher)
  }

  override def catalogLoader(): CatalogLoader = {
    val innerLoader = wrapped.catalogLoader()
    () => new StrictCaseCheckingDelegateCatalog(innerLoader.load())
  }
}

/**
 * Simulates a case-insensitive metastore catalog (such as `HiveCatalog`) on any OS filesystem by
 * normalizing database and table names to lowercase while advertising `caseSensitive() = false`.
 */
class CaseInsensitiveDelegateCatalog(wrapped: Catalog) extends DelegateCatalog(wrapped) {
  private def normalizeDb(name: String): String = name.toLowerCase(Locale.ROOT)

  private def normalizeIdent(ident: PaimonIdentifier): PaimonIdentifier = {
    new PaimonIdentifier(
      normalizeDb(ident.getDatabaseName),
      ident.getTableName.toLowerCase(Locale.ROOT),
      ident.getBranchName,
      ident.getSystemTableName)
  }

  override def caseSensitive(): Boolean = false

  override def catalogLoader(): CatalogLoader = {
    val innerLoader = wrapped.catalogLoader()
    () => new CaseInsensitiveDelegateCatalog(innerLoader.load())
  }

  override def createDatabase(
      name: String,
      ignoreIfExists: Boolean,
      properties: java.util.Map[String, String]): Unit =
    super.createDatabase(normalizeDb(name), ignoreIfExists, properties)

  override def getDatabase(name: String): Database =
    super.getDatabase(normalizeDb(name))

  override def dropDatabase(name: String, ignoreIfNotExists: Boolean, cascade: Boolean): Unit =
    super.dropDatabase(normalizeDb(name), ignoreIfNotExists, cascade)

  override def alterDatabase(
      name: String,
      changes: java.util.List[PropertyChange],
      ignoreIfNotExists: Boolean): Unit =
    super.alterDatabase(normalizeDb(name), changes, ignoreIfNotExists)

  override def listTables(databaseName: String): java.util.List[String] =
    super.listTables(normalizeDb(databaseName))

  override def createLock(
      identifier: PaimonIdentifier,
      tableUuid: String,
      commitUser: String,
      tableOptions: Options): Lock =
    super.createLock(normalizeIdent(identifier), tableUuid, commitUser, tableOptions)

  override def getTable(identifier: PaimonIdentifier): Table =
    super.getTable(normalizeIdent(identifier))

  override def createTable(
      identifier: PaimonIdentifier,
      schema: Schema,
      ignoreIfExists: Boolean): Unit =
    super.createTable(normalizeIdent(identifier), schema, ignoreIfExists)

  override def dropTable(identifier: PaimonIdentifier, ignoreIfNotExists: Boolean): Unit =
    super.dropTable(normalizeIdent(identifier), ignoreIfNotExists)

  override def renameTable(
      fromTable: PaimonIdentifier,
      toTable: PaimonIdentifier,
      ignoreIfNotExists: Boolean): Unit =
    super.renameTable(normalizeIdent(fromTable), normalizeIdent(toTable), ignoreIfNotExists)

  override def alterTable(
      identifier: PaimonIdentifier,
      changes: java.util.List[SchemaChange],
      ignoreIfNotExists: Boolean): Unit =
    super.alterTable(normalizeIdent(identifier), changes, ignoreIfNotExists)

  override def replaceTable(
      identifier: PaimonIdentifier,
      newSchema: Schema,
      ignoreIfNotExists: Boolean): Unit =
    super.replaceTable(normalizeIdent(identifier), newSchema, ignoreIfNotExists)

  override def prepareStagedReplace(
      identifier: PaimonIdentifier,
      newSchema: Schema): java.util.Optional[StagedTableReplace] =
    super.prepareStagedReplace(normalizeIdent(identifier), newSchema)

  override def commitStagedReplace(identifier: PaimonIdentifier, staged: StagedTableReplace): Unit =
    super.commitStagedReplace(normalizeIdent(identifier), staged)

  override def commitStagedReplace(
      identifier: PaimonIdentifier,
      staged: StagedTableReplace,
      dataPublisher: Catalog.StagedDataPublisher): Unit =
    super.commitStagedReplace(normalizeIdent(identifier), staged, dataPublisher)

  override def invalidateTable(identifier: PaimonIdentifier): Unit =
    super.invalidateTable(normalizeIdent(identifier))

  override def listPartitions(identifier: PaimonIdentifier): java.util.List[Partition] =
    super.listPartitions(normalizeIdent(identifier))

  override def authTableQuery(
      identifier: PaimonIdentifier,
      select: java.util.List[String]): TableQueryAuthResult =
    super.authTableQuery(normalizeIdent(identifier), select)
}

class CustomCaseInsensitiveSparkCatalog extends SparkCatalog {
  override def initialize(name: String, options: CaseInsensitiveStringMap): Unit = {
    super.initialize(name, options)
    val root = DelegateCatalog.rootCatalog(this.catalog)
    this.catalog = CachingCatalog.tryToCreate(
      new CaseInsensitiveDelegateCatalog(new StrictCaseCheckingDelegateCatalog(root)),
      Options.fromMap(options.asCaseSensitiveMap()))
  }
}

/** End-to-end failure-safety and concurrency tests for staged REPLACE TABLE AS SELECT. */
abstract class StagedReplaceTableAsSelectTestBase extends PaimonSparkTestBase {

  import testImplicits._

  private def localTableRoot(table: FileStoreTable): Path = {
    LocalFileIO.create().toFile(table.location()).toPath
  }

  private def snapshotRelativeFiles(tableRoot: Path): Set[String] = {
    if (!Files.exists(tableRoot)) {
      return Set.empty
    }
    val stream = Files.walk(tableRoot)
    try {
      stream
        .iterator()
        .asScala
        .filter(Files.isRegularFile(_))
        .filterNot(_.getFileName.toString.endsWith(".crc"))
        .map(p => tableRoot.relativize(p).toString.replace("\\", "/"))
        .toSet
    } finally {
      stream.close()
    }
  }

  private def assertNoStagedArtifacts(
      tableRoot: Path,
      expectedMaxSchemaId: Long,
      expectedFilesOpt: Option[Set[String]] = None): Unit = {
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

    expectedFilesOpt.foreach {
      expectedFiles =>
        val actualFiles = snapshotRelativeFiles(tableRoot)
        val extraFiles = actualFiles -- expectedFiles
        Assertions.assertTrue(
          extraFiles.isEmpty,
          s"Found unexpected files remaining under $tableRoot: ${extraFiles.toSeq.sorted.mkString(", ")}"
        )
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

  private def readVersionAsOf(tableName: String, snapshotId: Long, cols: String*): DataFrame = {
    if (gteqSpark3_3) {
      val projection = if (cols.isEmpty) "*" else cols.mkString(", ")
      sql(s"SELECT $projection FROM $tableName VERSION AS OF $snapshotId")
    } else {
      val location = loadTable(tableName).location().toString
      val df =
        spark.read.format("paimon").option("scan.snapshot-id", snapshotId.toString).load(location)
      if (cols.isEmpty) df else df.select(cols.head, cols.tail: _*)
    }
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

    for (useV2Write <- Seq("true", "false"); (specName, createProps, replaceProps) <- tableSpecs) {
      withSparkSQLConf("spark.paimon.write.use-v2-write" -> useV2Write) {
        withTable("t") {
          sql(s"CREATE TABLE t (id INT, data STRING) TBLPROPERTIES ($createProps)")
          sql("INSERT INTO t VALUES (1, 'keep1'), (2, 'keep2')")

          val beforeTable = loadTable("t")
          val oldSchemaId = beforeTable.schema().id()
          val oldSnapshotId = beforeTable.snapshotManager().latestSnapshotId()
          val tableRoot = localTableRoot(beforeTable)
          val beforeFiles = snapshotRelativeFiles(tableRoot)

          // Partition 0 finishes writing and closing its staged writer first; its task completion
          // listener verifies flushed rtas-* files exist on disk and unblocks partition 1, which
          // then throws so partial-task staged files must be cleaned up.
          spark.udf.register(
            "maybe_fail_rtas",
            (v: Int) => {
              val tc = TaskContext.get()
              if (tc != null && tc.partitionId() == 0) {
                if (StagedReplaceTestHooks.task0ListenerRegistered.compareAndSet(false, true)) {
                  tc.addTaskCompletionListener[Unit] {
                    _ =>
                      StagedReplaceTestHooks.recordStagedFilesIfPresent()
                      StagedReplaceTestHooks.task0FinishedLatch.countDown()
                  }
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
            .selectExpr("CAST(id AS INT) AS id")
            .repartitionByRange(2, $"id")
            .createOrReplaceTempView("failing_src")

          for (ddlPrefix <- Seq("REPLACE TABLE", "CREATE OR REPLACE TABLE")) {
            StagedReplaceTestHooks.resetLatch(tableRoot)
            val ex = intercept[Exception] {
              sql(s"""
                     |$ddlPrefix t
                     |TBLPROPERTIES ($replaceProps)
                     |AS SELECT id, maybe_fail_rtas(id) AS data FROM failing_src
                     |""".stripMargin)
            }
            Assertions.assertTrue(hasExceptionContaining(ex, "simulated executor failure"))
            if (specName == "append") {
              // Unbucketed append has no shuffle before the writer, so task 0 flushes staged
              // rtas-* files before task 1 fails.
              Assertions.assertTrue(
                StagedReplaceTestHooks.observedStagedFilesBeforeFailure.get(),
                "Expected partition 0 to flush staged rtas-* files before partition 1 failed"
              )
            }

            val afterFail = loadTable("t")
            Assertions.assertEquals(oldSchemaId, afterFail.schema().id())
            Assertions.assertEquals(oldSnapshotId, afterFail.snapshotManager().latestSnapshotId())
            checkAnswer(sql("SELECT * FROM t ORDER BY id"), Seq(Row(1, "keep1"), Row(2, "keep2")))
            assertNoStagedArtifacts(tableRoot, oldSchemaId, Some(beforeFiles))
          }

          // Subsequent valid RTAS succeeds cleanly and preserves old snapshots for time travel
          sql(s"""
                 |REPLACE TABLE t
                 |TBLPROPERTIES ($replaceProps)
                 |AS SELECT 100 AS id, 'replaced' AS data
                 |""".stripMargin)
          checkAnswer(sql("SELECT * FROM t"), Seq(Row(100, "replaced")))
          checkAnswer(
            readVersionAsOf("t", oldSnapshotId).orderBy("id"),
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
            readVersionAsOf("t", oldSnapshotId, "id", "data").orderBy("id"),
            Seq(Row(1, "v2"), Row(2, "v1")))

          sql("INSERT INTO t VALUES (50, 'fresh')")
          checkAnswer(sql("SELECT * FROM t"), Seq(Row(50, "fresh")))

          // Non-empty staged RTAS on a populated PK + deletion-vectors table
          sql("INSERT INTO t VALUES (51, 'v1'), (50, 'updated')")
          val preNonEmptyReplaceSnapshotId = loadTable("t").snapshotManager().latestSnapshotId()
          sql("""
                |REPLACE TABLE t
                |TBLPROPERTIES (
                |  'primary-key' = 'id',
                |  'bucket' = '1',
                |  'deletion-vectors.enabled' = 'true'
                |)
                |AS SELECT * FROM VALUES (100, 'dv_new1'), (200, 'dv_new2') AS v(id, data)
                |""".stripMargin)
          checkAnswer(
            sql("SELECT * FROM t ORDER BY id"),
            Seq(Row(100, "dv_new1"), Row(200, "dv_new2")))
          checkAnswer(
            readVersionAsOf("t", preNonEmptyReplaceSnapshotId, "id", "label").orderBy("id"),
            Seq(Row(50, "updated"), Row(51, "v1")))
          sql("INSERT INTO t VALUES (100, 'dv_new1_updated')")
          checkAnswer(
            sql("SELECT * FROM t ORDER BY id"),
            Seq(Row(100, "dv_new1_updated"), Row(200, "dv_new2")))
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
        readVersionAsOf("t", oldSnapshotId).orderBy("id"),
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
          checkAnswer(readVersionAsOf("t", oldSnapshotId), Seq(Row(1, "p1")))

          // Matching partition via SQL OPTIONS ('partition' = 'pt') also stages in place and keeps snapshots
          sql("""
                |REPLACE TABLE t
                |OPTIONS ('partition' = 'pt', 'bucket' = '-1')
                |AS SELECT 20 AS id, 'p20' AS pt
                |""".stripMargin)
          checkAnswer(sql("SELECT * FROM t"), Seq(Row(20, "p20")))
          checkAnswer(readVersionAsOf("t", oldSnapshotId), Seq(Row(1, "p1")))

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

  test(
    "Staged RTAS: row-tracking and data-evolution tables replace populated tables and preserve time travel") {
    val modes = Seq(
      ("row-tracking", "'bucket' = '-1', 'row-tracking.enabled' = 'true'"),
      (
        "data-evolution",
        "'bucket' = '-1', 'row-tracking.enabled' = 'true', 'data-evolution.enabled' = 'true'")
    )
    for (useV2Write <- Seq("true", "false"); (_, props) <- modes) {
      withSparkSQLConf("spark.paimon.write.use-v2-write" -> useV2Write) {
        withTable("t") {
          sql(s"CREATE TABLE t (id INT, data STRING) TBLPROPERTIES ($props)")
          sql("INSERT INTO t VALUES (1, 'old1'), (2, 'old2')")
          sql("INSERT INTO t VALUES (3, 'old3')")
          val oldSnapshotId = loadTable("t").snapshotManager().latestSnapshotId()
          val tableRoot = localTableRoot(loadTable("t"))

          spark.udf.register(
            "fail_row_tracking_rtas",
            (v: Int) => throw new RuntimeException(s"row-tracking rtas fail $v")
          )
          intercept[Exception] {
            sql(s"""
                   |REPLACE TABLE t
                   |TBLPROPERTIES ($props)
                   |AS SELECT 99 AS id, fail_row_tracking_rtas(99) AS data
                   |""".stripMargin)
          }
          Assertions.assertEquals(
            oldSnapshotId,
            loadTable("t").snapshotManager().latestSnapshotId())
          assertNoStagedArtifacts(tableRoot, 0L)

          sql(s"""
                 |CREATE OR REPLACE TABLE t
                 |TBLPROPERTIES ($props)
                 |AS SELECT 10 AS id, 'new10' AS data, 100 AS extra
                 |""".stripMargin)

          checkAnswer(sql("SELECT id, data, extra FROM t"), Seq(Row(10, "new10", 100)))
          val rowIds = sql("SELECT _ROW_ID FROM t").collect().map(_.getLong(0)).toSeq
          Assertions.assertEquals(1, rowIds.size)
          checkAnswer(
            readVersionAsOf("t", oldSnapshotId, "id", "data").orderBy("id"),
            Seq(Row(1, "old1"), Row(2, "old2"), Row(3, "old3")))
        }
      }
    }
  }

  test(
    "Staged RTAS: failed write and concurrent publish conflict sweep staged data and file-index files") {
    for (indexInDataDir <- Seq("false", "true")) {
      withTable("t", "t_dyn") {
        // 1. Mid-write task failure after partition 0 flushed both data-rtas-* and spilled
        // data-rtas-*.index file-index sidecars.
        val sidecarProps =
          s"'bucket' = '-1', 'file-index.bloom-filter.columns' = 'data', 'file-index.in-manifest-threshold' = '0 b', 'index-file-in-data-file-dir' = '$indexInDataDir'"
        sql(s"CREATE TABLE t (id INT, data STRING) TBLPROPERTIES ($sidecarProps)")
        sql("INSERT INTO t VALUES (1, 'initial')")
        val tableRoot = localTableRoot(loadTable("t"))
        val beforeFiles = snapshotRelativeFiles(tableRoot)

        spark.udf.register(
          "fail_with_file_index",
          (v: Int) => {
            val tc = TaskContext.get()
            if (tc != null && tc.partitionId() == 0) {
              if (StagedReplaceTestHooks.task0ListenerRegistered.compareAndSet(false, true)) {
                tc.addTaskCompletionListener[Unit] {
                  _ =>
                    StagedReplaceTestHooks.recordStagedFilesIfPresent()
                    StagedReplaceTestHooks.task0FinishedLatch.countDown()
                }
              }
              s"idx_$v"
            } else {
              StagedReplaceTestHooks.task0FinishedLatch.await(10, TimeUnit.SECONDS)
              throw new RuntimeException("index task failure")
            }
          }
        )

        spark
          .range(10, 20, 1, 2)
          .selectExpr("CAST(id AS INT) AS id")
          .repartitionByRange(2, $"id")
          .createOrReplaceTempView("index_failing_src")

        StagedReplaceTestHooks.resetLatch(tableRoot)
        val failEx = intercept[Exception] {
          sql(s"""
                 |REPLACE TABLE t
                 |TBLPROPERTIES ($sidecarProps)
                 |AS SELECT id, fail_with_file_index(id) AS data FROM index_failing_src
                 |""".stripMargin)
        }
        Assertions.assertTrue(hasExceptionContaining(failEx, "index task failure"))
        Assertions.assertTrue(
          StagedReplaceTestHooks.observedSidecarFilesBeforeFailure.get(),
          s"Expected staged data-rtas-*.index sidecar before failure (indexInDataDir=$indexInDataDir)"
        )
        assertNoStagedArtifacts(tableRoot, 0L, Some(beforeFiles))
        checkAnswer(sql("SELECT * FROM t"), Seq(Row(1, "initial")))

        // 2. Dynamic-bucket PK table writes bucket-level index-rtas-* HashIndexFile (under
        // <tableRoot>/index/ when indexInDataDir=false and <tableRoot>/bucket-0/ when true);
        // concurrent commit from another commitUser causes publish conflict, and cleanup sweeps
        // staged data-rtas-* and index-rtas-* while preserving the concurrent live index-* file.
        val dynProps =
          s"'primary-key' = 'id', 'bucket' = '-1', 'index-file-in-data-file-dir' = '$indexInDataDir'"
        sql(s"CREATE TABLE t_dyn (id INT, data STRING) TBLPROPERTIES ($dynProps)")
        sql("INSERT INTO t_dyn VALUES (1, 'initial')")
        val dynRoot = localTableRoot(loadTable("t_dyn"))
        @volatile var filesAfterConcurrentInsert: Set[String] = Set.empty

        StagedReplaceTestHooks.resetSideEffect(
          () => {
            val liveTable = loadTable("t_dyn")
            val wb = liveTable.newBatchWriteBuilder()
            val write = wb.newWrite()
            val commit = wb.newCommit()
            try {
              write.write(
                GenericRow.of(Integer.valueOf(88), BinaryString.fromString("concurrent")),
                0)
              commit.commit(write.prepareCommit())
            } finally {
              write.close()
              commit.close()
            }
            paimonCatalog.invalidateTable(PaimonIdentifier.create(dbName0, "t_dyn"))
            filesAfterConcurrentInsert = snapshotRelativeFiles(dynRoot)
          })

        spark.udf.register(
          "trigger_concurrent_with_index",
          (v: Int) => {
            if (StagedReplaceTestHooks.sideEffectTriggered.compareAndSet(false, true)) {
              StagedReplaceTestHooks.sideEffectAction()
            }
            s"rtas_idx_$v"
          }
        )

        val conflictEx = intercept[Exception] {
          sql(s"""
                 |REPLACE TABLE t_dyn
                 |TBLPROPERTIES ($dynProps)
                 |AS SELECT CAST(id AS INT) AS id, trigger_concurrent_with_index(CAST(id AS INT)) AS data
                 |FROM RANGE(50, 51)
                 |""".stripMargin)
        }
        Assertions.assertTrue(
          hasExceptionType(conflictEx, classOf[java.util.ConcurrentModificationException]))
        Assertions.assertTrue(filesAfterConcurrentInsert.nonEmpty)
        assertNoStagedArtifacts(dynRoot, 0L, Some(filesAfterConcurrentInsert))
        checkAnswer(
          sql("SELECT * FROM t_dyn ORDER BY id"),
          Seq(Row(1, "initial"), Row(88, "concurrent")))
      }
    }
  }

  test("Staged RTAS: case-insensitive partition columns, path precedence, and V1 saveAsTable") {
    withTable("t") {
      sql("""
            |CREATE TABLE t (id INT, pt STRING)
            |PARTITIONED BY (pt)
            |TBLPROPERTIES ('bucket' = '-1')
            |""".stripMargin)
      sql("INSERT INTO t VALUES (1, 'p1')")
      val oldSnapshotId = loadTable("t").snapshotManager().latestSnapshotId()

      // Case-insensitive PARTITIONED BY (PT) and TBLPROPERTIES ('partition' = 'PT') stage in place
      // and canonicalize partition keys to lowercase column name 'pt'.
      sql("""
            |REPLACE TABLE t
            |PARTITIONED BY (PT)
            |TBLPROPERTIES ('bucket' = '-1')
            |AS SELECT 2 AS id, 'p2' AS pt
            |""".stripMargin)
      Assertions.assertEquals(Seq("pt"), loadTable("t").partitionKeys().asScala.toSeq)
      checkAnswer(sql("SELECT * FROM t"), Seq(Row(2, "p2")))
      checkAnswer(readVersionAsOf("t", oldSnapshotId), Seq(Row(1, "p1")))

      sql("""
            |REPLACE TABLE t
            |TBLPROPERTIES ('partition' = 'PT', 'bucket' = '-1')
            |AS SELECT 3 AS id, 'p3' AS pt
            |""".stripMargin)
      Assertions.assertEquals(Seq("pt"), loadTable("t").partitionKeys().asScala.toSeq)
      checkAnswer(sql("SELECT * FROM t"), Seq(Row(3, "p3")))
      checkAnswer(readVersionAsOf("t", oldSnapshotId), Seq(Row(1, "p1")))

      // V1 DataFrameWriter.mode("overwrite").saveAsTable rewrites to overwrite and preserves snapshots
      Seq((4, "p4"))
        .toDF("id", "pt")
        .write
        .format("paimon")
        .mode("overwrite")
        .option("write-only", "true")
        .saveAsTable("t")
      checkAnswer(sql("SELECT * FROM t"), Seq(Row(4, "p4")))
      checkAnswer(readVersionAsOf("t", oldSnapshotId), Seq(Row(1, "p1")))
    }
  }

  test(
    "Staged RTAS: subquery self-references are pinned for staged RTAS and rejected for drop-and-create") {
    withTable("t", "src") {
      sql("CREATE TABLE src (id INT, data STRING)")
      sql("INSERT INTO src VALUES (1, 'keep1'), (2, 'drop2')")

      sql("CREATE TABLE t (id INT, data STRING) TBLPROPERTIES ('bucket' = '-1')")
      sql("INSERT INTO t VALUES (1, 'old1'), (10, 'old10')")
      val oldSnapshotId = loadTable("t").snapshotManager().latestSnapshotId()

      // Changing partitioning requires non-atomic drop-and-create; a self-reference nested inside
      // an IN/scalar subquery must still fail fast before dropping `t`.
      val subqSelfRefEx = intercept[UnsupportedOperationException] {
        sql("""
              |REPLACE TABLE t
              |PARTITIONED BY (data)
              |TBLPROPERTIES ('bucket' = '-1')
              |AS SELECT id, data FROM src WHERE id IN (SELECT id FROM t)
              |""".stripMargin)
      }
      Assertions.assertTrue(
        subqSelfRefEx.getMessage.contains("requires a non-atomic drop-and-create"))
      checkAnswer(sql("SELECT * FROM t ORDER BY id"), Seq(Row(1, "old1"), Row(10, "old10")))

      // Staged RTAS with scalar + IN subqueries reading `t` pins subqueries to snapshot 1 and succeeds.
      sql("""
            |REPLACE TABLE t
            |TBLPROPERTIES ('bucket' = '-1')
            |AS SELECT s.id + (SELECT MAX(id) FROM t) AS id, s.data
            |FROM src s
            |WHERE s.id IN (SELECT id FROM t WHERE id = 1)
            |""".stripMargin)
      checkAnswer(sql("SELECT * FROM t"), Seq(Row(11, "keep1")))
      checkAnswer(
        readVersionAsOf("t", oldSnapshotId).orderBy("id"),
        Seq(Row(1, "old1"), Row(10, "old10")))
    }

    // Case-insensitive Paimon catalog (`caseSensitive() == false`): mixed-case target/query
    // references (`T` vs `t` and `DB` vs `db`) must still be detected, snapshot-pinned, and
    // cache-invalidated across case variants on case-sensitive filesystems (e.g. Linux ext4).
    withTempDir {
      ciWarehouse =>
        val wh = ciWarehouse.getCanonicalPath.replace("\\", "/")
        withSQLConf(
          "spark.sql.catalog.ci_cat" -> classOf[CustomCaseInsensitiveSparkCatalog].getName,
          "spark.sql.catalog.ci_cat.warehouse" -> wh,
          "spark.sql.catalog.ci_cat.case-sensitive" -> "false"
        ) {
          sql("CREATE DATABASE ci_cat.db")
          sql("CREATE TABLE ci_cat.db.t (id INT, data STRING) TBLPROPERTIES ('bucket' = '-1')")
          sql("INSERT INTO ci_cat.db.t VALUES (1, 'ci1'), (2, 'ci2')")

          val ciNonAtomicEx = intercept[UnsupportedOperationException] {
            sql("""
                  |REPLACE TABLE ci_cat.db.T
                  |PARTITIONED BY (data)
                  |TBLPROPERTIES ('bucket' = '-1')
                  |AS SELECT id, data FROM ci_cat.DB.t
                  |""".stripMargin)
          }
          Assertions.assertTrue(
            ciNonAtomicEx.getMessage.contains("requires a non-atomic drop-and-create"))
          checkAnswer(
            sql("SELECT * FROM ci_cat.db.t ORDER BY id"),
            Seq(Row(1, "ci1"), Row(2, "ci2")))

          val ciCatalog =
            spark.sessionState.catalogManager.catalog("ci_cat").asInstanceOf[SparkCatalog]
          val mixedQueryPlan =
            spark.sql("SELECT id + 100 AS id, data FROM ci_cat.DB.t").queryExecution.analyzed
          val pinnedPlan = PaimonTableAsSelectHelper.pinSnapshotInQuery(
            ciCatalog,
            Identifier.of(Array("db"), "T"),
            mixedQueryPlan)
          val pinnedToSnapshot1 = pinnedPlan.find {
            case r: org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation =>
              r.table match {
                case st: SparkTable => st.getTable.options().get("scan.snapshot-id") == "1"
                case _ => false
              }
            case _ => false
          }.isDefined
          Assertions.assertTrue(
            pinnedToSnapshot1,
            "Expected mixed-case self-reference on case-insensitive catalog to pin scan.snapshot-id=1")

          // End-to-end staged self-referencing RTAS with mixed-case target/source and added column:
          // verifies both snapshot pinning and case-insensitive CachingCatalog invalidation when
          // reading back via lowercase `ci_cat.db.t`.
          sql("""
                |REPLACE TABLE ci_cat.db.T
                |TBLPROPERTIES ('bucket' = '-1')
                |AS SELECT id + 100 AS id, data, 'new' AS extra FROM ci_cat.DB.t
                |""".stripMargin)
          checkAnswer(
            sql("SELECT * FROM ci_cat.db.t ORDER BY id"),
            Seq(Row(101, "ci1", "new"), Row(102, "ci2", "new")))
          val ciSnap1Df = if (gteqSpark3_3) {
            sql("SELECT * FROM ci_cat.DB.T VERSION AS OF 1")
          } else {
            val loc = ciCatalog
              .loadTable(Identifier.of(Array("DB"), "T"))
              .asInstanceOf[SparkTable]
              .getTable
              .asInstanceOf[FileStoreTable]
              .location()
              .toString
            spark.read.format("paimon").option("scan.snapshot-id", "1").load(loc)
          }
          checkAnswer(ciSnap1Df.orderBy("id"), Seq(Row(1, "ci1"), Row(2, "ci2")))
        }
    }
  }

  test(
    "Staged RTAS: sweeps orphaned staged files under template-entropy external paths without touching sibling tables") {
    withTempDir {
      sharedExtDir =>
        withTable("t1", "t2") {
          val extUriPrefix = sharedExtDir.toURI.toString.stripSuffix("/")
          val t1Props =
            s"'bucket' = '-1', 'data-file.external-paths' = '$extUriPrefix/{hash}/t1', 'data-file.external-paths.strategy' = 'entropy-inject-template'"
          val t2Props =
            s"'bucket' = '-1', 'data-file.external-paths' = '$extUriPrefix/{hash}/t2', 'data-file.external-paths.strategy' = 'entropy-inject-template'"

          sql(s"CREATE TABLE t1 (id INT, data STRING) TBLPROPERTIES ($t1Props)")
          sql("INSERT INTO t1 VALUES (1, 't1_live')")
          sql(s"CREATE TABLE t2 (id INT, data STRING) TBLPROPERTIES ($t2Props)")
          sql("INSERT INTO t2 VALUES (2, 't2_live')")

          val sharedExtRoot = sharedExtDir.toPath
          val beforeSharedFiles = snapshotRelativeFiles(sharedExtRoot)
          Assertions.assertTrue(
            beforeSharedFiles.exists(_.contains("/t1/")) &&
              beforeSharedFiles.exists(_.contains("/t2/")))

          spark.udf.register(
            "fail_template_ext_rtas",
            (v: Int) => {
              val tc = TaskContext.get()
              if (tc != null && tc.partitionId() == 0) {
                if (StagedReplaceTestHooks.task0ListenerRegistered.compareAndSet(false, true)) {
                  tc.addTaskCompletionListener[Unit] {
                    _ =>
                      StagedReplaceTestHooks.recordStagedFilesIfPresent()
                      StagedReplaceTestHooks.task0FinishedLatch.countDown()
                  }
                }
                s"ext_$v"
              } else {
                StagedReplaceTestHooks.task0FinishedLatch.await(10, TimeUnit.SECONDS)
                throw new RuntimeException("template external path task failure")
              }
            }
          )

          spark
            .range(10, 20, 1, 2)
            .selectExpr("CAST(id AS INT) AS id")
            .repartitionByRange(2, $"id")
            .createOrReplaceTempView("template_ext_src")

          StagedReplaceTestHooks.resetLatch(sharedExtRoot)
          val ex = intercept[Exception] {
            sql(s"""
                   |REPLACE TABLE t1
                   |TBLPROPERTIES ($t1Props)
                   |AS SELECT id, fail_template_ext_rtas(id) AS data FROM template_ext_src
                   |""".stripMargin)
          }
          Assertions.assertTrue(hasExceptionContaining(ex, "template external path task failure"))
          Assertions.assertTrue(
            StagedReplaceTestHooks.observedStagedFilesBeforeFailure.get(),
            "Expected partition 0 to write staged rtas-* file into {hash} external path before failure"
          )

          assertNoStagedArtifacts(localTableRoot(loadTable("t1")), 0L)
          val afterSharedFiles = snapshotRelativeFiles(sharedExtRoot)
          Assertions.assertEquals(beforeSharedFiles, afterSharedFiles)
          checkAnswer(sql("SELECT * FROM t1"), Seq(Row(1, "t1_live")))
          checkAnswer(sql("SELECT * FROM t2"), Seq(Row(2, "t2_live")))

          // Also verify inline prefix/suffix and repeated `{hash}` placeholders in the same template.
          withTable("t3") {
            val t3Props =
              s"'bucket' = '-1', 'data-file.external-paths' = '$extUriPrefix/pfx-{hash}-sfx/sub/{hash}/t3', 'data-file.external-paths.strategy' = 'entropy-inject-template'"
            sql(s"CREATE TABLE t3 (id INT, data STRING) TBLPROPERTIES ($t3Props)")
            sql("INSERT INTO t3 VALUES (3, 't3_live')")
            val beforeT3Files = snapshotRelativeFiles(sharedExtRoot)

            StagedReplaceTestHooks.resetLatch(sharedExtRoot)
            val exInline = intercept[Exception] {
              sql(s"""
                     |REPLACE TABLE t3
                     |TBLPROPERTIES ($t3Props)
                     |AS SELECT id, fail_template_ext_rtas(id) AS data FROM template_ext_src
                     |""".stripMargin)
            }
            Assertions.assertTrue(
              hasExceptionContaining(exInline, "template external path task failure"))
            Assertions.assertTrue(StagedReplaceTestHooks.observedStagedFilesBeforeFailure.get())

            assertNoStagedArtifacts(localTableRoot(loadTable("t3")), 0L)
            Assertions.assertEquals(beforeT3Files, snapshotRelativeFiles(sharedExtRoot))
            checkAnswer(sql("SELECT * FROM t3"), Seq(Row(3, "t3_live")))
            checkAnswer(sql("SELECT * FROM t2"), Seq(Row(2, "t2_live")))
          }
        }
    }
  }

  test("Staged RTAS: mergeStagedSchema is rejected once staged commits have been buffered") {
    withTable("t") {
      sql("CREATE TABLE t (id INT, data STRING) TBLPROPERTIES ('bucket' = '-1')")
      sql("INSERT INTO t VALUES (1, 'live')")
      val tableRoot = localTableRoot(loadTable("t"))
      val beforeFiles = snapshotRelativeFiles(tableRoot)

      val sparkCatalog =
        spark.sessionState.catalogManager.currentCatalog.asInstanceOf[SparkCatalog]
      val ident = Identifier.of(Array(dbName0), "t")
      val sparkSchema = new StructType(
        Array(
          StructField("id", IntegerType, nullable = true),
          StructField("data", StringType, nullable = true)
        ))
      val stagedTable =
        sparkCatalog.stageReplace(
          ident,
          sparkSchema,
          Array.empty[Transform],
          Map("bucket" -> "-1").asJava)
      try {
        val stagedStoreTable = PaimonTableAsSelectWrite
          .unwrapTable(stagedTable)
          .asInstanceOf[SparkTable]
          .getTable
          .asInstanceOf[StagedReplaceFileStoreTable]
        val wb = stagedStoreTable.newBatchWriteBuilder()
        val write = wb.newWrite()
        val commit = wb.newCommit()
        try {
          write.write(GenericRow.of(Integer.valueOf(10), BinaryString.fromString("staged_row")))
          commit.commit(write.prepareCommit())
        } finally {
          write.close()
          commit.close()
        }

        val widenedType = new RowType(
          Arrays.asList(
            new DataField(0, "id", DataTypes.INT()),
            new DataField(1, "data", DataTypes.STRING()),
            new DataField(2, "extra", DataTypes.INT())
          ))
        val ex = Assertions.assertThrows(
          classOf[UnsupportedOperationException],
          () => stagedStoreTable.mergeStagedSchema(widenedType, false, false, false)
        )
        Assertions.assertTrue(
          ex.getMessage.contains(
            "Cannot evolve staged replacement schema after staged data commits have been buffered"))
      } finally {
        stagedTable.abortStagedChanges()
      }

      assertNoStagedArtifacts(tableRoot, 0L, Some(beforeFiles))
      checkAnswer(sql("SELECT * FROM t"), Seq(Row(1, "live")))
    }
  }
}
