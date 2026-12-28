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

import org.apache.paimon.Snapshot.{CommitKind, Operation}
import org.apache.paimon.errors.ErrorMessages
import org.apache.paimon.globalindex.IndexedSplit
import org.apache.paimon.spark.{PaimonSparkTestBase, SparkCatalog, SparkTable}
import org.apache.paimon.spark.PaimonMetrics.RESULTED_TABLE_FILES
import org.apache.paimon.spark.catalyst.analysis.PaimonRelation
import org.apache.paimon.spark.commands.{DataEvolutionPaimonWriter, DataEvolutionRowIdConflictCommitter, DeleteFromPaimonTableCommand, PaimonRowLevelCommand, PaimonSparkWriter}
import org.apache.paimon.spark.read.{BaseScan, PaimonSplitScan}
import org.apache.paimon.spark.schema.PaimonMetadataColumn
import org.apache.paimon.table.FileStoreTable
import org.apache.paimon.table.source.DataSplit

import org.apache.spark.sql.Row
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.expressions.{EqualTo, Expression, Literal}
import org.apache.spark.sql.catalyst.plans.logical.{Deduplicate, Join, LogicalPlan, MergeRows, RepartitionByExpression, Sort, SubqueryAlias}
import org.apache.spark.sql.connector.catalog.SupportsRowLevelOperations
import org.apache.spark.sql.connector.metric.CustomTaskMetric
import org.apache.spark.sql.execution.QueryExecution
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanHelper
import org.apache.spark.sql.execution.datasources.v2.BatchScanExec
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.functions.{col, lit, struct, udf}
import org.apache.spark.sql.paimon.Utils
import org.apache.spark.sql.types.Metadata
import org.apache.spark.sql.util.QueryExecutionListener

import java.util.concurrent.{CountDownLatch, TimeUnit}

import scala.collection.JavaConverters._
import scala.concurrent.{Await, Future}
import scala.concurrent.ExecutionContext.Implicits.global
import scala.concurrent.duration.DurationInt

abstract class RowTrackingTestBase extends PaimonSparkTestBase with AdaptiveSparkPlanHelper {

  import testImplicits._

  private val MaxRetryAttempts = 20
  private val RetryIntervalMillis = 10L

  Seq("off", "lightweight").foreach {
    metadataMemoryMode =>
      test(
        s"Data Evolution: merge prunes versioned column groups before dropping preparation stats (metadata memory: $metadataMemoryMode)") {
        withTable("t", "s") {
          sql(s"""
                 |CREATE TABLE t (id INT, p INT, b INT, c INT) PARTITIONED BY (p)
                 |TBLPROPERTIES (
                 |  'bucket' = '-1',
                 |  'row-tracking.enabled' = 'true',
                 |  'data-evolution.enabled' = 'true',
                 |  'write-only' = 'true',
                 |  'data-evolution.metadata-memory-optimization.mode' = '$metadataMemoryMode')
                 |""".stripMargin)
          sql("INSERT INTO t VALUES (1, 1, 10, 100)")
          sql("INSERT INTO t VALUES (2, 1, 20, 200)")
          sql("INSERT INTO t VALUES (3, 2, 30, 300)")
          val originalRowIds = sql("SELECT id, _ROW_ID FROM t ORDER BY id").collect().toSeq
          sql("""
                |MERGE INTO t USING (SELECT 1 AS id, 11 AS b UNION ALL SELECT 3, 31) u
                |ON t.id = u.id
                |WHEN MATCHED THEN UPDATE SET b = u.b
                |""".stripMargin)
          checkAnswer(
            sql("SELECT id, b, c FROM t"),
            Seq(Row(1, 11, 100), Row(2, 20, 200), Row(3, 31, 300)))
          sql("CREATE TABLE s (id INT, p INT, b INT, c INT)")
          sql(
            "INSERT INTO s VALUES (1, 1, 111, 1111), (2, 1, 222, 2222), (3, 2, 333, 3333), (4, 1, 444, 4444)")
          sql("""
                |MERGE INTO t USING s
                |ON t.id = s.id AND t.p = s.p AND t.p = 1 AND t.b >= 11
                |WHEN MATCHED THEN UPDATE SET b = s.b
                |WHEN NOT MATCHED THEN INSERT (id, p, b, c) VALUES (s.id, s.p, s.b, s.c)
                |""".stripMargin)
          checkAnswer(
            sql("SELECT id, p, b, c FROM t"),
            Seq(
              Row(1, 1, 111, 100),
              Row(2, 1, 222, 200),
              Row(3, 2, 31, 300),
              Row(3, 2, 333, 3333),
              Row(4, 1, 444, 4444)))
          checkAnswer(sql("SELECT id, _ROW_ID FROM t WHERE c < 1000"), originalRowIds)
          checkAnswer(
            sql("SELECT * FROM s"),
            Seq(
              Row(1, 1, 111, 1111),
              Row(2, 1, 222, 2222),
              Row(3, 2, 333, 3333),
              Row(4, 1, 444, 4444)))
        }
      }
  }

  private def doWithRetry(doAction: () => Unit, retryableMessages: String*): Unit = {
    var attempts = 0
    while (true) {
      try {
        doAction.apply()
        return
      } catch {
        case e: Exception =>
          attempts += 1
          if (!isRetryable(e, retryableMessages) || attempts >= MaxRetryAttempts) {
            throw e
          }
          Thread.sleep(RetryIntervalMillis)
      }
    }
  }

  private def isRetryable(e: Throwable, retryableMessages: Seq[String]): Boolean = {
    hasMessage(e, "Snapshot file", "does not exist") ||
    retryableMessages.exists(message => hasMessage(e, message))
  }

  private def hasMessage(e: Throwable, fragments: String*): Boolean = {
    var current = e
    while (current != null) {
      val message = current.getMessage
      if (message != null && fragments.forall(message.contains)) {
        return true
      }
      current = current.getCause
    }
    false
  }

  test("Data Evolution: concurrent merge and compact") {
    withTable("s", "t") {
      sql(s"""
            CREATE TABLE t (id INT, b INT, c INT) TBLPROPERTIES (
                 'row-tracking.enabled' = 'true',
                 'compaction.min.file-num' = '2',
                 'data-evolution.enabled' = 'true')
          """)
      sql("INSERT INTO t VALUES (1, 0, 0)")
      Seq((1, 1, 1)).toDF("id", "b", "c").createOrReplaceTempView("s")

      val mergeInto = Future {
        for (_ <- 1 to 10) {
          sql(s"""
                 |MERGE INTO t
                 |USING s
                 |ON t.id = s.id
                 |WHEN MATCHED THEN
                 |UPDATE SET t.id = s.id, t.b = s.b + t.b, t.c = s.c + t.c
                 |""".stripMargin).collect()
        }
      }

      val t = loadTable("t")

      def canBeCompacted: Boolean = {
        val split = t.newSnapshotReader().read().splits().get(0).asInstanceOf[DataSplit]
        split.dataFiles().size() > 1
      }

      val compact = Future {
        var hasCompacted = false
        while (!mergeInto.isCompleted || canBeCompacted) {
          if (canBeCompacted) {
            sql("CALL sys.compact(table => 't')")
            val snapshot = t.latestSnapshot().get()
            assert(snapshot.totalRecordCount > 0)
            assert(snapshot.totalRecordCount < 12)
            hasCompacted = true
          } else {
            Thread.sleep(1)
          }
        }
        assert(hasCompacted)
      }

      Await.result(mergeInto, 60.seconds)
      Await.result(compact, 60.seconds)

      checkAnswer(sql("SELECT * FROM t"), Seq(Row(1, 10, 10)))
    }
  }

  test("Data Evolution: rebase staged merge updates after concurrent compact") {
    withTable("t") {
      sql(s"""
             |CREATE TABLE t (id INT, b INT) TBLPROPERTIES (
             |  'row-tracking.enabled' = 'true',
             |  'compaction.min.file-num' = '2',
             |  'commit.max-retries' = '0',
             |  'data-evolution.row-id-conflict-rewrite.max-size' = '0 B',
             |  'data-evolution.enabled' = 'true')
             |""".stripMargin)
      sql("INSERT INTO t VALUES (1, 10)")
      sql("INSERT INTO t VALUES (2, 20)")

      val table = loadTable("t")
      val readSnapshot = table.latestSnapshot().get()
      val dataSplits = table
        .newSnapshotReader()
        .withSnapshot(readSnapshot)
        .read()
        .splits()
        .asScala
        .collect { case split: DataSplit => split }
        .toSeq
      val firstRowIds = dataSplits
        .flatMap(_.dataFiles().asScala)
        .map(_.firstRowId().longValue())
        .sorted
      val firstRowId = udf((rowId: Long) => firstRowIds.takeWhile(_ <= rowId).last)
      val stagedRows = sql("SELECT b + 1 AS b, _ROW_ID FROM t WHERE id = 1")
        .withColumn("_FIRST_ROW_ID", firstRowId(col("_ROW_ID")))
        .select("b", "_FIRST_ROW_ID", "_ROW_ID")
      val stagedUpdates =
        DataEvolutionPaimonWriter(table, dataSplits).writePartialFields(stagedRows, Seq("b"))

      sql("CALL sys.compact(table => 't')").collect()

      val writer = PaimonSparkWriter(table)
      val targetRelation =
        PaimonRelation.getPaimonRelation(spark.table("t").queryExecution.analyzed)
      DataEvolutionRowIdConflictCommitter.commit(
        spark,
        table,
        targetRelation,
        writer,
        stagedUpdates,
        Nil,
        readSnapshot.id(),
        Operation.MERGE)

      checkAnswer(sql("SELECT id, b FROM t ORDER BY id"), Seq(Row(1, 11), Row(2, 20)))
    }
  }

  test("Data Evolution: rebase staged nested sub-field updates after concurrent compact") {
    withTable("t") {
      sql(s"""
             |CREATE TABLE t (id INT, nest STRUCT<a: INT, b: STRING>) TBLPROPERTIES (
             |  'row-tracking.enabled' = 'true',
             |  'compaction.min.file-num' = '2',
             |  'commit.max-retries' = '0',
             |  'data-evolution.row-id-conflict-rewrite.max-size' = '0 B',
             |  'data-evolution.enabled' = 'true',
             |  'data-evolution.nested-field.enabled' = 'true')
             |""".stripMargin)
      sql("INSERT INTO t VALUES (1, named_struct('a', 10, 'b', 'x'))")
      sql("INSERT INTO t VALUES (2, named_struct('a', 20, 'b', 'y'))")

      val table = loadTable("t")
      val readSnapshot = table.latestSnapshot().get()
      val dataSplits = table
        .newSnapshotReader()
        .withSnapshot(readSnapshot)
        .read()
        .splits()
        .asScala
        .collect { case split: DataSplit => split }
        .toSeq
      val firstRowIds = dataSplits
        .flatMap(_.dataFiles().asScala)
        .map(_.firstRowId().longValue())
        .sorted
      val firstRowId = udf((rowId: Long) => firstRowIds.takeWhile(_ <= rowId).last)
      // a staged sub-field update: the pruned struct carries only "a"
      val stagedRows =
        sql("SELECT named_struct('a', nest.a + 1) AS nest, _ROW_ID FROM t WHERE id = 1")
          .withColumn("_FIRST_ROW_ID", firstRowId(col("_ROW_ID")))
          .select("nest", "_FIRST_ROW_ID", "_ROW_ID")
      val stagedUpdates =
        DataEvolutionPaimonWriter(table, dataSplits).writePartialFields(stagedRows, Seq("nest.a"))

      sql("CALL sys.compact(table => 't')").collect()

      val writer = PaimonSparkWriter(table)
      val targetRelation =
        PaimonRelation.getPaimonRelation(spark.table("t").queryExecution.analyzed)
      DataEvolutionRowIdConflictCommitter.commit(
        spark,
        table,
        targetRelation,
        writer,
        stagedUpdates,
        Nil,
        readSnapshot.id(),
        Operation.MERGE)

      // nest.a is rebased onto the compacted boundaries and nest.b must survive untouched
      checkAnswer(
        sql("SELECT id, nest.a, nest.b FROM t ORDER BY id"),
        Seq(Row(1, 11, "x"), Row(2, 20, "y")))
    }
  }

  Seq("off", "lightweight").foreach {
    metadataMemoryMode =>
      test(
        s"Data Evolution: rebase rejects same-column update after concurrent compact (metadata memory: $metadataMemoryMode)") {
        withTable("t") {
          sql(s"""
                 |CREATE TABLE t (id INT, b INT) TBLPROPERTIES (
                 |  'row-tracking.enabled' = 'true',
                 |  'compaction.min.file-num' = '2',
                 |  'commit.max-retries' = '0',
                 |  'data-evolution.metadata-memory-optimization.mode' = '$metadataMemoryMode',
                 |  'data-evolution.enabled' = 'true')
                 |""".stripMargin)
          sql("INSERT INTO t VALUES (1, 10)")
          sql("INSERT INTO t VALUES (2, 20)")

          val table = loadTable("t")
          assert(
            table.coreOptions().dataEvolutionMetadataMemoryOptimizationEnabled() ==
              (metadataMemoryMode != "off"))
          val readSnapshot = table.latestSnapshot().get()
          val dataSplits = table
            .newSnapshotReader()
            .withSnapshot(readSnapshot)
            .read()
            .splits()
            .asScala
            .collect { case split: DataSplit => split }
            .toSeq
          val firstRowIds = dataSplits
            .flatMap(_.dataFiles().asScala)
            .map(_.firstRowId().longValue())
            .sorted
          val firstRowId = udf((rowId: Long) => firstRowIds.takeWhile(_ <= rowId).last)
          val stagedRows = sql("SELECT b + 1 AS b, _ROW_ID FROM t WHERE id = 1")
            .withColumn("_FIRST_ROW_ID", firstRowId(col("_ROW_ID")))
            .select("b", "_FIRST_ROW_ID", "_ROW_ID")
          val stagedUpdates =
            DataEvolutionPaimonWriter(table, dataSplits).writePartialFields(stagedRows, Seq("b"))

          sql("CALL sys.compact(table => 't')").collect()
          sql("UPDATE t SET b = 99 WHERE id = 1").collect()

          val writer = PaimonSparkWriter(table)
          val targetRelation =
            PaimonRelation.getPaimonRelation(spark.table("t").queryExecution.analyzed)
          val exception = intercept[RuntimeException] {
            DataEvolutionRowIdConflictCommitter.commit(
              spark,
              table,
              targetRelation,
              writer,
              stagedUpdates,
              Nil,
              readSnapshot.id(),
              Operation.MERGE)
          }

          assert(hasMessage(exception, ErrorMessages.DATA_EVOLUTION_ROW_ID_CONFLICT_MESSAGE))
          checkAnswer(sql("SELECT id, b FROM t ORDER BY id"), Seq(Row(1, 99), Row(2, 20)))
        }
      }
  }

  test("Data Evolution: concurrent merge and merge") {
    withTable("s", "t") {
      sql(s"""
            CREATE TABLE t (id INT, b INT, c INT) TBLPROPERTIES (
                 'row-tracking.enabled' = 'true',
                 'data-evolution.enabled' = 'true')
          """)
      sql("INSERT INTO t VALUES (1, 0, 0)")
      Seq((1, 1, 1)).toDF("id", "b", "c").createOrReplaceTempView("s")

      def doMerge(): Unit = {
        doWithRetry(
          () => sql(s"""
                       |MERGE INTO t
                       |USING s
                       |ON t.id = s.id
                       |WHEN MATCHED THEN
                       |UPDATE SET t.id = s.id, t.b = s.b + t.b, t.c = s.c + t.c
                       |""".stripMargin).collect(),
          ErrorMessages.DATA_EVOLUTION_ROW_ID_CONFLICT_MESSAGE
        )
      }

      val mergeInto1 = Future {
        for (_ <- 1 to 10) {
          doMerge()
        }
      }

      val mergeInto2 = Future {
        for (_ <- 1 to 10) {
          doMerge()
        }
      }

      Await.result(mergeInto1, 60.seconds)
      Await.result(mergeInto2, 60.seconds)

      checkAnswer(sql("SELECT * FROM t"), Seq(Row(1, 20, 20)))
    }
  }

  test("Data Evolution: concurrent merge with disjoint update columns") {
    withTable("sb", "sc", "t") {
      sql(s"""
            CREATE TABLE t (id INT, b INT, c INT) TBLPROPERTIES (
                 'row-tracking.enabled' = 'true',
                 'data-evolution.enabled' = 'true')
          """)
      sql("INSERT INTO t VALUES (1, 0, 0)")
      Seq((1, 1)).toDF("id", "b").createOrReplaceTempView("sb")
      Seq((1, 1)).toDF("id", "c").createOrReplaceTempView("sc")

      val mergeB = Future {
        for (_ <- 1 to 10) {
          doWithRetry(() => sql(s"""
                                   |MERGE INTO t
                                   |USING sb
                                   |ON t.id = sb.id
                                   |WHEN MATCHED THEN
                                   |UPDATE SET t.b = sb.b + t.b
                                   |""".stripMargin).collect())
        }
      }

      val mergeC = Future {
        for (_ <- 1 to 10) {
          doWithRetry(() => sql(s"""
                                   |MERGE INTO t
                                   |USING sc
                                   |ON t.id = sc.id
                                   |WHEN MATCHED THEN
                                   |UPDATE SET t.c = sc.c + t.c
                                   |""".stripMargin).collect())
        }
      }

      Await.result(mergeB, 60.seconds)
      Await.result(mergeC, 60.seconds)

      checkAnswer(sql("SELECT * FROM t"), Seq(Row(1, 10, 10)))
    }
  }

  test("Data Evolution: concurrent merge with disjoint sub-field updates") {
    withTable("sb", "sc", "t") {
      sql(s"""
            CREATE TABLE t (id INT, nest STRUCT<b: INT, c: INT>) TBLPROPERTIES (
                 'row-tracking.enabled' = 'true',
                 'data-evolution.enabled' = 'true',
                 'data-evolution.nested-field.enabled' = 'true')
          """)
      sql("INSERT INTO t VALUES (1, named_struct('b', 0, 'c', 0))")
      Seq((1, 1)).toDF("id", "b").createOrReplaceTempView("sb")
      Seq((1, 1)).toDF("id", "c").createOrReplaceTempView("sc")

      // two writers updating disjoint leaves of the SAME struct column; neither may clobber the
      // other's leaf, so both counters must reach 10
      val mergeB = Future {
        for (_ <- 1 to 10) {
          doWithRetry(() => sql(s"""
                                   |MERGE INTO t
                                   |USING sb
                                   |ON t.id = sb.id
                                   |WHEN MATCHED THEN
                                   |UPDATE SET t.nest.b = sb.b + t.nest.b
                                   |""".stripMargin).collect())
        }
      }

      val mergeC = Future {
        for (_ <- 1 to 10) {
          doWithRetry(() => sql(s"""
                                   |MERGE INTO t
                                   |USING sc
                                   |ON t.id = sc.id
                                   |WHEN MATCHED THEN
                                   |UPDATE SET t.nest.c = sc.c + t.nest.c
                                   |""".stripMargin).collect())
        }
      }

      Await.result(mergeB, 60.seconds)
      Await.result(mergeC, 60.seconds)

      checkAnswer(sql("SELECT id, nest.b, nest.c FROM t"), Seq(Row(1, 10, 10)))
    }
  }

  Seq("off", "lightweight").foreach {
    metadataMemoryMode =>
      test(
        s"Data Evolution: rebasing a staged sub-field update keeps a NULL struct null (metadata memory: $metadataMemoryMode)") {
        withTable("t") {
          sql(s"""
                 |CREATE TABLE t (id INT, nest STRUCT<a: INT, b: STRING>) TBLPROPERTIES (
                 |  'row-tracking.enabled' = 'true',
                 |  'compaction.min.file-num' = '2',
                 |  'commit.max-retries' = '0',
                 |  'data-evolution.row-id-conflict-rewrite.max-size' = '0 B',
                 |  'data-evolution.metadata-memory-optimization.mode' = '$metadataMemoryMode',
                 |  'data-evolution.enabled' = 'true',
                 |  'data-evolution.nested-field.enabled' = 'true')
                 |""".stripMargin)
          sql("INSERT INTO t VALUES (1, named_struct('a', 10, 'b', 'x'))")
          // a row whose whole struct is NULL, which the rebase has to carry through untouched
          sql("INSERT INTO t VALUES (2, CAST(NULL AS STRUCT<a: INT, b: STRING>))")

          val table = loadTable("t")
          assert(
            table.coreOptions().dataEvolutionMetadataMemoryOptimizationEnabled() ==
              (metadataMemoryMode != "off"))
          val readSnapshot = table.latestSnapshot().get()
          val dataSplits = table
            .newSnapshotReader()
            .withSnapshot(readSnapshot)
            .read()
            .splits()
            .asScala
            .collect { case split: DataSplit => split }
            .toSeq
          val firstRowIds = dataSplits
            .flatMap(_.dataFiles().asScala)
            .map(_.firstRowId().longValue())
            .sorted
          val firstRowId = udf((rowId: Long) => firstRowIds.takeWhile(_ <= rowId).last)
          // the staged update only covers id = 1; id = 2 is pulled in by the rebase because the
          // compacted row-id range covers it
          val stagedRows =
            sql("SELECT named_struct('a', nest.a + 1) AS nest, _ROW_ID FROM t WHERE id = 1")
              .withColumn("_FIRST_ROW_ID", firstRowId(col("_ROW_ID")))
              .select("nest", "_FIRST_ROW_ID", "_ROW_ID")
          val stagedUpdates =
            DataEvolutionPaimonWriter(table, dataSplits).writePartialFields(
              stagedRows,
              Seq("nest.a"))

          sql("CALL sys.compact(table => 't')").collect()

          val writer = PaimonSparkWriter(table)
          val targetRelation =
            PaimonRelation.getPaimonRelation(spark.table("t").queryExecution.analyzed)
          DataEvolutionRowIdConflictCommitter.commit(
            spark,
            table,
            targetRelation,
            writer,
            stagedUpdates,
            Nil,
            readSnapshot.id(),
            Operation.MERGE)

          checkAnswer(
            sql("SELECT id, nest.a, nest.b FROM t ORDER BY id"),
            Seq(Row(1, 11, "x"), Row(2, null, null)))
          // the NULL struct must not have been resurrected as a struct of NULL children
          checkAnswer(sql("SELECT id FROM t WHERE nest IS NULL"), Seq(Row(2)))
        }
      }
  }

  test("Data Evolution: concurrent merge and small files compact") {
    withTable("s", "t") {
      sql(s"""
            CREATE TABLE t (id INT, b INT, c INT) TBLPROPERTIES (
                 'row-tracking.enabled' = 'true',
                 'compaction.min.file-num' = '2',
                 'data-evolution.enabled' = 'true')
          """)
      sql("INSERT INTO t VALUES (1, 0, 0)")
      Seq((1, 1, 1)).toDF("id", "b", "c").createOrReplaceTempView("s")

      val mergeInto = Future {
        for (i <- 1 to 10) {
          doWithRetry(
            () => sql(s"""
                         |MERGE INTO t
                         |USING s
                         |ON t.id = s.id
                         |WHEN MATCHED THEN
                         |UPDATE SET t.id = s.id, t.b = s.b + t.b, t.c = s.c + t.c
                         |""".stripMargin).collect(),
            "multiple 'MERGE INTO' and 'COMPACT' operations",
            "Row ID existence conflict"
          )
          if (i > 1) {
            sql(s"INSERT INTO t VALUES ($i, $i, $i)")
          }
        }
      }

      val t = loadTable("t")

      def canBeCompacted: Boolean = {
        val split = t.newSnapshotReader().read().splits().get(0).asInstanceOf[DataSplit]
        split.dataFiles().size() > 1
      }

      val compact = Future {
        for (_ <- 1 to 10) {
          while (!canBeCompacted) {
            Thread.sleep(1)
          }
          doWithRetry(
            () => sql("CALL sys.compact(table => 't')"),
            "multiple 'MERGE INTO' and 'COMPACT' operations",
            "Row ID existence conflict")
        }
      }

      Await.result(mergeInto, 60.seconds)
      Await.result(compact, 60.seconds)

      checkAnswer(
        sql("SELECT * FROM t"),
        Seq(
          Row(1, 10, 10),
          Row(2, 2, 2),
          Row(3, 3, 3),
          Row(4, 4, 4),
          Row(5, 5, 5),
          Row(6, 6, 6),
          Row(7, 7, 7),
          Row(8, 8, 8),
          Row(9, 9, 9),
          Row(10, 10, 10)))
    }
  }

  test("Row Tracking: read row Tracking") {
    withTable("t") {
      sql("CREATE TABLE t (id INT, data STRING) TBLPROPERTIES ('row-tracking.enabled' = 'true')")
      sql("INSERT INTO t VALUES (11, 'a'), (22, 'b')")

      checkAnswer(
        sql("SELECT *, _ROW_ID, _SEQUENCE_NUMBER FROM t"),
        Seq(Row(11, "a", 0, 1), Row(22, "b", 1, 1))
      )
      checkAnswer(
        sql("SELECT _ROW_ID, data, _SEQUENCE_NUMBER, id FROM t"),
        Seq(Row(0, "a", 1, 11), Row(1, "b", 1, 22))
      )
    }
  }

  test("Row Tracking: compact table") {
    withTable("t") {
      sql(
        "CREATE TABLE t (id INT, data INT) TBLPROPERTIES ('row-tracking.enabled' = 'true', 'compaction.min.file-num'='2')")

      sql("INSERT INTO t VALUES (1, 1)")
      sql("INSERT INTO t VALUES (2, 2)")
      sql("INSERT INTO t VALUES (3, 3)")
      checkAnswer(
        sql("SELECT *, _ROW_ID, _SEQUENCE_NUMBER FROM t ORDER BY id"),
        Seq(Row(1, 1, 0, 1), Row(2, 2, 1, 2), Row(3, 3, 2, 3))
      )

      sql("CALL sys.compact(table => 't')")
      val table = loadTable("t")
      assert(table.snapshotManager().latestSnapshot().commitKind().equals(CommitKind.COMPACT))
      checkAnswer(
        sql("SELECT *, _ROW_ID, _SEQUENCE_NUMBER FROM t ORDER BY id"),
        Seq(Row(1, 1, 0, 1), Row(2, 2, 1, 2), Row(3, 3, 2, 3))
      )

      sql("INSERT INTO t VALUES (4, '4')")
      sql("INSERT INTO t VALUES (5, '5')")
      // snapshot 7: should merge files with sequence numbers [1, 6]
      sql("CALL sys.compact(table => 't')")
      checkAnswer(
        sql("SELECT min_sequence_number, max_sequence_number FROM `t$files`"),
        Seq(Row(1, 6))
      )
      // snapshot 8: Updated record has null sequence number
      sql("UPDATE t SET data = 22 WHERE id = 2")

      // snapshot 9 ~ 10: add new file, and set sequence number to null
      sql("INSERT INTO t SELECT /*+ REPARTITION(1) */ id, id AS data FROM range(6, 8)")
      sql("UPDATE t SET data = 67 WHERE _SEQUENCE_NUMBER = 9")
      checkAnswer(
        sql(
          "SELECT min_sequence_number, max_sequence_number FROM `t$files` order by min_sequence_number"),
        Seq(Row(1, 8), Row(10, 10))
      )
      checkAnswer(
        sql("SELECT *, _ROW_ID, _SEQUENCE_NUMBER FROM t ORDER BY id"),
        Seq(
          Row(1, 1, 0, 1),
          Row(2, 22, 1, 8),
          Row(3, 3, 2, 3),
          Row(4, 4, 3, 5),
          Row(5, 5, 4, 6),
          Row(6, 67, 5, 10),
          Row(7, 67, 6, 10))
      )
    }
  }

  test("Row Tracking: delete table") {
    withTable("t") {
      // only enable row tracking
      sql("CREATE TABLE t (id INT, data INT) TBLPROPERTIES ('row-tracking.enabled' = 'true')")
      runAndCheckAnswer()
      sql("DROP TABLE t")

      // enable row tracking and deletion vectors
      sql(
        "CREATE TABLE t (id INT, data INT) TBLPROPERTIES ('row-tracking.enabled' = 'true', 'deletion-vectors.enabled' = 'true')")
      runAndCheckAnswer()

      def runAndCheckAnswer(): Unit = {
        sql("INSERT INTO t SELECT /*+ REPARTITION(1) */ id, id AS data FROM range(1, 4)")
        sql("DELETE FROM t WHERE id = 2")
        checkAnswer(
          sql("SELECT *, _ROW_ID, _SEQUENCE_NUMBER FROM t ORDER BY id"),
          Seq(Row(1, 1, 0, 1), Row(3, 3, 2, 1))
        )
        sql("DELETE FROM t WHERE _ROW_ID = 2")
        checkAnswer(
          sql("SELECT *, _ROW_ID, _SEQUENCE_NUMBER FROM t ORDER BY id"),
          Seq(Row(1, 1, 0, 1))
        )
      }
    }
  }

  test("Data Evolution: delete by row id range keeps other file groups") {
    withTable("t") {
      sql(
        "CREATE TABLE t (id INT, data INT) TBLPROPERTIES ('row-tracking.enabled' = 'true', 'data-evolution.enabled' = 'true', 'deletion-vectors.enabled' = 'true')")
      sql("INSERT INTO t VALUES (1, 10), (2, 20)")
      sql("INSERT INTO t VALUES (3, 30), (4, 40)")

      sql("DELETE FROM t WHERE id = 3 AND _ROW_ID BETWEEN 2 AND 2")
      checkAnswer(
        sql("SELECT id, data, _ROW_ID FROM t ORDER BY id"),
        Seq(Row(1, 10, 0), Row(2, 20, 1), Row(4, 40, 3)))

      // A row-id condition under OR cannot restrict the scan to that row-id range.
      sql("DELETE FROM t WHERE _ROW_ID = 0 OR id = 4")
      checkAnswer(sql("SELECT id, data, _ROW_ID FROM t"), Seq(Row(2, 20, 1)))
    }
  }

  test("Data Evolution: user _row_id predicate does not prune metadata row id files") {
    withTable("t") {
      sql("""
            |CREATE TABLE t (id INT, `_row_id` BIGINT, data INT) TBLPROPERTIES (
            |  'row-tracking.enabled' = 'true',
            |  'data-evolution.enabled' = 'true',
            |  'deletion-vectors.enabled' = 'true',
            |  'compaction.min.file-num' = '100')
            |""".stripMargin)
      sql("INSERT INTO t VALUES (1, 100, 10)")
      sql("INSERT INTO t VALUES (2, 100, 20)")

      val relation = createRelationV2("t")
      val userRowId = relation.output.find(_.name == "_row_id").get
      case class RowLevelProbe(override val table: FileStoreTable) extends PaimonRowLevelCommand {
        override def run(sparkSession: SparkSession): Seq[Row] = Seq.empty

        def candidates(condition: Expression): Seq[DataSplit] =
          findCandidateDataSplits(condition, relation)
      }
      def fileCount(splits: Seq[DataSplit]): Int =
        splits.flatMap(_.dataFiles().asScala.map(_.fileName())).distinct.size

      val probe = RowLevelProbe(loadTable("t"))
      assert(fileCount(probe.candidates(Literal.TrueLiteral)) == 2)
      assert(fileCount(probe.candidates(EqualTo(userRowId, Literal(100L)))) == 2)
    }
  }

  test("Data Evolution: row id delete prunes a multi-file table") {
    withTable("t") {
      sql("""
            |CREATE TABLE t (id INT, data INT) TBLPROPERTIES (
            |  'row-tracking.enabled' = 'true',
            |  'data-evolution.enabled' = 'true',
            |  'deletion-vectors.enabled' = 'true',
            |  'compaction.min.file-num' = '100')
            |""".stripMargin)
      for (batch <- 0 until 12) {
        sql(
          s"INSERT INTO t SELECT /*+ REPARTITION(1) */ id, id FROM range(${batch * 100}, ${(batch + 1) * 100})")
      }

      val relation = createRelationV2("t")
      val rowId = (relation.output ++ relation.metadataOutput)
        .find(_.name == "_ROW_ID")
        .get
      case class RowLevelProbe(override val table: FileStoreTable) extends PaimonRowLevelCommand {
        override def run(sparkSession: SparkSession): Seq[Row] = Seq.empty

        def candidates(
            condition: Expression,
            targetRelation: DataSourceV2Relation = relation): Seq[DataSplit] =
          findCandidateDataSplits(condition, targetRelation)
      }
      val probe = RowLevelProbe(loadTable("t"))
      def fileCount(splits: Seq[DataSplit]): Int =
        splits.flatMap(_.dataFiles().asScala.map(_.fileName())).distinct.size

      val unprunedFiles = fileCount(probe.candidates(Literal.TrueLiteral))
      val prunedFiles =
        fileCount(probe.candidates(EqualTo(rowId, Literal(550L))))
      assert(unprunedFiles == 12)
      assert(prunedFiles == 1)

      val parsed = spark.sessionState.sqlParser.parsePlan("DELETE FROM t WHERE _row_id = 550")
      val lowerCaseDelete = spark.sessionState.analyzer
        .execute(parsed)
        .asInstanceOf[DeleteFromPaimonTableCommand]
      val lowerCaseFiles =
        fileCount(probe.candidates(lowerCaseDelete.condition, lowerCaseDelete.relation))
      assert(
        lowerCaseFiles == 1,
        s"condition=${lowerCaseDelete.condition}, references=${lowerCaseDelete.condition.references}, metadata=${lowerCaseDelete.relation.metadataOutput}"
      )

      sql("DELETE FROM t WHERE _row_id = 550")
      checkAnswer(sql("SELECT COUNT(*) FROM t"), Seq(Row(1199L)))
      checkAnswer(
        sql("SELECT id, _ROW_ID FROM t WHERE id BETWEEN 549 AND 551 ORDER BY id"),
        Seq(Row(549, 549L), Row(551, 551L)))
    }
  }

  test("Data Evolution: row id delete reads aligned split blob files") {
    withTable("t") {
      sql("""
            |CREATE TABLE t (id INT, picture BINARY NOT NULL, expected BINARY NOT NULL) TBLPROPERTIES (
            |  'row-tracking.enabled' = 'true',
            |  'data-evolution.enabled' = 'true',
            |  'deletion-vectors.enabled' = 'true',
            |  'blob-field' = 'picture',
            |  'blob.target-file-size' = '1 b')
            |""".stripMargin)
      sql("INSERT INTO t SELECT /*+ REPARTITION(1) */ id, X'01', X'01' FROM range(0, 1250)")

      val files = loadTable("t")
        .newSnapshotReader()
        .read()
        .splits()
        .asScala
        .collect { case split: DataSplit => split }
        .flatMap(_.dataFiles().asScala)
      assert(files.exists(file => file.firstRowId() == 0L && file.rowCount() == 1250L))
      val blobFiles = files.filter(_.fileName().endsWith(".blob"))
      assert(blobFiles.exists(_.nonNullRowIdRange().from == 0L))
      assert(blobFiles.exists(_.nonNullRowIdRange().from > 0L))

      sql("DELETE FROM t WHERE picture = expected AND _ROW_ID = 0")
      checkAnswer(sql("SELECT COUNT(*) FROM t"), Seq(Row(1249L)))
      sql("DELETE FROM t WHERE _ROW_ID = 1050")
      checkAnswer(sql("SELECT COUNT(*) FROM t"), Seq(Row(1248L)))
      checkAnswer(
        sql("SELECT id, _ROW_ID FROM t WHERE id BETWEEN 1049 AND 1051 ORDER BY id"),
        Seq(Row(1049, 1049L), Row(1051, 1051L)))
    }
  }

  test("Data Evolution: row id delete reads aligned split vector files") {
    withTable("t") {
      sql("""
            |CREATE TABLE t (id INT, embedding ARRAY<FLOAT>) TBLPROPERTIES (
            |  'bucket' = '-1',
            |  'row-tracking.enabled' = 'true',
            |  'data-evolution.enabled' = 'true',
            |  'deletion-vectors.enabled' = 'true',
            |  'vector.file.format' = 'parquet',
            |  'vector-field' = 'embedding',
            |  'field.embedding.vector-dim' = '2',
            |  'vector.target-file-size' = '1 b')
            |""".stripMargin)
      sql("""
            |INSERT INTO t SELECT /*+ REPARTITION(1) */
            |  CAST(id AS INT), array(CAST(id AS FLOAT), 0.0f) FROM range(0, 1250)
            |""".stripMargin)

      val files = loadTable("t")
        .newSnapshotReader()
        .read()
        .splits()
        .asScala
        .collect { case split: DataSplit => split }
        .flatMap(_.dataFiles().asScala)
      assert(files.exists(file => file.firstRowId() == 0L && file.rowCount() == 1250L))
      val vectorFiles = files.filter(_.fileName().contains(".vector."))
      assert(vectorFiles.exists(file => file.firstRowId() == 0L && file.rowCount() == 1000L))
      assert(vectorFiles.exists(file => file.firstRowId() == 1000L && file.rowCount() == 250L))

      sql("DELETE FROM t WHERE _ROW_ID = 1050")
      checkAnswer(sql("SELECT COUNT(*) FROM t"), Seq(Row(1249L)))
      checkAnswer(
        sql("SELECT id, _ROW_ID FROM t WHERE id BETWEEN 1049 AND 1051 ORDER BY id"),
        Seq(Row(1049, 1049L), Row(1051, 1051L)))
    }
  }

  test("Row Tracking: delete preserves row tracking metadata for update") {
    withTable("t") {
      sql("CREATE TABLE t (id INT, data INT) TBLPROPERTIES ('row-tracking.enabled' = 'true')")
      sql("INSERT INTO t SELECT /*+ REPARTITION(1) */ id, id AS data FROM range(1, 4)")

      sql("DELETE FROM t WHERE id = 2")
      sql("UPDATE t SET data = 33 WHERE _ROW_ID = 2")

      checkAnswer(
        sql("SELECT *, _ROW_ID, _SEQUENCE_NUMBER FROM t ORDER BY id"),
        Seq(Row(1, 1, 0, 1), Row(3, 33, 2, 3))
      )
    }
  }

  test("Row Tracking: update table") {
    withTable("t") {
      // only enable row tracking
      sql("CREATE TABLE t (id INT, data INT) TBLPROPERTIES ('row-tracking.enabled' = 'true')")
      runAndCheckAnswer()
      sql("DROP TABLE t")

      // enable row tracking and deletion vectors
      sql(
        "CREATE TABLE t (id INT, data INT) TBLPROPERTIES ('row-tracking.enabled' = 'true', 'deletion-vectors.enabled' = 'true')")
      runAndCheckAnswer()

      def runAndCheckAnswer(): Unit = {
        sql("INSERT INTO t SELECT /*+ REPARTITION(1) */ id, id AS data FROM range(1, 4)")
        checkAnswer(
          sql("SELECT *, _ROW_ID, _SEQUENCE_NUMBER FROM t ORDER BY id"),
          Seq(Row(1, 1, 0, 1), Row(2, 2, 1, 1), Row(3, 3, 2, 1))
        )

        sql("UPDATE t SET data = 22 WHERE id = 2")
        checkAnswer(
          sql("SELECT *, _ROW_ID, _SEQUENCE_NUMBER FROM t ORDER BY id"),
          Seq(Row(1, 1, 0, 1), Row(2, 22, 1, 2), Row(3, 3, 2, 1))
        )

        sql("UPDATE t SET data = 222 WHERE _ROW_ID = 1")
        checkAnswer(
          sql("SELECT *, _ROW_ID, _SEQUENCE_NUMBER FROM t ORDER BY id"),
          Seq(Row(1, 1, 0, 1), Row(2, 222, 1, 3), Row(3, 3, 2, 1))
        )
      }
    }
  }

  Seq(false, true).foreach {
    useV2Write =>
      test(s"Row Tracking: update struct columns with V2 write $useV2Write") {
        withSparkSQLConf("spark.paimon.write.use-v2-write" -> useV2Write.toString) {
          withTable("t") {
            sql("""CREATE TABLE t (id INT, data STRUCT<a: INT, b: STRING>, other STRUCT<a: INT>)
                  |TBLPROPERTIES ('row-tracking.enabled' = 'true')""".stripMargin)
            sql("""INSERT INTO t SELECT /*+ REPARTITION(1) */ * FROM VALUES
                  |(1, named_struct('a', 1, 'b', 'one'), named_struct('a', 10)),
                  |(2, NULL, NULL)""".stripMargin)

            sql("UPDATE t SET data.a = data.a + 1 WHERE _ROW_ID = 0")
            checkAnswer(
              sql("SELECT *, _ROW_ID, _SEQUENCE_NUMBER FROM t"),
              Seq(Row(1, Row(2, "one"), Row(10), 0L, 2L), Row(2, null, null, 1L, 1L)))

            sql("UPDATE t SET data = named_struct('b', 'three', 'a', 3) WHERE _ROW_ID = 0")
            checkAnswer(
              sql("SELECT *, _ROW_ID, _SEQUENCE_NUMBER FROM t"),
              Seq(Row(1, Row(3, "three"), Row(10), 0L, 3L), Row(2, null, null, 1L, 1L)))
          }
        }
      }
  }

  test("Row Tracking: update table without condition") {
    withTable("t") {
      sql("CREATE TABLE t (id INT, data INT) TBLPROPERTIES ('row-tracking.enabled' = 'true')")

      sql("INSERT INTO t SELECT /*+ REPARTITION(1) */ id, id AS data FROM range(1, 4)")

      sql("UPDATE t SET data = 22")
      checkAnswer(
        sql("SELECT *, _ROW_ID, _SEQUENCE_NUMBER FROM t ORDER BY id"),
        Seq(Row(1, 22, 0, 2), Row(2, 22, 1, 2), Row(3, 22, 2, 2))
      )
    }
  }

  test("Row Tracking: update") {
    withTable("s", "t") {
      spark.sql("CREATE TABLE t (id INT, data INT) TBLPROPERTIES ('row-tracking.enabled' = 'true')")
      spark.sql("INSERT INTO t SELECT /*+ REPARTITION(1) */ id, id AS data FROM range(1, 4)")

      spark.sql("UPDATE t SET data = 22 WHERE id = 2")

      spark.sql("INSERT INTO t VALUES (4, 4), (5, 5)")

      checkAnswer(
        spark.sql("SELECT *, _ROW_ID, _SEQUENCE_NUMBER FROM t"),
        Seq(Row(1, 1, 0, 1), Row(2, 22, 1, 2), Row(3, 3, 2, 1), Row(4, 4, 3, 3), Row(5, 5, 4, 3))
      )
    }
  }

  test("Row Tracking: merge into table") {
    withTable("s", "t") {
      sql("CREATE TABLE s (id INT, b INT) TBLPROPERTIES ('row-tracking.enabled' = 'true')")
      sql("INSERT INTO s VALUES (1, 11), (2, 22)")

      sql("CREATE TABLE t (id INT, b INT) TBLPROPERTIES ('row-tracking.enabled' = 'true')")
      sql("INSERT INTO t SELECT /*+ REPARTITION(1) */ id, id AS b FROM range(2, 4)")
      checkAnswer(
        sql("SELECT *, _ROW_ID, _SEQUENCE_NUMBER FROM t ORDER BY id"),
        Seq(Row(2, 2, 0, 1), Row(3, 3, 1, 1))
      )

      sql("""
            |MERGE INTO t
            |USING s
            |ON t.id = s.id
            |WHEN MATCHED THEN UPDATE SET t.b = s.b
            |WHEN NOT MATCHED THEN INSERT *
            |""".stripMargin)
      checkAnswer(
        sql("SELECT *, _ROW_ID, _SEQUENCE_NUMBER FROM t ORDER BY id"),
        Seq(Row(1, 11, 2, 2), Row(2, 22, 0, 2), Row(3, 3, 1, 1))
      )
    }
  }

  test("Row Tracking: merge into table with only insert") {
    withTable("s", "t") {
      sql("CREATE TABLE s (id INT, b INT) TBLPROPERTIES ('row-tracking.enabled' = 'true')")
      sql("INSERT INTO s VALUES (1, 11), (2, 22)")

      sql("CREATE TABLE t (id INT, b INT) TBLPROPERTIES ('row-tracking.enabled' = 'true')")
      sql("INSERT INTO t SELECT /*+ REPARTITION(1) */ id, id AS b FROM range(2, 4)")

      sql("""
            |MERGE INTO t
            |USING s
            |ON t.id = s.id
            |WHEN NOT MATCHED THEN INSERT *
            |""".stripMargin)
      checkAnswer(
        sql("SELECT *, _ROW_ID, _SEQUENCE_NUMBER FROM t ORDER BY id"),
        Seq(Row(1, 11, 2, 2), Row(2, 2, 0, 1), Row(3, 3, 1, 1))
      )
    }
  }

  test("Row Tracking: merge into table with only delete") {
    withTable("s", "t") {
      sql("CREATE TABLE s (id INT, b INT) TBLPROPERTIES ('row-tracking.enabled' = 'true')")
      sql("INSERT INTO s VALUES (1, 11), (2, 22)")

      sql("CREATE TABLE t (id INT, b INT) TBLPROPERTIES ('row-tracking.enabled' = 'true')")
      sql("INSERT INTO t SELECT /*+ REPARTITION(1) */ id, id AS b FROM range(2, 4)")

      sql("""
            |MERGE INTO t
            |USING s
            |ON t.id = s.id
            |WHEN MATCHED THEN DELETE
            |""".stripMargin)
      checkAnswer(
        sql("SELECT *, _ROW_ID, _SEQUENCE_NUMBER FROM t ORDER BY id"),
        Seq(Row(3, 3, 1, 1))
      )
    }
  }

  test("Row Tracking: merge into table with only update") {
    withTable("s", "t") {
      sql("CREATE TABLE s (id INT, b INT) TBLPROPERTIES ('row-tracking.enabled' = 'true')")
      sql("INSERT INTO s VALUES (1, 11), (2, 22)")

      sql("CREATE TABLE t (id INT, b INT) TBLPROPERTIES ('row-tracking.enabled' = 'true')")
      sql("INSERT INTO t SELECT /*+ REPARTITION(1) */ id, id AS b FROM range(2, 4)")

      sql("""
            |MERGE INTO t
            |USING s
            |ON t.id = s.id
            |WHEN MATCHED THEN UPDATE SET *
            |""".stripMargin)
      checkAnswer(
        sql("SELECT *, _ROW_ID, _SEQUENCE_NUMBER FROM t ORDER BY id"),
        Seq(Row(2, 22, 0, 2), Row(3, 3, 1, 1))
      )
    }
  }

  test("Data Evolution: insert into table with data-evolution") {
    withTable("s", "t") {
      sql("CREATE TABLE s (id INT, b INT)")
      sql("INSERT INTO s VALUES (1, 11), (2, 22)")

      sql(
        "CREATE TABLE t (id INT, b INT, c INT) TBLPROPERTIES ('row-tracking.enabled' = 'true', 'data-evolution.enabled' = 'true')")
      sql("INSERT INTO t SELECT /*+ REPARTITION(1) */ id, id AS b, id AS c FROM range(2, 4)")

      sql("""
            |MERGE INTO t
            |USING s
            |ON t.id = s.id
            |WHEN NOT MATCHED THEN INSERT (id, b, c) VALUES (id, b, 11)
            |""".stripMargin)

      checkAnswer(
        sql("SELECT *, _ROW_ID, _SEQUENCE_NUMBER FROM t ORDER BY id"),
        Seq(Row(1, 11, 11, 2, 2), Row(2, 2, 2, 0, 1), Row(3, 3, 3, 1, 1))
      )
    }
  }

  test("Data Evolution: insert into table with data-evolution partial insert") {
    withTable("s", "t") {
      sql("CREATE TABLE s (id INT, b INT)")
      sql("INSERT INTO s VALUES (1, 11), (2, 22)")

      sql(
        "CREATE TABLE t (id INT, b INT, c INT) TBLPROPERTIES ('row-tracking.enabled' = 'true', 'data-evolution.enabled' = 'true')")
      sql("INSERT INTO t SELECT /*+ REPARTITION(1) */ id, id AS b, id AS c FROM range(2, 4)")

      sql("""
            |MERGE INTO t
            |USING s
            |ON t.id = s.id
            |WHEN NOT MATCHED THEN INSERT (id, b) VALUES (-1, b)
            |""".stripMargin)

      sql("""
            |MERGE INTO t
            |USING s
            |ON t.id = s.id
            |WHEN NOT MATCHED THEN INSERT (b) VALUES (b)
            |""".stripMargin)

      sql("""
            |MERGE INTO t
            |USING s
            |ON t.id = s.id
            |WHEN NOT MATCHED THEN INSERT (id, c) VALUES (3, 4)
            |""".stripMargin)

      checkAnswer(
        sql("SELECT * FROM t ORDER BY id"),
        Seq(Row(null, 11, null), Row(-1, 11, null), Row(2, 2, 2), Row(3, 3, 3), Row(3, null, 4))
      )
    }
  }

  test("Data Evolution: merge into table with data-evolution") {
    Seq("parquet", "avro").foreach {
      format =>
        withTable("s", "t") {
          sql("CREATE TABLE s (id INT, b INT)")
          sql("INSERT INTO s VALUES (1, 11), (2, 22)")

          sql(s"""CREATE TABLE t (id INT, b INT, c INT) TBLPROPERTIES
                 |('row-tracking.enabled' = 'true',
                 |'data-evolution.enabled' = 'true',
                 |'file.format' = '$format'
                 |)""".stripMargin)
          sql("INSERT INTO t SELECT /*+ REPARTITION(1) */ id, id AS b, id AS c FROM range(2, 4)")

          sql("""
                |MERGE INTO t
                |USING s
                |ON t.id = s.id
                |WHEN MATCHED THEN UPDATE SET t.b = s.b
                |WHEN NOT MATCHED THEN INSERT (id, b, c) VALUES (id, b, 11)
                |""".stripMargin)
          checkAnswer(sql("SELECT count(*) FROM t"), Seq(Row(3)))
          checkAnswer(
            sql("SELECT *, _ROW_ID, _SEQUENCE_NUMBER FROM t ORDER BY id"),
            Seq(Row(1, 11, 11, 2, 2), Row(2, 22, 2, 0, 2), Row(3, 3, 3, 1, 2))
          )
        }
    }
  }

  test("Data Evolution: merge into with a spilling append write buffer") {
    withTable("s", "t") {
      sql("""CREATE TABLE t (id INT, b STRING, c INT) TBLPROPERTIES
            |('row-tracking.enabled' = 'true',
            |'data-evolution.enabled' = 'true',
            |'write-buffer-for-append' = 'true',
            |'write-buffer-size' = '256 kb',
            |'page-size' = '64 kb')""".stripMargin)
      sql(
        "INSERT INTO t SELECT /*+ REPARTITION(1) */ CAST(id AS INT), CAST(id AS STRING), " +
          "CAST(id AS INT) FROM range(0, 20000)")
      sql("CREATE TABLE s (id INT, b STRING)")
      sql(
        "INSERT INTO s SELECT CAST(id AS INT), concat(repeat('x', 100), CAST(id AS STRING)) " +
          "FROM range(0, 20000)")

      sql("""
            |MERGE INTO t
            |USING s
            |ON t.id = s.id
            |WHEN MATCHED THEN UPDATE SET t.b = s.b
            |""".stripMargin)
      checkAnswer(
        sql(
          "SELECT count(*) FROM t WHERE b = concat(repeat('x', 100), CAST(id AS STRING)) " +
            "AND c = id"),
        Seq(Row(20000)))
    }
  }

  test("Data Evolution: merge into table with data-evolution for any source table") {
    withTable("s", "t") {
      Seq((1, 11), (2, 22)).toDF("id", "b").createOrReplaceTempView("s")

      sql(
        "CREATE TABLE t (id INT, b INT, c INT) TBLPROPERTIES ('row-tracking.enabled' = 'true', 'data-evolution.enabled' = 'true')")
      sql("INSERT INTO t SELECT /*+ REPARTITION(1) */ id, id AS b, id AS c FROM range(2, 4)")

      sql("""
            |MERGE INTO t
            |USING s
            |ON t.id = s.id
            |WHEN MATCHED THEN UPDATE SET t.b = s.b
            |WHEN NOT MATCHED THEN INSERT (id, b, c) VALUES (id, b, 11)
            |""".stripMargin)
      checkAnswer(sql("SELECT count(*) FROM t"), Seq(Row(3)))
      checkAnswer(
        sql("SELECT *, _ROW_ID, _SEQUENCE_NUMBER FROM t ORDER BY id"),
        Seq(Row(1, 11, 11, 2, 2), Row(2, 22, 2, 0, 2), Row(3, 3, 3, 1, 2))
      )
    }
  }

  test("Data Evolution: merge into table with data-evolution complex") {
    withTable("source", "target") {
      sql("CREATE TABLE source (a INT, b INT, c STRING)")
      sql(
        "INSERT INTO source VALUES (1, 100, 'c11'), (3, 300, 'c33'), (5, 500, 'c55'), (7, 700, 'c77'), (9, 900, 'c99')")

      sql(
        "CREATE TABLE target (a INT, b INT, c STRING) TBLPROPERTIES ('row-tracking.enabled' = 'true', 'data-evolution.enabled' = 'true')")
      sql(
        "INSERT INTO target values (1, 10, 'c1'), (2, 20, 'c2'), (3, 30, 'c3'), (4, 40, 'c4'), (5, 50, 'c5')")

      sql(s"""
             |MERGE INTO target
             |USING source
             |ON target.a = source.a
             |WHEN MATCHED AND target.a = 5 THEN UPDATE SET b = source.b + target.b
             |WHEN MATCHED AND source.c > 'c2' THEN UPDATE SET b = source.b, c = source.c
             |WHEN NOT MATCHED AND c > 'c9' THEN INSERT (a, b, c) VALUES (a, b * 1.1, c)
             |WHEN NOT MATCHED THEN INSERT *
             |""".stripMargin)
      checkAnswer(
        sql("SELECT *, _ROW_ID, _SEQUENCE_NUMBER FROM target ORDER BY a"),
        Seq(
          Row(1, 10, "c1", 0, 2),
          Row(2, 20, "c2", 1, 2),
          Row(3, 300, "c33", 2, 2),
          Row(4, 40, "c4", 3, 2),
          Row(5, 550, "c5", 4, 2),
          Row(7, 700, "c77", 5, 2),
          Row(9, 990, "c99", 6, 2))
      )
    }
  }

  Seq(false, true).foreach {
    filePruning =>
      test(s"Data Evolution: merge into file pruning: $filePruning") {
        withSparkSQLConf(
          "spark.paimon.data-evolution.merge-into.file-pruning" ->
            filePruning.toString) {
          withTable("source", "target") {
            sql("CREATE TABLE source (id INT, b INT, dt STRING)")
            sql("INSERT INTO source VALUES (1, 100, '2026-05-28'), (3, 300, '2026-05-28')")

            sql("""
                  |CREATE TABLE target (id INT, b INT, c STRING, dt STRING)
                  |TBLPROPERTIES (
                  |  'row-tracking.enabled' = 'true',
                  |  'data-evolution.enabled' = 'true')
                  |PARTITIONED BY (dt)
                  |""".stripMargin)
            sql("INSERT INTO target VALUES (1, 10, 'old-1', '2026-05-28'), (2, 20, 'old-2', '2026-05-28'), (4, 40, 'old-4', '2026-05-29')")

            executeMergeIntoAndAssertFilePruning(
              """
                |MERGE INTO target
                |USING source
                |ON target.id = source.id AND target.dt = source.dt
                |WHEN MATCHED THEN UPDATE SET target.b = source.b
                |WHEN NOT MATCHED THEN INSERT (id, b, c, dt) VALUES (id, b, 'new', dt)
                |""".stripMargin,
              filePruning
            )

            checkAnswer(
              sql("SELECT id, b, c, dt FROM target ORDER BY id"),
              Seq(
                Row(1, 100, "old-1", "2026-05-28"),
                Row(2, 20, "old-2", "2026-05-28"),
                Row(3, 300, "new", "2026-05-28"),
                Row(4, 40, "old-4", "2026-05-29"))
            )
          }
        }
      }
  }

  private def executeMergeIntoAndAssertFilePruning(mergeSql: String, filePruning: Boolean): Unit = {
    @volatile var hasTargetFilePruningJoin = false
    val listener = new QueryExecutionListener {
      override def onSuccess(funcName: String, qe: QueryExecution, durationNs: Long): Unit = {
        checkPlan(qe.analyzed)
      }

      override def onFailure(funcName: String, qe: QueryExecution, exception: Exception): Unit = {
        checkPlan(qe.analyzed)
      }

      private def checkPlan(plan: LogicalPlan): Unit = {
        if (isTargetFilePruningJoinPlan(plan)) {
          hasTargetFilePruningJoin = true
          assert(
            filePruning,
            s"File pruning join should be skipped when file pruning is disabled: $plan")
        }
      }
    }

    spark.listenerManager.register(listener)
    try {
      sql(mergeSql)
      Utils.waitUntilEventEmpty(spark)
    } finally {
      spark.listenerManager.unregister(listener)
    }

    if (filePruning) {
      assert(hasTargetFilePruningJoin, "Expected target file pruning join plan.")
    }
  }

  private def isTargetFilePruningJoinPlan(plan: LogicalPlan): Boolean = {
    plan.collectFirst { case _: Deduplicate => true }.nonEmpty &&
    plan.collectFirst { case _: Join => true }.nonEmpty &&
    plan.collectFirst {
      case SubqueryAlias(identifier, _) if identifier.name == "_left" => true
    }.nonEmpty &&
    plan.collectFirst { case _: MergeRows => true }.isEmpty
  }

  test("Data Evolution: merge into skip file pruning push down partition filter in on condition") {
    withSparkSQLConf("spark.paimon.data-evolution.merge-into.file-pruning" -> "false") {
      withTempView("source") {
        withTable("target") {
          Seq((1, 100), (2, 200), (3, 300)).toDF("id", "b").createOrReplaceTempView("source")

          sql("""
                |CREATE TABLE target (id INT, b INT, dt STRING)
                |TBLPROPERTIES (
                |  'row-tracking.enabled' = 'true',
                |  'data-evolution.enabled' = 'true')
                |PARTITIONED BY (dt)
                |""".stripMargin)
          sql("""
                |INSERT INTO target VALUES
                |  (1, 10, '2026-05-28'),
                |  (2, 20, '2026-05-29'),
                |  (3, 30, '2026-05-30')
                |""".stripMargin)

          val mergeSql =
            """
              |MERGE INTO target
              |USING source
              |ON target.id = source.id AND target.dt = '2026-05-28'
              |WHEN MATCHED THEN UPDATE SET target.b = source.b
              |""".stripMargin

          executeMergeIntoAndAssertPartitionPruned(mergeSql)
          checkAnswer(
            sql("SELECT id, b, dt FROM target ORDER BY id"),
            Seq(Row(1, 100, "2026-05-28"), Row(2, 20, "2026-05-29"), Row(3, 30, "2026-05-30"))
          )
        }
      }
    }
  }

  test("Data Evolution: MERGE file pruning uses the target row ID with a source aliased _left") {
    withSparkSQLConf("spark.paimon.data-evolution.merge-into.file-pruning" -> "true") {
      withTable("target") {
        sql("""
              |CREATE TABLE target (id INT, v INT, p INT)
              |PARTITIONED BY (p)
              |TBLPROPERTIES ('row-tracking.enabled' = 'true', 'data-evolution.enabled' = 'true')
              |""".stripMargin)
        sql("INSERT INTO target VALUES (1, 10, 1), (2, 20, 2)")

        val mergeSql = """
                         |MERGE INTO target t
                         |USING (
                         |  SELECT id, v + 50 AS v, p, _ROW_ID + 1000L AS _ROW_ID
                         |  FROM target WHERE p = 1
                         |) _left
                         |ON t.id = _left.id AND t.p = _left.p
                         |WHEN MATCHED THEN UPDATE SET v = _left.v
                         |""".stripMargin
        executeMergeIntoAndAssertFilePruning(mergeSql, filePruning = true)
        checkAnswer(sql("SELECT * FROM target"), Seq(Row(1, 60, 1), Row(2, 20, 2)))
      }
    }
  }

  test("Data Evolution: MERGE propagates static partitions through tombstone EXISTS and UNION") {
    val original = Seq(
      Row(1, 10, 1, "x"),
      Row(2, 20, 1, "x"),
      Row(4, 40, 1, "y"),
      Row(5, 50, 2, "x"),
      Row(6, 60, 2, "y"),
      Row(7, 70, 1, null),
      Row(8, 80, 1, null))
    val single = original.filterNot(row => Set(1, 2).contains(row.getInt(0))) ++
      Seq(Row(1, 100, 1, "x"), Row(3, 300, 1, "x"))
    val multiple = single.filterNot(_.getInt(0) == 6) :+ Row(6, 600, 2, "y")
    val nullSafe = original.filterNot(row => Set(7, 8).contains(row.getInt(0))) ++
      Seq(Row(7, 700, 1, null), Row(9, 900, 1, null))

    val unbounded = multiple.filterNot(_.getInt(0) == 7) ++
      Seq(Row(7, 700, 1, null), Row(9, 900, 1, null))
    val noExists = Seq(Row(1, 100, 1, "x"), Row(3, 300, 1, "x"))

    case class Scenario(
        sourceFilter: String,
        expectedRows: Seq[Row],
        targetPartitions: Int,
        tombstonePartitions: Int,
        positiveExists: Boolean = true,
        boundNormalArm: Boolean = true,
        filePruning: Boolean = false,
        cacheSource: Boolean = false)

    val singleFilter = "dt = 1 AND region = 'x'"
    Seq(
      Scenario(singleFilter, single, 1, 1),
      Scenario(singleFilter, single, 1, 1, filePruning = true),
      Scenario("(dt = 1 AND region = 'x') OR (dt = 2 AND region = 'y')", multiple, 2, 2),
      Scenario("dt = 1 AND region IS NULL", nullSafe, 1, 1),
      Scenario(s"$singleFilter AND value < 0", original, 1, 1),
      Scenario(singleFilter, noExists, 5, 5, positiveExists = false),
      Scenario(singleFilter, unbounded, 5, 1, boundNormalArm = false),
      Scenario(singleFilter, single, 5, 5, cacheSource = true)
    ).foreach {
      scenario =>
        withTable("target", "tombstone_source") {
          sql("""
                |CREATE TABLE target (id INT, value INT, dt INT, region STRING)
                |PARTITIONED BY (dt, region)
                |TBLPROPERTIES ('row-tracking.enabled' = 'true', 'data-evolution.enabled' = 'true',
                |'deletion-vectors.enabled' = 'true')
                |""".stripMargin)
          sql("""
                |INSERT INTO target VALUES (1, 10, 1, 'x'), (2, 20, 1, 'x'), (4, 40, 1, 'y'),
                |(5, 50, 2, 'x'), (6, 60, 2, 'y'), (7, 70, 1, NULL), (8, 80, 1, NULL)
                |""".stripMargin)
          sql("CREATE TABLE tombstone_source (id INT, value INT, dt INT, region STRING)")
          sql("""
                |INSERT INTO tombstone_source VALUES (1, 100, 1, 'x'), (3, 300, 1, 'x'),
                |(6, 600, 2, 'y'), (7, 700, 1, NULL), (9, 900, 1, NULL)
                |""".stripMargin)

          val exists = if (scenario.positiveExists) {
            "EXISTS (SELECT 1 FROM batch p WHERE o.dt <=> p.dt AND o.region <=> p.region) AND "
          } else ""
          val normalArm = if (scenario.boundNormalArm) "batch" else "tombstone_source"
          val scans = new java.util.concurrent.CopyOnWriteArrayList[(Boolean, Int)]()
          val listener = new QueryExecutionListener {
            override def onFailure(name: String, qe: QueryExecution, error: Exception): Unit = ()

            override def onSuccess(name: String, qe: QueryExecution, duration: Long): Unit = {
              collect(qe.executedPlan) {
                case batch: BatchScanExec
                    if batch.scan.isInstanceOf[BaseScan] &&
                      batch.scan.description().contains("[target]") =>
                  val scan = batch.scan.asInstanceOf[BaseScan]
                  val partitions = scan.inputSplits.collect {
                    case split: DataSplit => split.partition()
                  }.toSet
                  (scan.isInstanceOf[PaimonSplitScan], partitions.size)
              }.foreach(scans.add)
            }
          }

          Utils.waitUntilEventEmpty(spark)
          spark.listenerManager.register(listener)
          try {
            if (scenario.cacheSource) {
              spark.catalog.cacheTable("tombstone_source")
            }
            withSparkSQLConf(
              "spark.paimon.data-evolution.merge-into.file-pruning" -> scenario.filePruning.toString) {
              sql(s"""
                     |MERGE INTO target t USING (
                     |  WITH batch AS (SELECT * FROM tombstone_source WHERE ${scenario.sourceFilter})
                     |  SELECT id, value, dt, region, FALSE AS tombstone FROM $normalArm s
                     |  UNION ALL
                     |  SELECT o.id, o.value, o.dt, o.region, TRUE AS tombstone FROM target o
                     |  WHERE ${exists}NOT EXISTS (SELECT 1 FROM batch n
                     |    WHERE o.id <=> n.id AND o.dt <=> n.dt AND o.region <=> n.region)
                     |) u ON t.id <=> u.id AND t.dt <=> u.dt AND t.region <=> u.region
                     |WHEN MATCHED AND u.tombstone THEN DELETE
                     |WHEN MATCHED AND NOT u.tombstone THEN UPDATE SET value = u.value
                     |WHEN NOT MATCHED AND NOT u.tombstone THEN INSERT (id, value, dt, region)
                     |  VALUES (u.id, u.value, u.dt, u.region)
                     |""".stripMargin).collect()
              Utils.waitUntilEventEmpty(spark)
            }
          } finally {
            spark.listenerManager.unregister(listener)
            if (scenario.cacheSource) {
              spark.catalog.uncacheTable("tombstone_source")
            }
          }
          checkAnswer(sql("SELECT * FROM target"), scenario.expectedRows)
          val targetReads = scans.asScala.collect { case (true, partitions) => partitions }
          val tombstoneReads = scans.asScala.collect { case (false, partitions) => partitions }
          if (scenario.expectedRows == original) {
            assert(targetReads.forall(_ <= scenario.targetPartitions), scans)
            assert(tombstoneReads.forall(_ <= scenario.tombstonePartitions), scans)
          } else if (!scenario.cacheSource) {
            assert(
              targetReads.nonEmpty && targetReads.forall(_ == scenario.targetPartitions),
              scans)
            assert(
              tombstoneReads.nonEmpty && tombstoneReads.forall(_ == scenario.tombstonePartitions),
              scans)
            if (scenario.filePruning) {
              assert(targetReads.size >= 2, "Expected the probe to use the restricted splits.")
            }
          }
        }
    }
  }

  test("Data Evolution: MERGE runtime partition pruning ignores unused source projections") {
    withTable("target", "runtime_source") {
      sql("""CREATE TABLE target (id INT, v INT, p INT) PARTITIONED BY (p)
            |TBLPROPERTIES ('row-tracking.enabled' = 'true', 'data-evolution.enabled' = 'true')
            |""".stripMargin)
      sql("INSERT INTO target VALUES (1, 10, 1), (2, 20, 2)")
      sql("CREATE TABLE runtime_source (id INT, v INT, p INT, raw STRING)")
      sql("INSERT INTO runtime_source VALUES (1, 100, 1, 'not-an-integer')")

      for (filePruning <- Seq(false, true)) {
        withSparkSQLConf(
          "spark.sql.ansi.enabled" -> "true",
          "spark.paimon.data-evolution.merge-into.file-pruning" -> filePruning.toString,
          "spark.paimon.data-evolution.merge-into.dynamic-partition-pruning.enabled" -> "true"
        ) {
          sql("""
                |MERGE INTO target t USING (
                |  SELECT id, v, p, CAST(raw AS INT) AS unused FROM runtime_source
                |) s ON t.id = s.id AND t.p = s.p
                |WHEN MATCHED THEN UPDATE SET v = s.v
                |""".stripMargin).collect()
          checkAnswer(sql("SELECT * FROM target"), Seq(Row(1, 100, 1), Row(2, 20, 2)))
        }
      }
    }
  }

  test("Data Evolution: MERGE prunes target by complete runtime partition keys") {
    Seq((false, false, 4), (true, false, 2), (true, true, 2)).foreach {
      case (runtimePruning, filePruning, expectedFiles) =>
        withTable("target", "runtime_source") {
          sql("""
                |CREATE TABLE target (id INT, value INT, dt INT, region STRING)
                |PARTITIONED BY (dt, region)
                |TBLPROPERTIES ('row-tracking.enabled' = 'true', 'data-evolution.enabled' = 'true')
                |""".stripMargin)
          sql("""
                |INSERT INTO target VALUES
                |  (1, 10, 1, 'x'), (2, 20, 2, 'y'), (3, 30, 1, 'y'), (4, 40, 2, 'x')
                |""".stripMargin)
          sql("CREATE TABLE runtime_source (id INT, value INT, dt INT, region STRING)")
          sql(
            "INSERT INTO runtime_source VALUES (1, 100, 1, 'x'), (2, 200, 2, 'y'), (5, 500, 1, 'x')")

          withSparkSQLConf(
            "spark.paimon.data-evolution.merge-into.file-pruning" -> filePruning.toString,
            "spark.paimon.data-evolution.merge-into.dynamic-partition-pruning.enabled" -> runtimePruning.toString
          ) {
            val (_, targetFiles) = executeMergeIntoAndCollectPlans(
              """
                |MERGE INTO target t USING runtime_source s
                |ON t.id = s.id AND t.dt = s.dt AND t.region = s.region
                |WHEN MATCHED THEN UPDATE SET value = s.value
                |WHEN NOT MATCHED THEN INSERT *
                |""".stripMargin)
            assert(
              targetFiles.nonEmpty && targetFiles.forall(_ == expectedFiles),
              targetFiles.mkString(", "))
            if (filePruning) {
              assert(
                targetFiles.size >= 3,
                "Expected the file-pruning probe to use the restricted splits.")
            }
          }

          checkAnswer(
            sql("SELECT * FROM target"),
            Seq(
              Row(1, 100, 1, "x"),
              Row(2, 200, 2, "y"),
              Row(3, 30, 1, "y"),
              Row(4, 40, 2, "x"),
              Row(5, 500, 1, "x")))
        }
    }
  }

  test("Data Evolution: MERGE runtime partition pruning preserves NULL and empty source behavior") {
    withTable("target", "runtime_source") {
      sql("""
            |CREATE TABLE target (id INT, value INT, dt INT) PARTITIONED BY (dt)
            |TBLPROPERTIES ('row-tracking.enabled' = 'true', 'data-evolution.enabled' = 'true')
            |""".stripMargin)
      sql("INSERT INTO target VALUES (1, 10, NULL), (2, 20, 2)")
      sql("CREATE TABLE runtime_source (id INT, value INT, dt INT)")
      sql("INSERT INTO runtime_source VALUES (1, 100, NULL)")

      withSparkSQLConf(
        "spark.paimon.data-evolution.merge-into.file-pruning" -> "false",
        "spark.paimon.data-evolution.merge-into.dynamic-partition-pruning.enabled" -> "true") {
        val (_, nullSafeFiles) =
          executeMergeIntoAndCollectPlans("""
                                            |MERGE INTO target t USING runtime_source s
                                            |ON t.id = s.id AND t.dt <=> s.dt
                                            |WHEN MATCHED THEN UPDATE SET value = s.value
                                            |WHEN NOT MATCHED THEN INSERT *
                                            |""".stripMargin)
        assert(nullSafeFiles.nonEmpty && nullSafeFiles.forall(_ == 1), nullSafeFiles.mkString(", "))

        val (_, emptyFiles) = executeMergeIntoAndCollectPlans(
          """
            |MERGE INTO target t USING (SELECT * FROM runtime_source WHERE value < 0) s
            |ON t.id = s.id AND t.dt <=> s.dt
            |WHEN MATCHED THEN UPDATE SET value = s.value
            |WHEN NOT MATCHED THEN INSERT *
            |""".stripMargin)
        assert(emptyFiles.forall(_ == 0), emptyFiles.mkString(", "))

        val (_, ordinaryFiles) = executeMergeIntoAndCollectPlans(
          """
            |MERGE INTO target t USING runtime_source s
            |ON t.id = s.id AND t.dt = s.dt
            |WHEN MATCHED THEN UPDATE SET value = s.value
            |WHEN NOT MATCHED THEN INSERT (id, value, dt) VALUES (s.id, s.value + 1, s.dt)
            |""".stripMargin)
        assert(ordinaryFiles.forall(_ == 0), ordinaryFiles.mkString(", "))
      }

      checkAnswer(
        sql("SELECT * FROM target"),
        Seq(Row(1, 100, null), Row(1, 101, null), Row(2, 20, 2)))
    }
  }

  test(
    "Data Evolution: MERGE runtime partition pruning falls back for large or unsupported domains") {
    withTable("target", "runtime_source") {
      sql("""
            |CREATE TABLE target (id INT, value INT, pt STRING) PARTITIONED BY (pt)
            |TBLPROPERTIES ('row-tracking.enabled' = 'true', 'data-evolution.enabled' = 'true')
            |""".stripMargin)
      sql("INSERT INTO target VALUES (1, 10, 'x'), (2, 20, 'y')")
      sql("CREATE TABLE runtime_source (id INT, value INT, pt STRING, kind INT)")
      sql("""
            |INSERT INTO runtime_source
            |SELECT 1, 100, 'x', 0
            |UNION ALL SELECT 1, 100, repeat('z', 513), 1
            |UNION ALL SELECT 1, 100, CAST(id AS STRING), 2 FROM range(1025)
            |""".stripMargin)

      withSparkSQLConf(
        "spark.paimon.data-evolution.merge-into.file-pruning" -> "false",
        "spark.paimon.data-evolution.merge-into.dynamic-partition-pruning.enabled" -> "true") {
        val stagedBefore = spark.sparkContext.getPersistentRDDs.keySet
        val sources = Seq(
          "SELECT id, value, pt FROM runtime_source WHERE kind < 2",
          "SELECT id, value, pt FROM runtime_source WHERE kind != 1",
          "SELECT id, value, pt FROM runtime_source WHERE kind = 0 UNION ALL " +
            "SELECT id, value, pt FROM runtime_source WHERE kind = 1"
        )
        sources.zipWithIndex.foreach {
          case (source, index) =>
            val (_, files) = executeMergeIntoAndCollectPlans(
              s"""
                 |MERGE INTO target t USING ($source) s
                 |ON t.id = s.id AND t.pt = s.pt
                 |WHEN MATCHED THEN UPDATE SET value = s.value + $index
                 |""".stripMargin)
            assert(files.nonEmpty && files.forall(_ >= 2), files.mkString(", "))
            assert(spark.sparkContext.getPersistentRDDs.keySet == stagedBefore)
        }
      }

      checkAnswer(sql("SELECT * FROM target"), Seq(Row(1, 102, "x"), Row(2, 20, "y")))
    }
  }

  test("Data Evolution: MERGE runtime partition pruning keeps target-only actions unrestricted") {
    if (gteqSpark3_4) {
      withTable("target", "runtime_source") {
        sql("""
              |CREATE TABLE target (id INT, value INT, dt INT) PARTITIONED BY (dt)
              |TBLPROPERTIES ('row-tracking.enabled' = 'true', 'data-evolution.enabled' = 'true',
              |'deletion-vectors.enabled' = 'true')
              |""".stripMargin)
        sql("INSERT INTO target VALUES (1, 10, 1), (2, 20, 2)")
        sql("CREATE TABLE runtime_source (id INT, value INT, dt INT)")
        sql("INSERT INTO runtime_source VALUES (1, 100, 1)")

        withSparkSQLConf(
          "spark.paimon.data-evolution.merge-into.file-pruning" -> "false",
          "spark.paimon.data-evolution.merge-into.dynamic-partition-pruning.enabled" -> "true") {
          val (_, files) =
            executeMergeIntoAndCollectPlans("""
                                              |MERGE INTO target t USING runtime_source s
                                              |ON t.id = s.id AND t.dt = s.dt
                                              |WHEN MATCHED THEN UPDATE SET value = s.value
                                              |WHEN NOT MATCHED BY SOURCE THEN DELETE
                                              |""".stripMargin)
          assert(files.nonEmpty && files.forall(_ == 2), files.mkString(", "))
        }

        checkAnswer(sql("SELECT * FROM target"), Seq(Row(1, 100, 1)))
      }
    }
  }

  test("Data Evolution: NOT MATCHED BY SOURCE deletes respect partition predicates") {
    if (gteqSpark3_4) {
      withTable("target", "source") {
        sql("""
              |CREATE TABLE target (id INT, v INT, p INT, q STRING) PARTITIONED BY (p, q)
              |TBLPROPERTIES ('row-tracking.enabled' = 'true', 'data-evolution.enabled' = 'true',
              |'deletion-vectors.enabled' = 'true')
              |""".stripMargin)
        sql("""
              |INSERT INTO target VALUES
              |  (1, 10, 1, 'a'), (2, 20, 1, 'a'), (3, 30, 2, 'a'), (4, 40, 2, NULL)
              |""".stripMargin)
        sql("CREATE TABLE source (id INT, v INT, p INT)")
        sql("INSERT INTO source VALUES (1, 100, 1)")

        def merge(condition: String): Unit = {
          sql(s"""
                 |MERGE INTO target t USING source s
                 |ON t.id = s.id AND t.p = s.p
                 |WHEN MATCHED THEN UPDATE SET v = s.v
                 |WHEN NOT MATCHED BY SOURCE AND $condition THEN DELETE
                 |""".stripMargin)
        }

        val retained = Seq(Row(1, 100, 1, "a"), Row(2, 20, 1, "a"), Row(3, 30, 2, "a"))
        merge("t.p = 9")
        checkAnswer(sql("SELECT * FROM target"), retained :+ Row(4, 40, 2, null))

        merge("t.p = 2 AND t.q IS NULL")
        checkAnswer(sql("SELECT * FROM target"), retained)
      }
    }
  }

  test("Data Evolution: MERGE runtime partition pruning cleans up a failed write") {
    withTable("target", "runtime_source") {
      sql("""
            |CREATE TABLE target (id INT, value INT, dt INT) PARTITIONED BY (dt)
            |TBLPROPERTIES ('row-tracking.enabled' = 'true', 'data-evolution.enabled' = 'true')
            |""".stripMargin)
      sql("INSERT INTO target VALUES (1, 10, 1), (2, 20, 2)")
      sql("CREATE TABLE runtime_source (id INT, value INT, dt INT)")
      sql("INSERT INTO runtime_source VALUES (1, 100, 1)")

      val before = spark.sparkContext.getPersistentRDDs.keySet
      withSparkSQLConf(
        "spark.paimon.data-evolution.merge-into.dynamic-partition-pruning.enabled" ->
          "true") {
        val failure = intercept[Exception] {
          sql(
            """
              |MERGE INTO target t USING runtime_source s
              |ON t.id = s.id AND t.dt = s.dt
              |WHEN MATCHED THEN UPDATE SET value = CAST(raise_error('runtime pruning test') AS INT)
              |""".stripMargin).collect()
        }
        assert(failure.toString.contains("runtime pruning test"))
      }
      assert(spark.sparkContext.getPersistentRDDs.keySet == before)
      checkAnswer(sql("SELECT snapshot_id FROM `target$snapshots`"), Seq(Row(1L)))
      checkAnswer(sql("SELECT * FROM target"), Seq(Row(1, 10, 1), Row(2, 20, 2)))
    }
  }

  private def executeMergeIntoAndAssertPartitionPruned(mergeSql: String): Unit = {
    val (_, resultedTableFiles) = executeMergeIntoAndCollectPlans(mergeSql)
    assert(
      resultedTableFiles.nonEmpty,
      "Expected target PaimonSplitScan in merge into executed plans.")
    assert(
      resultedTableFiles.contains(1),
      s"Expected target scan to read only one partition file, but got resulted table files: " +
        resultedTableFiles.mkString(", ")
    )
  }

  private def executeMergeIntoAndCollectPlans(
      mergeSql: String,
      onAnalyzedPlan: LogicalPlan => Unit = _ => ()): (Seq[LogicalPlan], Seq[Long]) = {
    val mergeRowsPlans = new java.util.concurrent.CopyOnWriteArrayList[LogicalPlan]()
    val resultedTableFiles = new java.util.concurrent.CopyOnWriteArrayList[Long]()

    val listener = new QueryExecutionListener {
      override def onSuccess(funcName: String, qe: QueryExecution, durationNs: Long): Unit = {
        collectPlans(qe)
      }

      override def onFailure(funcName: String, qe: QueryExecution, exception: Exception): Unit = {
        collectPlans(qe)
      }

      private def collectPlans(qe: QueryExecution): Unit = {
        onAnalyzedPlan(qe.analyzed)
        if (qe.analyzed.collectFirst { case _: MergeRows => true }.nonEmpty) {
          mergeRowsPlans.add(qe.analyzed)
        }
        collect(qe.executedPlan) {
          case scanExec: BatchScanExec
              if scanExec.scan.isInstanceOf[PaimonSplitScan] &&
                scanExec.scan.description().startsWith("PaimonSplitScan: [target]") =>
            metric(
              scanExec.scan.asInstanceOf[PaimonSplitScan].reportDriverMetrics(),
              RESULTED_TABLE_FILES)
        }.foreach(resultedTableFiles.add)
      }
    }

    spark.listenerManager.register(listener)
    try {
      sql(mergeSql).collect()
      Utils.waitUntilEventEmpty(spark)
    } finally {
      spark.listenerManager.unregister(listener)
    }

    (mergeRowsPlans.asScala.toSeq, resultedTableFiles.asScala.map(_.toLong).toSeq)
  }

  private def metric(metrics: Array[CustomTaskMetric], name: String): Long = {
    metrics.find(_.name() == name).get.value()
  }

  test("Data Evolution: merge into table with data-evolution on _ROW_ID") {
    withTable("source", "target") {
      sql(
        "CREATE TABLE source (a INT, b INT, c STRING) TBLPROPERTIES ('row-tracking.enabled' = 'true', 'data-evolution.enabled' = 'true')")
      sql(
        "INSERT INTO source VALUES (1, 100, 'c11'), (3, 300, 'c33'), (5, 500, 'c55'), (7, 700, 'c77'), (9, 900, 'c99')")

      sql(
        "CREATE TABLE target (a INT, b INT, c STRING) TBLPROPERTIES ('row-tracking.enabled' = 'true', 'data-evolution.enabled' = 'true')")
      sql("INSERT INTO target values (1, 10, 'c1'), (2, 20, 'c2'), (3, 30, 'c3')")

      sql(s"""
             |MERGE INTO target
             |USING source
             |ON target._ROW_ID = source._ROW_ID
             |WHEN MATCHED AND target.a = 2 THEN UPDATE SET b = source.b + target.b
             |WHEN MATCHED AND source.c > 'c2' THEN UPDATE SET b = source.b, c = source.c
             |WHEN NOT MATCHED AND c > 'c9' THEN INSERT (a, b, c) VALUES (a, b * 1.1, c)
             |WHEN NOT MATCHED THEN INSERT (a, b, c) VALUES (a, b, c)
             |""".stripMargin)

      checkAnswer(
        sql("SELECT *, _ROW_ID, _SEQUENCE_NUMBER FROM target ORDER BY a"),
        Seq(
          Row(1, 10, "c1", 0, 2),
          Row(2, 320, "c2", 1, 2),
          Row(3, 500, "c55", 2, 2),
          Row(7, 700, "c77", 3, 2),
          Row(9, 990, "c99", 4, 2))
      )
    }
  }

  test("Data Evolution: merge into table with data-evolution with _ROW_ID shortcut") {
    withTable("source", "target") {
      sql("CREATE TABLE source (target_ROW_ID BIGINT, b INT, c STRING)")
      sql(
        "INSERT INTO source VALUES (0, 100, 'c11'), (2, 300, 'c33'), (4, 500, 'c55'), (6, 700, 'c77'), (8, 900, 'c99')")

      sql(
        "CREATE TABLE target (a INT, b INT, c STRING) TBLPROPERTIES ('row-tracking.enabled' = 'true', 'data-evolution.enabled' = 'true')")
      sql(
        "INSERT INTO target values (1, 10, 'c1'), (2, 20, 'c2'), (3, 30, 'c3'), (4, 40, 'c4'), (5, 50, 'c5')")

      var findSplitsPlan: LogicalPlan = null
      val latch = new CountDownLatch(1)
      val listener = new QueryExecutionListener {
        override def onSuccess(funcName: String, qe: QueryExecution, durationNs: Long): Unit = {
          if (qe.analyzed.collectFirst { case _: Deduplicate => true }.nonEmpty) {
            latch.countDown()
            findSplitsPlan = qe.analyzed
          }
        }
        override def onFailure(funcName: String, qe: QueryExecution, exception: Exception): Unit = {
          if (qe.analyzed.collectFirst { case _: Deduplicate => true }.nonEmpty) {
            latch.countDown()
            findSplitsPlan = qe.analyzed
          }
        }
      }
      spark.listenerManager.register(listener)
      sql(s"""
             |MERGE INTO target
             |USING source
             |ON target._ROW_ID = source.target_ROW_ID
             |WHEN MATCHED AND target.a = 5 THEN UPDATE SET b = source.b + target.b
             |WHEN MATCHED AND source.c > 'c2' THEN UPDATE SET b = source.b, c = source.c
             |WHEN NOT MATCHED AND c > 'c9' THEN INSERT (a, b, c) VALUES (target_ROW_ID, b * 1.1, c)
             |WHEN NOT MATCHED THEN INSERT (a, b, c) VALUES (target_ROW_ID, b, c)
             |""".stripMargin)
      assert(latch.await(10, TimeUnit.SECONDS), "await timeout")
      // Assert that no Join operator was used during
      // `org.apache.paimon.spark.commands.MergeIntoPaimonDataEvolutionTable.targetRelatedSplits`
      assert(findSplitsPlan != null && findSplitsPlan.collect { case plan: Join => plan }.isEmpty)
      spark.listenerManager.unregister(listener)

      checkAnswer(
        sql("SELECT *, _ROW_ID, _SEQUENCE_NUMBER FROM target ORDER BY a"),
        Seq(
          Row(1, 10, "c1", 0, 2),
          Row(2, 20, "c2", 1, 2),
          Row(3, 300, "c33", 2, 2),
          Row(4, 40, "c4", 3, 2),
          Row(5, 550, "c5", 4, 2),
          Row(6, 700, "c77", 5, 2),
          Row(8, 990, "c99", 6, 2))
      )
    }
  }

  Seq(
    ("target partition condition", "", true),
    ("source-dependent condition", " AND source.b > 0", true),
    ("cross-table condition", " AND target.b < source.b", false)
  ).foreach {
    case (conditionName, residualCondition, useShortcut) =>
      test(s"Data Evolution: row-id file pruning with $conditionName") {
        withTable("source", "target") {
          sql("CREATE TABLE source (rid BIGINT, b INT)")
          sql("INSERT INTO source VALUES (0L, 100), (4L, 500)")
          sql("""
                |CREATE TABLE target (id INT, b INT, dt STRING) TBLPROPERTIES (
                |  'row-tracking.enabled' = 'true',
                |  'data-evolution.enabled' = 'true')
                |PARTITIONED BY (dt)
                |""".stripMargin)
          sql("INSERT INTO target VALUES (1, 10, 'p1'), (2, 20, 'p1')")
          sql("INSERT INTO target VALUES (3, 30, 'p1'), (4, 40, 'p1')")
          sql("INSERT INTO target VALUES (5, 50, 'p2'), (6, 60, 'p2')")

          val filePruningJoinSeen = new java.util.concurrent.atomic.AtomicBoolean(false)
          val (_, targetFileCounts) = executeMergeIntoAndCollectPlans(
            s"""
               |MERGE INTO target
               |USING source
               |ON target._ROW_ID = source.rid
               |   AND target.dt = 'p1'$residualCondition
               |WHEN MATCHED THEN UPDATE SET b = source.b
               |""".stripMargin,
            plan => {
              if (isTargetFilePruningJoinPlan(plan)) {
                filePruningJoinSeen.set(true)
              }
            }
          )

          assert(filePruningJoinSeen.get() == !useShortcut)
          if (useShortcut) {
            assert(targetFileCounts.nonEmpty && targetFileCounts.forall(_ == 1L))
          }
          checkAnswer(
            sql("SELECT id, b, dt FROM target ORDER BY id"),
            Seq(
              Row(1, 100, "p1"),
              Row(2, 20, "p1"),
              Row(3, 30, "p1"),
              Row(4, 40, "p1"),
              Row(5, 50, "p2"),
              Row(6, 60, "p2")))
        }
      }
  }

  Seq(false, true).foreach {
    withNestedField =>
      test(
        s"Data Evolution: row-id file pruning with dotted source column (nested field: $withNestedField)") {
        withTempView("source") {
          withTable("target") {
            val source = Seq((0L, 100)).toDF("rid.value", "b")
            val sourceWithNestedField = if (withNestedField) {
              // The nested value points to a different file from the quoted top-level column.
              source.withColumn("rid", struct(lit(2L).as("value")))
            } else {
              source
            }
            sourceWithNestedField.createOrReplaceTempView("source")
            sql("""
                  |CREATE TABLE target (id INT, b INT, dt STRING) TBLPROPERTIES (
                  |  'row-tracking.enabled' = 'true',
                  |  'data-evolution.enabled' = 'true')
                  |PARTITIONED BY (dt)
                  |""".stripMargin)
            sql("INSERT INTO target VALUES (1, 10, 'p1'), (2, 20, 'p1')")
            sql("INSERT INTO target VALUES (3, 30, 'p1'), (4, 40, 'p1')")

            val filePruningJoinSeen = new java.util.concurrent.atomic.AtomicBoolean(false)
            val (_, targetFileCounts) = executeMergeIntoAndCollectPlans(
              """
                |MERGE INTO target
                |USING source
                |ON target._ROW_ID = source.`rid.value`
                |   AND target.dt = 'p1'
                |WHEN MATCHED THEN UPDATE SET b = source.b
                |""".stripMargin,
              plan => {
                if (isTargetFilePruningJoinPlan(plan)) {
                  filePruningJoinSeen.set(true)
                }
              }
            )
            assert(!filePruningJoinSeen.get())
            assert(targetFileCounts.nonEmpty && targetFileCounts.forall(_ == 1L))
            checkAnswer(
              sql("SELECT id, b FROM target ORDER BY id"),
              Seq(Row(1, 100), Row(2, 20), Row(3, 30), Row(4, 40)))
          }
        }
      }
  }

  test("Data Evolution: merge into with _ROW_ID shortcut ignores source row ids outside the table") {
    withTable("source", "target") {
      sql("""
            |CREATE TABLE target (id INT, b INT, dt STRING) TBLPROPERTIES (
            |  'row-tracking.enabled' = 'true',
            |  'data-evolution.enabled' = 'true')
            |PARTITIONED BY (dt)
            |""".stripMargin)
      sql("INSERT INTO target VALUES (1, 10, 'p1'), (2, 20, 'p1')")
      sql("INSERT INTO target VALUES (3, 30, 'p2'), (4, 40, 'p2')")

      // The source is built from this snapshot and keeps the row ids 0..3, then partition p1 is
      // overwritten: its rows get fresh row ids and 0 and 1 no longer exist anywhere. Add a value
      // below and above every live range as well.
      sql("CREATE TABLE source (rid BIGINT, b INT)")
      sql("INSERT INTO source SELECT _ROW_ID, b + 100 FROM target")
      sql("INSERT INTO source VALUES (-1L, 999), (1000L, 999)")
      sql("INSERT OVERWRITE target PARTITION (dt = 'p1') VALUES (5, 50), (6, 60)")
      checkAnswer(
        sql("SELECT id, _ROW_ID FROM target ORDER BY id"),
        Seq(Row(3, 2), Row(4, 3), Row(5, 4), Row(6, 5)))

      var findSplitsPlan: LogicalPlan = null
      val listener = new QueryExecutionListener {
        override def onSuccess(funcName: String, qe: QueryExecution, durationNs: Long): Unit = {
          if (qe.analyzed.collectFirst { case _: Deduplicate => true }.nonEmpty) {
            findSplitsPlan = qe.analyzed
          }
        }
        override def onFailure(funcName: String, qe: QueryExecution, exception: Exception): Unit =
          onSuccess(funcName, qe, 0L)
      }
      spark.listenerManager.register(listener)
      try {
        sql("""
              |MERGE INTO target
              |USING source
              |ON target._ROW_ID = source.rid
              |WHEN MATCHED THEN UPDATE SET b = source.b
              |WHEN NOT MATCHED THEN INSERT (id, b, dt) VALUES (CAST(source.rid AS INT), source.b, 'p3')
              |""".stripMargin)
        Utils.waitUntilEventEmpty(spark)
      } finally {
        spark.listenerManager.unregister(listener)
      }
      // The row-id shortcut was taken: touched files were found without a join.
      assert(findSplitsPlan != null && findSplitsPlan.collect { case plan: Join => plan }.isEmpty)

      checkAnswer(
        sql("SELECT id, b, dt FROM target ORDER BY dt, id"),
        Seq(
          Row(5, 50, "p1"),
          Row(6, 60, "p1"),
          Row(3, 130, "p2"),
          Row(4, 140, "p2"),
          Row(-1, 999, "p3"),
          Row(0, 110, "p3"),
          Row(1, 120, "p3"),
          Row(1000, 999, "p3"))
      )
    }
  }

  test("Data Evolution: merge into table with data-evolution for Self-Merge with _ROW_ID shortcut") {
    withTable("target") {
      sql(
        "CREATE TABLE target (a INT, b INT, c STRING) TBLPROPERTIES ('row-tracking.enabled' = 'true', 'data-evolution.enabled' = 'true', 'compaction.min.file-num' = '100')")
      sql(
        "INSERT INTO target SELECT /*+ REPARTITION(1) */ * FROM VALUES (1, 10, 'c1'), (2, 20, 'c2')")
      sql(
        "INSERT INTO target SELECT /*+ REPARTITION(1) */ * FROM VALUES (3, 30, 'c3'), (4, 40, 'c4'), (5, 50, 'c5')")

      var updatePlan: LogicalPlan = null
      val latch = new CountDownLatch(1)
      val listener = new QueryExecutionListener {
        override def onSuccess(funcName: String, qe: QueryExecution, durationNs: Long): Unit = {
          if (qe.analyzed.collectFirst { case _: MergeRows => true }.nonEmpty) {
            latch.countDown()
            updatePlan = qe.analyzed
          }
        }
        override def onFailure(funcName: String, qe: QueryExecution, exception: Exception): Unit = {
          if (qe.analyzed.collectFirst { case _: MergeRows => true }.nonEmpty) {
            latch.countDown()
            updatePlan = qe.analyzed
          }
        }
      }
      spark.listenerManager.register(listener)
      sql(s"""
             |MERGE INTO target
             |USING target AS source
             |ON target._ROW_ID = source._ROW_ID
             |WHEN MATCHED AND target.a = 5 THEN UPDATE SET b = source.b + target.b
             |WHEN MATCHED AND source.c > 'c2' THEN UPDATE SET b = source.b * 3,
             |c = concat(target.c, source.c)
             |""".stripMargin).collect()
      assert(latch.await(10, TimeUnit.SECONDS), "await timeout")
      // Assert no shuffle/join/sort was used in
      // 'org.apache.paimon.spark.commands.MergeIntoPaimonDataEvolutionTable.updateActionInvoke'
      assert(
        updatePlan != null &&
          updatePlan.collectFirst {
            case p: Join => p
            case p: Sort => p
            case p: RepartitionByExpression => p
          }.isEmpty,
        s"Found unexpected Join/Sort/Exchange in plan: $updatePlan"
      )
      spark.listenerManager.unregister(listener)

      checkAnswer(
        sql("SELECT *, _ROW_ID, _SEQUENCE_NUMBER FROM target ORDER BY a"),
        Seq(
          Row(1, 10, "c1", 0, 1),
          Row(2, 20, "c2", 1, 1),
          Row(3, 90, "c3c3", 2, 3),
          Row(4, 120, "c4c4", 3, 3),
          Row(5, 100, "c5", 4, 3))
      )
    }
  }

  test("Data Evolution: self-merge on _ROW_ID with partition pruning") {
    withSparkSQLConf("spark.paimon.data-evolution.merge-into.file-pruning" -> "false") {
      withTable("target") {
        sql("""
              |CREATE TABLE target (id INT, b INT, dt STRING)
              |TBLPROPERTIES (
              |  'row-tracking.enabled' = 'true',
              |  'data-evolution.enabled' = 'true')
              |PARTITIONED BY (dt)
              |""".stripMargin)
        sql("""
              |INSERT INTO target VALUES
              |  (1, 10, '2026-08-30'),
              |  (2, 20, '2026-08-30'),
              |  (3, 30, '2026-08-31'),
              |  (4, 40, '2026-09-01')
              |""".stripMargin)

        val (mergeRowsPlans, resultedTableFiles) = executeMergeIntoAndCollectPlans(
          """
            |MERGE INTO target
            |USING target AS source
            |ON source._ROW_ID = target._ROW_ID AND target.dt = '2026-08-30'
            |WHEN MATCHED AND target.id = 1 THEN UPDATE SET target.b = source.b + 100
            |""".stripMargin)

        assert(mergeRowsPlans.nonEmpty, "Expected a MergeRows plan for self-merge.")
        assert(
          mergeRowsPlans.forall(_.collectFirst {
            case p: Join => p
            case p: Sort => p
            case p: RepartitionByExpression => p
          }.isEmpty),
          s"Found unexpected Join/Sort/Exchange in plans: ${mergeRowsPlans.mkString("\n")}"
        )
        assert(
          resultedTableFiles.contains(1L),
          s"Expected target scan to read one partition file, but got: " +
            resultedTableFiles.mkString(", "))

        checkAnswer(
          sql("SELECT id, b, dt FROM target ORDER BY id"),
          Seq(
            Row(1, 110, "2026-08-30"),
            Row(2, 20, "2026-08-30"),
            Row(3, 30, "2026-08-31"),
            Row(4, 40, "2026-09-01")))
      }
    }
  }

  Seq(false, true).foreach {
    filePruning =>
      test(s"Data Evolution: self-merge action predicate file pruning: $filePruning") {
        withSparkSQLConf(
          "spark.paimon.data-evolution.merge-into.file-pruning" -> filePruning.toString) {
          withTable("target") {
            sql("""
                  |CREATE TABLE target (id INT, b INT) TBLPROPERTIES (
                  |  'row-tracking.enabled' = 'true',
                  |  'data-evolution.enabled' = 'true',
                  |  'compaction.min.file-num' = '100')
                  |""".stripMargin)
            sql("INSERT INTO target SELECT /*+ REPARTITION(1) */ id, id * 10 FROM range(1, 3)")
            sql("INSERT INTO target SELECT /*+ REPARTITION(1) */ id, id * 10 FROM range(3, 5)")

            val (_, resultedTableFiles) =
              executeMergeIntoAndCollectPlans("""
                                                |MERGE INTO target
                                                |USING target AS source
                                                |ON target._ROW_ID = source._ROW_ID
                                                |WHEN MATCHED AND source.id = 3
                                                |  THEN UPDATE SET b = source.b + 100
                                                |""".stripMargin)

            val expectedFiles = if (filePruning) Seq(1L) else Seq(2L)
            assert(
              resultedTableFiles == expectedFiles,
              s"Expected target scan metrics $expectedFiles, but got: " +
                resultedTableFiles.mkString(", "))
            checkAnswer(
              sql("SELECT id, b FROM target ORDER BY id"),
              Seq(Row(1, 10), Row(2, 20), Row(3, 130), Row(4, 40)))
          }
        }
      }
  }

  test("Data Evolution: self-merge combines on and action predicates") {
    withSparkSQLConf("spark.paimon.data-evolution.merge-into.file-pruning" -> "true") {
      withTable("target") {
        sql("""
              |CREATE TABLE target (id INT, b INT, dt STRING) TBLPROPERTIES (
              |  'row-tracking.enabled' = 'true',
              |  'data-evolution.enabled' = 'true',
              |  'compaction.min.file-num' = '100')
              |PARTITIONED BY (dt)
              |""".stripMargin)
        sql("INSERT INTO target VALUES (1, 10, 'p1'), (2, 20, 'p1')")
        sql("INSERT INTO target VALUES (1, 30, 'p2'), (4, 40, 'p2')")

        val (_, resultedTableFiles) =
          executeMergeIntoAndCollectPlans("""
                                            |MERGE INTO target
                                            |USING target AS source
                                            |ON target._ROW_ID = source._ROW_ID
                                            |  AND target.dt = 'p1'
                                            |WHEN MATCHED AND source.id = 1
                                            |  THEN UPDATE SET b = source.b + 100
                                            |""".stripMargin)

        assert(
          resultedTableFiles == Seq(1L),
          s"Expected one target scan after combining predicates, but got: " +
            resultedTableFiles.mkString(", "))
        checkAnswer(
          sql("SELECT id, b, dt FROM target ORDER BY dt, id"),
          Seq(Row(1, 110, "p1"), Row(2, 20, "p1"), Row(1, 30, "p2"), Row(4, 40, "p2")))
      }
    }
  }

  test("Data Evolution: self-merge skips action pruning for unconditional matched action") {
    withSparkSQLConf("spark.paimon.data-evolution.merge-into.file-pruning" -> "true") {
      withTable("target") {
        sql("""
              |CREATE TABLE target (id INT, b INT) TBLPROPERTIES (
              |  'row-tracking.enabled' = 'true',
              |  'data-evolution.enabled' = 'true',
              |  'compaction.min.file-num' = '100')
              |""".stripMargin)
        sql("INSERT INTO target SELECT /*+ REPARTITION(1) */ id, id * 10 FROM range(1, 3)")
        sql("INSERT INTO target SELECT /*+ REPARTITION(1) */ id, id * 10 FROM range(3, 5)")

        val (_, resultedTableFiles) =
          executeMergeIntoAndCollectPlans("""
                                            |MERGE INTO target
                                            |USING target AS source
                                            |ON target._ROW_ID = source._ROW_ID
                                            |WHEN MATCHED THEN UPDATE SET b = source.b + 100
                                            |""".stripMargin)

        assert(
          resultedTableFiles == Seq(2L),
          s"Expected one unpruned target scan, but got: ${resultedTableFiles.mkString(", ")}")
        checkAnswer(
          sql("SELECT id, b FROM target ORDER BY id"),
          Seq(Row(1, 110), Row(2, 120), Row(3, 130), Row(4, 140)))
      }
    }
  }

  test("Data Evolution: self-merge action predicate prunes files for delete") {
    withSparkSQLConf("spark.paimon.data-evolution.merge-into.file-pruning" -> "true") {
      withTable("target") {
        sql("""
              |CREATE TABLE target (id INT, b INT) TBLPROPERTIES (
              |  'row-tracking.enabled' = 'true',
              |  'data-evolution.enabled' = 'true',
              |  'deletion-vectors.enabled' = 'true',
              |  'compaction.min.file-num' = '100')
              |""".stripMargin)
        sql("INSERT INTO target SELECT /*+ REPARTITION(1) */ id, id * 10 FROM range(1, 3)")
        sql("INSERT INTO target SELECT /*+ REPARTITION(1) */ id, id * 10 FROM range(3, 5)")

        val (_, resultedTableFiles) =
          executeMergeIntoAndCollectPlans("""
                                            |MERGE INTO target
                                            |USING target AS source
                                            |ON target._ROW_ID = source._ROW_ID
                                            |WHEN MATCHED AND source.id = 3 THEN DELETE
                                            |""".stripMargin)

        assert(
          resultedTableFiles == Seq(1L),
          s"Expected one pruned target scan, but got: ${resultedTableFiles.mkString(", ")}")
        checkAnswer(
          sql("SELECT id, b FROM target ORDER BY id"),
          Seq(Row(1, 10), Row(2, 20), Row(4, 40)))
      }
    }
  }

  test("Data Evolution: self-merge action predicate requires complete conversion") {
    withSparkSQLConf("spark.paimon.data-evolution.merge-into.file-pruning" -> "true") {
      withTable("target") {
        sql("""
              |CREATE TABLE target (id INT, b INT) TBLPROPERTIES (
              |  'row-tracking.enabled' = 'true',
              |  'data-evolution.enabled' = 'true',
              |  'compaction.min.file-num' = '100')
              |""".stripMargin)
        sql("INSERT INTO target SELECT /*+ REPARTITION(1) */ id, id * 10 FROM range(1, 3)")
        sql("INSERT INTO target SELECT /*+ REPARTITION(1) */ id, id * 10 FROM range(3, 5)")

        val (_, resultedTableFiles) =
          executeMergeIntoAndCollectPlans("""
                                            |MERGE INTO target
                                            |USING target AS source
                                            |ON target._ROW_ID = source._ROW_ID
                                            |WHEN MATCHED AND target.id = 1
                                            |  THEN UPDATE SET b = source.b + 100
                                            |WHEN MATCHED AND target.id + 1 = 4
                                            |  THEN UPDATE SET b = source.b + 200
                                            |""".stripMargin)

        assert(
          resultedTableFiles == Seq(2L),
          s"Expected action pruning to fall back completely, but got: " +
            resultedTableFiles.mkString(", "))
        checkAnswer(
          sql("SELECT id, b FROM target ORDER BY id"),
          Seq(Row(1, 110), Row(2, 20), Row(3, 230), Row(4, 40)))
      }
    }
  }

  test("Data Evolution: self-merge falls back for computed source projection") {
    withTable("target") {
      sql("""
            |CREATE TABLE target (id INT, b INT, dt STRING)
            |TBLPROPERTIES (
            |  'row-tracking.enabled' = 'true',
            |  'data-evolution.enabled' = 'true')
            |PARTITIONED BY (dt)
            |""".stripMargin)
      sql("INSERT INTO target VALUES (1, 10, 'p1'), (2, 20, 'p2')")

      val (mergeRowsPlans, _) =
        executeMergeIntoAndCollectPlans("""
                                          |MERGE INTO target
                                          |USING (
                                          |  SELECT _ROW_ID, b + 1 AS b FROM target
                                          |) source
                                          |ON target._ROW_ID = source._ROW_ID
                                          |  AND target.dt = 'p1'
                                          |WHEN MATCHED THEN UPDATE SET target.b = source.b
                                          |""".stripMargin)

      assert(
        mergeRowsPlans.exists(_.collectFirst { case _: Join => true }.nonEmpty),
        s"Expected general MERGE plan with Join, but got: ${mergeRowsPlans.mkString("\n")}"
      )
      checkAnswer(
        sql("SELECT id, b, dt FROM target ORDER BY id"),
        Seq(Row(1, 11, "p1"), Row(2, 20, "p2")))
    }
  }

  test("Data Evolution: self-merge falls back for a same-named table in another catalog") {
    withSecondCatalog("paimon2", Utils.createTempDir.getCanonicalPath) {
      withTable("t") {
        sql("""
              |CREATE TABLE paimon.test.t (id INT, v INT, w INT) TBLPROPERTIES (
              |  'row-tracking.enabled' = 'true',
              |  'data-evolution.enabled' = 'true')
              |""".stripMargin)
        sql("INSERT INTO paimon.test.t VALUES (1, 10, 1), (2, 20, 2), (3, 30, 3)")
        sql("""
              |CREATE TABLE paimon2.test.t (id INT, v INT, w INT) TBLPROPERTIES (
              |  'row-tracking.enabled' = 'true',
              |  'data-evolution.enabled' = 'true')
              |""".stripMargin)
        sql("INSERT INTO paimon2.test.t VALUES (1, 100, 9), (2, 200, 9), (3, 300, 9)")

        // Same `database.table` name, different table: the source must be scanned and joined,
        // its columns must not be rewritten to the target's own.
        val (mergeRowsPlans, _) =
          executeMergeIntoAndCollectPlans("""
                                            |MERGE INTO paimon.test.t AS t
                                            |USING paimon2.test.t AS s
                                            |ON t._ROW_ID = s._ROW_ID
                                            |WHEN MATCHED AND s.v > 100 THEN UPDATE SET v = s.v
                                            |""".stripMargin)
        assert(
          mergeRowsPlans.exists(_.collectFirst { case _: Join => true }.nonEmpty),
          s"Expected general MERGE plan with Join, but got: ${mergeRowsPlans.mkString("\n")}"
        )
        checkAnswer(
          sql("SELECT id, v, w FROM paimon.test.t ORDER BY id"),
          Seq(Row(1, 10, 1), Row(2, 200, 2), Row(3, 300, 3)))
        checkAnswer(
          sql("SELECT id, v, w FROM paimon2.test.t ORDER BY id"),
          Seq(Row(1, 100, 9), Row(2, 200, 9), Row(3, 300, 9)))

        // NOT MATCHED against the other catalog's table inserts, it does not hit the self-merge
        // assertion that rejects NOT MATCHED actions.
        sql("INSERT INTO paimon2.test.t VALUES (4, 400, 9)")
        sql("""
              |MERGE INTO paimon.test.t AS t
              |USING paimon2.test.t AS s
              |ON t._ROW_ID = s._ROW_ID
              |WHEN MATCHED THEN UPDATE SET w = s.w
              |WHEN NOT MATCHED THEN INSERT (id, v, w) VALUES (s.id, s.v, s.w)
              |""".stripMargin)
        checkAnswer(
          sql("SELECT id, v, w FROM paimon.test.t ORDER BY id"),
          Seq(Row(1, 10, 9), Row(2, 200, 9), Row(3, 300, 9), Row(4, 400, 9)))
      }
    }
  }

  test("Data Evolution: self-merge shortcut applies to the same table through another catalog") {
    withSecondCatalog("paimon_alias", tempDBDir.getCanonicalPath) {
      withTable("t") {
        sql("""
              |CREATE TABLE paimon.test.t (id INT, v INT) TBLPROPERTIES (
              |  'row-tracking.enabled' = 'true',
              |  'data-evolution.enabled' = 'true')
              |""".stripMargin)
        sql("INSERT INTO paimon.test.t VALUES (1, 10), (2, 20)")

        // Both names resolve to the same storage location and branch, so this is a self-merge.
        val (mergeRowsPlans, _) =
          executeMergeIntoAndCollectPlans("""
                                            |MERGE INTO paimon.test.t AS t
                                            |USING paimon_alias.test.t AS s
                                            |ON t._ROW_ID = s._ROW_ID
                                            |WHEN MATCHED THEN UPDATE SET v = s.v + 1
                                            |""".stripMargin)
        assertSelfMergeShortcut(mergeRowsPlans)
        checkAnswer(sql("SELECT id, v FROM paimon.test.t ORDER BY id"), Seq(Row(1, 11), Row(2, 21)))
      }
    }
  }

  test("Data Evolution: self-merge falls back for another branch of the same table") {
    withTable("t") {
      sql("""
            |CREATE TABLE t (id INT, v INT) TBLPROPERTIES (
            |  'row-tracking.enabled' = 'true',
            |  'data-evolution.enabled' = 'true')
            |""".stripMargin)
      sql("INSERT INTO t VALUES (1, 10), (2, 20)")
      sql("CALL sys.create_tag(table => 'test.t', tag => 'base')")
      sql("CALL sys.create_branch(table => 'test.t', branch => 'b1', tag => 'base')")
      // The branch shares the row ids of the tag but carries its own values.
      sql("UPDATE `t$branch_b1` SET v = v + 100")
      checkAnswer(sql("SELECT id, v FROM `t$branch_b1` ORDER BY id"), Seq(Row(1, 110), Row(2, 120)))

      val (mergeRowsPlans, _) =
        executeMergeIntoAndCollectPlans("""
                                          |MERGE INTO t
                                          |USING `t$branch_b1` AS s
                                          |ON t._ROW_ID = s._ROW_ID
                                          |WHEN MATCHED THEN UPDATE SET v = s.v
                                          |""".stripMargin)
      assert(
        mergeRowsPlans.exists(_.collectFirst { case _: Join => true }.nonEmpty),
        s"Expected general MERGE plan with Join, but got: ${mergeRowsPlans.mkString("\n")}"
      )
      checkAnswer(sql("SELECT id, v FROM t ORDER BY id"), Seq(Row(1, 110), Row(2, 120)))
    }
  }

  test("Data Evolution: self-merge falls back for a same-named table in another database") {
    withDatabase("test2") {
      sql("CREATE DATABASE test2")
      withTable("t", "test2.t") {
        sql("""
              |CREATE TABLE t (id INT, v INT) TBLPROPERTIES (
              |  'row-tracking.enabled' = 'true',
              |  'data-evolution.enabled' = 'true')
              |""".stripMargin)
        sql("INSERT INTO t VALUES (1, 10), (2, 20)")
        sql("""
              |CREATE TABLE test2.t (id INT, v INT) TBLPROPERTIES (
              |  'row-tracking.enabled' = 'true',
              |  'data-evolution.enabled' = 'true')
              |""".stripMargin)
        sql("INSERT INTO test2.t VALUES (1, 100), (2, 200)")

        val (mergeRowsPlans, _) =
          executeMergeIntoAndCollectPlans("""
                                            |MERGE INTO t
                                            |USING test2.t AS s
                                            |ON t._ROW_ID = s._ROW_ID
                                            |WHEN MATCHED THEN UPDATE SET v = s.v
                                            |""".stripMargin)
        assert(
          mergeRowsPlans.exists(_.collectFirst { case _: Join => true }.nonEmpty),
          s"Expected general MERGE plan with Join, but got: ${mergeRowsPlans.mkString("\n")}"
        )
        checkAnswer(sql("SELECT id, v FROM t ORDER BY id"), Seq(Row(1, 100), Row(2, 200)))
      }
    }
  }

  private def withSecondCatalog(name: String, warehouse: String)(f: => Unit): Unit = {
    spark.conf.set(s"spark.sql.catalog.$name", classOf[SparkCatalog].getName)
    spark.conf.set(s"spark.sql.catalog.$name.warehouse", warehouse)
    sql(s"CREATE DATABASE IF NOT EXISTS $name.test")
    try {
      f
    } finally {
      sql(s"DROP TABLE IF EXISTS $name.test.t")
      if (warehouse != tempDBDir.getCanonicalPath) {
        sql(s"DROP DATABASE IF EXISTS $name.test CASCADE")
      }
      spark.conf.unset(s"spark.sql.catalog.$name.warehouse")
      spark.conf.unset(s"spark.sql.catalog.$name")
    }
  }

  test("Data Evolution: self-merge falls back for time-travel source") {
    assume(gteqSpark3_3)

    withTable("target") {
      sql("""
            |CREATE TABLE target (id INT, b INT, dt STRING)
            |TBLPROPERTIES (
            |  'row-tracking.enabled' = 'true',
            |  'data-evolution.enabled' = 'true')
            |PARTITIONED BY (dt)
            |""".stripMargin)
      sql("INSERT INTO target VALUES (1, 10, 'p1'), (2, 30, 'p2')")
      val oldSnapshotId = loadTable("target").snapshotManager().latestSnapshotId()
      sql("UPDATE target SET b = 20 WHERE id = 1")

      val (mergeRowsPlans, _) =
        executeMergeIntoAndCollectPlans(s"""
                                           |MERGE INTO target
                                           |USING (
                                           |  SELECT _ROW_ID, b
                                           |  FROM target VERSION AS OF $oldSnapshotId
                                           |) source
                                           |ON target._ROW_ID = source._ROW_ID
                                           |  AND target.dt = 'p1'
                                           |WHEN MATCHED THEN UPDATE SET target.b = source.b
                                           |""".stripMargin)

      assert(
        mergeRowsPlans.exists(_.collectFirst { case _: Join => true }.nonEmpty),
        s"Expected general MERGE plan with Join, but got: ${mergeRowsPlans.mkString("\n")}"
      )
      checkAnswer(
        sql("SELECT id, b, dt FROM target ORDER BY id"),
        Seq(Row(1, 10, "p1"), Row(2, 30, "p2")))
    }
  }

  test("Data Evolution: self-merge falls back for non-partition residual condition") {
    withTable("target") {
      sql(
        "CREATE TABLE target (id INT, b INT) TBLPROPERTIES " +
          "('row-tracking.enabled' = 'true', 'data-evolution.enabled' = 'true')")
      sql("INSERT INTO target VALUES (1, 10), (2, 20)")

      val (mergeRowsPlans, _) =
        executeMergeIntoAndCollectPlans("""
                                          |MERGE INTO target
                                          |USING target AS source
                                          |ON target._ROW_ID = source._ROW_ID AND target.id = 1
                                          |WHEN MATCHED THEN UPDATE SET target.b = source.b + 100
                                          |""".stripMargin)

      assert(
        mergeRowsPlans.exists(_.collectFirst { case _: Join => true }.nonEmpty),
        s"Expected general MERGE plan with Join, but got: ${mergeRowsPlans.mkString("\n")}"
      )
      checkAnswer(sql("SELECT id, b FROM target ORDER BY id"), Seq(Row(1, 110), Row(2, 20)))
    }
  }

  test("Data Evolution: self-merge falls back for dynamic partition condition") {
    withTable("target") {
      sql("""
            |CREATE TABLE target (id INT, b INT, dt STRING)
            |TBLPROPERTIES (
            |  'row-tracking.enabled' = 'true',
            |  'data-evolution.enabled' = 'true')
            |PARTITIONED BY (dt)
            |""".stripMargin)
      sql("INSERT INTO target VALUES (1, 10, 'p1'), (2, 20, 'p2')")

      val (mergeRowsPlans, _) =
        executeMergeIntoAndCollectPlans(
          """
            |MERGE INTO target
            |USING target AS source
            |ON target._ROW_ID = source._ROW_ID AND target.dt = source.dt
            |WHEN MATCHED THEN UPDATE SET target.b = source.b + 100
            |""".stripMargin)

      assert(
        mergeRowsPlans.exists(_.collectFirst { case _: Join => true }.nonEmpty),
        s"Expected general MERGE plan with Join, but got: ${mergeRowsPlans.mkString("\n")}"
      )
      checkAnswer(
        sql("SELECT id, b, dt FROM target ORDER BY id"),
        Seq(Row(1, 110, "p1"), Row(2, 120, "p2")))
    }
  }

  test("Data Evolution: self-merge with not matched action uses general MERGE path") {
    withSparkSQLConf("spark.paimon.data-evolution.merge-into.file-pruning" -> "false") {
      withTable("target") {
        sql("""
              |CREATE TABLE target (id INT, b INT, dt STRING)
              |TBLPROPERTIES (
              |  'row-tracking.enabled' = 'true',
              |  'data-evolution.enabled' = 'true')
              |PARTITIONED BY (dt)
              |""".stripMargin)
        sql("INSERT INTO target VALUES (1, 10, 'p1'), (2, 20, 'p2')")

        val (mergeRowsPlans, _) =
          executeMergeIntoAndCollectPlans("""
                                            |MERGE INTO target
                                            |USING target AS source
                                            |ON target._ROW_ID = source._ROW_ID AND target.dt = 'p1'
                                            |WHEN MATCHED THEN UPDATE SET target.b = source.b + 100
                                            |WHEN NOT MATCHED THEN INSERT (id, b, dt)
                                            |  VALUES (source.id + 10, source.b, source.dt)
                                            |""".stripMargin)

        assert(
          mergeRowsPlans.exists(_.collectFirst { case _: Join => true }.nonEmpty),
          s"Expected general MERGE plan with Join, but got: ${mergeRowsPlans.mkString("\n")}"
        )
        checkAnswer(
          sql("SELECT id, b, dt FROM target ORDER BY id"),
          Seq(Row(1, 110, "p1"), Row(2, 20, "p2"), Row(12, 20, "p2")))
      }
    }
  }

  test("Data Evolution: V1 update table with data-evolution") {
    withSparkSQLConf("spark.paimon.write.use-v2-write" -> "false") {
      withTable("t") {
        sql(
          "CREATE TABLE t (id INT, b INT, c INT) TBLPROPERTIES ('row-tracking.enabled' = 'true', 'data-evolution.enabled' = 'true')")
        sql("INSERT INTO t SELECT /*+ REPARTITION(1) */ id, id AS b, id AS c FROM range(2, 4)")

        val (mergeRowsPlans, _) =
          executeMergeIntoAndCollectPlans("UPDATE t SET b = 22 WHERE id = 2")
        assertSelfMergeShortcut(mergeRowsPlans)
        checkAnswer(
          sql("SELECT *, _ROW_ID, _SEQUENCE_NUMBER FROM t ORDER BY id"),
          Seq(Row(2, 22, 2, 0, 2), Row(3, 3, 3, 1, 2))
        )
      }
    }
  }

  test("Data Evolution: V1 update with condition prunes files through the self-merge shortcut") {
    withSparkSQLConf(
      "spark.paimon.write.use-v2-write" -> "false",
      "spark.paimon.data-evolution.merge-into.file-pruning" -> "true") {
      withTable("target") {
        sql("""
              |CREATE TABLE target (id INT, b INT) TBLPROPERTIES (
              |  'row-tracking.enabled' = 'true',
              |  'data-evolution.enabled' = 'true',
              |  'compaction.min.file-num' = '100')
              |""".stripMargin)
        sql("INSERT INTO target SELECT /*+ REPARTITION(1) */ * FROM VALUES (1, 10), (2, 20)")
        sql("INSERT INTO target SELECT /*+ REPARTITION(1) */ * FROM VALUES (3, 30), (4, 40)")

        // The condition reads the column being assigned: it must see the pre-update values.
        val (mergeRowsPlans, resultedTableFiles) =
          executeMergeIntoAndCollectPlans("UPDATE target SET b = b + 1 WHERE b >= 30")
        assertSelfMergeShortcut(mergeRowsPlans)
        assert(
          resultedTableFiles == Seq(1L),
          s"Expected the WHERE condition to prune the target scan to one file, but got: " +
            resultedTableFiles.mkString(", "))
        checkAnswer(
          sql("SELECT id, b, _ROW_ID FROM target ORDER BY id"),
          Seq(Row(1, 10, 0), Row(2, 20, 1), Row(3, 31, 2), Row(4, 41, 3)))

        // A condition that matches nothing in the surviving file copies it through unchanged.
        sql("UPDATE target SET b = 0 WHERE id = 4 AND b > 100")
        checkAnswer(
          sql("SELECT id, b FROM target ORDER BY id"),
          Seq(Row(1, 10), Row(2, 20), Row(3, 31), Row(4, 41)))
      }
    }
  }

  test("Data Evolution: V1 update with partition condition prunes partitions through the shortcut") {
    withSparkSQLConf(
      "spark.paimon.write.use-v2-write" -> "false",
      "spark.paimon.data-evolution.merge-into.file-pruning" -> "true") {
      withTable("target") {
        sql("""
              |CREATE TABLE target (id INT, b INT, dt STRING) TBLPROPERTIES (
              |  'row-tracking.enabled' = 'true',
              |  'data-evolution.enabled' = 'true',
              |  'compaction.min.file-num' = '100')
              |PARTITIONED BY (dt)
              |""".stripMargin)
        sql("INSERT INTO target VALUES (1, 10, 'p1'), (2, 20, 'p1')")
        sql("INSERT INTO target VALUES (3, 30, 'p2'), (4, 40, 'p2')")

        val (mergeRowsPlans, resultedTableFiles) =
          executeMergeIntoAndCollectPlans("UPDATE target SET b = 0 WHERE dt = 'p2' AND id = 4")
        assertSelfMergeShortcut(mergeRowsPlans)
        assert(
          resultedTableFiles == Seq(1L),
          s"Expected the partition condition to prune the target scan to one file, but got: " +
            resultedTableFiles.mkString(", "))
        checkAnswer(
          sql("SELECT id, b, dt FROM target ORDER BY id"),
          Seq(Row(1, 10, "p1"), Row(2, 20, "p1"), Row(3, 30, "p2"), Row(4, 0, "p2")))
      }
    }
  }

  test("Data Evolution: V1 update condition on metadata column and NULL values") {
    withSparkSQLConf("spark.paimon.write.use-v2-write" -> "false") {
      withTable("t") {
        sql(
          "CREATE TABLE t (id INT, b INT) TBLPROPERTIES ('row-tracking.enabled' = 'true', 'data-evolution.enabled' = 'true')")
        sql("INSERT INTO t SELECT /*+ REPARTITION(1) */ * FROM VALUES (1, 10), (2, NULL), (3, 30)")

        // A NULL condition value means "not matched": the row is copied through unchanged.
        val (nullPlans, _) = executeMergeIntoAndCollectPlans("UPDATE t SET b = b + 1 WHERE b > 10")
        assertSelfMergeShortcut(nullPlans)
        checkAnswer(
          sql("SELECT id, b FROM t ORDER BY id"),
          Seq(Row(1, 10), Row(2, null), Row(3, 31)))

        val (rowIdPlans, _) =
          executeMergeIntoAndCollectPlans("UPDATE t SET b = 22 WHERE _ROW_ID = 1")
        assertSelfMergeShortcut(rowIdPlans)
        checkAnswer(
          sql("SELECT id, b, _ROW_ID FROM t ORDER BY id"),
          Seq(Row(1, 10, 0), Row(2, 22, 1), Row(3, 31, 2)))
      }
    }
  }

  test("Data Evolution: V1 update with constant false condition changes nothing") {
    withSparkSQLConf("spark.paimon.write.use-v2-write" -> "false") {
      withTable("t") {
        sql(
          "CREATE TABLE t (id INT, b INT) TBLPROPERTIES ('row-tracking.enabled' = 'true', 'data-evolution.enabled' = 'true')")
        sql("INSERT INTO t VALUES (1, 10), (2, 20)")
        val snapshotId = loadTable("t").snapshotManager().latestSnapshotId()

        sql("UPDATE t SET b = 0 WHERE 1 = 0")

        assert(loadTable("t").snapshotManager().latestSnapshotId() == snapshotId)
        checkAnswer(sql("SELECT id, b FROM t ORDER BY id"), Seq(Row(1, 10), Row(2, 20)))
      }
    }
  }

  test("Data Evolution: V1 conditional update with user-specified snapshot uses the shortcut") {
    withSparkSQLConf("spark.paimon.write.use-v2-write" -> "false") {
      withTable("t") {
        sql(
          "CREATE TABLE t (id INT, b INT) TBLPROPERTIES ('row-tracking.enabled' = 'true', 'data-evolution.enabled' = 'true')")
        sql("INSERT INTO t VALUES (1, 10), (2, 20)")
        val snapshotId = loadTable("t").snapshotManager().latestSnapshotId()
        sql("INSERT INTO t VALUES (3, 30)")

        var mergeRowsPlans = Seq.empty[LogicalPlan]
        withSparkSQLConf("spark.paimon.scan.snapshot-id" -> snapshotId.toString) {
          mergeRowsPlans = executeMergeIntoAndCollectPlans("UPDATE t SET b = 100 WHERE id = 1")._1
        }
        assertSelfMergeShortcut(mergeRowsPlans)

        checkAnswer(
          sql("SELECT id, b FROM t ORDER BY id"),
          Seq(Row(1, 100), Row(2, 20), Row(3, 30)))
      }
    }
  }

  test("Data Evolution: V1 update on a table with a CHAR column") {
    withSparkSQLConf("spark.paimon.write.use-v2-write" -> "false") {
      withTable("t") {
        sql(
          "CREATE TABLE t (id INT, c CHAR(3), b INT) TBLPROPERTIES ('row-tracking.enabled' = 'true', 'data-evolution.enabled' = 'true')")
        sql("INSERT INTO t VALUES (1, 'a', 10), (2, 'b', 20)")

        // The untouched CHAR column must not be treated as an updated column: only `b` is
        // written to the new column-group file.
        sql("UPDATE t SET b = 0 WHERE id = 1")
        checkAnswer(
          sql("SELECT id, c, b FROM t ORDER BY id"),
          Seq(Row(1, "a  ", 0), Row(2, "b  ", 20)))
        checkAnswer(
          sql("SELECT write_cols FROM `t$files` ORDER BY max_sequence_number DESC LIMIT 1"),
          Seq(Row(Seq("b"))))

        // The condition and an assignment value read the CHAR column, padded like a SELECT.
        val (mergeRowsPlans, _) =
          executeMergeIntoAndCollectPlans("UPDATE t SET b = length(c) WHERE c = 'b'")
        assertSelfMergeShortcut(mergeRowsPlans)
        checkAnswer(
          sql("SELECT id, c, b FROM t ORDER BY id"),
          Seq(Row(1, "a  ", 0), Row(2, "b  ", 3)))
      }
    }
  }

  test("Data Evolution: V1 update with subquery condition keeps the source filter") {
    withSparkSQLConf("spark.paimon.write.use-v2-write" -> "false") {
      withTable("t", "s") {
        sql(
          "CREATE TABLE t (id INT, b INT) TBLPROPERTIES ('row-tracking.enabled' = 'true', 'data-evolution.enabled' = 'true')")
        sql("INSERT INTO t VALUES (1, 10), (2, 20), (3, 30)")
        sql("CREATE TABLE s (id INT)")
        sql("INSERT INTO s VALUES (2), (3)")

        val (mergeRowsPlans, _) =
          executeMergeIntoAndCollectPlans("UPDATE t SET b = 0 WHERE id IN (SELECT id FROM s)")
        assert(
          mergeRowsPlans.exists(_.collectFirst { case _: Join => true }.nonEmpty),
          s"Expected an UPDATE with a subquery condition to use the general MERGE plan, but got: " +
            mergeRowsPlans.mkString("\n")
        )
        checkAnswer(sql("SELECT id, b FROM t ORDER BY id"), Seq(Row(1, 10), Row(2, 0), Row(3, 0)))
      }
    }
  }

  test("Data Evolution: V1 update with global index updates unindexed rows") {
    withSparkSQLConf("spark.paimon.write.use-v2-write" -> "false") {
      withTable("t") {
        sql("""
              |CREATE TABLE t (id INT, name STRING, b INT) TBLPROPERTIES (
              |  'row-tracking.enabled' = 'true',
              |  'data-evolution.enabled' = 'true',
              |  'scalar-index.search-mode' = 'fast',
              |  'btree-index.records-per-range' = '1000')
              |""".stripMargin)
        sql("INSERT INTO t VALUES (1, 'old', 10)")
        sql(
          "CALL sys.create_global_index(table => 'test.t', index_column => 'name', " +
            "index_type => 'btree')")
        sql("INSERT INTO t VALUES (2, 'new', 20)")
        checkAnswer(sql("SELECT id FROM t WHERE name >= 'new' AND _ROW_ID >= 0"), Row(1))

        sql("UPDATE t SET b = 21 WHERE name = 'new'")

        checkAnswer(
          sql("SELECT id, name, b FROM t ORDER BY id"),
          Seq(Row(1, "old", 10), Row(2, "new", 21))
        )
      }
    }
  }

  test("Data Evolution: merge with global index updates unindexed rows") {
    withTable("s", "t") {
      sql("CREATE TABLE s (dummy INT, b INT)")
      sql("INSERT INTO s VALUES (1, 21)")

      sql("""
            |CREATE TABLE t (id INT, name STRING, b INT) TBLPROPERTIES (
            |  'row-tracking.enabled' = 'true',
            |  'data-evolution.enabled' = 'true',
            |  'scalar-index.search-mode' = 'fast',
            |  'btree-index.records-per-range' = '1000')
            |""".stripMargin)
      sql("INSERT INTO t VALUES (1, 'old', 10)")
      sql(
        "CALL sys.create_global_index(table => 'test.t', index_column => 'name', " +
          "index_type => 'btree')")
      sql("INSERT INTO t VALUES (2, 'new', 20)")

      sql("""
            |MERGE INTO t
            |USING s
            |ON t.name = 'new' AND s.dummy = 1
            |WHEN MATCHED THEN UPDATE SET t.b = s.b
            |""".stripMargin)

      checkAnswer(
        sql("SELECT id, name, b FROM t ORDER BY id"),
        Seq(Row(1, "old", 10), Row(2, "new", 21))
      )
    }
  }

  test("Data Evolution: BTree global index TopN with Spark SQL") {
    assume(gteqSpark3_3)
    withTable("t") {
      sql("""
            |CREATE TABLE t (id INT, name STRING) TBLPROPERTIES (
            |  'row-tracking.enabled' = 'true',
            |  'data-evolution.enabled' = 'true')
            |""".stripMargin)
      sql("INSERT INTO t VALUES (1, 'a'), (2, 'c'), (3, 'b'), (4, 'e'), (5, 'd')")
      sql(
        "CALL sys.create_global_index(table => 'test.t', index_column => 'name', " +
          "index_type => 'btree', options => 'btree-index.records-per-range=2')")

      val descending = "SELECT id, name FROM t ORDER BY name DESC NULLS LAST LIMIT 2"
      val descendingScan = getPaimonScan(descending)
      assert(descendingScan.pushedTopN.nonEmpty)
      assert(descendingScan.inputSplits.nonEmpty)
      assert(descendingScan.inputSplits.forall(_.isInstanceOf[IndexedSplit]))
      checkAnswer(sql(descending), Seq(Row(4, "e"), Row(5, "d")))

      val ascending = "SELECT id, name FROM t ORDER BY name ASC NULLS LAST LIMIT 2"
      val ascendingScan = getPaimonScan(ascending)
      assert(ascendingScan.pushedTopN.nonEmpty)
      assert(ascendingScan.inputSplits.nonEmpty)
      assert(ascendingScan.inputSplits.forall(_.isInstanceOf[IndexedSplit]))
      checkAnswer(sql(ascending), Seq(Row(1, "a"), Row(3, "b")))
    }
  }

  test("Data Evolution: V1 update table with data-evolution without condition") {
    withSparkSQLConf("spark.paimon.write.use-v2-write" -> "false") {
      withTable("t") {
        sql(
          "CREATE TABLE t (id INT, b INT, c INT) TBLPROPERTIES ('row-tracking.enabled' = 'true', 'data-evolution.enabled' = 'true')")
        sql("INSERT INTO t SELECT /*+ REPARTITION(1) */ id, id AS b, id AS c FROM range(2, 4)")

        val (mergeRowsPlans, _) = executeMergeIntoAndCollectPlans("UPDATE t SET b = 22")
        assertSelfMergeShortcut(mergeRowsPlans)
        checkAnswer(
          sql("SELECT *, _ROW_ID, _SEQUENCE_NUMBER FROM t ORDER BY id"),
          Seq(Row(2, 22, 2, 0, 2), Row(3, 22, 3, 1, 2))
        )
      }
    }
  }

  test("Data Evolution: V1 update with user-specified snapshot uses self-merge shortcut") {
    withSparkSQLConf("spark.paimon.write.use-v2-write" -> "false") {
      withTable("t") {
        sql(
          "CREATE TABLE t (id INT, b INT) TBLPROPERTIES ('row-tracking.enabled' = 'true', 'data-evolution.enabled' = 'true')")
        sql("INSERT INTO t VALUES (1, 10), (2, 20)")
        val snapshotId = loadTable("t").snapshotManager().latestSnapshotId()
        sql("INSERT INTO t VALUES (3, 30)")

        var mergeRowsPlans = Seq.empty[LogicalPlan]
        withSparkSQLConf("spark.paimon.scan.snapshot-id" -> snapshotId.toString) {
          mergeRowsPlans = executeMergeIntoAndCollectPlans("UPDATE t SET b = 100")._1
        }
        assertSelfMergeShortcut(mergeRowsPlans)

        checkAnswer(
          sql("SELECT id, b FROM t ORDER BY id"),
          Seq(Row(1, 100), Row(2, 100), Row(3, 30)))
      }
    }
  }

  private def assertSelfMergeShortcut(mergeRowsPlans: Seq[LogicalPlan]): Unit = {
    assert(mergeRowsPlans.nonEmpty, "Expected a MergeRows plan for V1 UPDATE.")
    assert(
      mergeRowsPlans.forall(_.collectFirst {
        case p: Join => p
        case p: Sort => p
        case p: RepartitionByExpression => p
      }.isEmpty),
      s"Found unexpected Join/Sort/Exchange in plans: ${mergeRowsPlans.mkString("\n")}"
    )
  }

  Seq("off", "lightweight").foreach {
    metadataMemoryMode =>
      test(
        s"Data Evolution: V1 update retries concurrent update conflicts (metadata memory: $metadataMemoryMode)") {
        withSparkSQLConf(
          "spark.paimon.write.use-v2-write" -> "false",
          "spark.paimon.write.data-evolution.update-conflict-retry.max-attempts" -> "50",
          "spark.paimon.write.data-evolution.update-conflict-retry.wait-ms" -> "10"
        ) {
          withTable("t") {
            sql(s"""CREATE TABLE t (id INT, b INT, c INT) TBLPROPERTIES (
                   |  'row-tracking.enabled' = 'true',
                   |  'data-evolution.metadata-memory-optimization.mode' = '$metadataMemoryMode',
                   |  'data-evolution.enabled' = 'true')
                   |""".stripMargin)
            assert(
              loadTable("t").coreOptions().dataEvolutionMetadataMemoryOptimizationEnabled() ==
                (metadataMemoryMode != "off"))
            sql("INSERT INTO t VALUES (1, 0, 0)")

            val ready = new CountDownLatch(4)
            val start = new CountDownLatch(1)
            val updates = (1 to 4).map {
              _ =>
                Future {
                  ready.countDown()
                  assert(start.await(30, TimeUnit.SECONDS))
                  for (_ <- 1 to 5) {
                    sql("UPDATE t SET b = b + 1 WHERE id = 1").collect()
                  }
                }
            }

            assert(ready.await(30, TimeUnit.SECONDS))
            start.countDown()
            updates.foreach(Await.result(_, 120.seconds))

            checkAnswer(sql("SELECT b FROM t"), Seq(Row(20)))
          }
        }
      }
  }

  test("Data Evolution: V1 update partition column throws exception") {
    withSparkSQLConf("spark.paimon.write.use-v2-write" -> "false") {
      withTable("t") {
        sql("""
              |CREATE TABLE t (id INT, b INT, dt STRING)
              |PARTITIONED BY (dt)
              |TBLPROPERTIES ('row-tracking.enabled' = 'true', 'data-evolution.enabled' = 'true')
              |""".stripMargin)
        sql("INSERT INTO t VALUES (1, 1, 'p1'), (2, 2, 'p2')")

        assert(
          intercept[RuntimeException] {
            sql("UPDATE t SET dt = 'p3' WHERE id = 1")
          }.getMessage
            .contains("Update to partition columns is not supported for data evolution tables."))

        sql("UPDATE t SET b = 10 WHERE id = 1")
        checkAnswer(sql("SELECT * FROM t ORDER BY id"), Seq(Row(1, 10, "p1"), Row(2, 2, "p2")))
      }
    }
  }

  test("Data Evolution: delete table throws exception") {
    withTable("t") {
      sql(
        "CREATE TABLE t (id INT, b INT, c INT) TBLPROPERTIES ('row-tracking.enabled' = 'true', 'data-evolution.enabled' = 'true')")
      sql("INSERT INTO t SELECT /*+ REPARTITION(1) */ id, id AS b, id AS c FROM range(2, 4)")
      assert(
        intercept[RuntimeException] {
          sql("DELETE FROM t WHERE id = 2")
        }.getMessage
          .contains(
            "Can only perform deletion operation on data evolution tables with DeletionVector enabled."))
    }
  }

  test("Row Tracking: merge into table not matched by source") {
    if (gteqSpark3_4) {
      withTable("source", "target") {
        sql(
          "CREATE TABLE source (a INT, b INT, c STRING) TBLPROPERTIES ('row-tracking.enabled' = 'true')")
        sql(
          "INSERT INTO source VALUES (1, 100, 'c11'), (3, 300, 'c33'), (5, 500, 'c55'), (7, 700, 'c77'), (9, 900, 'c99')")

        sql(
          "CREATE TABLE target (a INT, b INT, c STRING) TBLPROPERTIES ('row-tracking.enabled' = 'true')")
        sql(
          "INSERT INTO target values (1, 10, 'c1'), (2, 20, 'c2'), (3, 30, 'c3'), (4, 40, 'c4'), (5, 50, 'c5')")

        sql(s"""
               |MERGE INTO target
               |USING source
               |ON target.a = source.a
               |WHEN MATCHED AND target.a = 5 THEN UPDATE SET b = source.b + target.b
               |WHEN MATCHED AND source.c > 'c2' THEN UPDATE SET *
               |WHEN NOT MATCHED AND c > 'c9' THEN INSERT (a, b, c) VALUES (a, b * 1.1, c)
               |WHEN NOT MATCHED THEN INSERT *
               |WHEN NOT MATCHED BY SOURCE AND a = 2 THEN UPDATE SET b = b * 10
               |WHEN NOT MATCHED BY SOURCE THEN DELETE
               |""".stripMargin)
        checkAnswer(
          sql("SELECT *, _ROW_ID, _SEQUENCE_NUMBER FROM target ORDER BY a"),
          Seq(
            Row(1, 10, "c1", 0, 1),
            Row(2, 200, "c2", 1, 2),
            Row(3, 300, "c33", 2, 2),
            Row(5, 550, "c5", 4, 2),
            Row(7, 700, "c77", 5, 2),
            Row(9, 990, "c99", 6, 2))
        )
      }
    }
  }

  test("Row Tracking: query row_tracking system table with filter pushdown") {
    withTable("t") {
      sql("CREATE TABLE t (a INT, b INT) TBLPROPERTIES ('row-tracking.enabled' = 'true')")
      sql("INSERT INTO t VALUES (1, 10), (2, 20), (3, 30)")

      val query = s"SELECT a, b FROM `t$$row_tracking` WHERE a > 1 ORDER BY a"
      checkAnswer(sql(query), Seq(Row(2, 20), Row(3, 30)))

      val scan = getScan(query)
      assert(
        scan.description().contains("DataFilters"),
        s"Expected predicate pushdown (DataFilters) in scan description, but got: ${scan.description()}"
      )
    }
  }

  test("Data Evolution: compact fields action") {
    withTable("s", "t") {
      sql("CREATE TABLE s (id INT, b INT)")
      sql("INSERT INTO s VALUES (1, 11), (2, 22)")

      sql(
        "CREATE TABLE t (id INT, b INT, c INT) TBLPROPERTIES ('row-tracking.enabled' = 'true', 'data-evolution.enabled' = 'true', 'compaction.min.file-num'='2')")
      sql("INSERT INTO t SELECT /*+ REPARTITION(1) */ id, id AS b, id AS c FROM range(2, 4)")

      sql("""
            |MERGE INTO t
            |USING s
            |ON t.id = s.id
            |WHEN MATCHED THEN UPDATE SET t.b = s.b
            |WHEN NOT MATCHED THEN INSERT (id, b, c) VALUES (id, b, 111)
            |""".stripMargin)
      checkAnswer(sql("SELECT count(*) FROM t"), Seq(Row(3)))
      checkAnswer(
        sql("SELECT *, _ROW_ID, _SEQUENCE_NUMBER FROM t ORDER BY id"),
        Seq(Row(1, 11, 111, 2, 2), Row(2, 22, 2, 0, 2), Row(3, 3, 3, 1, 2))
      )
      checkAnswer(
        sql("SELECT count(*) FROM `t$files`"),
        Seq(Row(3))
      )
      sql("CALL paimon.sys.compact(table => 't')")
      checkAnswer(
        sql("SELECT *, _ROW_ID, _SEQUENCE_NUMBER FROM t ORDER BY id"),
        Seq(Row(1, 11, 111, 2, 2), Row(2, 22, 2, 0, 2), Row(3, 3, 3, 1, 2))
      )

      checkAnswer(
        sql("SELECT count(*) FROM `t$files`"),
        Seq(Row(1))
      )
    }
  }

  test("Data Evolution: compact sort throw exception") {
    withTable("s", "t") {
      sql(
        s"CREATE TABLE t (id INT, b INT, c INT) TBLPROPERTIES ('row-tracking.enabled' = 'true', 'data-evolution.enabled' = 'true')")
      sql("INSERT INTO t VALUES (1, 1, 1)")
      assert(
        intercept[Exception](
          sql("CALL sys.compact(table => 't', order_strategy => 'order', order_by => 'id')")
            .collect()).getMessage
          .contains("Data Evolution table cannot be sorted!"))

    }
  }

  test("Data Evolution: test global indexed column update action -- throw error") {
    withTable("T") {
      spark.sql("""
                  |CREATE TABLE T (id INT, name STRING, pt STRING)
                  |TBLPROPERTIES (
                  |  'bucket' = '-1',
                  |  'global-index.row-count-per-shard' = '10000',
                  |  'row-tracking.enabled' = 'true',
                  |  'data-evolution.enabled' = 'true')
                  |  PARTITIONED BY (pt)
                  |""".stripMargin)

      // write two partitions: p0 & p1
      var values =
        (0 until 65000).map(i => s"($i, 'name_$i', 'p0')").mkString(",")
      spark.sql(s"INSERT INTO T VALUES $values")

      values = (0 until 35000).map(i => s"($i, 'name_$i', 'p1')").mkString(",")
      spark.sql(s"INSERT INTO T VALUES $values")

      // create global index for p0
      val output =
        spark
          .sql(
            "CALL sys.create_global_index(table => 'test.T', index_column => 'name', index_type => 'btree'," +
              " partitions => 'pt=\"p0\"', options => 'btree-index.records-per-range=1000')")
          .collect()
          .head

      assert(output.getBoolean(0))

      // call merge into to update global-indexed partition
      assert(intercept[RuntimeException] {
        sql(s"""
               |MERGE INTO T
               |USING T AS source
               |ON T._ROW_ID = source._ROW_ID AND T.pt = 'p0'
               |WHEN MATCHED AND T.id = 500 THEN UPDATE SET name = 'updatedName'
               |""".stripMargin)
      }.getMessage
        .contains("MergeInto: update columns contain globally indexed columns, not supported now."))

      // call merge into to update non-indexed partition
      sql(s"""
             |MERGE INTO T
             |USING T AS source
             |ON T._ROW_ID = source._ROW_ID AND T.pt = 'p1'
             |WHEN MATCHED AND T.id = 500 THEN UPDATE SET name = 'updatedName'
             |""".stripMargin)
    }
  }

  test("Data Evolution: test global indexed column update action -- drop partition index") {
    withTable("T") {
      spark.sql("""
                  |CREATE TABLE T (id INT, name STRING, pt STRING)
                  |TBLPROPERTIES (
                  |  'bucket' = '-1',
                  |  'global-index.row-count-per-shard' = '10000',
                  |  'row-tracking.enabled' = 'true',
                  |  'data-evolution.enabled' = 'true',
                  |  'global-index.column-update-action' = 'DROP_PARTITION_INDEX')
                  |  PARTITIONED BY (pt)
                  |""".stripMargin)

      // write two partitions: p0 & p1
      var values =
        (0 until 65000).map(i => s"($i, 'name_$i', 'p0')").mkString(",")
      spark.sql(s"INSERT INTO T VALUES $values")

      values = (0 until 35000).map(i => s"($i, 'name_$i', 'p1')").mkString(",")
      spark.sql(s"INSERT INTO T VALUES $values")

      // create global index for all parts
      val output =
        spark
          .sql(
            "CALL sys.create_global_index(table => 'test.T', index_column => 'name', index_type => 'btree'," +
              " options => 'btree-index.records-per-range=1000')")
          .collect()
          .head

      assert(output.getBoolean(0))

      // call merge into to update some data of p1
      sql(s"""
             |MERGE INTO T
             |USING T AS source
             |ON T._ROW_ID = source._ROW_ID AND T.pt = 'p1'
             |WHEN MATCHED AND T.id = 500 THEN UPDATE SET name = 'updatedName'
             |""".stripMargin)

      val table = loadTable("T")
      val indexEntries = table
        .store()
        .newIndexFileHandler()
        .scanEntries()
        .asScala
        .filter(_.indexFile().indexType() == "btree")

      // all modified partitions' index entries should have been removed
      assert(indexEntries.exists(entry => entry.partition().getString(0).toString.equals("p0")))
      assert(!indexEntries.exists(entry => entry.partition().getString(0).toString.equals("p1")))
    }
  }

  test("Data Evolution: test global indexed column update action -- ignore") {
    withTable("T") {
      sql("""
            |CREATE TABLE T (id INT, name STRING)
            |TBLPROPERTIES (
            |  'bucket' = '-1',
            |  'row-tracking.enabled' = 'true',
            |  'data-evolution.enabled' = 'true',
            |  'global-index.column-update-action' = 'IGNORE')
            |""".stripMargin)
      sql("INSERT INTO T VALUES (1, 'name_1')")
      sql(
        "CALL sys.create_global_index(table => 'test.T', index_column => 'name', " +
          "index_type => 'btree')")

      sql("""
            |MERGE INTO T
            |USING T AS source
            |ON T._ROW_ID = source._ROW_ID
            |WHEN MATCHED THEN UPDATE SET name = 'updated_name'
            |""".stripMargin)

      checkAnswer(sql("SELECT id, name FROM T"), Seq(Row(1, "updated_name")))
      val indexEntries = loadTable("T").store().newIndexFileHandler().scan("btree")
      assert(!indexEntries.isEmpty)
    }
  }

  test("Row Tracking: metadata columns expose Spark preserve flags") {
    assume(gteqSpark4_1)
    val rowIdMetadata = Metadata.fromJson(PaimonMetadataColumn.ROW_ID.metadataInJSON())
    assert(rowIdMetadata.getBoolean("__preserve_on_delete"))
    assert(rowIdMetadata.getBoolean("__preserve_on_update"))
    assert(!rowIdMetadata.getBoolean("__preserve_on_reinsert"))

    val sequenceNumberMetadata =
      Metadata.fromJson(PaimonMetadataColumn.SEQUENCE_NUMBER.metadataInJSON())
    assert(sequenceNumberMetadata.getBoolean("__preserve_on_delete"))
    assert(!sequenceNumberMetadata.getBoolean("__preserve_on_update"))
    assert(!sequenceNumberMetadata.getBoolean("__preserve_on_reinsert"))
  }

  test("Row Tracking: Spark 4.1+ uses V2 copy-on-write for DML") {
    assume(gteqSpark4_1)
    withSparkSQLConf("spark.paimon.write.use-v2-write" -> "true") {
      withTable("s", "t") {
        sql("CREATE TABLE t (id INT, data INT) TBLPROPERTIES ('row-tracking.enabled' = 'true')")
        sql("INSERT INTO t VALUES (1, 1), (2, 2)")
        sql("INSERT INTO t VALUES (3, 3), (4, 4)")

        assertPlanContains("DELETE FROM t WHERE id = 2", "ReplaceData")
        sql("DELETE FROM t WHERE id = 2")

        assertPlanContains("UPDATE t SET data = 30 WHERE id = 3", "ReplaceData")
        sql("UPDATE t SET data = 30 WHERE id = 3")

        sql("CREATE TABLE s (id INT, data INT)")
        sql("INSERT INTO s VALUES (3, 300), (5, 500)")
        assertPlanContains(
          """
            |MERGE INTO t
            |USING s
            |ON t.id = s.id
            |WHEN MATCHED THEN UPDATE SET data = s.data
            |WHEN NOT MATCHED THEN INSERT *
            |""".stripMargin,
          "ReplaceData"
        )
        sql("""
              |MERGE INTO t
              |USING s
              |ON t.id = s.id
              |WHEN MATCHED THEN UPDATE SET data = s.data
              |WHEN NOT MATCHED THEN INSERT *
              |""".stripMargin)

        checkAnswer(
          sql("SELECT *, _ROW_ID, _SEQUENCE_NUMBER FROM t ORDER BY id"),
          Seq(Row(1, 1, 0, 1), Row(3, 300, 2, 5), Row(4, 4, 3, 2), Row(5, 500, 4, 5))
        )
      }
    }
  }

  test("Row Tracking: nested CHAR columns do not expose V2 row-level capability") {
    assume(gteqSpark4_1)
    withSparkSQLConf("spark.paimon.write.use-v2-write" -> "true") {
      withTable("t") {
        sql("""
              |CREATE TABLE t (
              |  id INT,
              |  info STRUCT<name: CHAR(3), data: INT>
              |) TBLPROPERTIES ('row-tracking.enabled' = 'true')
              |""".stripMargin)

        assert(!SparkTable.of(loadTable("t")).isInstanceOf[SupportsRowLevelOperations])
      }
    }
  }

  test("Row Tracking: Spark 4.1 restores metadata-only delete fast path") {
    assume(gteqSpark4_1)
    withSparkSQLConf("spark.paimon.write.use-v2-write" -> "true") {
      withTable("t") {
        sql("""
              |CREATE TABLE t (id INT, data INT, dt STRING)
              |PARTITIONED BY (dt)
              |TBLPROPERTIES ('row-tracking.enabled' = 'true')
              |""".stripMargin)
        sql("INSERT INTO t VALUES (1, 1, 'p1'), (2, 2, 'p1'), (3, 3, 'p2')")

        assertPlanContains("DELETE FROM t WHERE dt = 'p1'", "DeleteFromPaimonTableCommand")
        sql("DELETE FROM t WHERE dt = 'p1'")

        checkAnswer(
          sql("SELECT *, _ROW_ID, _SEQUENCE_NUMBER FROM t ORDER BY id"),
          Seq(Row(3, 3, "p2", 0, 1))
        )
      }
    }
  }

  private def assertPlanContains(sqlText: String, fragment: String): Unit = {
    val plan = explain(sqlText)
    assert(plan.contains(fragment), plan)
  }

  private def explain(sqlText: String): String = {
    sql(s"EXPLAIN EXTENDED $sqlText").collect().map(_.getString(0)).mkString("\n")
  }

}
