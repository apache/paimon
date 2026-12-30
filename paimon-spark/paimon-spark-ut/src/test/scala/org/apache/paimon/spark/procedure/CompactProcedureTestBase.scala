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

package org.apache.paimon.spark.procedure

import org.apache.paimon.{CoreOptions, Snapshot}
import org.apache.paimon.Snapshot.CommitKind
import org.apache.paimon.append.dataevolution.{DataEvolutionCompactTask, DataEvolutionDeletionVectorRewritePlanner, DataEvolutionDeletionVectorRewriteTask, DataEvolutionNormalCompactTask}
import org.apache.paimon.data.{BinaryRow, BinaryString, GenericRow}
import org.apache.paimon.deletionvectors.DeletionVectorsIndexFile.DELETION_VECTORS_INDEX
import org.apache.paimon.format.blob.BlobFileFormat
import org.apache.paimon.fs.{Path, SeekableInputStream}
import org.apache.paimon.fs.local.LocalFileIO
import org.apache.paimon.index.IndexFileMeta
import org.apache.paimon.io.{CompactIncrement, DataFileMeta}
import org.apache.paimon.manifest.{FileKind, FileSource, ManifestCommittable}
import org.apache.paimon.operation.LocalOrphanFilesClean
import org.apache.paimon.operation.commit.DataEvolutionRowRangeConflictException
import org.apache.paimon.partition.PartitionPredicate
import org.apache.paimon.spark.PaimonSparkTestBase
import org.apache.paimon.spark.catalyst.analysis.PaimonRelation
import org.apache.paimon.spark.commands.{DataEvolutionCompactMergeConflictRewriter, DataEvolutionPaimonWriter, PaimonSparkWriter}
import org.apache.paimon.spark.commands.CompactRowIdRangeIndex
import org.apache.paimon.spark.utils.SparkProcedureUtils
import org.apache.paimon.table.{AppendOnlyFileStoreTable, FileStoreTable}
import org.apache.paimon.table.BucketMode.UNAWARE_BUCKET
import org.apache.paimon.table.sink.{CommitCallback, CommitMessage, CommitMessageImpl, TableCommitImpl}
import org.apache.paimon.table.source.{DataSplit, ScanMode}
import org.apache.paimon.table.source.snapshot.SnapshotReader
import org.apache.paimon.utils.Range

import org.apache.spark.{SparkException, TaskContext}
import org.apache.spark.api.java.JavaSparkContext
import org.apache.spark.scheduler.{SparkListener, SparkListenerStageSubmitted}
import org.apache.spark.sql.{Dataset, Row}
import org.apache.spark.sql.connector.catalog.TableCatalog
import org.apache.spark.sql.functions.{col, udf}
import org.apache.spark.sql.paimon.shims.memstream.MemoryStream
import org.apache.spark.sql.streaming.StreamTest
import org.assertj.core.api.Assertions
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.scalatest.time.Span

import java.io.IOException
import java.lang.reflect.{InvocationHandler, Method, Proxy}
import java.time.LocalDate
import java.time.format.DateTimeFormatter
import java.util
import java.util.concurrent.{CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger, AtomicLong, AtomicReference}

import scala.collection.JavaConverters._
import scala.util.Random

/** Test compact procedure. See [[CompactProcedure]]. */
abstract class CompactProcedureTestBase extends PaimonSparkTestBase with StreamTest {

  import testImplicits._

  // ----------------------- Minor Compact -----------------------

  test("Paimon Procedure: skip partition entries scan without partition idle time") {
    val partitionEntriesScanned = new AtomicBoolean(false)
    val snapshotReader = Proxy
      .newProxyInstance(
        classOf[SnapshotReader].getClassLoader,
        Array(classOf[SnapshotReader]),
        new InvocationHandler {
          override def invoke(proxy: Any, method: Method, args: Array[AnyRef]): AnyRef = {
            if (method.getName == "partitionEntries") {
              partitionEntriesScanned.set(true)
            }
            null
          }
        }
      )
      .asInstanceOf[SnapshotReader]

    val partitions = CompactProcedure.getPartitionsToCompact(snapshotReader, null)

    Assertions.assertThat(partitions.isEmpty).isTrue
    Assertions.assertThat(partitionEntriesScanned.get()).isFalse
  }

  test("Paimon Procedure: compact aware bucket pk table with minor compact strategy") {
    withTable("T") {
      spark.sql(s"""
                   |CREATE TABLE T (id INT, value STRING, pt STRING)
                   |TBLPROPERTIES ('primary-key'='id, pt', 'bucket'='1', 'write-only'='true')
                   |PARTITIONED BY (pt)
                   |""".stripMargin)

      val table = loadTable("T")

      spark.sql(s"INSERT INTO T VALUES (1, 'a', 'p1'), (2, 'b', 'p2')")
      spark.sql(s"INSERT INTO T VALUES (3, 'c', 'p1'), (4, 'd', 'p2')")

      Assertions.assertThat(lastSnapshotCommand(table).equals(CommitKind.APPEND)).isTrue
      Assertions.assertThat(lastSnapshotId(table)).isEqualTo(2)

      spark.sql(
        "CALL sys.compact(table => 'T', compact_strategy => 'minor'," +
          "options => 'num-sorted-run.compaction-trigger=3')")

      // Due to the limitation of parameter 'num-sorted-run.compaction-trigger' = 3, so compact is not
      // performed.
      Assertions.assertThat(lastSnapshotCommand(table).equals(CommitKind.APPEND)).isTrue
      Assertions.assertThat(lastSnapshotId(table)).isEqualTo(2)

      // Make par-p1 has 3 datafile and par-p2 has 2 datafile, so par-p2 will not be picked out to
      // compact.
      spark.sql(s"INSERT INTO T VALUES (1, 'a', 'p1')")

      spark.sql(
        "CALL sys.compact(table => 'T', compact_strategy => 'minor'," +
          "options => 'num-sorted-run.compaction-trigger=3')")

      Assertions.assertThat(lastSnapshotId(table)).isEqualTo(4)
      Assertions.assertThat(lastSnapshotCommand(table).equals(CommitKind.COMPACT)).isTrue

      val splits = table.newSnapshotReader.read.dataSplits
      splits.forEach(
        split => {
          Assertions
            .assertThat(split.dataFiles.size)
            .isEqualTo(if (split.partition().getString(0).toString == "p2") 2 else 1)
        })
    }
  }

  // ----------------------- Sort Compact -----------------------

  test("Paimon Procedure: sort compact") {
    failAfter(streamingTimeout) {
      withTempDir {
        checkpointDir =>
          spark.sql(s"""
                       |CREATE TABLE T (a INT, b INT)
                       |TBLPROPERTIES ('bucket'='-1')
                       |""".stripMargin)
          val location = loadTable("T").location().toString

          val inputData = MemoryStream[(Int, Int)]
          val stream = inputData
            .toDS()
            .toDF("a", "b")
            .writeStream
            .option("checkpointLocation", checkpointDir.getCanonicalPath)
            .foreachBatch {
              (batch: Dataset[Row], _: Long) =>
                batch.write.format("paimon").mode("append").save(location)
            }
            .start()

          val query = () => spark.sql("SELECT * FROM T")

          try {
            // test zorder sort
            inputData.addData((0, 0))
            inputData.addData((0, 1))
            inputData.addData((0, 2))
            inputData.addData((1, 0))
            inputData.addData((1, 1))
            inputData.addData((1, 2))
            inputData.addData((2, 0))
            inputData.addData((2, 1))
            inputData.addData((2, 2))
            stream.processAllAvailable()

            val result = new util.ArrayList[Row]()
            for (a <- 0 until 3) {
              for (b <- 0 until 3) {
                result.add(Row(a, b))
              }
            }
            Assertions.assertThat(query().collect()).containsExactlyElementsOf(result)

            checkAnswer(
              spark.sql(
                "CALL paimon.sys.compact(table => 'T', order_strategy => 'zorder', order_by => 'a,b')"),
              Row(true) :: Nil)

            val result2 = new util.ArrayList[Row]()
            result2.add(0, Row(0, 0))
            result2.add(1, Row(0, 1))
            result2.add(2, Row(1, 0))
            result2.add(3, Row(1, 1))
            result2.add(4, Row(0, 2))
            result2.add(5, Row(1, 2))
            result2.add(6, Row(2, 0))
            result2.add(7, Row(2, 1))
            result2.add(8, Row(2, 2))

            Assertions.assertThat(query().collect()).containsExactlyElementsOf(result2)

            // test hilbert sort
            val result3 = new util.ArrayList[Row]()
            result3.add(0, Row(0, 0))
            result3.add(1, Row(0, 1))
            result3.add(2, Row(1, 1))
            result3.add(3, Row(1, 0))
            result3.add(4, Row(2, 0))
            result3.add(5, Row(2, 1))
            result3.add(6, Row(2, 2))
            result3.add(7, Row(1, 2))
            result3.add(8, Row(0, 2))

            checkAnswer(
              spark.sql(
                "CALL paimon.sys.compact(table => 'T', order_strategy => 'hilbert', order_by => 'a,b')"),
              Row(true) :: Nil)

            Assertions.assertThat(query().collect()).containsExactlyElementsOf(result3)

            // test order sort
            checkAnswer(
              spark.sql(
                "CALL paimon.sys.compact(table => 'T', order_strategy => 'order', order_by => 'a,b')"),
              Row(true) :: Nil)
            Assertions.assertThat(query().collect()).containsExactlyElementsOf(result)
          } finally {
            stream.stop()
          }
      }
    }
  }

  test("Paimon Procedure: sort compact with partition") {
    failAfter(streamingTimeout) {
      withTempDir {
        checkpointDir =>
          spark.sql(s"""
                       |CREATE TABLE T (p INT, a INT, b INT)
                       |TBLPROPERTIES ('bucket'='-1')
                       |PARTITIONED BY (p)
                       |""".stripMargin)
          val location = loadTable("T").location().toString

          val inputData = MemoryStream[(Int, Int, Int)]
          val stream = inputData
            .toDS()
            .toDF("p", "a", "b")
            .writeStream
            .option("checkpointLocation", checkpointDir.getCanonicalPath)
            .foreachBatch {
              (batch: Dataset[Row], _: Long) =>
                batch.write.format("paimon").mode("append").save(location)
            }
            .start()

          val query0 = () => spark.sql("SELECT * FROM T WHERE p=0")
          val query1 = () => spark.sql("SELECT * FROM T WHERE p=1")

          try {
            // test zorder sort
            inputData.addData((0, 0, 0))
            inputData.addData((0, 0, 1))
            inputData.addData((0, 0, 2))
            inputData.addData((0, 1, 0))
            inputData.addData((0, 1, 1))
            inputData.addData((0, 1, 2))
            inputData.addData((0, 2, 0))
            inputData.addData((0, 2, 1))
            inputData.addData((0, 2, 2))

            inputData.addData((1, 0, 0))
            inputData.addData((1, 0, 1))
            inputData.addData((1, 0, 2))
            inputData.addData((1, 1, 0))
            inputData.addData((1, 1, 1))
            inputData.addData((1, 1, 2))
            inputData.addData((1, 2, 0))
            inputData.addData((1, 2, 1))
            inputData.addData((1, 2, 2))
            stream.processAllAvailable()

            val result0 = new util.ArrayList[Row]()
            for (a <- 0 until 3) {
              for (b <- 0 until 3) {
                result0.add(Row(0, a, b))
              }
            }
            val result1 = new util.ArrayList[Row]()
            for (a <- 0 until 3) {
              for (b <- 0 until 3) {
                result1.add(Row(1, a, b))
              }
            }
            Assertions.assertThat(query0().collect()).containsExactlyElementsOf(result0)
            Assertions.assertThat(query1().collect()).containsExactlyElementsOf(result1)

            checkAnswer(
              spark.sql(
                "CALL paimon.sys.compact(table => 'T', partitions => 'p=0',  order_strategy => 'zorder', order_by => 'a,b')"),
              Row(true) :: Nil)

            val result2 = new util.ArrayList[Row]()
            result2.add(0, Row(0, 0, 0))
            result2.add(1, Row(0, 0, 1))
            result2.add(2, Row(0, 1, 0))
            result2.add(3, Row(0, 1, 1))
            result2.add(4, Row(0, 0, 2))
            result2.add(5, Row(0, 1, 2))
            result2.add(6, Row(0, 2, 0))
            result2.add(7, Row(0, 2, 1))
            result2.add(8, Row(0, 2, 2))

            Assertions.assertThat(query0().collect()).containsExactlyElementsOf(result2)
            Assertions.assertThat(query1().collect()).containsExactlyElementsOf(result1)

            // test hilbert sort
            val result3 = new util.ArrayList[Row]()
            result3.add(0, Row(0, 0, 0))
            result3.add(1, Row(0, 0, 1))
            result3.add(2, Row(0, 1, 1))
            result3.add(3, Row(0, 1, 0))
            result3.add(4, Row(0, 2, 0))
            result3.add(5, Row(0, 2, 1))
            result3.add(6, Row(0, 2, 2))
            result3.add(7, Row(0, 1, 2))
            result3.add(8, Row(0, 0, 2))

            checkAnswer(
              spark.sql(
                "CALL paimon.sys.compact(table => 'T', partitions => 'p=0',  order_strategy => 'hilbert', order_by => 'a,b')"),
              Row(true) :: Nil)

            Assertions.assertThat(query0().collect()).containsExactlyElementsOf(result3)
            Assertions.assertThat(query1().collect()).containsExactlyElementsOf(result1)

            // test order sort
            checkAnswer(
              spark.sql(
                "CALL paimon.sys.compact(table => 'T', partitions => 'p=0',  order_strategy => 'order', order_by => 'a,b')"),
              Row(true) :: Nil)
            Assertions.assertThat(query0().collect()).containsExactlyElementsOf(result0)
            Assertions.assertThat(query1().collect()).containsExactlyElementsOf(result1)
          } finally {
            stream.stop()
          }
      }
    }
  }

  test("Paimon Procedure: sort compact with multi-partitions") {
    Seq("order", "zorder").foreach {
      orderStrategy =>
        {
          withTable("T") {
            spark.sql(s"""
                         |CREATE TABLE T (id INT, pt STRING)
                         |PARTITIONED BY (pt)
                         |""".stripMargin)

            spark.sql(s"""INSERT INTO T VALUES
                         |(1, 'p1'), (3, 'p1'),
                         |(1, 'p2'), (4, 'p2'),
                         |(3, 'p3'), (2, 'p3'),
                         |(1, 'p4'), (2, 'p4')
                         |""".stripMargin)

            spark.sql(s"""INSERT INTO T VALUES
                         |(4, 'p1'), (2, 'p1'),
                         |(2, 'p2'), (3, 'p2'),
                         |(1, 'p3'), (4, 'p3'),
                         |(3, 'p4'), (4, 'p4')
                         |""".stripMargin)

            checkAnswer(
              spark.sql(
                s"CALL sys.compact(table => 'T', order_strategy => '$orderStrategy', order_by => 'id')"),
              Seq(true).toDF())

            val result = List(Row(1), Row(2), Row(3), Row(4)).asJava
            Seq("p1", "p2", "p3", "p4").foreach {
              pt =>
                Assertions
                  .assertThat(spark.sql(s"SELECT id FROM T WHERE pt='$pt'").collect())
                  .containsExactlyElementsOf(result)
            }
          }
        }
    }
  }

  test("Paimon Procedure: sort compact with partition filter") {
    withTable("t") {
      sql("CREATE TABLE t (a INT, pt INT) PARTITIONED BY (pt)")
      sql("INSERT INTO t VALUES (1, 1)")
      sql("INSERT INTO t VALUES (2, 1)")
      sql(
        "CALL sys.compact(table => 't', order_strategy => 'order', where => 'pt = 1', order_by => 'a')")
      val table = loadTable("t")
      assert(table.latestSnapshot().get().commitKind.equals(CommitKind.OVERWRITE))
      checkAnswer(sql("SELECT * FROM t ORDER BY a"), Seq(Row(1, 1), Row(2, 1)))
    }
  }

  test("Paimon Procedure: compact for pk") {
    failAfter(streamingTimeout) {
      withTempDir {
        checkpointDir =>
          spark.sql(s"""
                       |CREATE TABLE T (a INT, b INT)
                       |TBLPROPERTIES ('primary-key'='a,b', 'bucket'='1')
                       |""".stripMargin)
          val location = loadTable("T").location().toString

          val inputData = MemoryStream[(Int, Int)]
          val stream = inputData
            .toDS()
            .toDF("a", "b")
            .writeStream
            .option("checkpointLocation", checkpointDir.getCanonicalPath)
            .foreachBatch {
              (batch: Dataset[Row], _: Long) =>
                batch.write.format("paimon").mode("append").save(location)
            }
            .start()

          val query = () => spark.sql("SELECT * FROM T")

          try {
            inputData.addData((0, 0))
            inputData.addData((0, 1))
            inputData.addData((0, 2))
            inputData.addData((1, 0))
            inputData.addData((1, 1))
            inputData.addData((1, 2))
            inputData.addData((2, 0))
            inputData.addData((2, 1))
            inputData.addData((2, 2))
            stream.processAllAvailable()

            val result = new util.ArrayList[Row]()
            for (a <- 0 until 3) {
              for (b <- 0 until 3) {
                result.add(Row(a, b))
              }
            }
            Assertions.assertThat(query().collect()).containsExactlyElementsOf(result)
            checkAnswer(spark.sql("CALL paimon.sys.compact(table => 'T')"), Row(true) :: Nil)
            Assertions.assertThat(query().collect()).containsExactlyElementsOf(result)
          } finally {
            stream.stop()
          }
      }
    }
  }

  test("Paimon Procedure: compact aware bucket pk table") {
    Seq(1, -1).foreach(
      bucket => {
        withTable("T") {
          spark.sql(
            s"""
               |CREATE TABLE T (id INT, value STRING, pt STRING)
               |TBLPROPERTIES ('primary-key'='id, pt', 'bucket'='$bucket', 'write-only'='true')
               |PARTITIONED BY (pt)
               |""".stripMargin)

          val table = loadTable("T")

          spark.sql(s"INSERT INTO T VALUES (1, 'a', 'p1'), (2, 'b', 'p2')")
          spark.sql(s"INSERT INTO T VALUES (3, 'c', 'p1'), (4, 'd', 'p2')")

          spark.sql("CALL sys.compact(table => 'T', partitions => 'pt=\"p1\"')")
          Assertions.assertThat(lastSnapshotCommand(table).equals(CommitKind.COMPACT)).isTrue
          Assertions.assertThat(lastSnapshotId(table)).isEqualTo(3)

          spark.sql(s"CALL sys.compact(table => 'T')")
          Assertions.assertThat(lastSnapshotCommand(table).equals(CommitKind.COMPACT)).isTrue
          Assertions.assertThat(lastSnapshotId(table)).isEqualTo(4)

          // compact condition no longer met
          spark.sql(s"CALL sys.compact(table => 'T')")
          Assertions.assertThat(lastSnapshotId(table)).isEqualTo(4)

          checkAnswer(
            spark.sql(s"SELECT * FROM T ORDER BY id"),
            Row(1, "a", "p1") :: Row(2, "b", "p2") :: Row(3, "c", "p1") :: Row(4, "d", "p2") :: Nil)
        }
      })
  }

  test("Paimon Procedure: compact options_map preserves commas and overrides options") {
    withTable("T") {
      spark.sql("""
                  |CREATE TABLE T (id INT, value STRING)
                  |TBLPROPERTIES ('primary-key'='id', 'bucket'='1',
                  |  'write-only'='true', 'num-levels'='2')
                  |""".stripMargin)
      spark.sql("INSERT INTO T VALUES (1, 'a')")
      spark.sql("INSERT INTO T VALUES (2, 'b')")
      val table = loadTable("T")
      val schemaManager = table.schemaManager()
      val storedOptions = schemaManager.latest().get().options().asScala.toMap
      val formatKey = CoreOptions.FILE_FORMAT_PER_LEVEL.key()

      checkAnswer(
        spark.sql(
          s"CALL sys.compact(table => 'T', options => '$formatKey=0:orc', " +
            s"options_map => map('$formatKey', '0:avro,1:avro'))"),
        Seq(Row(true)))

      val files = table.newSnapshotReader.read.dataSplits.asScala.flatMap(_.dataFiles.asScala)
      assert(files.nonEmpty)
      assert(files.forall(file => file.level() == 1 && file.fileName().endsWith(".avro")))
      checkAnswer(spark.sql("SELECT * FROM T"), Seq(Row(1, "a"), Row(2, "b")))
      assert(schemaManager.latest().get().options().asScala.toMap == storedOptions)
    }
  }

  test("Paimon Procedure: compact specified bucket ranges") {
    withTable("T") {
      spark.sql("""
                  |CREATE TABLE T (id INT, value STRING)
                  |TBLPROPERTIES ('primary-key'='id', 'bucket'='4', 'write-only'='true')
                  |""".stripMargin)

      val table = loadTable("T")
      spark.sql("INSERT INTO T SELECT id, 'first' FROM range(0, 40)")
      spark.sql("INSERT INTO T SELECT id, 'second' FROM range(40, 80)")

      spark.sql("CALL sys.compact(table => 'T', compact_strategy => 'full', buckets => '0-1')")

      val filesPerBucket = table.newSnapshotReader.read.dataSplits.asScala
        .map(split => split.bucket -> split.dataFiles.size)
        .toMap
      Assertions.assertThat(filesPerBucket(0)).isEqualTo(1)
      Assertions.assertThat(filesPerBucket(1)).isEqualTo(1)
      Assertions.assertThat(filesPerBucket(2)).isEqualTo(2)
      Assertions.assertThat(filesPerBucket(3)).isEqualTo(2)
    }
  }

  test("Paimon Procedure: reject buckets for dynamic bucket table") {
    withTable("T") {
      spark.sql("""
                  |CREATE TABLE T (id INT, value STRING)
                  |TBLPROPERTIES ('primary-key'='id', 'bucket'='-1', 'write-only'='true')
                  |""".stripMargin)

      assertThatThrownBy(
        () => spark.sql("CALL sys.compact(table => 'T', buckets => '0')").collect())
        .hasMessageContaining("Specifying buckets is only supported for fixed-bucket tables")
    }
  }

  test("Paimon Procedure: compact aware bucket pk table with many small files") {
    Seq(3, -1).foreach(
      bucket => {
        withTable("T") {
          spark.sql(
            s"""
               |CREATE TABLE T (id INT, value STRING, pt STRING)
               |TBLPROPERTIES ('primary-key'='id, pt', 'bucket'='$bucket', 'write-only'='true',
               |'source.split.target-size'='128m','source.split.open-file-cost'='32m') -- simulate multiple splits in a single bucket
               |PARTITIONED BY (pt)
               |""".stripMargin)

          val table = loadTable("T")

          val count = 100
          for (i <- 0 until count) {
            spark.sql(s"INSERT INTO T VALUES ($i, 'a', 'p${i % 2}')")
          }

          spark.sql(s"CALL sys.compact(table => 'T')")
          Assertions.assertThat(lastSnapshotCommand(table).equals(CommitKind.COMPACT)).isTrue
          checkAnswer(spark.sql(s"SELECT COUNT(*) FROM T"), Row(count) :: Nil)
        }
      })
  }

  test("Paimon Procedure: compact unaware bucket append table") {
    spark.sql(s"""
                 |CREATE TABLE T (id INT, value STRING, pt STRING)
                 |TBLPROPERTIES ('bucket'='-1', 'write-only'='true', 'compaction.min.file-num'='2')
                 |PARTITIONED BY (pt)
                 |""".stripMargin)

    val table = loadTable("T")

    spark.sql(s"INSERT INTO T VALUES (1, 'a', 'p1'), (2, 'b', 'p2')")
    spark.sql(s"INSERT INTO T VALUES (3, 'c', 'p1'), (4, 'd', 'p2')")
    spark.sql(s"INSERT INTO T VALUES (5, 'e', 'p1'), (6, 'f', 'p2')")

    spark.sql("CALL sys.compact(table => 'T', partitions => 'pt=\"p1\"')")
    Assertions.assertThat(lastSnapshotCommand(table).equals(CommitKind.COMPACT)).isTrue
    Assertions.assertThat(lastSnapshotId(table)).isEqualTo(4)

    spark.sql(s"CALL sys.compact(table => 'T')")
    Assertions.assertThat(lastSnapshotCommand(table).equals(CommitKind.COMPACT)).isTrue
    Assertions.assertThat(lastSnapshotId(table)).isEqualTo(5)

    // compact condition no longer met
    spark.sql(s"CALL sys.compact(table => 'T')")
    Assertions.assertThat(lastSnapshotId(table)).isEqualTo(5)

    checkAnswer(
      spark.sql(s"SELECT * FROM T ORDER BY id"),
      Row(1, "a", "p1") :: Row(2, "b", "p2") :: Row(3, "c", "p1") :: Row(4, "d", "p2") :: Row(
        5,
        "e",
        "p1") :: Row(6, "f", "p2") :: Nil)
  }

  Seq(
    ("by default", false, "", 2, 5, 1),
    ("when dynamically disabled", true, ",compaction.multi-batch.enabled=false", 2, 5, 1),
    ("when the first batch has no task", false, "", 1, 6, 0)
  ).foreach {
    case (
          description,
          tableEnabled,
          dynamicOptions,
          fileNumLimit,
          expectedFiles,
          expectedCommits) =>
      test(s"Paimon Procedure: compact unaware bucket append table scans one batch $description") {
        withTable("T") {
          val multiBatchProperty =
            if (tableEnabled) ", 'compaction.multi-batch.enabled'='true'" else ""
          spark.sql(s"""
                       |CREATE TABLE T (id INT)
                       |TBLPROPERTIES (
                       |  'bucket'='-1',
                       |  'write-only'='true',
                       |  'compaction.min.file-num'='2'$multiBatchProperty)
                       |""".stripMargin)

          (0 until 6).foreach(id => spark.sql(s"INSERT INTO T VALUES ($id)"))
          val table = loadTable("T")
          val snapshotBefore = lastSnapshotId(table)

          spark.sql(
            "CALL sys.compact(table => 'T', options => " +
              s"'compaction.file-num-limit=$fileNumLimit$dynamicOptions')")

          Assertions
            .assertThat(
              table.newSnapshotReader.read.dataSplits.asScala.flatMap(_.dataFiles.asScala).size)
            .isEqualTo(expectedFiles)
          Assertions.assertThat(lastSnapshotId(table)).isEqualTo(snapshotBefore + expectedCommits)
          if (expectedCommits > 0) {
            Assertions.assertThat(lastSnapshotCommand(table)).isEqualTo(CommitKind.COMPACT)
          }
          checkAnswer(spark.sql("SELECT * FROM T"), (0 until 6).map(Row(_)))
        }
      }
  }

  Seq((1, false, false), (2, false, false), (2, true, false), (2, false, true)).foreach {
    case (fileNumLimit, writeOnly, strict) =>
      val suffix = if (writeOnly) " with write-only" else if (strict) " in strict mode" else ""
      test(
        s"Paimon Procedure: compact unaware bucket append table across batches with limit $fileNumLimit$suffix") {
        withTable("T") {
          spark.sql(s"""
                       |CREATE TABLE T (id INT)
                       |TBLPROPERTIES (
                       |  'bucket'='-1',
                       |  'write-only'='true',
                       |  'compaction.min.file-num'='2',
                       |  'compaction.multi-batch.enabled'='${fileNumLimit == 2}',
                       |  'manifest.target-file-size'='1 B',
                       |  'manifest.merge-min-count'='1',
                       |  'scan.manifest.parallelism'='1',
                       |  'snapshot.num-retained.min'='1',
                       |  'snapshot.num-retained.max'='1',
                       |  'snapshot.time-retained'='0 ms')
                       |""".stripMargin)

          (0 until 6).foreach(id => spark.sql(s"INSERT INTO T VALUES ($id)"))
          val table = loadTable("T")
          val snapshotBefore = lastSnapshotId(table)
          Assertions
            .assertThat(
              table.newSnapshotReader.read.dataSplits.asScala.flatMap(_.dataFiles.asScala).size)
            .isEqualTo(6)

          // Later batches read manifests from storage; expiration must wait until scanning finishes.
          table.setManifestCache(null)
          table.setManifestSidecarCache(null)
          val enableMultiBatch =
            if (fileNumLimit == 1) "compaction.multi-batch.enabled=true," else ""
          // With only one snapshot retained, the third strict commit still needs the first.
          val commitOptions =
            if (strict)
              s",commit.strict-mode.enabled=true,commit.last-safe-snapshot=$snapshotBefore"
            else if (writeOnly) ",write-only=true"
            else ""
          spark.sql(
            s"CALL sys.compact(table => 'T', options => '${enableMultiBatch}compaction.file-num-limit=$fileNumLimit," +
              s"manifest.target-file-size=8 MB$commitOptions')")

          Assertions
            .assertThat(
              table.newSnapshotReader.read.dataSplits.asScala.flatMap(_.dataFiles.asScala).size)
            .isEqualTo(3)
          Assertions.assertThat(lastSnapshotId(table)).isEqualTo(snapshotBefore + 3)
          if (writeOnly) {
            Assertions.assertThat(table.snapshotManager().earliestSnapshotId()).isEqualTo(1L)
          } else {
            Assertions
              .assertThat(table.snapshotManager().earliestSnapshotId())
              .isEqualTo(snapshotBefore + 3)
          }
          Assertions.assertThat(table.tagManager().allTagNames().isEmpty).isTrue
          checkAnswer(spark.sql("SELECT * FROM T"), (0 until 6).map(Row(_)))
        }
      }
  }

  test("Paimon Procedure: append compaction leaves concurrent appends for the next call") {
    withTable("T") {
      spark.sql("""
                  |CREATE TABLE T (id INT)
                  |TBLPROPERTIES (
                  |  'bucket'='-1',
                  |  'write-only'='true',
                  |  'compaction.min.file-num'='2')
                  |""".stripMargin)
      (0 until 6).foreach(id => spark.sql(s"INSERT INTO T VALUES ($id)"))
      val table = loadTable("T")
      val before = lastSnapshotId(table)
      val callback = classOf[AppendAfterFirstCompactCallback].getName

      spark.sql("CALL sys.compact(table => 'T', options => " +
        s"'compaction.multi-batch.enabled=true,compaction.file-num-limit=2,commit.callbacks=$callback')")

      // Three compact commits and two concurrent appends. The new files could form another batch.
      Assertions.assertThat(lastSnapshotId(table)).isEqualTo(before + 5)
      val files = table.newSnapshotReader.read.dataSplits.asScala.flatMap(_.dataFiles.asScala)
      assert(files.map(_.rowCount()).sorted == Seq(1L, 1L, 2L, 2L, 2L))
      checkAnswer(spark.sql("SELECT * FROM T"), ((0 until 6) ++ Seq(998, 999)).map(Row(_)))
    }
  }

  Seq(false, true).foreach {
    multiBatch =>
      test(
        s"Paimon Procedure: compact unaware bucket append table in strict mode with multi-batch $multiBatch") {
        withTable("T") {
          spark.sql("""
                      |CREATE TABLE T (id INT)
                      |TBLPROPERTIES (
                      |  'bucket'='-1',
                      |  'write-only'='true',
                      |  'compaction.min.file-num'='2')
                      |""".stripMargin)

          (0 until 6).foreach(id => spark.sql(s"INSERT INTO T VALUES ($id)"))
          val table = loadTable("T")
          val snapshotBefore = lastSnapshotId(table)
          Assertions.assertThat(snapshotBefore).isEqualTo(6L)

          spark.sql(
            "CALL sys.compact(table => 'T', options => " +
              s"'compaction.multi-batch.enabled=$multiBatch,compaction.file-num-limit=2," +
              s"commit.strict-mode.enabled=true,commit.last-safe-snapshot=$snapshotBefore')")

          val expectedCommits = if (multiBatch) 3 else 1
          val snapshots = (snapshotBefore + 1 to lastSnapshotId(table))
            .map(table.snapshotManager().snapshot(_))
          Assertions.assertThat(snapshots.size).isEqualTo(expectedCommits)
          Assertions.assertThat(snapshots.forall(_.commitKind() == CommitKind.COMPACT)).isTrue
          Assertions.assertThat(snapshots.map(_.commitUser()).distinct.size).isEqualTo(1)
          if (multiBatch) {
            val identifiers = snapshots.map(_.commitIdentifier())
            Assertions.assertThat(identifiers.distinct.size).isEqualTo(3)
            Assertions.assertThat(identifiers).isEqualTo(identifiers.sorted)
          } else {
            Assertions.assertThat(snapshots.head.commitIdentifier()).isEqualTo(Long.MaxValue)
          }
          Assertions
            .assertThat(
              table.newSnapshotReader.read.dataSplits.asScala.flatMap(_.dataFiles.asScala).size)
            .isEqualTo(6 - expectedCommits)
          checkAnswer(spark.sql("SELECT * FROM T"), (0 until 6).map(Row(_)))
        }
      }
  }

  Seq(1, 100).foreach {
    fileNumLimit =>
      test(
        s"Paimon Procedure: compact unaware bucket append table keeps nonadjacent candidates with limit $fileNumLimit") {
        withTable("T") {
          spark.sql("""
                      |CREATE TABLE T (id INT, pt STRING)
                      |TBLPROPERTIES (
                      |  'bucket'='-1',
                      |  'write-only'='true',
                      |  'compaction.min.file-num'='2',
                      |  'manifest.merge.skip-on-write-only'='true',
                      |  'scan.manifest.parallelism'='1')
                      |PARTITIONED BY (pt)
                      |""".stripMargin)

          val partitions = Seq("a") ++ (1 to 12).map(id => s"p$id") ++ Seq("a")
          partitions.zipWithIndex.foreach {
            case (partition, id) => spark.sql(s"INSERT INTO T VALUES ($id, '$partition')")
          }
          val table = loadTable("T")
          val snapshotBefore = lastSnapshotId(table)
          // Keep the two files in a separated by more than ten scan rounds when the limit is one.
          val scannedPartitions = table.newSnapshotReader
            .readFileIterator()
            .asScala
            .map(_.partition().getString(0).toString)
            .toList
          Assertions.assertThat(scannedPartitions).isEqualTo(partitions.toList)
          Assertions.assertThat(partitionFileCounts(table)("a")).isEqualTo(2)

          spark.sql(
            "CALL sys.compact(table => 'T', options => " +
              s"'compaction.multi-batch.enabled=true,compaction.file-num-limit=$fileNumLimit')")

          val fileCounts = partitionFileCounts(table)
          Assertions.assertThat(fileCounts.size).isEqualTo(13)
          Assertions.assertThat(fileCounts("a")).isEqualTo(1)
          Assertions.assertThat(fileCounts.values.forall(_ == 1)).isTrue
          Assertions.assertThat(lastSnapshotId(table)).isEqualTo(snapshotBefore + 1)
          checkAnswer(
            spark.sql("SELECT * FROM T"),
            partitions.zipWithIndex.map { case (partition, id) => Row(id, partition) })
        }
      }
  }

  test(
    "Paimon Procedure: compact unaware bucket append table across batches defers partition expiration") {
    withTable("T") {
      spark.sql("""
                  |CREATE TABLE T (id INT, dt STRING)
                  |TBLPROPERTIES (
                  |  'bucket'='-1',
                  |  'write-only'='true',
                  |  'compaction.min.file-num'='2')
                  |PARTITIONED BY (dt)
                  |""".stripMargin)

      val expiredDt = "20000101"
      val activeDt = LocalDate.now.plusDays(30).format(DateTimeFormatter.ofPattern("yyyyMMdd"))
      (0 until 4).foreach {
        id => spark.sql(s"INSERT INTO T VALUES ($id, '$expiredDt'), ($id, '$activeDt')")
      }
      val table = loadTable("T")
      val snapshotBefore = lastSnapshotId(table)
      Assertions.assertThat(partitionFileCounts(table)(expiredDt)).isEqualTo(4)

      // Expiration starts with compaction, after all input files have been written.
      spark.sql(
        "CALL sys.compact(table => 'T', options => " +
          "'compaction.multi-batch.enabled=true,compaction.file-num-limit=2,write-only=false," +
          "partition.expiration-time=7d,partition.expiration-check-interval=0ms," +
          "partition.timestamp-formatter=yyyyMMdd,commit.strict-mode.enabled=true," +
          s"commit.last-safe-snapshot=$snapshotBefore')")

      val snapshots = (snapshotBefore + 1 to lastSnapshotId(table))
        .map(table.snapshotManager().snapshot(_))
      Assertions.assertThat(snapshots.size).isGreaterThanOrEqualTo(3)
      Assertions.assertThat(snapshots.last.commitKind()).isEqualTo(CommitKind.OVERWRITE)
      Assertions
        .assertThat(snapshots.dropRight(1).forall(_.commitKind() == CommitKind.COMPACT))
        .isTrue
      Assertions.assertThat(snapshots.map(_.commitUser()).distinct.size).isEqualTo(1)
      val fileCounts = partitionFileCounts(table)
      Assertions.assertThat(fileCounts.asJava).containsOnlyKeys(activeDt)
      Assertions.assertThat(fileCounts(activeDt)).isEqualTo(2)
      checkAnswer(spark.sql("SELECT * FROM T"), (0 until 4).map(id => Row(id, activeDt)))
    }
  }

  test(
    "Paimon Procedure: compact unaware bucket append table across batches skips expiration before commit") {
    withTable("T") {
      spark.sql("""
                  |CREATE TABLE T (id INT, dt STRING)
                  |TBLPROPERTIES (
                  |  'bucket'='-1',
                  |  'write-only'='true',
                  |  'compaction.min.file-num'='2',
                  |  'snapshot.num-retained.min'='1',
                  |  'snapshot.num-retained.max'='1',
                  |  'snapshot.time-retained'='0 ms')
                  |PARTITIONED BY (dt)
                  |""".stripMargin)

      val expiredDt = "20000101"
      (0 until 4).foreach(id => spark.sql(s"INSERT INTO T VALUES ($id, '$expiredDt')"))
      val table = loadTable("T")
      val snapshotBefore = lastSnapshotId(table)
      Assertions.assertThat(table.snapshotManager().earliestSnapshotId()).isEqualTo(1L)

      // Make the first batch fail while reading its inputs, before any commit is attempted.
      table.newSnapshotReader.read.dataSplits.asScala.foreach {
        split =>
          split.dataFiles.asScala.foreach {
            file => table.fileIO().delete(new Path(split.bucketPath(), file.fileName()), false)
          }
      }

      assertThatThrownBy(
        () =>
          spark
            .sql("CALL sys.compact(table => 'T', options => " +
              "'compaction.multi-batch.enabled=true,compaction.file-num-limit=2,write-only=false," +
              "partition.expiration-time=7d,partition.expiration-check-interval=0ms," +
              "partition.timestamp-formatter=yyyyMMdd')")
            .collect())
        .hasStackTraceContaining("FileNotFoundException")

      Assertions.assertThat(lastSnapshotId(table)).isEqualTo(snapshotBefore)
      Assertions.assertThat(table.snapshotManager().earliestSnapshotId()).isEqualTo(1L)
      Assertions.assertThat(partitionFileCounts(table)(expiredDt)).isEqualTo(4)
    }
  }

  test(
    "Paimon Procedure: compact unaware bucket append table across batches skips expiration when first commit is rejected") {
    withTable("T") {
      spark.sql("""
                  |CREATE TABLE T (id INT, dt STRING)
                  |TBLPROPERTIES (
                  |  'bucket'='-1',
                  |  'write-only'='true',
                  |  'compaction.min.file-num'='2',
                  |  'snapshot.num-retained.min'='1',
                  |  'snapshot.num-retained.max'='1',
                  |  'snapshot.time-retained'='0 ms')
                  |PARTITIONED BY (dt)
                  |""".stripMargin)

      val expiredDt = "20000101"
      val activeDt = LocalDate.now.plusDays(30).format(DateTimeFormatter.ofPattern("yyyyMMdd"))
      (0 until 4).foreach {
        id => spark.sql(s"INSERT INTO T VALUES ($id, '$expiredDt'), ($id, '$activeDt')")
      }
      val table = loadTable("T")

      // Create a strict-mode conflict only in the active partition, leaving expired inputs intact.
      spark.sql(
        s"""CALL sys.compact(table => 'T', partitions => 'dt="$activeDt"', """ +
          "options => 'compaction.file-num-limit=2,write-only=true')")
      val snapshotBefore = lastSnapshotId(table)
      Assertions.assertThat(snapshotBefore).isEqualTo(5L)
      Assertions.assertThat(lastSnapshotCommand(table)).isEqualTo(CommitKind.COMPACT)
      Assertions.assertThat(table.snapshotManager().earliestSnapshotId()).isEqualTo(1L)

      assertThatThrownBy(
        () =>
          spark
            .sql(
              s"""CALL sys.compact(table => 'T', partitions => 'dt="$activeDt"', """ +
                "options => 'compaction.multi-batch.enabled=true,compaction.file-num-limit=2," +
                "write-only=false,commit.last-safe-snapshot=1,commit.strict-mode.enabled=true')")
            .collect())
        .hasStackTraceContaining("Giving up committing as commit.strict-mode.enabled is true.")

      // A rejected first commit must keep existing snapshots and input data.
      Assertions.assertThat(lastSnapshotId(table)).isEqualTo(snapshotBefore)
      Assertions.assertThat(table.snapshotManager().earliestSnapshotId()).isEqualTo(1L)
      val fileCounts = partitionFileCounts(table)
      Assertions.assertThat(fileCounts(expiredDt)).isEqualTo(4)
      Assertions.assertThat(fileCounts(activeDt)).isEqualTo(3)
      checkAnswer(
        spark.sql("SELECT * FROM T"),
        (0 until 4).flatMap(id => Seq(Row(id, expiredDt), Row(id, activeDt))))
    }
  }

  test(
    "Paimon Procedure: compact unaware bucket append table across batches retains files after post-commit failure") {
    withTable("T") {
      spark.sql("""
                  |CREATE TABLE T (id INT)
                  |TBLPROPERTIES (
                  |  'bucket'='-1',
                  |  'write-only'='true',
                  |  'compaction.min.file-num'='2',
                  |  'snapshot.num-retained.min'='1',
                  |  'snapshot.num-retained.max'='1',
                  |  'snapshot.time-retained'='0 ms')
                  |""".stripMargin)

      (0 until 6).foreach(id => spark.sql(s"INSERT INTO T VALUES ($id)"))
      val table = loadTable("T")
      val snapshotBefore = lastSnapshotId(table)
      val callback = classOf[FailingAppendCompactCallback].getName

      assertThatThrownBy(
        () =>
          spark
            .sql("CALL sys.compact(table => 'T', options => " +
              s"'compaction.multi-batch.enabled=true,compaction.file-num-limit=2,commit.callbacks=$callback')")
            .collect())
        .hasStackTraceContaining("Injected append compact post-commit failure")

      Assertions.assertThat(lastSnapshotId(table)).isEqualTo(snapshotBefore + 1)
      Assertions.assertThat(lastSnapshotCommand(table)).isEqualTo(CommitKind.COMPACT)
      Assertions
        .assertThat(
          table.newSnapshotReader.read.dataSplits.asScala.flatMap(_.dataFiles.asScala).size)
        .isEqualTo(5)
      // A durable snapshot does not prove the post-commit publication completed, so deferred
      // expiration is skipped and files referenced by the last published version are retained.
      // Nothing expires at all: the write-only source table does not expire on insert, and the
      // procedure's deferred expiration is the only path that could advance the earliest snapshot.
      Assertions
        .assertThat(table.snapshotManager().earliestSnapshotId())
        .isEqualTo(1L)
      checkAnswer(spark.sql("SELECT * FROM T"), (0 until 6).map(Row(_)))
    }
  }

  test(
    "Paimon Procedure: compact unaware bucket append table across batches retains files after post-commit failure with a newer append snapshot") {
    withTable("T") {
      spark.sql("""
                  |CREATE TABLE T (id INT)
                  |TBLPROPERTIES (
                  |  'bucket'='-1',
                  |  'write-only'='true',
                  |  'compaction.min.file-num'='2',
                  |  'snapshot.num-retained.min'='1',
                  |  'snapshot.num-retained.max'='1',
                  |  'snapshot.time-retained'='0 ms')
                  |""".stripMargin)

      (0 until 6).foreach(id => spark.sql(s"INSERT INTO T VALUES ($id)"))
      val table = loadTable("T")
      val snapshotBefore = lastSnapshotId(table)
      val callback = classOf[AppendThenFailCompactCallback].getName

      assertThatThrownBy(
        () =>
          spark
            .sql("CALL sys.compact(table => 'T', options => " +
              s"'compaction.multi-batch.enabled=true,compaction.file-num-limit=2,commit.callbacks=$callback')")
            .collect())
        .hasStackTraceContaining("Injected append compact failure after another writer committed")

      Assertions.assertThat(lastSnapshotId(table)).isEqualTo(snapshotBefore + 2)
      Assertions.assertThat(lastSnapshotCommand(table)).isEqualTo(CommitKind.APPEND)
      // The callback's own writer commits with write-only=true, so it does not expire either, and
      // the failed batch marks the publication incomplete. Nothing expires in this invocation.
      Assertions
        .assertThat(table.snapshotManager().earliestSnapshotId())
        .isEqualTo(1L)
      Assertions
        .assertThat(
          table.newSnapshotReader.read.dataSplits.asScala.flatMap(_.dataFiles.asScala).size)
        .isEqualTo(6)
      checkAnswer(spark.sql("SELECT * FROM T"), (0 until 6).map(Row(_)) :+ Row(999))
    }
  }

  test(
    "Paimon Procedure: compact unaware bucket append table retains files after a later checked callback failure") {
    withTable("T") {
      spark.sql("""
                  |CREATE TABLE T (id INT)
                  |TBLPROPERTIES (
                  |  'bucket'='-1',
                  |  'write-only'='true',
                  |  'compaction.min.file-num'='2',
                  |  'snapshot.num-retained.min'='1',
                  |  'snapshot.num-retained.max'='1',
                  |  'snapshot.time-retained'='0 ms')
                  |""".stripMargin)
      (0 until 6).foreach(id => spark.sql(s"INSERT INTO T VALUES ($id)"))
      val table = loadTable("T")
      CheckedAppendCompactFailure.paths = Seq.empty
      val callback = classOf[CheckedAppendCompactFailureCallback].getName

      assertThatThrownBy(
        () =>
          spark
            .sql("CALL sys.compact(table => 'T', options => " +
              s"'compaction.multi-batch.enabled=true,compaction.file-num-limit=2,commit.callbacks=$callback')")
            .collect())
        .hasStackTraceContaining("Injected checked append compact callback failure")

      Assertions.assertThat(lastSnapshotId(table)).isEqualTo(8L)
      Assertions.assertThat(table.snapshotManager().earliestSnapshotId()).isEqualTo(1L)
      Assertions.assertThat(CheckedAppendCompactFailure.paths.size).isEqualTo(5)
      Assertions.assertThat(CheckedAppendCompactFailure.paths.forall(table.fileIO().exists)).isTrue
      checkAnswer(spark.sql("SELECT * FROM T"), (0 until 6).map(Row(_)))
    }
  }

  test(
    "Paimon Procedure: compact unaware bucket append table across batches with partition filter") {
    withTable("T") {
      spark.sql("""
                  |CREATE TABLE T (id INT, pt STRING)
                  |TBLPROPERTIES ('bucket'='-1', 'write-only'='true', 'compaction.min.file-num'='2')
                  |PARTITIONED BY (pt)
                  |""".stripMargin)

      (0 until 6).foreach(id => spark.sql(s"INSERT INTO T VALUES ($id, 'p1'), ($id, 'p2')"))
      val table = loadTable("T")

      spark.sql(
        "CALL sys.compact(table => 'T', partitions => 'pt=\"p1\"', " +
          "options => 'compaction.multi-batch.enabled=true,compaction.file-num-limit=2')")

      val filesByPartition = partitionFileCounts(table)
      Assertions.assertThat(filesByPartition("p1")).isEqualTo(3)
      Assertions.assertThat(filesByPartition("p2")).isEqualTo(6)
      checkAnswer(
        spark.sql("SELECT * FROM T"),
        (0 until 6).flatMap(id => Seq(Row(id, "p1"), Row(id, "p2"))))
    }
  }

  test(
    "Paimon Procedure: compact unaware bucket append table across batches preserves deletion vectors") {
    withTable("T") {
      spark.sql("""
                  |CREATE TABLE T (id INT, pt STRING)
                  |TBLPROPERTIES (
                  |  'bucket'='-1',
                  |  'write-only'='true',
                  |  'deletion-vectors.enabled'='true',
                  |  'compaction.min.file-num'='2')
                  |PARTITIONED BY (pt)
                  |""".stripMargin)

      (0 until 6).foreach {
        id =>
          spark.sql(
            "INSERT INTO T SELECT /*+ REPARTITION(1) */ * FROM VALUES " +
              s"(${id * 2}, 'p0'), (${id * 2 + 1}, 'p0') AS S(id, pt)")
      }
      spark.sql(
        "INSERT INTO T SELECT /*+ REPARTITION(1) */ * " +
          "FROM VALUES (12, 'p1'), (13, 'p1') AS S(id, pt)")
      spark.sql("DELETE FROM T WHERE id % 2 = 0")

      val table = loadTable("T")
      Assertions.assertThat(partitionFileCounts(table)("p0")).isEqualTo(6)
      Assertions.assertThat(deletionVectorIndexFileCount(table)).isPositive()

      spark.sql(
        "CALL sys.compact(table => 'T', partitions => 'pt=\"p0\"', " +
          "options => 'compaction.multi-batch.enabled=true,compaction.file-num-limit=2')")

      val filesByPartition = partitionFileCounts(table)
      Assertions.assertThat(filesByPartition("p0")).isEqualTo(3)
      Assertions.assertThat(filesByPartition("p1")).isEqualTo(1)
      Assertions.assertThat(deletionVectorIndexFileCount(table)).isPositive()
      checkAnswer(
        spark.sql("SELECT * FROM T"),
        (0 until 6).map(id => Row(id * 2 + 1, "p0")) :+ Row(13, "p1"))
    }
  }

  test("Paimon Procedure: compact unaware bucket append table with many small files") {
    spark.sql(s"""
                 |CREATE TABLE T (id INT, value STRING, pt STRING)
                 |TBLPROPERTIES ('bucket'='-1', 'write-only'='true')
                 |PARTITIONED BY (pt)
                 |""".stripMargin)

    val table = loadTable("T")

    val count = 100
    for (i <- 0 until count) {
      spark.sql(s"INSERT INTO T VALUES ($i, 'a', 'p${i % 2}')")
    }

    spark.sql(s"CALL sys.compact(table => 'T')")
    Assertions.assertThat(lastSnapshotCommand(table).equals(CommitKind.COMPACT)).isTrue
    checkAnswer(spark.sql(s"SELECT COUNT(*) FROM T"), Row(count) :: Nil)
  }

  test("Paimon Procedure: compact with wrong usage") {
    spark.sql(s"""
                 |CREATE TABLE T (id INT, value STRING, pt STRING)
                 |TBLPROPERTIES ('bucket'='-1', 'write-only'='true')
                 |PARTITIONED BY (pt)
                 |""".stripMargin)

    assert(intercept[IllegalArgumentException] {
      spark.sql(
        "CALL sys.compact(table => 'T', partitions => 'pt = \"p1\"', where => 'pt = \"p1\"')")
    }.getMessage.contains("partitions and where cannot be used together"))

    assert(intercept[IllegalArgumentException] {
      spark.sql("CALL sys.compact(table => 'T', partitions => 'id = 1')")
    }.getMessage.contains("Partition keys [id] are invalid"))

    assert(intercept[IllegalArgumentException] {
      spark.sql("CALL sys.compact(table => 'T', where => 'id > 1 AND pt = \"p1\"')")
    }.getMessage.contains("Only partition predicate is supported"))

    assert(intercept[IllegalArgumentException] {
      spark.sql("CALL sys.compact(table => 'T', order_strategy => 'sort', order_by => 'pt')")
    }.getMessage.contains("order_by should not contain partition cols"))

    assert(intercept[IllegalArgumentException] {
      spark.sql(
        "CALL sys.compact(table => 'T', order_strategy => 'sort', order_by => 'id', partition_idle_time =>'5s')")
    }.getMessage.contains("sort compact do not support 'partition_idle_time'"))
  }

  test("Paimon Procedure: compact with where") {
    spark.sql(
      s"""
         |CREATE TABLE T (id INT, value STRING, dt STRING, hh INT)
         |TBLPROPERTIES ('bucket'='1', 'bucket-key'='id', 'write-only'='true', 'compaction.min.file-num'='1')
         |PARTITIONED BY (dt, hh)
         |""".stripMargin)

    val table = loadTable("T")
    val fileIO = table.fileIO()

    spark.sql(s"INSERT INTO T VALUES (1, '1', '2024-01-01', 0), (2, '2', '2024-01-01', 1)")
    spark.sql(s"INSERT INTO T VALUES (3, '3', '2024-01-01', 0), (4, '4', '2024-01-01', 1)")
    spark.sql(s"INSERT INTO T VALUES (5, '5', '2024-01-02', 0), (6, '6', '2024-01-02', 1)")
    spark.sql(s"INSERT INTO T VALUES (7, '7', '2024-01-02', 0), (8, '8', '2024-01-02', 1)")

    spark.sql("CALL sys.compact(table => 'T', where => 'dt = \"2024-01-01\" and hh >= 1')")
    Assertions.assertThat(lastSnapshotCommand(table).equals(CommitKind.COMPACT)).isTrue
    Assertions
      .assertThat(
        fileIO.listStatus(new Path(table.location(), "dt=2024-01-01/hh=0/bucket-0")).length)
      .isEqualTo(2)
    Assertions
      .assertThat(
        fileIO.listStatus(new Path(table.location(), "dt=2024-01-01/hh=1/bucket-0")).length)
      .isEqualTo(3)
    Assertions
      .assertThat(
        fileIO.listStatus(new Path(table.location(), "dt=2024-01-02/hh=0/bucket-0")).length)
      .isEqualTo(2)
    Assertions
      .assertThat(
        fileIO.listStatus(new Path(table.location(), "dt=2024-01-02/hh=1/bucket-0")).length)
      .isEqualTo(2)
  }

  test("Paimon test: toWhere method in CompactProcedure") {
    val conditions = "f0=0,f1=0,f2=0;f0=1,f1=1,f2=1;f0=1,f1=2,f2=2;f3=3"

    val where = SparkProcedureUtils.toWhere(conditions)
    val whereExpected =
      "(f0=0 AND f1=0 AND f2=0) OR (f0=1 AND f1=1 AND f2=1) OR (f0=1 AND f1=2 AND f2=2) OR (f3=3)"

    Assertions.assertThat(where).isEqualTo(whereExpected)
  }

  test("Paimon Procedure: compact unaware bucket append table with option") {
    spark.sql(s"""
                 |CREATE TABLE T (id INT, value STRING, pt STRING)
                 |TBLPROPERTIES ('bucket'='-1', 'write-only'='true')
                 |PARTITIONED BY (pt)
                 |""".stripMargin)

    val table = loadTable("T")

    spark.sql(s"INSERT INTO T VALUES (1, 'a', 'p1'), (2, 'b', 'p2')")
    spark.sql(s"INSERT INTO T VALUES (3, 'c', 'p1'), (4, 'd', 'p2')")
    spark.sql(s"INSERT INTO T VALUES (5, 'e', 'p1'), (6, 'f', 'p2')")

    spark.sql(
      "CALL sys.compact(table => 'T', partitions => 'pt=\"p1\"', options => 'compaction.min.file-num=2')")
    Assertions.assertThat(lastSnapshotCommand(table).equals(CommitKind.COMPACT)).isTrue
    Assertions.assertThat(lastSnapshotId(table)).isEqualTo(4)

    spark.sql("CALL sys.compact(table => 'T', options => 'compaction.min.file-num=2')")
    Assertions.assertThat(lastSnapshotCommand(table).equals(CommitKind.COMPACT)).isTrue
    Assertions.assertThat(lastSnapshotId(table)).isEqualTo(5)

    // compact condition no longer met
    spark.sql(s"CALL sys.compact(table => 'T')")
    Assertions.assertThat(lastSnapshotId(table)).isEqualTo(5)

    checkAnswer(
      spark.sql(s"SELECT * FROM T ORDER BY id"),
      Row(1, "a", "p1") :: Row(2, "b", "p2") :: Row(3, "c", "p1") :: Row(4, "d", "p2") ::
        Row(5, "e", "p1") :: Row(6, "f", "p2") :: Nil)
  }

  test("Paimon Procedure: compact skips expired partitions for aware bucket table") {
    Seq(1, -1).foreach {
      bucket =>
        withClue(s"bucket=$bucket") {
          withTable("T") {
            createPartitionExpireTable(bucket, "values-time", endInputCheck = false)
            val table = loadTable("T")
            val (expiredDt, activeDt) = writeExpiredAndActivePartitions()

            spark.sql(
              "CALL sys.compact(table => 'T', " +
                "options => 'compaction.skip-expired-partitions=true')")

            Assertions.assertThat(lastSnapshotCommand(table)).isEqualTo(CommitKind.COMPACT)
            val fileCounts = partitionFileCounts(table)
            Assertions.assertThat(fileCounts(expiredDt)).isEqualTo(2)
            Assertions.assertThat(fileCounts(activeDt)).isEqualTo(1)
          }
        }
    }
  }

  test("Paimon Procedure: compact does not skip expired partitions by default") {
    withTable("T") {
      createPartitionExpireTable(1, "values-time", endInputCheck = false)
      val table = loadTable("T")
      val (expiredDt, activeDt) = writeExpiredAndActivePartitions()

      spark.sql("CALL sys.compact(table => 'T')")

      val fileCounts = partitionFileCounts(table)
      Assertions.assertThat(fileCounts(expiredDt)).isEqualTo(1)
      Assertions.assertThat(fileCounts(activeDt)).isEqualTo(1)
    }
  }

  test("Paimon Procedure: compact skip expired partitions ignores update-time strategy") {
    withTable("T") {
      createPartitionExpireTable(1, "update-time", endInputCheck = false)
      val table = loadTable("T")
      val (expiredDt, activeDt) = writeExpiredAndActivePartitions()

      spark.sql(
        "CALL sys.compact(table => 'T', " +
          "options => 'compaction.skip-expired-partitions=true')")

      val fileCounts = partitionFileCounts(table)
      Assertions.assertThat(fileCounts(expiredDt)).isEqualTo(1)
      Assertions.assertThat(fileCounts(activeDt)).isEqualTo(1)
    }
  }

  test("Paimon Procedure: compact end input still expires skipped partitions") {
    withTable("T") {
      createPartitionExpireTable(1, "values-time", endInputCheck = false)
      val table = loadTable("T")
      val (_, activeDt) = writeExpiredAndActivePartitions()

      spark.sql(
        "ALTER TABLE T SET TBLPROPERTIES (" +
          "'end-input.check-partition-expire'='true')")

      spark.sql(
        "CALL sys.compact(table => 'T', " +
          "options => 'compaction.skip-expired-partitions=true')")

      val fileCounts = partitionFileCounts(table)
      Assertions.assertThat(fileCounts.asJava).containsOnlyKeys(activeDt)
      Assertions.assertThat(fileCounts(activeDt)).isEqualTo(1)
    }
  }

  private def createPartitionExpireTable(
      bucket: Int,
      expirationStrategy: String,
      endInputCheck: Boolean): Unit = {
    val dynamicBucketOption =
      if (bucket == -1) ", 'dynamic-bucket.initial-buckets'='1'" else ""
    spark.sql(s"""
                 |CREATE TABLE T (id INT, value STRING, dt STRING)
                 |TBLPROPERTIES (
                 |  'primary-key'='id, dt',
                 |  'bucket'='$bucket',
                 |  'write-only'='true',
                 |  'partition.expiration-time'='7 d',
                 |  'partition.expiration-strategy'='$expirationStrategy',
                 |  'partition.timestamp-formatter'='yyyyMMdd',
                 |  'partition.expiration-check-interval'='999 d',
                 |  'end-input.check-partition-expire'='$endInputCheck'
                 |  $dynamicBucketOption)
                 |PARTITIONED BY (dt)
                 |""".stripMargin)
  }

  private def writeExpiredAndActivePartitions(): (String, String) = {
    val formatter = DateTimeFormatter.ofPattern("yyyyMMdd")
    val expiredDt = LocalDate.now.minusDays(30).format(formatter)
    val activeDt = LocalDate.now.format(formatter)
    spark.sql(s"INSERT INTO T VALUES (1, 'old', '$expiredDt'), (1, 'new', '$activeDt')")
    spark.sql(s"INSERT INTO T VALUES (2, 'old', '$expiredDt'), (2, 'new', '$activeDt')")
    (expiredDt, activeDt)
  }

  private def partitionFileCounts(table: FileStoreTable): Map[String, Int] = {
    table.newSnapshotReader.read.dataSplits.asScala
      .groupBy(_.partition().getString(0).toString)
      .map {
        case (partition, splits) =>
          partition -> splits.map(_.dataFiles().size()).sum
      }
  }

  test("Paimon Procedure: compact with partition_idle_time for pk table") {
    Seq(1, -1).foreach(
      bucket => {
        withTable("T") {
          val dynamicBucketArgs = if (bucket == -1) " ,'dynamic-bucket.initial-buckets'='1'" else ""
          spark.sql(
            s"""
               |CREATE TABLE T (id INT, value STRING, dt STRING, hh INT)
               |TBLPROPERTIES ('primary-key'='id, dt, hh', 'bucket'='$bucket', 'write-only'='true'$dynamicBucketArgs)
               |PARTITIONED BY (dt, hh)
               |""".stripMargin)

          val table = loadTable("T")

          spark.sql(s"INSERT INTO T VALUES (1, '1', '2024-01-01', 0), (2, '2', '2024-01-01', 1)")
          spark.sql(s"INSERT INTO T VALUES (5, '5', '2024-01-02', 0), (6, '6', '2024-01-02', 1)")
          spark.sql(s"INSERT INTO T VALUES (3, '3', '2024-01-01', 0), (4, '4', '2024-01-01', 1)")
          spark.sql(s"INSERT INTO T VALUES (7, '7', '2024-01-02', 0), (8, '8', '2024-01-02', 1)")

          Thread.sleep(10000);
          spark.sql(s"INSERT INTO T VALUES (9, '9', '2024-01-01', 0), (10, '10', '2024-01-02', 0)")

          spark.sql("CALL sys.compact(table => 'T', partition_idle_time => '10s')")
          val dataSplits = table.newSnapshotReader.read.dataSplits.asScala.toList
          Assertions
            .assertThat(dataSplits.size)
            .isEqualTo(4)
          Assertions.assertThat(lastSnapshotCommand(table).equals(CommitKind.COMPACT)).isTrue
          for (dataSplit: DataSplit <- dataSplits) {
            if (dataSplit.partition().getInt(1) == 0) {
              Assertions
                .assertThat(dataSplit.dataFiles().size())
                .isEqualTo(3)
            } else {
              Assertions
                .assertThat(dataSplit.dataFiles().size())
                .isEqualTo(1)
            }
          }
        }
      })

  }

  test("Paimon Procedure: compact with partition_idle_time for unaware bucket append table") {
    spark.sql(s"""
                 |CREATE TABLE T (id INT, value STRING, dt STRING, hh INT)
                 |TBLPROPERTIES ('bucket'='-1', 'write-only'='true', 'compaction.min.file-num'='2')
                 |PARTITIONED BY (dt, hh)
                 |""".stripMargin)

    val table = loadTable("T")

    spark.sql(s"INSERT INTO T VALUES (1, '1', '2024-01-01', 0), (2, '2', '2024-01-01', 1)")
    spark.sql(s"INSERT INTO T VALUES (5, '5', '2024-01-02', 0), (6, '6', '2024-01-02', 1)")
    spark.sql(s"INSERT INTO T VALUES (3, '3', '2024-01-01', 0), (4, '4', '2024-01-01', 1)")
    spark.sql(s"INSERT INTO T VALUES (7, '7', '2024-01-02', 0), (8, '8', '2024-01-02', 1)")

    Thread.sleep(10000);
    spark.sql(s"INSERT INTO T VALUES (9, '9', '2024-01-01', 0), (10, '10', '2024-01-02', 0)")

    spark.sql(
      "CALL sys.compact(table => 'T', partition_idle_time => '10s', " +
        "options => 'compaction.multi-batch.enabled=true,compaction.file-num-limit=1')")
    val dataSplits = table.newSnapshotReader.read.dataSplits.asScala.toList
    Assertions
      .assertThat(dataSplits.size)
      .isEqualTo(4)
    Assertions.assertThat(lastSnapshotCommand(table).equals(CommitKind.COMPACT)).isTrue
    for (dataSplit: DataSplit <- dataSplits) {
      if (dataSplit.partition().getInt(1) == 0) {
        Assertions
          .assertThat(dataSplit.dataFiles().size())
          .isEqualTo(3)
      } else {
        Assertions
          .assertThat(dataSplit.dataFiles().size())
          .isEqualTo(1)
      }
    }
  }

  test("Paimon Procedure: test aware-bucket compaction read parallelism") {
    spark.sql(s"""
                 |CREATE TABLE T (id INT, value STRING)
                 |TBLPROPERTIES ('primary-key'='id', 'bucket'='3', 'write-only'='true')
                 |""".stripMargin)

    val table = loadTable("T")
    for (i <- 1 to 10) {
      sql(s"INSERT INTO T VALUES ($i, '$i')")
    }
    assertResult(10)(table.snapshotManager().snapshotCount())

    val buckets = table.newSnapshotReader().bucketEntries().asScala.map(_.bucket()).distinct.size
    assertResult(3)(buckets)

    val taskBuffer = scala.collection.mutable.ListBuffer.empty[Int]
    val listener = new SparkListener {
      override def onStageSubmitted(stageSubmitted: SparkListenerStageSubmitted): Unit = {
        taskBuffer += stageSubmitted.stageInfo.numTasks
      }
    }

    try {
      spark.sparkContext.addSparkListener(listener)

      // spark.default.parallelism cannot be change in spark session
      // sparkParallelism is 2, bucket is 3, use 2 as the read parallelism
      spark.conf.set("spark.sql.shuffle.partitions", 2)
      spark.sql("CALL sys.compact(table => 'T')")

      // sparkParallelism is 5, bucket is 3, use 3 as the read parallelism
      spark.conf.set("spark.sql.shuffle.partitions", 5)
      spark.sql("CALL sys.compact(table => 'T')")

      assertResult(Seq(2, 3))(taskBuffer)
    } finally {
      spark.sparkContext.removeSparkListener(listener)
    }
  }

  test("Paimon Procedure: test unaware-bucket compaction read parallelism") {
    spark.sql(s"""
                 |CREATE TABLE T (id INT, value STRING)
                 |TBLPROPERTIES ('bucket'='-1', 'write-only'='true')
                 |""".stripMargin)

    val table = loadTable("T")
    for (i <- 1 to 12) {
      sql(s"INSERT INTO T VALUES ($i, '$i')")
    }
    assertResult(12)(table.snapshotManager().snapshotCount())

    val buckets = table.newSnapshotReader().bucketEntries().asScala.map(_.bucket()).distinct.size
    // only has bucket-0
    assertResult(1)(buckets)

    val taskBuffer = scala.collection.mutable.ListBuffer.empty[Int]
    val listener = new SparkListener {
      override def onStageSubmitted(stageSubmitted: SparkListenerStageSubmitted): Unit = {
        taskBuffer += stageSubmitted.stageInfo.numTasks
      }
    }

    try {
      spark.sparkContext.addSparkListener(listener)

      // spark.default.parallelism cannot be change in spark session
      // sparkParallelism is 2, task groups is 6, use 2 as the read parallelism
      spark.conf.set("spark.sql.shuffle.partitions", 2)
      spark.sql(
        "CALL sys.compact(table => 'T', options => 'source.split.open-file-cost=3200M, compaction.min.file-num=2')")

      // sparkParallelism is 5, task groups is 1, use 1 as the read parallelism
      spark.conf.set("spark.sql.shuffle.partitions", 5)
      spark.sql(
        "CALL sys.compact(table => 'T', options => 'source.split.open-file-cost=3200M, compaction.min.file-num=2')")

      assertResult(Seq(2, 3))(taskBuffer)
    } finally {
      spark.sparkContext.removeSparkListener(listener)
    }
  }

  test("Paimon Procedure: type cast in where") {
    withTable("t") {
      sql("""
            |CREATE TABLE t (id INT, value STRING, day_part LONG)
            |TBLPROPERTIES ('compaction.min.file-num'='2')
            |PARTITIONED BY (day_part)
            |""".stripMargin)
      sql("INSERT INTO t VALUES (1, 'a', 20250810)")
      sql("INSERT INTO t VALUES (2, 'b', 20250810)")
      sql("INSERT INTO t VALUES (3, 'c', 20250811)")

      sql("CALL sys.compact(table => 't', where => 'day_part < 20250811 and day_part > 20250809')")
      val table = loadTable("t")
      assert(table.snapshotManager().latestSnapshot().commitKind().equals(CommitKind.COMPACT))
    }
  }

  test("Paimon Procedure: cluster for unpartitioned table") {
    failAfter(streamingTimeout) {
      withTempDir {
        checkpointDir =>
          spark.sql(
            s"""
               |CREATE TABLE T (a INT, b INT, c STRING)
               |TBLPROPERTIES ('bucket'='-1','num-levels'='6', 'num-sorted-run.compaction-trigger'='2', 'clustering.columns'='a,b', 'clustering.strategy'='zorder', 'clustering.incremental' = 'true')
               |""".stripMargin)
          val location = loadTable("T").location().toString

          val inputData = MemoryStream[(Int, Int, String)]
          val stream = inputData
            .toDS()
            .toDF("a", "b", "c")
            .writeStream
            .option("checkpointLocation", checkpointDir.getCanonicalPath)
            .foreachBatch {
              (batch: Dataset[Row], _: Long) =>
                batch.write.format("paimon").mode("append").save(location)
            }
            .start()

          val query = () => spark.sql("SELECT * FROM T")

          try {
            val random = new Random()
            val randomStr = random.nextString(40)
            // first write
            inputData.addData((0, 0, randomStr))
            inputData.addData((0, 1, randomStr))
            inputData.addData((0, 2, randomStr))
            inputData.addData((1, 0, randomStr))
            inputData.addData((1, 1, randomStr))
            inputData.addData((1, 2, randomStr))
            inputData.addData((2, 0, randomStr))
            inputData.addData((2, 1, randomStr))
            inputData.addData((2, 2, randomStr))
            stream.processAllAvailable()

            val result = new util.ArrayList[Row]()
            for (a <- 0 until 3) {
              for (b <- 0 until 3) {
                result.add(Row(a, b, randomStr))
              }
            }
            Assertions.assertThat(query().collect()).containsExactlyElementsOf(result)

            // first cluster, the outputLevel should be 5
            checkAnswer(spark.sql("CALL paimon.sys.compact(table => 'T')"), Row(true) :: Nil)

            // first cluster result
            val result2 = new util.ArrayList[Row]()
            result2.add(0, Row(0, 0, randomStr))
            result2.add(1, Row(0, 1, randomStr))
            result2.add(2, Row(1, 0, randomStr))
            result2.add(3, Row(1, 1, randomStr))
            result2.add(4, Row(0, 2, randomStr))
            result2.add(5, Row(1, 2, randomStr))
            result2.add(6, Row(2, 0, randomStr))
            result2.add(7, Row(2, 1, randomStr))
            result2.add(8, Row(2, 2, randomStr))

            Assertions.assertThat(query().collect()).containsExactlyElementsOf(result2)

            var clusteredTable = loadTable("T")
            checkSnapshot(clusteredTable)
            var dataSplits = clusteredTable.newSnapshotReader().read().dataSplits()
            Assertions.assertThat(dataSplits.size()).isEqualTo(1)
            Assertions.assertThat(dataSplits.get(0).dataFiles().size()).isEqualTo(1)
            Assertions.assertThat(dataSplits.get(0).dataFiles().get(0).level()).isEqualTo(5)

            // second write
            inputData.addData((0, 3, null), (1, 3, null), (2, 3, null))
            inputData.addData((3, 0, null), (3, 1, null), (3, 2, null), (3, 3, null))
            stream.processAllAvailable()

            val result3 = new util.ArrayList[Row]()
            result3.addAll(result2)
            for (a <- 0 until 3) {
              result3.add(Row(a, 3, null))
            }
            for (b <- 0 until 4) {
              result3.add(Row(3, b, null))
            }

            Assertions.assertThat(query().collect()).containsExactlyElementsOf(result3)

            // second cluster, the outputLevel should be 4
            checkAnswer(spark.sql("CALL paimon.sys.compact(table => 'T')"), Row(true) :: Nil)
            // second cluster result, level-5 and level-4 are individually ordered
            val result4 = new util.ArrayList[Row]()
            result4.addAll(result2)
            result4.add(Row(0, 3, null))
            result4.add(Row(1, 3, null))
            result4.add(Row(3, 0, null))
            result4.add(Row(3, 1, null))
            result4.add(Row(2, 3, null))
            result4.add(Row(3, 2, null))
            result4.add(Row(3, 3, null))
            Assertions.assertThat(query().collect()).containsExactlyElementsOf(result4)

            clusteredTable = loadTable("T")
            checkSnapshot(clusteredTable)
            dataSplits = clusteredTable.newSnapshotReader().read().dataSplits()
            Assertions.assertThat(dataSplits.size()).isEqualTo(1)
            Assertions.assertThat(dataSplits.get(0).dataFiles().size()).isEqualTo(2)
            Assertions.assertThat(dataSplits.get(0).dataFiles().get(0).level()).isEqualTo(5)
            Assertions.assertThat(dataSplits.get(0).dataFiles().get(1).level()).isEqualTo(4)

            // full cluster
            checkAnswer(
              spark.sql("CALL paimon.sys.compact(table => 'T', compact_strategy => 'full')"),
              Row(true) :: Nil)
            val result5 = new util.ArrayList[Row]()
            result5.add(Row(0, 0, randomStr))
            result5.add(Row(0, 1, randomStr))
            result5.add(Row(1, 0, randomStr))
            result5.add(Row(1, 1, randomStr))
            result5.add(Row(0, 2, randomStr))
            result5.add(Row(0, 3, null))
            result5.add(Row(1, 2, randomStr))
            result5.add(Row(1, 3, null))
            result5.add(Row(2, 0, randomStr))
            result5.add(Row(2, 1, randomStr))
            result5.add(Row(3, 0, null))
            result5.add(Row(3, 1, null))
            result5.add(Row(2, 2, randomStr))
            result5.add(Row(2, 3, null))
            result5.add(Row(3, 2, null))
            result5.add(Row(3, 3, null))
            Assertions.assertThat(query().collect()).containsExactlyElementsOf(result5)

            clusteredTable = loadTable("T")
            checkSnapshot(clusteredTable)
            dataSplits = clusteredTable.newSnapshotReader().read().dataSplits()
            Assertions.assertThat(dataSplits.size()).isEqualTo(1)
            Assertions.assertThat(dataSplits.get(0).dataFiles().size()).isEqualTo(1)
            Assertions.assertThat(dataSplits.get(0).dataFiles().get(0).level()).isEqualTo(5)

          } finally {
            stream.stop()
          }
      }
    }
  }

  test("Paimon Procedure: cluster for partitioned table") {
    failAfter(streamingTimeout) {
      withTempDir {
        checkpointDir =>
          spark.sql(
            s"""
               |CREATE TABLE T (a INT, b INT, c STRING, pt INT)
               |PARTITIONED BY (pt)
               |TBLPROPERTIES ('bucket'='-1', 'num-levels'='6', 'num-sorted-run.compaction-trigger'='2', 'clustering.columns'='a,b', 'clustering.strategy'='zorder', 'clustering.incremental' = 'true')
               |""".stripMargin)
          val location = loadTable("T").location().toString

          val inputData = MemoryStream[(Int, Int, String, Int)]
          val stream = inputData
            .toDS()
            .toDF("a", "b", "c", "pt")
            .writeStream
            .option("checkpointLocation", checkpointDir.getCanonicalPath)
            .foreachBatch {
              (batch: Dataset[Row], _: Long) =>
                batch.write.format("paimon").mode("append").save(location)
            }
            .start()

          val query = () => spark.sql("SELECT * FROM T ORDER BY pt")

          try {
            val random = new Random()
            val randomStr = random.nextString(50)
            // first write
            for (pt <- 0 until 2) {
              val c = if (pt == 0) randomStr else null
              inputData.addData((0, 0, c, pt))
              inputData.addData((0, 1, c, pt))
              inputData.addData((0, 2, c, pt))
              inputData.addData((1, 0, c, pt))
              inputData.addData((1, 1, c, pt))
              inputData.addData((1, 2, c, pt))
              inputData.addData((2, 0, c, pt))
              inputData.addData((2, 1, c, pt))
              inputData.addData((2, 2, c, pt))
            }
            stream.processAllAvailable()

            val result = new util.ArrayList[Row]()
            for (pt <- 0 until 2) {
              for (a <- 0 until 3) {
                for (b <- 0 until 3) {
                  val c = if (pt == 0) randomStr else null
                  result.add(Row(a, b, c, pt))
                }
              }
            }
            Assertions.assertThat(query().collect()).containsExactlyElementsOf(result)

            // first cluster, the outputLevel should be 5
            checkAnswer(spark.sql("CALL paimon.sys.compact(table => 'T')"), Row(true) :: Nil)

            // first cluster result
            val result2 = new util.ArrayList[Row]()
            for (pt <- 0 until 2) {
              val c = if (pt == 0) randomStr else null
              result2.add(Row(0, 0, c, pt))
              result2.add(Row(0, 1, c, pt))
              result2.add(Row(1, 0, c, pt))
              result2.add(Row(1, 1, c, pt))
              result2.add(Row(0, 2, c, pt))
              result2.add(Row(1, 2, c, pt))
              result2.add(Row(2, 0, c, pt))
              result2.add(Row(2, 1, c, pt))
              result2.add(Row(2, 2, c, pt))
            }

            Assertions.assertThat(query().collect()).containsExactlyElementsOf(result2)

            var clusteredTable = loadTable("T")
            checkSnapshot(clusteredTable)
            var dataSplits = clusteredTable.newSnapshotReader().read().dataSplits()
            Assertions.assertThat(dataSplits.size()).isEqualTo(2)
            dataSplits.forEach(
              dataSplit => {
                Assertions.assertThat(dataSplit.dataFiles().size()).isEqualTo(1)
                Assertions.assertThat(dataSplit.dataFiles().get(0).level()).isEqualTo(5)
              })

            // second write
            for (pt <- 0 until 2) {
              inputData.addData((0, 3, null, pt), (1, 3, null, pt), (2, 3, null, pt))
              inputData.addData(
                (3, 0, null, pt),
                (3, 1, null, pt),
                (3, 2, null, pt),
                (3, 3, null, pt))
            }
            stream.processAllAvailable()

            val result3 = new util.ArrayList[Row]()
            for (pt <- 0 until 2) {
              val c = if (pt == 0) randomStr else null
              result3.add(Row(0, 0, c, pt))
              result3.add(Row(0, 1, c, pt))
              result3.add(Row(1, 0, c, pt))
              result3.add(Row(1, 1, c, pt))
              result3.add(Row(0, 2, c, pt))
              result3.add(Row(1, 2, c, pt))
              result3.add(Row(2, 0, c, pt))
              result3.add(Row(2, 1, c, pt))
              result3.add(Row(2, 2, c, pt))
              for (a <- 0 until 3) {
                result3.add(Row(a, 3, null, pt))
              }
              for (b <- 0 until 4) {
                result3.add(Row(3, b, null, pt))
              }
            }
            Assertions.assertThat(query().collect()).containsExactlyElementsOf(result3)

            // second cluster
            checkAnswer(spark.sql("CALL paimon.sys.compact(table => 'T')"), Row(true) :: Nil)
            val result4 = new util.ArrayList[Row]()
            // for partition-0: only file in level-0 will be picked for clustering, outputLevel is 4
            result4.add(Row(0, 0, randomStr, 0))
            result4.add(Row(0, 1, randomStr, 0))
            result4.add(Row(1, 0, randomStr, 0))
            result4.add(Row(1, 1, randomStr, 0))
            result4.add(Row(0, 2, randomStr, 0))
            result4.add(Row(1, 2, randomStr, 0))
            result4.add(Row(2, 0, randomStr, 0))
            result4.add(Row(2, 1, randomStr, 0))
            result4.add(Row(2, 2, randomStr, 0))
            result4.add(Row(0, 3, null, 0))
            result4.add(Row(1, 3, null, 0))
            result4.add(Row(3, 0, null, 0))
            result4.add(Row(3, 1, null, 0))
            result4.add(Row(2, 3, null, 0))
            result4.add(Row(3, 2, null, 0))
            result4.add(Row(3, 3, null, 0))
            // for partition-1:all files will be picked for clustering, outputLevel is 5
            result4.add(Row(0, 0, null, 1))
            result4.add(Row(0, 1, null, 1))
            result4.add(Row(1, 0, null, 1))
            result4.add(Row(1, 1, null, 1))
            result4.add(Row(0, 2, null, 1))
            result4.add(Row(0, 3, null, 1))
            result4.add(Row(1, 2, null, 1))
            result4.add(Row(1, 3, null, 1))
            result4.add(Row(2, 0, null, 1))
            result4.add(Row(2, 1, null, 1))
            result4.add(Row(3, 0, null, 1))
            result4.add(Row(3, 1, null, 1))
            result4.add(Row(2, 2, null, 1))
            result4.add(Row(2, 3, null, 1))
            result4.add(Row(3, 2, null, 1))
            result4.add(Row(3, 3, null, 1))

            Assertions.assertThat(query().collect()).containsExactlyElementsOf(result4)

            clusteredTable = loadTable("T")
            checkSnapshot(clusteredTable)
            dataSplits = clusteredTable.newSnapshotReader().read().dataSplits()
            Assertions.assertThat(dataSplits.size()).isEqualTo(2)
            dataSplits.forEach(
              dataSplit => {
                if (dataSplit.partition().getInt(0) == 1) {
                  // partition-1
                  Assertions.assertThat(dataSplit.dataFiles().size()).isEqualTo(1)
                  Assertions.assertThat(dataSplit.dataFiles().get(0).level()).isEqualTo(5)
                } else {
                  // partition-0
                  Assertions.assertThat(dataSplit.dataFiles().size()).isEqualTo(2)
                  Assertions.assertThat(dataSplit.dataFiles().get(0).level()).isEqualTo(5)
                  Assertions.assertThat(dataSplit.dataFiles().get(1).level()).isEqualTo(4)
                }
              })
          } finally {
            stream.stop()
          }
      }
    }
  }

  test("Paimon Procedure: cluster for partitioned table with partition filter") {
    sql(
      """
        |CREATE TABLE T (a INT, b INT, pt INT)
        |PARTITIONED BY (pt)
        |TBLPROPERTIES (
        |  'bucket'='-1', 'num-levels'='6', 'num-sorted-run.compaction-trigger'='2',
        |  'clustering.columns'='a,b', 'clustering.strategy'='zorder', 'clustering.incremental' = 'true'
        |)
        |""".stripMargin)

    sql("INSERT INTO T VALUES (0, 0, 0), (0, 0, 1)")
    sql("INSERT INTO T VALUES (0, 1, 0), (0, 1, 1)")
    sql("INSERT INTO T VALUES (0, 2, 0), (0, 2, 1)")
    sql("INSERT INTO T VALUES (1, 0, 0), (1, 0, 1)")
    sql("INSERT INTO T VALUES (1, 1, 0), (1, 1, 1)")
    sql("INSERT INTO T VALUES (1, 2, 0), (1, 2, 1)")
    sql("INSERT INTO T VALUES (2, 0, 0), (2, 0, 1)")
    sql("INSERT INTO T VALUES (2, 1, 0), (2, 1, 1)")
    sql("INSERT INTO T VALUES (2, 2, 0), (2, 2, 1)")

    sql("CALL sys.compact(table => 'T', where => 'pt = 0')")
    checkAnswer(
      sql("select distinct partition, level from `T$files` order by partition"),
      Seq(Row("{0}", 5), Row("{1}", 0))
    )

    sql("CALL sys.compact(table => 'T', where => 'pt = 1')")
    checkAnswer(
      sql("select distinct partition, level from `T$files` order by partition"),
      Seq(Row("{0}", 5), Row("{1}", 5))
    )
  }

  test("Paimon Procedure: cluster with deletion vectors") {
    failAfter(Span(5, org.scalatest.time.Minutes)) {
      withTempDir {
        checkpointDir =>
          spark.sql(
            s"""
               |CREATE TABLE T (a INT, b INT, c STRING)
               |TBLPROPERTIES ('bucket'='-1', 'deletion-vectors.enabled'='true','num-levels'='6', 'num-sorted-run.compaction-trigger'='2', 'clustering.columns'='a,b', 'clustering.strategy'='zorder', 'clustering.incremental' = 'true')
               |""".stripMargin)
          val location = loadTable("T").location().toString

          val inputData = MemoryStream[(Int, Int, String)]
          val stream = inputData
            .toDS()
            .toDF("a", "b", "c")
            .writeStream
            .option("checkpointLocation", checkpointDir.getCanonicalPath)
            .foreachBatch {
              (batch: Dataset[Row], _: Long) =>
                batch.write.format("paimon").mode("append").save(location)
            }
            .start()

          val query = () => spark.sql("SELECT * FROM T")

          try {
            val random = new Random()
            val randomStr = random.nextString(40)
            // first write
            inputData.addData((0, 0, randomStr))
            inputData.addData((0, 1, randomStr))
            inputData.addData((0, 2, randomStr))
            inputData.addData((1, 0, randomStr))
            inputData.addData((1, 1, randomStr))
            inputData.addData((1, 2, randomStr))
            inputData.addData((2, 0, randomStr))
            inputData.addData((2, 1, randomStr))
            inputData.addData((2, 2, randomStr))
            stream.processAllAvailable()

            val result = new util.ArrayList[Row]()
            for (a <- 0 until 3) {
              for (b <- 0 until 3) {
                result.add(Row(a, b, randomStr))
              }
            }
            Assertions.assertThat(query().collect()).containsExactlyElementsOf(result)

            // first cluster, the outputLevel should be 5
            checkAnswer(spark.sql("CALL paimon.sys.compact(table => 'T')"), Row(true) :: Nil)

            // first cluster result
            val result2 = new util.ArrayList[Row]()
            result2.add(0, Row(0, 0, randomStr))
            result2.add(1, Row(0, 1, randomStr))
            result2.add(2, Row(1, 0, randomStr))
            result2.add(3, Row(1, 1, randomStr))
            result2.add(4, Row(0, 2, randomStr))
            result2.add(5, Row(1, 2, randomStr))
            result2.add(6, Row(2, 0, randomStr))
            result2.add(7, Row(2, 1, randomStr))
            result2.add(8, Row(2, 2, randomStr))

            Assertions.assertThat(query().collect()).containsExactlyElementsOf(result2)

            var clusteredTable = loadTable("T")
            checkSnapshot(clusteredTable)
            var dataSplits = clusteredTable.newSnapshotReader().read().dataSplits()
            Assertions.assertThat(dataSplits.size()).isEqualTo(1)
            Assertions.assertThat(dataSplits.get(0).dataFiles().size()).isEqualTo(1)
            Assertions.assertThat(dataSplits.get(0).dataFiles().get(0).level()).isEqualTo(5)

            // second write
            inputData.addData((0, 3, null), (1, 3, null), (2, 3, null))
            inputData.addData((3, 0, null), (3, 1, null), (3, 2, null), (3, 3, null))
            stream.processAllAvailable()

            // delete (0,0), which is in level-5 file
            spark.sql("DELETE FROM T WHERE a=0 and b=0;").collect()
            // delete (0,3), which is in level-0 file
            spark.sql("DELETE FROM T WHERE a=0 and b=3;").collect()

            val result3 = new util.ArrayList[Row]()
            result3.addAll(result2.subList(1, result2.size()))
            for (a <- 1 until 3) {
              result3.add(Row(a, 3, null))
            }
            for (b <- 0 until 4) {
              result3.add(Row(3, b, null))
            }

            Assertions.assertThat(query().collect()).containsExactlyElementsOf(result3)

            // second cluster, the outputLevel should be 4. dv index for level-0 will be updated
            // and dv index for level-5 will be retained
            checkAnswer(spark.sql("CALL paimon.sys.compact(table => 'T')"), Row(true) :: Nil)
            // second cluster result, level-5 and level-4 are individually ordered
            val result4 = new util.ArrayList[Row]()
            result4.addAll(result2.subList(1, result2.size()))
            result4.add(Row(1, 3, null))
            result4.add(Row(3, 0, null))
            result4.add(Row(3, 1, null))
            result4.add(Row(2, 3, null))
            result4.add(Row(3, 2, null))
            result4.add(Row(3, 3, null))
            Assertions.assertThat(query().collect()).containsExactlyElementsOf(result4)

            clusteredTable = loadTable("T")
            checkSnapshot(clusteredTable)
            dataSplits = clusteredTable.newSnapshotReader().read().dataSplits()
            Assertions.assertThat(dataSplits.size()).isEqualTo(1)
            Assertions.assertThat(dataSplits.get(0).dataFiles().size()).isEqualTo(2)
            Assertions.assertThat(dataSplits.get(0).dataFiles().get(0).level()).isEqualTo(5)
            Assertions.assertThat(dataSplits.get(0).deletionFiles().get().get(0)).isNotNull
            Assertions.assertThat(dataSplits.get(0).dataFiles().get(1).level()).isEqualTo(4)
            Assertions.assertThat(dataSplits.get(0).deletionFiles().get().get(1)).isNull()

            // full cluster
            checkAnswer(
              spark.sql("CALL paimon.sys.compact(table => 'T', compact_strategy => 'full')"),
              Row(true) :: Nil)
            clusteredTable = loadTable("T")
            checkSnapshot(clusteredTable)
            dataSplits = clusteredTable.newSnapshotReader().read().dataSplits()
            Assertions.assertThat(dataSplits.size()).isEqualTo(1)
            Assertions.assertThat(dataSplits.get(0).dataFiles().size()).isEqualTo(1)
            Assertions.assertThat(dataSplits.get(0).deletionFiles().get().get(0)).isNull()

          } finally {
            stream.stop()
          }
      }
    }
  }

  test("Paimon Procedure: sort compact with null values in string clustering column") {
    withTable("T") {
      spark.sql(s"""
                   |CREATE TABLE T (a STRING, b INT)
                   |TBLPROPERTIES ('bucket'='-1')
                   |""".stripMargin)

      spark.sql("INSERT INTO T VALUES (null, 1), ('abc', 2), (null, 3), ('def', 4)")
      spark.sql("INSERT INTO T VALUES ('ghi', 5), (null, 6)")

      // zorder compact with null string clustering column should not NPE
      checkAnswer(
        spark.sql(
          "CALL paimon.sys.compact(table => 'T', order_strategy => 'zorder', order_by => 'a,b')"),
        Row(true) :: Nil)

      val zorderResult = spark.sql("SELECT * FROM T").collect()
      Assertions.assertThat(zorderResult.length).isEqualTo(6)

      // hilbert compact with null string clustering column should not NPE
      spark.sql("INSERT INTO T VALUES (null, 7), ('jkl', 8)")
      checkAnswer(
        spark.sql(
          "CALL paimon.sys.compact(table => 'T', order_strategy => 'hilbert', order_by => 'a,b')"),
        Row(true) :: Nil)

      val hilbertResult = spark.sql("SELECT * FROM T").collect()
      Assertions.assertThat(hilbertResult.length).isEqualTo(8)
    }
  }

  test("Paimon Procedure: hilbert sort compact on a date column") {
    withTable("T") {
      spark.sql(s"""
                   |CREATE TABLE T (id INT, dt DATE)
                   |TBLPROPERTIES ('bucket'='-1')
                   |""".stripMargin)
      spark.sql("INSERT INTO T VALUES (1, DATE '2024-01-03'), (2, DATE '1969-12-31'), (3, null)")
      spark.sql("INSERT INTO T VALUES (4, DATE '2024-01-01')")

      withSparkSQLConf("spark.sql.ansi.enabled" -> "true") {
        checkAnswer(
          spark.sql(
            "CALL paimon.sys.compact(table => 'T', order_strategy => 'hilbert', order_by => 'dt,id')"),
          Row(true) :: Nil)
      }
      checkAnswer(
        spark.sql("SELECT * FROM T ORDER BY id"),
        Row(1, java.sql.Date.valueOf("2024-01-03")) ::
          Row(2, java.sql.Date.valueOf("1969-12-31")) ::
          Row(3, null) ::
          Row(4, java.sql.Date.valueOf("2024-01-01")) :: Nil
      )
    }
  }

  test("Paimon Procedure: hilbert sort compact keeps negative and positive doubles apart") {
    withTable("T") {
      spark.sql(s"""
                   |CREATE TABLE T (x DOUBLE, y DOUBLE)
                   |TBLPROPERTIES ('bucket'='-1')
                   |""".stripMargin)
      val values = Seq(-4.5, -3.5, -2.5, -1.5, 1.5, 2.5, 3.5, 4.5)
      val points = for (x <- values; y <- values) yield s"($x, $y)"
      spark.sql(s"INSERT INTO T VALUES ${points.mkString(", ")}")

      checkAnswer(
        spark.sql(
          "CALL paimon.sys.compact(table => 'T', order_strategy => 'hilbert', order_by => 'x,y')"),
        Row(true) :: Nil)

      // The curve visits one half of the plane before the other, so along the clustered order
      // one of the two coordinates changes sign exactly once. A key that ignores the sign puts
      // x and -x on the same point and interleaves both signs.
      val rows = spark.sql("SELECT x, y FROM T").collect()
      Assertions.assertThat(rows.length).isEqualTo(64)
      def signChanges(column: Int): Int =
        rows
          .sliding(2)
          .count(pair => (pair(0).getDouble(column) < 0) != (pair(1).getDouble(column) < 0))
      Assertions.assertThat(math.min(signChanges(0), signChanges(1))).isEqualTo(1)
    }
  }

  test("Paimon Procedure: incremental clustering with local-sort mode") {
    withTable("T") {
      spark.sql(s"""
                   |CREATE TABLE T (a INT, b INT, c STRING)
                   |TBLPROPERTIES (
                   |  'bucket'='-1',
                   |  'num-levels'='4',
                   |  'num-sorted-run.compaction-trigger'='2',
                   |  'clustering.columns'='a',
                   |  'clustering.incremental'='true',
                   |  'clustering.incremental.mode'='local-sort'
                   |)
                   |""".stripMargin)

      // Insert data in multiple batches to create multiple files
      spark.sql("INSERT INTO T VALUES (5, 1, 'a')")
      spark.sql("INSERT INTO T VALUES (3, 2, 'b')")
      spark.sql("INSERT INTO T VALUES (1, 3, 'c')")
      spark.sql("INSERT INTO T VALUES (2, 3, 'd')")
      spark.sql(
        "INSERT INTO T SELECT /*+ COALESCE(1) */ col1, col2, col3 FROM VALUES (8, 3, 'e'), (1, 4, 'f'), (2, 5, 'g') AS t(col1, col2, col3);")

      checkAnswer(
        spark.sql("SELECT a, b, c FROM T"),
        Seq(
          Row(5, 1, "a"),
          Row(3, 2, "b"),
          Row(1, 3, "c"),
          Row(2, 3, "d"),
          Row(8, 3, "e"),
          Row(1, 4, "f"),
          Row(2, 5, "g"))
      )

      val filesBeforeCompact = spark.sql("SELECT count(*) FROM `T$files`").collect()(0).getLong(0)
      Assertions.assertThat(filesBeforeCompact).isEqualTo(5)

      // Run compaction to trigger incremental clustering
      checkAnswer(spark.sql("CALL sys.compact(table => 'T')"), Row(true) :: Nil)

      // Verify data integrity
      checkAnswer(
        spark.sql("SELECT a, b, c FROM T"),
        Seq(
          Row(5, 1, "a"),
          Row(3, 2, "b"),
          Row(1, 3, "c"),
          Row(2, 3, "d"),
          Row(1, 4, "f"),
          Row(2, 5, "g"),
          Row(8, 3, "e"))
      )

      // Verify files are clustered (level >= 1)
      val files = spark.sql("SELECT level FROM `T$files`").collect()
      files.foreach(row => Assertions.assertThat(row.getInt(0)).isGreaterThanOrEqualTo(1))
      val filesAfterCompact = spark.sql("SELECT count(*) FROM `T$files`").collect()(0).getLong(0)
      Assertions.assertThat(filesAfterCompact).isLessThanOrEqualTo(filesBeforeCompact)

      // Verify local-sort effect: within each file, rows are physically sorted by column 'a'.
      // file_path in T$files is an absolute path (bucketPath + "/" + fileName), so we can
      // read each file directly as parquet (bypassing Paimon's scan) to check physical row order.
      val fileRows =
        spark.sql("SELECT file_path, record_count FROM `T$files`").collect()
      fileRows.foreach {
        row =>
          val filePath = row.getString(0)
          val recordCount = row.getLong(1)
          if (recordCount > 1) {
            // For multi-row files, verify rows are physically sorted by 'a'
            val aValues =
              spark.read.format("parquet").load(filePath).select("a").collect().map(_.getInt(0))
            for (i <- 1 until aValues.length) {
              Assertions
                .assertThat(aValues(i))
                .as(
                  s"File $filePath: row $i (a=${aValues(i)}) should be >= row ${i - 1} (a=${aValues(i - 1)})")
                .isGreaterThanOrEqualTo(aValues(i - 1))
            }
          }
      }

      val table = loadTable("T").asInstanceOf[FileStoreTable]
      checkSnapshot(table)
    }
  }

  test("Paimon Procedure: incremental clustering local-sort vs global-sort") {
    withTable("T_local", "T_global") {
      // Create table with local-sort
      spark.sql(s"""
                   |CREATE TABLE T_local (a INT, b INT)
                   |TBLPROPERTIES (
                   |  'bucket'='-1',
                   |  'num-levels'='4',
                   |  'num-sorted-run.compaction-trigger'='2',
                   |  'clustering.columns'='a',
                   |  'clustering.incremental'='true',
                   |  'clustering.incremental.mode'='local-sort'
                   |)
                   |""".stripMargin)

      // Create table with global-sort (default)
      spark.sql(s"""
                   |CREATE TABLE T_global (a INT, b INT)
                   |TBLPROPERTIES (
                   |  'bucket'='-1',
                   |  'num-levels'='4',
                   |  'num-sorted-run.compaction-trigger'='2',
                   |  'clustering.columns'='a',
                   |  'clustering.incremental'='true',
                   |  'clustering.incremental.mode'='global-sort'
                   |)
                   |""".stripMargin)

      // Insert same data into both tables
      for (table <- Seq("T_local", "T_global")) {
        spark.sql(s"INSERT INTO $table VALUES (5, 1), (3, 2)")
        spark.sql(s"INSERT INTO $table VALUES (8, 3), (1, 4)")
        spark.sql(s"INSERT INTO $table VALUES (7, 5), (2, 6)")
        spark.sql(s"INSERT INTO $table VALUES (4, 7), (6, 8)")
      }

      // Run compact on both
      spark.sql("CALL sys.compact(table => 'T_local')")
      spark.sql("CALL sys.compact(table => 'T_global')")

      // Both should have same data
      checkAnswer(
        spark.sql("SELECT a, b FROM T_local ORDER BY a"),
        spark.sql("SELECT a, b FROM T_global ORDER BY a")
      )

      val localFileRows =
        spark.sql("SELECT file_path, record_count FROM `T_local$files`").collect()
      val globalFileRows =
        spark.sql("SELECT file_path, record_count FROM `T_global$files`").collect()

      // Global-sort uses repartitionByRange which shuffles all data into 1 sorted file.
      // Reading multiple files in parallel gives non-deterministic cross-file ordering,
      // so we must verify physical ordering by reading each parquet file directly.
      Assertions.assertThat(globalFileRows.length).isEqualTo(1)
      val globalAValues =
        spark.read
          .format("parquet")
          .load(globalFileRows(0).getString(0))
          .select("a")
          .collect()
          .map(_.getInt(0))
      Assertions.assertThat(globalAValues).isEqualTo(Array(1, 2, 3, 4, 5, 6, 7, 8))

      // Local-sort uses sortWithinPartitions only (no range shuffle), so multiple output
      // files are produced. Each file is individually sorted by 'a', but ranges may overlap.
      Assertions.assertThat(localFileRows.length.toLong).isGreaterThan(globalFileRows.length)
      var localFilesWithMultiRows = 0
      localFileRows.foreach {
        row =>
          val filePath = row.getString(0)
          val recordCount = row.getLong(1)
          if (recordCount > 1) {
            localFilesWithMultiRows += 1
            val aValues =
              spark.read.format("parquet").load(filePath).select("a").collect().map(_.getInt(0))
            for (i <- 1 until aValues.length) {
              Assertions
                .assertThat(aValues(i))
                .as(
                  s"local-sort file $filePath: a[$i]=${aValues(i)} should be >= a[${i - 1}]=${aValues(i - 1)}")
                .isGreaterThanOrEqualTo(aValues(i - 1))
            }
          }
      }
      Assertions.assertThat(localFilesWithMultiRows).isGreaterThan(0)

      val localFiles = spark.sql("SELECT count(*) FROM `T_local$files`").collect()(0).getLong(0)
      val globalFiles = spark.sql("SELECT count(*) FROM `T_global$files`").collect()(0).getLong(0)
      Assertions.assertThat(localFiles).isGreaterThanOrEqualTo(globalFiles)
      Assertions.assertThat(globalFiles).isEqualTo(1)
    }
  }

  def checkSnapshot(table: FileStoreTable): Unit = {
    Assertions
      .assertThat(table.latestSnapshot().get().commitKind().toString)
      .isEqualTo(CommitKind.COMPACT.toString)
  }

  def lastSnapshotCommand(table: FileStoreTable): CommitKind = {
    table.snapshotManager().latestSnapshot().commitKind()
  }

  def lastSnapshotId(table: FileStoreTable): Long = {
    table.snapshotManager().latestSnapshotId()
  }

  test("Paimon Procedure: compact partitions accept unquoted string values") {
    withTable("T") {
      spark.sql(s"""
                   |CREATE TABLE T (id INT, value STRING, dt STRING, hh INT)
                   |TBLPROPERTIES ('bucket'='-1', 'write-only'='true')
                   |PARTITIONED BY (dt, hh)
                   |""".stripMargin)

      val table = loadTable("T")

      spark.sql(s"INSERT INTO T VALUES (1, 'a', '2024-01-01', 0), (2, 'b', '2024-01-01', 0)")
      spark.sql(s"INSERT INTO T VALUES (3, 'c', '2024-01-02', 0), (4, 'd', '2024-01-02', 0)")

      val before = lastSnapshotId(table)
      checkAnswer(
        spark.sql(
          "CALL sys.compact(table => 'T', partitions => 'dt=2024-01-01,hh=0', options => 'compaction.min.file-num=2')"),
        Row(true) :: Nil)

      Assertions.assertThat(lastSnapshotId(loadTable("T"))).isGreaterThan(before)
    }
  }

  test("Paimon Procedure: compact partitions keep leading zeros of string values") {
    def checkCompactedPartition(
        hhType: String,
        hhValues: Seq[String],
        partitions: String,
        expectedFileCounts: Seq[Row]): Unit = {
      withTable("T") {
        spark.sql(s"""
                     |CREATE TABLE T (id INT, hh $hhType)
                     |TBLPROPERTIES ('bucket'='-1', 'write-only'='true')
                     |PARTITIONED BY (hh)
                     |""".stripMargin)
        hhValues.foreach {
          hh =>
            spark.sql(s"INSERT INTO T VALUES (1, $hh)")
            spark.sql(s"INSERT INTO T VALUES (2, $hh)")
        }
        checkAnswer(
          spark.sql(
            s"CALL sys.compact(table => 'T', partitions => '$partitions', options => 'compaction.min.file-num=2')"),
          Row(true) :: Nil)
        checkAnswer(
          spark.sql("SELECT partition, count(*) FROM `T$files` GROUP BY partition"),
          expectedFileCounts)
      }
    }

    // an unquoted value of a string partition is kept as written
    checkCompactedPartition(
      "STRING",
      Seq("'08'", "'8'"),
      "hh=08",
      Row("{08}", 1L) :: Row("{8}", 2L) :: Nil)
    // a quoted value of a string partition is still unquoted
    checkCompactedPartition(
      "STRING",
      Seq("'08'", "'8'"),
      "hh=\"08\"",
      Row("{08}", 1L) :: Row("{8}", 2L) :: Nil)
    // a numeric partition still matches by value
    checkCompactedPartition("INT", Seq("8", "9"), "hh=08", Row("{8}", 1L) :: Row("{9}", 2L) :: Nil)
  }

  test("Paimon Procedure: compact with invalid partition key") {
    withTable("T") {
      spark.sql(s"""
                   |CREATE TABLE T (id INT, value STRING, dt STRING, hh INT)
                   |TBLPROPERTIES ('bucket'='-1', 'write-only'='true')
                   |PARTITIONED BY (dt, hh)
                   |""".stripMargin)

      val e = intercept[IllegalArgumentException] {
        spark.sql("CALL sys.compact(table => 'T', partitions => 'pt=2024-01-01')")
      }
      Assertions.assertThat(e.getMessage.contains("Partition keys [pt] are invalid"))
    }
  }

  test("Paimon Procedure: sort compact fails on concurrent append instead of losing data") {
    // Strict mode is forced for sort compact, so the table setting does not matter.
    for (strictMode <- Seq("true", "false")) {
      withTable("T") {
        sql(s"""
               |CREATE TABLE T (a INT, b INT, pt STRING)
               |TBLPROPERTIES ('bucket' = '-1', 'commit.strict-mode.enabled' = '$strictMode')
               |PARTITIONED BY (pt)
               |""".stripMargin)
        sql("INSERT INTO T VALUES (2, 2, 'p0'), (1, 1, 'p0'), (3, 3, 'p1')")
        sql("INSERT INTO T VALUES (0, 0, 'p0')")

        val table = loadTable("T")
        val relation =
          PaimonRelation.getPaimonRelation(spark.table("T").queryExecution.analyzed)
        val plan = table.newSnapshotReader().read()
        // Another writer appends to p0 after the sort compact scanned the table.
        sql("INSERT INTO T VALUES (9, 9, 'p0')")
        val snapshotBeforeCompact = lastSnapshotId(table)

        val procedure = CompactProcedure
          .builder()
          .withTableCatalog(
            spark.sessionState.catalogManager.currentCatalog.asInstanceOf[TableCatalog])
          .build()
          .asInstanceOf[CompactProcedure]
        assertThatThrownBy(
          () =>
            procedure.sortAndOverwrite(
              table,
              CoreOptions.OrderType.ORDER,
              util.Arrays.asList("a", "b"),
              relation,
              plan))
          .hasMessageContaining("Giving up committing as commit.strict-mode.enabled is true.")

        assert(lastSnapshotId(table) == snapshotBeforeCompact)
        checkAnswer(
          sql("SELECT a, b, pt FROM T"),
          Seq(Row(0, 0, "p0"), Row(1, 1, "p0"), Row(2, 2, "p0"), Row(9, 9, "p0"), Row(3, 3, "p1")))

        // Without concurrent writers, the sort compact still succeeds.
        checkAnswer(
          sql("CALL sys.compact(table => 'T', order_strategy => 'order', order_by => 'a,b')"),
          Row(true) :: Nil)
        checkAnswer(
          sql("SELECT a, b, pt FROM T"),
          Seq(Row(0, 0, "p0"), Row(1, 1, "p0"), Row(2, 2, "p0"), Row(9, 9, "p0"), Row(3, 3, "p1")))
      }
    }
  }

  test("Paimon Procedure: finish the last compact batch without chasing concurrent appends") {
    for (candidateFilesPerBatch <- Seq(1, 2, 3)) {
      withTable("T") {
        sql("""
              |CREATE TABLE T (id INT, pt STRING)
              |TBLPROPERTIES (
              |  'bucket' = '-1',
              |  'file.format' = 'avro',
              |  'write-only' = 'true',
              |  'row-tracking.enabled' = 'true',
              |  'data-evolution.enabled' = 'true',
              |  'compaction.min.file-num' = '2')
              |PARTITIONED BY (pt)
              |""".stripMargin)
        sql("INSERT INTO T VALUES (1, 'p0')")
        sql("INSERT INTO T VALUES (2, 'p0')")
        val table = loadTable("T")
        val beforeSnapshot = lastSnapshotId(table)
        val attempts = new AtomicInteger()

        CompactProcedure.executeDataEvolutionCompaction(
          table,
          null,
          null,
          null,
          new JavaSparkContext(spark.sparkContext),
          spark,
          Int.box(candidateFilesPerBatch),
          _ => {
            assert(attempts.incrementAndGet() == 1, "Compacted concurrent appends after scan ended")
            sql("INSERT INTO T VALUES (3, 'p1')")
            sql("INSERT INTO T VALUES (4, 'p1')")
          }
        )

        assert(attempts.get() == 1)
        assert(lastSnapshotId(table) == beforeSnapshot + 3)
        checkAnswer(
          sql("SELECT partition, count(*) FROM `T$files` GROUP BY partition"),
          Seq(Row("{p0}", 1L), Row("{p1}", 2L)))
        checkAnswer(
          sql("SELECT id, pt FROM T"),
          Seq(Row(1, "p0"), Row(2, "p0"), Row(3, "p1"), Row(4, "p1")))
      }
    }
  }

  test("Paimon Procedure: continue a compact batch below its limit when more ranges remain") {
    withTable("T") {
      sql("""
            |CREATE TABLE T (id INT, pt STRING)
            |TBLPROPERTIES (
            |  'bucket' = '-1',
            |  'file.format' = 'avro',
            |  'write-only' = 'true',
            |  'row-tracking.enabled' = 'true',
            |  'data-evolution.enabled' = 'true',
            |  'compaction.min.file-num' = '2')
            |PARTITIONED BY (pt)
            |""".stripMargin)
      sql("INSERT INTO T VALUES (1, 'p0')")
      sql("INSERT INTO T VALUES (2, 'p0')")
      sql("INSERT INTO T VALUES (3, 'p1')")
      sql("INSERT INTO T VALUES (4, 'p1')")
      val table = loadTable("T")
      val beforeSnapshot = lastSnapshotId(table)

      CompactProcedure.executeDataEvolutionCompaction(
        table,
        null,
        null,
        new JavaSparkContext(spark.sparkContext),
        spark,
        Int.box(3))

      assert(lastSnapshotId(table) == beforeSnapshot + 2)
      checkAnswer(
        sql("SELECT partition, count(*) FROM `T$files` GROUP BY partition"),
        Seq(Row("{p0}", 1L), Row("{p1}", 1L)))
      checkAnswer(
        sql("SELECT id, pt FROM T"),
        Seq(Row(1, "p0"), Row(2, "p0"), Row(3, "p1"), Row(4, "p1")))
    }
  }

  test("Paimon Procedure: finish an empty final rewrite batch") {
    withTable("T") {
      val table = createCompactMergeRaceTable()
      val snapshot = table.latestSnapshot().get()
      val rounds = new AtomicInteger()
      val planner: java.util.function.Function[Snapshot, DataEvolutionRewriteExecutor.PlanResult] =
        planningSnapshot => {
          assert(planningSnapshot.id() == snapshot.id())
          val round = rounds.incrementAndGet()
          assert(round <= 2, "Replanned after an empty final batch")
          new DataEvolutionRewriteExecutor.PlanResult(util.Collections.emptyList(), round == 2)
        }

      DataEvolutionRewriteExecutor.execute(
        table,
        snapshot,
        planner,
        new JavaSparkContext(spark.sparkContext),
        spark,
        _ => fail("Committed an empty rewrite batch"))

      assert(rounds.get() == 2)
      assert(lastSnapshotId(table) == snapshot.id())
    }
  }

  test("Paimon Procedure: split oversized files once per compact invocation across batches") {
    withTable("T") {
      sql("""
            |CREATE TABLE T (id INT, value STRING, picture BINARY, pt STRING)
            |TBLPROPERTIES (
            |  'bucket' = '-1',
            |  'file.format' = 'avro',
            |  'row-tracking.enabled' = 'true',
            |  'data-evolution.enabled' = 'true',
            |  'blob-field' = 'picture',
            |  'compaction.min.file-num' = '2')
            |PARTITIONED BY (pt)
            |""".stripMargin)
      for (pt <- Seq("p0", "p1")) {
        sql(s"""
               |INSERT INTO T SELECT /*+ REPARTITION(1) */
               |id, concat('value-', id), CAST('blob' AS BINARY), '$pt' FROM range(0, 1)
               |""".stripMargin)
        sql(s"""
               |INSERT INTO T SELECT /*+ REPARTITION(1) */
               |id, concat('value-', id), CAST('blob' AS BINARY), '$pt' FROM range(1, 100)
               |""".stripMargin)
      }
      val initial = loadTable("T")
      CompactProcedure.executeDataEvolutionCompaction(
        initial,
        null,
        null,
        new JavaSparkContext(spark.sparkContext),
        spark,
        Int.box(2))
      val targetSize = normalDataFiles(initial).map(_.fileSize()).min / 4
      // Each normal file retains BLOB ranges for one row and 99 rows. The estimated
      // cut lands inside the latter, so the safe output remains the full 100 rows.
      val table = initial.copy(
        Map(
          "target-file-size" -> s"$targetSize b",
          "compaction.min.file-num" -> "10",
          "data-evolution.compaction.split-large-files" -> "true").asJava)
      assert(normalDataFiles(table).size == 2)
      for (_ <- 0 until 2) {
        val beforeFiles = normalDataFiles(table).map(_.fileName()).toSet
        val beforeSnapshot = lastSnapshotId(table)
        val attempts = new AtomicInteger()
        CompactProcedure.executeDataEvolutionCompaction(
          table,
          null,
          null,
          null,
          new JavaSparkContext(spark.sparkContext),
          spark,
          Int.box(1),
          _ => assert(attempts.incrementAndGet() <= 2, "Recompacted this invocation's output")
        )

        val afterFiles = normalDataFiles(table)
        assert(attempts.get() == 2)
        assert(lastSnapshotId(table) == beforeSnapshot + 2)
        assert(afterFiles.size == 2)
        assert(
          afterFiles.forall(file => file.rowCount() == 100 && file.fileSize() > 2 * targetSize))
        assert(afterFiles.forall(file => !beforeFiles.contains(file.fileName())))
      }
      checkAnswer(
        sql("SELECT id, value, pt FROM T ORDER BY id, pt"),
        (0 until 100).flatMap(id => Seq("p0", "p1").map(pt => Row(id, s"value-$id", pt))))
    }
  }

  test("Paimon Procedure: data evolution vector compaction does not recompact rolled output") {
    withTable("T") {
      sql("""
            |CREATE TABLE T (id INT, embedding ARRAY<FLOAT>)
            |TBLPROPERTIES (
            |  'bucket' = '-1',
            |  'row-tracking.enabled' = 'true',
            |  'data-evolution.enabled' = 'true',
            |  'vector.file.format' = 'parquet',
            |  'vector-field' = 'embedding',
            |  'field.embedding.vector-dim' = '2',
            |  'vector-compaction.enabled' = 'true',
            |  'compaction.min.file-num' = '2')
            |""".stripMargin)
      for (start <- Seq(0, 1250)) {
        sql(s"""
               |INSERT INTO T SELECT /*+ REPARTITION(1) */
               |CAST(id AS INT), array(CAST(id AS FLOAT), 0.0f) FROM range($start, ${start + 1250})
               |""".stripMargin)
      }
      // Non-overlapping files are only rewritten when small; overlap them with an update.
      sql("""
            |MERGE INTO T USING (SELECT CAST(id AS INT) AS id FROM range(0, 1250)) S
            |ON T.id = S.id
            |WHEN MATCHED THEN UPDATE SET T.embedding = array(CAST(S.id AS FLOAT), 0.0f)
            |""".stripMargin)
      sql("ALTER TABLE T SET TBLPROPERTIES ('vector.target-file-size' = '1 b')")

      def vectorRanges(): Seq[Range] = loadTable("T")
        .newSnapshotReader()
        .read()
        .dataSplits()
        .asScala
        .flatMap(_.dataFiles().asScala)
        .filter(_.fileName().contains(".vector."))
        .map(_.nonNullRowIdRange())
        .sortBy(_.from)
        .toSeq
      assert(
        vectorRanges() == Seq(new Range(0, 1249), new Range(0, 1249), new Range(1250, 2499)),
        vectorRanges())

      val table = loadTable("T")
      val beforeSnapshot = lastSnapshotId(table)
      val attempts = new AtomicInteger()
      CompactProcedure.executeDataEvolutionCompaction(
        table,
        null,
        null,
        null,
        new JavaSparkContext(spark.sparkContext),
        spark,
        null,
        _ => assert(attempts.incrementAndGet() <= 1, "Recompacted this invocation's output")
      )

      assert(lastSnapshotId(table) == beforeSnapshot + 1)
      // The rolling writer checks the target size every 1000 rows.
      assert(
        vectorRanges() == Seq(new Range(0, 999), new Range(1000, 1999), new Range(2000, 2499)),
        vectorRanges())
      checkAnswer(
        sql("SELECT id, embedding[0] FROM T ORDER BY id"),
        (0 until 2500).map(id => Row(id, id.toFloat)))
    }
  }

  test("Paimon Procedure: materialize deletion vectors across planner batches") {
    withTable("T") {
      sql("""
            |CREATE TABLE T (id INT, value STRING, pt STRING)
            |TBLPROPERTIES (
            |  'bucket' = '-1',
            |  'write-only' = 'false',
            |  'row-tracking.enabled' = 'true',
            |  'data-evolution.enabled' = 'true',
            |  'deletion-vectors.enabled' = 'true')
            |PARTITIONED BY (pt)
            |""".stripMargin)
      sql(
        "INSERT INTO T SELECT /*+ REPARTITION(1) */ id, concat('value-', id), 'p0' FROM range(0, 5)")
      sql(
        "INSERT INTO T SELECT /*+ REPARTITION(1) */ id, concat('value-', id), 'p1' FROM range(5, 10)")
      sql(
        "INSERT INTO T SELECT /*+ REPARTITION(1) */ id, concat('value-', id), 'p0' FROM range(10, 15)")
      sql("DELETE FROM T WHERE pt = 'p0' AND id IN (1, 11)")

      val table = loadTable("T")
      Assertions.assertThat(deletionVectorIndexFileCount(table)).isEqualTo(1)
      val snapshotBefore = lastSnapshotId(table)

      executeDeletionVectorMaterialization(table, deletionFilesPerBatch = 1)

      Assertions.assertThat(lastSnapshotId(table)).isEqualTo(snapshotBefore + 2)
      Assertions.assertThat(deletionVectorCardinality(table)).isEqualTo(0)
      checkAnswer(
        sql("SELECT id, pt FROM T ORDER BY id"),
        Seq(
          Row(0, "p0"),
          Row(2, "p0"),
          Row(3, "p0"),
          Row(4, "p0"),
          Row(5, "p1"),
          Row(6, "p1"),
          Row(7, "p1"),
          Row(8, "p1"),
          Row(9, "p1"),
          Row(10, "p0"),
          Row(12, "p0"),
          Row(13, "p0"),
          Row(14, "p0")
        )
      )
      assert(
        sql("SELECT _ROW_ID FROM T WHERE pt = 'p0'")
          .collect()
          .map(_.getLong(0))
          .sorted
          .sameElements(15L to 22L))
    }
  }

  test("Paimon Procedure: rebase data evolution compact after operation-less partial update") {
    withTable("T") {
      sql("""
            |CREATE TABLE T (id INT, value INT)
            |TBLPROPERTIES (
            |  'bucket' = '-1',
            |  'file.format' = 'avro',
            |  'row-tracking.enabled' = 'true',
            |  'data-evolution.enabled' = 'true',
            |  'compaction.min.file-num' = '2')
            |""".stripMargin)
      sql("INSERT INTO T VALUES (1, 10)")
      sql("INSERT INTO T VALUES (2, 20)")

      val table = loadTable("T")
      val relation =
        PaimonRelation.getPaimonRelation(spark.table("T").queryExecution.analyzed)
      val updated = new AtomicBoolean(false)

      CompactProcedure.executeDataEvolutionCompaction(
        table,
        relation,
        null,
        null,
        new JavaSparkContext(spark.sparkContext),
        spark,
        null,
        _ => {
          if (updated.compareAndSet(false, true)) {
            // Python MERGE commits the same regular partial-column files without an operation.
            val updateSnapshot = table.latestSnapshot().get()
            val dataSplits = table
              .newSnapshotReader()
              .withSnapshot(updateSnapshot)
              .read()
              .splits()
              .asScala
              .collect { case split: DataSplit => split }
              .toSeq
            val firstRowIds = dataSplits
              .flatMap(_.dataFiles().asScala)
              .map(_.nonNullFirstRowId())
              .sorted
            val firstRowId = udf((rowId: Long) => firstRowIds.takeWhile(_ <= rowId).last)
            val updateRows = sql("SELECT value + 1 AS value, _ROW_ID FROM T")
              .withColumn("_FIRST_ROW_ID", firstRowId(col("_ROW_ID")))
              .select("value", "_FIRST_ROW_ID", "_ROW_ID")
            val updateMessages =
              DataEvolutionPaimonWriter(table, dataSplits)
                .writePartialFields(updateRows, Seq("value"))

            val writer = PaimonSparkWriter(table)
            writer.commit(
              updateMessages.map(
                _.asInstanceOf[CommitMessageImpl].withCheckFromSnapshot(updateSnapshot.id())))
            assert(table.latestSnapshot().get().operation() == null)
          }
        }
      )

      checkAnswer(sql("SELECT id, value FROM T ORDER BY id"), Seq(Row(1, 11), Row(2, 21)))
      val ranges = table
        .newSnapshotReader()
        .read()
        .dataSplits()
        .asScala
        .flatMap(_.dataFiles().asScala)
        .map(file => (file.nonNullFirstRowId(), file.rowCount()))
        .distinct
      assert(ranges == Seq((0L, 2L)), ranges)
    }
  }

  test("Paimon Procedure: reject data evolution compact rebase after schema evolution") {
    withTable("T") {
      sql("""
            |CREATE TABLE T (id INT, value INT)
            |TBLPROPERTIES (
            |  'bucket' = '-1',
            |  'file.format' = 'avro',
            |  'row-tracking.enabled' = 'true',
            |  'data-evolution.enabled' = 'true',
            |  'compaction.min.file-num' = '2')
            |""".stripMargin)
      sql("INSERT INTO T VALUES (1, 10)")
      sql("INSERT INTO T VALUES (2, 20)")

      val table = loadTable("T")
      val relation =
        PaimonRelation.getPaimonRelation(spark.table("T").queryExecution.analyzed)
      val updated = new AtomicBoolean(false)

      val exception = intercept[RuntimeException] {
        CompactProcedure.executeDataEvolutionCompaction(
          table,
          relation,
          null,
          null,
          new JavaSparkContext(spark.sparkContext),
          spark,
          null,
          _ => {
            if (updated.compareAndSet(false, true)) {
              sql("ALTER TABLE T ADD COLUMN extra INT")
              val evolvedTable = loadTable("T")
              val updateSnapshot = evolvedTable.latestSnapshot().get()
              val dataSplits = evolvedTable
                .newSnapshotReader()
                .withSnapshot(updateSnapshot)
                .read()
                .splits()
                .asScala
                .collect { case split: DataSplit => split }
                .toSeq
              val firstRowIds = dataSplits
                .flatMap(_.dataFiles().asScala)
                .map(_.nonNullFirstRowId())
                .sorted
              val firstRowId = udf((rowId: Long) => firstRowIds.takeWhile(_ <= rowId).last)
              val updateRows =
                sql("SELECT value + 1 AS value, 99 AS extra, _ROW_ID FROM T WHERE id = 1")
                  .withColumn("_FIRST_ROW_ID", firstRowId(col("_ROW_ID")))
                  .select("value", "extra", "_FIRST_ROW_ID", "_ROW_ID")
              val updateMessages =
                DataEvolutionPaimonWriter(evolvedTable, dataSplits)
                  .writePartialFields(updateRows, Seq("value", "extra"))

              val writer = PaimonSparkWriter(evolvedTable)
              writer.commit(
                updateMessages.map(
                  _.asInstanceOf[CommitMessageImpl].withCheckFromSnapshot(updateSnapshot.id())))
            }
          }
        )
      }

      Assertions
        .assertThat(exception)
        .hasRootCauseInstanceOf(classOf[DataEvolutionRowRangeConflictException])
      checkAnswer(
        sql("SELECT id, value, extra FROM T ORDER BY id"),
        Seq(Row(1, 11, 99), Row(2, 20, null)))
    }
  }

  test("Paimon Procedure: retry rebased compact after same-boundary partial update") {
    withTable("T") {
      val table = createCompactMergeRaceTable()
      val relation =
        PaimonRelation.getPaimonRelation(spark.table("T").queryExecution.analyzed)
      val javaSparkContext = new JavaSparkContext(spark.sparkContext)
      val attempts = new AtomicInteger()
      val observedCommits = new AtomicInteger()
      val observedFiles = new util.HashSet[String]()
      val rewriteSnapshotId = new AtomicLong(-1L)
      val mergeFileAfterRewrite = new AtomicReference[DataFileMeta]()
      partialUpdate(table, "SELECT * FROM VALUES (1, 10), (2, 20) AS S(id, value)")
      val normalFiles = normalDataFiles(table)
      assert(normalFiles.size == 2)
      val stagedTask = new DataEvolutionNormalCompactTask(
        BinaryRow.EMPTY_ROW,
        normalFiles.asJava,
        util.Collections.emptyList[Range](),
        false
      )
      val taskSnapshot = table.latestSnapshot().get()
      val planned = new AtomicBoolean(false)
      val rewriter = new DataEvolutionCompactMergeConflictRewriter(table, relation)

      val planner: java.util.function.Function[Snapshot, DataEvolutionRewriteExecutor.PlanResult] =
        _ => {
          assert(planned.compareAndSet(false, true), "Replanned after the final batch")
          new DataEvolutionRewriteExecutor.PlanResult(
            util.Collections.singletonList(stagedTask),
            true)
        }
      val configurer: DataEvolutionRewriteExecutor.CommitConfigurer =
        _ => {
          attempts.getAndIncrement() match {
            case 0 =>
              partialUpdate(
                table,
                "SELECT * FROM VALUES (1, 10), (2, 20) AS S(id, value)"
              )
              throw new DataEvolutionRowRangeConflictException("Injected MERGE range conflict.")
            case 1 =>
              // This MERGE lands after the retry file has been rewritten. The retry file must
              // preserve its source sequence so this newer update remains the winner.
              rewriteSnapshotId.set(table.latestSnapshot().get().id())
              val mergeFile = partialUpdate(
                table,
                "SELECT * FROM VALUES (1, 11), (2, 21) AS S(id, value)"
              )
              mergeFileAfterRewrite.set(mergeFile)
              assert(mergeFile.nonNullFirstRowId() == 0L)
              assert(mergeFile.rowCount() == 2L)
            case _ =>
          }
        }
      val messageRewriter: DataEvolutionRewriteExecutor.CommitMessageRewriter =
        (session, base, latest, messages) => rewriter.rewrite(session, base, latest, messages)

      DataEvolutionRewriteExecutor.execute(
        table,
        taskSnapshot,
        planner,
        javaSparkContext,
        spark,
        configurer,
        messageRewriter,
        messages => {
          observedCommits.incrementAndGet()
          messages.asScala.foreach {
            message =>
              message
                .asInstanceOf[CommitMessageImpl]
                .compactIncrement()
                .compactAfter()
                .asScala
                .foreach(file => observedFiles.add(file.fileName()))
          }
        }
      )

      Assertions.assertThat(attempts.get()).isEqualTo(2)
      checkAnswer(sql("SELECT id, value FROM T ORDER BY id"), Seq(Row(1, 11), Row(2, 21)))

      val mergeFile = mergeFileAfterRewrite.get()
      val bridgeFiles = normalDataFiles(table).filter(
        file =>
          file.fileSource().orElse(null) == FileSource.APPEND &&
            file.fileName() != mergeFile.fileName())
      assert(bridgeFiles.size == 1, bridgeFiles)
      val bridgeFile = bridgeFiles.head
      assert(observedCommits.get() == 1)
      assert(observedFiles.size() == 2)
      assert(observedFiles.contains(bridgeFile.fileName()))
      assert(!observedFiles.contains(mergeFile.fileName()))
      assert(bridgeFile.maxSequenceNumber() == rewriteSnapshotId.get())
      assert(bridgeFile.maxSequenceNumber() < mergeFile.maxSequenceNumber())
      assert(mergeFile.maxSequenceNumber() < table.latestSnapshot().get().id())
    }
  }

  test("Paimon Procedure: reject compact rebase over concurrent compact") {
    withTable("T") {
      val table = createCompactMergeRaceTable()
      val relation =
        PaimonRelation.getPaimonRelation(spark.table("T").queryExecution.analyzed)
      partialUpdate(table, "SELECT * FROM VALUES (1, 10), (2, 20) AS S(id, value)")
      val normalFiles = normalDataFiles(table)
      assert(normalFiles.size == 2)

      val stagedTask = new DataEvolutionNormalCompactTask(
        BinaryRow.EMPTY_ROW,
        normalFiles.asJava,
        util.Collections.emptyList[Range](),
        false
      )
      val stagedUser = "staged-compact"
      val stagedMessage = stagedTask.doCompact(table, stagedUser)
      val baseSnapshot = table.latestSnapshot().get()

      val mergeFile = partialUpdate(
        table,
        "SELECT * FROM VALUES (1, 11), (2, 21) AS S(id, value)"
      )
      assert(mergeFile.fileSource().get() == FileSource.APPEND)

      val concurrentTask = new DataEvolutionNormalCompactTask(
        BinaryRow.EMPTY_ROW,
        normalDataFiles(table).asJava,
        util.Collections.emptyList[Range](),
        false
      )
      val concurrentUser = "concurrent-compact"
      val concurrentMessage = concurrentTask.doCompact(table, concurrentUser)
      val concurrentCommit = table.newCommit(concurrentUser)
      try {
        concurrentCommit.commit(util.Collections.singletonList(concurrentMessage))
      } finally {
        concurrentCommit.close()
      }

      val latestSnapshot = table.latestSnapshot().get()
      assert(latestSnapshot.commitKind() == CommitKind.COMPACT)
      assert(concurrentTask.compactAfter().get(0).fileSource().get() == FileSource.COMPACT)

      val rewritten = new DataEvolutionCompactMergeConflictRewriter(table, relation)
        .rewrite(
          spark,
          baseSnapshot,
          latestSnapshot,
          util.Collections.singletonList(stagedMessage)
        )
      assert(!rewritten.isPresent)
      checkAnswer(sql("SELECT id, value FROM T ORDER BY id"), Seq(Row(1, 11), Row(2, 21)))
    }
  }

  test("Paimon Procedure: compact rebase preserves nested sub-field merge updates") {
    withTable("T") {
      sql("""
            |CREATE TABLE T (id INT, value INT, nest STRUCT<a: INT, b: STRING>)
            |TBLPROPERTIES (
            |  'bucket' = '-1',
            |  'row-tracking.enabled' = 'true',
            |  'data-evolution.enabled' = 'true',
            |  'data-evolution.nested-field.enabled' = 'true',
            |  'compaction.min.file-num' = '2',
            |  'commit.max-retries' = '3',
            |  'commit.min-retry-wait' = '1 ms',
            |  'commit.max-retry-wait' = '1 ms')
            |""".stripMargin)
      sql("""
            |INSERT INTO T
            |SELECT /*+ REPARTITION(1) */ id, value, named_struct('a', a, 'b', b)
            |FROM VALUES (1, 10, 100, 'x'), (2, 20, 200, 'y') AS S(id, value, a, b)
            |""".stripMargin)
      val table = loadTable("T")
      val relation =
        PaimonRelation.getPaimonRelation(spark.table("T").queryExecution.analyzed)

      // a whole-column partial update, so the staged compact task has two files to merge
      nestedPartialUpdate(
        table,
        "T.value = S.value",
        "SELECT * FROM VALUES (1, 11), (2, 21) AS S(id, value)")
      val normalFiles = normalDataFiles(table)
      assert(normalFiles.size == 2)

      val stagedTask = new DataEvolutionNormalCompactTask(
        BinaryRow.EMPTY_ROW,
        normalFiles.asJava,
        util.Collections.emptyList[Range](),
        false
      )
      val stagedMessage = stagedTask.doCompact(table, "staged-compact")
      val baseSnapshot = table.latestSnapshot().get()

      // a MERGE landing after the compact was staged, touching a top-level column AND a sub-field
      val mergeFile = nestedPartialUpdate(
        table,
        "T.value = S.value, T.nest.a = S.value * 10",
        "SELECT * FROM VALUES (1, 12), (2, 22) AS S(id, value)")
      assert(
        mergeFile.writeCols().asScala == Seq("value", "nest.a"),
        s"unexpected write cols: ${mergeFile.writeCols()}")
      val beforeRebase = sql("SELECT id, value, nest.a, nest.b FROM T ORDER BY id").collect().toSeq
      assert(
        beforeRebase == Seq(Row(1, 12, 120, "x"), Row(2, 22, 220, "y")),
        s"the MERGE itself is wrong before any rebase: $beforeRebase")

      val latestSnapshot = table.latestSnapshot().get()
      val rewritten = new DataEvolutionCompactMergeConflictRewriter(table, relation)
        .rewrite(spark, baseSnapshot, latestSnapshot, util.Collections.singletonList(stagedMessage))
      assert(rewritten.isPresent)

      val commit = table.newCommit("rebased-compact")
      try {
        commit.commit(rewritten.get())
      } finally {
        commit.close()
      }

      // the rebased compact output must still carry the merged nest.a values
      checkAnswer(
        sql("SELECT id, value, nest.a, nest.b FROM T ORDER BY id"),
        Seq(Row(1, 12, 120, "x"), Row(2, 22, 220, "y")))
    }
  }

  test("Paimon Procedure: compact rebase covers a column written both whole and per sub-field") {
    withTable("T") {
      sql("""
            |CREATE TABLE T (id INT, value INT, nest STRUCT<a: INT, b: STRING>)
            |TBLPROPERTIES (
            |  'bucket' = '-1',
            |  'row-tracking.enabled' = 'true',
            |  'data-evolution.enabled' = 'true',
            |  'data-evolution.nested-field.enabled' = 'true',
            |  'compaction.min.file-num' = '2',
            |  'commit.max-retries' = '3',
            |  'commit.min-retry-wait' = '1 ms',
            |  'commit.max-retry-wait' = '1 ms')
            |""".stripMargin)
      sql("""
            |INSERT INTO T
            |SELECT /*+ REPARTITION(1) */ id, value, named_struct('a', a, 'b', b)
            |FROM VALUES (1, 10, 100, 'x'), (2, 20, 200, 'y') AS S(id, value, a, b)
            |""".stripMargin)
      val table = loadTable("T")
      val relation =
        PaimonRelation.getPaimonRelation(spark.table("T").queryExecution.analyzed)

      nestedPartialUpdate(
        table,
        "T.value = S.value",
        "SELECT * FROM VALUES (1, 11), (2, 21) AS S(id, value)")
      val normalFiles = normalDataFiles(table)
      assert(normalFiles.size == 2)

      val stagedTask = new DataEvolutionNormalCompactTask(
        BinaryRow.EMPTY_ROW,
        normalFiles.asJava,
        util.Collections.emptyList[Range](),
        false
      )
      val stagedMessage = stagedTask.doCompact(table, "staged-compact")
      val baseSnapshot = table.latestSnapshot().get()

      // one MERGE writes only the sub-field nest.a, a later one replaces the WHOLE nest column;
      // the write paths of the two staged files must collapse to the whole column
      val subFieldFile = nestedPartialUpdate(
        table,
        "T.nest.a = S.value * 10",
        "SELECT * FROM VALUES (1, 12), (2, 22) AS S(id, value)")
      assert(subFieldFile.writeCols().asScala == Seq("nest.a"))
      val wholeColumnFile = nestedPartialUpdate(
        table,
        "T.nest = named_struct('a', S.value * 100, 'b', 'z')",
        "SELECT * FROM VALUES (1, 13), (2, 23) AS S(id, value)")
      assert(wholeColumnFile.writeCols().asScala == Seq("nest"))

      val beforeRebase = sql("SELECT id, value, nest.a, nest.b FROM T ORDER BY id").collect().toSeq
      assert(
        beforeRebase == Seq(Row(1, 11, 1300, "z"), Row(2, 21, 2300, "z")),
        s"the MERGEs themselves are wrong before any rebase: $beforeRebase")

      val latestSnapshot = table.latestSnapshot().get()
      val rewritten = new DataEvolutionCompactMergeConflictRewriter(table, relation)
        .rewrite(spark, baseSnapshot, latestSnapshot, util.Collections.singletonList(stagedMessage))
      assert(rewritten.isPresent)

      val commit = table.newCommit("rebased-compact")
      try {
        commit.commit(rewritten.get())
      } finally {
        commit.close()
      }

      checkAnswer(
        sql("SELECT id, value, nest.a, nest.b FROM T ORDER BY id"),
        Seq(Row(1, 11, 1300, "z"), Row(2, 21, 2300, "z")))
    }
  }

  test("Paimon Procedure: reject compact rebase when compact lands after rewrite") {
    withTable("T") {
      val table = createCompactMergeRaceTable()
      val relation =
        PaimonRelation.getPaimonRelation(spark.table("T").queryExecution.analyzed)
      val javaSparkContext = new JavaSparkContext(spark.sparkContext)
      val attempts = new AtomicInteger()
      partialUpdate(table, "SELECT * FROM VALUES (1, 10), (2, 20) AS S(id, value)")
      val normalFiles = normalDataFiles(table)
      assert(normalFiles.size == 2)
      val stagedTask = new DataEvolutionNormalCompactTask(
        BinaryRow.EMPTY_ROW,
        normalFiles.asJava,
        util.Collections.emptyList[Range](),
        false
      )
      val taskSnapshot = table.latestSnapshot().get()
      val planned = new AtomicBoolean(false)
      val rewriter = new DataEvolutionCompactMergeConflictRewriter(table, relation)

      val planner: java.util.function.Function[Snapshot, DataEvolutionRewriteExecutor.PlanResult] =
        _ => {
          assert(planned.compareAndSet(false, true), "Replanned after the final batch")
          new DataEvolutionRewriteExecutor.PlanResult(
            util.Collections.singletonList(stagedTask),
            true)
        }
      val configurer: DataEvolutionRewriteExecutor.CommitConfigurer =
        _ => {
          attempts.getAndIncrement() match {
            case 0 =>
              partialUpdate(
                table,
                "SELECT * FROM VALUES (1, 10), (2, 20) AS S(id, value)"
              )
              throw new DataEvolutionRowRangeConflictException("Injected MERGE range conflict.")
            case 1 =>
              val concurrentTask = new DataEvolutionNormalCompactTask(
                BinaryRow.EMPTY_ROW,
                normalDataFiles(table).asJava,
                util.Collections.emptyList[Range](),
                false
              )
              val compactUser = "concurrent-compact"
              val compactMessage = concurrentTask.doCompact(table, compactUser)
              val compactCommit = table.newCommit(compactUser)
              try {
                compactCommit.commit(util.Collections.singletonList(compactMessage))
              } finally {
                compactCommit.close()
              }
              val compactedFile = concurrentTask.compactAfter().get(0)
              assert(table.latestSnapshot().get().commitKind() == CommitKind.COMPACT)
              assert(compactedFile.fileSource().get() == FileSource.COMPACT)
              assert(compactedFile.writeCols().asScala == Seq("id", "value"))

              val mergeFile = partialUpdate(
                table,
                "SELECT * FROM VALUES (1, 11), (2, 21) AS S(id, value)"
              )
              assert(mergeFile.fileSource().get() == FileSource.APPEND)
            case _ =>
          }
        }
      val messageRewriter: DataEvolutionRewriteExecutor.CommitMessageRewriter =
        (session, base, latest, messages) => rewriter.rewrite(session, base, latest, messages)

      assertThatThrownBy(
        () =>
          DataEvolutionRewriteExecutor.execute(
            table,
            taskSnapshot,
            planner,
            javaSparkContext,
            spark,
            configurer,
            messageRewriter
          )).hasMessageContaining("Execute data evolution rewrite failed")

      Assertions.assertThat(attempts.get()).isEqualTo(2)
      checkAnswer(sql("SELECT id, value FROM T ORDER BY id"), Seq(Row(1, 11), Row(2, 21)))
    }
  }

  test("Paimon Procedure: compact rebase range lookup handles high cardinality") {
    val ranges = (0 until 100000).map {
      index =>
        val firstRowId = index.toLong * 3
        new Range(firstRowId, firstRowId + 1)
    }
    val rangeIndex = new CompactRowIdRangeIndex(ranges)

    assert(rangeIndex.firstRowId(0) == Long.box(0))
    assert(rangeIndex.firstRowId(150001) == Long.box(150000))
    assert(rangeIndex.firstRowId(299998) == Long.box(299997))
    assert(rangeIndex.firstRowId(2) == null)
    assert(rangeIndex.firstRowId(300000) == null)
  }

  test("Paimon Procedure: rebase later compact planner batch after partial update") {
    withTable("T") {
      sql("""
            |CREATE TABLE T (id INT, value INT, pt STRING)
            |TBLPROPERTIES (
            |  'bucket' = '-1',
            |  'file.format' = 'avro',
            |  'row-tracking.enabled' = 'true',
            |  'data-evolution.enabled' = 'true',
            |  'compaction.min.file-num' = '2',
            |  'snapshot.num-retained.min' = '1',
            |  'snapshot.num-retained.max' = '1',
            |  'snapshot.time-retained' = '0 ms',
            |  'commit.max-retries' = '2',
            |  'commit.min-retry-wait' = '1 ms',
            |  'commit.max-retry-wait' = '1 ms')
            |PARTITIONED BY (pt)
            |""".stripMargin)
      sql("INSERT INTO T VALUES (1, 10, 'p0')")
      sql("INSERT INTO T VALUES (2, 20, 'p0')")
      sql("INSERT INTO T VALUES (3, 30, 'p1')")
      sql("INSERT INTO T VALUES (4, 40, 'p1')")

      val table = loadTable("T")
      val relation =
        PaimonRelation.getPaimonRelation(spark.table("T").queryExecution.analyzed)
      val updated = new AtomicBoolean(false)

      CompactProcedure.executeDataEvolutionCompaction(
        table,
        relation,
        null,
        null,
        new JavaSparkContext(spark.sparkContext),
        spark,
        Int.box(2),
        _ => {
          if (updated.compareAndSet(false, true)) {
            val updateSnapshot = table.latestSnapshot().get()
            val dataSplits = table
              .newSnapshotReader()
              .withSnapshot(updateSnapshot)
              .read()
              .splits()
              .asScala
              .collect { case split: DataSplit => split }
              .toSeq
            val stagedPartitions = dataSplits.filter {
              split =>
                val liveFiles = split.dataFiles().asScala.map(_.fileName()).toSet
                val bucketPath = table
                  .store()
                  .pathFactory()
                  .bucketPath(split.partition(), split.bucket())
                table
                  .fileIO()
                  .listStatus(bucketPath)
                  .filterNot(_.isDir)
                  .map(_.getPath.getName)
                  .exists(name => !liveFiles.contains(name))
            }
            Assertions.assertThat(stagedPartitions.size).isEqualTo(1)
            val stagedPartition = stagedPartitions.head.partition().getString(0).toString
            val updatePartition = if (stagedPartition == "p0") "p1" else "p0"
            val updateId = if (updatePartition == "p0") 1 else 3
            val firstRowIds = dataSplits
              .flatMap(_.dataFiles().asScala)
              .map(_.nonNullFirstRowId())
              .sorted
            val firstRowId = udf((rowId: Long) => firstRowIds.takeWhile(_ <= rowId).last)
            val updateRows =
              sql(s"SELECT value + 1 AS value, _ROW_ID FROM T WHERE id = $updateId")
                .withColumn("_FIRST_ROW_ID", firstRowId(col("_ROW_ID")))
                .select("value", "_FIRST_ROW_ID", "_ROW_ID")
            val updateMessages =
              DataEvolutionPaimonWriter(table, dataSplits)
                .writePartialFields(updateRows, Seq("value"))

            val writer = PaimonSparkWriter(table)
            writer.commit(
              updateMessages.map(
                _.asInstanceOf[CommitMessageImpl].withCheckFromSnapshot(updateSnapshot.id())))
          }
        }
      )

      checkAnswer(sql("SELECT sum(value), count(*) FROM T"), Seq(Row(101L, 4L)))
    }
  }

  test("Paimon Procedure: abort failed compact rebase files before retry") {
    withTable("T") {
      sql("""
            |CREATE TABLE T (id INT, value INT)
            |TBLPROPERTIES (
            |  'bucket' = '-1',
            |  'file.format' = 'avro',
            |  'row-tracking.enabled' = 'true',
            |  'data-evolution.enabled' = 'true',
            |  'compaction.min.file-num' = '2',
            |  'commit.max-retries' = '3',
            |  'commit.min-retry-wait' = '1 ms',
            |  'commit.max-retry-wait' = '1 ms')
            |""".stripMargin)
      sql("INSERT INTO T VALUES (1, 10)")
      sql("INSERT INTO T VALUES (2, 20)")

      val table = loadTable("T")
      val relation =
        PaimonRelation.getPaimonRelation(spark.table("T").queryExecution.analyzed)
      val attempts = new AtomicInteger()
      var originalStagedFiles = Set.empty[String]
      var firstRetryFiles = Set.empty[String]

      CompactProcedure.executeDataEvolutionCompaction(
        table,
        relation,
        null,
        null,
        new JavaSparkContext(spark.sparkContext),
        spark,
        null,
        _ => {
          val attempt = attempts.getAndIncrement()
          val updateSnapshot = table.latestSnapshot().get()
          val dataSplits = table
            .newSnapshotReader()
            .withSnapshot(updateSnapshot)
            .read()
            .splits()
            .asScala
            .collect { case split: DataSplit => split }
            .toSeq
          val liveFiles =
            dataSplits.flatMap(_.dataFiles().asScala).map(_.fileName()).toSet
          val physicalFiles = dataSplits
            .map(
              split =>
                table
                  .store()
                  .pathFactory()
                  .bucketPath(split.partition(), split.bucket()))
            .distinct
            .flatMap(table.fileIO().listStatus)
            .filterNot(_.isDir)
            .map(_.getPath.getName)
            .toSet
          val stagedFiles = physicalFiles -- liveFiles
          if (attempt == 0) {
            originalStagedFiles = stagedFiles
            assert(originalStagedFiles.nonEmpty)
          } else if (attempt == 1) {
            firstRetryFiles = stagedFiles -- originalStagedFiles
            assert(firstRetryFiles.nonEmpty)
          } else {
            assert(firstRetryFiles.forall(file => !physicalFiles.contains(file)))
          }

          if (attempt < 2) {
            val firstRowIds = dataSplits
              .flatMap(_.dataFiles().asScala)
              .map(_.nonNullFirstRowId())
              .sorted
            val firstRowId = udf((rowId: Long) => firstRowIds.takeWhile(_ <= rowId).last)
            val updateRows = sql("SELECT value + 1 AS value, _ROW_ID FROM T WHERE id = 1")
              .withColumn("_FIRST_ROW_ID", firstRowId(col("_ROW_ID")))
              .select("value", "_FIRST_ROW_ID", "_ROW_ID")
            val updateMessages =
              DataEvolutionPaimonWriter(table, dataSplits)
                .writePartialFields(updateRows, Seq("value"))

            val writer = PaimonSparkWriter(table)
            writer.commit(
              updateMessages.map(
                _.asInstanceOf[CommitMessageImpl].withCheckFromSnapshot(updateSnapshot.id())))
          }
        }
      )

      // The third attempt commits the final batch; do not recompact the rebased outputs.
      Assertions.assertThat(attempts.get()).isEqualTo(3)
      Assertions.assertThat(firstRetryFiles.nonEmpty).isTrue
      checkAnswer(sql("SELECT id, value FROM T ORDER BY id"), Seq(Row(1, 12), Row(2, 20)))
    }
  }

  test("Paimon Procedure: reject legacy row id rewrite for empty data evolution table") {
    withTable("T") {
      sql("""
            |CREATE TABLE T (id INT, value STRING)
            |TBLPROPERTIES (
            |  'bucket' = '-1',
            |  'row-tracking.enabled' = 'true',
            |  'data-evolution.enabled' = 'true',
            |  'deletion-vectors.enabled' = 'true')
            |""".stripMargin)

      val exception = intercept[IllegalArgumentException] {
        sql(
          "CALL sys.compact(table => 'T', options => " +
            "'data-evolution.compaction.rewrite-row-ids=true')").collect()
      }
      Assertions
        .assertThat(exception.getMessage)
        .contains("data-evolution.compaction.rewrite-row-ids=true")
        .contains("materialize_deletion_vectors")
    }
  }

  test("Paimon Procedure: materialize deletion vectors enables snapshot expiration") {
    withTable("T") {
      sql("""
            |CREATE TABLE T (id INT, value STRING)
            |TBLPROPERTIES (
            |  'bucket' = '-1',
            |  'write-only' = 'true',
            |  'snapshot.num-retained.min' = '1',
            |  'snapshot.num-retained.max' = '1',
            |  'snapshot.time-retained' = '0 ms',
            |  'row-tracking.enabled' = 'true',
            |  'data-evolution.enabled' = 'true',
            |  'deletion-vectors.enabled' = 'true')
            |""".stripMargin)
      sql("INSERT INTO T VALUES (1, 'one'), (2, 'two')")
      sql("DELETE FROM T WHERE id = 1")

      checkAnswer(sql("CALL sys.materialize_deletion_vectors(table => 'T')"), Row(true) :: Nil)

      val table = loadTable("T")
      Assertions
        .assertThat(table.snapshotManager().earliestSnapshotId())
        .isEqualTo(table.snapshotManager().latestSnapshotId())
      Assertions.assertThat(deletionVectorCardinality(table)).isEqualTo(0)
      checkAnswer(sql("SELECT id, value FROM T"), Row(2, "two") :: Nil)
    }
  }

  test("Paimon Procedure: preserve deletion vectors across compact planner batches") {
    withTable("T") {
      sql("""
            |CREATE TABLE T (id INT, value STRING, pt STRING)
            |TBLPROPERTIES (
            |  'bucket' = '-1',
            |  'write-only' = 'false',
            |  'snapshot.num-retained.min' = '1',
            |  'snapshot.num-retained.max' = '1',
            |  'snapshot.time-retained' = '0 ms',
            |  'row-tracking.enabled' = 'true',
            |  'data-evolution.enabled' = 'true',
            |  'deletion-vectors.enabled' = 'true',
            |  'compaction.min.file-num' = '2')
            |PARTITIONED BY (pt)
            |""".stripMargin)
      sql("INSERT INTO T VALUES (0, 'value-0', 'p0')")
      sql("INSERT INTO T VALUES (1, 'value-1', 'p0')")
      sql("INSERT INTO T VALUES (2, 'value-2', 'p1')")
      sql("INSERT INTO T VALUES (3, 'value-3', 'p0')")
      sql("INSERT INTO T VALUES (4, 'value-4', 'p0')")
      sql("DELETE FROM T WHERE pt = 'p0' AND id IN (0, 3)")

      val table = loadTable("T")
      Assertions.assertThat(deletionVectorIndexFileCount(table)).isEqualTo(1)
      val snapshotBefore = lastSnapshotId(table)

      executeDataEvolutionCompaction(
        table.copy(Map("deletion-vector.index-file.target-size" -> "1 b").asJava),
        candidateFilesPerBatch = 2)

      Assertions.assertThat(lastSnapshotId(table)).isEqualTo(snapshotBefore + 2)
      Assertions
        .assertThat(table.snapshotManager().earliestSnapshotId())
        .isEqualTo(table.snapshotManager().latestSnapshotId())
      Assertions.assertThat(deletionVectorCardinality(table)).isEqualTo(2)
      checkAnswer(
        sql("SELECT id, pt, _ROW_ID FROM T ORDER BY id"),
        Seq(Row(1, "p0", 1L), Row(2, "p1", 2L), Row(4, "p0", 4L))
      )
    }
  }

  test("Paimon Procedure: clean outputs of failed deletion vector rewrite partitions") {
    withTable("T") {
      sql("""
            |CREATE TABLE T (id INT, value STRING)
            |TBLPROPERTIES (
            |  'bucket' = '-1', 'row-tracking.enabled' = 'true',
            |  'data-evolution.enabled' = 'true', 'deletion-vectors.enabled' = 'true')
            |""".stripMargin)
      sql("INSERT INTO T VALUES (0, 'zero')")
      sql("INSERT INTO T VALUES (1, 'one')")
      sql("DELETE FROM T WHERE id = 0")
      val table = loadTable("T").copy(Map("deletion-vector.index-file.target-size" -> "1 b").asJava)
      val snapshot = table.latestSnapshot().get()
      val compact = new DataEvolutionNormalCompactTask(
        BinaryRow.EMPTY_ROW,
        normalDataFiles(table).asJava,
        util.Collections.emptyList[Range](),
        false).doCompact(table, "failed-dv-rewrite")
      val tasks = new DataEvolutionDeletionVectorRewritePlanner(table, snapshot)
        .plan(util.Collections.singletonList(compact))
      val serializer = new DataEvolutionDeletionVectorRewriteTask.Serializer()
      val taskBytes = serializer.serialize(tasks.get(0))
      val handler = table.store().newIndexFileHandler()
      val oldIndex = handler.scan(snapshot, DELETION_VECTORS_INDEX, BinaryRow.EMPTY_ROW, 0).get(0)
      val directory = handler.dvIndex(BinaryRow.EMPTY_ROW, 0).path(oldIndex).getParent
      def indexFiles(): Set[Path] = table.fileIO().listStatus(directory).map(_.getPath).toSet
      val filesBefore = indexFiles()

      // The first rewrite writes a file; deserializing the following task then fails.
      assertThatThrownBy(
        () =>
          DataEvolutionRewriteExecutor.rewriteDeletionVectorPartition(
            table,
            util.Arrays.asList(taskBytes, Array.emptyByteArray).iterator(),
            null))
        .isInstanceOf(classOf[java.io.IOException])
      Assertions.assertThat(indexFiles()).isEqualTo(filesBefore)

      Seq("success", "failure", "cancel").foreach {
        outcome =>
          val module = Class.forName("org.apache.spark.TaskContext$").getField("MODULE$").get(null)
          val context = module.getClass.getMethod("empty").invoke(module).asInstanceOf[TaskContext]
          val messages = DataEvolutionRewriteExecutor.rewriteDeletionVectorPartition(
            table,
            util.Collections.singletonList(taskBytes).iterator(),
            context)
          assert(!messages.isEmpty)
          val outputs = indexFiles() -- filesBefore
          assert(outputs.nonEmpty)
          if (outcome == "failure") {
            context.getClass
              .getMethod("markTaskFailed", classOf[Throwable])
              .invoke(context, new IllegalStateException("Injected failure"))
          } else if (outcome == "cancel") {
            context.getClass.getMethod("markInterrupted", classOf[String]).invoke(context, "cancel")
          }
          context.getClass.getMethod("markTaskCompleted", classOf[Option[_]]).invoke(context, None)
          if (outcome == "success") {
            Assertions.assertThat(indexFiles()).isEqualTo(filesBefore ++ outputs)
            outputs.foreach(table.fileIO().deleteQuietly)
          } else {
            Assertions.assertThat(indexFiles()).isEqualTo(filesBefore)
          }
      }
      Assertions.assertThat(lastSnapshotId(table)).isEqualTo(snapshot.id())
      Assertions.assertThat(deletionVectorCardinality(table)).isEqualTo(1)
      checkAnswer(sql("SELECT id, value FROM T"), Seq(Row(1, "one")))
    }
  }

  test("Paimon Procedure: retry distributed deletion vector preparation") {
    withTable("T") {
      sql("""
            |CREATE TABLE T (id INT, value STRING)
            |TBLPROPERTIES (
            |  'bucket' = '-1', 'row-tracking.enabled' = 'true',
            |  'data-evolution.enabled' = 'true', 'deletion-vectors.enabled' = 'true',
            |  'commit.min-retry-wait' = '1 ms', 'commit.max-retry-wait' = '1 ms')
            |""".stripMargin)
      sql("INSERT INTO T VALUES (0, 'zero')")
      sql("INSERT INTO T VALUES (1, 'one')")
      sql("DELETE FROM T WHERE id = 0")
      val table = loadTable("T").copy(Map("deletion-vector.index-file.target-size" -> "1 b").asJava)
      val snapshot = table.latestSnapshot().get()
      val task = new DataEvolutionNormalCompactTask(
        BinaryRow.EMPTY_ROW,
        normalDataFiles(table).asJava,
        util.Collections.emptyList[Range](),
        false)
      val attempts = new AtomicInteger()
      val abortedIndexes = new util.ArrayList[IndexFileMeta]()
      val configurer = new DataEvolutionRewriteExecutor.CommitConfigurer {
        override def configure(commit: TableCommitImpl): Unit = {}

        override def prepareMessages(base: Snapshot, messages: util.List[CommitMessage]): Unit = {
          if (attempts.getAndIncrement() == 0) {
            messages.asScala.foreach(
              message =>
                abortedIndexes.addAll(
                  message.asInstanceOf[CommitMessageImpl].compactIncrement().newIndexFiles()))
            throw new DataEvolutionRowRangeConflictException("Injected DV preparation conflict.")
          }
        }
      }
      DataEvolutionRewriteExecutor.execute(
        table,
        snapshot,
        _ =>
          new DataEvolutionRewriteExecutor.PlanResult(util.Collections.singletonList(task), true),
        new JavaSparkContext(spark.sparkContext),
        spark,
        configurer,
        (_, _, _, messages) => util.Optional.of(messages)
      )

      Assertions.assertThat(attempts.get()).isEqualTo(2)
      assert(!abortedIndexes.isEmpty)
      val index = table.store().newIndexFileHandler().dvIndex(BinaryRow.EMPTY_ROW, -1)
      abortedIndexes.asScala.foreach(file => assert(!index.exists(file)))
      Assertions.assertThat(deletionVectorCardinality(table)).isEqualTo(1)
      checkAnswer(sql("SELECT id, value FROM T"), Seq(Row(1, "one")))
    }
  }

  test("Paimon Procedure: equal-range DV rewrite follows the configured bitmap format") {
    withTable("T") {
      sql("""CREATE TABLE T (id INT, value STRING) TBLPROPERTIES (
            |'bucket'='-1', 'row-tracking.enabled'='true',
            |'data-evolution.enabled'='true', 'deletion-vectors.enabled'='true')
            |""".stripMargin)
      sql(
        "INSERT INTO T SELECT /*+ COALESCE(1) */ * FROM VALUES (0, 'zero'), (1, 'one') AS s(id, value)")
      sql("DELETE FROM T WHERE id = 0")
      sql("ALTER TABLE T SET TBLPROPERTIES ('deletion-vectors.bitmap64'='true')")
      val table = loadTable("T")
      val files = normalDataFiles(table)
      assert(files.size == 1)
      val task = new DataEvolutionNormalCompactTask(
        BinaryRow.EMPTY_ROW,
        files.asJava,
        util.Collections.emptyList[Range](),
        false)
      DataEvolutionRewriteExecutor.execute(
        table,
        table.latestSnapshot().get(),
        _ =>
          new DataEvolutionRewriteExecutor.PlanResult(util.Collections.singletonList(task), true),
        new JavaSparkContext(spark.sparkContext),
        spark,
        new DataEvolutionRewriteExecutor.CommitConfigurer {
          override def configure(commit: TableCommitImpl): Unit = {}
        }
      )
      checkAnswer(sql("SELECT id, value FROM T"), Seq(Row(1, "one")))
      sql("DELETE FROM T WHERE id = 1")
      checkAnswer(sql("SELECT * FROM T"), Seq.empty)
    }
  }

  Seq(false, true).foreach {
    externalIndex =>
      val suffix = if (externalIndex) " with external index root" else ""
      test(s"Paimon Procedure: recover outputs after a distributed DV rewrite job fails$suffix") {
        withTempDir {
          externalRoot =>
            withTable("T") {
              val externalOption =
                if (externalIndex) s", 'global-index.external-path' = '${externalRoot.toURI}'"
                else ""
              sql(
                s"""
                   |CREATE TABLE T (id INT, value STRING)
                   |TBLPROPERTIES (
                   |  'bucket' = '-1', 'row-tracking.enabled' = 'true',
                   |  'data-evolution.enabled' = 'true', 'deletion-vectors.enabled' = 'true'$externalOption)
                   |""".stripMargin)
              (0 until 4).foreach(id => sql(s"INSERT INTO T VALUES ($id, 'value-$id')"))
              sql("DELETE FROM T WHERE id = 0")
              sql("DELETE FROM T WHERE id = 2")
              val table =
                loadTable("T").copy(Map("deletion-vector.index-file.target-size" -> "1 b").asJava)
              val snapshot = table.latestSnapshot().get()
              val files = normalDataFiles(table).sortBy(_.nonNullFirstRowId())
              val compact: Seq[DataEvolutionCompactTask] = Seq(0, 2).map(
                first =>
                  new DataEvolutionNormalCompactTask(
                    BinaryRow.EMPTY_ROW,
                    files.slice(first, first + 2).asJava,
                    util.Collections.emptyList[Range](),
                    false))
              val handler = table.store().newIndexFileHandler()
              val index = handler.dvIndex(BinaryRow.EMPTY_ROW, UNAWARE_BUCKET)
              val oldIndexes =
                handler.scan(snapshot, DELETION_VECTORS_INDEX, BinaryRow.EMPTY_ROW, UNAWARE_BUCKET)
              Assertions.assertThat(oldIndexes.size()).isEqualTo(2)
              val unreadable =
                oldIndexes.asScala.find(_.dvRanges().containsKey(files(2).fileName())).get
              val readable =
                oldIndexes.asScala.find(_.dvRanges().containsKey(files.head.fileName())).get
              val directory = index.path(unreadable).getParent
              def indexFiles(): Set[Path] =
                table.fileIO().listStatus(directory).map(_.getPath).toSet
              val before = indexFiles()
              // Advance the head so the rewriter supplies a staged retry artifact before DV preparation.
              sql("INSERT INTO T VALUES (4, 'four')")
              val latest = table.latestSnapshot().get().id()
              val retryFile = new AtomicReference[Path]()
              val failingTable = new AppendOnlyFileStoreTable(
                new DvRewriteFailureFileIO(
                  index.path(unreadable).toString,
                  index.path(readable).toString),
                table.location(),
                table.schema(),
                table.catalogEnvironment())
              DvRewriteFailure.firstTaskCompleted = new CountDownLatch(1)
              try {
                withSQLConf("spark.sql.shuffle.partitions" -> "2") {
                  assertThatThrownBy(
                    () =>
                      DataEvolutionRewriteExecutor.execute(
                        failingTable,
                        snapshot,
                        _ => new DataEvolutionRewriteExecutor.PlanResult(compact.asJava, true),
                        new JavaSparkContext(spark.sparkContext),
                        spark,
                        new DataEvolutionRewriteExecutor.CommitConfigurer {
                          override def configure(commit: TableCommitImpl): Unit = {}
                        },
                        (_, _, _, messages) => {
                          val rewritten = new util.ArrayList[CommitMessage](messages)
                          val write = table.newBatchWriteBuilder().newWrite()
                          try {
                            write.write(
                              GenericRow.of(Int.box(99), BinaryString.fromString("retry-artifact")))
                            val artifacts = write.prepareCommit()
                            val artifact = artifacts.get(0).asInstanceOf[CommitMessageImpl]
                            retryFile.set(
                              table
                                .store()
                                .pathFactory()
                                .createDataFilePathFactory(artifact.partition(), artifact.bucket())
                                .toPath(artifact.newFilesIncrement().newFiles().get(0)))
                            rewritten.add(
                              new CommitMessageImpl(
                                artifact.partition(),
                                UNAWARE_BUCKET,
                                null,
                                artifact.newFilesIncrement(),
                                CompactIncrement.emptyIncrement()))
                          } finally {
                            write.close()
                          }
                          assert(table.fileIO().exists(retryFile.get()))
                          util.Optional.of(rewritten)
                        }
                      ))
                    .hasStackTraceContaining(classOf[SparkException].getName)
                    .hasStackTraceContaining("Injected DV read failure")
                }
              } finally {
                DvRewriteFailure.firstTaskCompleted.countDown()
              }
              assert(retryFile.get() != null && !table.fileIO().exists(retryFile.get()))
              Assertions.assertThat(lastSnapshotId(table)).isEqualTo(latest)
              val orphanIndexes = indexFiles() -- before
              assert(orphanIndexes.nonEmpty)
              // The other partition already succeeded. Exercise the documented orphan-file recovery path.
              new LocalOrphanFilesClean(table, System.currentTimeMillis() + 60000).clean()
              if (externalIndex) {
                Assertions.assertThat(indexFiles()).isEqualTo(before ++ orphanIndexes)
                // This isolated fixture records the failed attempt's outputs. Reclaim only those paths.
                orphanIndexes.foreach(table.fileIO().deleteQuietly)
              }
              Assertions.assertThat(indexFiles()).isEqualTo(before)
              checkAnswer(sql("SELECT id FROM T"), Seq(Row(1), Row(3), Row(4)))
            }
        }
      }
  }

  private def createCompactMergeRaceTable(): FileStoreTable = {
    sql("""
          |CREATE TABLE T (id INT, value INT, picture BINARY)
          |TBLPROPERTIES (
          |  'bucket' = '-1',
          |  'row-tracking.enabled' = 'true',
          |  'data-evolution.enabled' = 'true',
          |  'blob-field' = 'picture',
          |  'compaction.min.file-num' = '2',
          |  'commit.max-retries' = '3',
          |  'commit.min-retry-wait' = '1 ms',
          |  'commit.max-retry-wait' = '1 ms')
          |""".stripMargin)
    sql("""
          |INSERT INTO T
          |SELECT /*+ REPARTITION(1) */ id, value, CAST(NULL AS BINARY)
          |FROM VALUES (1, 10), (2, 20) AS S(id, value)
          |""".stripMargin)
    loadTable("T")
  }

  private def partialUpdate(table: FileStoreTable, sourceQuery: String): DataFileMeta = {
    sql(sourceQuery).createOrReplaceTempView("merge_source")
    try {
      sql("""
            |MERGE INTO T
            |USING merge_source AS S
            |ON T.id = S.id
            |WHEN MATCHED THEN UPDATE SET T.id = S.id, T.value = S.value
            |""".stripMargin)
    } finally {
      spark.catalog.dropTempView("merge_source")
    }
    latestNormalDataFile(table)
  }

  /** Like [[partialUpdate]] but with an explicit SET list, so sub-field targets can be used. */
  private def nestedPartialUpdate(
      table: FileStoreTable,
      setList: String,
      sourceQuery: String): DataFileMeta = {
    sql(sourceQuery).createOrReplaceTempView("merge_source")
    try {
      sql(s"""
             |MERGE INTO T
             |USING merge_source AS S
             |ON T.id = S.id
             |WHEN MATCHED THEN UPDATE SET $setList
             |""".stripMargin)
    } finally {
      spark.catalog.dropTempView("merge_source")
    }
    latestNormalDataFile(table)
  }

  private def latestNormalDataFile(table: FileStoreTable): DataFileMeta = {
    table
      .store()
      .newScan()
      .withSnapshot(table.latestSnapshot().get())
      .withKind(ScanMode.DELTA)
      .plan()
      .files(FileKind.ADD)
      .asScala
      .map(_.file())
      .find(file => !BlobFileFormat.isBlobFile(file.fileName()))
      .get
  }

  private def normalDataFiles(table: FileStoreTable): Seq[DataFileMeta] = {
    table
      .newSnapshotReader()
      .read()
      .dataSplits()
      .asScala
      .flatMap(_.dataFiles().asScala)
      .filterNot(file => BlobFileFormat.isBlobFile(file.fileName()))
      .sortBy(_.maxSequenceNumber())
      .toSeq
  }

  private def executeDataEvolutionCompaction(
      table: FileStoreTable,
      candidateFilesPerBatch: Int): Unit = {
    CompactProcedure.executeDataEvolutionCompaction(
      table,
      p0PartitionPredicate(table),
      null,
      new JavaSparkContext(spark.sparkContext),
      spark,
      Int.box(candidateFilesPerBatch)
    )
  }

  private def executeDeletionVectorMaterialization(
      table: FileStoreTable,
      deletionFilesPerBatch: Int): Unit = {
    MaterializeDeletionVectorsProcedure.executeDeletionVectorMaterialization(
      table,
      p0PartitionPredicate(table),
      new JavaSparkContext(spark.sparkContext),
      spark,
      Int.box(deletionFilesPerBatch)
    )
  }

  private def p0PartitionPredicate(table: FileStoreTable): PartitionPredicate = {
    val partitionPredicate = PartitionPredicate.fromMap(
      table.schema().logicalPartitionType(),
      util.Collections.singletonMap("pt", "p0"),
      table.coreOptions().partitionDefaultName()
    )
    partitionPredicate
  }

  private def deletionVectorIndexFileCount(table: FileStoreTable): Int = {
    table
      .store()
      .newIndexFileHandler()
      .scan(table.latestSnapshot().get(), DELETION_VECTORS_INDEX)
      .size()
  }

  private def deletionVectorCardinality(table: FileStoreTable): Long = {
    table
      .store()
      .newIndexFileHandler()
      .scan(table.latestSnapshot().get(), DELETION_VECTORS_INDEX)
      .asScala
      .flatMap(entry => Option(entry.indexFile().dvRanges()).toSeq)
      .flatMap(_.values().asScala)
      .flatMap(meta => Option(meta.cardinality()).map(_.longValue()))
      .sum
  }
}

private object DvRewriteFailure {
  @volatile var firstTaskCompleted = new CountDownLatch(1)
}

private class DvRewriteFailureFileIO(unreadable: String, readable: String) extends LocalFileIO {
  override def newInputStream(path: Path): SeekableInputStream = {
    if (path.toString == readable && TaskContext.get() != null) {
      TaskContext.get().addTaskCompletionListener[Unit] {
        completed =>
          if (!completed.isInterrupted()) {
            DvRewriteFailure.firstTaskCompleted.countDown()
          }
      }
    }
    if (path.toString == unreadable) {
      if (!DvRewriteFailure.firstTaskCompleted.await(30, TimeUnit.SECONDS)) {
        throw new IOException("Timed out waiting for the successful DV rewrite task")
      }
      throw new IOException("Injected DV read failure")
    }
    super.newInputStream(path)
  }
}

class FailingAppendCompactCallback extends CommitCallback {

  override def call(context: CommitCallback.Context): Unit = {
    if (context.snapshot.commitKind() == CommitKind.COMPACT) {
      throw new RuntimeException("Injected append compact post-commit failure")
    }
  }

  override def retry(committable: ManifestCommittable): Unit = {}

  override def close(): Unit = {}
}

private object CheckedAppendCompactFailure {
  @volatile var paths: Seq[Path] = Seq.empty
}

class CheckedAppendCompactFailureCallback extends CommitCallback {

  private var table: FileStoreTable = _

  override def setTable(table: FileStoreTable): Unit = {
    this.table = table
  }

  override def call(context: CommitCallback.Context): Unit = {
    if (context.snapshot.commitKind() == CommitKind.COMPACT) {
      if (context.snapshot.commitIdentifier() == 0L) {
        CheckedAppendCompactFailure.paths = table
          .newSnapshotReader()
          .withSnapshot(context.snapshot)
          .read()
          .dataSplits()
          .asScala
          .flatMap(
            split =>
              split.dataFiles().asScala.map(file => new Path(split.bucketPath(), file.fileName())))
          .toList
      } else if (context.snapshot.commitIdentifier() == 1L) {
        throw new IOException("Injected checked append compact callback failure")
      }
    }
  }

  override def retry(committable: ManifestCommittable): Unit = {}

  override def close(): Unit = {}
}

class AppendAfterFirstCompactCallback extends CommitCallback {

  private var table: FileStoreTable = _

  override def setTable(table: FileStoreTable): Unit = {
    this.table = table
  }

  override def call(context: CommitCallback.Context): Unit = {
    if (
      context.snapshot.commitKind() == CommitKind.COMPACT &&
      context.snapshot.commitIdentifier() == 0L
    ) {
      append(998)
      append(999)
    }
  }

  protected def append(id: Int): Unit = {
    val builder = table
      .copy(Map("write-only" -> "true", "commit.callbacks" -> "").asJava)
      .newBatchWriteBuilder()
    val write = builder.newWrite()
    try {
      write.write(GenericRow.of(Integer.valueOf(id)))
      val messages = write.prepareCommit()
      val commit = builder.newCommit()
      try {
        commit.commit(messages)
      } finally {
        commit.close()
      }
    } finally {
      write.close()
    }
  }

  override def retry(committable: ManifestCommittable): Unit = {}

  override def close(): Unit = {}
}

class AppendThenFailCompactCallback extends AppendAfterFirstCompactCallback {
  override def call(context: CommitCallback.Context): Unit = {
    if (context.snapshot.commitKind() == CommitKind.COMPACT) {
      append(999)
      throw new RuntimeException("Injected append compact failure after another writer committed")
    }
  }
}
