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

import org.apache.paimon.data.{BinaryRow, BinaryRowWriter, BinaryString, GenericRow}
import org.apache.paimon.io.DataFileMeta
import org.apache.paimon.manifest.{FileKind, ManifestEntry}
import org.apache.paimon.spark.{PaimonSparkTestBase, SparkTable}
import org.apache.paimon.stats.SimpleStats
import org.apache.paimon.table.FormatTable
import org.apache.paimon.table.sink.CommitMessageImpl

import org.apache.spark.sql.catalyst.expressions.GenericInternalRow
import org.apache.spark.sql.connector.catalog.Identifier
import org.apache.spark.sql.streaming.StreamTest
import org.apache.spark.unsafe.types.UTF8String
import org.assertj.core.api.Assertions
import org.mockito.Mockito.{mock, when}

import scala.collection.JavaConverters._

/** Test compact manifest procedure. See [[CompactManifestProcedure]]. */
class CompactManifestProcedureTest extends PaimonSparkTestBase with StreamTest {

  for (partitioned <- Seq(true, false)) {
    test(s"Paimon Procedure: distributed manifest grouping partitioned=$partitioned") {
      val partitionClause = if (partitioned) "PARTITIONED BY (dt)" else ""
      spark.sql(
        s"""
           |CREATE TABLE T (id INT, dt INT) USING paimon
           |$partitionClause
           |TBLPROPERTIES ('bucket'='8', 'bucket-key'='id', 'manifest.target-file-size'='8 mb')
           |""".stripMargin)
      val table = loadTable("T")
      val entries = (0 until (if (partitioned) 4 else 1)).flatMap {
        partition =>
          val row = new BinaryRow(if (partitioned) 1 else 0)
          val writer = new BinaryRowWriter(row)
          if (partitioned) writer.writeInt(0, partition)
          writer.complete()
          (0 until 64).map {
            i =>
              val file = DataFileMeta.forAppend(
                s"file-$partition-$i.avro",
                1,
                1,
                SimpleStats.EMPTY_STATS,
                0,
                0,
                0,
                new java.util.ArrayList[String](),
                null,
                null,
                null,
                null,
                null,
                null)
              ManifestEntry.create(FileKind.ADD, row, i % 8, 8, file)
          }
      }
      val manifest = table.store().manifestFileFactory().create()
      // Matching ADD/DELETE entries can be in different input manifests.
      val deleted = entries.zipWithIndex.collect { case (entry, i) if i % 7 == 0 => entry }
      val deletes = deleted.map(
        entry =>
          ManifestEntry.create(FileKind.DELETE, entry.partition(), entry.bucket(), 8, entry.file()))
      val expected = entries.filterNot(entry => deleted.contains(entry))
      val ordered = entries.reverse ++ deletes
      val inputs = ordered
        .grouped(16)
        .flatMap(es => manifest.write(es.asJava).asScala)
        .toList
      val outputs = DistributedManifestMerger.merge(spark, table, inputs.asJava, 8).asScala
      val contents =
        outputs.map(meta => manifest.read(meta.fileName(), meta.fileSize()).asScala.toSeq)
      contents.foreach {
        entries =>
          assert(entries.forall(_.kind() == FileKind.ADD))
          entries.groupBy(_.partition()).values.foreach {
            partitionEntries =>
              val buckets = partitionEntries.map(_.bucket())
              val bucketRuns = buckets.zipWithIndex.filter {
                case (bucket, index) => index == 0 || buckets(index - 1) != bucket
              }
              assert(bucketRuns.size == buckets.distinct.size)
          }
      }
      assert(contents.flatten.size == expected.size)
      def byBucket(files: Seq[ManifestEntry]) =
        files.groupBy(e => (e.partition(), e.bucket())).map {
          case (key, group) => key -> group.map(_.identifier())
        }
      assert(byBucket(contents.flatten.toSeq) == byBucket(expected.reverse))
      // Input and target file sizes ensure one small output per nonempty merge task.
      assert(outputs.size > 1)
      val groupedFiles = contents.zipWithIndex
        .flatMap {
          case (es, index) =>
            es.map(
              entry => (if (partitioned) entry.partition().getInt(0) else entry.bucket(), index))
        }
        .groupBy(_._1)
      assert(groupedFiles.size == (if (partitioned) 4 else 8))
      groupedFiles.values.foreach(files => assert(files.map(_._2).distinct.size == 1))
    }
  }

  for (distributed <- Seq(false, true)) {
    test(s"Paimon Procedure: compact manifest distributed=$distributed") {
      spark.sql(s"""
                   |CREATE TABLE T (id INT, value STRING, dt STRING, hh INT)
                   |TBLPROPERTIES ('bucket'='-1', 'write-only'='true', 'compaction.min.file-num'='2')
                   |PARTITIONED BY (dt, hh)
                   |""".stripMargin)

      spark.sql(s"INSERT INTO T VALUES (5, '5', '2024-01-02', 0), (6, '6', '2024-01-02', 1)")
      spark.sql(s"INSERT OVERWRITE T VALUES (5, '5', '2024-01-02', 0), (6, '6', '2024-01-02', 1)")
      spark.sql(s"INSERT OVERWRITE T VALUES (5, '5', '2024-01-02', 0), (6, '6', '2024-01-02', 1)")
      spark.sql(s"INSERT OVERWRITE T VALUES (5, '5', '2024-01-02', 0), (6, '6', '2024-01-02', 1)")

      var rows = spark.sql("SELECT sum(num_deleted_files) FROM `T$manifests`").collectAsList()
      Assertions.assertThat(rows.get(0).getLong(0)).isEqualTo(6L)
      val before = spark.sql("SELECT * FROM T").collect().toSeq
      spark.sql(
        s"CALL sys.compact_manifest(table => 'T', distributed => $distributed, options => 'parallelism=2')")
      checkAnswer(spark.sql("SELECT * FROM T"), before)
      rows = spark.sql("SELECT sum(num_deleted_files) FROM `T$manifests`").collectAsList()
      Assertions.assertThat(rows.get(0).getLong(0)).isEqualTo(0L)
    }
  }
  test("Paimon Procedure: distributed manifest compaction of a non-partitioned bucketed table") {
    spark.sql("""
                |CREATE TABLE T (id INT, value STRING) USING paimon
                |TBLPROPERTIES ('primary-key'='id', 'bucket'='8', 'write-only'='true',
                |'manifest.target-file-size'='8 mb', 'manifest.merge-min-count'='100')
                |""".stripMargin)
    spark.sql("INSERT INTO T SELECT CAST(id AS INT), CAST(id AS STRING) FROM range(128)")
    spark.sql("INSERT OVERWRITE T SELECT CAST(id AS INT), CONCAT('new-', id) FROM range(128)")
    val before = spark.sql("SELECT * FROM T").collect().toSeq
    assert(before.size == 128)
    assert(spark.sql("SELECT sum(num_deleted_files) FROM `T$manifests`").head().getLong(0) > 0)
    spark.sql(
      "CALL sys.compact_manifest(table => 'T', distributed => true, options => 'parallelism=8')")
    checkAnswer(spark.sql("SELECT * FROM T"), before)
    assert(spark.sql("SELECT sum(num_deleted_files) FROM `T$manifests`").head().getLong(0) == 0)
    // With a large manifest target size, multiple tiny outputs mean multiple nonempty merge tasks.
    assert(spark.sql("SELECT * FROM `T$manifests`").collect().length > 1)
  }

  test("Paimon Procedure: preserve fixed-bucket precedence for tied sequence numbers") {
    spark.sql("""
                |CREATE TABLE T (id INT, value STRING) USING paimon
                |TBLPROPERTIES ('primary-key'='id', 'bucket'='1', 'write-only'='true',
                |'file.format'='avro')
                |""".stripMargin)
    val table = loadTable("T")
    // Prepare both writers against the empty table so their L0 sequence numbers tie.
    val pending = Seq("alpha", "beta").map {
      value =>
        val builder = table.newBatchWriteBuilder()
        val writer = builder.newWrite()
        try {
          writer.write(GenericRow.of(Int.box(1), BinaryString.fromString(value)))
          val messages = writer.prepareCommit()
          val file =
            messages.get(0).asInstanceOf[CommitMessageImpl].newFilesIncrement().newFiles().get(0)
          assert(file.level() == 0 && file.maxSequenceNumber() == 0)
          (file.fileName(), builder, messages)
        } finally {
          writer.close()
        }
    }
    // Commit in the opposite order to the file names.
    pending.sortBy(_._1).reverse.foreach {
      case (_, builder, messages) =>
        val commit = builder.newCommit()
        try {
          commit.commit(messages)
        } finally {
          commit.close()
        }
    }
    val before = spark.sql("SELECT * FROM T").collect().toSeq
    assert(before.size == 1)
    val snapshot = table.snapshotManager().latestSnapshotId()
    spark.sql(
      "CALL sys.compact_manifest(table => 'T', distributed => true, options => 'parallelism=1')")
    assert(table.snapshotManager().latestSnapshotId() == snapshot + 1)
    checkAnswer(spark.sql("SELECT * FROM T"), before)
  }

  test("Paimon Procedure: reject postpone compaction without changing its snapshot or data") {
    spark.sql("""
                |CREATE TABLE T (id INT, value STRING) USING paimon
                |TBLPROPERTIES ('primary-key'='id', 'bucket'='-2', 'file.format'='avro',
                |'postpone.batch-write-fixed-bucket'='false')
                |""".stripMargin)
    spark.sql("INSERT INTO T VALUES (1, 'old')")
    spark.sql("INSERT INTO T VALUES (1, 'new')")
    val table = loadTable("T")
    val snapshot = table.snapshotManager().latestSnapshot()
    val manifest = table.store().manifestFileFactory().create()
    val buckets = table
      .store()
      .manifestListFactory()
      .create()
      .readDataManifests(snapshot)
      .asScala
      .flatMap(meta => manifest.read(meta.fileName()).asScala.map(_.bucket()))
    assert(buckets == Seq(-2, -2))

    withSQLConf("spark.paimon.postpone.merge-on-read" -> "true") {
      val before = spark.sql("SELECT * FROM T").collect().toSeq
      for (options <- Seq("", ", options => 'bucket=1,parallelism=1'")) {
        val failure = intercept[Exception] {
          spark.sql(s"CALL sys.compact_manifest(table => 'T', distributed => true$options)")
        }
        assert(failure.getMessage.contains("does not support postpone-bucket"))
        assert(table.snapshotManager().latestSnapshotId() == snapshot.id())
        checkAnswer(spark.sql("SELECT * FROM T"), before)
      }
    }
  }

  test("Paimon Procedure: no-op distributed compaction leaves snapshot and manifests unchanged") {
    spark.sql("CREATE TABLE T (id INT) USING paimon TBLPROPERTIES ('bucket'='-1')")
    spark.sql("INSERT INTO T VALUES (1)")
    val table = loadTable("T")
    val snapshot = table.snapshotManager().latestSnapshotId()
    val manifests = spark.sql("SELECT * FROM `T$manifests`").collect().toSeq
    for (_ <- 0 until 2) {
      spark.sql("CALL sys.compact_manifest(table => 'T', distributed => true)")
      assert(table.snapshotManager().latestSnapshotId() == snapshot)
      checkAnswer(spark.sql("SELECT * FROM `T$manifests`"), manifests)
      checkAnswer(spark.sql("SELECT * FROM T"), Seq(org.apache.spark.sql.Row(1)))
    }
    // Non-distributed calls and dry runs must not parse an unused Spark parallelism option.
    spark.sql("CALL sys.compact_manifest(table => 'T', options => 'parallelism=unused')")
    spark.sql(
      "CALL sys.compact_manifest(table => 'T', distributed => true, dry_run => true, options => 'parallelism=unused')")
    assert(table.snapshotManager().latestSnapshotId() == snapshot)
  }

  test("Paimon Procedure: skip distributed compaction of full ADD-only manifests") {
    spark.sql("""
                |CREATE TABLE T (id INT) USING paimon
                |TBLPROPERTIES ('primary-key'='id', 'bucket'='8', 'write-only'='true',
                |'manifest.target-file-size'='1 kb', 'file.format'='avro')
                |""".stripMargin)
    spark.sql("INSERT INTO T SELECT CAST(id AS INT) FROM range(128)")
    spark.sql("INSERT OVERWRITE T SELECT CAST(id AS INT) FROM range(128)")
    val compact =
      "CALL sys.compact_manifest(table => 'T', distributed => true, options => 'parallelism=8')"
    spark.sql(compact)
    val table = loadTable("T")
    val snapshot = table.snapshotManager().latestSnapshotId()
    val manifests = spark.sql("SELECT * FROM `T$manifests`").collect().toSeq
    assert(manifests.size > 1)
    assert(
      manifests.forall(
        row => row.getAs[Long]("file_size") >= 1024 && row.getAs[Long]("num_deleted_files") == 0))
    spark.sql(compact)
    assert(table.snapshotManager().latestSnapshotId() == snapshot)
    checkAnswer(spark.sql("SELECT * FROM `T$manifests`"), manifests)
  }

  test("Paimon Procedure: format tables report an explicit unsupported table type") {
    // The filesystem test catalog cannot create FormatTables. Exercise the procedure with
    // the same loaded table type a supporting catalog would return.
    val sparkTable = mock(classOf[SparkTable])
    when(sparkTable.getTable).thenReturn(mock(classOf[FormatTable]))
    val procedure = new CompactManifestProcedure(null) {
      override protected def toIdentifier(value: String, argName: String): Identifier =
        Identifier.of(Array("default"), value)
      override protected def loadSparkTable(identifier: Identifier): SparkTable = sparkTable
    }
    val arguments = new GenericInternalRow(
      Array[Any](UTF8String.fromString("T"), null, null, null, null, null, true))
    val failure = intercept[IllegalArgumentException] {
      procedure.call(arguments)
    }
    assert(failure.getMessage.contains("Only FileStoreTable supports compact_manifest"))
  }

  test("Paimon Procedure: distributed manifest argument validation") {
    spark.sql("CREATE TABLE T (id INT) USING paimon")
    val invalidParallelism = intercept[Exception] {
      spark.sql(
        "CALL sys.compact_manifest(table => 'T', distributed => true, options => 'parallelism=0')")
    }
    assert(invalidParallelism.getMessage.contains("parallelism must be positive"))
    val sorted = intercept[Exception] {
      spark.sql(
        "CALL sys.compact_manifest(table => 'T', distributed => true, manifest_sort_enabled => true)")
    }
    assert(sorted.getMessage.contains("does not support manifest sort"))
    // An empty table has no snapshot to compact.
    spark.sql("CALL sys.compact_manifest(table => 'T', distributed => true)")
  }

  test("Paimon Procedure: compact manifest dry run") {
    spark.sql(s"""
                 |CREATE TABLE T2 (id INT, value STRING, dt STRING, hh INT)
                 |TBLPROPERTIES ('bucket'='-1', 'write-only'='true', 'compaction.min.file-num'='2')
                 |PARTITIONED BY (dt, hh)
                 |""".stripMargin)

    spark.sql(s"INSERT INTO T2 VALUES (5, '5', '2024-01-02', 0), (6, '6', '2024-01-02', 1)")
    spark.sql(s"INSERT OVERWRITE T2 VALUES (5, '5', '2024-01-02', 0), (6, '6', '2024-01-02', 1)")
    spark.sql(s"INSERT OVERWRITE T2 VALUES (5, '5', '2024-01-02', 0), (6, '6', '2024-01-02', 1)")

    var rows = spark.sql("SELECT sum(num_deleted_files) FROM `T2$manifests`").collectAsList()
    val deletedBefore = rows.get(0).getLong(0)
    Assertions.assertThat(deletedBefore).isGreaterThan(0L)

    val dryRunRows = spark
      .sql(
        "CALL sys.compact_manifest(" +
          "table => 'T2', " +
          "dry_run => true, " +
          "manifest_sort_enabled => true, " +
          "manifest_sort_partition_field => 'dt', " +
          "manifest_sort_max_rewrite_size => '1gb')")
      .collectAsList()
    Assertions.assertThat(dryRunRows.get(0).getBoolean(0)).isTrue

    // verify dry run did not actually compact
    rows = spark.sql("SELECT sum(num_deleted_files) FROM `T2$manifests`").collectAsList()
    Assertions.assertThat(rows.get(0).getLong(0)).isEqualTo(deletedBefore)
  }
}
