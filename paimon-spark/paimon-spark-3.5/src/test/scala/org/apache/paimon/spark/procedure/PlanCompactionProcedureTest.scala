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

import org.apache.paimon.Snapshot.CommitKind
import org.apache.paimon.deletionvectors.{BitmapDeletionVector, DeletionVector}
import org.apache.paimon.index.DeletionVectorMeta
import org.apache.paimon.io.{CompactIncrement, DataIncrement}
import org.apache.paimon.spark.PaimonSparkTestBase
import org.apache.paimon.spark.utils.SparkProcedureUtils
import org.apache.paimon.table.{AppendOnlyFileStoreTable, BucketMode, FileStoreTable}
import org.apache.paimon.table.sink.{CommitMessage, CommitMessageImpl}
import org.apache.paimon.table.source.snapshot.SnapshotReader
import org.apache.paimon.utils.Range

import org.apache.spark.sql.Row

import java.time.Duration
import java.util.Collections.{emptyList, singletonList, singletonMap}

import scala.collection.JavaConverters._

class PlanCompactionProcedureTest extends PaimonSparkTestBase {

  test("plan compaction previews one bounded batch without modifying the table") {
    sql("""
          |CREATE TABLE T (id INT, pt STRING) PARTITIONED BY (pt)
          |TBLPROPERTIES ('bucket'='-1', 'write-only'='true')
          |""".stripMargin)
    val plan = "CALL sys.plan_compaction(table => 'T'"
    checkAnswer(sql(s"$plan)"), Seq.empty)
    sql("INSERT INTO T VALUES (0, 'p1'), (0, 'p2')")
    checkAnswer(sql(s"$plan)"), Seq.empty)
    (1 to 4).foreach(i => sql(s"INSERT INTO T VALUES ($i, 'p1'), ($i, 'p2')"))

    val table = loadTable("T")
    val snapshot = table.latestSnapshot().get()
    val paths = tableFiles(table)
    def activeFiles: Set[String] = {
      table.newSnapshotReader().readFileIterator().asScala.map(_.file().fileName()).toSet
    }
    val before = activeFiles
    val options = Map("compaction.file-num-limit" -> "4", "target-file-size" -> "1 MB")
    val optionsArg =
      "options_map => map('compaction.file-num-limit', '4', 'target-file-size', '1 MB')"
    val filter = SparkProcedureUtils.convertPartitionsToPartitionPredicate("pt=p1", table, spark)
    val batch = new CompactProcedure.UnawareBucketCompactionPlan(
      table.copy((options + ("write-only" -> "false")).asJava),
      snapshot,
      filter,
      null)
    val inputs = batch.tasks().asScala.flatMap(_.compactBefore().asScala)
    assert(inputs.size == 4)
    assert(batch.tasks().size() == 2)
    val inputBytes = inputs.map(_.fileSize()).sum
    val partition = sql("SELECT DISTINCT partition FROM `T$files` WHERE partition = '{p1}'")
      .head()
      .getString(0)
    val expected =
      Row(snapshot.id(), partition, 2L, 4L, inputBytes, 2L, inputBytes, Map("pt" -> "p1"))
    checkAnswer(sql(s"$plan, partitions => 'pt=p1', $optionsArg)"), expected)
    checkAnswer(sql(s"""$plan, where => 'pt = "p1"', $optionsArg)"""), expected)
    checkAnswer(
      sql(s"$plan, partitions => 'pt=p1', partition_idle_time => '1 d', $optionsArg)"),
      Seq.empty)
    checkAnswer(sql(s"$plan, partitions => 'pt=missing', $optionsArg)"), Seq.empty)
    assert(table.latestSnapshot().get().id() == snapshot.id())
    assert(tableFiles(table) == paths)
    assert(activeFiles == before)
    assert(!loadTable("T").options().containsKey("target-file-size"))

    checkAnswer(
      sql(s"CALL sys.compact(table => 'T', partitions => 'pt=p1', $optionsArg)"),
      Row(true))
    assert(table.latestSnapshot().get().id() == snapshot.id() + 1)
    assert(before.diff(activeFiles) == inputs.map(_.fileName()).toSet)
  }

  test("plan compaction previews Data Evolution column versions and respects partition filters") {
    sql("""
          |CREATE TABLE T (id INT, value INT, pt STRING) PARTITIONED BY (pt)
          |TBLPROPERTIES (
          |  'bucket'='-1',
          |  'file.format'='avro',
          |  'write-only'='true',
          |  'row-tracking.enabled'='true',
          |  'data-evolution.enabled'='true',
          |  'compaction.min.file-num'='2')
          |""".stripMargin)
    val plan = "CALL sys.plan_compaction(table => 'T'"
    checkAnswer(sql(s"$plan)"), Seq.empty)
    sql("INSERT INTO T VALUES (1, 10, 'p0')")
    sql("""
          |MERGE INTO T USING (SELECT 1 AS id, 11 AS value) S
          |ON T.pt = 'p0' AND T.id = S.id
          |WHEN MATCHED THEN UPDATE SET T.value = S.value
          |""".stripMargin)
    sql("INSERT INTO T VALUES (2, 20, 'p1')")
    sql("INSERT INTO T VALUES (3, 30, 'p1')")
    sql("INSERT INTO T VALUES (4, 40, 'p2')")

    val table = loadTable("T")
    val snapshot = table.latestSnapshot().get()
    def activeFiles = table
      .newSnapshotReader()
      .readFileIterator()
      .asScala
      .toList
      .groupBy(_.partition().getString(0).toString)
      .map { case (partition, entries) => partition -> entries.map(_.file()) }

    val before = activeFiles
    val paths = tableFiles(table)
    val p0 = before("p0")
    assert(p0.size == 2)
    assert(p0.map(_.nonNullRowIdRange()).distinct.size == 1)
    assert(p0.exists(file => Option(file.writeCols()).exists(_.asScala.toSeq == Seq("value"))))
    assert(before("p1").size == 2)
    assert(before("p2").size == 1)
    def expected(partition: String): Row = {
      val inputs = before(partition)
      Row(
        snapshot.id(),
        s"{$partition}",
        1L,
        inputs.size.toLong,
        inputs.map(_.fileSize()).sum,
        1L,
        null,
        Map("pt" -> partition))
    }

    checkAnswer(sql(s"$plan)"), Seq(expected("p0"), expected("p1")))
    checkAnswer(sql(s"$plan, partitions => 'pt=p0')"), expected("p0"))
    checkAnswer(sql(s"""$plan, where => 'pt = "p1"')"""), expected("p1"))
    checkAnswer(sql(s"$plan, partitions => 'pt=missing')"), Seq.empty)
    checkAnswer(sql(s"$plan, partitions => 'pt=p0', partition_idle_time => '1 d')"), Seq.empty)
    assert(table.latestSnapshot().get().id() == snapshot.id())
    assert(tableFiles(table) == paths)

    checkAnswer(
      sql("CALL sys.compact(table => 'T', partitions => 'pt=p0', partition_idle_time => '1 d')"),
      Row(true))
    assert(table.latestSnapshot().get().id() == snapshot.id())
    checkAnswer(sql("CALL sys.compact(table => 'T', partitions => 'pt=p0')"), Row(true))
    assert(table.latestSnapshot().get().id() == snapshot.id() + 1)
    val after = activeFiles
    assert(after("p0").size == 1)
    assert(after("p0").head.nonNullRowIdRange() == p0.head.nonNullRowIdRange())
    assert(after("p0").forall(file => !p0.exists(_.fileName() == file.fileName())))
    for (partition <- Seq("p1", "p2")) {
      assert(after(partition).map(_.fileName()).toSet == before(partition).map(_.fileName()).toSet)
    }
    checkAnswer(
      sql("SELECT * FROM T"),
      Seq(Row(1, 11, "p0"), Row(2, 20, "p1"), Row(3, 30, "p1"), Row(4, 40, "p2")))
  }

  test("plan compaction counts Data Evolution output row-ID ranges when splitting a large file") {
    sql("""
          |CREATE TABLE T (id BIGINT, value STRING)
          |TBLPROPERTIES (
          |  'bucket'='-1',
          |  'file.format'='avro',
          |  'write-only'='true',
          |  'row-tracking.enabled'='true',
          |  'data-evolution.enabled'='true')
          |""".stripMargin)
    sql("INSERT INTO T SELECT /*+ REPARTITION(1) */ id, concat('value-', id) FROM range(10)")
    val table = loadTable("T")
    def activeFiles =
      table.newSnapshotReader().readFileIterator().asScala.map(_.file()).toList
    val snapshot = table.latestSnapshot().get()
    val paths = tableFiles(table)
    val before = activeFiles
    assert(before.size == 1)
    val file = before.head
    val targetSize = file.fileSize() * 27 / 100
    val optionsArg =
      s"""options_map => map(
         |  'target-file-size', '$targetSize b',
         |  'compaction.min.file-num', '10',
         |  'data-evolution.compaction.split-large-files', 'true')""".stripMargin

    // Ten rows split into ranges of two rows, yielding five files.
    checkAnswer(
      sql(s"CALL sys.plan_compaction(table => 'T', $optionsArg)"),
      Row(snapshot.id(), "{}", 1L, 1L, file.fileSize(), 5L, null, Map.empty[String, String]))
    assert(table.latestSnapshot().get().id() == snapshot.id())
    assert(tableFiles(table) == paths)

    checkAnswer(sql(s"CALL sys.compact(table => 'T', $optionsArg)"), Row(true))
    assert(table.latestSnapshot().get().id() == snapshot.id() + 1)
    val after = activeFiles
    assert(after.forall(_.fileName() != file.fileName()))
    assert(
      after.map(_.nonNullRowIdRange()).sortBy(_.from) ==
        (0L until 10L by 2L).map(start => new Range(start, start + 1)))
    checkAnswer(sql("SELECT * FROM T"), (0L until 10L).map(id => Row(id, s"value-$id")))
  }

  test("only execution rechecks partition idle time after a concurrent append") {
    sql("""
          |CREATE TABLE T (id INT, pt STRING) PARTITIONED BY (pt)
          |TBLPROPERTIES ('bucket'='-1', 'write-only'='true')
          |""".stripMargin)
    sql("INSERT INTO T VALUES (1, 'p1')")
    sql("INSERT INTO T VALUES (2, 'p1')")
    val table = loadTable("T")
    val snapshot = table.latestSnapshot().get()
    val idle = Duration.ofSeconds(3)
    Thread.sleep(idle.toMillis)

    val concurrentTable = new AppendOnlyFileStoreTable(
      table.fileIO(),
      table.location(),
      table.schema(),
      table.catalogEnvironment()) {
      private var readers = 0

      override def newSnapshotReader(): SnapshotReader = {
        readers += 1
        // Insert between the file scan and the partition idle check.
        if (readers == 2) {
          sql("INSERT INTO T VALUES (3, 'p1')")
        }
        super.newSnapshotReader()
      }
    }
    val execution =
      new CompactProcedure.UnawareBucketCompactionPlan(concurrentTable, null, null, idle)
    assert(table.latestSnapshot().get().id() == snapshot.id() + 1)
    assert(execution.tasks().isEmpty)

    val preview = new CompactProcedure.UnawareBucketCompactionPlan(table, snapshot, null, idle)
    assert(preview.tasks().size() == 1)
    assert(preview.tasks().get(0).compactBefore().size() == 2)
  }

  test("plan compaction and compact skip a single file without deletion vectors") {
    sql("CREATE TABLE T (id INT) TBLPROPERTIES ('bucket'='-1', 'write-only'='true')")
    sql("INSERT INTO T VALUES (1)")
    val table = loadTable("T")
    val snapshotId = table.latestSnapshot().get().id()
    val options = "options_map => map('compaction.min.file-num', '1')"

    checkAnswer(sql(s"CALL sys.plan_compaction(table => 'T', $options)"), Seq.empty)
    checkAnswer(sql(s"CALL sys.compact(table => 'T', $options)"), Row(true))
    assert(table.latestSnapshot().get().id() == snapshotId)
  }

  test("plan compaction uses snapshot deletion counts and reads legacy vectors") {
    sql("""
          |CREATE TABLE T (id INT, pt STRING) PARTITIONED BY (pt)
          |TBLPROPERTIES ('bucket'='-1', 'write-only'='true', 'deletion-vectors.enabled'='true')
          |""".stripMargin)
    sql("""
          |INSERT INTO T
          |SELECT /*+ COALESCE(1) */ * FROM VALUES
          |  (1, 'partial'), (2, 'partial'), (3, 'partial'),
          |  (1, 'legacy'), (2, 'legacy'), (3, 'legacy'), (1, 'deleted') AS v(id, pt)
          |""".stripMargin)
    val table = loadTable("T")
    val beforeDelete = table.latestSnapshot().get()
    val splits = table.newSnapshotReader().withSnapshot(beforeDelete).read().dataSplits().asScala
    assert(splits.size == 3)
    val indexHandler = table.store().newIndexFileHandler()
    val messages: Seq[CommitMessage] = splits.map {
      split =>
        assert(split.dataFiles().size() == 1)
        val file = split.dataFiles().get(0)
        val deletionVector = new BitmapDeletionVector()
        deletionVector.delete(0)
        val index = indexHandler
          .dvIndex(split.partition(), BucketMode.UNAWARE_BUCKET)
          .writeSingleFile(singletonMap[String, DeletionVector](file.fileName(), deletionVector))
        if (split.partition().getString(0).toString == "legacy") {
          val range = index.dvRanges().get(file.fileName())
          index
            .dvRanges()
            .put(
              file.fileName(),
              new DeletionVectorMeta(file.fileName(), range.offset(), range.length(), null))
        }
        new CommitMessageImpl(
          split.partition(),
          BucketMode.UNAWARE_BUCKET,
          -1,
          DataIncrement.emptyIncrement(),
          new CompactIncrement(
            emptyList(),
            emptyList(),
            emptyList(),
            singletonList(index),
            emptyList())
        )
    }.toList
    val commit = table.newCommit(commitUser)
    try commit.commit(messages.asJava)
    finally commit.close()

    val snapshotId = table.latestSnapshot().get().id()
    val paths = tableFiles(table)
    val targetSize = 64L
    val expected = splits.map {
      split =>
        val file = split.dataFiles().get(0)
        val partition = split.partition().getString(0).toString
        val remainingRows = file.rowCount() - 1
        val outputBytes = file.fileSize() * remainingRows.toDouble / file.rowCount()
        Row(
          snapshotId,
          s"{$partition}",
          1L,
          1L,
          file.fileSize(),
          math.ceil(outputBytes / targetSize).toLong,
          math.round(outputBytes),
          Map("pt" -> partition)
        )
    }.toSeq
    checkAnswer(
      sql(
        s"CALL sys.plan_compaction(table => 'T', options_map => map('target-file-size', '$targetSize b'))"),
      expected)
    assert(table.latestSnapshot().get().id() == snapshotId)
    assert(tableFiles(table) == paths)

    // A plan pinned to the previous snapshot must ignore vectors committed later.
    val previousPlan =
      new CompactProcedure.UnawareBucketCompactionPlan(table, beforeDelete, null, null)
    assert(previousPlan.tasks().isEmpty)
    splits.foreach {
      split =>
        assert(
          previousPlan.deletedRowCount(split.partition(), split.dataFiles().get(0).fileName()) == 0)
    }
  }

  test("plan compaction identifies partitions with the same display value") {
    sql("""
          |CREATE TABLE T (id INT, p1 STRING, p2 STRING) PARTITIONED BY (p1, p2)
          |TBLPROPERTIES ('bucket'='-1', 'write-only'='true')
          |""".stripMargin)
    (1 to 2).foreach {
      id =>
        sql(s"""
               |INSERT INTO T VALUES
               |  ($id, 'a, b', 'c'), ($id, 'a', 'b, c'), ($id, NULL, 'd'), ($id, 'null', 'd')
               |""".stripMargin)
    }

    val first = Map("p1" -> "a, b", "p2" -> "c")
    val plan = sql("CALL sys.plan_compaction(table => 'T')")
    checkAnswer(
      plan.select("partition", "partition_spec"),
      Seq(
        Row("{a, b, c}", first),
        Row("{a, b, c}", Map("p1" -> "a", "p2" -> "b, c")),
        Row("{null, d}", Map("p1" -> null, "p2" -> "d")),
        Row("{null, d}", Map("p1" -> "null", "p2" -> "d"))
      )
    )
    checkAnswer(
      sql("""CALL sys.plan_compaction(table => 'T', where => 'p1 = "a, b" AND p2 = "c"')""")
        .select("partition_spec"),
      Row(first))
  }

  test("plan compaction validates partition filters") {
    sql("CREATE TABLE T (id INT, pt STRING) PARTITIONED BY (pt) TBLPROPERTIES ('bucket'='-1')")
    val plan = "CALL sys.plan_compaction(table => 'T'"
    Seq(
      "partitions => 'pt=p1', where => 'pt IS NOT NULL'" -> "partitions and where cannot be used together",
      "partitions => 'id=1'" -> "Partition keys [id] are invalid",
      "where => 'id=1'" -> "Only partition predicate is supported"
    ).foreach {
      case (argument, message) =>
        val error = intercept[IllegalArgumentException] {
          sql(s"$plan, $argument)").collect()
        }
        assert(error.getMessage.contains(message))
    }
  }

  test("plan compaction rejects unsupported table layouts") {
    Seq(
      "'bucket'='1', 'bucket-key'='id'",
      "'bucket'='1', 'primary-key'='id'",
      "'bucket'='-1', 'clustering.incremental'='true', 'clustering.columns'='id'"
    ).zipWithIndex.foreach {
      case (properties, index) =>
        val name = s"unsupported_$index"
        withTable(name) {
          sql(s"CREATE TABLE $name (id INT) TBLPROPERTIES ($properties)")
          val error = intercept[UnsupportedOperationException] {
            sql(s"CALL sys.plan_compaction(table => '$name')").collect()
          }
          assert(error.getMessage.contains("only supports bucket-unaware append tables"))
        }
    }
  }

  test("plan compaction requires the current branch head for Data Evolution") {
    sql("""
          |CREATE TABLE T (id INT)
          |TBLPROPERTIES (
          |  'bucket'='-1', 'row-tracking.enabled'='true', 'data-evolution.enabled'='true')
          |""".stripMargin)
    sql("INSERT INTO T VALUES (1)")
    val snapshotId = loadTable("T").latestSnapshot().get().id()
    sql("ALTER TABLE T ADD COLUMN value INT")
    sql("INSERT INTO T VALUES (2, 20)")

    def assertRejected(statement: String): Unit = {
      val error = intercept[IllegalArgumentException](sql(statement).collect())
      assert(error.getMessage.contains("requires the current branch head for Data Evolution"))
    }
    assertRejected(
      s"CALL sys.plan_compaction(table => 'T', options_map => map('scan.snapshot-id', '$snapshotId'))")
    withSparkSQLConf("spark.paimon.scan.snapshot-id" -> snapshotId.toString) {
      assertRejected("CALL sys.plan_compaction(table => 'T')")
    }
  }

  test("plan compaction rejects Data Evolution blob and vector compaction") {
    Seq("blob-compaction.enabled", "vector-compaction.enabled").foreach {
      option =>
        withTable("T") {
          sql("""
                |CREATE TABLE T (id INT)
                |TBLPROPERTIES (
                |  'bucket'='-1', 'row-tracking.enabled'='true', 'data-evolution.enabled'='true')
                |""".stripMargin)
          val overrideError = intercept[UnsupportedOperationException] {
            sql(s"CALL sys.plan_compaction(table => 'T', options_map => map('$option', 'true'))")
              .collect()
          }
          assert(overrideError.getMessage.contains(option))

          sql(s"ALTER TABLE T SET TBLPROPERTIES ('$option'='true')")
          val storedError = intercept[UnsupportedOperationException] {
            sql("CALL sys.plan_compaction(table => 'T')").collect()
          }
          assert(storedError.getMessage.contains(option))
        }
    }
  }

  test("plan compaction rejects query-authorized tables before reading a snapshot") {
    Seq(
      "",
      ", 'row-tracking.enabled'='true', 'data-evolution.enabled'='true'"
    ).foreach {
      properties =>
        withTable("T") {
          sql(s"""
                 |CREATE TABLE T (id INT)
                 |TBLPROPERTIES ('bucket'='-1', 'query-auth.enabled'='true'$properties)
                 |""".stripMargin)
          Seq(
            "table => 'T'",
            "table => 'T', options_map => map('query-auth.enabled', 'false')"
          ).foreach {
            arguments =>
              val error = intercept[UnsupportedOperationException] {
                sql(s"CALL sys.plan_compaction($arguments)").collect()
              }
              assert(error.getMessage.contains("plan_compaction requires query-auth.enabled=false"))
          }
        }
    }
  }

  test("plan compaction checks query authorization on the selected branch") {
    sql("CREATE TABLE T (id INT) TBLPROPERTIES ('bucket'='-1')")
    sql("CALL sys.create_branch(table => 'T', branch => 'protected')")
    sql("ALTER TABLE `T$branch_protected` SET TBLPROPERTIES ('query-auth.enabled'='true')")

    val error = intercept[UnsupportedOperationException] {
      sql("CALL sys.plan_compaction(table => '`T$branch_protected`')").collect()
    }
    assert(error.getMessage.contains("plan_compaction requires query-auth.enabled=false"))
  }

  test("plan compaction and compact use the selected branch's table options") {
    sql("""
          |CREATE TABLE T (id INT, pt STRING) PARTITIONED BY (pt)
          |TBLPROPERTIES ('bucket'='-1', 'write-only'='true', 'compaction.file-num-limit'='1')
          |""".stripMargin)
    sql("CALL sys.create_branch(table => 'T', branch => 'dev')")
    sql("ALTER TABLE `T$branch_dev` SET TBLPROPERTIES ('compaction.file-num-limit'='2')")
    (1 to 3).foreach(id => sql(s"INSERT INTO `T$$branch_dev` VALUES ($id, 'p1')"))

    val branch = loadTable("T$branch_dev")
    val snapshot = branch.latestSnapshot().get()
    val filter = SparkProcedureUtils.convertPartitionsToPartitionPredicate("pt=p1", branch, spark)
    val batch = new CompactProcedure.UnawareBucketCompactionPlan(branch, snapshot, filter, null)
    val inputs = batch.tasks().asScala.flatMap(_.compactBefore().asScala)
    assert(inputs.size == 2)
    val inputBytes = inputs.map(_.fileSize()).sum
    val expected = Row(snapshot.id(), "{p1}", 1L, 2L, inputBytes, 1L, inputBytes, Map("pt" -> "p1"))
    val arguments = """table => '`T$branch_dev`', where => 'pt = "p1"'"""
    checkAnswer(sql(s"CALL sys.plan_compaction($arguments)"), expected)

    def activeFiles: Set[String] = {
      branch.newSnapshotReader().readFileIterator().asScala.map(_.file().fileName()).toSet
    }
    val before = activeFiles
    checkAnswer(sql(s"CALL sys.compact($arguments)"), Row(true))
    assert(branch.latestSnapshot().get().id() == snapshot.id() + 1)
    assert(before.diff(activeFiles) == inputs.map(_.fileName()).toSet)
    assert(!loadTable("T").latestSnapshot().isPresent)
  }

  test("plan compaction rejects branch selection in options_map") {
    sql("CREATE TABLE T (id INT) TBLPROPERTIES ('bucket'='-1')")
    Seq("dev", "main", "MAIN").foreach {
      branch =>
        val error = intercept[UnsupportedOperationException] {
          sql(s"CALL sys.plan_compaction(table => 'T', options_map => map('branch', '$branch'))")
            .collect()
        }
        assert(error.getMessage.contains("does not support 'branch' in options_map"))
        assert(error.getMessage.contains("branch-qualified table name"))
    }
  }

  test("plan compaction validates the selected branch's layout before applying overrides") {
    sql("CREATE TABLE T (id INT) TBLPROPERTIES ('bucket'='-1', 'write-only'='true')")
    sql("CALL sys.create_branch(table => 'T', branch => 'clustered')")
    sql("INSERT INTO `T$branch_clustered` VALUES (1)")
    sql("INSERT INTO `T$branch_clustered` VALUES (2)")
    sql("""
          |ALTER TABLE `T$branch_clustered` SET TBLPROPERTIES (
          |  'clustering.incremental'='true', 'clustering.columns'='id')
          |""".stripMargin)

    Seq(
      "table => '`T$branch_clustered`'",
      "table => '`T$branch_clustered`', options_map => map('clustering.incremental', 'false')"
    ).foreach {
      arguments =>
        val error = intercept[UnsupportedOperationException] {
          sql(s"CALL sys.plan_compaction($arguments)").collect()
        }
        assert(error.getMessage.contains("only supports bucket-unaware append tables"))
    }
  }

  test("plan compaction and compact distinguish MAIN from the cached main branch") {
    sql("CREATE TABLE T (id INT) TBLPROPERTIES ('bucket'='-1', 'write-only'='true')")
    sql("CALL sys.create_branch(table => 'T', branch => 'MAIN')")
    (1 to 2).foreach(id => sql(s"INSERT INTO T VALUES ($id)"))
    (3 to 5).foreach(id => sql(s"INSERT INTO `T$$branch_MAIN` VALUES ($id)"))

    val main = loadTable("T")
    val branch = loadTable("T$branch_MAIN")
    val mainSnapshotId = main.latestSnapshot().get().id()
    val branchSnapshotId = branch.latestSnapshot().get().id()
    checkAnswer(
      sql("CALL sys.plan_compaction(table => '`T$branch_MAIN`')")
        .select("snapshot_id", "input_file_count"),
      Row(branchSnapshotId, 3L))
    assert(main.latestSnapshot().get().id() == mainSnapshotId)
    assert(branch.latestSnapshot().get().id() == branchSnapshotId)

    checkAnswer(sql("CALL sys.compact(table => '`T$branch_MAIN`')"), Row(true))
    assert(main.latestSnapshot().get().id() == mainSnapshotId)
    val compacted = branch.latestSnapshot().get()
    assert(compacted.id() == branchSnapshotId + 1)
    assert(compacted.commitKind() == CommitKind.COMPACT)
  }

  private def tableFiles(table: FileStoreTable): Set[String] = {
    table.fileIO().listFiles(table.location(), true).map(_.getPath.toString).toSet
  }
}
