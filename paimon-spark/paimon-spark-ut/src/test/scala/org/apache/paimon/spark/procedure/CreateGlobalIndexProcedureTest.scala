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
import org.apache.paimon.catalog.Identifier
import org.apache.paimon.data.{BinaryRow, BinaryString, Decimal, GenericRow, InternalRow, Timestamp}
import org.apache.paimon.fs.Path
import org.apache.paimon.globalindex.{IndexedSplit, KeySerializer, SortedIndexFileMeta}
import org.apache.paimon.globalindex.sorted.SortedGlobalIndexWriter
import org.apache.paimon.index.DataEvolutionIndexSourceMeta
import org.apache.paimon.manifest.IndexManifestEntry
import org.apache.paimon.memory.MemorySlice
import org.apache.paimon.schema.Schema
import org.apache.paimon.spark.PaimonSparkTestBase
import org.apache.paimon.types.{DataTypes, VarCharType}
import org.apache.paimon.utils.Range

import org.apache.spark.scheduler.{SparkListener, SparkListenerStageSubmitted}
import org.apache.spark.sql.Row
import org.apache.spark.sql.paimon.Utils
import org.apache.spark.sql.streaming.StreamTest

import java.io.File
import java.time.{LocalDate, LocalDateTime}

import scala.collection.JavaConverters._
import scala.collection.immutable
import scala.collection.mutable

class CreateGlobalIndexProcedureTest extends PaimonSparkTestBase with StreamTest {

  test("refresh btree index after data evolution update") {
    withTable("T", "S", "P") {
      spark.sql("""
                  |CREATE TABLE T (id INT, idx INT, payload STRING)
                  |TBLPROPERTIES (
                  |  'bucket' = '-1',
                  |  'global-index.enabled' = 'true',
                  |  'row-tracking.enabled' = 'true',
                  |  'data-evolution.enabled' = 'true',
                  |  'global-index.column-update-action' = 'IGNORE',
                  |  'btree-index.records-per-range' = '2')
                  |""".stripMargin)

      spark.sql(
        s"INSERT INTO T VALUES ${(0 until 10).map(i => s"($i, $i, 'p$i')").mkString(",")}"
      )
      createBTreeIndex("T", "idx")
      spark.sql(
        s"INSERT INTO T VALUES ${(10 until 20).map(i => s"($i, $i, 'p$i')").mkString(",")}"
      )
      createBTreeIndex("T", "idx")

      def entriesByRange: Map[String, Seq[IndexManifestEntry]] = {
        loadTable("T")
          .store()
          .newIndexFileHandler()
          .scan("btree")
          .asScala
          .groupBy(
            entry =>
              s"${entry.indexFile().globalIndexMeta().rowRangeStart()}:" +
                s"${entry.indexFile().globalIndexMeta().rowRangeEnd()}")
          .map { case (range, entries) => range -> entries.toList }
      }

      def fileNames(entries: Seq[IndexManifestEntry]): Set[String] =
        entries.map(_.indexFile().fileName()).toSet

      val initial = entriesByRange
      assert(initial.keySet == Set("0:9", "10:19"))
      assert(initial("0:9").size > 1)
      assert(initial("10:19").size > 1)
      val initialFirstFiles = fileNames(initial("0:9"))
      val initialSecondFiles = fileNames(initial("10:19"))

      spark.sql("CREATE TABLE S (id INT, idx INT)")
      spark.sql("INSERT INTO S VALUES (1, 1001)")
      spark.sql("""
                  |MERGE INTO T
                  |USING S
                  |ON T.id = S.id
                  |WHEN MATCHED THEN UPDATE SET T.idx = S.idx
                  |""".stripMargin)
      val updateSnapshotId = loadTable("T").snapshotManager().latestSnapshot().id()

      createBTreeIndex("T", "idx")
      assert(loadTable("T").snapshotManager().latestSnapshot().id() == updateSnapshotId + 1)

      val refreshed = entriesByRange
      assert(refreshed.keySet == Set("0:9", "10:19"))
      assert((fileNames(refreshed("0:9")).intersect(initialFirstFiles)).isEmpty)
      assert(fileNames(refreshed("10:19")) == initialSecondFiles)
      refreshed("0:9").foreach(
        entry =>
          assert(
            DataEvolutionIndexSourceMeta
              .fromIndexFile(entry.indexFile())
              .scanSnapshotId() == updateSnapshotId
          ))
      checkAnswer(sql("SELECT id FROM T WHERE idx = 1"), Seq.empty)
      checkAnswer(sql("SELECT id FROM T WHERE idx = 1001"), Seq(Row(1)))

      val refreshedSnapshotId = loadTable("T").snapshotManager().latestSnapshot().id()
      val refreshedFiles = refreshed.values.flatten.map(_.indexFile().fileName()).toSet
      createBTreeIndex("T", "idx")
      assert(loadTable("T").snapshotManager().latestSnapshot().id() == refreshedSnapshotId)
      assert(entriesByRange.values.flatten.map(_.indexFile().fileName()).toSet == refreshedFiles)

      spark.sql("CREATE TABLE P (id INT, payload STRING)")
      spark.sql("INSERT INTO P VALUES (1, 'new-payload')")
      spark.sql("""
                  |MERGE INTO T
                  |USING P
                  |ON T.id = P.id
                  |WHEN MATCHED THEN UPDATE SET T.payload = P.payload
                  |""".stripMargin)
      val payloadUpdateSnapshotId = loadTable("T").snapshotManager().latestSnapshot().id()
      createBTreeIndex("T", "idx")
      assert(loadTable("T").snapshotManager().latestSnapshot().id() == payloadUpdateSnapshotId)
      assert(entriesByRange.values.flatten.map(_.indexFile().fileName()).toSet == refreshedFiles)
    }
  }

  test("create btree global index") {
    withTable("T") {
      spark.sql("""
                  |CREATE TABLE T (id INT, name STRING)
                  |TBLPROPERTIES (
                  |  'bucket' = '-1',
                  |  'global-index.row-count-per-shard' = '10000',
                  |  'row-tracking.enabled' = 'true',
                  |  'data-evolution.enabled' = 'true',
                  |  'btree-index.records-per-range' = '1000')
                  |""".stripMargin)

      val values =
        (0 until 100000).map(i => s"($i, 'name_$i')").mkString(",")
      spark.sql(s"INSERT INTO T VALUES $values")

      val output =
        spark
          .sql(
            "CALL sys.create_global_index(table => 'test.T', index_column => 'name', index_type => 'btree'," +
              " options => 'btree-index.records-per-range=1000')")
          .collect()
          .head

      assert(output.getBoolean(0))
      val table = loadTable("T")
      val btreeEntries = table
        .store()
        .newIndexFileHandler()
        .scanEntries()
        .asScala
        .filter(_.indexFile().indexType() == "btree")
        .map(_.indexFile())
      assert(btreeEntries.nonEmpty)

      // 1. assert total row count, file count and row range
      val totalRowCount = btreeEntries.map(_.rowCount()).sum
      assert(btreeEntries.size == 100)
      assert(totalRowCount == 100000L)
      assert(btreeEntries.head.globalIndexMeta().rowRangeStart() == 0L)
      assert(btreeEntries.head.globalIndexMeta().rowRangeEnd() == 99999L)

      // 2. assert global index meta not null
      btreeEntries.foreach(e => assert(e.globalIndexMeta() != null))

      // 3. assert btree index file range non-overlapping
      case class MetaWithKey(meta: SortedIndexFileMeta, first: Object, last: Object)
      val keySerializer = KeySerializer.create(new VarCharType())
      val comparator = keySerializer.createComparator()

      def deserialize(bytes: Array[Byte]): Object = {
        keySerializer.deserialize(MemorySlice.wrap(bytes))
      }

      val btreeMetas = btreeEntries
        .map(_.globalIndexMeta().indexMeta())
        .map(meta => SortedIndexFileMeta.deserialize(meta))
        .map(
          m => {
            assert(m.getFirstKey != null)
            assert(m.getLastKey != null)
            MetaWithKey(m, deserialize(m.getFirstKey), deserialize(m.getLastKey))
          })

      // sort by first key
      val sorted = btreeMetas.sortWith((m1, m2) => comparator.compare(m1.first, m2.first) < 0)

      // should not overlap
      sorted.sliding(2).foreach {
        case Seq(prev: MetaWithKey, next: MetaWithKey) =>
          assert(comparator.compare(prev.last, next.first) <= 0)
        case _ => // ignore
      }
    }
  }

  test("create bitmap global index") {
    withTable("T") {
      spark.sql("""
                  |CREATE TABLE T (id INT, name STRING)
                  |TBLPROPERTIES (
                  |  'bucket' = '-1',
                  |  'row-tracking.enabled' = 'true',
                  |  'data-evolution.enabled' = 'true')
                  |""".stripMargin)

      val values =
        (0 until 10000).map(i => s"($i, 'name_$i')").mkString(",")
      spark.sql(s"INSERT INTO T VALUES $values")

      val output =
        spark
          .sql(
            "CALL sys.create_global_index(table => 'test.T', index_column => 'name', index_type => 'bitmap'," +
              " options => 'sorted-index.records-per-file=1000')")
          .collect()
          .head

      assert(output.getBoolean(0))
      val table = loadTable("T")
      val bitmapEntries = table
        .store()
        .newIndexFileHandler()
        .scanEntries()
        .asScala
        .filter(_.indexFile().indexType() == "bitmap")
        .map(_.indexFile())
      assert(bitmapEntries.size == 1)
      val shard = bitmapEntries.head
      assert(shard.rowCount() == 10000L)
      assert(shard.globalIndexMeta().rowRange() == new Range(0, 9999))
    }
  }

  test("compact btree indexes across partitions") {
    withTable("T") {
      sql("""CREATE TABLE T (id INT, pt INT) PARTITIONED BY (pt)
            |TBLPROPERTIES ('row-tracking.enabled' = 'true', 'data-evolution.enabled' = 'true',
            |'sorted-index.records-per-file' = '3')
            |""".stripMargin)
      (0 until 6).foreach {
        i =>
          sql(s"INSERT INTO T VALUES ($i, ${i / 2})")
          createBTreeIndex("T", "id")
      }

      val table = loadTable("T")
      def ranges = table
        .store()
        .newIndexFileHandler()
        .scan("btree")
        .asScala
        .map(_.indexFile().globalIndexMeta().rowRange())
        .sortBy(_.from)
      assert(ranges.size == 6)
      sql("CALL sys.compact_global_index('test.T', 'id', 'btree')")
      assert(ranges == Seq(new Range(0, 1), new Range(2, 3), new Range(4, 5)))
    }
  }

  test("compaction fails if a data file is missing or corrupt") {
    withTable("T") {
      sql("""CREATE TABLE T (v STRING)
            |TBLPROPERTIES ('row-tracking.enabled' = 'true', 'data-evolution.enabled' = 'true',
            |'scan.ignore-lost-files' = 'true', 'scan.ignore-corrupt-files' = 'true')
            |""".stripMargin)
      Seq("A", "B").foreach {
        value =>
          sql(s"INSERT INTO T VALUES ('$value')")
          sql("CALL sys.create_global_index('test.T', 'v', 'btree')")
      }
      val table = loadTable("T")
      val before = table.snapshotManager().latestSnapshot().id()
      val path =
        new Path(sql("SELECT file_path FROM `T$files` WHERE first_row_id = 0").head().getString(0))
      val backup = new Path(path.toString + ".bak")
      val io = table.fileIO()
      val compact = "CALL sys.compact_global_index('test.T', 'v', 'btree')"
      assert(io.rename(path, backup))
      try {
        intercept[RuntimeException](sql(compact).collect())
        assert(table.snapshotManager().latestSnapshot().id() == before)
        io.overwriteFileUtf8(path, "corrupt")
        intercept[RuntimeException](sql(compact).collect())
        assert(table.snapshotManager().latestSnapshot().id() == before)
      } finally {
        io.deleteQuietly(path)
        assert(io.rename(backup, path))
      }
      checkAnswer(sql("SELECT v FROM T WHERE v = 'A'"), Seq(Row("A")))
      sql(compact).collect()
      assert(table.store().newIndexFileHandler().scan("btree").size() == 1)
    }
  }

  Seq(("bitmap", "A.B"), ("btree", "A.B,x`y")).foreach {
    case (indexType, columns) =>
      test(s"compact $indexType on literal top-level column names") {
        withTable("T") {
          sql("""CREATE TABLE T (`A.B` STRING, a STRUCT<b: STRING>, `x``y` INT)
                |TBLPROPERTIES ('row-tracking.enabled' = 'true', 'data-evolution.enabled' = 'true',
                |'global-index.enabled' = 'true', 'scalar-index.search-mode' = 'fast')
                |""".stripMargin)
          val args = s"('test.T', '$columns', '$indexType')"
          Seq("A", "B").foreach {
            value =>
              sql(s"INSERT INTO T VALUES ('$value', named_struct('b', 'z'), 1)")
              sql(s"CALL sys.create_global_index$args")
          }
          def files = loadTable("T").store().newIndexFileHandler().scan(indexType)
          def checkIndex(): Unit = {
            val splits =
              getPaimonScan("SELECT * FROM T WHERE `A.B` = 'A' AND `x``y` = 1").inputSplits
            assert(splits.size == 1)
            assert(
              splits.head.asInstanceOf[IndexedSplit].rowRanges().asScala == Seq(new Range(0, 0)))
          }
          assert(files.size() == 2)
          checkIndex()
          sql(s"CALL sys.compact_global_index$args")
          assert(files.size() == 1)
          checkIndex()
        }
      }
  }

  Seq(
    (DataTypes.CHAR(4), true, Seq("A", "B").map(BinaryString.fromString)),
    (
      DataTypes.DATE(),
      true,
      Seq("2011-12-30", "2011-12-31").map(d => Int.box(LocalDate.parse(d).toEpochDay.toInt))),
    (
      DataTypes.TIMESTAMP(6),
      true,
      Seq("2024-03-10T02:30", "2024-03-10T03:30").map(
        t => Timestamp.fromLocalDateTime(LocalDateTime.parse(t)))),
    (DataTypes.TIMESTAMP(9), true, Seq(100, 200).map(Timestamp.fromEpochMillis(0L, _))),
    (
      DataTypes.DECIMAL(39, 0),
      true,
      Seq(2L, 10L).map(v => Decimal.fromBigDecimal(java.math.BigDecimal.valueOf(v), 39, 0))),
    (DataTypes.INT(), false, Seq(Int.box(1), Int.box(2)))
  ).foreach {
    case (keyType, dataEvolution, keys) =>
      test(s"skip btree compaction for $keyType with data-evolution.enabled=$dataEvolution") {
        withTable("T") {
          val schema = Schema
            .newBuilder()
            .column("v", keyType)
            .option("row-tracking.enabled", "true")
            .option("data-evolution.enabled", dataEvolution.toString)
            .build()
          paimonCatalog.createTable(Identifier.create("test", "T"), schema, false)
          val table = loadTable("T")
          val builder = table.newBatchWriteBuilder()
          val write = builder.newWrite()
          val commit = builder.newCommit()
          try {
            keys.foreach(key => write.write(GenericRow.of(key)))
            commit.commit(write.prepareCommit())
          } finally {
            write.close()
            commit.close()
          }

          // Seed two adjacent BTree files with the original Paimon keys.
          val writer = new SortedGlobalIndexWriter(table, "btree").withIndexFields(Seq("v").asJava)
          val snapshotId = table.snapshotManager().latestSnapshot().id()
          val messages = keys.zipWithIndex.flatMap {
            case (key, id) =>
              writer
                .buildForSinglePartition(
                  new Range(id, id),
                  BinaryRow.EMPTY_ROW,
                  Iterator[InternalRow](GenericRow.of(key, Long.box(id))).asJava,
                  snapshotId)
                .asScala
          }
          val indexCommit = table.newCommit("btree-index")
          try indexCommit.commit(messages.asJava)
          finally indexCommit.close()
          assert(table.store().newIndexFileHandler().scan("btree").size() == 2)
          val before = table.snapshotManager().latestSnapshot().id()
          val legacy = keyType == DataTypes.TIMESTAMP(6)
          withSparkSQLConf("spark.paimon.legacy-timestamp-mapping.enabled" -> legacy.toString) {
            spark.sql("CALL sys.compact_global_index('test.T', 'v', 'btree')").collect()
          }
          assert(table.snapshotManager().latestSnapshot().id() == before)
        }
      }
  }

  test("bitmap row id shards cover incremental fragments and coexist with sorted files") {
    withTable("T") {
      spark.sql("""
                  |CREATE TABLE T (id INT, name STRING)
                  |TBLPROPERTIES (
                  |  'bucket' = '-1',
                  |  'global-index.enabled' = 'true',
                  |  'row-tracking.enabled' = 'true',
                  |  'data-evolution.enabled' = 'true',
                  |  'global-index.row-count-per-shard' = '4',
                  |  'sorted-index.records-per-file' = '1',
                  |  'sorted-index.build.max-parallelism' = '4')
                  |""".stripMargin)

      def build(procedure: String = "create_global_index"): Unit = {
        spark
          .sql(s"CALL sys.$procedure(table => 'test.T', index_column => 'name', " +
            "index_type => 'bitmap')")
          .collect()
      }

      def fileRanges: Seq[(Long, Long)] =
        loadTable("T")
          .store()
          .newIndexFileHandler()
          .scan("bitmap")
          .asScala
          .map {
            entry =>
              val meta = entry.indexFile().globalIndexMeta()
              (meta.rowRangeStart(), meta.rowRangeEnd())
          }
          .toList
          .sorted

      spark.sql("INSERT INTO T VALUES (0, 'B'), (1, 'A')")
      // Seed the sorted layout produced by older Spark versions and by Flink.
      val table = loadTable("T")
      val sortedRows = Seq[InternalRow](
        GenericRow.of(BinaryString.fromString("A"), Long.box(1)),
        GenericRow.of(BinaryString.fromString("B"), Long.box(0)))
      val writer = new SortedGlobalIndexWriter(table, "bitmap").withIndexFields(Seq("name").asJava)
      val messages = writer.buildForSinglePartition(
        new Range(0, 1),
        BinaryRow.EMPTY_ROW,
        sortedRows.iterator.asJava,
        table.snapshotManager().latestSnapshot().id())
      val commit = table.newCommit("legacy-bitmap-index")
      try commit.commit(messages)
      finally commit.close()
      assert(fileRanges == Seq((0L, 1L), (0L, 1L)))

      spark.sql("INSERT INTO T VALUES (2, 'B'), (3, NULL), (4, 'A'), (5, 'B')")
      build()
      spark.sql("INSERT INTO T VALUES (6, NULL), (7, 'B'), (8, 'B')")
      build()
      build()
      assert(fileRanges == Seq((0L, 1L), (0L, 1L), (2L, 3L), (4L, 5L), (6L, 7L), (8L, 8L)))
      checkAnswer(spark.sql("SELECT id FROM T WHERE name = 'B'"), Seq(0, 2, 5, 7, 8).map(Row(_)))
      checkAnswer(spark.sql("SELECT id FROM T WHERE name IS NULL"), Seq(Row(3), Row(6)))
      checkAnswer(spark.sql("SELECT id FROM T WHERE name != 'B'"), Seq(Row(1), Row(4)))
      checkAnswer(
        spark.sql("SELECT id FROM T WHERE name IS NOT NULL"),
        Seq(0, 1, 2, 4, 5, 7, 8).map(Row(_)))

      val beforeCompaction = table.snapshotManager().latestSnapshot()
      assert(beforeCompaction.commitKind() == CommitKind.APPEND)
      assert(beforeCompaction.commitUser().startsWith("global-index-bitmap-create-"))
      withSparkSQLConf("spark.paimon.scan.snapshot-id" -> "1") {
        val error = intercept[RuntimeException](build("compact_global_index"))
        assert(error.getCause.getMessage.contains("does not support time travel"))
        assert(table.snapshotManager().latestSnapshot().id() == beforeCompaction.id())
      }
      build("compact_global_index")
      val compacted = table.snapshotManager().latestSnapshot()
      assert(compacted.id() == beforeCompaction.id() + 1)
      assert(compacted.commitKind() == CommitKind.COMPACT)
      assert(compacted.commitUser().startsWith("Compact-Global-Index-Procedure-Committer_"))
      assert(compacted.deltaRecordCount() == 0L)
      assert(fileRanges == Seq((0L, 3L), (4L, 7L), (8L, 8L)))
      checkAnswer(spark.sql("SELECT id FROM T WHERE name = 'B'"), Seq(0, 2, 5, 7, 8).map(Row(_)))
      checkAnswer(spark.sql("SELECT id FROM T WHERE name IS NULL"), Seq(Row(3), Row(6)))

      build("compact_global_index")
      assert(table.snapshotManager().latestSnapshot().id() == compacted.id())
    }
  }

  test("build bitmap shards across table partitions with a case-insensitive task column name") {
    withSQLConf("spark.sql.caseSensitive" -> "false") {
      withTable("T") {
        spark.sql("""
                    |CREATE TABLE T (id INT, _sorted_index_build_task_id STRING, pt INT)
                    |PARTITIONED BY (pt)
                    |TBLPROPERTIES (
                    |  'bucket' = '-1',
                    |  'global-index.enabled' = 'true',
                    |  'row-tracking.enabled' = 'true',
                    |  'data-evolution.enabled' = 'true',
                    |  'global-index.row-count-per-shard' = '3',
                    |  'sorted-index.null-bitmap-shuffle.enabled' = 'true')
                    |""".stripMargin)

        val values = (0 until 12).map {
          id =>
            val value = if (id == 0 || id == 7) "'match'" else "NULL"
            s"($id, $value, ${id % 2})"
        }
        spark.sql(s"INSERT INTO T VALUES ${values.mkString(",")}")

        def build(option: String): Unit = {
          spark
            .sql(
              "CALL sys.create_global_index(table => 'test.T', " +
                "index_column => '_sorted_index_build_task_id', index_type => 'bitmap', " +
                s"options => '$option')")
            .collect()
        }

        Seq("global-index.row-count-per-shard", "sorted-index.build.max-parallelism").foreach {
          key =>
            val error = intercept[RuntimeException](build(s"$key=0"))
            assert(Iterator.iterate[Throwable](error)(_.getCause).takeWhile(_ != null).exists {
              cause => Option(cause.getMessage).exists(_.contains(s"$key must be positive"))
            })
        }

        build("sorted-index.build.max-parallelism=4")
        val entries = loadTable("T").store().newIndexFileHandler().scan("bitmap").asScala
        assert(entries.map(_.partition()).distinct.size == 2)
        assert(entries.map(_.indexFile().rowCount()).sum == 12)
        assert(entries.forall {
          entry =>
            val meta = entry.indexFile().globalIndexMeta()
            meta.rowRangeStart() / 3 == meta.rowRangeEnd() / 3
        })
        checkAnswer(
          spark.sql("SELECT id FROM T WHERE _sorted_index_build_task_id = 'match'"),
          Seq(Row(0), Row(7)))
      }
    }
  }

  test("create multivalue global index") {
    withTable("T") {
      spark.sql("""
                  |CREATE TABLE T (id INT, tags ARRAY<STRING>)
                  |TBLPROPERTIES (
                  |  'bucket' = '-1',
                  |  'global-index.enabled' = 'true',
                  |  'row-tracking.enabled' = 'true',
                  |  'data-evolution.enabled' = 'true')
                  |""".stripMargin)

      spark.sql(
        "INSERT INTO T VALUES " +
          "(1, array('red', 'blue')), " +
          "(2, array('blue')), " +
          "(3, array('green')), " +
          "(4, array('red', 'red')), " +
          "(5, CAST(NULL AS ARRAY<STRING>)), " +
          "(6, CAST(array() AS ARRAY<STRING>)), " +
          "(7, array(CAST(NULL AS STRING))), " +
          "(8, array('red', CAST(NULL AS STRING)))"
      )

      val output =
        spark
          .sql("CALL sys.create_global_index(table => 'test.T', index_column => 'tags', " +
            "index_type => 'multivalue', options => 'sorted-index.records-per-range=2')")
          .collect()
          .head

      assert(output.getBoolean(0))
      val entries = loadTable("T")
        .store()
        .newIndexFileHandler()
        .scanEntries()
        .asScala
        .map(_.indexFile())
        .filter(_.indexType() == "multivalue")
      assert(entries.size > 1)
      assert(entries.map(_.rowCount()).sum == 8L)
      entries.foreach(entry => assert(entry.globalIndexMeta() != null))
    }
  }

  test("create multivalue global index on array row fields") {
    withTable("T_ROW_ARRAY") {
      spark.sql("""
                  |CREATE TABLE T_ROW_ARRAY (
                  |  id STRING,
                  |  seq BIGINT,
                  |  items ARRAY<STRUCT<
                  |    f_id: BIGINT,
                  |    f_key: STRING,
                  |    f_val: STRING,
                  |    extra: ARRAY<INT>>>
                  |)
                  |TBLPROPERTIES (
                  |  'bucket' = '-1',
                  |  'global-index.enabled' = 'true',
                  |  'row-tracking.enabled' = 'true',
                  |  'data-evolution.enabled' = 'true',
                  |  'fields.items.index-options' = '{"fields":"f_id,f_key,f_val"}'
                  |)
                  |""".stripMargin)

      val structType =
        "STRUCT<f_id: BIGINT, f_key: STRING, f_val: STRING, extra: ARRAY<INT>>"
      val arrayType = s"ARRAY<$structType>"
      spark.sql(s"""
                   |INSERT INTO T_ROW_ARRAY VALUES
                   |  ('r1', 1, array(
                   |    named_struct('f_id', 10L, 'f_key', 'k1', 'f_val', 'v1', 'extra', array(1)),
                   |    named_struct('f_id', 20L, 'f_key', 'k2', 'f_val', 'v2', 'extra', array(2)))),
                   |  ('r2', 1, array(
                   |    named_struct('f_id', 20L, 'f_key', 'k1', 'f_val', 'v1', 'extra', array(3)))),
                   |  ('r2', 2, CAST(NULL AS $arrayType)),
                   |  ('r3', 1, array(CAST(NULL AS $structType))),
                   |  ('r4', 1, CAST(array() AS $arrayType))
                   |""".stripMargin)

      val output = spark
        .sql(
          "CALL sys.create_global_index(table => 'test.T_ROW_ARRAY', " +
            "index_column => 'items', index_type => 'multivalue', " +
            "options => 'sorted-index.records-per-file=2')")
        .collect()
        .head
      assert(output.getBoolean(0))

      val table = loadTable("T_ROW_ARRAY")
      val children = table
        .rowType()
        .getField("items")
        .`type`()
        .asInstanceOf[org.apache.paimon.types.ArrayType]
        .getElementType
        .asInstanceOf[org.apache.paimon.types.RowType]
      val expectedIds = Array(
        children.getField("f_id").id(),
        children.getField("f_key").id(),
        children.getField("f_val").id()
      ).sorted

      val files = table
        .store()
        .newIndexFileHandler()
        .scanEntries()
        .asScala
        .map(_.indexFile())
        .filter(_.indexType() == "multivalue")
      assert(files.size == 3)
      assert(files.map(_.rowCount()).sum == 5L)
      files.foreach {
        file =>
          val meta = org.apache.paimon.globalindex.bitmap.MultiValueIndexFileMeta
            .deserialize(file.globalIndexMeta().indexMeta())
          assert(meta.indexedChildFieldIds().sameElements(expectedIds))
      }

      // Building the index must preserve existing row-filtering semantics.
      val read = table
        .newReadBuilder()
        .withFilter(new org.apache.paimon.predicate.PredicateBuilder(table.rowType())
          .arrayContains("items.f_id", 10L))
      val matched = scala.collection.mutable.ArrayBuffer[String]()
      read
        .newRead()
        .executeFilter()
        .createReader(read.newScan().plan())
        .forEachRemaining(row => matched += row.getString(0).toString)
      assert(matched == Seq("r1"))

      // Removing the selector must preserve the existing child indexes.
      spark.sql("ALTER TABLE T_ROW_ARRAY UNSET TBLPROPERTIES ('fields.items.index-options')")
      val beforeCompaction = table.snapshotManager().latestSnapshot().id()
      spark
        .sql("CALL sys.compact_global_index(table => 'test.T_ROW_ARRAY', " +
          "index_column => 'items', index_type => 'multivalue')")
        .collect()
      assert(table.snapshotManager().latestSnapshot().id() == beforeCompaction)
      checkAnswer(
        spark.sql("SELECT id, seq FROM T_ROW_ARRAY WHERE items IS NULL"),
        Seq(org.apache.spark.sql.Row("r2", 2L)))
    }
  }

  test("create multivalue global index on array row timestamp(9) fields preserves nanoseconds") {
    withTable("T_TS9") {
      val ident = org.apache.paimon.catalog.Identifier.create("test", "T_TS9")
      val schema = org.apache.paimon.schema.Schema
        .newBuilder()
        .column("id", org.apache.paimon.types.DataTypes.INT())
        .column(
          "tags",
          org.apache.paimon.types.DataTypes.ARRAY(
            org.apache.paimon.types.RowType.of(new org.apache.paimon.types.DataField(
              2,
              "stamp",
              org.apache.paimon.types.DataTypes.TIMESTAMP(9))))
        )
        .option("bucket", "-1")
        .option("global-index.enabled", "true")
        .option("row-tracking.enabled", "true")
        .option("data-evolution.enabled", "true")
        .option("fields.tags.index-options", "{\"fields\":\"stamp\"}")
        .build()
      paimonCatalog.createTable(ident, schema, false)

      val table = loadTable("T_TS9")
      val writeBuilder = table.newBatchWriteBuilder()
      val write = writeBuilder.newWrite()
      val commit = writeBuilder.newCommit()
      try {
        write.write(
          org.apache.paimon.data.GenericRow.of(
            Integer.valueOf(1),
            new org.apache.paimon.data.GenericArray(Array[AnyRef](org.apache.paimon.data.GenericRow
              .of(org.apache.paimon.data.Timestamp.fromEpochMillis(0L, 100))))
          ))
        write.write(
          org.apache.paimon.data.GenericRow.of(
            Integer.valueOf(2),
            new org.apache.paimon.data.GenericArray(Array[AnyRef](org.apache.paimon.data.GenericRow
              .of(org.apache.paimon.data.Timestamp.fromEpochMillis(0L, 200))))
          ))
        commit.commit(write.prepareCommit())
      } finally {
        write.close()
        commit.close()
      }

      val output = spark
        .sql("CALL sys.create_global_index(table => 'test.T_TS9', " +
          "index_column => 'tags', index_type => 'multivalue')")
        .collect()
        .head
      assert(output.getBoolean(0))

      val files = loadTable("T_TS9")
        .store()
        .newIndexFileHandler()
        .scanEntries()
        .asScala
        .map(_.indexFile())
        .filter(_.indexType() == "multivalue")
      assert(files.size == 1)

      val rawMeta = files.head.globalIndexMeta().indexMeta()
      val meta = org.apache.paimon.globalindex.bitmap.MultiValueIndexFileMeta.deserialize(rawMeta)
      val boundsOffset = (2 + meta.indexedChildFieldIds().length) * Integer.BYTES
      val bounds = org.apache.paimon.globalindex.SortedIndexFileMeta
        .deserialize(java.util.Arrays.copyOfRange(rawMeta, boundsOffset, rawMeta.length))
      val stampFieldId = table
        .rowType()
        .getField("tags")
        .`type`()
        .asInstanceOf[org.apache.paimon.types.ArrayType]
        .getElementType
        .asInstanceOf[org.apache.paimon.types.RowType]
        .getField("stamp")
        .id()
      val tsSerializer =
        org.apache.paimon.globalindex.KeySerializer
          .create(org.apache.paimon.types.DataTypes.TIMESTAMP(9))

      val firstKey = bounds.getFirstKey
      val lastKey = bounds.getLastKey
      assert(java.nio.ByteBuffer.wrap(firstKey, 0, Integer.BYTES).getInt == stampFieldId)
      assert(java.nio.ByteBuffer.wrap(lastKey, 0, Integer.BYTES).getInt == stampFieldId)
      val firstTs = tsSerializer
        .deserialize(
          org.apache.paimon.memory.MemorySlice
            .wrap(firstKey)
            .slice(Integer.BYTES, firstKey.length - Integer.BYTES))
        .asInstanceOf[org.apache.paimon.data.Timestamp]
      val lastTs = tsSerializer
        .deserialize(
          org.apache.paimon.memory.MemorySlice
            .wrap(lastKey)
            .slice(Integer.BYTES, lastKey.length - Integer.BYTES))
        .asInstanceOf[org.apache.paimon.data.Timestamp]
      assert(firstTs == org.apache.paimon.data.Timestamp.fromEpochMillis(0L, 100))
      assert(lastTs == org.apache.paimon.data.Timestamp.fromEpochMillis(0L, 200))
    }
  }

  test("create btree global index with multiple partitions") {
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

      var values =
        (0 until 65000).map(i => s"($i, 'name_$i', 'p0')").mkString(",")
      spark.sql(s"INSERT INTO T VALUES $values")

      values = (0 until 22222).map(i => s"($i, 'name_$i', 'p0')").mkString(",")
      spark.sql(s"INSERT INTO T VALUES $values")

      values = (0 until 35000).map(i => s"($i, 'name_$i', 'p1')").mkString(",")
      spark.sql(s"INSERT INTO T VALUES $values")

      values = (0 until 100).map(i => s"($i, 'name_$i', 'p1')").mkString(",")
      spark.sql(s"INSERT INTO T VALUES $values")

      values = (0 until 33333).map(i => s"($i, 'name_$i', 'p1')").mkString(",")
      spark.sql(s"INSERT INTO T VALUES $values")

      values = (0 until 100).map(i => s"($i, 'name_$i', 'p2')").mkString(",")
      spark.sql(s"INSERT INTO T VALUES $values")

      values = (0 until 33333).map(i => s"($i, 'name_$i', 'p2')").mkString(",")
      spark.sql(s"INSERT INTO T VALUES $values")

      val submittedStageTasks = mutable.ListBuffer.empty[Int]
      val listener = new SparkListener {
        override def onStageSubmitted(stageSubmitted: SparkListenerStageSubmitted): Unit = {
          submittedStageTasks += stageSubmitted.stageInfo.numTasks
        }
      }
      val output =
        try {
          spark.sparkContext.addSparkListener(listener)
          spark
            .sql(
              "CALL sys.create_global_index(table => 'test.T', index_column => 'name', index_type => 'btree'," +
                " options => 'btree-index.records-per-range=1000')")
            .collect()
            .head
        } finally {
          Utils.waitUntilEventEmpty(spark)
          spark.sparkContext.removeSparkListener(listener)
        }

      assert(output.getBoolean(0))

      val expectedBuildParallelism = (189088L / 1000).toInt
      assert(
        submittedStageTasks.count(_ == expectedBuildParallelism) == 1,
        s"Expected one global build stage with $expectedBuildParallelism tasks, " +
          s"but observed stages with ${submittedStageTasks.mkString(", ")} tasks"
      )

      assertMultiplePartitionsResult("T", 189088L, 3)
    }
  }

  test("create btree index within one spark partition") {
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

      var values =
        (0 until 65000).map(i => s"($i, 'name_$i', 'p0')").mkString(",")
      spark.sql(s"INSERT INTO T VALUES $values")

      values = (0 until 35000).map(i => s"($i, 'name_$i', 'p1')").mkString(",")
      spark.sql(s"INSERT INTO T VALUES $values")

      // force output parallelism = 1
      val output =
        spark
          .sql("CALL sys.create_global_index(table => 'test.T', index_column => 'name', index_type => 'btree'," +
            " options => 'btree-index.records-per-range=1000,btree-index.build.max-parallelism=1')")
          .collect()
          .head

      assert(output.getBoolean(0))

      assertMultiplePartitionsResult("T", 100000L, 2)
    }
  }

  private def assertMultiplePartitionsResult(
      tableName: String,
      rowCount: Long,
      partCount: Int
  ): Unit = {
    val table = loadTable(tableName)
    val btreeEntries = table
      .store()
      .newIndexFileHandler()
      .scanEntries()
      .asScala
      .filter(_.indexFile().indexType() == "btree")
    assert(btreeEntries.nonEmpty)

    // 1. assert total row count
    val totalRowCount = btreeEntries.map(_.indexFile().rowCount()).sum
    assert(totalRowCount == rowCount)

    // 2. assert global index meta not null
    btreeEntries.foreach(e => assert(e.indexFile().globalIndexMeta() != null))

    // 3. assert non-overlapped within each partition
    val entriesByPart = btreeEntries.groupBy(_.partition())
    assert(entriesByPart.size == partCount)

    case class MetaWithKey(meta: SortedIndexFileMeta, first: Object, last: Object)
    val keySerializer = KeySerializer.create(new VarCharType())
    val comparator = keySerializer.createComparator()

    def deserialize(bytes: Array[Byte]): Object = {
      keySerializer.deserialize(MemorySlice.wrap(bytes))
    }

    for ((k, v) <- entriesByPart) {
      val metas = v
        .map(_.indexFile().globalIndexMeta().indexMeta())
        .map(bytes => SortedIndexFileMeta.deserialize(bytes))
        .map(
          m => {
            assert(m.getFirstKey != null)
            assert(m.getLastKey != null)
            MetaWithKey(m, deserialize(m.getFirstKey), deserialize(m.getLastKey))
          })

      val sorted = metas.sortWith((m1, m2) => comparator.compare(m1.first, m2.first) < 0)

      // should not overlap
      sorted.sliding(2).foreach {
        case Seq(prev: MetaWithKey, next: MetaWithKey) =>
          assert(
            comparator.compare(prev.last, next.first) <= 0,
            s"Found overlap for partition ${k.getString(0).toString}. The last key ${prev.last}, next first key ${next.first}"
          )
        case _ => // ignore
      }
    }
  }

  test("btree global index IN predicate with more than 20 literals including NULL") {
    withTable("T") {
      spark.sql("""
                  |CREATE TABLE T (id INT, idx INT)
                  |TBLPROPERTIES (
                  |  'bucket' = '-1',
                  |  'global-index.enabled' = 'true',
                  |  'row-tracking.enabled' = 'true',
                  |  'data-evolution.enabled' = 'true',
                  |  'btree-index.records-per-range' = '2')
                  |""".stripMargin)

      spark.sql(s"INSERT INTO T VALUES ${(0 until 100).map(i => s"($i, $i)").mkString(",")}")
      createBTreeIndex("T", "idx")

      // 21 distinct non-null literals plus NULL is 22 (> 20), so PredicateBuilder keeps a real In
      // leaf that reaches BTreeIndexReader.visitIn with a null (previously an NPE). Pin
      // inSetConversionThreshold high so the pushed predicate stays a plain Catalyst In whose
      // translation carries the null.
      val inList = ((0 to 20).map(_.toString) :+ "NULL").mkString(", ")
      withSQLConf("spark.sql.optimizer.inSetConversionThreshold" -> "100") {
        checkAnswer(
          sql(s"SELECT id FROM T WHERE idx IN ($inList) ORDER BY id"),
          (0 to 20).map(Row(_)))
      }
    }
  }

  private def createBTreeIndex(tableName: String, column: String): Unit = {
    spark
      .sql(
        s"CALL sys.create_global_index(table => 'test.$tableName', " +
          s"index_column => '$column', index_type => 'btree')")
      .collect()
  }
}
