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

import org.apache.paimon.data.GenericArray
import org.apache.paimon.spark.PaimonSparkTestBase
import org.apache.paimon.spark.execution.LateralVectorSearchExec

import org.apache.spark.SparkConf
import org.apache.spark.scheduler.{SparkListener, SparkListenerTaskEnd}
import org.apache.spark.sql.Row
import org.apache.spark.sql.paimon.Utils

import java.util.concurrent.atomic.AtomicLong

import scala.collection.JavaConverters._

class CentroidQueryShuffleTest extends PaimonSparkTestBase {

  override protected def sparkConf: SparkConf =
    super.sparkConf.set("spark.serializer", "org.apache.spark.serializer.KryoSerializer")

  test("centroid shuffle preserves lateral results across ranges and query partitions") {
    withTable("T", "Q") {
      spark.sql("""CREATE TABLE T (id INT, v ARRAY<FLOAT>, p INT)
                  |PARTITIONED BY (p) TBLPROPERTIES (
                  |'bucket'='-1', 'row-tracking.enabled'='true', 'data-evolution.enabled'='true',
                  |'file.format'='parquet', 'deletion-vectors.enabled'='true',
                  |'vector-index.search-mode'='detail', 'global-index.row-count-per-shard'='16')
                  |""".stripMargin)
      spark.sql("""INSERT INTO T
                  |SELECT CAST(id AS INT), array(CAST(id % 4 AS FLOAT), 1.0f),
                  |CAST(id DIV 32 AS INT) FROM range(64)
                  |""".stripMargin)
      spark.sql("INSERT INTO T VALUES (64, CAST(NULL AS ARRAY<FLOAT>), 2)").collect()
      spark
        .sql("""CALL sys.create_global_index(table=>'test.T',index_column=>'v',
               |index_type=>'ivf-flat',
               |options=>'ivf-flat.sharding=centroid,ivf-flat.dimension=2,ivf-flat.metric=l2,ivf-flat.centroid.nlist=2,ivf-flat.nlist=1,ivf-flat.train.sample-ratio=1')
               |""".stripMargin)
        .collect()
      val target = loadTable("T")
      val distinctRanges = target
        .store()
        .newIndexFileHandler()
        .scan(target.snapshotManager().latestSnapshot(), "ivf-flat")
        .asScala
        .map(_.indexFile().globalIndexMeta().rowRangeStart())
        .toSet
      assert(distinctRanges.size > 1)
      val deletedRowId = spark.sql("SELECT _ROW_ID FROM T WHERE id = 0").head().getLong(0)
      spark.sql("DELETE FROM T WHERE id = 0").collect()
      assert(spark.sql("SELECT _ROW_ID FROM T WHERE id = 0").collect().isEmpty)
      spark.sql("""CREATE TABLE Q (qid BIGINT, v ARRAY<FLOAT>) TBLPROPERTIES ('bucket'='-1')""")
      spark.sql("""INSERT INTO Q VALUES
                  |(0, array(0.0f, 1.0f)), (1, array(0.0f, 1.0f)),
                  |(2, array(3.0f, 1.0f)), (3, NULL), (4, array(1.0f, 1.0f))
                  |""".stripMargin)

      def read(enabled: Boolean, probes: Int, predicate: Boolean): Seq[Row] = {
        val queryOptions =
          if (probes > 0) s"map('centroid.nprobe','$probes','ivf.nprobe','1')"
          else "map('ivf.nprobe','1')"
        val filter = if (predicate) "WHERE p = 1" else ""
        readLateralRows(enabled, queryOptions, expectShuffle = enabled, filter = filter)
      }

      val baseline = read(enabled = false, probes = 2, predicate = false)
      val shuffled = read(enabled = true, probes = 2, predicate = false)
      assert(shuffled == baseline)
      assert(
        shuffled.groupBy(_.getLong(0)).mapValues(_.size).toMap ==
          Map(0L -> 3, 1L -> 3, 2L -> 3, 4L -> 3))
      assert(!shuffled.exists(_.getLong(1) == deletedRowId))
      assert(
        read(enabled = true, probes = 1, predicate = false) ==
          read(enabled = false, probes = 1, predicate = false))
      assert(read(enabled = false, probes = 0, predicate = false).nonEmpty)
      val filtered = read(enabled = true, probes = 2, predicate = true)
      assert(filtered.nonEmpty)
      assert(filtered == read(enabled = false, probes = 2, predicate = true))
      val partitionIds =
        spark.sql("SELECT _ROW_ID FROM T WHERE p = 1").collect().map(_.getLong(0)).toSet
      assert(filtered.forall(row => partitionIds.contains(row.getLong(1))))

      val options = "map('centroid.nprobe','2','ivf.nprobe','1')"
      val other = readLateralRows(true, options, expectShuffle = true, filter = "WHERE p = 0")
      assert(other.size == filtered.size)
      assert(other.forall(row => !partitionIds.contains(row.getLong(1))))
      assert(!other.exists(_.getLong(1) == deletedRowId))
      val hits = "r._ROW_ID, r.__paimon_search_score"
      val orderById = "ORDER BY q.qid, r._ROW_ID"

      def checkProjection(select: String, tail: String, expected: Seq[String]): Unit = {
        assert(
          readLateralRows(
            true,
            options,
            expectShuffle = true,
            select = select,
            tail = tail,
            expectedOuterColumns = Some(expected)) ==
            readLateralRows(false, options, expectShuffle = false, select = select, tail = tail))
      }

      checkProjection(s"q.qid, q.v, $hits", orderById, Seq("qid", "v"))
      checkProjection(s"q.qid, $hits", "ORDER BY q.v[0], q.qid, r._ROW_ID", Seq("qid", "v"))
      checkProjection(
        s"q.qid, $hits",
        s"WHERE q.v[0] + r.__paimon_search_score < 2.0f $orderById",
        Seq("qid", "v"))
      checkProjection(hits, "ORDER BY r._ROW_ID, r.__paimon_search_score", Seq.empty)

      def checkRejected(
          message: String,
          queryOptions: String = options,
          filter: String = "",
          select: String = s"q.qid, $hits",
          searchColumns: String = "_ROW_ID, __paimon_search_score"): Unit = {
        val error = intercept[Exception] {
          readLateralRows(
            enabled = true,
            queryOptions = queryOptions,
            expectShuffle = true,
            filter = filter,
            select = select,
            tail = "",
            searchColumns = searchColumns)
        }
        assert(
          Iterator
            .iterate[Throwable](error)(_.getCause)
            .takeWhile(_ != null)
            .exists(e => Option(e.getMessage).exists(_.contains(message))),
          error.toString)
      }

      checkRejected(
        "does not support distance bounds",
        "map('centroid.nprobe','2','max_distance','1.0')")
      checkRejected("Centroid shuffle requires 'centroid.nprobe'", "map('ivf.nprobe','1')")
      Seq("", "0", "-1", "bad").foreach {
        value => checkRejected("to be a positive integer", s"map('centroid.nprobe','$value')")
      }
      checkRejected("only supports partition predicates", filter = "WHERE id > 1")
      checkRejected("only supports partition predicates", filter = "WHERE p = 1 AND id > 1")

      Seq(2, 99).foreach {
        partition =>
          // A partition containing only null vectors and a missing partition both have no probes.
          val filter = s"WHERE p = $partition"
          assert(readLateralRows(true, options, expectShuffle = false, filter = filter).isEmpty)
          assert(readLateralRows(false, options, expectShuffle = false, filter = filter).isEmpty)
      }
      checkRejected("to be a positive integer", "map('centroid.nprobe','0')", "WHERE p = 99")

      checkRejected(
        "only supports searched-table row ID and score projections",
        select = "q.qid, r.id",
        searchColumns = "id")

      val refine = "map('centroid.nprobe','2','ivf.nprobe','1','ivf.refine_factor','2')"
      checkRejected("does not support vector refinement", refine)
      assert(readLateralRows(false, refine, expectShuffle = false).nonEmpty)

      spark.sql("INSERT INTO T VALUES (65, array(2.0f, 1.0f), 3)").collect()
      checkRejected("requires index-only search")
      checkRejected("requires index-only search", filter = "WHERE p = 3")
      assert(readLateralRows(false, options, expectShuffle = false).nonEmpty)
      // An unindexed partition outside the selection cannot enter the search.
      assert(read(enabled = true, probes = 2, predicate = true) == filtered)
      val full = "map('centroid.nprobe','2','ivf.nprobe','1','vector-index.search-mode','full')"
      assert(readLateralRows(true, full, expectShuffle = true, filter = "WHERE p = 1") == filtered)
      checkRejected("requires index-only search", full, "WHERE p = 3")
      val fast = "map('centroid.nprobe','2','ivf.nprobe','1','vector-index.search-mode','fast')"
      assert(readLateralRows(true, fast, expectShuffle = false, filter = "WHERE p = 3").isEmpty)
    }
  }

  test("centroid shuffle distinguishes an empty index from a missing index") {
    withTable("T", "Q") {
      spark.sql("""CREATE TABLE T (v ARRAY<FLOAT>, p INT) PARTITIONED BY (p)
                  |TBLPROPERTIES ('bucket'='-1', 'row-tracking.enabled'='true',
                  |'data-evolution.enabled'='true', 'vector-index.search-mode'='fast')
                  |""".stripMargin)
      spark.sql("INSERT INTO T VALUES (CAST(NULL AS ARRAY<FLOAT>), 0)").collect()
      spark.sql("CREATE TABLE Q (qid BIGINT, v ARRAY<FLOAT>) TBLPROPERTIES ('bucket'='-1')")
      spark.sql("INSERT INTO Q VALUES (0, array(0.0f, 1.0f))").collect()
      val opts = "map('centroid.nprobe','1','ivf.nprobe','1')"
      def search(filter: String): Seq[Row] =
        readLateralRows(true, opts, expectShuffle = false, filter = filter)

      val error = intercept[IllegalArgumentException](search("WHERE p = 99"))
      assert(error.getMessage.contains("no searchable centroid index ranges"))
      spark
        .sql("""CALL sys.create_global_index(table=>'test.T',index_column=>'v',
               |index_type=>'ivf-flat',
               |options=>'ivf-flat.sharding=centroid,ivf-flat.dimension=2,ivf-flat.metric=l2,ivf-flat.centroid.nlist=2,ivf-flat.nlist=1')
               |""".stripMargin)
        .collect()
      assert(search("").isEmpty)
      assert(search("WHERE p = 0").isEmpty)
      assert(search("WHERE p = 99").isEmpty)
    }
  }

  Seq("ivf-pq", "ivf-sq", "ivf-rq", "diskann").foreach {
    kind =>
      test(s"centroid shuffle matches lateral results for $kind") {
        withTable("T", "Q") {
          spark.sql(
            """CREATE TABLE T (id INT, v ARRAY<FLOAT>, p INT)
              |PARTITIONED BY (p) TBLPROPERTIES (
              |'bucket'='-1', 'row-tracking.enabled'='true', 'data-evolution.enabled'='true',
              |'file.format'='parquet', 'fields.v.dimension'='4', 'fields.v.metric'='l2',
              |'vector-index.search-mode'='detail', 'global-index.row-count-per-shard'='256',
              |'global-index.build.max-parallelism'='2')
              |""".stripMargin)
          spark.sql("""INSERT INTO T SELECT CAST(id AS INT),
                      |array(CAST(id AS FLOAT), CAST(id % 17 AS FLOAT),
                      |CAST(id % 23 AS FLOAT), CAST(id % 31 AS FLOAT)),
                      |CAST(id DIV 256 AS INT) FROM range(0, 512, 1, 1)
                      |""".stripMargin)
          val pq = if (kind == "ivf-pq" || kind == "diskann") s",$kind.pq.m=1" else ""
          spark
            .sql(s"""CALL sys.create_global_index(table=>'test.T',index_column=>'v',
                    |index_type=>'$kind',
                    |options=>'$kind.sharding=centroid,$kind.centroid.nlist=2$pq')
                    |""".stripMargin)
            .collect()
          val target = loadTable("T")
          val distinctRanges = target
            .store()
            .newIndexFileHandler()
            .scan(target.snapshotManager().latestSnapshot(), kind)
            .asScala
            .map(_.indexFile().globalIndexMeta().rowRangeStart())
            .toSet
          assert(distinctRanges.size > 1)

          spark.sql("""CREATE TABLE Q (qid BIGINT, v ARRAY<FLOAT>) TBLPROPERTIES ('bucket'='-1')""")
          spark.sql("""INSERT INTO Q VALUES
                      |(0, array(20.0f, 3.0f, 20.0f, 20.0f)),
                      |(1, array(250.0f, 12.0f, 20.0f, 2.0f)),
                      |(2, array(400.0f, 9.0f, 9.0f, 28.0f))
                      |""".stripMargin)
          val queryOptions =
            if (kind == "diskann") "map('centroid.nprobe','2','diskann.l_search','256')"
            else "map('centroid.nprobe','2','ivf.nprobe','1')"
          val baseline = readLateralRows(false, queryOptions, expectShuffle = false)
          val shuffled = readLateralRows(true, queryOptions, expectShuffle = true)
          assert(
            baseline.groupBy(_.getLong(0)).mapValues(_.size).toMap ==
              Map(0L -> 3, 1L -> 3, 2L -> 3))
          assert(shuffled == baseline)
        }
      }
  }

  private def readLateralRows(
      enabled: Boolean,
      queryOptions: String,
      expectShuffle: Boolean,
      filter: String = "",
      select: String = "q.qid, r._ROW_ID, r.__paimon_search_score",
      tail: String = "ORDER BY q.qid, r._ROW_ID",
      expectedOuterColumns: Option[Seq[String]] = None,
      searchColumns: String = "_ROW_ID, __paimon_search_score"): Seq[Row] = {
    var result = Seq.empty[Row]
    withSQLConf(
      "spark.paimon.vector-search.lateral-join.centroid-shuffle.enabled" -> enabled.toString,
      "spark.sql.adaptive.enabled" -> "false",
      "spark.sql.shuffle.partitions" -> "3"
    ) {
      val df = spark.sql(s"""SELECT $select
                            |FROM (SELECT /*+ REPARTITION(3) */ * FROM Q) AS q,
                            |LATERAL (
                            | SELECT $searchColumns
                            | FROM vector_search('T','v',q.v,3,$queryOptions) $filter
                            |) r $tail
                            |""".stripMargin)
      val usedShuffle =
        df.queryExecution.toRdd.toDebugString.contains("Paimon centroid query shuffle")
      assert(usedShuffle == expectShuffle)
      expectedOuterColumns.orElse(if (expectShuffle) Some(Seq("qid")) else None).foreach {
        expected =>
          val search = df.queryExecution.executedPlan.collect {
            case exec: LateralVectorSearchExec => exec
          }.head
          assert(search.child.output.exists(_.name == "v"))
          assert(search.output.dropRight(search.projectOutput.size).map(_.name) == expected)
      }
      result = df.collect().toSeq
    }
    result
  }
}

class CentroidQueryShuffleKryoSpillTest extends PaimonSparkTestBase {

  override protected def sparkConf: SparkConf =
    super.sparkConf
      .set("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
      .set("spark.kryo.registrationRequired", "true")
      .set("spark.shuffle.sort.bypassMergeThreshold", "0")
      .set("spark.shuffle.spill.numElementsForceSpillThreshold", "8")

  test("centroid query shuffle preserves Top-K with strict Kryo and disk spill") {
    withTable("T") {
      spark.sql("""CREATE TABLE T (v ARRAY<FLOAT>) TBLPROPERTIES (
                  |'bucket'='-1', 'row-tracking.enabled'='true', 'data-evolution.enabled'='true',
                  |'file.format'='parquet', 'vector-index.search-mode'='detail',
                  |'global-index.row-count-per-shard'='8')""".stripMargin)
      val builder = loadTable("T").newBatchWriteBuilder()
      val write = builder.newWrite()
      val commit = builder.newCommit()
      try {
        (0 until 32).foreach(
          i => write.write(GenericRow.of(new GenericArray(Array(i.toFloat, 1f)))))
        commit.commit(write.prepareCommit())
      } finally {
        write.close()
        commit.close()
      }
      spark
        .sql("""CALL sys.create_global_index(table=>'test.T',index_column=>'v',
               |index_type=>'ivf-flat',
               |options=>'ivf-flat.sharding=centroid,ivf-flat.dimension=2,ivf-flat.metric=l2,ivf-flat.centroid.nlist=2,ivf-flat.nlist=1')
               |""".stripMargin)
        .collect()

      val enabledKey = "spark.paimon.vector-search.lateral-join.centroid-shuffle.enabled"
      withSQLConf(
        enabledKey -> "false",
        "spark.sql.adaptive.enabled" -> "false",
        "spark.sql.shuffle.partitions" -> "3"
      ) {
        def read(enabled: Boolean, limit: Int): Seq[Row] = {
          spark.conf.set(enabledKey, enabled.toString)
          val df = spark.sql(
            s"""SELECT q.qid, r._ROW_ID, r.__paimon_search_score, q.v
               |FROM (
               | SELECT id AS qid, array(CAST(id % 32 AS FLOAT), 1.0f) AS v
               | FROM range(0, 64, 1, 4)
               |) q, LATERAL (
               | SELECT _ROW_ID, __paimon_search_score
               | FROM vector_search('T','v',q.v,$limit,map('centroid.nprobe','2','ivf.nprobe','1'))
               |) r""".stripMargin)
          val usedShuffle =
            df.queryExecution.toRdd.toDebugString.contains("Paimon centroid query shuffle")
          assert(usedShuffle == enabled)
          val rows = df.collect()
          if (enabled) {
            rows.groupBy(_.getLong(0)).values.foreach {
              matches =>
                val rowIds = matches.map(_.getLong(1))
                assert(rowIds.sameElements(rowIds.sorted))
            }
          }
          rows.sortBy(row => (row.getLong(0), row.getLong(1))).toSeq
        }

        // The larger limit also exercises growth past the initial heap capacity.
        Seq(3, 19).foreach {
          limit =>
            val baseline = read(enabled = false, limit = limit)
            assert(baseline.size == 64 * limit)
            Utils.waitUntilEventEmpty(spark)
            val resultSpill = new AtomicLong
            val listener = new SparkListener {
              override def onTaskEnd(taskEnd: SparkListenerTaskEnd): Unit = {
                val metrics = taskEnd.taskMetrics
                // Result tasks read the final query-ID shuffle without an additional SQL sort.
                if (
                  taskEnd.taskType == "ResultTask" && metrics != null &&
                  metrics.shuffleReadMetrics.recordsRead > 0
                ) {
                  resultSpill.addAndGet(metrics.diskBytesSpilled)
                }
              }
            }
            spark.sparkContext.addSparkListener(listener)
            val shuffled =
              try {
                val rows = read(enabled = true, limit = limit)
                Utils.waitUntilEventEmpty(spark)
                rows
              } finally {
                spark.sparkContext.removeSparkListener(listener)
              }
            assert(
              resultSpill.get() > 0L,
              "Expected the final query-ID shuffle reader to spill to disk")
            assert(shuffled == baseline)
        }
      }
    }
  }
}
