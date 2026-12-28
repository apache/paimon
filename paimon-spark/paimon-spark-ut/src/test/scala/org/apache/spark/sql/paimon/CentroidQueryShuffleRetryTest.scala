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

package org.apache.spark.sql.paimon

import org.apache.paimon.spark.PaimonSparkTestBase

import org.apache.spark.{HashPartitioner, MapOutputTrackerMaster, ShuffleDependency, SparkConf, SparkEnv, TaskContext}
import org.apache.spark.rdd.{DeterministicLevel, RDD}
import org.apache.spark.shuffle.{MetadataFetchFailedException, ShuffleHandle, ShuffleReader, ShuffleReadMetricsReporter}
import org.apache.spark.shuffle.sort.SortShuffleManager
import org.scalatest.concurrent.Eventually.{eventually, timeout}
import org.scalatest.time.{Seconds, Span}

import java.util.concurrent.atomic.AtomicIntegerArray

import scala.annotation.tailrec

class CentroidQueryShuffleRetryTest extends PaimonSparkTestBase {

  import testImplicits._

  override protected def sparkConf: SparkConf =
    super.sparkConf
      .setMaster("local[2]")
      .set("spark.test.noStageRetry", "false")
      .set("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
      .set("spark.shuffle.manager", classOf[CentroidRetryShuffleManager].getName)
      .set("spark.sql.adaptive.enabled", "false")
      .set("spark.sql.shuffle.partitions", "2")
      .set("spark.paimon.vector-search.lateral-join.centroid-shuffle.enabled", "true")

  test("centroid shuffle preserves outer rows after a partial fetch retry on unordered input") {
    withTable("T") {
      spark.sql("""CREATE TABLE T (v ARRAY<FLOAT>) TBLPROPERTIES (
                  |'bucket'='-1', 'row-tracking.enabled'='true', 'data-evolution.enabled'='true',
                  |'file.format'='parquet')""".stripMargin)
      // A single writer assigns row IDs 1 and 2 to the exact matches for 0 and 100.
      spark
        .sql("""INSERT INTO T SELECT array(CAST((id - 1) * 100 AS FLOAT), 1.0f)
               |FROM range(0, 3, 1, 1)""".stripMargin)
        .collect()
      spark
        .sql("""CALL sys.create_global_index(table=>'test.T',index_column=>'v',
               |index_type=>'ivf-flat',
               |options=>'ivf-flat.sharding=centroid,ivf-flat.dimension=2,ivf-flat.metric=l2,ivf-flat.centroid.nlist=1,ivf-flat.nlist=1')
               |""".stripMargin)
        .collect()

      val routingRetries = spark.sparkContext.longAccumulator
      val input = spark.sparkContext
        .parallelize(Seq(0 -> 0, 1 -> 100), 2)
        .partitionBy(new HashPartitioner(1))
        .mapPartitions {
          rows =>
            // Make the change in shuffle read order on recomputation deterministic.
            val values = rows.map(_._2).toArray.sorted
            if (TaskContext.get().stageAttemptNumber() == 0) values.iterator
            else {
              routingRetries.add(1L)
              values.reverseIterator
            }
        }
      assert(input.outputDeterministicLevel == DeterministicLevel.UNORDERED)
      withTempView("queries") {
        input.toDF("qid").createOrReplaceTempView("queries")
        val result = spark
          .sql("""SELECT q.qid, r._ROW_ID, r.__paimon_search_score
                 |FROM (SELECT qid, array(CAST(qid AS FLOAT), 1.0f) AS v FROM queries) q,
                 |LATERAL (
                 | SELECT _ROW_ID, __paimon_search_score
                 | FROM vector_search('T','v',q.v,1,map('centroid.nprobe','1','ivf.nprobe','1'))
                 |) r""".stripMargin)
          .queryExecution
          .toRdd
        val manager = SparkEnv.get.shuffleManager.asInstanceOf[CentroidRetryShuffleManager]
        manager.failFirstRead(result)
        val pairs = result.map(r => (r.getInt(0), r.getLong(1), r.getFloat(2))).collect().sorted
        assert(pairs.toList == List((0, 1L, 1.0f), (100, 2L, 1.0f)))
        assert(routingRetries.value == 1L)
        assert(manager.reads.get(0) == 2)
        assert(manager.reads.get(1) == 1)
      }
    }
  }
}

/** Inject a single lost routing output into this local SparkContext only. */
private class CentroidRetryShuffleManager(conf: SparkConf) extends SortShuffleManager(conf) {
  val reads = new AtomicIntegerArray(2)
  @volatile private var routingId = -1
  @volatile private var topKId = -1

  def failFirstRead(result: RDD[_]): Unit = {
    @tailrec
    def shuffleId(rdd: RDD[_], name: String): Int = {
      require(rdd.dependencies.size == 1, s"Expected $name in query lineage")
      rdd.dependencies.head match {
        case shuffle: ShuffleDependency[_, _, _] if rdd.name == name => shuffle.shuffleId
        case dep => shuffleId(dep.rdd, name)
      }
    }
    topKId = shuffleId(result, "Paimon centroid Top-K shuffle")
    routingId = shuffleId(result, "Paimon centroid query shuffle")
  }

  override def getReader[K, C](
      handle: ShuffleHandle,
      startMapIndex: Int,
      endMapIndex: Int,
      startPartition: Int,
      endPartition: Int,
      context: TaskContext,
      metrics: ShuffleReadMetricsReporter): ShuffleReader[K, C] = {
    if (handle.shuffleId == routingId) {
      val attempt = reads.incrementAndGet(startPartition)
      if (startPartition == 0 && attempt == 1) {
        // Partition 1 has only the second outer row. Keep its output while retrying both
        // probes in partition 0, so a change in positional IDs would silently mix queries.
        val env = SparkEnv.get
        val tracker = env.mapOutputTracker.asInstanceOf[MapOutputTrackerMaster]
        eventually(timeout(Span(30, Seconds))) {
          assert(tracker.getNumAvailableOutputs(topKId) == 1)
        }
        tracker.unregisterMapOutput(routingId, 0, env.blockManager.blockManagerId)
        require(tracker.getNumAvailableOutputs(routingId) == 0)
        throw new MetadataFetchFailedException(routingId, startPartition, "Lost routing output")
      }
    }
    super.getReader[K, C](
      handle,
      startMapIndex,
      endMapIndex,
      startPartition,
      endPartition,
      context,
      metrics)
  }
}
