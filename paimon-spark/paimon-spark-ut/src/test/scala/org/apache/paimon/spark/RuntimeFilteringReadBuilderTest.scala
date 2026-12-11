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

package org.apache.paimon.spark

import org.apache.paimon.spark.read.PaimonSupportsRuntimeFiltering

import org.apache.spark.sql.Row
import org.apache.spark.sql.connector.expressions.{Expression, Expressions}
import org.apache.spark.sql.connector.expressions.filter.Predicate
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.execution.adaptive.{AdaptiveSparkPlanExec, QueryStageExec}
import org.apache.spark.sql.execution.exchange.{ReusedExchangeExec, ShuffleExchangeExec}
import org.apache.spark.sql.util.CaseInsensitiveStringMap

class RuntimeFilteringReadBuilderTest extends PaimonSparkTestBase {

  private def newRuntimeFilteringScan(tableName: String): PaimonSupportsRuntimeFiltering =
    SparkTable(loadTable(tableName))
      .newScanBuilder(CaseInsensitiveStringMap.empty())
      .build()
      .asInstanceOf[PaimonSupportsRuntimeFiltering]

  private def inPredicate(value: Int): Predicate = new Predicate(
    "IN",
    Array(Expressions.column("dt"), Expressions.literal(value)).toArray[Expression])

  test("runtime filter replaces ReadBuilder instead of mutating it in place") {
    sql("CREATE TABLE T (id INT, v INT, dt INT) PARTITIONED BY (dt)")
    sql("INSERT INTO T VALUES (1, 10, 202401), (2, 20, 202402), (3, 30, 202403)")

    val scan = newRuntimeFilteringScan("T")
    val before = scan.toBatch.asInstanceOf[PaimonBatch]
    val peerBatch = newRuntimeFilteringScan("T").toBatch.asInstanceOf[PaimonBatch]
    assert(before == peerBatch)
    assert(scan.inputSplits.length == 3)

    // A DPP runtime partition predicate, e.g. dt IN (202401).
    scan.filter(Array(inPredicate(202401)))

    val after = scan.toBatch.asInstanceOf[PaimonBatch]
    // The already-published batch stays whole-batch equal to an unfiltered peer: it is
    // the key of the Spark AQE stage cache (BatchScanExec equality), and mutating the
    // shared ReadBuilder breaks cache lookup and exchange reuse.
    assert(before == peerBatch)
    assert(before.readBuilder ne after.readBuilder)
    // The next toBatch re-plans with the runtime partition filter.
    assert(scan.inputSplits.length == 1)
    assert(after.inputPartitions.map(_.splits.size).sum == 1)

    // A second runtime filter accumulates with the first and again rebuilds instead of
    // mutating the batch published after the first filter.
    val firstFilterOnly = newRuntimeFilteringScan("T")
    firstFilterOnly.filter(Array(inPredicate(202401)))
    val firstFilterReadBuilder = firstFilterOnly.readBuilder

    scan.filter(Array(inPredicate(202402)))

    val after2 = scan.toBatch.asInstanceOf[PaimonBatch]
    assert(after.readBuilder == firstFilterReadBuilder)
    assert(after.readBuilder ne after2.readBuilder)
    // The accumulated filters intersect: dt IN (202401) AND dt IN (202402) prunes all.
    assert(scan.inputSplits.isEmpty)
  }

  test("AQE reuses the exchange of equal DPP-filtered scalar subqueries") {
    withTable("f", "d") {
      sql("CREATE TABLE f (k INT, v DOUBLE, dt INT) PARTITIONED BY (dt)")
      sql("CREATE TABLE d (dt INT, yr INT)")
      sql(
        "INSERT INTO f VALUES (1, 10.0, 1), (1, 20.0, 2), (2, 30.0, 1), (2, 40.0, 2), (3, 50.0, 3)")
      sql("INSERT INTO d VALUES (1, 2000), (2, 2000), (3, 2001)")

      // Disable static subquery reuse so the two equal subqueries are only reusable
      // through the AQE stage cache, which is where the mutation corrupted lookup.
      withSparkSQLConf(
        "spark.sql.adaptive.enabled" -> "true",
        "spark.sql.optimizer.dynamicPartitionPruning.enabled" -> "true",
        "spark.sql.optimizer.dynamicPartitionPruning.reuseBroadcastOnly" -> "false",
        "spark.sql.optimizer.dynamicPartitionPruning.useStats" -> "false",
        "spark.sql.execution.reuseSubquery" -> "false",
        "spark.sql.autoBroadcastJoinThreshold" -> "10m"
      ) {
        val query =
          """SELECT t1.k, t1.s1, t2.s2
            |FROM (
            |  SELECT k, avg(v) AS s1 FROM f WHERE dt IN (SELECT dt FROM d WHERE yr = 2000)
            |  GROUP BY k
            |  HAVING avg(v) > (SELECT avg(v) FROM f JOIN d ON f.dt = d.dt WHERE d.yr = 2000)) t1
            |JOIN (
            |  SELECT k, avg(v) AS s2 FROM f WHERE dt IN (SELECT dt FROM d WHERE yr = 2000)
            |  GROUP BY k
            |  HAVING avg(v) > (SELECT avg(v) FROM f JOIN d ON f.dt = d.dt WHERE d.yr = 2000)) t2
            |  ON t1.k = t2.k""".stripMargin

        var expected: Seq[Row] = Seq.empty
        withSparkSQLConf("spark.sql.adaptive.enabled" -> "false") {
          expected = sql(query).collect().toSeq
        }

        val df = sql(query)
        checkAnswer(df, expected)

        val executed = df.queryExecution.executedPlan.asInstanceOf[AdaptiveSparkPlanExec]
        val reused = collectReusedExchanges(executed.executedPlan)
        assert(
          reused.exists(
            r =>
              r.child.isInstanceOf[
                ShuffleExchangeExec] && r.child.outputPartitioning.numPartitions == 1),
          "the SinglePartition aggregation exchange of the equal scalar subqueries " +
            "should be reused"
        )

        // A cache key mutated after insertion stays in its hash bucket while its equals
        // state flips, so the second branch inserts a duplicate instead of a reuse.
        val keys = executed.context.stageCache.keys.toSeq
        val duplicates = keys.indices.flatMap {
          i => (i + 1 until keys.length).filter(j => keys(i).equals(keys(j))).map(j => (i, j))
        }
        assert(duplicates.isEmpty, s"the AQE stage cache must not hold equal keys: $duplicates")
      }
    }
  }

  // Collects ReusedExchangeExec nodes, descending into subqueries, final AQE plans and stages.
  private def collectReusedExchanges(plan: SparkPlan): Seq[ReusedExchangeExec] = {
    val reused = scala.collection.mutable.ArrayBuffer[ReusedExchangeExec]()
    def collect(p: SparkPlan): Unit = {
      p match {
        case r: ReusedExchangeExec => reused += r
        case a: AdaptiveSparkPlanExec => collect(a.executedPlan)
        case q: QueryStageExec => collect(q.plan)
        case _ =>
      }
      p.children.foreach(collect)
      p.subqueries.foreach(collect)
    }
    collect(plan)
    reused.toSeq
  }
}
