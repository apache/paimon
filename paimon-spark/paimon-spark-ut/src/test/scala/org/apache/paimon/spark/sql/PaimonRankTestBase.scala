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

import org.apache.paimon.spark.PaimonSparkTestBase
import org.apache.paimon.spark.extensions.PaimonRankCandidates

import org.apache.spark.SparkConf
import org.apache.spark.sql.execution.{ExplainMode, SparkPlan}
import org.apache.spark.sql.execution.adaptive.{AdaptiveSparkPlanExec, QueryStageExec}

abstract class PaimonRankTestBase extends PaimonSparkTestBase {
  private val rankFilter = "spark.paimon.rank.filter-candidates.enabled"

  override protected def sparkConf: SparkConf =
    super.sparkConf
      .set("spark.sql.optimizer.windowGroupLimitThreshold", "-1")
      .set(rankFilter, "true")

  private def check(stmt: String, enabled: Boolean = true, expectPruning: Boolean = false): Unit = {
    val df = spark.sql(stmt)
    val result = df.collect().map(_.toString).sorted.toList
    def counts(plan: SparkPlan): Seq[Long] = plan match {
      case adaptive: AdaptiveSparkPlanExec => counts(adaptive.executedPlan)
      case stage: QueryStageExec => counts(stage.plan)
      case op: PaimonRankCandidates => Seq(op.metrics("numOutputRows").value)
      case _ => plan.children.flatMap(counts)
    }
    val plan = df.queryExecution.executedPlan
    val outputs = counts(plan)
    assert(outputs.size == (if (enabled) 1 else 0), plan.treeString)
    if (expectPruning) {
      assert(outputs.head >= result.size && outputs.head < 10000L, outputs)
      val formatted = df.queryExecution.explainString(ExplainMode.fromString("formatted"))
      assert(formatted.contains("PaimonRankCandidates"), formatted)
      withSparkSQLConf("spark.sql.ansi.enabled" -> "true") {
        assert(!spark.sql(stmt).queryExecution.sparkPlan.toString.contains("PaimonRankCandidates"))
      }
    }
    withSparkSQLConf(rankFilter -> "false") {
      val base = spark.sql(stmt)
      assert(result == base.collect().map(_.toString).sorted.toList, stmt)
      assert(!base.queryExecution.executedPlan.toString.contains("PaimonRankCandidates"))
      assert(df.schema == base.schema)
    }
  }

  if (gteqSpark3_5) {
    test("prefer Spark's native window group limit when planned") {
      withTable("t") {
        sql("CREATE TABLE t (k INT, v INT) USING paimon")
        sql("INSERT INTO t VALUES (1, 1), (1, 1), (1, 2), (2, 4), (2, 3)")
        val query =
          "SELECT k, v FROM (SELECT *, rank() OVER (PARTITION BY k ORDER BY v) r FROM t) q WHERE r <= 1"
        for (aqe <- Seq("true", "false")) {
          withSparkSQLConf(
            "spark.sql.optimizer.windowGroupLimitThreshold" -> "1000",
            "spark.sql.ansi.enabled" -> "false",
            "spark.sql.adaptive.enabled" -> aqe) {
            val df = spark.sql(query)
            assert(df.collect().map(_.toString).sorted.toList == List("[1,1]", "[1,1]", "[2,3]"))
            val plan = df.queryExecution.executedPlan.toString
            assert(plan.contains("WindowGroupLimit"), plan)
            assert(!plan.contains("PaimonRankCandidates"), plan)
          }
        }
      }
    }
  }

  test("keep all ranking ties and nulls across splits with reused input rows") {
    withTable("t") {
      sql("CREATE TABLE t (id BIGINT, k STRING, v DECIMAL(28,2)) USING paimon")
      sql("""INSERT INTO t SELECT id, IF(id % 7 = 0, NULL, CAST(id % 4 AS STRING)),
            | IF(id % 41 = 0, NULL, CAST((id * 13) % 67 AS DECIMAL(28,2)))
            | FROM range(0, 10000, 1, 6)""".stripMargin)
      for (aqe <- Seq("true", "false")) {
        withSparkSQLConf("spark.sql.adaptive.enabled" -> aqe, "spark.sql.ansi.enabled" -> "false") {
          check(
            "SELECT * FROM (SELECT *, rank() OVER (PARTITION BY k ORDER BY v DESC) r FROM t) z WHERE r <= 1",
            expectPruning = true)
          check(
            "SELECT * FROM (SELECT *, rank() OVER (PARTITION BY k ORDER BY v NULLS LAST) r FROM t) z WHERE r <= 100")
          check(
            "SELECT * FROM (SELECT *, rank() OVER (PARTITION BY k ORDER BY v DESC NULLS FIRST) r FROM t) z WHERE r <= 8")
        }
      }
    }
  }

  test("rank the aggregated rows including rollup and peers on a decimal total") {
    withTable("t") {
      sql("CREATE TABLE t (g INT, v INT, x DECIMAL(18,2)) USING paimon")
      sql("""INSERT INTO t SELECT CAST(id%3 AS INT), CAST(id%77 AS INT),
            | CAST((id%7)-3 AS DECIMAL(18,2)) FROM range(5000)""".stripMargin)
      withSparkSQLConf(
        "spark.sql.ansi.enabled" -> "false",
        "spark.sql.adaptive.enabled" -> "true",
        "spark.sql.shuffle.partitions" -> "4") {
        check(
          """SELECT * FROM (
            | SELECT g,v,s, rank() OVER (PARTITION BY g ORDER BY s DESC) r FROM
            | (SELECT g,v, sum(x) s FROM t GROUP BY ROLLUP(g,v)) m) n WHERE r <= 3""".stripMargin)
      }
    }
  }

  test("leave primary keys and mixed sources on Spark's window plan") {
    withTable("pk", "t") {
      sql("CREATE TABLE pk (i INT, x INT) USING paimon TBLPROPERTIES ('primary-key'='i')")
      sql("CREATE TABLE t (j INT, v INT) USING paimon")
      sql("INSERT INTO pk VALUES (1,4),(2,3)")
      sql("INSERT INTO t VALUES (1,2),(1,5),(2,1)")
      withSparkSQLConf("spark.sql.ansi.enabled" -> "false") {
        check(
          "SELECT * FROM (SELECT *,rank() OVER (PARTITION BY i ORDER BY x) r FROM pk) a WHERE r <= 3",
          false)
        check(
          """SELECT * FROM (SELECT i,x,v,rank() OVER (PARTITION BY i ORDER BY v) r
            | FROM pk JOIN t ON i=j) a WHERE r <= 1""".stripMargin,
          false)
      }
    }
  }

  test("pass through large groups or long keys and leave other window functions untouched") {
    withTable("t") {
      sql("CREATE TABLE t (k STRING, v INT) USING paimon")
      sql("""INSERT INTO t SELECT IF(id = 3100, repeat('x', 2048), CAST(id % 1100 AS STRING)),
            | CAST(id AS INT) FROM range(4400)""".stripMargin)
      def ranked(func: String, k: Int): String =
        s"SELECT * FROM (SELECT *, $func() OVER (PARTITION BY k ORDER BY v DESC) r FROM t) q WHERE r <= $k"
      withSparkSQLConf("spark.sql.ansi.enabled" -> "false") {
        check(ranked("rank", 1))
        check(ranked("rank", 1024))
        check(ranked("rank", 1025), false)
        check(ranked("dense_rank", 2), false)
        check(ranked("row_number", 1), false)
        check(
          "SELECT * FROM (SELECT id,rank() OVER (PARTITION BY id % 4 ORDER BY id) r FROM range(32)) z WHERE r <= 2",
          false)
        check(
          """SELECT * FROM (SELECT k,v,rank() OVER w r, sum(v) OVER w s FROM t
            |WINDOW w AS (PARTITION BY k ORDER BY v)) z WHERE r <= 3""".stripMargin,
          false
        )
      }
    }
  }
}
