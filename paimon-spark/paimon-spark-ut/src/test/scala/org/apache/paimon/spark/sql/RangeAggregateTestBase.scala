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

import org.apache.paimon.data.Decimal
import org.apache.paimon.spark.PaimonSparkTestBase
import org.apache.paimon.spark.extensions.PaimonAppendRelation

import org.apache.spark.SparkConf
import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.plans.Cross
import org.apache.spark.sql.catalyst.plans.logical.Join
import org.apache.spark.sql.execution.datasources.v2.{DataSourceV2Relation, DataSourceV2ScanRelation}
import org.apache.spark.sql.util.CaseInsensitiveStringMap

import java.util.Collections

abstract class RangeAggregateTestBase extends PaimonSparkTestBase {
  override protected def sparkConf: SparkConf =
    super.sparkConf
      .set("spark.sql.ansi.enabled", "false")

  private val enabled = "spark.paimon.aggregate.merge-ranges.enabled"
  private val reuse = "spark.sql.execution.reuseSubquery"

  private def bucket(lo: Int, hi: Int, limit: Int): String = {
    val from = s"FROM sales WHERE qty BETWEEN $lo AND $hi"
    s"""CASE WHEN (SELECT COUNT(*) $from) > $limit
       |     THEN (SELECT AVG(tax) $from) ELSE (SELECT AVG(net) $from) END""".stripMargin
  }

  private val query =
    s"""SELECT id, ${bucket(1, 20, 1)} AS a, ${bucket(21, 40, 2)} AS b,
       |       ${bucket(41, 60, 0)} AS c
       |FROM VALUES (1), (1), (2) AS reasons(id)""".stripMargin

  private def check(query: String, merge: Boolean): Unit = {
    withSparkSQLConf(reuse -> "false") {
      val baseline = spark.sql(query)
      val baselinePlan = baseline.queryExecution.optimizedPlan
      assert(baselinePlan.collect { case j: Join if j.joinType == Cross => j }.isEmpty)
      val rows = baseline.collect().toList
      withSparkSQLConf(reuse -> "true", enabled -> "true") {
        val df = spark.sql(query)
        val plan = df.queryExecution.optimizedPlan
        val joins = plan.collect { case j: Join if j.joinType == Cross => j }
        assert(joins.size == (if (merge) 1 else 0), plan.treeString)
        if (merge) {
          val scans = plan.collect { case scan: DataSourceV2ScanRelation => scan }
          assert(scans.size == 1)
          assert(scans.head.output.map(_.name).toSet == Set("qty", "tax", "net"))
        }
        assert(df.schema == baseline.schema)
        assert(df.collect().toList == rows)
      }
    }
  }

  test("merge repeated range aggregates on an append table including empty ranges and nulls") {
    withTable("sales") {
      sql("CREATE TABLE sales (qty INT, tax DECIMAL(9,2), net DECIMAL(9,2)) USING paimon")
      check(query, merge = true)
      sql("""INSERT INTO sales VALUES (1, 1.23, 4), (20, 2.46, NULL), (21, 9, 18),
            |(40, NULL, 24), (NULL, 80, 90), (99, 1, 2)""".stripMargin)
      check(query, merge = true)
      check(query + " WHERE id < 0", merge = true)
      check(query.replace("21 AND 40", "20 AND 21"), merge = true)
      check(query.replace("41 AND 60", "21 AND 40"), merge = true)
      withSparkSQLConf("spark.sql.ansi.enabled" -> "true") {
        check(query, merge = false)
      }
      sql("ALTER TABLE sales SET TBLPROPERTIES ('file-index.range-bitmap.columns'='qty')")
      sql("INSERT INTO sales VALUES (25, 1, 2)")
      sql("ALTER TABLE sales UNSET TBLPROPERTIES ('file-index.range-bitmap.columns')")
      check(query, merge = false)
      withSparkSQLConf("spark.paimon.file-index.read.enabled" -> "false") {
        check(query, merge = true)
      }
    }
  }

  test("opt in to range merging per session with native subquery reuse enabled") {
    withTable("sales") {
      sql("CREATE TABLE sales (qty INT, tax DECIMAL(9,2), net DECIMAL(9,2)) USING paimon")
      sql("INSERT INTO sales VALUES (1, 1, 4), (21, 2, 8), (22, 3, 9), (55, 4, NULL)")
      val other = spark.newSession()
      other.sql(s"USE paimon.$dbName0")
      other.conf.set(reuse, "true")
      withSparkSQLConf(reuse -> "true") {
        val baseline = spark.sql(query)
        assert(baseline.queryExecution.optimizedPlan.subqueries.nonEmpty)
        withSparkSQLConf(enabled -> "true") {
          val merged = spark.sql(query)
          def scans(df: org.apache.spark.sql.DataFrame): Int = {
            val p = df.queryExecution.optimizedPlan
            (p +: p.subqueriesAll).map(_.collect { case r: DataSourceV2ScanRelation => r }.size).sum
          }
          assert(scans(baseline) > 1, baseline.queryExecution.optimizedPlan)
          assert(scans(merged) == 1, merged.queryExecution.optimizedPlan)
          assert(other.sql(query).queryExecution.optimizedPlan.subqueries.nonEmpty)
          assert(merged.schema == baseline.schema)
          assert(merged.collect().toList == baseline.collect().toList)
        }
        assert(spark.sql(query).queryExecution.optimizedPlan.subqueries.nonEmpty)
      }
    }
  }

  test("preserve cached aggregate results after an external append") {
    withTable("t") {
      sql("CREATE TABLE t (k INT, v DECIMAL(9,2)) USING paimon")
      sql("INSERT INTO t VALUES (1,10), (2,20)")
      withSparkSQLConf(
        enabled -> "true",
        reuse -> "true",
        "spark.paimon.aggregate.merge-filtered.enabled" -> "true") {
        val one = spark.sql("SELECT COUNT(*) FROM t WHERE k=1")
        val counts = one.crossJoin(spark.sql("SELECT COUNT(*) FROM t WHERE k=2"))
        val from = "FROM t WHERE k BETWEEN 1 AND 2"
        val avg = s"SELECT AVG(v) $from"
        val scalar = spark.sql(s"SELECT IF((SELECT COUNT(*) $from)>0, ($avg), 0)")
        val mean = spark.sql(avg)
        try {
          one.cache().collect()
          mean.cache().collect()
          // Publish a snapshot without invalidating Spark's cache.
          val builder = loadTable("t").newBatchWriteBuilder()
          val writer = builder.newWrite()
          try {
            writer.write(GenericRow.of(1, Decimal.fromUnscaledLong(6000, 9, 2)))
            val commit = builder.newCommit()
            try commit.commit(writer.prepareCommit())
            finally commit.close()
          } finally writer.close()
          assert(counts.collect().toList == List(Row(1L, 1L)))
          assert(scalar.collect().head.getDecimal(0).intValueExact() == 15)
        } finally {
          one.unpersist()
          mean.unpersist()
        }
      }
    }
  }

  test("keep scans separate when reading another column can drop a row") {
    withTable("t") {
      sql("""CREATE TABLE t (a INT, b DECIMAL(9,2), p INT) USING paimon
            |TBLPROPERTIES ('file.format'='csv','file.compression'='none','csv.null-literal'='BAD',
            |  'file-index.range-bitmap.columns'='p', 'write-only'='true')""".stripMargin)
      sql("INSERT INTO t VALUES (1,10,1), (2,NULL,1)")
      sql("INSERT INTO t VALUES (3,30,2)")
      sql("ALTER TABLE t UNSET TBLPROPERTIES ('csv.null-literal')")
      sql("ALTER TABLE t SET TBLPROPERTIES ('csv.mode'='dropmalformed')")
      val from = "FROM t WHERE a BETWEEN 1 AND 3"
      check(s"SELECT IF((SELECT COUNT(*) $from)=3, (SELECT AVG(b) $from), 0)", merge = false)
      withSparkSQLConf("spark.paimon.aggregate.merge-filtered.enabled" -> "true") {
        val result = sql("""SELECT * FROM (SELECT COUNT(*) FROM t WHERE a>=1) x,
                           |(SELECT COUNT(b) FROM t WHERE a<=2) y""".stripMargin)
        checkAnswer(result, Row(3L, 1L))
        sql("ALTER TABLE t SET TBLPROPERTIES ('file.format'='parquet', 'csv.mode'='failfast')")
        val pruned = sql("""SELECT x.ca, y.cb FROM
                           |(SELECT COUNT(a) ca, COUNT(b) cb FROM t WHERE p=1) x,
                           |(SELECT COUNT(a) ca, COUNT(b) cb FROM t WHERE p=2) y""".stripMargin)
        checkAnswer(pruned, Row(2L, 1L))
      }
    }
  }

  test("preserve partition predicates consumed by scan pushdown") {
    withTable("sales") {
      sql("CREATE TABLE sales (qty INT, tax DECIMAL(9,2), p INT) USING paimon PARTITIONED BY (p)")
      sql("INSERT INTO sales VALUES (1,10,1), (1,20,2)")
      val from = "FROM sales WHERE p=1 AND qty BETWEEN 1 AND 2"
      check(s"SELECT (SELECT COUNT(*) $from), (SELECT AVG(tax) $from)", merge = false)
    }
  }

  test("skip unrelated scans, correlated filters, distinct aggregates and grouped aggregates") {
    withTable("sales", "other") {
      sql("CREATE TABLE sales (qty INT, tax DECIMAL(9,2), net DECIMAL(9,2)) USING paimon")
      sql("CREATE TABLE other (qty INT, tax DECIMAL(9,2), net DECIMAL(9,2)) USING paimon")
      sql("INSERT INTO sales VALUES (2, 4, 8)")
      check(query.replaceFirst("FROM sales", "FROM other"), merge = false)
      check(query.replaceFirst("AND 20", "AND 20 AND qty = reasons.id"), merge = false)
      check(query.replaceFirst("AND 20", "AND 14"), merge = false)
      check(query.replace("AVG(tax)", "AVG(DISTINCT tax)"), merge = false)
      check(query.replace("AND 20)", "AND 20 GROUP BY qty)"), merge = false)
    }
  }

  test("skip primary-key tables and non-Paimon inputs") {
    withTable("sales") {
      sql("""CREATE TABLE sales (qty INT, tax DECIMAL(9,2), net DECIMAL(9,2)) USING paimon
            |TBLPROPERTIES ('primary-key' = 'qty', 'bucket' = '1')""".stripMargin)
      check(query, merge = false)
    }
    val values = "(VALUES (1, CAST(1 AS DECIMAL(9,2)), CAST(2 AS DECIMAL(9,2))))"
    check(query.replace("FROM sales", s"FROM $values AS t(qty, tax, net)"), merge = false)
  }

  test("leave scan-side effects, deletion vectors and read options on the original plan") {
    withSparkSQLConf(reuse -> "true", enabled -> "true") {
      val definition = "CREATE TABLE sales (qty INT, tax DECIMAL(9,2), net DECIMAL(9,2))"
      val rules = Seq(
        "scan.plan-auto-tag-for-read.time-retained" -> "1 h",
        "deletion-vectors.enabled" -> "true")
      rules.foreach {
        case (key, value) =>
          withTable("sales") {
            sql(s"$definition USING paimon TBLPROPERTIES ('$key' = '$value')")
            val plan = spark.sql(query).queryExecution.optimizedPlan
            assert(plan.find(_.isInstanceOf[Join]).isEmpty, plan.treeString)
          }
      }
      withTable("sales") {
        sql(s"$definition USING paimon")
        val base = spark
          .table("sales")
          .queryExecution
          .analyzed
          .collect { case r: DataSourceV2Relation => r }
          .head
        val options = new CaseInsensitiveStringMap(Collections.singletonMap("scan.bucket", "0"))
        assert(PaimonAppendRelation.ordinaryAppend(base))
        assert(!PaimonAppendRelation.ordinaryAppend(base.copy(options = options)))
      }
    }
  }
}
