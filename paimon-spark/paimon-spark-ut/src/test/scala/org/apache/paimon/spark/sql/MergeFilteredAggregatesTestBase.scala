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
import org.apache.paimon.spark.read.PaimonLocalScan

import org.apache.spark.SparkConf
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2ScanRelation
import org.apache.spark.sql.functions.{avg, col, count, lit}

abstract class MergeFilteredAggregatesTestBase extends PaimonSparkTestBase {
  override protected def sparkConf: SparkConf =
    super.sparkConf
      .set("spark.sql.ansi.enabled", "false")
      .set("spark.paimon.aggregate.merge-filtered.enabled", "true")

  private def check(query: String, expected: Int): Unit = checkPlan(spark.sql(query), expected)

  private def checkPlan(query: => DataFrame, expected: Int, local: Boolean = false): Unit = {
    val enabled = "spark.paimon.aggregate.merge-filtered.enabled"
    withSparkSQLConf(enabled -> "false") {
      val reference = query
      val rows = reference.collect().toList
      withSparkSQLConf(enabled -> "true") {
        val result = query
        val plan = result.queryExecution.optimizedPlan
        val scans = plan.collect { case scan: DataSourceV2ScanRelation => scan }
        assert(scans.size == expected, plan)
        if (local) assert(scans.forall(_.scan.isInstanceOf[PaimonLocalScan]), plan)
        assert(result.schema == reference.schema)
        assert(result.collect().toList == rows)
      }
    }
  }

  test("combine aggregate products including nullable distinct values and overlapping ranges") {
    withTable("sales") {
      sql("CREATE TABLE sales (k INT, v DECIMAL(7,2)) USING paimon")
      val cols = (1 to 3).map {
        n =>
          s"""(SELECT AVG(v) a$n, COUNT(v) c$n, COUNT(DISTINCT v) d$n FROM sales
             | WHERE k BETWEEN $n AND $n+1 AND (v BETWEEN 1 AND 1+9 OR k=1)) s$n""".stripMargin
      }
      val query = "SELECT * FROM " + cols.mkString(", ") + " LIMIT 10"
      check(query, 1)
      sql("INSERT INTO sales VALUES (1, NULL), (1, 2), (2, 3), (2, 3), (NULL, 1)")
      check(query, 1)
      withSparkSQLConf("spark.sql.ansi.enabled" -> "true") {
        check(query, 3)
      }
      withSparkSQLConf("spark.sql.execution.reuseSubquery" -> "false") {
        check(query, 3)
      }
      check(query.replace("COUNT(v)", "SUM(v)"), 3)
      check(query.replace("k=1", "rand(42) > 0.5"), 3)
    }
  }

  test("require permissive CSV parsing when combining different filters") {
    withTable("t") {
      sql("CREATE TABLE t (k INT, v INT) USING paimon")
      sql("INSERT INTO t VALUES (1,1), (2,NULL)")
      val query = """SELECT * FROM (SELECT COUNT(*) FROM t WHERE k=1) a,
                    |(SELECT COUNT(v) FROM t WHERE k=2) b""".stripMargin
      Seq("permissive" -> 1, "failfast" -> 2, "dropmalformed" -> 2, "invalid" -> 2).foreach {
        case (mode, scans) =>
          withSparkSQLConf("spark.paimon.csv.mode" -> mode) {
            check(query, scans)
          }
      }
    }
  }

  test("give each filter its own aggregate state when a Column is reused") {
    withTable("t") {
      sql("CREATE TABLE t (k INT, v DECIMAL(9,2)) USING paimon")
      sql("INSERT INTO t VALUES (1,1), (1,2), (2,7)")
      val t = spark.table("t")
      val n = count(lit(1))
      val mean = avg(t("v"))
      def branch(k: Int) = t.where(s"k=$k").agg(n.as("n"), mean.as("mean"))
      checkPlan(branch(1).crossJoin(branch(2)), 1)
    }
  }

  test("keep partition count pushdown and respect the full scan policy") {
    withTable("t") {
      sql("CREATE TABLE t (k INT, v DECIMAL(9,2) NOT NULL, p INT) USING paimon PARTITIONED BY (p)")
      sql("INSERT INTO t VALUES (1,10,1), (2,20,2)")
      def query(agg: String, key: String) =
        s"SELECT * FROM (SELECT $agg FROM t WHERE $key=1) a, (SELECT $agg FROM t WHERE $key=2) b"
      val samePartition = query("AVG(v)", "k").replace("WHERE k", "WHERE p=1 AND k")
      withSparkSQLConf("spark.paimon.read.allow.fullScan" -> "false") {
        check(query("AVG(v)", "p"), 2)
        check(samePartition, 2)
      }
      withSparkSQLConf("spark.paimon.read.allow.fullScan" -> "true") {
        check(samePartition, 1)
        Seq("COUNT(*)", "COUNT(v)").foreach {
          agg => checkPlan(spark.sql(query(agg, "p")), 2, local = gteqSpark3_3)
        }
      }
    }
  }

  test("preserve aggregate qualifiers when dropping a column after a cross join") {
    withTable("t") {
      sql("CREATE TABLE t (k INT) USING paimon")
      sql("INSERT INTO t VALUES (1), (1), (2)")
      def count(key: Int) = spark.sql(s"SELECT COUNT(*) AS c FROM t WHERE k = $key")
      checkPlan(count(1).as("a").crossJoin(count(2).as("b")).drop(col("a.c")), 1)
    }
  }

  test("keep ANSI predicates behind their branch filters after switching to legacy mode") {
    withTable("t") {
      sql("CREATE TABLE t (k INT, a INT, b INT, raw STRING) USING paimon")
      sql("INSERT INTO t VALUES (1,1,2,'1'), (2,1,2,'2'), (3,2147483647,-2147483648,'bad')")
      withSparkSQLConf("spark.sql.ansi.enabled" -> "true") {
        Seq("CAST(raw AS INT)", "a + 1", "b - 1").foreach {
          value =>
            def branch(key: String) =
              spark.sql(s"SELECT COUNT(*) AS $key FROM t WHERE k = $key AND $value > 0")
            val left = branch("a")
            val right = branch("b")
            withSparkSQLConf("spark.sql.ansi.enabled" -> "false") {
              checkPlan(left.crossJoin(right), 2)
            }
        }
      }
    }
  }

  test("keep separate scans even when the aggregate inputs have identical joins") {
    withTable("facts", "dim") {
      sql("CREATE TABLE facts (k INT, v INT) USING paimon")
      sql("CREATE TABLE dim (i INT) USING paimon")
      sql("INSERT INTO facts VALUES (1,1), (2,2)")
      sql("INSERT INTO dim VALUES (1), (1), (2)")
      def branch(n: Int) = s"(SELECT COUNT(*) FROM facts JOIN dim ON k=i WHERE v=$n)"
      check(s"SELECT * FROM ${branch(1)} a, ${branch(2)} b", 4)
    }
  }

  test("preserve bucket pruning for metadata filters") {
    withTable("t") {
      sql("""CREATE TABLE t (k INT, v INT) USING paimon
            |TBLPROPERTIES ('bucket'='2', 'bucket-key'='k')""".stripMargin)
      sql("INSERT INTO t VALUES (1,1), (2,2)")
      def branch(n: Int) = s"(SELECT COUNT(*) FROM t WHERE __paimon_bucket=$n AND v=$n)"
      check(s"SELECT * FROM ${branch(0)} a, ${branch(1)} b", 2)
    }
  }
}
