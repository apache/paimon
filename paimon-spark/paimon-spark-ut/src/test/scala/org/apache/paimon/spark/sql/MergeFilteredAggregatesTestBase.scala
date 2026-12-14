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
import org.apache.paimon.spark.extensions.PaimonRangeAggregateExtensions

import org.apache.spark.SparkConf
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2ScanRelation

abstract class MergeFilteredAggregatesTestBase extends PaimonSparkTestBase {
  override protected def sparkConf: SparkConf = {
    val conf = super.sparkConf.set("spark.sql.ansi.enabled", "false")
    conf.set(
      "spark.sql.extensions",
      conf.get("spark.sql.extensions") + "," + classOf[PaimonRangeAggregateExtensions].getName)
  }

  private def check(query: String, expected: Int): Unit = {
    withSparkSQLConf("spark.sql.execution.reuseSubquery" -> "false") {
      val reference = spark.sql(query)
      val rows = reference.collect().toList
      withSparkSQLConf("spark.sql.execution.reuseSubquery" -> "true") {
        val result = spark.sql(query)
        val plan = result.queryExecution.optimizedPlan
        val scans = plan.collect { case scan: DataSourceV2ScanRelation => scan }
        assert(scans.size == expected, result.queryExecution.analyzed.treeString)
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
      check(query.replace("COUNT(v)", "SUM(v)"), 3)
      check(query.replace("k=1", "rand() > 2"), 3)
    }
  }

  test("retain common join predicates with duplicate keys and empty branches") {
    withTable("facts", "dim") {
      sql("CREATE TABLE facts (k INT, active INT) USING paimon")
      sql("CREATE TABLE dim (i INT, v INT) USING paimon")
      sql("INSERT INTO facts VALUES (1,1), (1,0), (2,1), (NULL,1)")
      sql("INSERT INTO dim VALUES (1,1), (1,1), (1,2), (2,NULL)")
      val parts = (1 to 3).map {
        n => s"(SELECT COUNT(*) c$n FROM facts, dim WHERE k=i AND active=1 AND v=$n) t$n"
      }
      val query = "SELECT * FROM " + parts.mkString(", ")
      check(query, 2)
      check(query.replace("k=i", "k>=i"), 6)
    }
  }

  test("preserve different join keys under a subquery alias") {
    withTable("facts", "dim") {
      sql("CREATE TABLE facts (k INT, active INT) USING paimon")
      sql("CREATE TABLE dim (i INT, v INT) USING paimon")
      sql("INSERT INTO facts VALUES (1,1), (1,0), (2,1), (NULL,1)")
      sql("INSERT INTO dim VALUES (1,1), (1,1), (1,2), (2,NULL)")
      val from = "FROM (facts CROSS JOIN dim) j"
      val query =
        s"SELECT * FROM (SELECT COUNT(*) a $from WHERE k=i) l, (SELECT COUNT(*) b $from WHERE active=v) r"
      withSparkSQLConf("spark.sql.autoBroadcastJoinThreshold" -> "-1") {
        check(query, 4)
      }
    }
  }
}
