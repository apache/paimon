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

import org.apache.spark.SparkConf
import org.apache.spark.sql.catalyst.expressions.UnscaledValue
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan

abstract class PaimonDecimalProductTestBase extends PaimonSparkTestBase {
  override protected def sparkConf: SparkConf =
    super.sparkConf
      .set("spark.sql.ansi.enabled", "false")
      .set("spark.paimon.decimal.compact-arithmetic.enabled", "true")

  private def unscaled(plan: LogicalPlan): Boolean =
    plan.find(_.expressions.exists(_.find(_.isInstanceOf[UnscaledValue]).isDefined)).isDefined

  test("compact decimal expressions keep exact scales, sign, nulls and extreme integer values") {
    withTable("t") {
      sql(
        "CREATE TABLE t (i INT, x DECIMAL(7,2), y DECIMAL(9,3), k BIGINT, z DECIMAL(5,2)) USING paimon")
      sql("""INSERT INTO t VALUES
            |(-2147483648,-99999.99,0.123,3,4.56),
            |(2147483647,99999.99,1.123,4,-3.45),
            |(-1,1.23,0.001,99999,0.00),(0,-0.01,0.001,-1,NULL),
            |(1,NULL,1,0,3.00),(NULL,1.23,1,2,3.01),
            |(100001,1.00,2.00,4,-0.01)""".stripMargin)
      def check(query: String, changed: Boolean): Unit = {
        val opt = spark.sql(query)
        val plan = opt.queryExecution.optimizedPlan
        assert(unscaled(plan) == changed, plan.treeString)
        val result = opt.collect().map(_.toString).sorted.toList
        withSparkSQLConf("spark.paimon.decimal.compact-arithmetic.enabled" -> "false") {
          val base = spark.sql(query)
          assert(!unscaled(base.queryExecution.optimizedPlan))
          assert(opt.schema == base.schema, plan.treeString)
          assert(result == base.collect().map(_.toString).sorted.toList, plan.treeString)
        }
      }
      check("SELECT i*x, x*i, x*z, z*x FROM t", true)
      check("SELECT x+z, x-z, z-x, ((x-x-z)+z)/2, x+z+x+z FROM t", true)
      check("SELECT (x+z-x+z)/2, x/2, x/(-2), x/4, z/5 FROM t", true)
      check("SELECT x/3, z/7, x/0, x/0.03, x+y, CAST(x AS DECIMAL(4,2))+z FROM t", false)
      check("SELECT sum((x+z-x+z)/2), avg((x+x-z+x)/2) FROM t", true)
      check("SELECT sum(i*x),avg(x*i),sum(x*z) FROM t", true)
      check("SELECT avg(v) FROM (SELECT i*x v FROM t UNION ALL SELECT i*x v FROM t) u", true)
      check("SELECT CAST(i AS DECIMAL(9,0))*z, CAST(x AS DECIMAL(6,1))*z FROM t", false)
      check("SELECT k*x, y*i, CAST(i AS DECIMAL(5,0))*x, CAST(x AS DECIMAL(4,0))*i FROM t", false)
      withSparkSQLConf("spark.sql.ansi.enabled" -> "true") {
        check("SELECT i*x, x*z, x+z, x-z, x/2 FROM t", true)
        check("SELECT x/3, z/7, x+y FROM t", false)
        val division = spark.sql("SELECT x / (i - i) FROM t WHERE i = -1")
        assert(!unscaled(division.queryExecution.optimizedPlan))
        val error = intercept[Exception](division.collect())
        assert(error.getMessage.toLowerCase(java.util.Locale.ROOT).contains("zero"))
      }
      check(
        """SELECT i*x FROM (SELECT CAST(id AS INT) i, CAST(id/3 AS DECIMAL(7,2)) x
          | FROM range(32)) other""".stripMargin,
        false)
    }
  }

  test("keep division when rounding is required inside an otherwise exact expression") {
    withTable("t") {
      sql("CREATE TABLE t (x DECIMAL(7,2), y DECIMAL(7,2)) USING paimon")
      sql("""INSERT INTO t SELECT
            | CAST((id % 71 - 35) * 2820.83 AS DECIMAL(7,2)),
            | IF(id % 13 = 0, NULL, CAST((id % 97 - 48) * 2083.02 AS DECIMAL(7,2)))
            | FROM range(1024)""".stripMargin)
      val query = "SELECT ((x-y-x)+x)/2, (x-y)/3, x/0, y/x, (x+y)/-4, x/0.00001 FROM t"
      val df = spark.sql(query)
      val plan = df.queryExecution.optimizedPlan
      assert(unscaled(plan))
      val actual = df.collect().map(_.toString).sorted.toList
      withSparkSQLConf("spark.paimon.decimal.compact-arithmetic.enabled" -> "false") {
        val original = spark.sql(query)
        assert(df.schema == original.schema)
        assert(actual == original.collect().map(_.toString).sorted.toList)
      }
    }
  }

  test("enable compact products and lookup aggregation independently in one session") {
    withTable("f", "d") {
      sql("CREATE TABLE f (k INT, qty INT, price DECIMAL(7,2)) USING paimon")
      sql("CREATE TABLE d (id INT) USING paimon")
      sql("INSERT INTO f VALUES (1,5,1.21), (2,2,3.08), (1,-1,0.02), (3,8,1.02), (2,1,NULL)")
      sql("INSERT INTO d VALUES (1),(1),(2)")
      withSparkSQLConf("spark.sql.cbo.joinReorder.enabled" -> "false") {
        val query = "SELECT id, sum(qty * price) FROM f JOIN d ON k=id GROUP BY id"
        def check(decimal: Boolean, lookup: Boolean): Unit = {
          val df = spark.sql(query)
          val plan = df.queryExecution.optimizedPlan
          assert(unscaled(plan) == decimal, plan.treeString)
          assert(plan.treeString.contains("_paimon_partial") == lookup, plan.treeString)
          assert(df.collect().map(_.toString).sorted.toList == List("[1,12.06]", "[2,6.16]"))
        }
        check(decimal = true, lookup = false)
        withSparkSQLConf("spark.paimon.aggregate.before-lookup.enabled" -> "true") {
          check(decimal = true, lookup = true)
          withSparkSQLConf("spark.paimon.decimal.compact-arithmetic.enabled" -> "false") {
            check(decimal = false, lookup = true)
          }
        }
        check(decimal = true, lookup = false)
      }
    }
  }

  test("do not change products on primary-key or mixed inputs") {
    withTable("pk", "t") {
      sql("""CREATE TABLE pk (i INT, price DECIMAL(7,2)) USING paimon
            |TBLPROPERTIES ('primary-key'='i')""".stripMargin)
      sql("CREATE TABLE t (k INT, amount DECIMAL(7,2)) USING paimon")
      sql("INSERT INTO pk VALUES (2,3.25)")
      sql("INSERT INTO t VALUES (2,0.50)")
      val df = spark.sql("SELECT i*price, i*amount FROM pk JOIN t ON pk.i=t.k")
      assert(!unscaled(df.queryExecution.optimizedPlan))
      assert(df.collect().toList.map(_.toString) == List("[6.50,1.00]"))
    }
  }

  test("keep exact products in an independent append subtree with mixed siblings") {
    withTable("pk", "t") {
      sql("""CREATE TABLE pk (k INT) USING paimon TBLPROPERTIES ('primary-key'='k')""")
      sql("CREATE TABLE t (i INT, price DECIMAL(7,2)) USING paimon")
      sql("INSERT INTO pk VALUES (1)")
      sql("INSERT INTO t VALUES (3,0.50),(-1,0.10),(1,NULL)")
      val totals = "(SELECT SUM(i * price) AS total FROM t) s"
      Seq(
        s"$totals CROSS JOIN pk",
        s"pk CROSS JOIN $totals",
        s"$totals CROSS JOIN (VALUES (1)) AS p(k)").foreach {
        from =>
          val df = spark.sql(s"SELECT total, k FROM $from")
          assert(unscaled(df.queryExecution.optimizedPlan), df.queryExecution.optimizedPlan)
          assert(df.collect().map(_.toString).toList == List("[1.40,1]"))
      }
    }
  }

  test("preserve Spark decimal evaluation for both orders of a mixed union") {
    withTable("pk", "t") {
      sql("""CREATE TABLE pk (i INT, price DECIMAL(7,2)) USING paimon
            |TBLPROPERTIES ('primary-key'='i')""".stripMargin)
      sql("CREATE TABLE t (i INT, price DECIMAL(7,2)) USING paimon")
      sql("INSERT INTO pk VALUES (2,3.25)")
      sql("INSERT INTO t VALUES (3,0.50)")
      for ((left, right) <- Seq(("t", "pk"), ("pk", "t"))) {
        val df = spark.sql(
          s"SELECT SUM(i*price) FROM (SELECT * FROM $left UNION ALL SELECT * FROM $right) u")
        assert(!unscaled(df.queryExecution.optimizedPlan), df.queryExecution.optimizedPlan)
        assert(df.collect().map(_.toString).toList == List("[8.00]"))
      }
    }
  }
}
