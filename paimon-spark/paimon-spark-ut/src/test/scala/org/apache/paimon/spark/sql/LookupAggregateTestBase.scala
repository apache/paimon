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
import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.plans.logical.Join

abstract class LookupAggregateTestBase extends PaimonSparkTestBase {
  override protected def sparkConf: SparkConf =
    super.sparkConf
      .set("spark.sql.ansi.enabled", "false")
      .set("spark.paimon.aggregate.before-lookup.enabled", "true")

  test("handle missing keys, duplicate dimension keys and nullable facts") {
    withTable("fact", "dim", "dates") {
      sql(
        "CREATE TABLE fact (k INT, dt INT, qty INT, amount DECIMAL(7,2)) USING paimon PARTITIONED BY (dt)")
      sql("CREATE TABLE dim (id INT, name STRING) USING paimon")
      sql("CREATE TABLE dates (d INT, year INT) USING paimon")
      sql(
        "INSERT INTO fact VALUES (1,1,3,1.23),(1,1,2,4),(1,2,1,NULL),(2,1,1,NULL),(3,1,1,9),(NULL,1,1,4)")
      sql("INSERT INTO dim VALUES (1,'A'),(1,'A'),(1,'B'),(2,'C'),(NULL,'D')")
      sql("INSERT INTO dates VALUES (1,1998),(1,1998),(2,1999)")
      val count =
        """SELECT id AS item_id, COUNT(*) AS n FROM fact, dates, dim
          |WHERE dt=d AND k=id AND year IN (1998, 1999)
          |GROUP BY substr(name,1,1), id, year HAVING COUNT(*)>1""".stripMargin
      val sum = "SELECT id, SUM(qty*amount) AS n FROM fact, dim WHERE k=id GROUP BY id"
      def check(query: String, changed: Boolean): Unit = {
        withSparkSQLConf("spark.sql.ansi.enabled" -> "true") {
          val ref = spark.sql(query)
          val rows = ref.collect().map(_.toString).sorted.toList
          withSparkSQLConf("spark.sql.ansi.enabled" -> "false") {
            val df = spark.sql(query)
            val plan = df.queryExecution.optimizedPlan.treeString
            assert(plan.contains("_paimon_partial") == changed, plan)
            assert(ref.schema == df.schema)
            assert(df.collect().map(_.toString).sorted.toList == rows)
          }
        }
      }
      withSparkSQLConf("spark.sql.cbo.joinReorder.enabled" -> "false") {
        check(sum, true)
        check(sum.replace("k=id", "k=id AND name='A'"), false)
        val nonNull = sum.replace("k=id", "k=id AND name IS NOT NULL")
        check(nonNull, false)
        sql("ANALYZE TABLE dim COMPUTE STATISTICS FOR COLUMNS name")
        check(nonNull, true)
        check(count, true)
        check(count.replace("COUNT(*)", "COUNT(DISTINCT qty)"), false)
        check(sum.replace("SUM", "AVG"), false)
        if (gteqSpark3_3) {
          check(sum.replace("SUM", "TRY_SUM"), false)
        }
        check(sum.replace("qty*amount", "CAST(qty*amount AS DECIMAL(25,2))"), false)
        check(sum.replace("qty*amount", "CAST(id AS DECIMAL(8,2))"), false)
        check(sum.replace("GROUP BY id", "GROUP BY id, dt"), false)
        check(sum.replace("SUM(qty*amount)", "SUM(DISTINCT amount)"), false)
        check(sum.replace("fact, dim WHERE k=id", "fact LEFT JOIN dim ON k=id"), false)
      }
    }
  }

  test("keep the selective join first even when distinct count suggests a unique key") {
    withTable("fact", "dim", "dates") {
      sql("CREATE TABLE fact (k INT, dt INT) USING paimon PARTITIONED BY (dt)")
      sql("CREATE TABLE dim (id INT) USING paimon")
      sql("CREATE TABLE dates (d INT, yr INT) USING paimon")
      sql("INSERT INTO fact SELECT IF(id=1,1,2), 1000 FROM range(10000)")
      sql("INSERT INTO dim VALUES (1)")
      sql("""INSERT INTO dates SELECT CAST(id AS INT), IF(id<1005,1,2) FROM range(1000,1800)
            |UNION ALL SELECT 1000,1 FROM range(40)""".stripMargin)
      sql("ANALYZE TABLE dates COMPUTE STATISTICS FOR COLUMNS d")
      val df = spark.sql("""SELECT dim.id, COUNT(*) FROM fact JOIN dim ON k=dim.id
                           |JOIN dates ON dt=d WHERE yr=1 GROUP BY dim.id""".stripMargin)
      val joins = df.queryExecution.optimizedPlan.collect {
        case j: Join => j.references.iterator.map(_.name).toSet
      }
      assert(joins == Seq(Set("dt", "d"), Set("k", "id")))
      assert(df.collect().toList == List(Row(1, 41L)))
    }
  }

  test("keep both lookups and merge shared labels only after producing wide decimal subtotals") {
    withTable("sales", "labels", "days") {
      sql(
        "CREATE TABLE sales (fk INT, dt INT, v DECIMAL(18,2), w DECIMAL(7,2)) USING paimon PARTITIONED BY (dt)")
      sql("CREATE TABLE labels (id INT, name STRING, city STRING) USING paimon")
      sql("CREATE TABLE days (d INT, yr INT) USING paimon")
      sql("""INSERT INTO sales VALUES (1,1,9999999999999999.99,2.11),
            |(2,1,-9999999999999999.99,-9.87),(1,1,1.25,1.25),(1,2,NULL,NULL),
            |(2,3,3.25,0),(3,1,NULL,NULL),(4,1,100,16),(NULL,1,50,3),(5,4,99,8)""".stripMargin)
      sql(
        """INSERT INTO labels VALUES (1,'same','x'),(1,'same','x'),(2,'same','x'),
          |(2,'same','x'),(2,'other','x'),(3,NULL,'z'),(5,'missing',NULL),(NULL,'null','z')""".stripMargin)
      sql("INSERT INTO days VALUES (1,2001),(1,2001),(2,2002),(3,2001)")
      val base =
        """SELECT name AS customer, city, yr, SUM(v) AS total
          |FROM labels JOIN sales ON id=fk JOIN days ON dt=d
          |WHERE yr BETWEEN 2001 AND 2002 GROUP BY name, city, yr""".stripMargin
      val enabled = "spark.paimon.aggregate.before-lookup.enabled"
      val small = base.replace("SUM(v)", "SUM(w+w)")
      def check(query: String, rewrite: Boolean): Unit = {
        val df = spark.sql(query)
        val plan = df.queryExecution.optimizedPlan.treeString
        assert(plan.contains("_paimon_partial") == rewrite, plan)
        val rows = df.collect().map(_.toString).sorted.toList
        withSparkSQLConf(enabled -> "false") {
          val ref = spark.sql(query)
          assert(!ref.queryExecution.optimizedPlan.treeString.contains("_paimon_partial"))
          assert(ref.schema == df.schema)
          assert(ref.collect().map(_.toString).sorted.toList == rows)
        }
      }
      withSparkSQLConf("spark.sql.cbo.joinReorder.enabled" -> "false") {
        check(base, true)
        check(base.replace("labels JOIN sales", "sales JOIN labels"), true)
        val byId = base.replace("name AS customer, city, yr", "id").replace("name, city, yr", "id")
        check(byId, true)
        check(byId.replace("WHERE yr BETWEEN 2001 AND 2002", ""), false)
        check(small, true)
        check(base.replace("SUM(v)", "SUM(w)"), true)
        check(base.replace("SUM(v)", "SUM(CAST(yr AS DECIMAL(10,0)))"), false)
        check(base.replace("SUM(v)", "SUM(CAST(name AS DECIMAL(10,0)))"), false)
        check(base.replace("SUM(v)", "SUM((w-w+w)/2)"), true)
        check(base.replace("SUM(v)", "SUM(DISTINCT v)"), false)
        check(base.replace("SUM(v)", "SUM(CAST(v AS DECIMAL(25,2)))"), false)
        check(base.replace("SUM(v)", "SUM(IF(v>0,v,NULL))"), false)
        check(base.replace("WHERE yr", "WHERE city='z' AND yr"), false)
        check(base.replace("WHERE yr", "WHERE name IS NOT NULL AND yr"), false)
        check(
          base.replace("JOIN days", "LEFT JOIN days").replace("WHERE yr BETWEEN 2001 AND 2002", ""),
          false)
        check(base.replace("SELECT name", "SELECT /*+ BROADCAST(labels) */ name"), false)
        check(
          base.replace("name AS customer, city,", "city,").replace("BY name, city", "BY city"),
          false)
        check(base.replace("SUM(v)", "SUM(v), MAX(w)"), false)
        withSparkSQLConf(
          "spark.sql.optimizer.excludedRules" -> "org.apache.spark.sql.catalyst.optimizer.DecimalAggregates") {
          val plan = spark.sql(small).queryExecution.optimizedPlan.treeString
          assert(!plan.contains("_paimon_partial"), plan)
        }
      }
    }
  }

  test("do not evaluate potentially throwing casts on unmatched rows") {
    withTable("facts", "dim") {
      sql("CREATE TABLE facts (k INT, raw STRING) USING paimon")
      sql("CREATE TABLE dim (id INT) USING paimon")
      sql("INSERT INTO facts VALUES (1, '1.23'), (2, 'bad')")
      sql("INSERT INTO dim VALUES (1)")
      if (gteqSpark3_4) {
        val df = spark.sql("""SELECT id, SUM(CAST(CAST(raw AS INTERVAL SECOND) AS DECIMAL(10,2)))
                             |FROM facts JOIN dim ON k=id GROUP BY id""".stripMargin)
        assert(!df.queryExecution.optimizedPlan.treeString.contains("_paimon_partial"))
        assert(df.collect().map(_.toString).toList == List("[1,1.23]"))
      }
      // Parse the cast under ANSI as a view can do. Resolve the enclosing SUM
      // after changing the session to legacy mode.
      withSparkSQLConf("spark.sql.ansi.enabled" -> "true") {
        val plan = spark.sessionState.sqlParser.parsePlan(
          "SELECT id, SUM(CAST(raw AS DECIMAL(10,2))) FROM facts JOIN dim ON k=id GROUP BY id")
        withSparkSQLConf(
          "spark.sql.ansi.enabled" -> "false",
          "spark.sql.cbo.joinReorder.enabled" -> "false") {
          val query = spark.sessionState.executePlan(plan)
          val rows = query.executedPlan.executeCollect()
          assert(rows.length == 1 && rows.head.getInt(0) == 1)
          assert(rows.head.getDecimal(1, 20, 2).toString == "1.23")
          assert(!query.optimizedPlan.treeString.contains("_paimon_partial"))
        }
      }
    }
  }
}
