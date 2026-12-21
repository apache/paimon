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
import org.apache.spark.sql.catalyst.plans.{Inner, LeftAnti, LeftSemi}
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, Filter, Join}
import org.apache.spark.sql.execution.LocalTableScanExec
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2ScanRelation
import org.apache.spark.sql.execution.joins.BroadcastHashJoinExec

abstract class PaimonJoinExtensionsTestBase extends PaimonSparkTestBase {
  override protected def sparkConf: SparkConf =
    super.sparkConf.set("spark.sql.ansi.enabled", "false")

  private val optimizeIn = "spark.paimon.join.in-subquery.enabled"
  private val deduplicate = "spark.paimon.join.deduplicate-semi-keys.enabled"
  private val pruneEmpty = "spark.paimon.join.prune-empty.enabled"

  test("preserve a compound join before equally selective lookups with opposite key skew") {
    withTable("a", "b", "dim") {
      sql("CREATE TABLE a (i INT, dt INT, k INT) USING paimon")
      sql("CREATE TABLE b (ii INT, ts INT) USING paimon")
      sql("CREATE TABLE dim (x INT, active INT) USING paimon")
      sql("INSERT INTO a SELECT CAST(id AS INT), 1, IF(id=0,8,7) FROM range(0,128,1,1)")
      sql("INSERT INTO b SELECT 0,1 FROM range(0,64,1,1)")
      sql("""INSERT INTO dim
            |SELECT CASE WHEN id IN (0,64) THEN 8 WHEN id<64 THEN 7
            |            WHEN id<128 THEN 9 ELSE 10 END,
            |       CASE WHEN id<64 THEN 1 WHEN id<128 THEN 2 ELSE 0 END
            |FROM range(0,6400,1,1)""".stripMargin)
      withSparkSQLConf(
        optimizeIn -> "true",
        deduplicate -> "true",
        pruneEmpty -> "true",
        "spark.sql.cbo.enabled" -> "true",
        "spark.sql.cbo.joinReorder.enabled" -> "false") {
        val first = "SELECT COUNT(*) FROM a JOIN b ON a.i=b.ii AND a.dt=b.ts"
        val lookup = " JOIN dim ON a.k=dim.x WHERE dim.active="
        assert(spark.sql(first).head().getLong(0) == 64L)
        def check(active: Int): Unit = {
          val df = spark.sql(first + lookup + active)
          val plan = df.queryExecution.optimizedPlan
          val joins = plan.collect { case j: Join => j }
          assert(joins.size == 2, plan.treeString)
          val keys = joins.last.condition.get.references.map(_.name).toSet
          assert(keys == Set("i", "dt", "ii", "ts"), plan.treeString)
          assert(df.head().getLong(0) == 64L)
        }
        check(1)
        // Both filters keep 64 of 6400 rows. Joining the lookup first can
        // multiply rows or discard almost all of them, even with column stats.
        Seq("a", "b", "dim").foreach(
          t => sql(s"ANALYZE TABLE $t COMPUTE STATISTICS FOR ALL COLUMNS"))
        for ((active, matches) <- Seq(1 -> 8002L, 2 -> 1L)) {
          assert(spark.sql("SELECT COUNT(*) FROM a" + lookup + active).head().getLong(0) == matches)
          check(active)
        }
      }
    }
  }

  test("simplify only the inner join of a positive IN without moving existence checks") {
    withTable("f", "d", "e", "x", "y") {
      sql("CREATE TABLE f (k INT, a INT, b INT, p INT) USING paimon PARTITIONED BY (p)")
      sql("CREATE TABLE d (a INT, enabled INT) USING paimon")
      sql("CREATE TABLE e (b INT, enabled INT) USING paimon")
      sql("CREATE TABLE x (k INT, m INT) USING paimon")
      sql("CREATE TABLE y (m INT, flag INT) USING paimon")
      sql("INSERT INTO f VALUES (1,1,2,1), (1,1,2,2), (2,1,2,2), (3,2,2,1), (NULL,1,2,2)")
      sql("INSERT INTO d VALUES (1,1), (1,1), (2,0)")
      sql("INSERT INTO e VALUES (2,1), (2,0)")
      sql("INSERT INTO x VALUES (1,3), (2,4), (1,3), (3,3), (NULL,3)")
      sql("INSERT INTO y VALUES (3,8), (3,9), (4,0), (NULL,8)")

      val base =
        """SELECT f.k, f.p FROM f JOIN d ON f.a=d.a JOIN e ON f.b=e.b
          |WHERE d.enabled=1 AND e.enabled=1 AND """.stripMargin
      val subquery = "SELECT x.k FROM x JOIN y ON x.m=y.m WHERE flag>0"
      val exists =
        """EXISTS (SELECT * FROM x WHERE x.k=f.k)
          |AND NOT EXISTS (SELECT * FROM y WHERE y.flag=f.k-2)""".stripMargin
      val keys = "f.k IN (" + subquery + ")"
      val expected = List((1, 1), (1, 1), (1, 2), (1, 2))
      def check(query: String): Seq[Join] = {
        val df = spark.sql(query)
        assert(df.collect().map(r => (r.getInt(0), r.getInt(1))).toList.sorted == expected)
        df.queryExecution.optimizedPlan.collect { case j: Join => j }
      }
      withSparkSQLConf("spark.sql.cbo.joinReorder.enabled" -> "false", deduplicate -> "true") {
        val original = check(base + exists).map(_.joinType)
        assert(original.contains(LeftAnti) && original.contains(LeftSemi))
        assert(check(base + keys).count(_.joinType == LeftSemi) == 1)
        withSparkSQLConf(optimizeIn -> "true") {
          assert(check(base + exists).map(_.joinType) == original)
          val in = check(base + keys)
          assert(in.head.joinType == Inner, in.toString)
          assert(in.count(_.joinType == LeftSemi) == 2, in.toString)
          val notIn = spark.sql(base + "f.k NOT IN (" + subquery + ")")
          assert(notIn.collect().isEmpty)
          assert(
            notIn.queryExecution.optimizedPlan.collect { case j: Join => j }.head.joinType == Inner)
          val hinted = check(base + keys.replace("SELECT x.k", "SELECT /*+ MERGE(y) */ x.k"))
          assert(hinted.exists(_.hint.rightHint.isDefined))
          assert(hinted.count(_.joinType == LeftSemi) == 1)
          for (key <- Seq("spark.sql.ansi.enabled", "spark.sql.cbo.joinReorder.enabled")) {
            withSparkSQLConf(key -> "true") {
              assert(check(base + keys).count(_.joinType == LeftSemi) == 1)
            }
          }
        }
        assert(check(base + keys).count(_.joinType == LeftSemi) == 1)
      }
    }
  }

  test("let Catalyst estimate the dimension filter once and respect join hints") {
    withTable("f", "dim") {
      sql("CREATE TABLE f (k INT) USING paimon")
      sql("CREATE TABLE dim (dk INT, grp INT) USING paimon")
      sql("INSERT INTO f SELECT CAST(id % 4096 AS INT) FROM range(40960)")
      sql("""INSERT INTO dim SELECT CAST(id AS INT),
            |IF(id < 4000, 0, CAST(id % 4 AS INT)) FROM range(0, 4096, 1, 1)""".stripMargin)
      sql("ANALYZE TABLE dim COMPUTE STATISTICS FOR ALL COLUMNS")
      val query = "SELECT COUNT(*) FROM f JOIN dim ON k=dk WHERE grp=0"
      val limit = "spark.sql.autoBroadcastJoinThreshold"
      withSparkSQLConf(
        limit -> "16384",
        pruneEmpty -> "true",
        "spark.sql.cbo.enabled" -> "true",
        "spark.sql.cbo.joinReorder.enabled" -> "false",
        "spark.sql.adaptive.enabled" -> "false"
      ) {
        val df = spark.sql(query)
        val dim = df.queryExecution.optimizedPlan.collectFirst {
          case f: Filter if f.output.exists(_.name == "grp") => f
        }.get
        val scan = dim.collectFirst { case r: DataSourceV2ScanRelation => r }.get
        assert(scan.stats.rowCount.contains(BigInt(4096)))
        assert(dim.stats.rowCount.contains(BigInt(1024)))
        assert(df.queryExecution.sparkPlan.find(_.isInstanceOf[BroadcastHashJoinExec]).isDefined)
        assert(df.head().getLong(0) == 40240L)

        def checkShuffle(stmt: String): Unit = {
          val plan = spark.sql(stmt).queryExecution.sparkPlan
          assert(plan.find(_.isInstanceOf[BroadcastHashJoinExec]).isEmpty, plan.treeString)
        }
        checkShuffle(query.replace("SELECT", "SELECT /*+ MERGE(dim) */"))
        withSparkSQLConf(limit -> "-1") {
          checkShuffle(query)
        }
        sql("INSERT INTO dim VALUES (1, 0)")
        checkShuffle(query)
        assert(spark.sql(query).head().getLong(0) == 40250L)
      }
    }
  }

  test("prune an unhinted inner join only for a proven empty split plan") {
    withTable("f", "d", "e") {
      sql("CREATE TABLE f (k INT, p INT) USING paimon PARTITIONED BY (p)")
      sql("CREATE TABLE d (k INT, x INT) USING paimon")
      sql("CREATE TABLE e (k INT, active INT) USING paimon")
      sql("INSERT INTO f VALUES (1,1), (2,2)")
      sql("INSERT INTO d VALUES (1,1), (2,2)")
      sql("INSERT INTO e VALUES (1,1), (2,1)")
      val query = "SELECT f.k FROM f JOIN d ON f.k=d.k JOIN e ON e.k=f.p WHERE d.x=7 AND e.active=1"
      def pruned(q: String): Boolean = spark
        .sql(q)
        .queryExecution
        .sparkPlan
        .find(_.isInstanceOf[LocalTableScanExec])
        .isDefined
      withSparkSQLConf(
        "spark.sql.cbo.joinReorder.enabled" -> "false",
        "spark.sql.adaptive.enabled" -> "false") {
        val other = spark.newSession()
        other.sql(s"USE paimon.$dbName0")
        other.conf.set("spark.sql.adaptive.enabled", "false")
        assert(!pruned(query))
        withSparkSQLConf(pruneEmpty -> "true") {
          assert(pruned(query))
          assert(
            other
              .sql(query)
              .queryExecution
              .sparkPlan
              .find(_.isInstanceOf[LocalTableScanExec])
              .isEmpty)
          assert(spark.sql(query).collect().isEmpty)
          assert(!pruned(query.replace("SELECT", "SELECT /*+ MERGE(d) */")))
          val outer = "SELECT f.k FROM f LEFT JOIN d ON f.k=d.k AND d.x=7"
          assert(!pruned(outer))
          assert(spark.sql(outer).collect().length == 2)
          withSparkSQLConf("spark.sql.ansi.enabled" -> "true") {
            assert(!pruned(query))
          }
        }
        assert(!pruned(query))
        sql("INSERT INTO d VALUES (2,7)")
        withSparkSQLConf(pruneEmpty -> "true") {
          assert(!pruned(query))
          assert(spark.sql(query).head().getInt(0) == 2)
        }
      }
    }
  }

  test("reduce repeated dimension tuples on only the build side of a null-safe semi join") {
    withTable("f", "d", "e", "keys") {
      sql("CREATE TABLE f (k INT, p INT) USING paimon PARTITIONED BY (p)")
      sql("CREATE TABLE d (k INT, a INT, b INT) USING paimon")
      sql("CREATE TABLE e (p INT, flag INT) USING paimon")
      sql("CREATE TABLE keys (x INT, y INT) USING paimon")
      sql("INSERT INTO f VALUES (1,1), (1,1), (2,2), (3,1)")
      sql("INSERT INTO d VALUES (1,5,6), (1,5,6), (2,8,9), (3,NULL,7)")
      sql("INSERT INTO e VALUES (1,1), (2,0)")
      sql("INSERT INTO keys VALUES (5,6), (5,6), (8,9), (NULL,7)")
      val query =
        """SELECT x,y FROM keys LEFT SEMI JOIN
          |(SELECT d.a,d.b FROM f JOIN d ON f.k=d.k JOIN e ON f.p=e.p WHERE e.flag=1) t
          |ON x <=> t.a AND y <=> t.b""".stripMargin
      withSparkSQLConf("spark.sql.cbo.joinReorder.enabled" -> "false", optimizeIn -> "true") {
        def grouped = spark
          .sql(query)
          .queryExecution
          .optimizedPlan
          .collect {
            case j: Join if j.joinType == LeftSemi => j.right
          }
          .head
          .isInstanceOf[Aggregate]
        assert(!grouped)
        withSparkSQLConf(deduplicate -> "true") {
          assert(grouped)
          val df = spark.sql(query)
          val rows = df.collect()
          assert(rows.length == 3 && rows.count(r => r.isNullAt(0) && r.getInt(1) == 7) == 1)
          assert(rows.count(r => !r.isNullAt(0) && r.getInt(0) == 5) == 2)
          val inner = spark.sql(query.replace("LEFT SEMI JOIN", "JOIN"))
          assert(inner.queryExecution.optimizedPlan.find(_.isInstanceOf[Aggregate]).isEmpty)
          assert(inner.collect().length == 9)
        }
        assert(!grouped)
      }
    }
  }

  test("preserve a broadcastable left input when distinct fact keys are expensive") {
    withTable("src", "lookup", "facts") {
      sql("CREATE TABLE src (k INT, v INT, active INT) USING paimon")
      sql("CREATE TABLE lookup (k INT) USING paimon")
      sql("CREATE TABLE facts (k INT, dt INT) USING paimon PARTITIONED BY (dt)")
      sql("INSERT INTO src VALUES (1,21,1), (2,31,0), (3,42,1)")
      sql("INSERT INTO lookup VALUES (1), (1), (3)")
      sql("INSERT INTO facts SELECT CAST(id AS INT), 1 FROM range(0,100000,1,1)")
      withSparkSQLConf(
        "spark.sql.adaptive.enabled" -> "false",
        "spark.sql.cbo.joinReorder.enabled" -> "false",
        optimizeIn -> "true",
        deduplicate -> "true",
        pruneEmpty -> "true",
        "spark.sql.autoBroadcastJoinThreshold" -> "16384"
      ) {
        val query = """SELECT DISTINCT src.v FROM src JOIN lookup ON src.k=lookup.k
                      |JOIN facts ON src.k=facts.k WHERE src.active=1""".stripMargin
        val df = spark.sql(query)
        val plan = df.queryExecution.sparkPlan
        assert(
          plan.find {
            case b: BroadcastHashJoinExec =>
              b.buildSide.toString == "BuildLeft" && b.joinType == Inner
            case _ => false
          }.isDefined,
          plan)
        for (threshold <- Seq("16384", "-1")) {
          withSparkSQLConf("spark.sql.autoBroadcastJoinThreshold" -> threshold) {
            val distinct = spark.sql(query)
            val joins = distinct.queryExecution.optimizedPlan.collect { case j: Join => j }
            assert(joins.size == 2 && joins.forall(_.joinType == Inner), joins)
            assert(distinct.collect().map(_.getInt(0)).sorted.toList == List(21, 42))
          }
        }
      }
    }
  }
}
