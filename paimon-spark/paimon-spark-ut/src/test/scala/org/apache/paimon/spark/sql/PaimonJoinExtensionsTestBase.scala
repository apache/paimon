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
import org.apache.paimon.spark.extensions.PaimonJoinExtensions

import org.apache.spark.SparkConf
import org.apache.spark.sql.catalyst.expressions.EqualTo
import org.apache.spark.sql.catalyst.plans.{Inner, LeftAnti, LeftSemi}
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, Filter, Join}
import org.apache.spark.sql.execution.LocalTableScanExec
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2ScanRelation
import org.apache.spark.sql.execution.exchange.ReusedExchangeExec
import org.apache.spark.sql.execution.joins.BroadcastHashJoinExec

abstract class PaimonJoinExtensionsTestBase extends PaimonSparkTestBase {
  override protected def sparkConf: SparkConf = {
    val conf = super.sparkConf.set("spark.sql.ansi.enabled", "false")
    conf.set(
      "spark.sql.extensions",
      conf.get("spark.sql.extensions") + "," + classOf[PaimonJoinExtensions].getName)
  }

  test("push down dimension filters and keep cross-input predicates and duplicate keys") {
    withTable("a", "b", "dim") {
      sql("CREATE TABLE a (id INT, n INT, dt INT) USING paimon")
      sql("CREATE TABLE b (id INT, m INT, dt INT) USING paimon")
      sql("CREATE TABLE dim (k INT, w INT, active INT) USING paimon")
      sql("INSERT INTO a VALUES (1, 2, 10), (2, 3, 11), (NULL, 99, 10)")
      sql("INSERT INTO b VALUES (1, 1, 11), (1, 1, 12), (1, 2, 10), (2, 1, 10)")
      sql("INSERT INTO dim VALUES (10, 1, 1), (10, 1, 1), (11, 1, 0), (12, 2, 0)")
      val query =
        """SELECT a.id, b.dt, d.w, e.k FROM a JOIN b ON a.id=b.id
          |JOIN dim d ON d.k=a.dt JOIN dim e ON e.k=b.dt
          |WHERE d.w=e.w AND b.m<a.n AND d.active=1""".stripMargin
      withSparkSQLConf("spark.sql.cbo.joinReorder.enabled" -> "false") {
        val df = spark.sql(query)
        val plan = df.queryExecution.optimizedPlan
        val joins = plan.collect { case j: Join => j }
        assert(joins.size == 3)
        assert(joins.head.condition.get.collect { case e: EqualTo => e }.size == 2, plan.treeString)
        assert(df.collect().map(_.toSeq).toList == List.fill(2)(Seq(1, 11, 1, 11)))
        Seq("spark.sql.ansi.enabled", "spark.sql.cbo.joinReorder.enabled").foreach {
          key =>
            withSparkSQLConf(key -> "true") {
              val unchanged = spark.sql(query)
              val root = unchanged.queryExecution.optimizedPlan.collect { case j: Join => j }.head
              assert(root.right.find(_.isInstanceOf[Join]).isEmpty, root.treeString)
              assert(unchanged.collect().toList == df.collect().toList)
            }
        }
        val hinted = spark.sql(query.replace("SELECT ", "SELECT /*+ MERGE(b) */ "))
        val base = hinted.queryExecution.optimizedPlan.collect { case j: Join => j }
        assert(base.last.hint.rightHint.isDefined, base.toString)
        assert(hinted.collect().toList == df.collect().toList)
      }
    }
  }

  test("keep a filtered group intact while moving a separate dimension in a wide join") {
    withTable("a", "b", "d", "g", "cal") {
      sql("CREATE TABLE a (id INT, k INT, dt INT) USING paimon")
      sql("CREATE TABLE b (x INT, y INT, v INT) USING paimon")
      sql("CREATE TABLE d (sk INT, active INT) USING paimon")
      sql("CREATE TABLE g (z INT, cost INT) USING paimon")
      sql("CREATE TABLE cal (day_id INT) USING paimon")
      sql("INSERT INTO a VALUES (1,10,9), (1,10,9), (2,11,9), (3,12,9), (4,NULL,9)")
      sql("INSERT INTO b VALUES (10,1,2), (10,1,3), (11,2,4), (12,3,5), (NULL,4,6)")
      sql("INSERT INTO d VALUES (10,1), (10,1), (11,1), (12,0), (NULL,1)")
      sql("INSERT INTO g VALUES (10,1), (10,2), (11,NULL), (12,7), (NULL,5)")
      sql("INSERT INTO cal VALUES (9)")
      val extra = (1 to 14).map(i => s"JOIN cal c$i ON a.dt=c$i.day_id").mkString(" ")
      val query =
        s"""SELECT a.id, b.v FROM a JOIN b ON a.k=b.x AND a.id=b.y
           |JOIN (SELECT z FROM g GROUP BY z HAVING sum(cost)>2) t ON a.k=t.z
           |$extra JOIN d ON d.sk=a.k AND d.active=1""".stripMargin
      withSparkSQLConf("spark.sql.cbo.joinReorder.enabled" -> "false") {
        def check(stmt: String, moved: Boolean): Unit = {
          val df = spark.sql(stmt)
          val plan = df.queryExecution.optimizedPlan
          val joins = plan.collect { case j: Join => j }
          val pair = joins.find(_.condition.exists(_.collect { case e: EqualTo => e }.size == 2))
          assert(pair.isDefined, plan.treeString)
          assert(pair.get.left.find(_.isInstanceOf[Join]).isDefined == moved, plan.treeString)
          assert(
            joins.count(_.right.find(_.isInstanceOf[Aggregate]).isDefined) == 1,
            plan.treeString)
          assert(
            df.collect().map(_.toSeq).sortBy(_(1).asInstanceOf[Int]).toList ==
              List.fill(4)(Seq(1, 2)) ++ List.fill(4)(Seq(1, 3)))
        }
        check(query, moved = true)
        check(query.replace("SELECT a.id", "SELECT /*+ MERGE(b) */ a.id"), moved = false)
      }
    }
  }

  test("reorder a chain of overlapping compound joins only once") {
    withTable("a", "b", "c") {
      Seq("a", "b", "c").foreach {
        table =>
          sql(s"CREATE TABLE $table (k INT, v INT) USING paimon")
          sql(s"INSERT INTO $table VALUES (1, 2), (1, 3)")
      }
      val query =
        """SELECT a.k, b.v, c.v FROM a
          |JOIN b ON a.k=b.k AND a.v=b.v
          |JOIN c ON a.k=c.k AND a.v=c.v""".stripMargin
      withSparkSQLConf("spark.sql.cbo.joinReorder.enabled" -> "false") {
        val df = spark.sql(query)
        assert(df.collect().map(_.toSeq).toSet == Set(Seq(1, 2, 2), Seq(1, 3, 3)))
      }
    }
  }

  test("filter lookups before existence checks without multiplying or dropping matches") {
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
      withSparkSQLConf("spark.sql.cbo.joinReorder.enabled" -> "false") {
        val correlated = check(base + exists)
        assert(correlated.take(2).map(_.joinType).toSet == Set(LeftAnti, LeftSemi))
        val in = check(base + keys)
        assert(in.head.joinType == LeftSemi)
        assert(in.count(_.joinType == LeftSemi) == 2, in.toString)
        val notIn = spark.sql(base + "f.k NOT IN (" + subquery + ")")
        assert(notIn.collect().isEmpty)
        assert(
          notIn.queryExecution.optimizedPlan.collect { case j: Join => j }.head.joinType == Inner)
        val hinted = check(base + keys.replace("SELECT x.k", "SELECT /*+ MERGE(y) */ x.k"))
        assert(hinted.exists(_.hint.rightHint.isDefined))
        assert(hinted.count(_.joinType == LeftSemi) == 1)
        withSparkSQLConf("spark.sql.ansi.enabled" -> "true") {
          assert(check(base + keys).count(_.joinType == LeftSemi) == 1)
        }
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
        "spark.sql.cbo.enabled" -> "true",
        "spark.sql.cbo.joinReorder.enabled" -> "false",
        "spark.sql.adaptive.enabled" -> "false") {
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
        assert(pruned(query))
        assert(spark.sql(query).collect().isEmpty)
        assert(!pruned(query.replace("SELECT", "SELECT /*+ MERGE(d) */")))
        val outer = "SELECT f.k FROM f LEFT JOIN d ON f.k=d.k AND d.x=7"
        assert(!pruned(outer))
        assert(spark.sql(outer).collect().length == 2)
        withSparkSQLConf("spark.sql.ansi.enabled" -> "true") {
          assert(!pruned(query))
        }
        sql("INSERT INTO d VALUES (2,7)")
        assert(!pruned(query))
        assert(spark.sql(query).head().getInt(0) == 2)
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
      withSparkSQLConf("spark.sql.cbo.joinReorder.enabled" -> "false") {
        val df = spark.sql(query)
        val build = df.queryExecution.optimizedPlan.collect {
          case j: Join if j.joinType == LeftSemi => j.right
        }.head
        assert(build.isInstanceOf[Aggregate], build.treeString)
        val rows = df.collect()
        assert(rows.length == 3 && rows.count(r => r.isNullAt(0) && r.getInt(1) == 7) == 1)
        assert(rows.count(r => !r.isNullAt(0) && r.getInt(0) == 5) == 2)
        val inner = spark.sql(query.replace("LEFT SEMI JOIN", "JOIN"))
        assert(inner.queryExecution.optimizedPlan.find(_.isInstanceOf[Aggregate]).isEmpty)
        assert(inner.collect().length == 9)
      }
    }
  }

  test("keep the same exchange input as a scalar subquery over a shared compound join") {
    withTable("a", "b", "d", "items") {
      sql("CREATE TABLE a (k INT, n INT, fk INT, v INT) USING paimon")
      sql("CREATE TABLE b (id INT, ticket INT) USING paimon")
      sql("CREATE TABLE d (id INT, keep INT, tag STRING) USING paimon")
      sql("CREATE TABLE items (id INT, color INT) USING paimon")
      sql("""INSERT INTO a VALUES (1, 1, 10, 4), (1, 2, 10, 8),
            |(2, 3, 20, 6), (2, 3, 10, 16), (NULL, 1, 10, 42)""".stripMargin)
      sql("INSERT INTO b VALUES (1, 1), (1, 1), (1, 2), (2, 3), (3, 3), (NULL, 1)")
      sql("INSERT INTO d VALUES (10, 1, 'x'), (10, 0, 'y'), (20, 0, 'z')")
      sql("INSERT INTO items VALUES (1, 1), (1, 1), (2, 2), (3, 1)")
      val grouped =
        """SELECT a.k, d.tag, color, SUM(v) AS amount FROM a
          |JOIN b ON a.k = b.id AND a.n = b.ticket
          |JOIN d ON a.fk = d.id JOIN items i ON a.k = i.id
          |WHERE d.keep = 1 GROUP BY a.k, d.tag, color""".stripMargin
      val query =
        s"""WITH matches AS ($grouped)
           |SELECT k, tag, SUM(amount) FROM matches WHERE color = 1
           |GROUP BY k, tag HAVING SUM(amount) > (SELECT AVG(amount) FROM matches)""".stripMargin
      withSparkSQLConf(
        "spark.sql.cbo.joinReorder.enabled" -> "false",
        "spark.sql.adaptive.enabled" -> "false",
        "spark.sql.autoBroadcastJoinThreshold" -> "-1") {
        def check(q: String, lookups: Int): Unit = {
          val df = spark.sql(q)
          val plan = df.queryExecution.optimizedPlan
          val compound = plan.collect {
            case j: Join if j.condition.exists(_.collect { case e: EqualTo => e }.size == 2) => j
          }.head
          assert(compound.left.collect { case j: Join => j }.size == lookups, plan.treeString)
          if (lookups == 1) {
            val physical = df.queryExecution.executedPlan
            assert(
              (physical +: physical.subqueriesAll).exists(
                _.find(_.isInstanceOf[ReusedExchangeExec]).isDefined),
              physical.treeString)
          }
          assert(df.collect().map(_.toSeq).toList == List(Seq(1, "x", 32L)))
        }
        withSparkSQLConf("spark.sql.exchange.reuse" -> "true") {
          check(query, 1)
          // Matching column names and join keys alone cannot establish reuse.
          val other = grouped.replace("d.keep = 1", "d.keep = 0")
          check(query.replace("AVG(amount) FROM matches", s"AVG(amount) FROM ($other) alt"), 2)
          check(query.replace("AVG(amount) FROM matches", "AVG(v) FROM a JOIN d ON a.fk = d.id"), 2)
        }
        withSparkSQLConf("spark.sql.exchange.reuse" -> "false") {
          check(query, 2)
        }
      }
    }
  }

  test("a distinct left projection only needs membership of a bare fact key") {
    withTable("r", "src", "lookup") {
      sql("CREATE TABLE src (k INT, v INT, active INT) USING paimon")
      sql("CREATE TABLE lookup (k INT, v INT) USING paimon")
      sql("CREATE TABLE r (k INT, daykey INT) USING paimon PARTITIONED BY(daykey)")
      sql("INSERT INTO src VALUES (1, 21, 1), (1, 21, 1), (2, 21, 0), (3, 31, 1), (4, 42, 1)")
      sql("INSERT INTO lookup VALUES (1, 1), (1, 2), (3, 5), (4, 7)")
      sql("INSERT INTO r VALUES (1, 1), (1, 2), (2, 1), (2, 2), (4, 3), (NULL, 2)")
      val joins = " FROM src JOIN lookup ON src.k=lookup.k JOIN r ON src.k=r.k WHERE src.active=1"
      val q = "SELECT DISTINCT src.v" + joins
      withSparkSQLConf(
        "spark.sql.cbo.joinReorder.enabled" -> "false",
        "spark.sql.autoBroadcastJoinThreshold" -> "-1") {
        def semi(query: String) = spark
          .sql(query)
          .queryExecution
          .optimizedPlan
          .collect {
            case j: Join if j.joinType == LeftSemi => j
          }
          .size
        val df = spark.sql(q)
        val optimized = df.queryExecution.optimizedPlan
        assert(semi(q) == 1, optimized)
        withSparkSQLConf(
          "spark.sql.adaptive.enabled" -> "true",
          "spark.sql.adaptive.autoBroadcastJoinThreshold" -> "16384") {
          assert(semi(q) == 0)
        }
        assert(
          optimized.find {
            case Join(_, _: Aggregate, LeftSemi, _, _) => true
            case _ => false
          }.isDefined,
          optimized)
        assert(df.collect.map(_.getInt(0)).sorted.toList == List(21, 42))
        assert(semi("SELECT src.v" + joins) == 0)
        assert(semi("SELECT DISTINCT r.daykey" + joins) == 0)
        assert(semi("SELECT /*+ BROADCAST(r) */ DISTINCT src.v" + joins) == 0)
        assert(semi(q + " AND r.k>1") == 0)
        assert(semi(q.replace("JOIN r ON", "LEFT JOIN r ON")) == 0)
        assert(semi(q.replace(" WHERE src.active=1", "")) == 0)
        assert(semi("SELECT src.v, count(1)" + joins + " GROUP BY src.v") == 0)
        assert(spark.sql("SELECT src.v" + joins).collect.length == 9)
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
        "spark.sql.autoBroadcastJoinThreshold" -> "16384") {
        val df = spark.sql("""SELECT DISTINCT src.v FROM src JOIN lookup ON src.k=lookup.k
                             |JOIN facts ON src.k=facts.k WHERE src.active=1""".stripMargin)
        val plan = df.queryExecution.sparkPlan
        assert(
          plan.find {
            case b: BroadcastHashJoinExec =>
              b.buildSide.toString == "BuildLeft" && b.joinType == Inner
            case _ => false
          }.isDefined,
          plan)
        assert(df.queryExecution.optimizedPlan.find {
          case j: Join => j.joinType == LeftSemi
          case _ => false
        }.isEmpty)
        assert(df.collect().map(_.getInt(0)).sorted.toList == List(21, 42))
      }
    }
  }
}
