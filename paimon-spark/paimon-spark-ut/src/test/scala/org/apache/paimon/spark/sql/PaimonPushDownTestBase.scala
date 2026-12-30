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

import org.apache.paimon.data.BinaryString
import org.apache.paimon.predicate.{Predicate, PredicateBuilder}
import org.apache.paimon.spark.{PaimonInputPartition, PaimonScan, PaimonSparkTestBase, SparkTable}
import org.apache.paimon.spark.catalyst.optimizer.PushDownDisjunctivePredicates
import org.apache.paimon.table.source.{DataSplit, Split}

import org.apache.spark.sql.{Column, DataFrame, Row}
import org.apache.spark.sql.catalyst.analysis.EliminateSubqueryAliases
import org.apache.spark.sql.catalyst.expressions.{AttributeReference, EqualTo, Expression, Literal, Substring}
import org.apache.spark.sql.catalyst.optimizer.LikeSimplification
import org.apache.spark.sql.catalyst.plans.logical.{Filter, LocalRelation}
import org.apache.spark.sql.catalyst.trees.TreePattern.{DYNAMIC_PRUNING_SUBQUERY, LIMIT, SORT}
import org.apache.spark.sql.connector.read.{InputPartition, ScanBuilder, SupportsPushDownLimit, SupportsPushDownTopN}
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanHelper
import org.apache.spark.sql.execution.datasources.v2.BatchScanExec
import org.apache.spark.sql.functions.{col, expr, lit}
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.assertj.core.api.{Assertions => assertj}
import org.junit.jupiter.api.Assertions

abstract class PaimonPushDownTestBase extends PaimonSparkTestBase with AdaptiveSparkPlanHelper {

  import testImplicits._

  test("EXISTS and NOT EXISTS prune the scan to correlation, join and filter columns") {
    withSQLConf("spark.sql.adaptive.enabled" -> "false") {
      withTable("facts", "dim") {
        sql("CREATE TABLE facts (k INT, dim_id INT, payload STRING) USING paimon")
        sql("CREATE TABLE dim (dim_id INT, flag INT, payload STRING) USING paimon")
        sql("INSERT INTO facts VALUES (1, 10, 'a'), (1, 10, 'b'), (2, 20, 'c'), (NULL, 10, 'd')")
        sql("INSERT INTO dim VALUES (10, 1, 'a'), (20, 0, 'b')")

        for {
          joinCondition <- Seq("ON f.dim_id = d.dim_id", "USING (dim_id)")
          negated <- Seq(false, true)
        } {
          val predicate = if (negated) "NOT EXISTS" else "EXISTS"
          val result = spark.sql(s"""
                                    |SELECT k FROM VALUES (1), (1), (2), (NULL) AS o(k)
                                    |WHERE $predicate (
                                    |  SELECT * FROM facts f JOIN dim d $joinCondition
                                    |  WHERE f.k = o.k AND d.flag = 1)
                                    |""".stripMargin)
          val expected = if (negated) Seq(Row(2), Row(null)) else Seq(Row(1), Row(1))
          checkAnswer(result, expected)

          val schemas = result.queryExecution.executedPlan.collect {
            case batch: BatchScanExec if batch.scan.isInstanceOf[PaimonScan] =>
              val scan = batch.scan.asInstanceOf[PaimonScan]
              scan.table.name() -> scan.readSchema().fieldNames.toSeq
          }.toMap
          withClue(s"$predicate with $joinCondition: ") {
            assert(schemas("facts") == Seq("k", "dim_id"))
            assert(schemas("dim") == Seq("dim_id", "flag"))
          }
        }
      }
    }
  }

  test("EXISTS preserves aggregates on empty input and set operations that compare row values") {
    withTable("records", "other") {
      sql("CREATE TABLE records (k INT, payload STRING) USING paimon")
      sql("CREATE TABLE other (k INT, payload STRING) USING paimon")
      sql("INSERT INTO records VALUES (1, 'a'), (1, 'b')")
      sql("INSERT INTO other VALUES (1, 'c')")
      checkAnswer(
        spark.sql("SELECT 1 WHERE EXISTS (SELECT count(*) FROM records WHERE k = 2)"),
        Seq(Row(1)))
      checkAnswer(
        spark.sql("SELECT 1 WHERE EXISTS (SELECT * FROM records EXCEPT SELECT * FROM other)"),
        Seq(Row(1)))
      checkAnswer(
        spark.sql("SELECT 1 WHERE EXISTS (SELECT * FROM records INTERSECT SELECT * FROM other)"),
        Seq.empty)
    }
  }

  test(s"Paimon push down: apply partition filter push down with non-partitioned table") {
    spark.sql(s"""
                 |CREATE TABLE T (id INT, name STRING, pt STRING)
                 |TBLPROPERTIES ('primary-key'='id, pt', 'bucket'='2')
                 |""".stripMargin)

    spark.sql("INSERT INTO T VALUES (1, 'a', 'p1'), (2, 'b', 'p1'), (3, 'c', 'p2')")

    val q = "SELECT * FROM T WHERE pt = 'p1'"
    Assertions.assertTrue(checkEqualToFilterExists(q, "pt", Literal("p1")))
    checkAnswer(spark.sql(q), Row(1, "a", "p1") :: Row(2, "b", "p1") :: Nil)
  }

  test(s"Paimon push down: apply partition filter push down with partitioned table") {
    spark.sql(s"""
                 |CREATE TABLE T (id INT, name STRING, pt STRING)
                 |TBLPROPERTIES ('primary-key'='id, pt', 'bucket'='2')
                 |PARTITIONED BY (pt)
                 |""".stripMargin)

    spark.sql("INSERT INTO T VALUES (1, 'a', 'p1'), (2, 'b', 'p1'), (3, 'c', 'p2'), (4, 'd', 'p3')")

    // partition filter push down did not hit cases:
    // case 1
    var q = "SELECT * FROM T WHERE id = '1'"
    Assertions.assertTrue(checkFilterExists(q))
    checkAnswer(spark.sql(q), Row(1, "a", "p1") :: Nil)

    // case 2
    // filter "id = '1' or pt = 'p1'" can't push down completely, it still needs to be evaluated after scanning
    q = "SELECT * FROM T WHERE id = '1' or pt = 'p1'"
    Assertions.assertTrue(checkEqualToFilterExists(q, "pt", Literal("p1")))
    checkAnswer(spark.sql(q), Row(1, "a", "p1") :: Row(2, "b", "p1") :: Nil)

    // partition filter push down hit cases:
    // case 1
    q = "SELECT * FROM T WHERE pt = 'p1'"
    Assertions.assertFalse(checkFilterExists(q))
    checkAnswer(spark.sql(q), Row(1, "a", "p1") :: Row(2, "b", "p1") :: Nil)

    // case 2
    q = "SELECT * FROM T WHERE id = '1' and pt = 'p1'"
    Assertions.assertFalse(checkEqualToFilterExists(q, "pt", Literal("p1")))
    checkAnswer(spark.sql(q), Row(1, "a", "p1") :: Nil)

    // case 3
    q = "SELECT * FROM T WHERE pt < 'p3'"
    Assertions.assertFalse(checkFilterExists(q))
    checkAnswer(spark.sql(q), Row(1, "a", "p1") :: Row(2, "b", "p1") :: Row(3, "c", "p2") :: Nil)
  }

  test(s"Paimon push down: apply CONCAT") {
    // Spark support push down CONCAT since Spark 3.4.
    if (gteqSpark3_4) {
      withTable("t") {
        sql(
          """
            |CREATE TABLE t (id int, value int, year STRING, month STRING, day STRING, hour STRING)
            |using paimon
            |PARTITIONED BY (year, month, day, hour)
            |""".stripMargin)

        sql("""
              |INSERT INTO t values
              |(1, 100, '2024', '07', '15', '21'),
              |(2, 200, '2025', '07', '15', '21'),
              |(3, 300, '2025', '07', '16', '22'),
              |(4, 400, '2025', '07', '16', '23'),
              |(5, 440, '2025', '07', '16', '23'),
              |(6, 500, '2025', '07', '17', '00'),
              |(7, 600, '2025', '07', '17', '02')
              |""".stripMargin)

        val q =
          """
            |SELECT * FROM t
            |WHERE CONCAT(year,'-',month,'-',day,'-',hour) BETWEEN '2025-07-16-21' AND '2025-07-17-01'
            |ORDER BY id
            |""".stripMargin
        assert(!checkFilterExists(q))

        checkAnswer(
          spark.sql(q),
          Seq(
            Row(3, 300, "2025", "07", "16", "22"),
            Row(4, 400, "2025", "07", "16", "23"),
            Row(5, 440, "2025", "07", "16", "23"),
            Row(6, 500, "2025", "07", "17", "00"))
        )
      }
    }
  }

  test(s"Paimon push down: apply TRIM/LTRM/RTRIM") {
    // Spark support push down TRIM/LTRM/RTRIM since Spark 3.4.
    if (gteqSpark3_4) {
      withTable("t") {
        sql("""
              |CREATE TABLE t (id int, value int, dt STRING)
              |using paimon
              |PARTITIONED BY (dt)
              |""".stripMargin)

        sql("""
              |INSERT INTO t values
              |(1, 100, 'chelloc'), (1, 100, 'caa'), (1, 100, 'bbc')
              |""".stripMargin)

        val q =
          """
            |SELECT * FROM t
            |WHERE TRIM('c', dt) = 'hello'
            |""".stripMargin
        assert(!checkFilterExists(q))

        checkAnswer(
          spark.sql(q),
          Seq(Row(1, 100, "chelloc"))
        )

        val q1 =
          """
            |SELECT * FROM t
            |WHERE LTRIM('c', dt) = 'aa'
            |""".stripMargin
        assert(!checkFilterExists(q1))

        checkAnswer(
          spark.sql(q1),
          Seq(Row(1, 100, "caa"))
        )

        val q2 =
          """
            |SELECT * FROM t
            |WHERE RTRIM('c', dt) = 'bb'
            |""".stripMargin
        assert(!checkFilterExists(q2))

        checkAnswer(
          spark.sql(q2),
          Seq(Row(1, 100, "bbc"))
        )

        val q3 =
          """
            |SELECT * FROM t
            |WHERE TRIM(LEADING 'c' FROM dt) = 'aa'
            |""".stripMargin
        assert(!checkFilterExists(q2))

        checkAnswer(
          spark.sql(q3),
          Seq(Row(1, 100, "caa"))
        )
      }
    }
  }

  test(s"Paimon push down: apply UPPER") {
    // Spark support push down UPPER since Spark 3.4.
    if (gteqSpark3_4) {
      withTable("t") {
        sql("""
              |CREATE TABLE t (id int, value int, dt STRING)
              |using paimon
              |PARTITIONED BY (dt)
              |""".stripMargin)

        sql("""
              |INSERT INTO t values
              |(1, 100, 'hello')
              |""".stripMargin)

        val q =
          """
            |SELECT * FROM t
            |WHERE UPPER(dt) = 'HELLO'
            |""".stripMargin
        assert(!checkFilterExists(q))

        checkAnswer(
          spark.sql(q),
          Seq(Row(1, 100, "hello"))
        )
      }
    }
  }

  test(s"Paimon push down: apply LOWER") {
    // Spark support push down LOWER since Spark 3.4.
    if (gteqSpark3_4) {
      withTable("t") {
        sql("""
              |CREATE TABLE t (id int, value int, dt STRING)
              |using paimon
              |PARTITIONED BY (dt)
              |""".stripMargin)

        sql("""
              |INSERT INTO t values
              |(1, 100, 'hello')
              |""".stripMargin)

        val q =
          """
            |SELECT * FROM t
            |WHERE LOWER(dt) = 'hello'
            |""".stripMargin
        assert(!checkFilterExists(q))

        checkAnswer(
          spark.sql(q),
          Seq(Row(1, 100, "hello"))
        )
      }
    }
  }

  test(s"Paimon push down: apply SUBSTRING") {
    // Spark support push down LOWER since Spark 3.4.
    if (gteqSpark3_4) {
      withTable("t") {
        sql("""
              |CREATE TABLE t (id int, value int, dt STRING)
              |using paimon
              |PARTITIONED BY (dt)
              |""".stripMargin)

        sql("""
              |INSERT INTO t values
              |(1, 100, '_hello')
              |""".stripMargin)

        val q =
          """
            |SELECT * FROM t
            |WHERE SUBSTRING(dt, 2) = 'hello'
            |""".stripMargin
        assert(!checkFilterExists(q))

        checkAnswer(
          spark.sql(q),
          Seq(Row(1, 100, "_hello"))
        )

        val q1 =
          """
            |SELECT * FROM t
            |WHERE SUBSTRING(dt, 2, 2) = 'he'
            |""".stripMargin
        assert(!checkFilterExists(q1))

        checkAnswer(
          spark.sql(q1),
          Seq(Row(1, 100, "_hello"))
        )
      }
    }
  }

  test("Paimon push down: skip SUBSTRING on a binary partition column") {
    withTable("t") {
      sql("CREATE TABLE t (id INT, b BINARY) USING paimon PARTITIONED BY (b)")
      sql("INSERT INTO t VALUES (1, X'616263'), (2, NULL)")
      val result = spark.sql("SELECT id FROM t WHERE SUBSTRING(b, 1, 2) IS NOT NULL")
      checkAnswer(result, Seq(Row(1)))
      assertSubstringFilter(result)
    }
  }

  test("Paimon push down: prune string partitions alongside binary SUBSTRING") {
    withTable("t") {
      sql("CREATE TABLE t (id INT, p STRING, b BINARY) USING paimon PARTITIONED BY (p, b)")
      sql("INSERT INTO t VALUES (1, 'A', X'616263'), (2, 'A', NULL), (3, 'B', X'616263')")
      val query = "SELECT id FROM t WHERE p = 'A' AND SUBSTRING(b, 1, 2) IS NOT NULL"
      val result = spark.sql(query)
      checkAnswer(result, Seq(Row(1)))
      assertSubstringFilter(result)

      val splits = getPaimonScan(query).inputSplits.map(_.asInstanceOf[DataSplit])
      assert(splits.map(_.partition().getString(0).toString).toSet == Set("A"))
    }
  }

  test(s"Paimon push down: apply CAST") {
    if (gteqSpark3_4) {
      withSparkSQLConf("spark.sql.ansi.enabled" -> "true") {
        withTable("t") {
          sql("""
                |CREATE TABLE t (id int, value int, dt STRING)
                |using paimon
                |PARTITIONED BY (dt)
                |""".stripMargin)

          sql("""
                |INSERT INTO t values
                |(1, 100, '1')
                |""".stripMargin)

          val q = "SELECT * FROM t WHERE dt = 1"
          // String-to-number storage casts do not implement Spark's ANSI semantics.
          assert(checkFilterExists(q))
          checkAnswer(sql(q), Seq(Row(1, 100, "1")))
        }
      }
    }
  }

  test("Paimon push down: prune files by prefixes in partially supported disjunctions") {
    withTable("events") {
      sql("""
            |CREATE TABLE events (id INT, sku STRING, attrs MAP<STRING, STRING>, shard INT)
            |USING paimon PARTITIONED BY (shard)
            |TBLPROPERTIES ('bucket' = '-1', 'fields.sku.stats-mode' = 'full')
            |""".stripMargin)
      // Write one file per shard. Some rows match a prefix but not its corresponding tier.
      sql("""
            |INSERT INTO events SELECT /*+ COALESCE(1) */ * FROM VALUES
            |  (0, 'K0a', map('tier', 'guest'), 0),
            |  (10, 'K1a', map('tier', 'gold'), 1),
            |  (20, 'K2a', map('tier', 'guest'), 2),
            |  (30, 'K3a', map('tier', 'guest'), 3),
            |  (40, 'K4a', map('tier', 'vip'), 4),
            |  (41, 'K4b', map('tier', 'gold'), 4),
            |  (42, 'K4c', map('other', 'vip'), 4),
            |  (43, 'K4d', NULL, 4),
            |  (44, NULL, map('tier', 'vip'), 4),
            |  (50, 'K5a', map('tier', 'guest'), 5),
            |  (60, 'K6a', map('tier', 'vip'), 6),
            |  (70, '中文', map('tier', 'vip'), 7)
            |""".stripMargin)

      val builder = new PredicateBuilder(loadTable("events").rowType())
      def prefix(value: String) = builder.startsWith(1, BinaryString.fromString(value))
      val prefixes = PredicateBuilder.or(prefix("K4"), prefix("K6"))
      val left = "(sku LIKE 'K4%' AND attrs['tier'] = 'vip')"
      val right = "(sku LIKE 'K6%' AND attrs['tier'] = 'gold')"
      val query = s"SELECT id FROM events WHERE $left OR $right"

      def checkScan(query: String, expected: Seq[Row], files: Int, filters: Predicate*): Unit = {
        checkAnswer(sql(query), expected)
        val scan = getPaimonScan(query)
        val count = scan.inputSplits.map(_.asInstanceOf[DataSplit].dataFiles().size()).sum
        val (expectedFiles, expectedFilters) =
          if (gteqSpark3_4) (files, filters) else (8, Seq.empty)
        assert(count == expectedFiles, scan.description())
        assert(scan.pushedDataFilters == expectedFilters, scan.description())
      }

      withSparkSQLConf("spark.sql.ansi.enabled" -> "false") {
        checkScan(query, Seq(Row(40)), 2, prefixes)

        val single = s"SELECT id FROM events WHERE $left OR sku LIKE 'K6%'"
        checkScan(single, Seq(Row(40), Row(60)), 2, prefixes)

        val three = PredicateBuilder.or(prefixes, prefix("K5"))
        checkScan(s"$query OR sku LIKE 'K5%'", Seq(Row(40), Row(50)), 3, three)

        // The second branch also matches id 10, outside both prefix ranges.
        val open = s"SELECT id FROM events WHERE $left OR attrs['tier'] = 'gold'"
        checkScan(open, Seq(Row(10), Row(40), Row(41)), 8)

        if (gteqSpark3_4) {
          // E4 is the first byte of 中. Converting it to a Java String changes the prefix.
          val partial = "startswith(sku, CAST(X'E4' AS STRING))"
          checkScan(s"SELECT id FROM events WHERE $left OR $partial", Seq(Row(40), Row(70)), 8)
          checkScan(
            s"SELECT id FROM events WHERE $left OR sku LIKE '中%'",
            Seq(Row(40), Row(70)),
            2,
            PredicateBuilder.or(prefix("K4"), prefix("中")))
        }
      }

      withSparkSQLConf("spark.sql.ansi.enabled" -> "true") {
        if (gteqSpark3_4) {
          checkScan(query, Seq(Row(40)), 2, prefixes)
        } else {
          // In older versions looking up a missing map key can throw.
          assert(!getPaimonScan(query).pushedDataFilters.contains(prefixes))
        }
      }
    }
  }

  test("Paimon push down: only add safe and distinct prefix predicates") {
    withSparkSQLConf("spark.sql.ansi.enabled" -> "false") {
      withTable("events") {
        sql("""
              |CREATE TABLE events (id INT, sku STRING, attrs MAP<STRING, STRING>) USING paimon
              |TBLPROPERTIES ('row-tracking.enabled' = 'true', 'data-evolution.enabled' = 'true')
              |""".stripMargin)

        def filter(predicate: String): Filter = {
          val plan = spark.sql(s"SELECT * FROM events WHERE $predicate").queryExecution.analyzed
          LikeSimplification(EliminateSubqueryAliases(plan)).collectFirst {
            case f: Filter => f
          }.get
        }

        val rule = PushDownDisjunctivePredicates
        val prefixes = "sku LIKE 'K4%' OR sku LIKE 'K6%'"
        val mixed = "(sku LIKE 'K4%' AND attrs['tier'] = 'vip') OR sku LIKE 'K6%'"
        val original = filter(mixed)
        val rewritten = rule(original)
        assert(rewritten.fastEquals(original) == !gteqSpark3_4)
        assert(rule(rewritten).fastEquals(rewritten))

        val large = filter(
          (1 to 500)
            .map(i => s"((sku LIKE 'A$i%' AND attrs['k$i'] = 'vip') OR sku LIKE 'Z$i%')")
            .mkString(" AND "))
        assert(rule(large).fastEquals(large))

        Seq(
          prefixes,
          s"($prefixes) AND ($mixed)",
          "(sku LIKE 'K4%' AND id > 1) OR sku LIKE 'K6%'",
          "(sku LIKE 'K4%' AND attrs['tier'] = 'vip') OR attrs['tier'] = 'gold'",
          s"id > 1 AND ($mixed)",
          s"NOT ($mixed)",
          s"rand() > 0.5 AND ($mixed)",
          s"CAST(sku AS INT) > 0 AND ($mixed)"
        ).foreach {
          predicate =>
            val plan = filter(predicate)
            assert(rule(plan).fastEquals(plan), predicate)
        }

        val other = original.copy(child = LocalRelation(original.child.output: _*))
        assert(rule(other).fastEquals(other))

        val search = """full_text_search('events', 'sku', '{"match":{"query":"K4a"}}', 10)"""
        val scan = getPaimonScan(s"SELECT id FROM $search WHERE $mixed")
        assert(scan.pushedFullTextSearch.isDefined)
        assert(scan.pushedDataFilters.isEmpty)
      }
    }
  }

  test("Paimon pushDown: prune files by min/max stats for YEAR") {
    assume(gteqSpark3_4)
    withTable("T") {
      sql("CREATE TABLE T (id INT, dt DATE) USING paimon")
      // one row per insert, so that every insert writes exactly one file
      sql("INSERT INTO T VALUES (1, DATE '2023-06-01')")
      sql("INSERT INTO T VALUES (2, DATE '2024-01-01')")
      sql("INSERT INTO T VALUES (3, NULL)")

      def scannedFiles(query: String, expected: Seq[Row]): Int = {
        val df = sql(query)
        checkAnswer(df, expected)
        collect(df.queryExecution.executedPlan) {
          case scan: BatchScanExec =>
            scan.scan
              .asInstanceOf[PaimonScan]
              .inputSplits
              .map(_.asInstanceOf[DataSplit].dataFiles().size())
              .sum
        }.sum
      }

      assert(scannedFiles("SELECT id FROM T WHERE year(dt) = 2024", Seq(Row(2))) == 1)
      assert(scannedFiles("SELECT id FROM T WHERE year(dt) < 2024", Seq(Row(1))) == 1)
      assert(scannedFiles("SELECT id FROM T WHERE year(dt) > 2024", Nil) == 0)
      assert(
        scannedFiles("SELECT id FROM T WHERE year(dt) IN (2023, 2024)", Seq(Row(1), Row(2))) == 2)
      // MONTH is not monotonic, so the file of June 2023 is still scanned
      assert(scannedFiles("SELECT id FROM T WHERE month(dt) = 1", Seq(Row(2))) == 2)
    }
  }

  test("Paimon pushDown: limit for append-only tables with deletion vector") {
    withTable("dv_test") {
      spark.sql(
        """
          |CREATE TABLE dv_test (c1 INT, c2 STRING)
          |TBLPROPERTIES ('deletion-vectors.enabled' = 'true', 'source.split.target-size' = '1')
          |""".stripMargin)

      spark.sql("insert into table dv_test values(1, 'a'),(2, 'b'),(3, 'c')")
      assert(spark.sql("select * from dv_test limit 2").count() == 2)

      spark.sql("delete from dv_test where c1 = 1")
      assert(spark.sql("select * from dv_test limit 2").count() == 2)
    }
  }

  test("Paimon pushDown: limit for append-only tables") {
    assume(gteqSpark3_3)
    spark.sql(s"""
                 |CREATE TABLE T (a INT, b STRING, c STRING)
                 |PARTITIONED BY (c)
                 |""".stripMargin)

    spark.sql("INSERT INTO T VALUES (1, 'a', '11'), (2, 'b', '11')")
    spark.sql("INSERT INTO T VALUES (3, 'c', '22'), (4, 'd', '22')")

    checkAnswer(
      spark.sql("SELECT * FROM T ORDER BY a"),
      Row(1, "a", "11") :: Row(2, "b", "11") :: Row(3, "c", "22") :: Row(4, "d", "22") :: Nil)

    val scanBuilder = getScanBuilder()
    Assertions.assertTrue(scanBuilder.isInstanceOf[SupportsPushDownLimit])

    val dataSplitsWithoutLimit = scanBuilder.build().asInstanceOf[PaimonScan].inputSplits
    Assertions.assertTrue(dataSplitsWithoutLimit.length >= 2)

    // It still returns false even it can push down limit.
    Assertions.assertFalse(scanBuilder.asInstanceOf[SupportsPushDownLimit].pushLimit(1))
    val dataSplitsWithLimit = scanBuilder.build().asInstanceOf[PaimonScan].inputSplits
    Assertions.assertEquals(1, dataSplitsWithLimit.length)

    Assertions.assertEquals(1, spark.sql("SELECT * FROM T LIMIT 1").count())
  }

  test("Paimon pushDown: limit for primary key table") {
    assume(gteqSpark3_3)
    spark.sql(s"""
                 |CREATE TABLE T (a INT, b STRING, c STRING)
                 |TBLPROPERTIES ('primary-key'='a')
                 |""".stripMargin)

    spark.sql("INSERT INTO T VALUES (1, 'a', '11'), (2, 'b', '22')")
    spark.sql("INSERT INTO T VALUES (3, 'c', '11'), (4, 'd', '22')")

    val scanBuilder = getScanBuilder()
    Assertions.assertTrue(scanBuilder.isInstanceOf[SupportsPushDownLimit])

    // Case 1: All dataSplits is rawConvertible.
    val dataSplitsWithoutLimit = scanBuilder.build().asInstanceOf[PaimonScan].inputSplits
    Assertions.assertEquals(4, dataSplitsWithoutLimit.length)
    // All dataSplits is rawConvertible.
    dataSplitsWithoutLimit.foreach(
      splits => {
        Assertions.assertTrue(splits.asInstanceOf[DataSplit].rawConvertible())
      })

    // It still returns false even it can push down limit.
    Assertions.assertFalse(scanBuilder.asInstanceOf[SupportsPushDownLimit].pushLimit(1))
    val dataSplitsWithLimit = scanBuilder.build().asInstanceOf[PaimonScan].inputSplits
    Assertions.assertEquals(1, dataSplitsWithLimit.length)
    Assertions.assertEquals(1, spark.sql("SELECT * FROM T LIMIT 1").count())

    Assertions.assertFalse(scanBuilder.asInstanceOf[SupportsPushDownLimit].pushLimit(2))
    val dataSplitsWithLimit1 = scanBuilder.build().asInstanceOf[PaimonScan].inputSplits
    Assertions.assertEquals(2, dataSplitsWithLimit1.length)
    Assertions.assertEquals(2, spark.sql("SELECT * FROM T LIMIT 2").count())

    // Case 2: Update 2 rawConvertible dataSplits to convert to nonRawConvertible.
    spark.sql("INSERT INTO T VALUES (1, 'a2', '11'), (2, 'b2', '22')")
    val scanBuilder2 = getScanBuilder()
    val dataSplitsWithoutLimit2 = scanBuilder2.build().asInstanceOf[PaimonScan].inputSplits
    Assertions.assertEquals(4, dataSplitsWithoutLimit2.length)
    // Now, we have 4 dataSplits, and 2 dataSplit is nonRawConvertible, 2 dataSplit is rawConvertible.
    Assertions.assertEquals(
      2,
      dataSplitsWithoutLimit2.count(split => { split.asInstanceOf[DataSplit].rawConvertible() }))

    // Return 2 dataSplits.
    Assertions.assertFalse(scanBuilder2.asInstanceOf[SupportsPushDownLimit].pushLimit(2))
    val dataSplitsWithLimit2 = scanBuilder2.build().asInstanceOf[PaimonScan].inputSplits
    Assertions.assertEquals(2, dataSplitsWithLimit2.length)
    Assertions.assertEquals(2, spark.sql("SELECT * FROM T LIMIT 2").count())

    // 2 dataSplits cannot meet the limit requirement, so need to scan all dataSplits.
    Assertions.assertFalse(scanBuilder2.asInstanceOf[SupportsPushDownLimit].pushLimit(3))
    val dataSplitsWithLimit22 = scanBuilder2.build().asInstanceOf[PaimonScan].inputSplits
    // Need to scan all dataSplits.
    Assertions.assertEquals(4, dataSplitsWithLimit22.length)
    Assertions.assertEquals(3, spark.sql("SELECT * FROM T LIMIT 3").count())

    // Case 3: Update the remaining 2 rawConvertible dataSplits to make all dataSplits is nonRawConvertible.
    spark.sql("INSERT INTO T VALUES (3, 'c', '11'), (4, 'd', '22')")
    val scanBuilder3 = getScanBuilder()
    val dataSplitsWithoutLimit3 = scanBuilder3.build().asInstanceOf[PaimonScan].inputSplits
    Assertions.assertEquals(4, dataSplitsWithoutLimit3.length)

    // All dataSplits is nonRawConvertible.
    dataSplitsWithoutLimit3.foreach(
      splits => {
        Assertions.assertFalse(splits.asInstanceOf[DataSplit].rawConvertible())
      })

    Assertions.assertFalse(scanBuilder3.asInstanceOf[SupportsPushDownLimit].pushLimit(1))
    val dataSplitsWithLimit3 = scanBuilder3.build().asInstanceOf[PaimonScan].inputSplits
    // Need to scan all dataSplits.
    Assertions.assertEquals(4, dataSplitsWithLimit3.length)
    Assertions.assertEquals(1, spark.sql("SELECT * FROM T LIMIT 1").count())
  }

  test("Paimon pushDown: limit for table with deletion vector") {
    assume(gteqSpark3_3)
    Seq(true, false).foreach(
      deletionVectorsEnabled => {
        Seq(true, false).foreach(
          primaryKeyTable => {
            withTable("T") {
              sql(s"""
                     |CREATE TABLE T (id INT)
                     |TBLPROPERTIES (
                     | 'deletion-vectors.enabled' = $deletionVectorsEnabled,
                     | '${if (primaryKeyTable) "primary-key" else "bucket-key"}' = 'id',
                     | 'bucket' = '10'
                     |)
                     |""".stripMargin)

              sql("INSERT INTO T SELECT id FROM range (1, 50000)")
              sql("DELETE FROM T WHERE id % 13 = 0")
              Assertions.assertEquals(100, spark.sql("SELECT * FROM T LIMIT 100").count())

              val withoutLimit = getScanBuilder().build().asInstanceOf[PaimonScan].inputSplits
              assert(withoutLimit.length == 10)

              val scanBuilder = getScanBuilder().asInstanceOf[SupportsPushDownLimit]
              scanBuilder.pushLimit(1)
              val withLimit = scanBuilder.build().asInstanceOf[PaimonScan].inputSplits
              if (deletionVectorsEnabled || !primaryKeyTable) {
                assert(withLimit.length == 1)
              } else {
                assert(withLimit.length == 10)
              }
            }
          })
      })
  }

  test("Paimon pushDown: runtime filter") {
    withTable("source", "t") {
      Seq((1L, "x1", "2023"), (2L, "x2", "2023"), (5L, "x5", "2025"), (6L, "x6", "2026"))
        .toDF("a", "b", "pt")
        .createOrReplaceTempView("source")

      spark.sql("""
                  |CREATE TABLE t (id INT, name STRING, pt STRING) PARTITIONED BY (pt)
                  |""".stripMargin)

      spark.sql(
        """
          |INSERT INTO t VALUES (1, "a", "2023"), (3, "c", "2023"), (5, "e", "2025"), (7, "g", "2027")
          |""".stripMargin)

      val df1 = spark.sql("""
                            |SELECT t.id, t.name, source.b FROM source join t
                            |ON source.pt = t.pt AND source.pt = '2023'
                            |ORDER BY t.id, source.b
                            |""".stripMargin)
      val qe1 = df1.queryExecution
      Assertions.assertFalse(qe1.analyzed.containsPattern(DYNAMIC_PRUNING_SUBQUERY))
      Assertions.assertTrue(qe1.optimizedPlan.containsPattern(DYNAMIC_PRUNING_SUBQUERY))
      Assertions.assertTrue(qe1.sparkPlan.containsPattern(DYNAMIC_PRUNING_SUBQUERY))
      checkAnswer(
        df1,
        Row(1, "a", "x1") :: Row(1, "a", "x2") :: Row(3, "c", "x1") :: Row(3, "c", "x2") :: Nil)

      val df2 = spark.sql("""
                            |SELECT t.*, source.b FROM source join t
                            |ON source.a = t.id AND source.pt = t.pt AND source.a > 3
                            |""".stripMargin)
      val qe2 = df1.queryExecution
      Assertions.assertFalse(qe2.analyzed.containsPattern(DYNAMIC_PRUNING_SUBQUERY))
      Assertions.assertTrue(qe2.optimizedPlan.containsPattern(DYNAMIC_PRUNING_SUBQUERY))
      Assertions.assertTrue(qe2.sparkPlan.containsPattern(DYNAMIC_PRUNING_SUBQUERY))
      checkAnswer(df2, Row(5, "e", "2025", "x5") :: Nil)
    }
  }

  test("Paimon pushDown: combine runtime partition filter and partition filter") {
    withTable("fact_table", "dim_table", "filter_table") {
      sql("""
            |CREATE TABLE fact_table (
            |  id INT,
            |  amount DOUBLE,
            |  category STRING,
            |  date_pt STRING
            |)
            |PARTITIONED BY (date_pt)
            |""".stripMargin)

      sql("""
            |CREATE TABLE dim_table (
            |  category STRING,
            |  category_name STRING,
            |  region STRING,
            |  pt STRING
            |)
            |PARTITIONED BY (pt)
            |""".stripMargin)

      sql("""
            |CREATE TABLE filter_table (
            |  region STRING,
            |  date_pt STRING
            |)
            |""".stripMargin)

      sql("""
            |INSERT INTO fact_table VALUES
            |(1, 100.0, 'A', '2023-01-01'),
            |(2, 200.0, 'B', '2023-01-02'),
            |(3, 150.0, 'A', '2023-01-15'),
            |(4, 250.0, 'C', '2023-02-01'),
            |(5, 300.0, 'A', '2023-02-15'),
            |(6, 180.0, 'B', '2024-01-01'),
            |(7, 220.0, 'A', '2024-01-15'),
            |(8, 400.0, 'C', '2024-02-01'),
            |(9, 350.0, 'B', '2024-02-15'),
            |(10, 500.0, 'A', '2025-03-01'),
            |(11, 450.0, 'C', '2025-03-15'),
            |(12, 600.0, 'B', '2025-04-01')
            |""".stripMargin)

      sql("""
            |INSERT INTO dim_table VALUES
            |('A', 'Category A', 'East', '2023-01'),
            |('B', 'Category B', 'West', '2023-01'),
            |('C', 'Category C', 'North', '2023-02'),
            |('A', 'Category A', 'East', '2024-01'),
            |('B', 'Category B', 'West', '2024-02'),
            |('C', 'Category C', 'North', '2024-02')
            |""".stripMargin)

      sql("""
            |INSERT INTO filter_table VALUES
            |('East', '2023-01-01'),
            |('East', '2023-01-15'),
            |('East', '2024-01-15')
            |""".stripMargin)

      val df = sql("""
                     |SELECT
                     |  f.id,
                     |  f.amount,
                     |  f.category,
                     |  d.category_name,
                     |  d.region,
                     |  f.date_pt
                     |FROM fact_table f
                     |JOIN dim_table d
                     |  ON f.category = d.category
                     |  AND SUBSTRING(f.date_pt, 1, 7) = d.pt
                     |JOIN filter_table ft
                     |  ON d.region = ft.region
                     |  AND f.date_pt = ft.date_pt
                     |WHERE d.region = 'East' AND f.date_pt < '2024-01-15'
                     |ORDER BY f.id
                     |""".stripMargin)

      checkAnswer(
        df,
        Seq(
          Row(1, 100.0, "A", "Category A", "East", "2023-01-01"),
          Row(3, 150.0, "A", "Category A", "East", "2023-01-15")
        )
      )

      val filteredSplits = collectFilteredInputSplits(df.queryExecution.executedPlan, "fact_table")
      assert(filteredSplits.size == 2)
    }
  }

  test("Paimon pushDown: IN with a NULL literal on a file-indexed column") {
    Seq("range-bitmap", "bsi", "bitmap").foreach {
      indexType =>
        withTable("T") {
          sql(s"""
                 |CREATE TABLE T (id INT, v STRING)
                 |TBLPROPERTIES ('file-index.$indexType.columns' = 'id', 'file-index.in-manifest-threshold' = '1 kb')
                 |""".stripMargin)
          sql("INSERT INTO T VALUES (1, 'a'), (NULL, 'b'), (3, 'c')")

          checkAnswer(sql("SELECT v FROM T WHERE id IN (1, NULL)"), Row("a") :: Nil)
          checkAnswer(sql("SELECT v FROM T WHERE id NOT IN (1, NULL)"), Nil)
          checkAnswer(
            sql("SELECT v FROM T WHERE id IN (3, NULL) OR id IS NULL ORDER BY v"),
            Row("b") :: Row("c") :: Nil)
        }
    }
  }

  test("Paimon pushDown: string match with a malformed UTF-8 literal") {
    withTable("T") {
      sql("CREATE TABLE T (s STRING) TBLPROPERTIES ('bucket' = '-1', 'file.format' = 'parquet')")
      sql("INSERT INTO T SELECT CAST(X'61FE' AS STRING) FROM range(100)")

      // through the Column API: the endswith and contains SQL functions need Spark 3.3
      val malformed = expr("CAST(X'FE' AS STRING)")
      assert(spark.table("T").where(col("s").endsWith(malformed)).count() == 100)
      assert(spark.table("T").where(col("s").contains(malformed)).count() == 100)

      // nor may a malformed literal in the other branch of an OR prune the rows it matches
      val literal = expr("CAST(X'61FE' AS STRING)")
      assert(
        spark.table("T").where(col("s").contains("xyz") || col("s") === literal).count() == 100)
      assert(
        spark
          .table("T")
          .where(col("s").endsWith("xyz") || col("s").startsWith(literal))
          .count() == 100)
    }
  }

  test("Paimon pushDown: dotted column name shared with a nested field") {
    withTable("T") {
      sql("""
            |CREATE TABLE T (`request.path` STRING, request STRUCT<path: STRING>)
            |TBLPROPERTIES ('bucket' = '-1', 'file.format' = 'parquet', 'metadata.stats-mode' = 'none')
            |""".stripMargin)
      sql("INSERT INTO T SELECT '/api/refund', named_struct('path', '/health') FROM range(100)")

      // counting the nested field keeps both columns, which share a dot-joined path, in the scan
      val dotted = col("`request.path`")
      Seq(dotted.contains("refund"), dotted.endsWith("refund"), dotted === "/api/refund").foreach {
        condition =>
          val matched = spark.table("T").where(condition).selectExpr("count(request.path)")
          assert(matched.head().getLong(0) == 100, condition)
      }
    }
  }

  test("Paimon pushDown: string filters return what Spark filters from a full scan") {
    withTable("T", "D") {
      sql("CREATE TABLE T (s STRING) TBLPROPERTIES ('bucket' = '-1', 'file.format' = 'parquet')")
      // a file per value, so that a wrongly pruned one loses its rows
      Seq("CAST(X'61FE' AS STRING)", "'abc'", "'/api/refund'", "CAST(NULL AS STRING)").foreach(
        value => sql(s"INSERT INTO T SELECT $value FROM range(100)"))
      sql("""
            |CREATE TABLE D (`request.path` STRING, request STRUCT<path: STRING>)
            |TBLPROPERTIES ('bucket' = '-1', 'file.format' = 'parquet', 'metadata.stats-mode' = 'none')
            |""".stripMargin)
      sql("INSERT INTO D SELECT '/api/refund', named_struct('path', '/health') FROM range(100)")
      sql("INSERT INTO D SELECT '/health', named_struct('path', '/api/refund') FROM range(100)")

      val literals = Seq(lit("abc"), lit("refund"), expr("CAST(X'61FE' AS STRING)"))
      // every leaf alone, then beside a string match in an OR
      def conditions(c: Column): Seq[Column] = {
        val leaves = literals.flatMap(
          l => Seq(c.contains(l), c.endsWith(l), c.startsWith(l), c === l, c >= l)) ++
          Seq(c.like("a_c%"), c.isNull)
        leaves ++ Seq(c.contains("xyz"), c.endsWith("refund")).flatMap(m => leaves.map(m || _))
      }
      Seq("T" -> col("s"), "D" -> col("`request.path`"), "D" -> col("request.path")).foreach {
        case (table, column) =>
          // a checkpointed scan is cut off from the source: nothing is pushed, Spark filters it
          val unpushed = spark.table(table).localCheckpoint()
          conditions(column).foreach(
            condition =>
              checkAnswer(spark.table(table).where(condition), unpushed.where(condition).collect()))
      }
    }
  }

  test("Paimon pushDown: TopN for append-only tables") {
    assume(gteqSpark3_3)
    spark.sql("""
                |CREATE TABLE T (pt INT, id INT, price BIGINT) PARTITIONED BY (pt)
                |TBLPROPERTIES ('file-index.range-bitmap.columns'='id')
                |""".stripMargin)
    Assertions.assertTrue(getScanBuilder().isInstanceOf[SupportsPushDownTopN])

    spark.sql("""
                |INSERT INTO T VALUES
                |(1, 10, 100L),
                |(2, 20, 200L),
                |(3, 30, 300L)
                |""".stripMargin)
    spark.sql("""
                |INSERT INTO T VALUES
                |(4, 40, 400L),
                |(5, 50, 500L)
                |""".stripMargin)
    spark.sql("""
                |INSERT INTO T VALUES
                |(6, NULL, 600L),
                |(6, NULL, 600L),
                |(6, 60, 600L),
                |(7, NULL, 700L),
                |(7, NULL, 700L),
                |(7, 70, 700L)
                |""".stripMargin)

    // disable stats
    spark.sql("""
                |ALTER TABLE T SET TBLPROPERTIES ('metadata.stats-mode' = 'none')
                |""".stripMargin)
    spark.sql("""
                |INSERT INTO T VALUES
                |(8, 80, 800L),
                |(9, 90, 900L)
                |""".stripMargin)
    spark.sql("""
                |ALTER TABLE T UNSET TBLPROPERTIES ('metadata.stats-mode')
                |""".stripMargin)

    // test ASC
    checkAnswer(
      spark.sql("SELECT id FROM T ORDER BY id ASC NULLS LAST LIMIT 5"),
      Row(10) :: Row(20) :: Row(30) :: Row(40) :: Row(50) :: Nil)
    checkAnswer(
      spark.sql("SELECT id FROM T ORDER BY id ASC NULLS FIRST LIMIT 5"),
      Row(null) :: Row(null) :: Row(null) :: Row(null) :: Row(10) :: Nil)

    // test DESC
    checkAnswer(
      spark.sql("SELECT id FROM T ORDER BY id DESC NULLS LAST LIMIT 5"),
      Row(90) :: Row(80) :: Row(70) :: Row(60) :: Row(50) :: Nil)
    checkAnswer(
      spark.sql("SELECT id FROM T ORDER BY id DESC NULLS FIRST LIMIT 5"),
      Row(null) :: Row(null) :: Row(null) :: Row(null) :: Row(90) :: Nil)

    // test with partition
    checkAnswer(
      spark.sql("SELECT id FROM T WHERE pt=6 ORDER BY id DESC LIMIT 5"),
      Row(60) :: Row(null) :: Row(null) :: Nil)
    checkAnswer(
      spark.sql("SELECT id FROM T WHERE pt=6 ORDER BY id ASC LIMIT 3"),
      Row(null) :: Row(null) :: Row(60) :: Nil)

    // test plan
    val df1 = spark.sql("SELECT * FROM T ORDER BY id DESC LIMIT 1")
    val qe1 = df1.queryExecution
    Assertions.assertTrue(qe1.optimizedPlan.containsPattern(SORT))
    Assertions.assertTrue(qe1.optimizedPlan.containsPattern(LIMIT))
  }

  test("Paimon pushDown: TopN for append-only tables after dropping a column") {
    assume(gteqSpark3_3)
    spark.sql("""
                |CREATE TABLE T (pt INT, dropped INT, id INT, price BIGINT) PARTITIONED BY (pt)
                |TBLPROPERTIES ('file-index.range-bitmap.columns'='id')
                |""".stripMargin)
    spark.sql("INSERT INTO T VALUES (1, 0, 10, 100L), (2, 0, 20, 200L), (3, 0, 30, 300L)")
    spark.sql("INSERT INTO T VALUES (4, 0, 40, 400L), (5, 0, 50, 500L)")
    spark.sql("INSERT INTO T VALUES (6, 0, 60, 600L), (7, 0, 70, 700L)")

    // dropping a column does not reassign the remaining field ids, so from here on the field id
    // and the field index of id and price no longer agree
    spark.sql("ALTER TABLE T DROP COLUMN dropped")

    checkAnswer(
      spark.sql("SELECT id FROM T ORDER BY id ASC LIMIT 5"),
      Row(10) :: Row(20) :: Row(30) :: Row(40) :: Row(50) :: Nil)
    checkAnswer(
      spark.sql("SELECT price FROM T ORDER BY price DESC LIMIT 3"),
      Row(700L) :: Row(600L) :: Row(500L) :: Nil)
  }

  test("Paimon pushDown: multi TopN for append-only tables") {
    assume(gteqSpark3_3)
    spark.sql("""
                |CREATE TABLE T (pt INT, id INT, price BIGINT) PARTITIONED BY (pt)
                |TBLPROPERTIES ('file-index.range-bitmap.columns'='id')
                |""".stripMargin)
    Assertions.assertTrue(getScanBuilder().isInstanceOf[SupportsPushDownTopN])

    spark.sql("""
                |INSERT INTO T VALUES
                |(1, 10, 100L),
                |(1, 20, 100L),
                |(1, 20, 200L),
                |(1, 20, 200L),
                |(1, 20, 200L),
                |(1, 20, 200L),
                |(1, 20, 300L),
                |(1, 30, 100L)
                |""".stripMargin)

    // test ASC
    checkAnswer(
      spark.sql("SELECT id, price FROM T ORDER BY id ASC, price ASC LIMIT 2"),
      Row(10, 100L) :: Row(20, 100L) :: Nil)
    checkAnswer(
      spark.sql("SELECT id, price FROM T ORDER BY id ASC, price DESC LIMIT 2"),
      Row(10, 100L) :: Row(20, 300L) :: Nil)

    // test DESC
    checkAnswer(
      spark.sql("SELECT id, price FROM T ORDER BY id DESC, price ASC LIMIT 2"),
      Row(30, 100L) :: Row(20, 100L) :: Nil)
    checkAnswer(
      spark.sql("SELECT id, price FROM T ORDER BY id DESC, price DESC LIMIT 2"),
      Row(30, 100L) :: Row(20, 300L) :: Nil)
  }

  test("Paimon pushDown: TopN for primary-key tables with deletion vector") {
    assume(gteqSpark3_3)
    withTable("dv_test") {
      spark.sql("""
                  |CREATE TABLE dv_test (id INT, c1 INT, c2 STRING) TBLPROPERTIES (
                  |'primary-key'='id',
                  |'deletion-vectors.enabled' = 'true',
                  |'file-index.range-bitmap.columns'='c1'
                  |)
                  |""".stripMargin)

      spark.sql(
        "insert into table dv_test values(1, 1, 'a'),(2, 2,'b'),(3, 3, 'c'),(4, 4, 'd'),(5, 5, 'e'),(6, NULL, 'f')")
      checkAnswer(
        spark.sql("SELECT * FROM dv_test ORDER BY c1 ASC NULLS FIRST LIMIT 3"),
        Row(6, null, "f") :: Row(1, 1, "a") :: Row(2, 2, "b") :: Nil)
      checkAnswer(
        spark.sql("SELECT * FROM dv_test ORDER BY c1 ASC NULLS LAST LIMIT 3"),
        Row(1, 1, "a") :: Row(2, 2, "b") :: Row(3, 3, "c") :: Nil)
      checkAnswer(
        spark.sql("SELECT * FROM dv_test ORDER BY c1 DESC NULLS FIRST LIMIT 3"),
        Row(6, null, "f") :: Row(5, 5, "e") :: Row(4, 4, "d") :: Nil)
      checkAnswer(
        spark.sql("SELECT * FROM dv_test ORDER BY c1 DESC NULLS LAST LIMIT 3"),
        Row(5, 5, "e") :: Row(4, 4, "d") :: Row(3, 3, "c") :: Nil)

      spark.sql("delete from dv_test where id IN (1, 5)")

      checkAnswer(
        spark.sql("SELECT * FROM dv_test ORDER BY c1 ASC NULLS FIRST LIMIT 3"),
        Row(6, null, "f") :: Row(2, 2, "b") :: Row(3, 3, "c") :: Nil)
      checkAnswer(
        spark.sql("SELECT * FROM dv_test ORDER BY c1 ASC NULLS LAST LIMIT 3"),
        Row(2, 2, "b") :: Row(3, 3, "c") :: Row(4, 4, "d") :: Nil)
      checkAnswer(
        spark.sql("SELECT * FROM dv_test ORDER BY c1 DESC NULLS FIRST LIMIT 3"),
        Row(6, null, "f") :: Row(4, 4, "d") :: Row(3, 3, "c") :: Nil)
      checkAnswer(
        spark.sql("SELECT * FROM dv_test ORDER BY c1 DESC NULLS LAST LIMIT 3"),
        Row(4, 4, "d") :: Row(3, 3, "c") :: Row(2, 2, "b") :: Nil)
    }
  }

  test("Paimon pushDown: TopN for append-only tables with deletion vector") {
    assume(gteqSpark3_3)
    withTable("dv_test") {
      spark.sql("""
                  |CREATE TABLE dv_test (c1 INT, c2 STRING) TBLPROPERTIES (
                  |'deletion-vectors.enabled' = 'true',
                  |'file-index.range-bitmap.columns'='c1'
                  |)
                  |""".stripMargin)

      spark.sql(
        "insert into table dv_test values(1, 'a'),(2, 'b'),(3, 'c'),(4, 'd'),(5, 'e'),(NULL, 'f')")
      checkAnswer(
        spark.sql("SELECT * FROM dv_test ORDER BY c1 ASC NULLS FIRST LIMIT 3"),
        Row(null, "f") :: Row(1, "a") :: Row(2, "b") :: Nil)
      checkAnswer(
        spark.sql("SELECT * FROM dv_test ORDER BY c1 ASC NULLS LAST LIMIT 3"),
        Row(1, "a") :: Row(2, "b") :: Row(3, "c") :: Nil)
      checkAnswer(
        spark.sql("SELECT * FROM dv_test ORDER BY c1 DESC NULLS FIRST LIMIT 3"),
        Row(null, "f") :: Row(5, "e") :: Row(4, "d") :: Nil)
      checkAnswer(
        spark.sql("SELECT * FROM dv_test ORDER BY c1 DESC NULLS LAST LIMIT 3"),
        Row(5, "e") :: Row(4, "d") :: Row(3, "c") :: Nil)

      spark.sql("delete from dv_test where c1 IN (1, 5)")

      checkAnswer(
        spark.sql("SELECT * FROM dv_test ORDER BY c1 ASC NULLS FIRST LIMIT 3"),
        Row(null, "f") :: Row(2, "b") :: Row(3, "c") :: Nil)
      checkAnswer(
        spark.sql("SELECT * FROM dv_test ORDER BY c1 ASC NULLS LAST LIMIT 3"),
        Row(2, "b") :: Row(3, "c") :: Row(4, "d") :: Nil)
      checkAnswer(
        spark.sql("SELECT * FROM dv_test ORDER BY c1 DESC NULLS FIRST LIMIT 3"),
        Row(null, "f") :: Row(4, "d") :: Row(3, "c") :: Nil)
      checkAnswer(
        spark.sql("SELECT * FROM dv_test ORDER BY c1 DESC NULLS LAST LIMIT 3"),
        Row(4, "d") :: Row(3, "c") :: Row(2, "b") :: Nil)
    }
  }

  test(s"Paimon pushdown: parquet in-filter") {
    withTable("T") {
      spark.sql(s"""
                   |CREATE TABLE T (a INT, b STRING) using paimon TBLPROPERTIES
                   |(
                   |'file.format' = 'parquet',
                   |'parquet.block.size' = '100',
                   |'target-file-size' = '10g',
                   |'parquet.filter.stats.enabled' = 'false' -- disable stats filter
                   |)
                   |""".stripMargin)

      val data = (0 to 1000).flatMap {
        i =>
          val uuid = java.util.UUID.randomUUID().toString
          List.fill(10)((i, uuid))
      }
      data.toDF("a", "b").createOrReplaceTempView("source")
      spark.sql("insert into T select * from source cluster by a")
      val rows = spark.sql(s"select * from T where a in (${(100 to 150).mkString(",")})").collect()
      val expected =
        spark.sql(s"select * from source where a in (${(100 to 150).mkString(",")})").collect()

      assertj.assertThat(rows).containsExactlyInAnyOrder(expected: _*)
    }
  }

  test(s"Paimon pushdown: parquet decimal filter") {
    withTable("T") {
      spark.sql(s"""
                   |CREATE TABLE T (a DECIMAL(18,4), b STRING) using paimon TBLPROPERTIES
                   |(
                   |'file.format' = 'parquet',
                   |'parquet.block.size' = '100',
                   |'target-file-size' = '10g'
                   |)
                   |""".stripMargin)

      spark.sql("""INSERT INTO T VALUES
                  |(CAST(100.1234 AS DECIMAL(18,4)), 'a'),
                  |(CAST(200.5678 AS DECIMAL(18,4)), 'b'),
                  |(CAST(300.9999 AS DECIMAL(18,4)), 'c'),
                  |(CAST(150.0000 AS DECIMAL(18,4)), 'd')
                  |""".stripMargin)

      // Test equals filter
      checkAnswer(
        spark.sql("SELECT * FROM T WHERE a = CAST(100.1234 AS DECIMAL(18,4))"),
        Row(new java.math.BigDecimal("100.1234"), "a") :: Nil
      )

      // Test comparison filter
      checkAnswer(
        spark.sql("SELECT * FROM T WHERE a < CAST(200.0000 AS DECIMAL(18,4)) ORDER BY a"),
        Row(new java.math.BigDecimal("100.1234"), "a") ::
          Row(new java.math.BigDecimal("150.0000"), "d") :: Nil
      )

      // Test in filter
      checkAnswer(
        spark.sql(
          "SELECT * FROM T WHERE a IN (CAST(100.1234 AS DECIMAL(18,4)), CAST(300.9999 AS DECIMAL(18,4))) ORDER BY a"),
        Row(new java.math.BigDecimal("100.1234"), "a") ::
          Row(new java.math.BigDecimal("300.9999"), "c") :: Nil
      )
    }
  }

  test(s"Paimon pushdown: parquet timestamp filter") {
    withTable("T") {
      spark.sql(s"""
                   |CREATE TABLE T (a TIMESTAMP, b STRING) using paimon TBLPROPERTIES
                   |(
                   |'file.format' = 'parquet',
                   |'parquet.block.size' = '100',
                   |'target-file-size' = '10g'
                   |)
                   |""".stripMargin)

      spark.sql("""INSERT INTO T VALUES
                  |(TIMESTAMP '2024-01-01 00:00:00', 'a'),
                  |(TIMESTAMP '2024-01-02 12:30:00', 'b'),
                  |(TIMESTAMP '2024-01-03 23:59:59', 'c'),
                  |(TIMESTAMP '2024-01-01 12:00:00', 'd')
                  |""".stripMargin)

      // Test equals filter
      checkAnswer(
        spark.sql("SELECT * FROM T WHERE a = TIMESTAMP '2024-01-01 00:00:00'"),
        Row(java.sql.Timestamp.valueOf("2024-01-01 00:00:00"), "a") :: Nil
      )

      // Test comparison filter
      checkAnswer(
        spark.sql("SELECT * FROM T WHERE a < TIMESTAMP '2024-01-02 00:00:00' ORDER BY a"),
        Row(java.sql.Timestamp.valueOf("2024-01-01 00:00:00"), "a") ::
          Row(java.sql.Timestamp.valueOf("2024-01-01 12:00:00"), "d") :: Nil
      )

      // Test between filter
      checkAnswer(
        spark.sql(
          "SELECT * FROM T WHERE a BETWEEN TIMESTAMP '2024-01-01 00:00:00' AND TIMESTAMP '2024-01-02 00:00:00' ORDER BY a"),
        Row(java.sql.Timestamp.valueOf("2024-01-01 00:00:00"), "a") ::
          Row(java.sql.Timestamp.valueOf("2024-01-01 12:00:00"), "d") :: Nil
      )
    }
  }

  private def getScanBuilder(tableName: String = "T"): ScanBuilder = {
    SparkTable(loadTable(tableName)).newScanBuilder(CaseInsensitiveStringMap.empty())
  }

  private def assertSubstringFilter(result: DataFrame): Unit = {
    assert(result.queryExecution.optimizedPlan.find {
      case Filter(condition, _) => condition.find(_.isInstanceOf[Substring]).isDefined
      case _ => false
    }.isDefined)
  }

  def checkFilterExists(sql: String): Boolean = {
    spark.sql(sql).queryExecution.optimizedPlan.exists {
      case Filter(_: Expression, _) => true
      case _ => false
    }
  }

  def checkEqualToFilterExists(sql: String, name: String, value: Literal): Boolean = {
    spark.sql(sql).queryExecution.optimizedPlan.exists {
      case Filter(c: Expression, _) =>
        c.exists {
          case EqualTo(a: AttributeReference, r: Literal) =>
            a.name.equals(name) && r.equals(value)
          case _ => false
        }
      case _ => false
    }
  }

  def collectFilteredInputSplits(plan: SparkPlan, tableName: String): Seq[Split] = {
    flatMap(plan) {
      case s: BatchScanExec =>
        s.scan match {
          case p: PaimonScan if p.table.name() == tableName =>
            val filteredPartitionsField = s.getClass.getDeclaredField("filteredPartitions")
            filteredPartitionsField.setAccessible(true)
            val filteredPartitions = if (gteqSpark3_3) {
              filteredPartitionsField.get(s).asInstanceOf[Seq[Seq[InputPartition]]].flatten
            } else {
              filteredPartitionsField.get(s).asInstanceOf[Seq[InputPartition]]
            }
            filteredPartitions.flatMap { case p: PaimonInputPartition => p.splits }
          case _ => Nil
        }
      case _ => Nil
    }
  }
}
