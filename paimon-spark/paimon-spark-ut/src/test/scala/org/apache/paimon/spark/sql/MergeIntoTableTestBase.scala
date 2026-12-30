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

import org.apache.paimon.{CoreOptions, Snapshot}
import org.apache.paimon.data.{BinaryString, GenericRow}
import org.apache.paimon.spark.{PaimonAppendTable, PaimonPrimaryKeyTable, PaimonSparkTestBase, PaimonTableTest}
import org.apache.paimon.spark.catalyst.analysis.MergeInto
import org.apache.paimon.table.source.DataSplit
import org.apache.paimon.types.DataTypes
import org.apache.paimon.utils.ExceptionUtils

import org.apache.spark.sql.{AnalysisException, Row}
import org.apache.spark.sql.catalyst.plans.FullOuter
import org.apache.spark.sql.catalyst.plans.logical.Join
import org.apache.spark.sql.execution.QueryExecution
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2ScanRelation
import org.apache.spark.sql.paimon.Utils
import org.apache.spark.sql.util.QueryExecutionListener
import org.assertj.core.api.Assertions.{assertThat, assertThatThrownBy}

import java.util.UUID
import java.util.concurrent.{ConcurrentLinkedQueue, CountDownLatch, Executors, TimeUnit}

import scala.collection.JavaConverters._
import scala.concurrent.{Await, Future}
import scala.concurrent.ExecutionContext.Implicits.global
import scala.concurrent.duration.DurationInt
import scala.util.Random

abstract class MergeIntoTableTestBase extends PaimonSparkTestBase with PaimonTableTest {

  import testImplicits._

  test(s"Paimon MergeInto: only update") {
    withTable("source", "target") {

      Seq((1, 100, "c11"), (3, 300, "c33")).toDF("a", "b", "c").createOrReplaceTempView("source")

      createTable("target", "a INT, b INT, c STRING", Seq("a"))
      spark.sql("INSERT INTO target values (1, 10, 'c1'), (2, 20, 'c2')")

      spark.sql(s"""
                   |MERGE INTO target
                   |USING source
                   |ON target.a = source.a
                   |WHEN MATCHED THEN
                   |UPDATE SET a = source.a, b = source.b, c = source.c
                   |""".stripMargin)

      checkAnswer(
        spark.sql("SELECT * FROM target ORDER BY a, b"),
        Row(1, 100, "c11") :: Row(2, 20, "c2") :: Nil)
    }
  }

  test(s"Paimon MergeInto: two paimon table") {
    withTable("source", "target") {
      createTable("target", "a INT, b INT, c STRING", Seq("a"))
      createTable("source", "a INT, b INT, c STRING", Seq("a"))

      spark.sql("INSERT INTO source values (1, 100, 'c11'), (3, 300, 'c33')")
      spark.sql("INSERT INTO target values (1, 10, 'c1'), (2, 20, 'c2')")

      spark.sql(s"""
                   |MERGE INTO target
                   |USING source
                   |ON target.a = source.a
                   |WHEN MATCHED THEN
                   |UPDATE SET a = source.a, b = source.b, c = source.c
                   |""".stripMargin)

      checkAnswer(
        spark.sql("SELECT * FROM target ORDER BY a, b"),
        Row(1, 100, "c11") :: Row(2, 20, "c2") :: Nil)
    }
  }

  test(s"Paimon MergeInto: only delete") {
    withTable("source", "target") {

      Seq((1, 100, "c11"), (3, 300, "c33")).toDF("a", "b", "c").createOrReplaceTempView("source")

      createTable("target", "a INT, b INT, c STRING", Seq("a"))
      spark.sql("INSERT INTO target values (1, 10, 'c1'), (2, 20, 'c2')")

      spark.sql(s"""
                   |MERGE INTO target
                   |USING source
                   |ON target.a = source.a
                   |WHEN MATCHED THEN DELETE
                   |""".stripMargin)

      checkAnswer(spark.sql("SELECT * FROM target ORDER BY a, b"), Row(2, 20, "c2") :: Nil)
    }
  }

  test(s"Paimon MergeInto: only insert") {
    withTable("source", "target") {

      Seq((1, 100, "c11"), (3, 300, "c33")).toDF("a", "b", "c").createOrReplaceTempView("source")

      createTable("target", "a INT, b INT, c STRING", Seq("a"))
      spark.sql("INSERT INTO target values (1, 10, 'c1'), (2, 20, 'c2')")

      spark.sql(s"""
                   |MERGE INTO target
                   |USING source
                   |ON target.a = source.a
                   |WHEN NOT MATCHED
                   |THEN INSERT (a, b, c) values (a, b, c)
                   |""".stripMargin)

      checkAnswer(
        spark.sql("SELECT * FROM target ORDER BY a, b"),
        Row(1, 10, "c1") :: Row(2, 20, "c2") :: Row(3, 300, "c33") :: Nil)
    }
  }

  test(s"Paimon MergeInto: update + insert") {
    withTable("source", "target") {

      Seq((1, 100, "c11"), (3, 300, "c33")).toDF("a", "b", "c").createOrReplaceTempView("source")

      createTable("target", "a INT, b INT, c STRING", Seq("a"))
      spark.sql("INSERT INTO target values (1, 10, 'c1'), (2, 20, 'c2')")

      spark.sql(s"""
                   |MERGE INTO target
                   |USING source
                   |ON target.a = source.a
                   |WHEN MATCHED THEN
                   |UPDATE SET a = source.a, b = source.b, c = source.c
                   |WHEN NOT MATCHED
                   |THEN INSERT (a, b, c) values (a, b, c)
                   |""".stripMargin)

      checkAnswer(
        spark.sql("SELECT * FROM target ORDER BY a, b"),
        Row(1, 100, "c11") :: Row(2, 20, "c2") :: Row(3, 300, "c33") :: Nil)
    }
  }

  test(s"Paimon MergeInto: partial insert with null") {
    withTable("source", "target") {

      Seq((1, 100, "c11"), (3, 300, "c33")).toDF("a", "b", "c").createOrReplaceTempView("source")

      createTable("target", "a INT, b INT, c STRING", Seq("a"))
      spark.sql("INSERT INTO target values (1, 10, 'c1'), (2, 20, 'c2')")

      spark.sql(s"""
                   |MERGE INTO target
                   |USING source
                   |ON target.a = source.a
                   |WHEN NOT MATCHED
                   |THEN INSERT (a) values (a)
                   |""".stripMargin)

      checkAnswer(
        spark.sql("SELECT * FROM target ORDER BY a, b"),
        Row(1, 10, "c1") :: Row(2, 20, "c2") :: Row(3, null, null) :: Nil)
    }
  }

  test(s"Paimon MergeInto: partial insert with default value") {
    // The syntax for specifying column default values when creating Paimon tables is only supported in Spark 3.4 and above
    if (gteqSpark3_4) {
      withTable("source", "target") {

        Seq((1, 100, "c11"), (3, 300, "c33")).toDF("a", "b", "c").createOrReplaceTempView("source")

        createTable("target", "a INT, b INT DEFAULT 6, c STRING DEFAULT 'test'", Seq("a"))
        spark.sql("INSERT INTO target values (1, 10, 'c1'), (2, 20, 'c2')")

        spark.sql(s"""
                     |MERGE INTO target
                     |USING source
                     |ON target.a = source.a
                     |WHEN NOT MATCHED
                     |THEN INSERT (a) values (a)
                     |""".stripMargin)

        checkAnswer(
          spark.sql("SELECT * FROM target ORDER BY a, b"),
          Row(1, 10, "c1") :: Row(2, 20, "c2") :: Row(3, 6, "test") :: Nil)
      }
    }
  }

  test(s"Paimon MergeInto: update + insert with data file path") {
    withTable("source", "target") {

      Seq((1, 100, "c11"), (3, 300, "c33")).toDF("a", "b", "c").createOrReplaceTempView("source")

      createTable(
        "target",
        "a INT, b INT, c STRING",
        Seq("a"),
        Seq(),
        Map("data-file.path-directory" -> "data"))
      spark.sql("INSERT INTO target values (1, 10, 'c1'), (2, 20, 'c2')")

      spark.sql(s"""
                   |MERGE INTO target
                   |USING source
                   |ON target.a = source.a
                   |WHEN MATCHED THEN
                   |UPDATE SET a = source.a, b = source.b, c = source.c
                   |WHEN NOT MATCHED
                   |THEN INSERT (a, b, c) values (a, b, c)
                   |""".stripMargin)

      checkAnswer(
        spark.sql("SELECT * FROM target ORDER BY a, b"),
        Seq(Row(1, 100, "c11"), Row(2, 20, "c2"), Row(3, 300, "c33")))
    }
  }

  test(s"Paimon MergeInto: delete + insert") {
    withTable("source", "target") {

      Seq((1, 100, "c11"), (3, 300, "c33")).toDF("a", "b", "c").createOrReplaceTempView("source")

      createTable("target", "a INT, b INT, c STRING", Seq("a"))
      spark.sql("INSERT INTO target values (1, 10, 'c1'), (2, 20, 'c2')")

      spark.sql(s"""
                   |MERGE INTO target
                   |USING source
                   |ON target.a = source.a
                   |WHEN MATCHED THEN
                   |DELETE
                   |WHEN NOT MATCHED
                   |THEN INSERT (a, b, c) values (a, b, c)
                   |""".stripMargin)

      checkAnswer(
        spark.sql("SELECT * FROM target ORDER BY a, b"),
        Row(2, 20, "c2") :: Row(3, 300, "c33") :: Nil)
    }
  }

  test(s"Paimon MergeInto: conditional update") {
    withTable("source", "target") {

      Seq((1, 100, "c11"), (3, 300, "c33")).toDF("a", "b", "c").createOrReplaceTempView("source")

      createTable("target", "a INT, b INT, c STRING", Seq("a"))
      spark.sql("INSERT INTO target values (1, 10, 'c1'), (2, 20, 'c2'), (3, 30, 'c3')")

      spark.sql(s"""
                   |MERGE INTO target
                   |USING source
                   |ON target.a = source.a
                   |WHEN MATCHED AND source.b > 200 THEN
                   |UPDATE SET b = source.b, c = source.c
                   |WHEN MATCHED THEN
                   |DELETE
                   |WHEN NOT MATCHED
                   |THEN INSERT (a, b, c) values (a, b, c)
                   |""".stripMargin)

      checkAnswer(
        spark.sql("SELECT * FROM target ORDER BY a, b"),
        Row(2, 20, "c2") :: Row(3, 300, "c33") :: Nil)
    }
  }

  test("Paimon MergeInto: unresolved target column reports Spark analysis error") {
    withTable("source", "target") {
      Seq((1, "new-oneid", "new-customer"))
        .toDF("id", "oneid", "customer_id")
        .createOrReplaceTempView("source")

      createTable("target", "id INT, oneid STRING", Seq("id"))

      val error = intercept[AnalysisException] {
        spark.sql(s"""
                     |MERGE INTO target
                     |USING source
                     |ON target.id = source.id
                     |WHEN MATCHED AND (
                     |  NOT (target.oneid <=> source.oneid)
                     |  OR NOT (target.customer_id <=> source.customer_id)
                     |) THEN UPDATE SET oneid = source.oneid
                     |""".stripMargin)
      }

      // Spark versions use different error classes for an unresolved column.
      Option(error.getErrorClass).foreach {
        errorClass =>
          assert(Set("MISSING_COLUMN", "UNRESOLVED_COLUMN.WITH_SUGGESTION").contains(errorClass))
      }
      val normalizedMessage = error.getMessage.replace("`", "")
      assert(normalizedMessage.contains("target.customer_id"))
      assert(normalizedMessage.contains("source.customer_id"))
    }
  }

  test(s"Paimon MergeInto: conditional insert") {
    withTable("source", "target") {

      Seq((1, 100, "c11"), (3, 300, "c33")).toDF("a", "b", "c").createOrReplaceTempView("source")

      createTable("target", "a INT, b INT, c STRING", Seq("a"))
      spark.sql("INSERT INTO target values (1, 10, 'c1'), (2, 20, 'c2')")

      spark.sql(s"""
                   |MERGE INTO target
                   |USING source
                   |ON target.a = source.a
                   |WHEN MATCHED THEN
                   |UPDATE SET b = source.b, c = source.c
                   |WHEN NOT MATCHED AND b < 300 THEN
                   |INSERT (a, b, c) values (a, b, c)
                   |""".stripMargin)

      checkAnswer(
        spark.sql("SELECT * FROM target ORDER BY a, b"),
        Row(1, 100, "c11") :: Row(2, 20, "c2") :: Nil)
    }
  }

  test(s"Paimon MergeInto: conditional delete") {
    withTable("source", "target") {

      Seq((1, 100, "c11"), (3, 300, "c33")).toDF("a", "b", "c").createOrReplaceTempView("source")

      createTable("target", "a INT, b INT, c STRING", Seq("a"))
      spark.sql("INSERT INTO target values (1, 10, 'c1'), (2, 20, 'c2')")

      spark.sql(s"""
                   |MERGE INTO target
                   |USING source
                   |ON target.a = source.a
                   |WHEN MATCHED AND target.c < 'c1' THEN
                   |DELETE
                   |WHEN NOT MATCHED THEN
                   |INSERT (a, b, c) values (a, b, c)
                   |""".stripMargin)

      checkAnswer(
        spark.sql("SELECT * FROM target ORDER BY a, b"),
        Row(1, 10, "c1") :: Row(2, 20, "c2") :: Row(3, 300, "c33") :: Nil)
    }
  }

  test(s"Paimon MergeInto: star") {
    withTable("source", "target") {

      Seq((1, 100, "c11"), (3, 300, "c33")).toDF("a", "b", "c").createOrReplaceTempView("source")

      createTable("target", "a INT, b INT, c STRING", Seq("a"))
      spark.sql("INSERT INTO target values (1, 10, 'c1'), (2, 20, 'c2')")

      spark.sql(s"""
                   |MERGE INTO target
                   |USING source
                   |ON target.a = source.a
                   |WHEN MATCHED THEN
                   |UPDATE SET *
                   |WHEN NOT MATCHED THEN
                   |INSERT *
                   |""".stripMargin)

      checkAnswer(
        spark.sql("SELECT * FROM target ORDER BY a, b"),
        Row(1, 100, "c11") :: Row(2, 20, "c2") :: Row(3, 300, "c33") :: Nil)
    }
  }

  test(s"Paimon MergeInto: multiple clauses") {
    withTable("source", "target") {

      Seq((1, 100, "c11"), (3, 300, "c33"), (5, 500, "c55"), (7, 700, "c77"), (9, 900, "c99"))
        .toDF("a", "b", "c")
        .createOrReplaceTempView("source")

      createTable("target", "a INT, b INT, c STRING", Seq("a"))
      spark.sql(
        "INSERT INTO target values (1, 10, 'c1'), (2, 20, 'c2'), (3, 30, 'c3'), (4, 40, 'c4'), (5, 50, 'c5')")

      spark.sql(s"""
                   |MERGE INTO target
                   |USING source
                   |ON target.a = source.a
                   |WHEN MATCHED AND target.a = 5 THEN
                   |UPDATE SET b = source.b + target.b
                   |WHEN MATCHED AND source.c > 'c2' THEN
                   |UPDATE SET *
                   |WHEN MATCHED THEN
                   |DELETE
                   |WHEN NOT MATCHED AND c > 'c9' THEN
                   |INSERT (a, b, c) VALUES (a, b * 1.1, c)
                   |WHEN NOT MATCHED THEN
                   |INSERT *
                   |""".stripMargin)

      checkAnswer(
        spark.sql("SELECT * FROM target ORDER BY a, b"),
        Row(2, 20, "c2") :: Row(3, 300, "c33") :: Row(4, 40, "c4") :: Row(5, 550, "c5") :: Row(
          7,
          700,
          "c77") :: Row(9, 990, "c99") :: Nil
      )
    }
  }

  test(s"Paimon MergeInto: source and target are empty") {
    withTable("source", "target") {

      Seq.empty[(Int, Int, String)].toDF("a", "b", "c").createOrReplaceTempView("source")

      createTable("target", "a INT, b INT, c STRING", Seq("a"))
      spark.sql(s"""
                   |MERGE INTO target
                   |USING source
                   |ON target.a = source.a
                   |WHEN MATCHED THEN
                   |UPDATE SET a = source.a, b = source.b, c = source.c
                   |WHEN NOT MATCHED
                   |THEN INSERT *
                   |""".stripMargin)

      checkAnswer(spark.sql("SELECT * FROM target ORDER BY a, b"), Nil)
    }
  }

  test(s"Paimon MergeInto: update value from both source and target table") {
    withTable("source", "target") {

      Seq((1, 100, "c11"), (3, 300, "c33")).toDF("a", "b", "c").createOrReplaceTempView("source")

      createTable("target", "a INT, b INT, c STRING", Seq("a"))
      spark.sql("INSERT INTO target values (1, 10, 'c1'), (2, 20, 'c2')")

      spark.sql(s"""
                   |MERGE INTO target
                   |USING source
                   |ON target.a = source.a
                   |WHEN MATCHED THEN
                   |UPDATE SET b = target.b * 11, c = source.c
                   |WHEN NOT MATCHED
                   |THEN INSERT (a, b, c) values (source.a, source.b * 2, source.c)
                   |""".stripMargin)

      checkAnswer(
        spark.sql("SELECT * FROM target ORDER BY a, b"),
        Row(1, 110, "c11") :: Row(2, 20, "c2") :: Row(3, 600, "c33") :: Nil)
    }
  }

  test(s"Paimon MergeInto: insert/update columns in wrong order") {
    withTable("source", "target") {

      Seq((1, 100, "c11"), (3, 300, "c33")).toDF("a", "b", "c").createOrReplaceTempView("source")

      createTable("target", "a INT, b INT, c STRING", Seq("a"))
      spark.sql("INSERT INTO target values (1, 10, 'c1'), (2, 20, 'c2')")

      spark.sql(s"""
                   |MERGE INTO target
                   |USING source
                   |ON target.a = source.a
                   |WHEN MATCHED THEN
                   |UPDATE SET c = source.c, b = source.b
                   |WHEN NOT MATCHED
                   |THEN INSERT (b, c, a) values (b, c, a)
                   |""".stripMargin)

      checkAnswer(
        spark.sql("SELECT * FROM target ORDER BY a, b"),
        Row(1, 100, "c11") :: Row(2, 20, "c2") :: Row(3, 300, "c33") :: Nil)
    }
  }

  test(s"Paimon MergeInto: miss some columns in update") {
    withTable("source", "target") {

      Seq((1, 100, "c11"), (3, 300, "c33")).toDF("a", "b", "c").createOrReplaceTempView("source")

      createTable("target", "a INT, b INT, c STRING", Seq("a"))
      spark.sql("INSERT INTO target values (1, 10, 'c1'), (2, 20, 'c2')")

      spark.sql(s"""
                   |MERGE INTO target
                   |USING source
                   |ON target.a = source.a
                   |WHEN MATCHED THEN
                   |UPDATE SET c = source.c
                   |WHEN NOT MATCHED
                   |THEN INSERT *
                   |""".stripMargin)

      checkAnswer(
        spark.sql("SELECT * FROM target ORDER BY a, b"),
        Row(1, 10, "c11") :: Row(2, 20, "c2") :: Row(3, 300, "c33") :: Nil)
    }
  }

  test(
    "Paimon MergeInto: UPDATE * / INSERT * with missing source column throws (mergeSchema=false)") {

    withTable("source", "target") {
      Seq((1, "c11"), (3, "c33")).toDF("a", "c").createOrReplaceTempView("source")

      createTable("target", "a INT, b INT, c STRING", Seq("a"))
      spark.sql("INSERT INTO target values (1, 10, 'c1'), (2, 20, 'c2')")

      val error = intercept[Exception] {
        spark.sql(s"""
                     |MERGE INTO target
                     |USING source
                     |ON target.a = source.a
                     |WHEN MATCHED THEN
                     |UPDATE SET *
                     |WHEN NOT MATCHED
                     |THEN INSERT *
                     |""".stripMargin)
      }.getMessage
      assert(error.toLowerCase.contains("b"))
    }
  }

  test("Paimon MergeInto: UPDATE * preserves target column missing in source (mergeSchema=true)") {
    withTable("source", "target") {
      withSparkSQLConf("spark.paimon.write.merge-schema" -> "true") {
        Seq((1, "c11")).toDF("a", "c").createOrReplaceTempView("source")

        createTable("target", "a INT, b INT, c STRING", Seq("a"))
        spark.sql("INSERT INTO target values (1, 10, 'c1'), (2, 20, 'c2')")

        spark.sql(s"""
                     |MERGE INTO target
                     |USING source
                     |ON target.a = source.a
                     |WHEN MATCHED THEN
                     |UPDATE SET *
                     |""".stripMargin)

        // Matched row keeps current `b` (source has no `b`); unmatched row untouched.
        checkAnswer(
          spark.sql("SELECT * FROM target ORDER BY a"),
          Row(1, 10, "c11") :: Row(2, 20, "c2") :: Nil)
      }
    }
  }

  test("Paimon MergeInto: INSERT * NULL-fills target column missing in source (mergeSchema=true)") {
    withTable("source", "target") {
      withSparkSQLConf("spark.paimon.write.merge-schema" -> "true") {
        Seq((3, "c33")).toDF("a", "c").createOrReplaceTempView("source")

        createTable("target", "a INT, b INT, c STRING", Seq("a"))
        spark.sql("INSERT INTO target values (1, 10, 'c1'), (2, 20, 'c2')")

        spark.sql(s"""
                     |MERGE INTO target
                     |USING source
                     |ON target.a = source.a
                     |WHEN NOT MATCHED
                     |THEN INSERT *
                     |""".stripMargin)

        // New row gets `b = NULL` (source has no `b`); existing rows untouched.
        checkAnswer(
          spark.sql("SELECT * FROM target ORDER BY a"),
          Row(1, 10, "c1") :: Row(2, 20, "c2") :: Row(3, null, "c33") :: Nil)
      }
    }
  }

  test("Paimon MergeInto: source is a query") {
    withTable("source", "target") {

      Seq((1, 100, "c11"), (3, 300, "c33"), (4, 400, "c44"))
        .toDF("a", "b", "c")
        .createOrReplaceTempView("source")

      createTable("target", "a INT, b INT, c STRING", Seq("a"))
      spark.sql("INSERT INTO target values (1, 10, 'c1'), (2, 20, 'c2')")

      spark.sql(s"""
                   |MERGE INTO target
                   |USING (SELECT a, b, c FROM source WHERE a % 2 = 1) AS src
                   |ON target.a = src.a
                   |WHEN MATCHED THEN
                   |UPDATE SET b = src.b, c = src.c
                   |WHEN NOT MATCHED
                   |THEN INSERT *
                   |""".stripMargin)

      checkAnswer(
        spark.sql("SELECT * FROM target ORDER BY a, b"),
        Row(1, 100, "c11") :: Row(2, 20, "c2") :: Row(3, 300, "c33") :: Nil)
    }
  }

  test("Paimon MergeInto: fail in case that more than one source rows match the same target row") {
    withTable("source", "target") {

      Seq((1, 100, "c11"), (1, 1000, "c111"), (3, 300, "c33"))
        .toDF("a", "b", "c")
        .createOrReplaceTempView("source")

      createTable("target", "a INT, b INT, c STRING", Seq("a"))
      spark.sql("INSERT INTO target values (1, 10, 'c1'), (2, 20, 'c2')")

      val error = intercept[Exception] {
        spark.sql(s"""
                     |MERGE INTO target
                     |USING source
                     |ON target.a = source.a
                     |WHEN MATCHED THEN
                     |UPDATE SET b = source.b, c = source.c
                     |WHEN NOT MATCHED
                     |THEN INSERT (a, b, c) values (a, b, c)
                     |""".stripMargin)
      }.getMessage
      // V1 path: "match more than one source rows"
      // V2 path: "MERGE_CARDINALITY_VIOLATION"
      assert(
        error.contains("match more than one source rows") ||
          error.contains("MERGE_CARDINALITY_VIOLATION"))
    }
  }

  test("Paimon MergeInto: fail in case that update/insert same column multiple times") {
    withTable("source", "target") {

      Seq((1, 100, "c11"), (3, 300, "c33")).toDF("a", "b", "c").createOrReplaceTempView("source")

      createTable("target", "a INT, b INT, c STRING", Seq("a"))
      spark.sql("INSERT INTO target values (1, 10, 'c1'), (2, 20, 'c2')")

      val error1 = intercept[RuntimeException] {
        spark.sql(s"""
                     |MERGE INTO target
                     |USING source
                     |ON target.a = source.a
                     |WHEN MATCHED THEN
                     |UPDATE SET a = source.a, b = source.b, b = source.c
                     |WHEN NOT MATCHED
                     |THEN INSERT *
                     |""".stripMargin)
      }.getMessage
      assert(error1.contains("Multiple assignments for 'b'"))

      val error2 = intercept[RuntimeException] {
        spark.sql(s"""
                     |MERGE INTO target
                     |USING source
                     |ON target.a = source.a
                     |WHEN MATCHED THEN
                     |UPDATE SET *
                     |WHEN NOT MATCHED
                     |THEN INSERT (a, a, c) VALUES (a, b, c)
                     |""".stripMargin)
      }.getMessage
      assert(error2.contains("Multiple assignments for 'a'"))
    }
  }

  test("Paimon MergeInto: update nested column") {
    withTable("source", "target") {

      Seq((1, 100, "x1", "y1"), (3, 300, "x3", "y3"))
        .toDF("a", "b", "c1", "c2")
        .createOrReplaceTempView("source")

      createTable("target", "a INT, b INT, c STRUCT<c1:STRING, c2:STRING>", Seq("a"))
      spark.sql("INSERT INTO target values (1, 10, struct('x', 'y')), (2, 20, struct('x', 'y'))")

      spark.sql(s"""
                   |MERGE INTO target
                   |USING source
                   |ON target.a = source.a
                   |WHEN MATCHED THEN
                   |UPDATE SET c.c1 = source.c1
                   |""".stripMargin)

      checkAnswer(
        spark.sql("SELECT * FROM target ORDER BY a"),
        Row(1, 10, Row("x1", "y")) :: Row(2, 20, Row("x", "y")) :: Nil)
    }
  }

  test(s"Paimon MergeInto: update on source eq target condition") {
    withTable("source", "target") {
      Seq((1, 100, "c11"), (3, 300, "c33")).toDF("a", "b", "c").createOrReplaceTempView("source")

      createTable("target", "a INT, b INT, c STRING", Seq("a"))
      sql("INSERT INTO target values (1, 10, 'c1'), (2, 20, 'c2')")

      sql(s"""
             |MERGE INTO target
             |USING source
             |ON source.a = target.a
             |WHEN MATCHED THEN
             |UPDATE SET a = source.a, b = source.b, c = source.c
             |""".stripMargin)

      checkAnswer(
        sql("SELECT * FROM target ORDER BY a, b"),
        Row(1, 100, "c11") :: Row(2, 20, "c2") :: Nil)
    }
  }

  test(s"Paimon MergeInto: merge into with alias") {
    withTable("source", "target") {

      Seq((1, 100, "c11"), (3, 300, "c33"), (5, 500, "c55"), (7, 700, "c77"), (9, 900, "c99"))
        .toDF("a", "b", "c")
        .createOrReplaceTempView("source")

      createTable("target", "a INT, b INT, c STRING", Seq("a"))
      spark.sql(
        "INSERT INTO target values (1, 10, 'c1'), (2, 20, 'c2'), (3, 30, 'c3'), (4, 40, 'c4'), (5, 50, 'c5')")

      spark.sql(s"""
                   |MERGE INTO target t
                   |USING source s
                   |ON t.a = s.a
                   |WHEN MATCHED AND t.a = 5 THEN
                   |UPDATE SET t.b = s.b + t.b
                   |WHEN MATCHED AND s.c > 'c2' THEN
                   |UPDATE SET *
                   |WHEN MATCHED THEN
                   |DELETE
                   |WHEN NOT MATCHED AND s.c > 'c9' THEN
                   |INSERT (t.a, t.b, t.c) VALUES (s.a, s.b * 1.1, s.c)
                   |WHEN NOT MATCHED THEN
                   |INSERT *
                   |""".stripMargin)

      checkAnswer(
        spark.sql("SELECT * FROM target ORDER BY a, b"),
        Row(2, 20, "c2") :: Row(3, 300, "c33") :: Row(4, 40, "c4") :: Row(5, 550, "c5") :: Row(
          7,
          700,
          "c77") :: Row(9, 990, "c99") :: Nil
      )
    }
  }

  test(s"Paimon MergeInto: on clause has filter expression") {
    withTable("source", "target") {
      createTable("target", "a INT, b INT, c STRING", Seq("a"))
      createTable("source", "a INT, b INT, c STRING", Seq("a"))

      sql("INSERT INTO source VALUES (1, 100, 'c11'), (3, 300, 'c11'), (5, 500, 'c55')")
      sql("INSERT INTO target VALUES (1, 100, 'cc'), (2, 20, 'cc')")

      sql("""
            |MERGE INTO target tgt
            |USING (
            |  SELECT a, b
            |  FROM source
            |  WHERE c = 'c11'
            |) AS src
            |ON tgt.a = src.a AND tgt.b = src.b AND tgt.c = 'cc'
            |WHEN MATCHED THEN DELETE
            |""".stripMargin)

      checkAnswer(sql("SELECT * FROM target ORDER BY a, b"), Row(2, 20, "cc") :: Nil)
    }
  }

  test(s"Paimon MergeInto: update with coalesce referencing both source and target columns") {
    withTable("source", "target") {

      Seq((1, "guid_src_1"), (3, "guid_src_3"))
        .toDF("a", "b")
        .createOrReplaceTempView("source")

      createTable("target", "a INT, b STRING", Seq("a"))
      spark.sql("INSERT INTO target values (1, 'guid_tgt_1'), (2, 'guid_tgt_2')")

      spark.sql(s"""
                   |MERGE INTO target AS dest
                   |USING source AS src
                   |ON dest.a = src.a
                   |WHEN MATCHED AND (nullif(cast(src.b as STRING), '') IS NOT NULL) THEN
                   |UPDATE SET dest.b = COALESCE(nullif(cast(src.b as STRING), ''), dest.b)
                   |WHEN NOT MATCHED THEN
                   |INSERT (a, b) VALUES (src.a, src.b)
                   |""".stripMargin)

      checkAnswer(
        spark.sql("SELECT * FROM target ORDER BY a"),
        Row(1, "guid_src_1") :: Row(2, "guid_tgt_2") :: Row(3, "guid_src_3") :: Nil)
    }
  }

  test(s"Paimon MergeInto: two paimon tables with coalesce referencing both source and target") {
    withTable("source", "target") {

      createTable("source", "a INT, b STRING", Seq("a"))
      createTable("target", "a INT, b STRING", Seq("a"))
      spark.sql("INSERT INTO source values (1, 'guid_src_1'), (3, 'guid_src_3')")
      spark.sql("INSERT INTO target values (1, 'guid_tgt_1'), (2, 'guid_tgt_2')")

      spark.sql(s"""
                   |MERGE INTO target AS dest
                   |USING source AS src
                   |ON dest.a = src.a
                   |WHEN MATCHED AND (nullif(cast(src.b as STRING), '') IS NOT NULL) THEN
                   |UPDATE SET dest.b = COALESCE(nullif(cast(src.b as STRING), ''), dest.b)
                   |WHEN NOT MATCHED THEN
                   |INSERT (a, b) VALUES (src.a, src.b)
                   |""".stripMargin)

      checkAnswer(
        spark.sql("SELECT * FROM target ORDER BY a"),
        Row(1, "guid_src_1") :: Row(2, "guid_tgt_2") :: Row(3, "guid_src_3") :: Nil)
    }
  }

  test(s"Paimon MergeInto: subquery source with coalesce referencing both source and target") {
    withTable("source", "target") {

      Seq((1, "guid_src_1"), (3, "guid_src_3"))
        .toDF("a", "b")
        .createOrReplaceTempView("source")

      createTable("target", "a INT, b STRING", Seq("a"))
      spark.sql("INSERT INTO target values (1, 'guid_tgt_1'), (2, 'guid_tgt_2')")

      spark.sql(s"""
                   |MERGE INTO target AS dest
                   |USING (SELECT * FROM source) AS src
                   |ON dest.a = src.a
                   |WHEN MATCHED AND (nullif(cast(src.b as STRING), '') IS NOT NULL) THEN
                   |UPDATE SET dest.b = COALESCE(nullif(cast(src.b as STRING), ''), dest.b)
                   |WHEN NOT MATCHED THEN
                   |INSERT (a, b) VALUES (src.a, src.b)
                   |""".stripMargin)

      checkAnswer(
        spark.sql("SELECT * FROM target ORDER BY a"),
        Row(1, "guid_src_1") :: Row(2, "guid_tgt_2") :: Row(3, "guid_src_3") :: Nil)
    }
  }

  test(s"Paimon MergeInto: merge into with varchar") {
    withTable("source", "target") {
      createTable("source", "a INT, b VARCHAR(32)", Seq("a"))
      createTable("target", "a INT, b VARCHAR(32)", Seq("a"))
      sql("INSERT INTO target values (1, 'Alice'), (2, 'Bob')")
      sql("INSERT INTO source values (1, 'Eve'), (3, 'Cat')")

      sql(s"""
             |MERGE INTO target
             |USING source
             |ON target.a = source.a
             |WHEN MATCHED THEN
             |UPDATE SET a = source.a, b = source.b
             |""".stripMargin)
      checkAnswer(sql("SELECT * FROM target ORDER BY a, b"), Seq(Row(1, "Eve"), Row(2, "Bob")))
    }
  }

  test("Paimon MergeInto: merge-schema with explicit update columns") {
    withTable("source", "target") {
      withSparkSQLConf("spark.paimon.write.merge-schema" -> "true") {
        createTable("target", "a INT, b STRING", Seq("a"))
        spark.sql("INSERT INTO target VALUES (1, 'v1'), (2, 'v2')")

        createTable("source", "a INT, b STRING, c INT", Seq("a"))
        spark.sql("INSERT INTO source VALUES (1, 'u1', 10), (3, 'u3', 30)")

        // No star action — schema must NOT evolve, c is never added.
        spark.sql("""
                    |MERGE INTO target
                    |USING source
                    |ON target.a = source.a
                    |WHEN MATCHED THEN
                    |UPDATE SET b = source.b
                    |WHEN NOT MATCHED THEN
                    |INSERT (a, b) VALUES (source.a, source.b)
                    |""".stripMargin)

        checkAnswer(
          spark.sql("SELECT * FROM target ORDER BY a"),
          Seq(Row(1, "u1"), Row(2, "v2"), Row(3, "u3")))
      }
    }
  }

  test("Paimon MergeInto: merge-schema with partial explicit update only (no star semantics)") {
    withTable("source", "target") {
      withSparkSQLConf("spark.paimon.write.merge-schema" -> "true") {
        createTable("target", "a INT, b STRING", Seq("a"))
        spark.sql("INSERT INTO target VALUES (1, 'v1'), (2, 'v2')")

        createTable("source", "a INT, b STRING, c INT", Seq("a"))
        spark.sql("INSERT INTO source VALUES (1, 'u1', 10), (3, 'u3', 30)")

        // Single MATCHED clause without star — schema stays.
        spark.sql("""
                    |MERGE INTO target
                    |USING source
                    |ON target.a = source.a
                    |WHEN MATCHED THEN
                    |UPDATE SET b = source.b
                    |""".stripMargin)

        checkAnswer(spark.sql("SELECT * FROM target ORDER BY a"), Seq(Row(1, "u1"), Row(2, "v2")))
      }
    }
  }

  test("Paimon MergeInto: merge-schema with star update and explicit insert") {
    withTable("source", "target") {
      withSparkSQLConf("spark.paimon.write.merge-schema" -> "true") {
        createTable("target", "a INT, b STRING", Seq("a"))
        spark.sql("INSERT INTO target VALUES (1, 'v1'), (2, 'v2')")

        createTable("source", "a INT, b STRING, c INT", Seq("a"))
        spark.sql("INSERT INTO source VALUES (1, 'u1', 10), (3, 'u3', 30)")

        spark.sql("""
                    |MERGE INTO target
                    |USING source
                    |ON target.a = source.a
                    |WHEN MATCHED THEN
                    |UPDATE SET *
                    |WHEN NOT MATCHED THEN
                    |INSERT (a, b) VALUES (source.a, source.b)
                    |""".stripMargin)

        // UPDATE * evolves schema; explicit INSERT does not reference c, so a=3 gets c=null.
        checkAnswer(
          spark.sql("SELECT * FROM target ORDER BY a"),
          Seq(Row(1, "u1", 10), Row(2, "v2", null), Row(3, "u3", null)))
      }
    }
  }

  test("Paimon MergeInto: merge-schema with explicit update and star insert") {
    withTable("source", "target") {
      withSparkSQLConf("spark.paimon.write.merge-schema" -> "true") {
        createTable("target", "a INT, b STRING", Seq("a"))
        spark.sql("INSERT INTO target VALUES (1, 'v1'), (2, 'v2')")

        createTable("source", "a INT, b STRING, c INT", Seq("a"))
        spark.sql("INSERT INTO source VALUES (1, 'u1', 10), (3, 'u3', 30)")

        spark.sql("""
                    |MERGE INTO target
                    |USING source
                    |ON target.a = source.a
                    |WHEN MATCHED THEN
                    |UPDATE SET b = source.b
                    |WHEN NOT MATCHED THEN
                    |INSERT *
                    |""".stripMargin)

        // INSERT * evolves schema; explicit UPDATE only touches b, so a=1 keeps c=null.
        checkAnswer(
          spark.sql("SELECT * FROM target ORDER BY a"),
          Seq(Row(1, "u1", null), Row(2, "v2", null), Row(3, "u3", 30)))
      }
    }
  }

  test("Paimon MergeInto: merge-schema with star update and insert") {
    withTable("source", "target") {
      withSparkSQLConf("spark.paimon.write.merge-schema" -> "true") {
        createTable("target", "a INT, b STRING", Seq("a"))
        spark.sql("INSERT INTO target VALUES (1, 'v1'), (2, 'v2')")

        createTable("source", "a INT, b STRING, c INT", Seq("a"))
        spark.sql("INSERT INTO source VALUES (1, 'u1', 10), (3, 'u3', 30)")

        spark.sql("""
                    |MERGE INTO target
                    |USING source
                    |ON target.a = source.a
                    |WHEN MATCHED THEN
                    |UPDATE SET *
                    |WHEN NOT MATCHED THEN
                    |INSERT *
                    |""".stripMargin)

        // UPDATE SET * updates all columns including new column c from source.
        checkAnswer(
          spark.sql("SELECT * FROM target ORDER BY a"),
          Seq(Row(1, "u1", 10), Row(2, "v2", null), Row(3, "u3", 30)))
      }
    }
  }

  for {
    (targetType, pad) <- Seq("VARCHAR(4)" -> "", "CHAR(4)" -> "  ")
    (clauses, updated) <- Seq(
      "WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *" -> true,
      "WHEN NOT MATCHED THEN INSERT *" -> false)
  } {
    val label = if (updated) "" else ", insert only"
    test(
      s"Paimon MergeInto: merge-schema adds a column to a target with a $targetType column$label") {
      withTable("source", "target") {
        withSparkSQLConf("spark.paimon.write.merge-schema" -> "true") {
          createTable("source", "a INT, b STRING, c INT", Seq("a"))
          spark.sql("INSERT INTO source VALUES (1, 'u1', 10), (3, 'u3', 30), (4, 'toolong', 40)")

          def mergeInto(condition: String): Unit = {
            sql("DROP TABLE IF EXISTS target")
            createTable("target", s"a INT, b $targetType", Seq("a"))
            sql("INSERT INTO target VALUES (1, 'v1'), (2, 'v2')")
            sql(s"""
                   |MERGE INTO target
                   |USING (SELECT * FROM source WHERE $condition) s
                   |ON target.a = s.a
                   |$clauses
                   |""".stripMargin)
          }

          mergeInto("a < 4")
          val first = if (updated) Row(1, s"u1$pad", 10) else Row(1, s"v1$pad", null)
          checkAnswer(
            sql("SELECT * FROM target ORDER BY a"),
            Seq(first, Row(2, s"v2$pad", null), Row(3, s"u3$pad", 30)))

          // `b` keeps its type, so the length limit still applies.
          assertThatThrownBy(() => mergeInto("a = 4"))
            .hasMessageContaining("Exceeds char/varchar type length limitation")
        }
      }
    }
  }

  test("Paimon MergeInto: CHAR column that is read or left untouched") {
    withTable("source", "target") {
      createTable("target", "a INT, b CHAR(3), x INT", Seq("a"))
      sql("INSERT INTO target VALUES (1, 'v1', 1), (2, 'v2', 2)")
      createTable("source", "a INT, b CHAR(3), x INT", Seq("a"))
      sql("INSERT INTO source VALUES (1, 'u1', 10), (2, 'u2', 20), (3, 'u3', 30)")

      // The CHAR column is neither assigned nor read.
      sql("""
            |MERGE INTO target USING source ON target.a = source.a
            |WHEN MATCHED AND target.a = 1 THEN UPDATE SET x = source.x
            |""".stripMargin)
      checkAnswer(sql("SELECT * FROM target ORDER BY a"), Seq(Row(1, "v1 ", 10), Row(2, "v2 ", 2)))

      // A clause condition and an assignment value read it.
      sql("""
            |MERGE INTO target USING source ON target.a = source.a
            |WHEN MATCHED AND target.b = 'v2' THEN UPDATE SET x = length(target.b)
            |""".stripMargin)
      checkAnswer(sql("SELECT * FROM target ORDER BY a"), Seq(Row(1, "v1 ", 10), Row(2, "v2 ", 3)))

      // The merge condition reads the CHAR columns of both sides, and an explicit assignment
      // writes one.
      sql("""
            |MERGE INTO target USING source
            |ON target.a = source.a AND target.b = 'v2' AND source.b = 'u2'
            |WHEN MATCHED THEN UPDATE SET b = source.b
            |""".stripMargin)
      checkAnswer(sql("SELECT * FROM target ORDER BY a"), Seq(Row(1, "v1 ", 10), Row(2, "u2 ", 3)))

      // `*` and a literal assign it; the stored values are padded on write.
      sql("""
            |MERGE INTO target USING source ON target.a = source.a
            |WHEN MATCHED AND target.a = 1 THEN UPDATE SET *
            |WHEN NOT MATCHED THEN INSERT (a, b, x) VALUES (source.a, 'w', source.x)
            |""".stripMargin)
      val expected = Seq(Row(1, "u1 ", 10), Row(2, "u2 ", 3), Row(3, "w  ", 30))
      if (gteqSpark3_4) {
        withSparkSQLConf("spark.sql.readSideCharPadding" -> "false") {
          checkAnswer(sql("SELECT * FROM target ORDER BY a"), expected)
        }
      } else {
        checkAnswer(sql("SELECT * FROM target ORDER BY a"), expected)
      }

      assertThatThrownBy(() => sql("""
                                     |MERGE INTO target USING source ON target.a = source.a
                                     |WHEN MATCHED THEN UPDATE SET b = 'toolong'
                                     |""".stripMargin))
        .hasMessageContaining("Exceeds char/varchar type length limitation")
    }
  }

  test("Paimon MergeInto: CHAR column stored without padding is read padded") {
    // The ORC reader drops the trailing spaces of a CHAR value; Spark pads it back on read since
    // 3.4, and the MERGE must see the same value as a SELECT.
    assume(gteqSpark3_4)
    withTable("source", "target") {
      createTable("target", "a INT, b CHAR(3), x INT", Seq("a"), extraProps = orcProps)
      sql("INSERT INTO target VALUES (1, 'v1', 1), (2, 'v2', 2)")
      createTable("source", "a INT, b CHAR(3), x INT", Seq("a"))
      sql("INSERT INTO source VALUES (1, 'v1', 10), (3, 'v3', 30)")
      checkAnswer(sql("SELECT a FROM target WHERE b = 'v1'"), Seq(Row(1)))

      sql("""
            |MERGE INTO target USING source ON target.a = source.a
            |WHEN MATCHED AND target.b = 'v1' THEN UPDATE SET x = length(target.b)
            |""".stripMargin)
      checkAnswer(sql("SELECT * FROM target ORDER BY a"), Seq(Row(1, "v1 ", 3), Row(2, "v2 ", 2)))

      // Shift the source keys, so a source row that fails to match is inserted as a new row
      // instead of upserting onto key 1 of a primary-key target.
      sql("""
            |MERGE INTO target USING (SELECT a + 10 AS a, b, x FROM source) s ON target.b = s.b
            |WHEN MATCHED THEN UPDATE SET x = s.x
            |WHEN NOT MATCHED THEN INSERT *
            |""".stripMargin)
      checkAnswer(
        sql("SELECT * FROM target ORDER BY a"),
        Seq(Row(1, "v1 ", 10), Row(2, "v2 ", 2), Row(13, "v3 ", 30)))
    }
  }

  private val orcProps = Map("file.format" -> "orc")

  test("Paimon MergeInto: merge-schema widens a VARCHAR column and adds a column") {
    withTable("source", "target") {
      createTable("target", "a INT, b VARCHAR(4)", Seq("a"))
      spark.sql("INSERT INTO target VALUES (1, 'v1'), (2, 'v2')")

      createTable("source", "a INT, b STRING, c INT", Seq("a"))
      spark.sql("INSERT INTO source VALUES (1, 'toolong', 10), (3, 'u3', 30)")

      withSparkSQLConf(
        "spark.paimon.write.merge-schema" -> "true",
        "spark.paimon.write.merge-schema.type-widening" -> "true") {
        spark.sql("""
                    |MERGE INTO target
                    |USING source
                    |ON target.a = source.a
                    |WHEN MATCHED THEN
                    |UPDATE SET *
                    |WHEN NOT MATCHED THEN
                    |INSERT *
                    |""".stripMargin)

        // `b` is widened to STRING, so the old length limit no longer applies.
        checkAnswer(
          spark.sql("SELECT * FROM target ORDER BY a"),
          Seq(Row(1, "toolong", 10), Row(2, "v2", null), Row(3, "u3", 30)))
        assert(loadTable("target").rowType().getField("b").`type`().asSQLString() == "STRING")
      }
    }
  }

  test("Paimon MergeInto: merge-schema disabled silently drops source-extra columns") {
    withTable("source", "target") {
      withSparkSQLConf("spark.paimon.write.merge-schema" -> "false") {
        createTable("target", "a INT, b STRING", Seq("a"))
        spark.sql("INSERT INTO target VALUES (1, 'v1'), (2, 'v2')")

        createTable("source", "a INT, b STRING, c INT", Seq("a"))
        spark.sql("INSERT INTO source VALUES (1, 'u1', 10), (3, 'u3', 30)")

        spark.sql("""
                    |MERGE INTO target
                    |USING source
                    |ON target.a = source.a
                    |WHEN MATCHED THEN
                    |UPDATE SET *
                    |WHEN NOT MATCHED THEN
                    |INSERT *
                    |""".stripMargin)

        checkAnswer(
          spark.sql("SELECT * FROM target ORDER BY a"),
          Seq(Row(1, "u1"), Row(2, "v2"), Row(3, "u3")))
      }
    }
  }

  test("Paimon MergeInto: merge-schema with DV table") {
    withTable("source", "target") {
      withSparkSQLConf("spark.paimon.write.merge-schema" -> "true") {
        createTable(
          "target",
          "a INT, b STRING",
          Seq("a"),
          extraProps = Map("deletion-vectors.enabled" -> "true"))
        spark.sql("INSERT INTO target VALUES (1, 'v1'), (2, 'v2')")

        createTable("source", "a INT, b STRING, c INT", Seq("a"))
        spark.sql("INSERT INTO source VALUES (1, 'u1', 10), (3, 'u3', 30)")

        spark.sql("""
                    |MERGE INTO target
                    |USING source
                    |ON target.a = source.a
                    |WHEN MATCHED THEN
                    |UPDATE SET *
                    |WHEN NOT MATCHED THEN
                    |INSERT *
                    |""".stripMargin)

        checkAnswer(
          spark.sql("SELECT * FROM target ORDER BY a"),
          Seq(Row(1, "u1", 10), Row(2, "v2", null), Row(3, "u3", 30)))
      }
    }
  }

  test("Paimon MergeInto: merge-schema with nested struct new fields") {
    withTable("source", "target") {
      withSparkSQLConf("spark.paimon.write.merge-schema" -> "true") {
        createTable("target", "a INT, info STRUCT<f1 STRING, f2 STRING>", Seq("a"))
        spark.sql("INSERT INTO target VALUES (1, struct('v1a', 'v2a')), (2, struct('v1b', 'v2b'))")

        createTable("source", "a INT, info STRUCT<f1 STRING, f2 STRING, f3 STRING>", Seq("a"))
        spark.sql(
          "INSERT INTO source VALUES (1, struct('u1a', 'u2a', 'u3a')), (3, struct('u1c', 'u2c', 'u3c'))")

        spark.sql("""
                    |MERGE INTO target
                    |USING source
                    |ON target.a = source.a
                    |WHEN MATCHED THEN
                    |UPDATE SET *
                    |WHEN NOT MATCHED THEN
                    |INSERT *
                    |""".stripMargin)

        checkAnswer(
          spark.sql("SELECT * FROM target ORDER BY a"),
          Seq(
            Row(1, Row("u1a", "u2a", "u3a")),
            Row(2, Row("v1b", "v2b", null)),
            Row(3, Row("u1c", "u2c", "u3c")))
        )
      }
    }
  }

  test("Paimon MergeInto: merge-schema with new top-level and nested fields") {
    withTable("source", "target") {
      withSparkSQLConf("spark.paimon.write.merge-schema" -> "true") {
        createTable("target", "a INT, info STRUCT<f1 STRING>", Seq("a"))
        spark.sql("INSERT INTO target VALUES (1, struct('v1')), (2, struct('v2'))")

        createTable("source", "a INT, info STRUCT<f1 STRING, f2 STRING>, extra STRING", Seq("a"))
        spark.sql(
          "INSERT INTO source VALUES (1, struct('u1', 'new1'), 'e1'), (3, struct('u3', 'new3'), 'e3')")

        spark.sql("""
                    |MERGE INTO target
                    |USING source
                    |ON target.a = source.a
                    |WHEN MATCHED THEN
                    |UPDATE SET *
                    |WHEN NOT MATCHED THEN
                    |INSERT *
                    |""".stripMargin)

        checkAnswer(
          spark.sql("SELECT * FROM target ORDER BY a"),
          Seq(
            Row(1, Row("u1", "new1"), "e1"),
            Row(2, Row("v2", null), null),
            Row(3, Row("u3", "new3"), "e3"))
        )
      }
    }
  }

  test("Paimon MergeInto: merge-schema complex scenario with multiple clauses and conditions") {
    withTable("source", "target") {
      withSparkSQLConf("spark.paimon.write.merge-schema" -> "true") {
        createTable("target", "id INT, name STRING, score INT", Seq("id"))
        spark.sql(
          "INSERT INTO target VALUES (1, 'Alice', 80), (2, 'Bob', 70), (3, 'Carol', 60), (4, 'Dave', 50)")

        createTable(
          "source",
          "id INT, name STRING, score INT, grade STRING, info STRUCT<city STRING, zip STRING>",
          Seq("id"))
        spark.sql("""INSERT INTO source VALUES
                    |(1, 'Alice_v2', 95, 'A', struct('Beijing', '100000')),
                    |(2, 'Bob_v2', 55, 'C', struct('Shanghai', '200000')),
                    |(5, 'Eve', 88, 'B', struct('Hangzhou', '310000')),
                    |(6, 'Frank', 42, 'D', struct('Nanjing', '210000'))""".stripMargin)

        spark.sql("""
                    |MERGE INTO target
                    |USING source
                    |ON target.id = source.id
                    |WHEN MATCHED AND source.score >= 60 THEN
                    |  UPDATE SET *
                    |WHEN MATCHED AND source.score < 60 THEN
                    |  DELETE
                    |WHEN NOT MATCHED AND source.score >= 50 THEN
                    |  INSERT *
                    |""".stripMargin)

        checkAnswer(
          spark.sql("SELECT * FROM target ORDER BY id"),
          Seq(
            Row(1, "Alice_v2", 95, "A", Row("Beijing", "100000")),
            Row(3, "Carol", 60, null, null),
            Row(4, "Dave", 50, null, null),
            Row(5, "Eve", 88, "B", Row("Hangzhou", "310000"))
          )
        )
      }
    }
  }

  test("Paimon MergeInto: struct field reorder by name without merge-schema") {
    withTable("source", "target") {
      createTable(
        "target",
        "id INT, name STRING, address STRUCT<city STRING, zip STRING>",
        Seq("id"))
      spark.sql("""INSERT INTO target VALUES
                  |(1, 'Alice', struct('Shanghai', '200000')),
                  |(2, 'Bob', struct('Beijing', '100000'))""".stripMargin)

      // Source struct has sub-fields in reversed order — alignment must be by name.
      createTable(
        "source",
        "id INT, name STRING, address STRUCT<zip STRING, city STRING>",
        Seq("id"))
      spark.sql("""INSERT INTO source VALUES
                  |(1, 'Alice_v2', struct('210000', 'Nanjing')),
                  |(3, 'Carol', struct('310000', 'Hangzhou'))""".stripMargin)

      spark.sql("""
                  |MERGE INTO target
                  |USING source
                  |ON target.id = source.id
                  |WHEN MATCHED THEN
                  |UPDATE SET *
                  |WHEN NOT MATCHED THEN
                  |INSERT *
                  |""".stripMargin)

      checkAnswer(
        spark.sql("SELECT id, name, address FROM target ORDER BY id"),
        Seq(
          Row(1, "Alice_v2", Row("Nanjing", "210000")),
          Row(2, "Bob", Row("Beijing", "100000")),
          Row(3, "Carol", Row("Hangzhou", "310000"))
        )
      )
    }
  }

  test("Paimon MergeInto: merge-schema with struct field change") {
    withTable("source", "target") {
      withSparkSQLConf("spark.paimon.write.merge-schema" -> "true") {
        createTable(
          "target",
          "id INT, name STRING, address STRUCT<city STRING, zip STRING>",
          Seq("id"))
        spark.sql("""INSERT INTO target VALUES
                    |(1, 'Alice', struct('Shanghai', '200000')),
                    |(2, 'Bob', struct('Beijing', '100000'))""".stripMargin)

        // Source struct: reversed order (zip, city) + new sub-field 'country' + new top col 'extra'.
        createTable(
          "source",
          "id INT, name STRING, address STRUCT<zip STRING, city STRING, country STRING>, extra STRING",
          Seq("id"))
        spark.sql("""INSERT INTO source VALUES
                    |(1, 'Alice_v2', struct('210000', 'Nanjing', 'CN'), 'e1'),
                    |(3, 'Carol', struct('310000', 'Hangzhou', 'CN'), 'e3')""".stripMargin)

        spark.sql("""
                    |MERGE INTO target
                    |USING source
                    |ON target.id = source.id
                    |WHEN MATCHED THEN
                    |UPDATE SET *
                    |WHEN NOT MATCHED THEN
                    |INSERT *
                    |""".stripMargin)

        checkAnswer(
          spark.sql("SELECT id, name, address, extra FROM target ORDER BY id"),
          Seq(
            Row(1, "Alice_v2", Row("Nanjing", "210000", "CN"), "e1"),
            Row(2, "Bob", Row("Beijing", "100000", null), null),
            Row(3, "Carol", Row("Hangzhou", "310000", "CN"), "e3")
          )
        )
      }
    }
  }

  test("Paimon MergeInto: merge-schema with array of struct field reorder and new top-level col") {
    withTable("source", "target") {
      withSparkSQLConf("spark.paimon.write.merge-schema" -> "true") {
        createTable(
          "target",
          "id INT, name STRING, items ARRAY<STRUCT<code STRING, quantity INT>>",
          Seq("id"))
        spark.sql("""INSERT INTO target VALUES
                    |(1, 'Alice', array(struct('A01', 10), struct('A02', 20))),
                    |(2, 'Bob', array(struct('B01', 30)))""".stripMargin)

        // Source array<struct>: reversed sub-field order (quantity, code) + new top col 'extra'.
        createTable(
          "source",
          "id INT, name STRING, items ARRAY<STRUCT<quantity INT, code STRING>>, extra STRING",
          Seq("id"))
        spark.sql("""INSERT INTO source VALUES
                    |(1, 'Alice_v2', array(struct(15, 'A01')), 'e1'),
                    |(3, 'Carol', array(struct(5, 'C01'), struct(8, 'C02')), 'e3')""".stripMargin)

        spark.sql("""
                    |MERGE INTO target
                    |USING source
                    |ON target.id = source.id
                    |WHEN MATCHED THEN
                    |UPDATE SET *
                    |WHEN NOT MATCHED THEN
                    |INSERT *
                    |""".stripMargin)

        checkAnswer(
          spark.sql("SELECT id, name, items, extra FROM target ORDER BY id"),
          Seq(
            Row(1, "Alice_v2", Seq(Row("A01", 15)), "e1"),
            Row(2, "Bob", Seq(Row("B01", 30)), null),
            Row(3, "Carol", Seq(Row("C01", 5), Row("C02", 8)), "e3")
          )
        )
      }
    }
  }

  test("Paimon MergeInto: merge-schema with star and new nested array struct field") {
    withTable("source", "target") {
      withSparkSQLConf("spark.paimon.write.merge-schema" -> "true") {
        createTable(
          "source",
          """
            |id STRING,
            |items ARRAY<STRUCT<
            |  text: STRING,
            |  lang: STRING,
            |  `0`: STRUCT<extra_url: STRING>,
            |  url: STRING>>,
            |payload STRING
            |""".stripMargin,
          Seq("id")
        )
        spark.sql("""
                    |INSERT INTO source VALUES
                    |  ('1', array(named_struct(
                    |    'text', 'updated-text',
                    |    'lang', 'en',
                    |    '0', named_struct('extra_url', 'https://example.com/extra'),
                    |    'url', 'https://example.com/item')), 'updated'),
                    |  ('2', array(named_struct(
                    |    'text', 'inserted-text',
                    |    'lang', 'en',
                    |    '0', named_struct('extra_url', 'https://example.com/extra'),
                    |    'url', 'https://example.com/item')), 'inserted')
                    |""".stripMargin)

        createTable(
          "target",
          """
            |id STRING,
            |payload STRING,
            |items ARRAY<STRUCT<lang: STRING, text: STRING, url: STRING>>
            |""".stripMargin,
          Seq("id")
        )

        spark.sql("""
                    |INSERT INTO target VALUES (
                    |  '1',
                    |  'old',
                    |  array(named_struct('lang', 'old-lang', 'text', 'old-text', 'url', 'old-url'))
                    |)
                    |""".stripMargin)

        spark.sql("""
                    |MERGE INTO target
                    |USING source
                    |ON target.id = source.id
                    |WHEN MATCHED THEN UPDATE SET *
                    |WHEN NOT MATCHED THEN INSERT *
                    |""".stripMargin)

        checkAnswer(
          spark.sql("""
                      |SELECT
                      |  id,
                      |  payload,
                      |  items[0].lang,
                      |  items[0].text,
                      |  items[0].url,
                      |  items[0].`0`.extra_url
                      |FROM target
                      |ORDER BY id
                      |""".stripMargin),
          Seq(
            Row(
              "1",
              "updated",
              "en",
              "updated-text",
              "https://example.com/item",
              "https://example.com/extra"),
            Row(
              "2",
              "inserted",
              "en",
              "inserted-text",
              "https://example.com/item",
              "https://example.com/extra")
          )
        )
      }
    }
  }

  test("Paimon MergeInto: merge-schema with star and new nested map value struct field") {
    withTable("source", "target") {
      withSparkSQLConf("spark.paimon.write.merge-schema" -> "true") {
        createTable(
          "source",
          """
            |id STRING,
            |attributes MAP<STRING, STRUCT<
            |  text: STRING,
            |  lang: STRING,
            |  `0`: STRUCT<extra_url: STRING>,
            |  url: STRING>>,
            |payload STRING
            |""".stripMargin,
          Seq("id")
        )
        spark.sql("""
                    |INSERT INTO source VALUES
                    |  ('1', map('main', named_struct(
                    |    'text', 'updated-text',
                    |    'lang', 'en',
                    |    '0', named_struct('extra_url', 'https://example.com/extra'),
                    |    'url', 'https://example.com/item')), 'updated'),
                    |  ('2', map('main', named_struct(
                    |    'text', 'inserted-text',
                    |    'lang', 'en',
                    |    '0', named_struct('extra_url', 'https://example.com/extra'),
                    |    'url', 'https://example.com/item')), 'inserted')
                    |""".stripMargin)

        createTable(
          "target",
          """
            |id STRING,
            |payload STRING,
            |attributes MAP<STRING, STRUCT<lang: STRING, text: STRING, url: STRING>>
            |""".stripMargin,
          Seq("id")
        )

        spark.sql(
          """
            |INSERT INTO target VALUES (
            |  '1',
            |  'old',
            |  map('main', named_struct('lang', 'old-lang', 'text', 'old-text', 'url', 'old-url'))
            |)
            |""".stripMargin)

        spark.sql("""
                    |MERGE INTO target
                    |USING source
                    |ON target.id = source.id
                    |WHEN MATCHED THEN UPDATE SET *
                    |WHEN NOT MATCHED THEN INSERT *
                    |""".stripMargin)

        checkAnswer(
          spark.sql("""
                      |SELECT
                      |  id,
                      |  payload,
                      |  attributes['main'].lang,
                      |  attributes['main'].text,
                      |  attributes['main'].url,
                      |  attributes['main'].`0`.extra_url
                      |FROM target
                      |ORDER BY id
                      |""".stripMargin),
          Seq(
            Row(
              "1",
              "updated",
              "en",
              "updated-text",
              "https://example.com/item",
              "https://example.com/extra"),
            Row(
              "2",
              "inserted",
              "en",
              "inserted-text",
              "https://example.com/item",
              "https://example.com/extra")
          )
        )
      }
    }
  }

  test("Paimon MergeInto: struct field reorder when target has fields absent from source") {
    // Source struct narrower than target: strict mode rejects the nested missing field;
    // merge-schema NULL-fills it (INSERT path has no prior row to preserve).
    withSparkSQLConf("spark.paimon.write.merge-schema" -> "true") {
      withTable("source", "target") {
        // Target struct has 3 sub-fields; source struct only has 2 of them in a different order.
        createTable("target", "id INT, info STRUCT<x INT, y INT, z INT>", Seq("id"))
        spark.sql("INSERT INTO target VALUES (1, struct(1, 2, 3)), (2, struct(4, 5, 6))")

        createTable("source", "id INT, info STRUCT<y INT, x INT>", Seq("id"))
        spark.sql("INSERT INTO source VALUES (1, struct(20, 10)), (3, struct(80, 70))")

        spark.sql("""
                    |MERGE INTO target
                    |USING source
                    |ON target.id = source.id
                    |WHEN MATCHED THEN
                    |UPDATE SET target.info = source.info
                    |WHEN NOT MATCHED THEN
                    |INSERT (id, info) VALUES (source.id, source.info)
                    |""".stripMargin)

        checkAnswer(
          spark.sql("SELECT * FROM target ORDER BY id"),
          Seq(
            Row(1, Row(10, 20, null)),
            Row(2, Row(4, 5, 6)),
            Row(3, Row(70, 80, null))
          )
        )
      }
    }
  }

  test("Paimon MergeInto: map with struct value field reorder") {
    withTable("source", "target") {
      createTable("target", "id INT, props MAP<STRING, STRUCT<a INT, b STRING>>", Seq("id"))
      spark.sql(
        "INSERT INTO target VALUES (1, map('k1', struct(1, 'v1'))), (2, map('k2', struct(2, 'v2')))")

      // Source map value struct has reversed sub-field order (b, a).
      createTable("source", "id INT, props MAP<STRING, STRUCT<b STRING, a INT>>", Seq("id"))
      spark.sql(
        "INSERT INTO source VALUES (1, map('k1', struct('u1', 10))), (3, map('k3', struct('u3', 30)))")

      spark.sql("""
                  |MERGE INTO target
                  |USING source
                  |ON target.id = source.id
                  |WHEN MATCHED THEN
                  |UPDATE SET target.props = source.props
                  |WHEN NOT MATCHED THEN
                  |INSERT (id, props) VALUES (source.id, source.props)
                  |""".stripMargin)

      checkAnswer(
        spark.sql("SELECT * FROM target ORDER BY id"),
        Seq(
          Row(1, Map("k1" -> Row(10, "u1"))),
          Row(2, Map("k2" -> Row(2, "v2"))),
          Row(3, Map("k3" -> Row(30, "u3")))
        )
      )
    }
  }
}

trait MergeIntoPrimaryKeyTableTest extends PaimonSparkTestBase with PaimonPrimaryKeyTable {
  import testImplicits._

  for (partitionedUpdate <- Seq(false, true)) {
    test(
      s"Paimon MergeInto: schema evolution skips an unused CHAR key preflight ($partitionedUpdate)") {
      assume(gteqSpark3_4)
      withTable("char_target") {
        withTempView("char_source") {
          withSparkSQLConf("spark.paimon.write.merge-schema" -> "true") {
            val partition = if (partitionedUpdate) "PARTITIONED BY (k)" else ""
            val update = if (partitionedUpdate) "WHEN MATCHED THEN UPDATE SET v = s.v" else ""
            spark.sql(s"""
                         |CREATE TABLE char_target (k CHAR(3), id INT, v INT)
                         |$partition
                         |TBLPROPERTIES ('primary-key'='k,id', 'bucket'='8', 'file.format'='parquet')
                         |""".stripMargin)
            spark.sql("INSERT INTO char_target VALUES ('a', 1, 10)")
            Seq(("a  ", 1, 15, "existing"), ("b  ", 1, 20, "new"))
              .toDF("k", "id", "v", "extra")
              .createOrReplaceTempView("char_source")

            val actions = new ConcurrentLinkedQueue[String]()
            val listener = new QueryExecutionListener {
              override def onFailure(name: String, qe: QueryExecution, error: Exception): Unit = ()

              override def onSuccess(name: String, qe: QueryExecution, durationNs: Long): Unit = {
                actions.add(name)
              }
            }

            spark.listenerManager.register(listener)
            try {
              spark.sql(s"""
                           |MERGE INTO char_target t USING char_source s ON t.k = s.k AND t.id = s.id
                           |$update
                           |WHEN NOT MATCHED THEN INSERT *
                           |""".stripMargin)
              Utils.waitUntilEventEmpty(spark)
            } finally {
              spark.listenerManager.unregister(listener)
            }

            // A matched update counts duplicate source matches. Neither case needs a preflight.
            val expectedCounts = if (partitionedUpdate) 1 else 0
            assert(actions.asScala.count(_ == "count") == expectedCounts, actions)
            val updatedValue = if (partitionedUpdate) 15 else 10
            checkAnswer(
              spark.sql("SELECT v, extra FROM char_target"),
              Seq(Row(updatedValue, null), Row(20, "new")))
          }
        }
      }
    }
  }

  for (originalType <- Seq("CHAR", "VARCHAR")) {
    test(s"Paimon MergeInto: widening a $originalType column accepts the new value") {
      assume(gteqSpark3_4)
      withTable("char_source", "char_target") {
        withSparkSQLConf(
          "spark.sql.readSideCharPadding" -> "true",
          "spark.paimon.write.merge-schema" -> "true",
          "spark.paimon.write.merge-schema.type-widening" -> "true") {
          spark.sql(s"""
                       |CREATE TABLE char_target (k CHAR(3), c $originalType(3), v INT)
                       |TBLPROPERTIES ('primary-key'='k', 'bucket'='8', 'file.format'='parquet')
                       |""".stripMargin)
          writeWithJavaApi(
            "char_target",
            GenericRow.of(BinaryString.fromString("a"), BinaryString.fromString("b"), Int.box(10)))
          spark.sql("CREATE TABLE char_source (sk CHAR(3), c STRING, v INT)")
          spark.sql("INSERT INTO char_source VALUES ('a', 'widened', 20)")
          spark.sql("""
                      |MERGE INTO char_target t USING char_source s ON t.k = s.sk AND t.c = 'b'
                      |WHEN MATCHED THEN UPDATE SET *
                      |""".stripMargin)

          assertThat(loadTable("char_target").rowType().getTypeAt(1)).isEqualTo(DataTypes.STRING())
          withSparkSQLConf("spark.sql.readSideCharPadding" -> "false") {
            checkAnswer(spark.sql("SELECT k, c, v FROM char_target"), Row("a", "widened", 20))
          }
        }
      }
    }
  }

  test("Paimon MergeInto: widening INT to BIGINT on CHAR PK target preserves full 64-bit value") {
    assume(gteqSpark3_4)
    withTable("char_source", "char_target") {
      withSparkSQLConf(
        "spark.sql.readSideCharPadding" -> "true",
        "spark.paimon.write.merge-schema" -> "true",
        "spark.paimon.write.merge-schema.type-widening" -> "true") {
        spark.sql("""
                    |CREATE TABLE char_target (k CHAR(3), v INT)
                    |TBLPROPERTIES ('primary-key'='k', 'bucket'='8', 'file.format'='parquet')
                    |""".stripMargin)
        writeWithJavaApi("char_target", GenericRow.of(BinaryString.fromString("a"), Int.box(10)))
        spark.sql("CREATE TABLE char_source (sk CHAR(3), v BIGINT)")
        spark.sql("INSERT INTO char_source VALUES ('a', 3000000000L), ('b', 4000000000L)")
        spark.sql("""
                    |MERGE INTO char_target t USING char_source s ON t.k = s.sk
                    |WHEN MATCHED THEN UPDATE SET *
                    |WHEN NOT MATCHED THEN INSERT (k, v) VALUES (s.sk, s.v)
                    |""".stripMargin)

        assertThat(loadTable("char_target").rowType().getTypeAt(1)).isEqualTo(DataTypes.BIGINT())
        withSparkSQLConf("spark.sql.readSideCharPadding" -> "false") {
          checkAnswer(
            spark.sql("SELECT k, v FROM char_target ORDER BY k"),
            Seq(Row("a", 3000000000L), Row("b  ", 4000000000L)))
        }
      }
    }
  }

  test("Paimon MergeInto: adding nested struct field on CHAR PK target succeeds") {
    assume(gteqSpark3_4)
    withTable("char_source", "char_target") {
      withSparkSQLConf(
        "spark.sql.readSideCharPadding" -> "true",
        "spark.paimon.write.merge-schema" -> "true") {
        spark.sql("""
                    |CREATE TABLE char_target (k CHAR(3), st STRUCT<a: INT>)
                    |TBLPROPERTIES ('primary-key'='k', 'bucket'='8', 'file.format'='parquet')
                    |""".stripMargin)
        spark.sql("INSERT INTO char_target VALUES ('a', named_struct('a', 1))")
        spark.sql("CREATE TABLE char_source (sk CHAR(3), st STRUCT<a: INT, b: STRING>)")
        spark.sql("INSERT INTO char_source VALUES ('a', named_struct('a', 2, 'b', 'ok'))")
        spark.sql("""
                    |MERGE INTO char_target t USING char_source s ON t.k = s.sk
                    |WHEN MATCHED THEN UPDATE SET *
                    |""".stripMargin)

        checkAnswer(
          spark.sql("SELECT rtrim(k), st.a, st.b FROM char_target"),
          Seq(Row("a", 2, "ok")))
      }
    }
  }

  test(
    "Paimon MergeInto: widening ARRAY/MAP CHAR and evolving nested STRUCT with CHAR on CHAR PK target") {
    assume(gteqSpark3_4)
    withTable("char_source", "char_target") {
      spark.sql("""
                  |CREATE TABLE char_target (
                  |  k CHAR(3),
                  |  arr ARRAY<STRUCT<c: CHAR(3)>>,
                  |  m MAP<INT, STRUCT<c: CHAR(3)>>,
                  |  st STRUCT<a: INT NOT NULL, c: CHAR(3)>,
                  |  s2 STRUCT<x: INT>
                  |) TBLPROPERTIES ('primary-key'='k', 'bucket'='8', 'file.format'='parquet')
                  |""".stripMargin)
      spark.sql("""
                  |INSERT INTO char_target VALUES (
                  |  'a',
                  |  array(named_struct('c', 'x')),
                  |  map(1, named_struct('c', 'y')),
                  |  named_struct('a', 1, 'c', 'z'),
                  |  named_struct('x', 10)
                  |)
                  |""".stripMargin)
      spark.sql("""
                  |CREATE TABLE char_source (
                  |  sk CHAR(3),
                  |  arr ARRAY<STRUCT<c: STRING, b: STRING>>,
                  |  m MAP<INT, STRUCT<c: STRING, b: STRING>>,
                  |  st STRUCT<a: INT, c: CHAR(3), b: STRING>,
                  |  s2 STRUCT<x: BIGINT>
                  |)
                  |""".stripMargin)
      spark.sql("""
                  |INSERT INTO char_source VALUES (
                  |  'a',
                  |  array(named_struct('c', 'widened', 'b', 'a1')),
                  |  map(1, named_struct('c', 'widened_map', 'b', 'm1')),
                  |  named_struct('a', 2, 'c', 'w', 'b', 'added'),
                  |  named_struct('x', 3000000000L)
                  |)
                  |""".stripMargin)
      withSparkSQLConf(
        "spark.sql.readSideCharPadding" -> "true",
        "spark.paimon.write.merge-schema" -> "true",
        "spark.paimon.write.merge-schema.type-widening" -> "true") {
        spark.sql("""
                    |MERGE INTO char_target t USING char_source s ON t.k = s.sk
                    |WHEN MATCHED THEN UPDATE SET
                    |  arr = s.arr,
                    |  m = s.m,
                    |  st = s.st,
                    |  s2.x = s.s2.x
                    |WHEN NOT MATCHED THEN INSERT *
                    |""".stripMargin)

        val stType =
          loadTable("char_target")
            .rowType()
            .getField("st")
            .`type`()
            .asInstanceOf[org.apache.paimon.types.RowType]
        assert(stType.getField("c").`type`().asSQLString() == "CHAR(3)")
        checkAnswer(
          spark.sql(
            "SELECT rtrim(k), arr[0].c, arr[0].b, m[1].c, m[1].b, st.a, rtrim(st.c), st.b, s2.x FROM char_target"),
          Seq(Row("a", "widened", "a1", "widened_map", "m1", 2, "w", "added", 3000000000L))
        )
      }
    }
  }

  for (readBucket <- Seq(false, true)) {
    test(s"Paimon MergeInto: schema evolution preserves metadata used by the match ($readBucket)") {
      assume(gteqSpark3_4)
      withTable("char_source", "char_target") {
        withSparkSQLConf(
          "spark.sql.readSideCharPadding" -> "true",
          "spark.paimon.write.merge-schema" -> "true") {
          spark.sql("""
                      |CREATE TABLE char_target (k CHAR(3), v INT)
                      |TBLPROPERTIES ('primary-key'='k', 'bucket'='8', 'file.format'='parquet')
                      |""".stripMargin)
          writeWithJavaApi("char_target", GenericRow.of(BinaryString.fromString("a"), Int.box(10)))
          val bucketField = if (readBucket) "" else ", __paimon_bucket INT"
          val bucketValue = if (readBucket) "" else ", 43"
          val bucketCondition = if (readBucket) "AND t.__paimon_bucket >= 0" else ""
          spark.sql(s"""
                       |CREATE TABLE char_source (
                       |  sk CHAR(3), v INT, __paimon_char_key_bucket INT$bucketField)
                       |""".stripMargin)
          spark.sql(s"INSERT INTO char_source VALUES ('a', 20, 42$bucketValue)")
          spark.sql(s"""
                       |MERGE INTO char_target t USING char_source s
                       |ON t.k = s.sk AND t.__paimon_char_key_bucket >= 0 $bucketCondition
                       |WHEN MATCHED THEN UPDATE SET *
                       |""".stripMargin)

          withSparkSQLConf("spark.sql.readSideCharPadding" -> "false") {
            val bucketProjection = if (readBucket) "" else ", __paimon_bucket"
            val expected = if (readBucket) Row("a", 20, 42) else Row("a", 20, 42, 43)
            checkAnswer(
              spark.sql(s"SELECT k, v, __paimon_char_key_bucket$bucketProjection FROM char_target"),
              expected)
          }
        }
      }
    }
  }

  for (partitioned <- Seq(false, true)) {
    test(
      s"Paimon MergeInto: reject a changed CHAR primary key before schema evolution ($partitioned)") {
      assume(gteqSpark3_4)
      withTable("char_source", "char_target") {
        withSparkSQLConf(
          "spark.sql.readSideCharPadding" -> "true",
          "spark.paimon.write.merge-schema" -> "true") {
          val partition = if (partitioned) "PARTITIONED BY (k)" else ""
          spark.sql(s"""
                       |CREATE TABLE char_target (k CHAR(3), id INT, v INT)
                       |$partition
                       |TBLPROPERTIES ('primary-key'='k,id', 'bucket'='8', 'file.format'='parquet')
                       |""".stripMargin)
          writeWithJavaApi(
            "char_target",
            GenericRow.of(BinaryString.fromString("a"), Int.box(1), Int.box(10)))
          spark.sql("CREATE TABLE char_source (k CHAR(3), id INT, v INT, extra STRING)")
          spark.sql("INSERT INTO char_source VALUES ('a', 1, 20, 'new')")
          val target = loadTable("char_target")
          val schemaId = target.schema().id()
          val snapshotId = target.snapshotManager().latestSnapshotId()
          val clauses = Seq(
            """ON t.k = s.k AND t.id = s.id
              |WHEN MATCHED THEN UPDATE SET k = 'b', v = 20
              |WHEN NOT MATCHED THEN INSERT *""".stripMargin,
            """ON false
              |WHEN NOT MATCHED THEN INSERT *
              |WHEN NOT MATCHED BY SOURCE THEN UPDATE SET k = 'b', v = 20""".stripMargin
          )

          clauses.foreach {
            clause =>
              assertThatThrownBy(
                () => {
                  spark.sql(s"MERGE INTO char_target t USING char_source s $clause").collect()
                }).hasStackTraceContaining("Can't update the CHAR primary key column in MERGE.")
              val after = loadTable("char_target")
              assertThat(after.schema().id()).isEqualTo(schemaId)
              assertThat(after.snapshotManager().latestSnapshotId()).isEqualTo(snapshotId)
              checkAnswer(spark.sql("SELECT k, id, v FROM char_target"), Row("a  ", 1, 10))
          }
        }
      }
    }
  }

  for (format <- Seq("parquet", "orc")) {
    test(s"Paimon MergeInto: schema evolution with an existing $format CHAR primary key") {
      assume(gteqSpark3_4)
      withTable("char_source", "char_target") {
        withSparkSQLConf(
          "spark.sql.readSideCharPadding" -> "true",
          "spark.paimon.write.merge-schema" -> "true") {
          spark.sql(s"""
                       |CREATE TABLE char_target (k CHAR(3), v INT)
                       |TBLPROPERTIES ('primary-key'='k', 'bucket'='8', 'file.format'='$format')
                       |""".stripMargin)
          writeWithJavaApi("char_target", GenericRow.of(BinaryString.fromString("a"), Int.box(10)))
          spark.sql("ALTER TABLE char_target SET TBLPROPERTIES ('file.format' = 'parquet')")
          spark.sql("CREATE TABLE char_source (k CHAR(3), v INT, extra STRING)")
          spark.sql("INSERT INTO char_source VALUES ('a', 20, 'new')")
          val merge = """
                        |MERGE INTO char_target t USING char_source s ON t.k = s.k
                        |WHEN MATCHED THEN UPDATE SET *
                        |""".stripMargin

          if (format == "parquet") {
            spark.sql(merge)
            withSparkSQLConf("spark.sql.readSideCharPadding" -> "false") {
              checkAnswer(spark.sql("SELECT k, v, extra FROM char_target"), Row("a", 20, "new"))
            }
          } else {
            val target = loadTable("char_target")
            val schemaId = target.schema().id()
            val snapshotId = target.snapshotManager().latestSnapshotId()
            assertThatThrownBy(() => spark.sql(merge).collect())
              .hasStackTraceContaining("Cannot preserve the stored CHAR primary key")
            val after = loadTable("char_target")
            assertThat(after.schema().id()).isEqualTo(schemaId)
            assertThat(after.snapshotManager().latestSnapshotId()).isEqualTo(snapshotId)
            checkAnswer(spark.sql("SELECT * FROM char_target"), Row("a  ", 10))
          }
        }
      }
    }
  }

  for {
    action <- Seq("MATCHED", "NOT MATCHED BY SOURCE")
    format <- Seq("parquet", "orc")
  } {
    test(s"Paimon MergeInto: CHAR primary key DELETE on $action with $format files") {
      assume(gteqSpark3_4)
      withTable("char_source", "char_target") {
        withSparkSQLConf(
          "spark.sql.readSideCharPadding" -> "true",
          "spark.paimon.write.merge-schema" -> "true") {
          spark.sql(s"""
                       |CREATE TABLE char_target (k CHAR(3), v INT)
                       |TBLPROPERTIES ('primary-key'='k', 'bucket'='8', 'file.format'='$format')
                       |""".stripMargin)
          // Write the key that the DELETE must retract without Spark's CHAR padding.
          writeWithJavaApi(
            "char_target",
            GenericRow.of(BinaryString.fromString("a"), Int.box(10)),
            GenericRow.of(BinaryString.fromString("b"), Int.box(20)))
          spark.sql("ALTER TABLE char_target SET TBLPROPERTIES ('file.format' = 'parquet')")
          spark.sql("CREATE TABLE char_source (k CHAR(3), v INT, extra STRING)")
          val matchedDelete = action == "MATCHED"
          val sourceKey = if (matchedDelete) "a" else "b"
          spark.sql(s"INSERT INTO char_source VALUES ('$sourceKey', 99, 'match'), ('c', 30, 'new')")

          val matched = if (matchedDelete) "WHEN MATCHED THEN DELETE" else ""
          val notMatchedBySource =
            if (matchedDelete) "" else "WHEN NOT MATCHED BY SOURCE THEN DELETE"
          val merge = s"""
                         |MERGE INTO char_target t USING char_source s ON t.k = s.k
                         |$matched
                         |WHEN NOT MATCHED THEN INSERT *
                         |$notMatchedBySource
                         |""".stripMargin

          if (format == "parquet") {
            spark.sql(merge)
            checkAnswer(
              spark.sql("SELECT k, v, extra FROM char_target"),
              Seq(Row("b  ", 20, null), Row("c  ", 30, "new")))
          } else {
            val target = loadTable("char_target")
            val schemaId = target.schema().id()
            val snapshotId = target.snapshotManager().latestSnapshotId()
            assertThatThrownBy(() => spark.sql(merge).collect())
              .hasStackTraceContaining("Cannot preserve the stored CHAR primary key")
            val after = loadTable("char_target")
            assertThat(after.schema().id()).isEqualTo(schemaId)
            assertThat(after.snapshotManager().latestSnapshotId()).isEqualTo(snapshotId)
            checkAnswer(
              spark.sql("SELECT k, v FROM char_target"),
              Seq(Row("a  ", 10), Row("b  ", 20)))
          }
        }
      }
    }
  }

  test("Paimon MergeInto: equal composite CHAR keys retain each stored key and bucket") {
    assume(gteqSpark3_4)
    withTable("char_source", "char_target") {
      withSparkSQLConf("spark.sql.readSideCharPadding" -> "true") {
        spark.sql("""
                    |CREATE TABLE char_target (p CHAR(3), k CHAR(3), v INT)
                    |PARTITIONED BY (p)
                    |TBLPROPERTIES ('primary-key'='p,k', 'bucket'='8', 'file.format'='parquet')
                    |""".stripMargin)
        writeWithJavaApi(
          "char_target",
          GenericRow.of(BinaryString.fromString("x"), BinaryString.fromString("a"), Int.box(10)),
          GenericRow.of(BinaryString.fromString("x"), BinaryString.fromString("a  "), Int.box(11))
        )
        spark.sql("CREATE TABLE char_source (p CHAR(3), k CHAR(3), v INT)")
        spark.sql("INSERT INTO char_source VALUES ('x', 'a', 20)")

        def bucketByKey(): Map[(String, String), Int] = {
          val builder = loadTable("char_target").newReadBuilder()
          val read = builder.newRead()
          builder
            .newScan()
            .plan()
            .splits()
            .asScala
            .flatMap {
              case split: DataSplit =>
                val rows = read.createReader(split).toCloseableIterator()
                try {
                  rows.asScala.map {
                    row => (row.getString(0).toString, row.getString(1).toString) -> split.bucket()
                  }.toList
                } finally {
                  rows.close()
                }
              case split => fail(s"Unexpected split: $split")
            }
            .toMap
        }

        val originalBuckets = bucketByKey()
        assert(originalBuckets.keySet == Set(("x", "a"), ("x", "a  ")))
        assert(originalBuckets.values.toSet.size == 2)

        spark.sql("""
                    |MERGE INTO char_target t USING char_source s ON t.p = s.p AND t.k = s.k
                    |WHEN MATCHED THEN UPDATE SET *
                    |""".stripMargin)
        checkAnswer(
          spark.sql("SELECT p, k, v FROM char_target"),
          Seq(Row("x  ", "a  ", 20), Row("x  ", "a  ", 20)))
        assert(bucketByKey() == originalBuckets)
      }
    }
  }

  test("Paimon MergeInto: merge-schema adds the first CHAR column in V1") {
    withTable("source", "target") {
      createTable("target", "a INT, b STRING", Seq("a"))
      sql("INSERT INTO target VALUES (1, 'v1'), (2, 'v2')")
      createTable("source", "a INT, b STRING, c CHAR(4)", Seq("a"))
      sql("INSERT INTO source VALUES (1, 's1', 'c1'), (2, 's2', 'c2'), (3, 's3', 'c3')")

      withSparkSQLConf("spark.paimon.write.merge-schema" -> "true") {
        sql("""
              |MERGE INTO target USING source ON target.a = source.a
              |WHEN MATCHED AND target.a = 1 THEN UPDATE SET b = source.b
              |WHEN MATCHED THEN DELETE
              |WHEN NOT MATCHED THEN INSERT *
              |""".stripMargin)
      }

      assert(loadTable("target").rowType().getTypeAt(2).asSQLString() == "CHAR(4)")
      checkAnswer(sql("SELECT * FROM target"), Seq(Row(1, "s1", null), Row(3, "s3", "c3  ")))
    }
  }

  test("Paimon MergeInto: CHAR partition value stored without padding is read padded") {
    // Paimon's Java API stores a CHAR value as given; Spark pads it on read since 3.4, and the
    // MERGE must see the same value as a SELECT.
    assume(gteqSpark3_4)
    Seq(
      "'primary-key' = 'id,p', 'bucket' = '1'",
      "'bucket' = '-1'",
      "'bucket' = '-1', 'deletion-vectors.enabled' = 'true'",
      "'bucket' = '2', 'bucket-key' = 'id'"
    ).foreach {
      props =>
        withTable("source", "target") {
          sql(s"""CREATE TABLE target (id INT, p CHAR(3), v INT) PARTITIONED BY (p)
                 |TBLPROPERTIES ($props)""".stripMargin)
          writeWithJavaApi("target", GenericRow.of(1, BinaryString.fromString("x"), 10))
          Seq((1, 20)).toDF("id", "v").createOrReplaceTempView("source")

          sql("""
                |MERGE INTO target USING source ON target.id = source.id
                |WHEN MATCHED AND length(target.p) = 1 THEN UPDATE SET v = source.v
                |""".stripMargin)
          checkAnswer(sql("SELECT id, p, v FROM target"), Seq(Row(1, "x  ", 10)))

          sql("""
                |MERGE INTO target USING source ON target.id = source.id AND target.p = 'x'
                |WHEN MATCHED THEN UPDATE SET v = length(target.p)
                |""".stripMargin)
          checkAnswer(sql("SELECT id, p, v FROM target"), Seq(Row(1, "x  ", 3)))
          // A row whose partition is not assigned stays in the partition as stored.
          withSparkSQLConf("spark.sql.readSideCharPadding" -> "false") {
            checkAnswer(sql("SELECT id, p, v FROM target"), Seq(Row(1, "x", 3)))
          }
        }
    }
  }

  test("Paimon MergeInto: matched update keeps the stored CHAR primary key") {
    assume(gteqSpark3_4)
    withTable("char_source", "target") {
      sql("""CREATE TABLE target (id INT, p CHAR(3), v INT) PARTITIONED BY (p)
            |TBLPROPERTIES ('primary-key' = 'id,p', 'bucket' = '1')""".stripMargin)
      writeWithJavaApi("target", GenericRow.of(1, BinaryString.fromString("x"), 10))
      sql("CREATE TABLE char_source (id INT, p CHAR(3), v INT)")
      sql("INSERT INTO char_source VALUES (1, 'x', 20), (2, 'y', 30)")

      sql("""
            |MERGE INTO target t USING char_source s ON t.id = s.id AND t.p = s.p
            |WHEN MATCHED THEN UPDATE SET *
            |WHEN NOT MATCHED THEN INSERT *
            |""".stripMargin)
      checkAnswer(sql("SELECT id, p, v FROM target"), Seq(Row(1, "x  ", 20), Row(2, "y  ", 30)))
      withSparkSQLConf("spark.sql.readSideCharPadding" -> "false") {
        checkAnswer(sql("SELECT id, p, v FROM target"), Seq(Row(1, "x", 20), Row(2, "y  ", 30)))
      }
    }
  }

  test("Paimon MergeInto: matched update keeps unpadded partition and data CHAR keys") {
    assume(gteqSpark3_4)
    withTable("char_source", "char_target") {
      withSparkSQLConf("spark.sql.readSideCharPadding" -> "true") {
        sql("""
              |CREATE TABLE char_target (p CHAR(3), k CHAR(3), v INT) PARTITIONED BY (p)
              |TBLPROPERTIES ('primary-key' = 'p,k', 'bucket' = '8', 'file.format' = 'parquet')
              |""".stripMargin)
        writeWithJavaApi(
          "char_target",
          GenericRow.of(BinaryString.fromString("x"), BinaryString.fromString("a"), Int.box(10)))
        sql("CREATE TABLE char_source (p CHAR(3), k CHAR(3), v INT)")
        sql("INSERT INTO char_source VALUES ('x', 'a', 20), ('y', 'b', 30)")

        sql("""
              |MERGE INTO char_target t USING char_source s ON t.p = s.p AND t.k = s.k
              |WHEN MATCHED THEN UPDATE SET *
              |WHEN NOT MATCHED THEN INSERT *
              |""".stripMargin)

        withSparkSQLConf("spark.sql.readSideCharPadding" -> "false") {
          checkAnswer(
            sql("SELECT p, k, v FROM char_target"),
            Seq(Row("x", "a", 20), Row("y  ", "b  ", 30)))
        }
      }
    }
  }

  test("Paimon MergeInto: reject changing non-CHAR primary key in composite CHAR key update") {
    assume(gteqSpark3_4)
    withTable("char_source", "char_target") {
      withSparkSQLConf(
        "spark.sql.readSideCharPadding" -> "true",
        "spark.paimon.write.merge-schema" -> "true") {
        spark.sql("""
                    |CREATE TABLE char_target (k CHAR(3), id INT, v INT)
                    |TBLPROPERTIES ('primary-key'='k,id', 'bucket'='8', 'file.format'='parquet')
                    |""".stripMargin)
        spark.sql("CREATE TABLE char_source (k CHAR(3), id INT, v INT)")
        spark.sql("INSERT INTO char_target VALUES ('a', 1, 10), ('a', 2, 99)")
        spark.sql("INSERT INTO char_source VALUES ('a', 1, 20)")

        val before = loadTable("char_target")
        val schemaId = before.schema().id()
        val snapshotId = before.snapshotManager().latestSnapshotId()
        val beforeRows =
          spark.sql("SELECT k, id, v, __paimon_bucket FROM char_target ORDER BY id").collect()

        assertThatThrownBy {
          () =>
            spark
              .sql("""
                     |MERGE INTO char_target t
                     |USING (SELECT k, id, v, 'new' AS extra FROM char_source) s
                     |ON t.k = s.k AND t.id = s.id
                     |WHEN MATCHED THEN UPDATE SET id = s.id + 1, v = s.v
                     |WHEN NOT MATCHED THEN INSERT *
                     |""".stripMargin)
              .collect()
        }.hasStackTraceContaining("Can't update the primary key column in update clause.")

        assertThatThrownBy {
          () =>
            spark
              .sql("""
                     |MERGE INTO char_target t
                     |USING (SELECT k, id, v, 'new' AS extra FROM char_source) s
                     |ON t.k = s.k AND t.id = s.id
                     |WHEN NOT MATCHED THEN INSERT *
                     |WHEN NOT MATCHED BY SOURCE THEN UPDATE SET id = id + 1
                     |""".stripMargin)
              .collect()
        }.hasStackTraceContaining("Can't update the primary key column in update clause.")

        val after = loadTable("char_target")
        assertThat(after.schema().id()).isEqualTo(schemaId)
        assertThat(after.snapshotManager().latestSnapshotId()).isEqualTo(snapshotId)
        checkAnswer(
          spark.sql("SELECT k, id, v, __paimon_bucket FROM char_target ORDER BY id"),
          beforeRows)

        // Assigning the same non-CHAR key succeeds.
        spark.sql("""
                    |MERGE INTO char_target t
                    |USING (SELECT k, id, v, 'new' AS extra FROM char_source) s
                    |ON t.k = s.k AND t.id = s.id
                    |WHEN MATCHED THEN UPDATE SET id = s.id, v = s.v, extra = s.extra
                    |WHEN NOT MATCHED THEN INSERT *
                    |""".stripMargin)
        checkAnswer(
          spark.sql("SELECT k, id, v, extra FROM char_target ORDER BY id"),
          Seq(Row("a  ", 1, 20, "new"), Row("a  ", 2, 99, null)))
      }
    }
  }

  for (format <- Seq("orc", "parquet")) {
    test(s"Paimon DML: reject a legacy ORC composite CHAR key when writing $format") {
      assume(gteqSpark3_4)
      withTable("char_source", "char_target") {
        withSparkSQLConf(
          "spark.sql.readSideCharPadding" -> "true",
          "spark.paimon.write.merge-schema" -> "true") {
          sql("""
                |CREATE TABLE char_target (k CHAR(3), p CHAR(3), v INT) PARTITIONED BY (p)
                |TBLPROPERTIES ('primary-key' = 'p,k', 'bucket' = '8', 'file.format' = 'orc')
                |""".stripMargin)
          writeWithJavaApi(
            "char_target",
            GenericRow.of(
              BinaryString.fromString("a  "),
              BinaryString.fromString("x"),
              Int.box(10)))
          if (format == "parquet") {
            sql("ALTER TABLE char_target SET TBLPROPERTIES ('file.format' = 'parquet')")
          }
          sql("CREATE TABLE char_source (k CHAR(3), p CHAR(3), v INT, extra STRING)")
          sql("INSERT INTO char_source VALUES ('a', 'x', 20, 'matched'), ('b', 'y', 30, 'new')")

          val original = loadTable("char_target")
          val schemaId = original.schema().id()
          val snapshotId = original.snapshotManager().latestSnapshotId()
          val statements = Seq(
            """MERGE INTO char_target t USING char_source s ON t.p = s.p AND t.k = s.k
              |WHEN MATCHED THEN UPDATE SET *
              |WHEN NOT MATCHED THEN INSERT *
              |""".stripMargin,
            "UPDATE char_target SET v = 20 WHERE p = 'x' AND v = 10",
            "DELETE FROM char_target WHERE p = 'x' AND v = 10"
          )
          statements.foreach {
            statement =>
              assertThatThrownBy(() => sql(statement).collect())
                .hasStackTraceContaining("Cannot preserve the stored CHAR primary key")
              val unchanged = loadTable("char_target")
              assertThat(unchanged.schema().id()).isEqualTo(schemaId)
              assertThat(unchanged.snapshotManager().latestSnapshotId()).isEqualTo(snapshotId)
              checkAnswer(sql("SELECT k, p, v FROM char_target"), Row("a  ", "x  ", 10))
          }

          sql("""
                |MERGE INTO char_target t USING char_source s ON t.p = s.p AND t.k = s.k
                |WHEN NOT MATCHED THEN INSERT (k, p, v) VALUES (s.k, s.p, s.v)
                |""".stripMargin)
          checkAnswer(
            sql("SELECT k, p, v FROM char_target"),
            Seq(Row("a  ", "x  ", 10), Row("b  ", "y  ", 30)))
        }
      }
    }
  }

  for (javaWritten <- Seq(false, true)) {
    val writer = if (javaWritten) "unpadded Java API" else "Spark"
    test(s"Paimon DML: reject short CHAR keys read back from ORC ($writer)") {
      assume(gteqSpark3_4)
      withTable("char_source", "target") {
        sql("""CREATE TABLE target (p CHAR(3), v INT)
              |TBLPROPERTIES ('primary-key' = 'p', 'bucket' = '8', 'file.format' = 'orc')
              |""".stripMargin)
        val keys = 'a' to 'p'
        if (javaWritten) {
          writeWithJavaApi(
            "target",
            keys.map(key => GenericRow.of(BinaryString.fromString(key.toString), Int.box(10))): _*)
        } else {
          sql(s"INSERT INTO target VALUES ${keys.map(key => s"('$key', 10)").mkString(", ")}")
        }
        sql("CREATE TABLE char_source (p CHAR(3), v INT)")
        sql(s"INSERT INTO char_source VALUES ${keys.map(key => s"('$key', 30)").mkString(", ")}")
        val buckets = sql("SELECT p, __paimon_bucket FROM target").collect().toSeq
        val snapshotId = loadTable("target").snapshotManager().latestSnapshotId()
        Seq(
          "UPDATE target SET v = 20 WHERE length(p) = 3",
          "UPDATE target SET p = p, v = 20 WHERE length(p) = 3",
          "MERGE INTO target t USING char_source s ON t.p = s.p " +
            "WHEN MATCHED THEN UPDATE SET v = s.v",
          "MERGE INTO target t USING char_source s ON t.p = s.p WHEN MATCHED THEN UPDATE SET *",
          "MERGE INTO target t USING char_source s ON t.p = s.p WHEN MATCHED THEN DELETE",
          "DELETE FROM target WHERE length(p) = 3 AND substring(p, 1, 1) <= 'h'"
        ).foreach {
          statement =>
            assertThatThrownBy(() => sql(statement).collect())
              .hasStackTraceContaining("Cannot preserve the stored CHAR primary key")
            assertThat(loadTable("target").snapshotManager().latestSnapshotId())
              .isEqualTo(snapshotId)
            checkAnswer(sql("SELECT p, v FROM target"), keys.map(key => Row(s"$key  ", 10)))
            checkAnswer(sql("SELECT p, __paimon_bucket FROM target"), buckets)
        }
      }
    }
  }

  Seq("orc", "parquet", "avro").foreach {
    writer =>
      test(s"Paimon DML: write back full-length CHAR keys stored in ORC ($writer)") {
        assume(gteqSpark3_4)
        withTable("char_source", "target") {
          sql("""CREATE TABLE target (p CHAR(3), v INT)
                |TBLPROPERTIES ('primary-key' = 'p', 'bucket' = '8', 'file.format' = 'orc')
                |""".stripMargin)
          val keys = ('a' to 'p').map(key => s"$key$key$key")
          sql(s"INSERT INTO target VALUES ${keys.map(key => s"('$key', 10)").mkString(", ")}")
          sql(s"INSERT INTO target VALUES ${keys.map(key => s"('$key', 11)").mkString(", ")}")
          sql("CALL sys.compact(table => 'target')")
          sql(s"ALTER TABLE target SET TBLPROPERTIES ('file.format' = '$writer')")
          val buckets = sql("SELECT p, __paimon_bucket FROM target").collect().toSeq
          def checkTarget(remaining: Seq[String], v: Int): Unit = {
            checkAnswer(sql("SELECT p, v FROM target"), remaining.map(key => Row(key, v)))
            checkAnswer(
              sql("SELECT p, __paimon_bucket FROM target"),
              buckets.filter(row => remaining.contains(row.getString(0))))
          }

          sql("UPDATE target SET v = 20 WHERE length(p) = 3")
          checkTarget(keys, 20)

          sql("CREATE TABLE char_source (p CHAR(3), v INT)")
          sql(s"INSERT INTO char_source VALUES ${keys.map(key => s"('$key', 30)").mkString(", ")}")
          sql(
            "MERGE INTO target t USING char_source s ON t.p = s.p WHEN MATCHED THEN UPDATE SET v = s.v")
          checkTarget(keys, 30)

          sql("""
                |MERGE INTO target t USING (SELECT * FROM char_source WHERE p <= 'ddd') s
                |ON t.p = s.p
                |WHEN MATCHED THEN DELETE
                |""".stripMargin)
          checkTarget(keys.drop(4), 30)

          sql("DELETE FROM target WHERE length(p) = 3 AND substring(p, 1, 1) <= 'h'")
          checkTarget(keys.drop(8), 30)
        }
      }
  }

  test("Paimon DML: reject a short ORC CHAR key outside the bucket key") {
    assume(gteqSpark3_4)
    withTable("target") {
      sql("""CREATE TABLE target (id INT, p CHAR(3), v INT)
            |TBLPROPERTIES ('primary-key' = 'id,p', 'bucket-key' = 'id', 'bucket' = '8',
            |'file.format' = 'orc')
            |""".stripMargin)
      sql("INSERT INTO target VALUES (1, 'e', 10), (2, 'fff', 10)")
      val snapshotId = loadTable("target").snapshotManager().latestSnapshotId()
      assertThatThrownBy(() => sql("UPDATE target SET v = 20 WHERE id = 1").collect())
        .hasStackTraceContaining("Cannot preserve the stored CHAR primary key")
      assertThat(loadTable("target").snapshotManager().latestSnapshotId()).isEqualTo(snapshotId)

      sql("UPDATE target SET v = 20 WHERE id = 2")
      checkAnswer(sql("SELECT id, p, v FROM target"), Seq(Row(1, "e  ", 10), Row(2, "fff", 20)))
    }
  }

  for (mergeEngine <- Seq("deduplicate", "partial-update")) {
    test(s"Paimon DML: reject short ORC CHAR keys in dynamic buckets ($mergeEngine)") {
      assume(gteqSpark3_4)
      withTable("char_source", "target") {
        sql(s"""CREATE TABLE target (p CHAR(3), v INT)
               |TBLPROPERTIES ('primary-key' = 'p', 'bucket' = '-1', 'file.format' = 'orc',
               |'merge-engine' = '$mergeEngine', 'dynamic-bucket.initial-buckets' = '1',
               |'dynamic-bucket.assigner-parallelism' = '1')
               |""".stripMargin)
        // One file, so that deleting `a` by rewriting the file must write `b` back.
        sql("INSERT INTO target SELECT /*+ REPARTITION(1) */ * FROM VALUES ('a', 10), ('b', 10)")
        sql("CREATE TABLE char_source (p CHAR(3), v INT)")
        sql("INSERT INTO char_source VALUES ('a', 30)")
        val snapshotId = loadTable("target").snapshotManager().latestSnapshotId()
        // Partial-update deletes by rewriting the files.
        val statements = if (mergeEngine == "partial-update") {
          Seq("DELETE FROM target WHERE length(p) = 3 AND p = 'a'")
        } else {
          Seq(
            "UPDATE target SET v = 20 WHERE length(p) = 3",
            "DELETE FROM target WHERE length(p) = 3 AND p = 'a'",
            "MERGE INTO target t USING char_source s ON t.p = s.p " +
              "WHEN MATCHED THEN UPDATE SET v = s.v",
            "MERGE INTO target t USING char_source s ON t.p = s.p WHEN MATCHED THEN DELETE"
          )
        }
        statements.foreach {
          statement =>
            assertThatThrownBy(() => sql(statement).collect())
              .hasStackTraceContaining("Cannot preserve the stored CHAR primary key")
            assertThat(loadTable("target").snapshotManager().latestSnapshotId())
              .isEqualTo(snapshotId)
            checkAnswer(sql("SELECT p, v FROM target"), Seq(Row("a  ", 10), Row("b  ", 10)))
        }
      }
    }
  }

  test("Paimon MergeInto: concurrent ADD COLUMN during preflight fails without corrupting values") {
    assume(gteqSpark3_4)
    withTable("char_source", "char_target") {
      withSparkSQLConf(
        "spark.sql.readSideCharPadding" -> "true",
        "spark.paimon.write.merge-schema" -> "true") {
        spark.sql("""
                    |CREATE TABLE char_target (k CHAR(3), id INT, v INT)
                    |TBLPROPERTIES ('primary-key'='k,id', 'bucket'='8', 'file.format'='parquet')
                    |""".stripMargin)
        spark.sql("CREATE TABLE char_source (k CHAR(3), id INT, v INT)")
        spark.sql("INSERT INTO char_target VALUES ('b', 2, 10)")
        spark.sql("INSERT INTO char_source VALUES ('a', 1, 20)")

        val beforeSnapshot = loadTable("char_target").snapshotManager().latestSnapshotId()
        val sessionB = spark.newSession()
        val started = new CountDownLatch(1)
        val proceed = new CountDownLatch(1)
        MergePreflightPause.reset(started, proceed)
        spark.udf.register("review_pause", (v: Int) => MergePreflightPause.pause(v))
        val currentDb = spark.catalog.currentDatabase
        val alterError = new java.util.concurrent.atomic.AtomicReference[Throwable]()
        val alterFuture = Future {
          try {
            assert(started.await(30, TimeUnit.SECONDS))
            sessionB.sql(s"ALTER TABLE paimon.$currentDb.char_target ADD COLUMN other STRING")
          } catch {
            case t: Throwable =>
              alterError.set(t)
              throw t
          } finally {
            proceed.countDown()
          }
        }
        try {
          val mergeError = intercept[Throwable] {
            spark
              .sql("""
                     |MERGE INTO char_target t
                     |USING (SELECT k, id, review_pause(v) AS v, 'new' AS extra FROM char_source) s
                     |ON t.id = s.id
                     |WHEN NOT MATCHED THEN INSERT *
                     |WHEN NOT MATCHED BY SOURCE THEN UPDATE SET v = 21
                     |""".stripMargin)
              .collect()
          }
          assertThat(alterError.get()).isNull()
          assertThat(ExceptionUtils.stringifyException(mergeError)).contains("schema")
          Await.result(alterFuture, 30.seconds)
        } finally {
          proceed.countDown()
          spark.sessionState.catalog.dropTempFunction("review_pause", ignoreIfNotExists = true)
          MergePreflightPause.clear()
        }

        // The failed MERGE must not have committed a snapshot or published an extra schema.
        val afterFail = loadTable("char_target")
        assertThat(afterFail.snapshotManager().latestSnapshotId()).isEqualTo(beforeSnapshot)
        assertThat(afterFail.schema().id()).isEqualTo(1L)

        // Replanning after the concurrent ALTER succeeds with the right field mapping.
        spark.sql("REFRESH TABLE char_target")
        spark.sql("""
                    |MERGE INTO char_target t
                    |USING (SELECT k, id, v, 'new' AS extra FROM char_source) s
                    |ON t.id = s.id
                    |WHEN NOT MATCHED THEN INSERT *
                    |WHEN NOT MATCHED BY SOURCE THEN UPDATE SET v = 21
                    |""".stripMargin)
        checkAnswer(
          spark.sql("SELECT id, v, other, extra FROM char_target ORDER BY id"),
          Seq(Row(1, 20, null, "new"), Row(2, 21, null, null)))
      }
    }
  }

  test("Paimon DML: Avro CHAR keys stay writable in dynamic buckets") {
    assume(gteqSpark3_4)
    withTable("char_source", "target") {
      sql("""CREATE TABLE target (p CHAR(3), v INT)
            |TBLPROPERTIES ('primary-key' = 'p', 'bucket' = '-1', 'file.format' = 'avro')
            |""".stripMargin)
      sql("INSERT INTO target VALUES ('a', 10), ('b', 10)")
      sql("CREATE TABLE char_source (p CHAR(3), v INT)")
      sql("INSERT INTO char_source VALUES ('a', 30)")

      sql("UPDATE target SET v = 20 WHERE length(p) = 3")
      sql(
        "MERGE INTO target t USING char_source s ON t.p = s.p WHEN MATCHED THEN UPDATE SET v = s.v")
      sql("DELETE FROM target WHERE length(p) = 3 AND p = 'b'")
      withSparkSQLConf("spark.sql.readSideCharPadding" -> "false") {
        checkAnswer(sql("SELECT p, v FROM target"), Row("a  ", 30))
      }
    }
  }

  test("Paimon MergeInto: legacy charVarcharAsString rejects trailing-space CHAR key updates") {
    withTable("char_target") {
      withSparkSQLConf("spark.sql.legacy.charVarcharAsString" -> "true") {
        spark.sql("""
                    |CREATE TABLE char_target (k CHAR(5), v INT)
                    |TBLPROPERTIES ('primary-key'='k', 'bucket'='4', 'file.format'='parquet')
                    |""".stripMargin)
        spark.sql("INSERT INTO char_target VALUES ('a', 10)")
        val snapshot = loadTable("char_target").snapshotManager().latestSnapshotId()
        assertThatThrownBy {
          () =>
            spark
              .sql("""
                     |MERGE INTO char_target t USING (SELECT 'a' AS k, 20 AS v) s ON t.k = s.k
                     |WHEN MATCHED THEN UPDATE SET t.k = 'a  ', t.v = s.v
                     |""".stripMargin)
              .collect()
        }.hasStackTraceContaining("Can't update the CHAR primary key column in MERGE.")
        assertThat(loadTable("char_target").snapshotManager().latestSnapshotId())
          .isEqualTo(snapshot)
      }
    }
  }

  test("Paimon DML: reject a padded Parquet CHAR key once the table writes ORC") {
    assume(gteqSpark3_4)
    withTable("target") {
      sql("""CREATE TABLE target (p CHAR(3), v INT)
            |TBLPROPERTIES ('primary-key' = 'p', 'bucket' = '8', 'file.format' = 'parquet')
            |""".stripMargin)
      sql("INSERT INTO target VALUES ('a', 10)")
      sql("ALTER TABLE target SET TBLPROPERTIES ('file.format' = 'orc')")
      val snapshotId = loadTable("target").snapshotManager().latestSnapshotId()
      Seq(
        "UPDATE target SET v = 20 WHERE length(p) = 3",
        "DELETE FROM target WHERE length(p) = 3 AND p = 'a'"
      ).foreach {
        statement =>
          assertThatThrownBy(() => sql(statement).collect())
            .hasStackTraceContaining("Cannot preserve the stored CHAR primary key")
          assertThat(loadTable("target").snapshotManager().latestSnapshotId())
            .isEqualTo(snapshotId)
          checkAnswer(sql("SELECT p, v FROM target"), Row("a  ", 10))
      }
    }
  }

  test("Paimon MergeInto: schema evolution on a branch keeps branch routing") {
    withTable("char_source", "char_target") {
      spark.sql("""
                  |CREATE TABLE char_target (k CHAR(3), v INT)
                  |TBLPROPERTIES ('primary-key'='k', 'bucket'='4', 'file.format'='parquet')
                  |""".stripMargin)
      spark.sql("INSERT INTO char_target VALUES ('a', 10)")
      val mainSnapshot = loadTable("char_target").snapshotManager().latestSnapshotId()
      spark.sql("CALL paimon.sys.create_branch(table => 'char_target', branch => 'dev')")
      spark.sql("CREATE TABLE char_source (k CHAR(3), v INT, extra STRING)")
      spark.sql("INSERT INTO char_source VALUES ('b', 20, 'dev_val')")

      withSparkSQLConf("spark.paimon.write.merge-schema" -> "true") {
        spark.sql("""
                    |MERGE INTO `char_target$branch_dev` t
                    |USING char_source s ON t.k = s.k
                    |WHEN MATCHED THEN UPDATE SET *
                    |WHEN NOT MATCHED THEN INSERT *
                    |""".stripMargin)
      }

      // The main branch must stay untouched while dev receives the evolved schema and row.
      assertThat(loadTable("char_target").snapshotManager().latestSnapshotId())
        .isEqualTo(mainSnapshot)
      checkAnswer(spark.sql("SELECT k, v FROM char_target"), Seq(Row("a  ", 10)))
      checkAnswer(
        spark.sql("SELECT k, v, extra FROM `char_target$branch_dev` ORDER BY k"),
        Seq(Row("b  ", 20, "dev_val")))
    }
  }

  test(
    "Paimon MergeInto: merge-schema preserves VARCHAR type when colliding with bucket metadata") {
    assume(gteqSpark3_4)
    withTable("char_source", "char_target") {
      withSparkSQLConf(
        "spark.sql.readSideCharPadding" -> "true",
        "spark.paimon.write.merge-schema" -> "true") {
        spark.sql("""
                    |CREATE TABLE char_target (k CHAR(3), v INT)
                    |TBLPROPERTIES ('primary-key'='k', 'bucket'='8', 'file.format'='parquet')
                    |""".stripMargin)
        spark.sql("INSERT INTO char_target VALUES ('a', 10)")
        spark.sql(
          "CREATE TABLE char_source (sk CHAR(3), v INT, __paimon_char_key_bucket VARCHAR(5))")
        spark.sql("INSERT INTO char_source VALUES ('a', 20, 'hello')")
        spark.sql("""
                    |MERGE INTO char_target t USING char_source s
                    |ON t.k = s.sk AND t.__paimon_char_key_bucket >= 0
                    |WHEN MATCHED THEN UPDATE SET *
                    |""".stripMargin)

        assert(
          loadTable("char_target")
            .rowType()
            .getField("__paimon_char_key_bucket")
            .`type`()
            .asSQLString() ==
            "VARCHAR(5)")
        checkAnswer(
          spark.sql("SELECT k, v, __paimon_char_key_bucket FROM char_target"),
          Seq(Row("a  ", 20, "hello")))
      }
    }
  }

  test(
    "Paimon MergeInto: merge-schema preserves CHAR and VARCHAR types on new nested struct fields") {
    withTable("source", "target") {
      createTable("target", "id INT, s STRUCT<a: INT>", Seq("id"))
      sql("INSERT INTO target VALUES (1, named_struct('a', 10))")
      sql("CREATE TABLE source (id INT, s STRUCT<a: INT, b: VARCHAR(4), c: CHAR(4)>)")
      sql("INSERT INTO source VALUES (1, named_struct('a', 20, 'b', 'v1', 'c', 'c1'))")

      withSparkSQLConf("spark.paimon.write.merge-schema" -> "true") {
        sql("""
              |MERGE INTO target t USING source s ON t.id = s.id
              |WHEN MATCHED THEN UPDATE SET *
              |WHEN NOT MATCHED THEN INSERT *
              |""".stripMargin)
      }

      val structType =
        loadTable("target")
          .rowType()
          .getField("s")
          .`type`()
          .asInstanceOf[org.apache.paimon.types.RowType]
      assert(structType.getField("b").`type`().asSQLString() == "VARCHAR(4)")
      assert(structType.getField("c").`type`().asSQLString() == "CHAR(4)")
      checkAnswer(sql("SELECT id, s.a, s.b, s.c FROM target"), Seq(Row(1, 20, "v1", "c1  ")))
    }
  }

  test(
    "Paimon MergeInto: merge-schema with type-widening preserves matching CHAR keys and exact string lengths") {
    assume(gteqSpark3_4)
    withTable("char_source", "char_target") {
      spark.sql("""
                  |CREATE TABLE char_target (
                  |  k CHAR(3),
                  |  c_same CHAR(3),
                  |  c_widen CHAR(3),
                  |  v_widen VARCHAR(4),
                  |  c_keep CHAR(5),
                  |  v_keep VARCHAR(8),
                  |  s_keep STRING,
                  |  v INT
                  |) TBLPROPERTIES ('primary-key'='k', 'bucket'='8', 'file.format'='parquet')
                  |""".stripMargin)
      spark.sql(
        "INSERT INTO char_target VALUES ('a', 'x', 'b', 'v1', 'keep1', 'longer', 'str', 10)")
      spark.sql("""
                  |CREATE TABLE char_source (
                  |  k CHAR(3),
                  |  c_same CHAR(3),
                  |  c_widen CHAR(5),
                  |  v_widen VARCHAR(8),
                  |  c_keep CHAR(3),
                  |  v_keep VARCHAR(4),
                  |  s_keep VARCHAR(4),
                  |  v BIGINT,
                  |  extra VARCHAR(5)
                  |)
                  |""".stripMargin)
      spark.sql(
        "INSERT INTO char_source VALUES ('a', 'y', 'hello', 'widened1', 'k1', 'v2', 's2', 3000000000L, 'new1')")
      withSparkSQLConf(
        "spark.sql.readSideCharPadding" -> "true",
        "spark.paimon.write.merge-schema" -> "true",
        "spark.paimon.write.merge-schema.type-widening" -> "true") {
        spark.sql("""
                    |MERGE INTO char_target t USING char_source s ON t.k = s.k
                    |WHEN MATCHED THEN UPDATE SET *
                    |WHEN NOT MATCHED THEN INSERT *
                    |""".stripMargin)

        val rowType = loadTable("char_target").rowType()
        assert(rowType.getField("k").`type`().asSQLString() == "CHAR(3) NOT NULL")
        assert(rowType.getField("c_same").`type`().asSQLString() == "CHAR(3)")
        assert(rowType.getField("c_widen").`type`().asSQLString() == "CHAR(5)")
        assert(rowType.getField("v_widen").`type`().asSQLString() == "VARCHAR(8)")
        assert(rowType.getField("c_keep").`type`().asSQLString() == "CHAR(5)")
        assert(rowType.getField("v_keep").`type`().asSQLString() == "VARCHAR(8)")
        assert(rowType.getField("s_keep").`type`().asSQLString() == "STRING")
        assert(rowType.getField("v").`type`().asSQLString() == "BIGINT")
        assert(rowType.getField("extra").`type`().asSQLString() == "VARCHAR(5)")
        checkAnswer(
          spark.sql(
            "SELECT k, c_same, c_widen, v_widen, c_keep, v_keep, s_keep, v, extra FROM char_target"),
          Seq(Row("a  ", "y  ", "hello", "widened1", "k1   ", "v2", "s2", 3000000000L, "new1"))
        )
      }
    }
  }

  test("Paimon MergeInto: merge-schema preserves existing CHAR/VARCHAR map key types") {
    withTable("map_source", "map_target") {
      createTable("map_target", "id INT, mv MAP<VARCHAR(5), INT>, mc MAP<CHAR(3), INT>", Seq("id"))
      sql("INSERT INTO map_target VALUES (1, map('k1', 10), map('a', 1))")
      sql(
        "CREATE TABLE map_source (id INT, mv MAP<VARCHAR(5), INT>, mc MAP<CHAR(3), INT>, extra VARCHAR(4))")
      sql("INSERT INTO map_source VALUES (1, map('k1', 20), map('a', 2), 'ok')")

      withSparkSQLConf("spark.paimon.write.merge-schema" -> "true") {
        sql("""
              |MERGE INTO map_target t USING map_source s ON t.id = s.id
              |WHEN MATCHED THEN UPDATE SET *
              |WHEN NOT MATCHED THEN INSERT *
              |""".stripMargin)
      }

      val rowType = loadTable("map_target").rowType()
      assert(rowType.getField("mv").`type`().asSQLString() == "MAP<VARCHAR(5) NOT NULL, INT>")
      assert(rowType.getField("mc").`type`().asSQLString() == "MAP<CHAR(3) NOT NULL, INT>")
      assert(rowType.getField("extra").`type`().asSQLString() == "VARCHAR(4)")
      checkAnswer(
        sql("SELECT id, mv['k1'], mc['a  '], extra FROM map_target"),
        Seq(Row(1, 20, 2, "ok")))
    }
  }

  test("Paimon MergeInto: wide pk table with update set star + insert star keeps pruned columns") {
    withTable("source", "target") {
      // Only `id` is referenced by the merge, so the target scan is pruned down to it; the output
      // templates NULL-fill the pruned columns. If a NULL slot ever leaked into a written row,
      // the matched rows below would lose their v1..v5 values.
      createTable("target", "id INT, v1 INT, v2 INT, v3 STRING, v4 STRING, v5 DOUBLE", Seq("id"))
      spark.sql(
        "INSERT INTO target VALUES (1, 10, 100, 'a1', 'x1', 1.5), (2, 20, 200, 'a2', 'x2', 2.5), " +
          "(3, 30, 300, 'a3', 'x3', 3.5)")

      Seq(
        (1, 11, 111, "b1", "y1", 11.1),
        (3, 33, 333, "b3", "y3", 33.3),
        (4, 44, 444, "b4", "y4", 44.4))
        .toDF("id", "v1", "v2", "v3", "v4", "v5")
        .createOrReplaceTempView("source")

      spark.sql("""
                  |MERGE INTO target
                  |USING source
                  |ON target.id = source.id
                  |WHEN MATCHED THEN UPDATE SET *
                  |WHEN NOT MATCHED THEN INSERT *
                  |""".stripMargin)

      checkAnswer(
        spark.sql("SELECT * FROM target ORDER BY id"),
        Row(1, 11, 111, "b1", "y1", 11.1) :: Row(2, 20, 200, "a2", "x2", 2.5) ::
          Row(3, 33, 333, "b3", "y3", 33.3) :: Row(4, 44, 444, "b4", "y4", 44.4) :: Nil
      )
    }
  }

  test("Paimon MergeInto: update assignments referencing target columns on pk table") {
    withTable("source", "target") {
      createTable("target", "id INT, v1 INT, v2 INT, v3 STRING", Seq("id"))
      spark.sql("INSERT INTO target VALUES (1, 10, 100, 'a1'), (2, 20, 200, 'a2')")

      Seq((1, 5, 55, "b1"), (3, 7, 77, "b3"))
        .toDF("id", "v1", "v2", "v3")
        .createOrReplaceTempView("source")

      spark.sql("""
                  |MERGE INTO target
                  |USING source
                  |ON target.id = source.id
                  |WHEN MATCHED THEN
                  |UPDATE SET v1 = target.v1 + source.v1, v2 = source.v2
                  |WHEN NOT MATCHED THEN
                  |INSERT (id, v1, v2, v3) VALUES (source.id, source.v1, source.v2, source.v3)
                  |""".stripMargin)

      checkAnswer(
        spark.sql("SELECT * FROM target ORDER BY id"),
        Row(1, 15, 55, "a1") :: Row(2, 20, 200, "a2") :: Row(3, 7, 77, "b3") :: Nil)
    }
  }

  test("Paimon MergeInto: merge condition referencing target non-key column") {
    withTable("source", "target") {
      // `region` is only referenced by the merge condition; if pruning dropped it the join could
      // not bind the condition. Ids are aligned so no insert collides with an existing primary
      // key (a pk table cannot hold two rows with the same id).
      createTable("target", "id INT, region STRING, v1 INT, v2 INT", Seq("id"))
      spark.sql("INSERT INTO target VALUES (1, 'us', 10, 100), (2, 'eu', 20, 200)")

      Seq((1, "us", 11, 111), (2, "eu", 22, 222), (3, "ap", 30, 300))
        .toDF("id", "region", "v1", "v2")
        .createOrReplaceTempView("source")

      spark.sql("""
                  |MERGE INTO target
                  |USING source
                  |ON target.id = source.id AND target.region = source.region
                  |WHEN MATCHED THEN UPDATE SET *
                  |WHEN NOT MATCHED THEN INSERT *
                  |""".stripMargin)

      checkAnswer(
        spark.sql("SELECT * FROM target ORDER BY id"),
        Row(1, "us", 11, 111) :: Row(2, "eu", 22, 222) :: Row(3, "ap", 30, 300) :: Nil)
    }
  }

  test("Paimon MergeInto: delete clause on wide pk table materializes full target rows") {
    withTable("source", "target") {
      // The DELETE clause emits -D records that carry the full target row, so the target side
      // must fall back to unpruned columns.
      createTable("target", "id INT, v1 INT, v2 INT, v3 STRING, v4 STRING, v5 DOUBLE", Seq("id"))
      spark.sql(
        "INSERT INTO target VALUES (1, 10, 100, 'a1', 'x1', 1.5), (2, 20, 200, 'a2', 'x2', 2.5), " +
          "(3, 30, 300, 'a3', 'x3', 3.5)")

      Seq(
        (1, 11, 111, "b1", "y1", 11.1),
        (3, 33, 333, "b3", "y3", 33.3),
        (4, 44, 444, "b4", "y4", 44.4))
        .toDF("id", "v1", "v2", "v3", "v4", "v5")
        .createOrReplaceTempView("source")

      spark.sql("""
                  |MERGE INTO target
                  |USING source
                  |ON target.id = source.id
                  |WHEN MATCHED THEN DELETE
                  |WHEN NOT MATCHED THEN INSERT *
                  |""".stripMargin)

      checkAnswer(
        spark.sql("SELECT * FROM target ORDER BY id"),
        Row(2, 20, 200, "a2", "x2", 2.5) :: Row(4, 44, 444, "b4", "y4", 44.4) :: Nil)
    }
  }

  test("Paimon MergeInto: source side needs no columns") {
    withTable("source", "target") {
      createTable("target", "id INT, v INT", Seq("id"))
      createTable(
        "source",
        "id INT, seq INT",
        Seq("id"),
        extraProps = Map("sequence.field" -> "seq"))
      spark.sql("INSERT INTO target VALUES (1, 10), (2, 20)")
      spark.sql("INSERT INTO source VALUES (1, 1)")

      // The source scan has rows but no projected columns; its sequence field is read internally.
      spark.sql("""
                  |MERGE INTO target
                  |USING source
                  |ON target.id > 0
                  |WHEN MATCHED THEN UPDATE SET v = target.v + 1
                  |""".stripMargin)

      checkAnswer(spark.sql("SELECT * FROM target ORDER BY id"), Row(1, 11) :: Row(2, 21) :: Nil)
    }
  }

  /**
   * Guards the join-side column pruning. Correctness tests alone stay green when pruning silently
   * degrades to a full-row scan, so assert the optimizer's target scan output instead:
   * `UPDATE SET *` / `INSERT *` reference no target column except the merge key.
   */
  test("Paimon MergeInto: scan only the merge key from the target table") {
    // Dynamic-bucket writes replace the SQL plan with LogicalRDD before the write action.
    assume(bucket > 0)
    withTable("source", "target") {
      createTable("target", "id INT, v1 INT, v2 INT, v3 STRING", Seq("id"))
      spark.sql("INSERT INTO target VALUES (1, 10, 100, 'a1'), (2, 20, 200, 'a2')")
      Seq((1, 11, 111, "b1"), (3, 33, 333, "b3"))
        .toDF("id", "v1", "v2", "v3")
        .createOrReplaceTempView("source")

      val targetScans = new ConcurrentLinkedQueue[Set[String]]()
      val listener = new QueryExecutionListener {
        override def onFailure(funcName: String, qe: QueryExecution, exception: Exception): Unit =
          ()
        override def onSuccess(funcName: String, qe: QueryExecution, durationNs: Long): Unit = {
          val isMergeWrite = qe.optimizedPlan.find {
            case join: Join => join.joinType == FullOuter
            case _ => false
          }.isDefined
          if (isMergeWrite) {
            qe.optimizedPlan.collect {
              case scan: DataSourceV2ScanRelation =>
                targetScans.add(scan.output.map(_.name).toSet)
            }
          }
        }
      }

      spark.listenerManager.register(listener)
      try {
        spark.sql("""MERGE INTO target
                    |USING source
                    |ON target.id = source.id
                    |WHEN MATCHED THEN UPDATE SET *
                    |WHEN NOT MATCHED THEN INSERT *
                    |""".stripMargin)
        Utils.waitUntilEventEmpty(spark)
      } finally {
        spark.listenerManager.unregister(listener)
      }

      assert(targetScans.size() == 1, targetScans)
      assert(targetScans.peek() == Set("id"), targetScans)
    }
  }

  test("Paimon MergeInto: fail in case that maybe update primary key column") {
    withTable("source", "target") {

      Seq((101, 10, "c111"), (103, 30, "c333"))
        .toDF("a", "b", "c")
        .createOrReplaceTempView("source")

      createTable("target", "a INT, b INT, c STRING", Seq("a"))
      spark.sql("INSERT INTO target values (1, 10, 'c1'), (2, 20, 'c2')")

      val error = intercept[RuntimeException] {
        spark.sql(s"""
                     |MERGE INTO target
                     |USING source
                     |ON target.b = source.b
                     |WHEN MATCHED THEN
                     |UPDATE SET a = source.a, b = source.b, c = source.c
                     |WHEN NOT MATCHED
                     |THEN INSERT *
                     |""".stripMargin)
      }.getMessage
      assert(error.contains("Can't update the primary key column"))

      spark.sql(s"""
                   |MERGE INTO target
                   |USING source
                   |ON target.b = source.b
                   |WHEN MATCHED THEN
                   |UPDATE SET c = source.c
                   |WHEN NOT MATCHED
                   |THEN INSERT *
                   |""".stripMargin)
      checkAnswer(
        spark.sql("SELECT * FROM target ORDER BY a, b"),
        Row(1, 10, "c111") :: Row(2, 20, "c2") :: Row(103, 30, "c333") :: Nil)
    }
  }

  /**
   * A DELETE clause emits real `RowKind.DELETE` records, so the target's merge engine must be able
   * to consume them. `partial-update` without `partial-update.remove-record-on-delete` cannot:
   * before the check in `PaimonMergeInto`, the merge committed happily and the table only blew up
   * later at read time in `PartialUpdateMergeFunction#add`.
   */
  test("Paimon MergeInto: reject DELETE clause when the merge engine can not accept deletes") {
    val deleteClauses =
      Seq("WHEN MATCHED THEN DELETE", "WHEN MATCHED AND target.b > 0 THEN DELETE") ++
        // `WHEN NOT MATCHED BY SOURCE` was only added to Spark's parser in 3.4; on 3.2/3.3 the
        // statement fails to parse before it ever reaches the analysis rule under test.
        (if (gteqSpark3_4) Seq("WHEN NOT MATCHED BY SOURCE THEN DELETE") else Nil)

    deleteClauses.foreach {
      deleteClause =>
        withTable("source", "target") {
          Seq((1, 100, "c11")).toDF("a", "b", "c").createOrReplaceTempView("source")
          createTable(
            "target",
            "a INT, b INT, c STRING",
            Seq("a"),
            extraProps = Map("merge-engine" -> "partial-update"))
          spark.sql("INSERT INTO target values (1, 10, 'c1'), (2, 20, 'c2')")

          val error = intercept[UnsupportedOperationException] {
            spark.sql(s"""
                         |MERGE INTO target
                         |USING source
                         |ON target.a = source.a
                         |$deleteClause
                         |""".stripMargin)
          }.getMessage
          assert(error.contains("partial-update.remove-record-on-delete"), error)

          // The statement was rejected before anything was committed.
          checkAnswer(
            spark.sql("SELECT * FROM target ORDER BY a"),
            Row(1, 10, "c1") :: Row(2, 20, "c2") :: Nil)
        }
    }
  }

  test("Paimon MergeInto: allow DELETE clause once the merge engine can accept deletes") {
    withTable("source", "target") {
      Seq((1, 100, "c11")).toDF("a", "b", "c").createOrReplaceTempView("source")
      createTable(
        "target",
        "a INT, b INT, c STRING",
        Seq("a"),
        extraProps = Map(
          "merge-engine" -> "partial-update",
          "partial-update.remove-record-on-delete" -> "true"))
      spark.sql("INSERT INTO target values (1, 10, 'c1'), (2, 20, 'c2')")

      spark.sql(s"""
                   |MERGE INTO target
                   |USING source
                   |ON target.a = source.a
                   |WHEN MATCHED THEN DELETE
                   |""".stripMargin)

      checkAnswer(spark.sql("SELECT * FROM target ORDER BY a"), Row(2, 20, "c2") :: Nil)
    }
  }

  test("Paimon MergeInto: a delete-free merge on partial-update is unaffected") {
    withTable("source", "target") {
      Seq((1, 100, "c11"), (3, 300, "c33")).toDF("a", "b", "c").createOrReplaceTempView("source")
      createTable(
        "target",
        "a INT, b INT, c STRING",
        Seq("a"),
        extraProps = Map("merge-engine" -> "partial-update"))
      spark.sql("INSERT INTO target values (1, 10, 'c1'), (2, 20, 'c2')")

      spark.sql(s"""
                   |MERGE INTO target
                   |USING source
                   |ON target.a = source.a
                   |WHEN MATCHED THEN UPDATE SET b = source.b
                   |WHEN NOT MATCHED THEN INSERT *
                   |""".stripMargin)

      checkAnswer(
        spark.sql("SELECT * FROM target ORDER BY a"),
        Row(1, 100, "c1") :: Row(2, 20, "c2") :: Row(3, 300, "c33") :: Nil)
    }
  }
}

trait MergeIntoAppendTableTest extends PaimonSparkTestBase with PaimonAppendTable {

  import testImplicits._

  test("Paimon MergeInto: non pk table commit kind") {
    withTable("s", "t") {
      createTable("s", "id INT, b INT, c INT", Seq("id"))
      sql("INSERT INTO s VALUES (1, 1, 1)")

      createTable("t", "id INT, b INT, c INT", Seq("id"))
      sql("INSERT INTO t VALUES (2, 2, 2)")

      sql("""
            |MERGE INTO t
            |USING s
            |ON t.id = s.id
            |WHEN NOT MATCHED THEN
            |INSERT (id, b, c) VALUES (s.id, s.b, s.c);
            |""".stripMargin)

      val table = loadTable("t")
      var latestSnapshot = table.latestSnapshot().get()
      assert(latestSnapshot.id == 2)
      // no old data is deleted, so the commit kind is APPEND
      assert(latestSnapshot.commitKind.equals(Snapshot.CommitKind.APPEND))

      sql("INSERT INTO s VALUES (2, 22, 22)")
      sql("""
            |MERGE INTO t
            |USING s
            |ON t.id = s.id
            |WHEN MATCHED THEN
            |UPDATE SET id = s.id, b = s.b, c = s.c
            |""".stripMargin)
      latestSnapshot = table.latestSnapshot().get()
      assert(latestSnapshot.id == 3)
      // new data is updated, so the commit kind is OVERWRITE
      assert(latestSnapshot.commitKind.equals(Snapshot.CommitKind.OVERWRITE))
    }
  }

  test("Paimon MergeInto: rewriting files of a fixed-bucket append table does not compact them") {
    for (fullCompaction <- Seq(false, true)) {
      withTable("t") {
        val props = if (fullCompaction) ", 'full-compaction.delta-commits' = '1'" else ""
        sql(
          s"CREATE TABLE t (id INT, v STRING) TBLPROPERTIES ('bucket' = '1', 'bucket-key' = 'id'$props)")
        sql("INSERT INTO t VALUES (1, 'a'), (5, 'e')")
        // With the rewritten file the bucket holds 5 files, the default compaction.min.file-num.
        Seq(2, 3, 4).foreach(i => sql(s"INSERT INTO t VALUES ($i, 'v$i')"))
        val table = loadTable("t")
        val before = table.latestSnapshot().get().id

        sql("""
              |MERGE INTO t
              |USING (SELECT 1 AS id) s
              |ON t.id = s.id
              |WHEN MATCHED THEN UPDATE SET v = 'x'
              |""".stripMargin)
        checkAnswer(
          sql("SELECT * FROM t ORDER BY id"),
          Seq(Row(1, "x"), Row(2, "v2"), Row(3, "v3"), Row(4, "v4"), Row(5, "e")))
        val latestSnapshot = table.latestSnapshot().get()
        assert(latestSnapshot.id == before + 1)
        assert(latestSnapshot.commitKind.equals(Snapshot.CommitKind.OVERWRITE))
      }
    }
  }

  test("Paimon MergeInto: rewriting a fixed-bucket table after changing bucket number fails") {
    // An unmatched source row commits only added files. A matched one also deletes the file
    // holding id 1, while the file of the other bucket stays.
    for (ordered <- Seq(true, false); sourceId <- Seq(10002, 1)) {
      withTable("t") {
        sql(s"""
               |CREATE TABLE t (id INT, v INT) TBLPROPERTIES (
               |  'bucket' = '2',
               |  'bucket-key' = 'id',
               |  'bucket-append-ordered' = '$ordered')
               |""".stripMargin)
        sql("INSERT INTO t VALUES (1, 10), (2, 20), (3, 30), (4, 40), (5, 50), (6, 60)")
        sql("ALTER TABLE t SET TBLPROPERTIES ('bucket' = '4')")
        val table = loadTable("t")
        assert(table.store().newScan().plan().files().size() == 2)
        val before = table.latestSnapshot().get().id

        val error = intercept[Exception] {
          sql(s"""
                 |MERGE INTO t
                 |USING (SELECT $sourceId AS id, 0 AS v) s
                 |ON t.id = s.id
                 |WHEN MATCHED THEN UPDATE SET v = s.v
                 |WHEN NOT MATCHED THEN INSERT *
                 |""".stripMargin)
        }
        // The writer or the commit rejects the bucket number, depending on the write path.
        val trace = ExceptionUtils.stringifyException(error)
        assert(
          trace.contains("new bucket num 4, but the previous bucket num is 2") ||
            trace.contains("changed from 2 to 4 without overwrite"),
          trace)
        assert(table.latestSnapshot().get().id == before)
        checkAnswer(sql("SELECT count(*), sum(v) FROM t"), Row(6, 210))
      }
    }
  }

  test("Paimon MergeInto: concurrent merge and compact") {
    for (dvEnabled <- Seq("true", "false")) {
      val className = getClass.getSimpleName
      val source = s"mc_s_$dvEnabled" + "_" + createPositiveRandomInt() + "_" + className
      val target = s"mc_t_$dvEnabled" + "_" + createPositiveRandomInt() + "_" + className
      withTable(source, target) {
        sql(s"CREATE TABLE $source (id INT, b INT, c INT)")
        sql(s"INSERT INTO $source VALUES (1, 1, 1)")

        sql(
          s"CREATE TABLE $target (id INT, b INT, c INT) TBLPROPERTIES ('deletion-vectors.enabled' = '$dvEnabled')")
        sql(s"INSERT INTO $target VALUES (1, 1, 1)")

        val mergeInto = Future {
          for (_ <- 1 to 10) {
            try {
              sql(
                s"""
                   |MERGE INTO $target
                   |USING $source
                   |ON $target.id = $source.id
                   |WHEN MATCHED THEN
                   |UPDATE SET $target.id = $source.id, $target.b = $source.b + $target.b, $target.c = $source.c + $target.c
                   |""".stripMargin)
            } catch {
              case a: Throwable =>
                assert(
                  a.getMessage.contains("Conflicts during commits") || a.getMessage.contains(
                    "Missing file"))
            }
            checkAnswer(sql(s"SELECT count(*) FROM $target"), Seq(Row(1)))
          }
        }

        val compact = Future {
          for (_ <- 1 to 10) {
            try {
              sql(
                s"CALL sys.compact(table => '$target', order_strategy => 'order', order_by => 'id')")
            } catch {
              case a: Throwable =>
                // Sort compact commits with commit.last-safe-snapshot, so a concurrent merge
                // makes it fail in strict mode.
                assert(
                  a.getMessage.contains("Conflicts during commits") || a.getMessage.contains(
                    "commit.strict-mode.enabled is true"))
            }
            checkAnswer(sql(s"SELECT count(*) FROM $target"), Seq(Row(1)))
          }
        }

        Await.result(mergeInto, 60.seconds)
        Await.result(compact, 60.seconds)
      }
    }
  }

  test("Paimon MergeInto: concurrent two merge") {
    for (dvEnabled <- Seq("true", "false")) {
      val className = getClass.getSimpleName
      val source = s"tm_s_$dvEnabled" + "_" + createPositiveRandomInt() + "_" + className
      val target = s"tm_t_$dvEnabled" + "_" + createPositiveRandomInt() + "_" + className
      withTable(source, target) {
        sql(s"CREATE TABLE $source (id INT, b INT, c INT)")
        sql(
          s"INSERT INTO $source VALUES (1, 1, 1), (2, 2, 2), (3, 3, 3), (4, 4, 4), (5, 5, 5), (6, 6, 6), (7, 7, 7), (8, 8, 8), (9, 9, 9)")

        sql(
          s"CREATE TABLE $target (id INT, b INT, c INT) TBLPROPERTIES ('deletion-vectors.enabled' = '$dvEnabled')")
        sql(
          s"INSERT INTO $target VALUES (1, 1, 1), (2, 2, 2), (3, 3, 3), (4, 4, 4), (5, 5, 5), (6, 6, 6), (7, 7, 7), (8, 8, 8), (9, 9, 9)")

        def doMergeInto(): Unit = {
          for (i <- 1 to 9) {
            try {
              sql(
                s"""
                   |MERGE INTO $target
                   |USING (SELECT * FROM $source WHERE id = $i)
                   |ON $target.id = $source.id
                   |WHEN MATCHED THEN
                   |UPDATE SET $target.id = $source.id, $target.b = $source.b + $target.b, $target.c = $source.c + $target.c
                   |""".stripMargin)
            } catch {
              case a: Throwable =>
                assert(
                  a.getMessage.contains("Conflicts during commits") || a.getMessage.contains(
                    "Missing file"))
            }
            checkAnswer(sql(s"SELECT count(*) FROM $target"), Seq(Row(9)))
          }
        }

        val executor = Executors.newFixedThreadPool(2)
        val runnable = new Runnable {
          override def run(): Unit = doMergeInto()
        }

        val future1 = executor.submit(runnable)
        val future2 = executor.submit(runnable)

        future1.get()
        future2.get()

        executor.shutdown()
      }
    }
  }

  test("Paimon MergeInto: type cast STRING to INT in update and insert") {
    withTable("target") {
      createTable("target", "id INT, name STRING, status_id INT", Seq("id"))
      spark.sql("INSERT INTO target VALUES (1, 'Alice', 100), (2, 'Bob', 200), (3, 'Charlie', 300)")

      Seq((1, "Alice_Updated", "111"), (2, "Bob_Updated", "222"), (4, "David_New", "400"))
        .toDF("id", "name", "status_id")
        .createTempView("source")
      try {
        spark.sql(
          """
            |MERGE INTO target
            |USING source
            |ON target.id = source.id
            |WHEN MATCHED THEN
            |  UPDATE SET target.id = source.id, target.name = source.name, target.status_id = source.status_id
            |WHEN NOT MATCHED THEN
            |  INSERT (id, name, status_id) VALUES (source.id, source.name, source.status_id)
            |""".stripMargin)

        checkAnswer(
          spark.sql("SELECT * FROM target ORDER BY id"),
          Row(1, "Alice_Updated", 111) :: Row(2, "Bob_Updated", 222) ::
            Row(3, "Charlie", 300) :: Row(4, "David_New", 400) :: Nil
        )
      } finally {
        spark.catalog.dropTempView("source")
      }
    }
  }

  CoreOptions.MergeEngine.values().foreach {
    mergeEngine =>
      {
        test(s"test merge into with merge engine $mergeEngine") {
          val options = if ("first-row".equals(mergeEngine.toString)) {
            s"'primary-key' = 'id', 'merge-engine' = '$mergeEngine', 'changelog-producer' = 'lookup'"
          } else {
            s"'primary-key' = 'id', 'merge-engine' = '$mergeEngine'"
          }
          withTable("source", "target") {
            Seq((1, "a_new", "11")).toDF("id", "name", "dt").createOrReplaceTempView("source")
            spark.sql(s"""
                         |CREATE TABLE target (id INT, name STRING, dt STRING)
                         |TBLPROPERTIES ($options)
                         |""".stripMargin)
            spark.sql("INSERT INTO target VALUES (1, 'a', '11'), (2, 'b', '22')")

            if (MergeInto.supportedMergeEngine.contains(mergeEngine)) {
              spark.sql("""
                          |MERGE INTO target
                          |USING source
                          |ON target.id = source.id
                          |WHEN MATCHED THEN
                          |UPDATE SET target.name = source.name
                          |""".stripMargin)
              val rows = spark.sql("SELECT * FROM target ORDER BY id").collectAsList()
              assertThat(rows.toString).isEqualTo("[[1,a_new,11], [2,b,22]]")
            } else {
              assertThatThrownBy(() => spark.sql("""
                                                   |MERGE INTO target
                                                   |USING source
                                                   |ON target.id = source.id
                                                   |WHEN MATCHED THEN
                                                   |UPDATE SET target.name = source.name
                                                   |""".stripMargin))
                .isInstanceOf(classOf[UnsupportedOperationException])
                .hasMessageContaining(s"merge engine $mergeEngine can not support MergeInto")
            }
          }
        }
      }
  }

  def createPositiveRandomInt(): Int = {
    val random = new Random()
    val positiveInt = random.nextInt()
    if (positiveInt > 0) positiveInt else -positiveInt
  }
}

private object MergePreflightPause {
  @volatile private var started: CountDownLatch = _
  @volatile private var proceed: CountDownLatch = _

  def reset(startedLatch: CountDownLatch, proceedLatch: CountDownLatch): Unit = {
    started = startedLatch
    proceed = proceedLatch
  }

  def clear(): Unit = {
    started = null
    proceed = null
  }

  def pause(value: Int): Int = {
    val s = started
    val p = proceed
    if (s != null) {
      s.countDown()
    }
    if (p != null) {
      p.await(30, TimeUnit.SECONDS)
    }
    value
  }
}
