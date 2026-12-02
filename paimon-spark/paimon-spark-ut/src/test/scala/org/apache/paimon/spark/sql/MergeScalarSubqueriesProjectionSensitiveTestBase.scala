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

import org.apache.paimon.fs.Path
import org.apache.paimon.spark.PaimonSparkTestBase

import org.apache.spark.sql.Row
import org.apache.spark.sql.execution.datasources.v2.{BatchScanExec, DataSourceV2ScanRelation}

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Paths}

/** Merging scalar subqueries over tables whose rows can depend on the columns a scan reads. */
abstract class MergeScalarSubqueriesProjectionSensitiveTestBase extends PaimonSparkTestBase {

  /** The columns of each scan in the executed plan; a reused subquery is a leaf and not listed. */
  private def scanColumns(sqlText: String): Seq[Seq[String]] = {
    var columns: Seq[Seq[String]] = Seq.empty
    withSparkSQLConf("spark.sql.adaptive.enabled" -> "false") {
      columns = sql(sqlText).queryExecution.executedPlan
        .collectWithSubqueries { case s: BatchScanExec => s.scan.readSchema().fieldNames.toSeq }
        .map(_.sorted)
        .sortBy(_.mkString(","))
    }
    columns
  }

  /**
   * The columns of each scan in the optimized plan, where no splits are planned yet. The optimizer
   * inlines a merged subquery at each of its references.
   */
  private def optimizedScanColumns(sqlText: String): Seq[Seq[String]] =
    sql(sqlText).queryExecution.optimizedPlan
      .collectWithSubqueries {
        case r: DataSourceV2ScanRelation => r.scan.readSchema().fieldNames.toSeq.sorted
      }
      .distinct
      .sortBy(_.mkString(","))

  /**
   * A CSV table T whose row (2, NULL) is written as `2,BAD` into one file. Once `BAD` is no longer
   * the null literal, only a read of `b` finds that row malformed.
   */
  private def createCsvTableWithMalformedB(): Unit = {
    sql(
      "CREATE TABLE T (a BIGINT, b BIGINT) TBLPROPERTIES " +
        "('file.format' = 'csv', 'file.compression' = 'none', 'csv.null-literal' = 'BAD')")
    sql(
      "INSERT INTO T SELECT /*+ COALESCE(1) */ * FROM VALUES " +
        "(0L, 0L), (1L, 10L), (2L, NULL), (3L, 30L), (4L, 40L) AS v(a, b)")
    assert(sql("SELECT * FROM `T$files`").count() == 1)
    sql("ALTER TABLE T UNSET TBLPROPERTIES ('csv.null-literal')")
  }

  /**
   * Only the second subquery reads `b`. A scan of both columns returns `merged`, so the two
   * subqueries return `separate` only from two scans.
   */
  private def checkScansStayApart(relation: String, separate: Row, merged: Row): Unit = {
    checkAnswer(sql(s"SELECT sum(a), sum(b) FROM $relation"), merged)
    val query = s"SELECT (SELECT sum(a) FROM $relation), (SELECT sum(b) FROM $relation)"
    checkAnswer(sql(query), separate)
    assert(scanColumns(query) == Seq(Seq("a"), Seq("b")))
  }

  test("merge CSV scans that keep malformed rows") {
    withTable("T") {
      createCsvTableWithMalformedB()
      // In the default permissive mode a malformed field is read as NULL and its row is kept.
      val query = "SELECT (SELECT sum(a) FROM T), (SELECT sum(b) FROM T)"
      checkAnswer(sql(query), Row(10L, 80L))
      assert(scanColumns(query) == Seq(Seq("a", "b")))
    }
  }

  test("do not merge CSV scans that drop malformed rows") {
    withTable("T") {
      createCsvTableWithMalformedB()
      sql("ALTER TABLE T SET TBLPROPERTIES ('csv.mode' = 'dropmalformed')")
      checkScansStayApart("T", separate = Row(10L, 80L), merged = Row(8L, 80L))
    }
  }

  test("do not merge CSV scans when a read option or the session sets the CSV mode") {
    withTable("T") {
      createCsvTableWithMalformedB()
      withTempView("v") {
        spark.read.option("csv.mode", "dropmalformed").table("T").createOrReplaceTempView("v")
        checkScansStayApart("v", separate = Row(10L, 80L), merged = Row(8L, 80L))
      }
      withSparkSQLConf("spark.paimon.csv.mode" -> "dropmalformed") {
        checkScansStayApart("T", separate = Row(10L, 80L), merged = Row(8L, 80L))
      }
    }
  }

  test("do not merge scans that drop malformed rows of CSV files written before a format change") {
    withTable("T") {
      createCsvTableWithMalformedB()
      sql(
        "ALTER TABLE T SET TBLPROPERTIES " +
          "('file.format' = 'parquet', 'csv.mode' = 'dropmalformed')")
      checkScansStayApart("T", separate = Row(10L, 80L), merged = Row(8L, 80L))
    }
  }

  test("do not merge scans that ignore corrupt files") {
    withTable("T") {
      createCsvTableWithMalformedB()
      sql("ALTER TABLE T SET TBLPROPERTIES ('file.format' = 'parquet', 'csv.mode' = 'failfast')")
      // A read of `b` fails at the malformed row and skips the rest of the file.
      withTempView("v") {
        spark.read
          .option("scan.ignore-corrupt-files", "true")
          .table("T")
          .createOrReplaceTempView("v")
        checkScansStayApart("v", separate = Row(10L, 10L), merged = Row(1L, 10L))
      }
      sql("ALTER TABLE T SET TBLPROPERTIES ('scan.ignore-corrupt-files' = 'true')")
      checkScansStayApart("T", separate = Row(10L, 10L), merged = Row(1L, 10L))
    }
  }

  test("do not merge JSON scans that ignore parse errors") {
    withTable("T") {
      sql(
        "CREATE TABLE T (a BIGINT, d DECIMAL(10, 2)) TBLPROPERTIES " +
          "('file.format' = 'json', 'file.compression' = 'none', " +
          "'json.ignore-parse-errors' = 'true')")
      sql(
        "INSERT INTO T SELECT /*+ COALESCE(1) */ * FROM VALUES (1L, 1.00BD), (2L, 2.00BD) AS v(a, d)")
      val files = sql("SELECT file_path FROM `T$files`").collect().map(_.getString(0))
      assert(files.length == 1)
      // Only a read of the DECIMAL column parses numbers as BigDecimal, which cannot hold this one.
      Files.write(
        Paths.get(new Path(files.head).toUri.getPath),
        "{\"a\":1,\"x\":1e-2147483649,\"d\":1.00}\n{\"a\":2,\"d\":2.00}\n"
          .getBytes(StandardCharsets.UTF_8))
      checkAnswer(sql("SELECT sum(a), sum(d) FROM T"), Row(2L, BigDecimal("2.00")))
      val query = "SELECT (SELECT sum(a) FROM T), (SELECT sum(d) FROM T)"
      checkAnswer(sql(query), Row(3L, BigDecimal("2.00")))
      assert(scanColumns(query) == Seq(Seq("a"), Seq("d")))
    }
  }

  test("options that can change the rows read keep scans apart") {
    val apart = Seq(
      "query-auth.enabled" -> "true",
      "csv.mode" -> "dropmalformed",
      "mode" -> "dropmalformed",
      "scan.ignore-corrupt-files" -> "true",
      "scan.ignore-lost-files" -> "true",
      "json.ignore-parse-errors" -> "true",
      // A boolean that does not parse keeps them apart.
      "scan.ignore-corrupt-files" -> "yes"
    )
    val merged = Seq(
      "read.batch-size" -> "16",
      "scan.ignore-lost-files" -> "false",
      // `mode` is also read as the CSV mode, but a parquet table may use it for something else.
      "mode" -> "append"
    )
    withTable("T") {
      sql("CREATE TABLE T (a INT, b INT)")
      val query = "SELECT (SELECT sum(a) FROM v), (SELECT sum(b) FROM v)"
      withTempView("v") {
        (apart.map(_ -> Seq(Seq("a"), Seq("b"))) ++ merged.map(_ -> Seq(Seq("a", "b")))).foreach {
          case ((key, value), columns) =>
            spark.read.option(key, value).table("T").createOrReplaceTempView("v")
            assert(optimizedScanColumns(query) == columns, s"$key = $value")
        }
      }
    }
  }

  test("options of a fallback branch that can change the rows read keep scans apart") {
    val query = "SELECT (SELECT sum(a) FROM T), (SELECT sum(b) FROM T)"
    Seq(
      None -> Seq(Seq("a", "b")),
      Some("'query-auth.enabled' = 'true'") -> Seq(Seq("a"), Seq("b")),
      Some("'csv.mode' = 'dropmalformed'") -> Seq(Seq("a"), Seq("b")),
      Some("'scan.ignore-corrupt-files' = 'true'") -> Seq(Seq("a"), Seq("b")),
      Some("'scan.ignore-lost-files' = 'true'") -> Seq(Seq("a"), Seq("b")),
      Some("'json.ignore-parse-errors' = 'true'") -> Seq(Seq("a"), Seq("b"))
    ).foreach {
      case (property, columns) =>
        withTable("T") {
          sql("CREATE TABLE T (a INT, b INT)")
          sql("CALL sys.create_branch('test.T', 'b')")
          property.foreach(p => sql(s"ALTER TABLE `T$$branch_b` SET TBLPROPERTIES ($p)"))
          sql("ALTER TABLE T SET TBLPROPERTIES ('scan.fallback-branch' = 'b')")
          assert(optimizedScanColumns(query) == columns, property)
        }
    }
  }

  test("query auth on the delta branch of a chain table keeps scans apart") {
    val query = "SELECT (SELECT sum(a) FROM T), (SELECT sum(b) FROM T)"
    Seq(false -> Seq(Seq("a", "b")), true -> Seq(Seq("a"), Seq("b"))).foreach {
      case (deltaQueryAuth, columns) =>
        withTable("T") {
          sql(
            "CREATE TABLE T (a INT, b INT, s INT, dt STRING) PARTITIONED BY (dt) TBLPROPERTIES (" +
              "'chain-table.enabled' = 'true', 'primary-key' = 'dt,a', 'sequence.field' = 's', " +
              "'bucket-key' = 'a', 'bucket' = '1', 'partition.timestamp-pattern' = '$dt', " +
              "'partition.timestamp-formatter' = 'yyyyMMdd')")
          sql("CALL sys.create_branch('test.T', 'snapshot')")
          sql("CALL sys.create_branch('test.T', 'delta')")
          val branches =
            "'scan.fallback-snapshot-branch' = 'snapshot', 'scan.fallback-delta-branch' = 'delta'"
          Seq("T", "`T$branch_snapshot`", "`T$branch_delta`").foreach {
            table => sql(s"ALTER TABLE $table SET TBLPROPERTIES ($branches)")
          }
          if (deltaQueryAuth) {
            sql("ALTER TABLE `T$branch_delta` SET TBLPROPERTIES ('query-auth.enabled' = 'true')")
          }
          // The main table's `other()` reads the snapshot branch, and its own `other()` the delta.
          assert(optimizedScanColumns(query) == columns, s"delta query auth: $deltaQueryAuth")
        }
    }
  }
}
