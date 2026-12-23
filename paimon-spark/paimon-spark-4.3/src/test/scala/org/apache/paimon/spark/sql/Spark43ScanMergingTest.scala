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

import org.apache.paimon.catalog.{Identifier => PaimonIdentifier}
import org.apache.paimon.fs.Path
import org.apache.paimon.schema.SchemaChange
import org.apache.paimon.spark.{PaimonScan, PaimonSparkTestBase}
import org.apache.paimon.spark.read.PaimonScanMerging
import org.apache.paimon.table.FileStoreTable
import org.apache.paimon.types.{DataType, DataTypes}

import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.expressions.{EqualTo, ScalarSubquery}
import org.apache.spark.sql.catalyst.plans.logical.{DeleteFromTable, Project}
import org.apache.spark.sql.connector.catalog.{Identifier, TableCapability, TableCatalog}
import org.apache.spark.sql.execution.{FileSourceScanExec, SparkPlan}
import org.apache.spark.sql.execution.datasources.v2.{BatchScanExec, DataSourceV2Relation, DataSourceV2ScanRelation}
import org.apache.spark.sql.internal.SQLConf

import java.io.File
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Paths}
import java.nio.file.attribute.FileTime
import java.util.Collections

/** On Spark 4.3, scalar subqueries over Paimon tables are merged by Spark's `MergeSubplans`. */
class Spark43ScanMergingTest extends PaimonSparkTestBase {

  /** Scan nodes in the executed plan; a reused subquery is a leaf and is not counted. */
  private def scanNodes(sqlText: String): Seq[SparkPlan] = {
    var nodes: Seq[SparkPlan] = Seq.empty
    withSparkSQLConf("spark.sql.adaptive.enabled" -> "false") {
      nodes = sql(sqlText).queryExecution.executedPlan.collectWithSubqueries {
        case s: BatchScanExec => s
        case s: FileSourceScanExec => s
      }
    }
    nodes
  }

  private def scanCount(sqlText: String): Int = scanNodes(sqlText).size

  /**
   * Distinct scans in the optimized plan, where no splits are planned yet. A merged subquery is not
   * yet reused there, so its scans are identical.
   */
  private def optimizedScanCount(sqlText: String): Int =
    sql(sqlText).queryExecution.optimizedPlan
      .collectWithSubqueries { case s: DataSourceV2ScanRelation => s.output.map(_.name) }
      .distinct
      .size

  private def capabilities(tableName: String): java.util.Set[TableCapability] =
    spark.sessionState.catalogManager.currentCatalog
      .asInstanceOf[TableCatalog]
      .loadTable(Identifier.of(Array(dbName0), tableName))
      .capabilities()

  test("data tables declare SCAN_MERGING and system tables do not") {
    withTable("T") {
      sql("CREATE TABLE T (a INT)")
      assert(capabilities("T").contains(TableCapability.SCAN_MERGING))
      Seq("T$snapshots", "T$ro", "T$audit_log").foreach {
        systemTable => assert(!capabilities(systemTable).contains(TableCapability.SCAN_MERGING))
      }
    }
  }

  test("tables with query auth do not declare SCAN_MERGING") {
    withTable("T", "A") {
      sql("CREATE TABLE T (a INT)")
      withSparkSQLConf("spark.paimon.query-auth.enabled" -> "true") {
        assert(!capabilities("T").contains(TableCapability.SCAN_MERGING))
      }
      sql("CREATE TABLE A (a INT) TBLPROPERTIES ('query-auth.enabled' = 'true')")
      assert(!capabilities("A").contains(TableCapability.SCAN_MERGING))
    }
  }

  test("tables whose rows can depend on the columns read do not declare SCAN_MERGING") {
    Seq(
      "'csv.mode' = 'dropmalformed'",
      "'mode' = 'dropmalformed'",
      "'csv.mode' = 'failfast'",
      "'scan.ignore-corrupt-files' = 'true'",
      "'scan.ignore-lost-files' = 'true'",
      "'json.ignore-parse-errors' = 'true'",
      // A boolean that does not parse withholds the capability; the read reports it.
      "'scan.ignore-corrupt-files' = 'yes'"
    ).foreach {
      property =>
        withTable("T") {
          sql(s"CREATE TABLE T (a INT) TBLPROPERTIES ($property)")
          assert(!capabilities("T").contains(TableCapability.SCAN_MERGING), property)
        }
    }
    withTable("T") {
      sql("CREATE TABLE T (a INT) TBLPROPERTIES ('file.format' = 'csv', 'csv.mode' = 'permissive')")
      assert(capabilities("T").contains(TableCapability.SCAN_MERGING))
      withSparkSQLConf("spark.paimon.csv.mode" -> "dropmalformed") {
        assert(!capabilities("T").contains(TableCapability.SCAN_MERGING))
      }
    }
    // `mode` is also read as the CSV mode, but a parquet table may use it for something else.
    withTable("T") {
      sql("CREATE TABLE T (a INT) TBLPROPERTIES ('mode' = 'append')")
      assert(capabilities("T").contains(TableCapability.SCAN_MERGING))
    }
  }

  test("tables declare SCAN_MERGING only when the statement options can reach them") {
    withTable("T") {
      sql("CREATE TABLE T (a INT)")
      val table = spark.sessionState.catalogManager.currentCatalog
        .asInstanceOf[TableCatalog]
        .loadTable(Identifier.of(Array(dbName0), "T"))
      assert(table.capabilities().contains(TableCapability.SCAN_MERGING))
      // A session without Paimon's extensions does not run the rule that applies them.
      SQLConf.withExistingConf(new SQLConf) {
        assert(!table.capabilities().contains(TableCapability.SCAN_MERGING))
      }
      withSparkSQLConf(
        SQLConf.OPTIMIZER_EXCLUDED_RULES.key -> PaimonScanMerging.getClass.getName.stripSuffix(
          "$")) {
        assert(!table.capabilities().contains(TableCapability.SCAN_MERGING))
      }
    }
  }

  test("a fallback branch whose rows can depend on the columns read withholds SCAN_MERGING") {
    Seq(
      "'query-auth.enabled' = 'true'",
      "'csv.mode' = 'dropmalformed'",
      "'csv.mode' = 'failfast'",
      "'scan.ignore-corrupt-files' = 'true'",
      "'scan.ignore-lost-files' = 'true'",
      "'json.ignore-parse-errors' = 'true'"
    ).foreach {
      property =>
        withTable("T") {
          sql("CREATE TABLE T (id INT, p INT) PARTITIONED BY (p)")
          sql("CALL sys.create_branch('test.T', 'fallback')")
          sql("ALTER TABLE T SET TBLPROPERTIES ('scan.fallback-branch' = 'fallback')")
          assert(capabilities("T").contains(TableCapability.SCAN_MERGING))
          sql(s"ALTER TABLE `T$$branch_fallback` SET TBLPROPERTIES ($property)")
          assert(!capabilities("T").contains(TableCapability.SCAN_MERGING), property)
        }
    }
  }

  test("the rule leaves the target of a DELETE alone") {
    withTable("T") {
      sql("CREATE TABLE T (a INT)")
      val relation = spark.read
        .option("scan.ignore-lost-files", "true")
        .table("T")
        .queryExecution
        .analyzed
        .collectFirst { case r: DataSourceV2Relation => r }
        .get
      val source = relation.newInstance()
      val delete = DeleteFromTable(
        relation,
        EqualTo(relation.output.head, ScalarSubquery(Project(source.output, source))))
      val processed = PaimonScanMerging(delete).asInstanceOf[DeleteFromTable]
      assert(processed.table eq relation)
      assert(
        !processed.collectWithSubqueries { case r: DataSourceV2Relation => r }.exists(_ eq source))

      val read = PaimonScanMerging(Project(relation.output, relation))
      assert(!read.collectFirst { case r: DataSourceV2Relation => r }.get.eq(relation))
    }
  }

  test("merge Paimon subqueries that read different columns") {
    withTable("T") {
      sql("CREATE TABLE T (a INT, b DOUBLE, c STRING)")
      sql("INSERT INTO T VALUES (1, 11.1, 'x1'), (2, 22.2, 'x2'), (3, 33.3, 'x3')")
      val query = "SELECT (SELECT SUM(a) FROM T), (SELECT AVG(b) FROM T)"
      checkAnswer(sql(query), Row(6L, 22.2))
      assert(scanCount(query) == 1)
    }
  }

  test("merge Paimon subqueries when only one has a data filter") {
    withTable("T") {
      sql("CREATE TABLE T (x BIGINT, y BIGINT)")
      // The x ranges of the two writes do not overlap, so a scan that pushed `x > 6` would skip
      // the files of the first one.
      sql("INSERT INTO T SELECT id, id * 10 FROM range(5)")
      sql("INSERT INTO T SELECT id, id * 10 FROM range(5, 10)")
      val query = "SELECT (SELECT sum(x) FROM T), (SELECT sum(y) FROM T WHERE x > 6)"
      checkAnswer(sql(query), Row(45L, 240L))
      assert(scanCount(query) == 1)
    }
  }

  test("do not merge Paimon subqueries when only one has a partition filter") {
    withTable("T") {
      sql("CREATE TABLE T (x BIGINT, p INT) PARTITIONED BY (p)")
      sql("INSERT INTO T SELECT id, CAST(id % 2 AS INT) FROM range(10)")
      val query = "SELECT (SELECT sum(x) FROM T), (SELECT sum(x) FROM T WHERE p = 1)"
      checkAnswer(sql(query), Row(45L, 25L))
      assert(scanCount(query) == 2)
    }
  }

  test("merged scans of a primary-key table see updates and deletes") {
    withTable("T") {
      sql(
        "CREATE TABLE T (id INT, x BIGINT, y BIGINT) " +
          "TBLPROPERTIES ('primary-key' = 'id', 'deletion-vectors.enabled' = 'true')")
      sql("INSERT INTO T SELECT CAST(id AS INT), id, id * 10 FROM range(10)")
      sql("INSERT INTO T VALUES (1, 100, 1000)")
      sql("DELETE FROM T WHERE id = 2")
      val query =
        "SELECT (SELECT sum(x) FROM T WHERE id > 0), (SELECT sum(y) FROM T WHERE id > 0)"
      checkAnswer(sql(query), Row(142L, 1420L))
      assert(scanCount(query) == 1)
    }
  }

  test("merged scans keep the bucket filter") {
    withTable("T") {
      sql("CREATE TABLE T (id INT, x BIGINT) TBLPROPERTIES ('bucket' = '4', 'bucket-key' = 'id')")
      sql("INSERT INTO T SELECT CAST(id AS INT), id FROM range(20)")
      val bucketSum = sql("SELECT sum(id) FROM T WHERE __paimon_bucket = 1").head().getLong(0)
      assert(bucketSum > 0 && bucketSum < 190)
      val query = "SELECT (SELECT sum(id) FROM T WHERE __paimon_bucket = 1), " +
        "(SELECT sum(x) FROM T WHERE __paimon_bucket = 1)"
      checkAnswer(sql(query), Row(bucketSum, bucketSum))
      val scans = scanNodes(query)
      assert(scans.size == 1)
      // The filter is also evaluated above the scan, so the rows would not show it was dropped.
      val scan = scans.head.asInstanceOf[BatchScanExec].scan.asInstanceOf[PaimonScan]
      assert(scan.pushedBucketFilters.nonEmpty)
    }
  }

  test("scans with different case-sensitive statement options stay separate") {
    withTable("T") {
      withTempView("bucket_opts", "uppercase_opts") {
        sql("CREATE TABLE T (id INT, x BIGINT) TBLPROPERTIES ('bucket' = '4', 'bucket-key' = 'id')")
        sql("INSERT INTO T SELECT CAST(id AS INT), id FROM range(20)")
        sql("SELECT * FROM T WITH ('scan.bucket' = '1')").createOrReplaceTempView("bucket_opts")
        sql("SELECT * FROM T WITH ('SCAN.BUCKET' = '1')").createOrReplaceTempView("uppercase_opts")

        val bucketSum = sql("SELECT sum(id) FROM bucket_opts").head().getLong(0)
        val allRowsSum = sql("SELECT sum(x) FROM uppercase_opts").head().getLong(0)
        assert(bucketSum > 0 && bucketSum < allRowsSum)
        assert(allRowsSum == 190L)

        val query =
          "SELECT (SELECT sum(id) FROM bucket_opts), (SELECT sum(x) FROM uppercase_opts)"
        checkAnswer(sql(query), Row(bucketSum, allRowsSum))
        assert(scanCount(query) == 2)

        val reversed =
          "SELECT (SELECT sum(x) FROM uppercase_opts), (SELECT sum(id) FROM bucket_opts)"
        checkAnswer(sql(reversed), Row(allRowsSum, bucketSum))
        assert(scanCount(reversed) == 2)

        val sameOptions =
          "SELECT (SELECT sum(id) FROM uppercase_opts), (SELECT sum(x) FROM uppercase_opts)"
        checkAnswer(sql(sameOptions), Row(allRowsSum, allRowsSum))
        assert(scanCount(sameOptions) == 1)
      }
    }
  }

  test("merge non-Paimon subqueries that have different filters") {
    withTempDir {
      dir =>
        spark
          .range(10)
          .selectExpr("id AS x", "id * 10 AS y")
          .write
          .mode("overwrite")
          .parquet(dir.getCanonicalPath)
        withTempView("pq") {
          spark.read.parquet(dir.getCanonicalPath).createOrReplaceTempView("pq")
          val query = "SELECT (SELECT count(*) FROM pq), (SELECT sum(x) FROM pq), " +
            "(SELECT sum(y) FROM pq WHERE x > 3)"
          checkAnswer(sql(query), Row(10L, 45L, 390L))
          assert(scanCount(query) == 1)
        }
    }
  }

  test("do not merge CSV reads whose rows depend on the columns read") {
    withTempDir {
      dir =>
        Files.write(
          new File(dir, "data.csv").toPath,
          "0,0\n1,10\n2,BAD\n3,30\n4,40".getBytes(StandardCharsets.UTF_8))
        withTempView("csv") {
          spark.read
            .schema("a LONG, b LONG")
            .option("mode", "DROPMALFORMED")
            .csv(dir.getCanonicalPath)
            .createOrReplaceTempView("csv")
          // A read of `a` alone does not parse `b`, so it keeps the row whose `b` is malformed.
          checkAnswer(
            sql("SELECT (SELECT sum(a) FROM csv), (SELECT sum(b) FROM csv)"),
            Row(10L, 80L))
        }
    }
  }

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
    val query =
      s"SELECT (SELECT sum(a) FROM $relation), (SELECT sum(b) FROM $relation WHERE b >= 0)"
    checkAnswer(sql(query), separate)
    assert(scanCount(query) == 2)
  }

  test("merge Paimon CSV scans that keep malformed rows") {
    withTable("T") {
      createCsvTableWithMalformedB()
      // In the default permissive mode a malformed field is read as NULL and its row is kept.
      val query = "SELECT (SELECT sum(a) FROM T), (SELECT sum(b) FROM T WHERE b >= 0)"
      checkAnswer(sql(query), Row(10L, 80L))
      assert(scanCount(query) == 1)
    }
  }

  test("do not merge Paimon CSV scans that drop malformed rows") {
    withTable("T") {
      createCsvTableWithMalformedB()
      sql("ALTER TABLE T SET TBLPROPERTIES ('csv.mode' = 'dropmalformed')")
      checkScansStayApart("T", separate = Row(10L, 80L), merged = Row(8L, 80L))
    }
  }

  test("do not merge Paimon CSV scans when the statement sets the CSV mode") {
    withTable("T") {
      createCsvTableWithMalformedB()
      checkScansStayApart(
        "T WITH ('csv.mode' = 'dropmalformed')",
        separate = Row(10L, 80L),
        merged = Row(8L, 80L))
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

  test("do not merge failfast CSV scans when one skips the file of a malformed field") {
    withTable("T") {
      sql(
        "CREATE TABLE T (a BIGINT, b BIGINT) TBLPROPERTIES ('file.format' = 'csv', " +
          "'file.compression' = 'none', 'file-index.bloom-filter.columns' = 'a', " +
          "'csv.null-literal' = 'BAD')")
      sql("INSERT INTO T VALUES (0, NULL)")
      sql("INSERT INTO T VALUES (10, 100)")
      assert(sql("SELECT * FROM `T$files`").count() == 2)
      sql("ALTER TABLE T UNSET TBLPROPERTIES ('csv.null-literal')")
      sql("ALTER TABLE T SET TBLPROPERTIES ('csv.mode' = 'failfast')")
      // `a = 10` skips the first file, so neither subquery reads its malformed `b`.
      val query = "SELECT (SELECT sum(a) FROM T), (SELECT sum(b) FROM T WHERE a = 10)"
      checkAnswer(sql(query), Row(10L, 100L))
      assert(scanCount(query) == 2)
    }
  }

  private def updateColumnType(table: String, field: Array[String], newType: DataType): Unit =
    paimonCatalog.alterTable(
      PaimonIdentifier.create(dbName0, table),
      SchemaChange.updateColumnType(field, newType, false),
      false)

  test("do not merge scans after a type change whose cast fails on an old value") {
    withTable("T") {
      sql("CREATE TABLE T (a BIGINT, b STRING)")
      sql("INSERT INTO T VALUES (0, 'x')")
      sql("INSERT INTO T VALUES (10, '100')")
      updateColumnType("T", Array("b"), DataTypes.BIGINT())
      sql("REFRESH TABLE T")
      // `a = 10` skips the first file, so neither subquery casts its `b`.
      val query = "SELECT (SELECT sum(a) FROM T), (SELECT sum(b) FROM T WHERE a = 10)"
      checkAnswer(sql(query), Row(10L, 100L))
      assert(scanCount(query) == 2)
      assert(!capabilities("T").contains(TableCapability.SCAN_MERGING))
    }
  }

  test("do not merge scans after a nested type change whose cast fails on an old value") {
    withTable("T") {
      sql("CREATE TABLE T (a BIGINT, s STRUCT<b: STRING>)")
      sql("INSERT INTO T VALUES (0, named_struct('b', 'x'))")
      sql("INSERT INTO T VALUES (10, named_struct('b', '100'))")
      updateColumnType("T", Array("s", "b"), DataTypes.BIGINT())
      sql("REFRESH TABLE T")
      val query = "SELECT (SELECT sum(a) FROM T), (SELECT sum(s.b) FROM T WHERE a = 10)"
      checkAnswer(sql(query), Row(10L, 100L))
      assert(scanCount(query) == 2)
    }
  }

  test("merge scans after a type change whose cast cannot fail") {
    withTable("T") {
      sql("CREATE TABLE T (a BIGINT, b INT)")
      sql("INSERT INTO T VALUES (0, 1)")
      sql("INSERT INTO T VALUES (10, 100)")
      sql("ALTER TABLE T ALTER COLUMN b TYPE BIGINT")
      val query = "SELECT (SELECT sum(a) FROM T), (SELECT sum(b) FROM T WHERE a = 10)"
      checkAnswer(sql(query), Row(10L, 100L))
      assert(scanCount(query) == 1)
    }
  }

  /**
   * Creates one table per case with `columns`, changes the type of `field` to `to`, and returns the
   * names of the cases whose capability is not `declared`.
   */
  private def wronglyDeclared(
      cases: Seq[(String, String, Array[String], DataType, Boolean)]): Seq[String] = {
    val names = cases.indices.map(i => s"T$i")
    var wrong: Seq[String] = Seq.empty
    withTable(names: _*) {
      wrong = cases
        .zip(names)
        .filterNot {
          case ((_, columns, field, to, declared), name) =>
            sql(s"CREATE TABLE $name (a BIGINT, $columns)")
            updateColumnType(name, field, to)
            capabilities(name).contains(TableCapability.SCAN_MERGING) == declared
        }
        .map(_._1._1)
    }
    wrong
  }

  test("type changes declare SCAN_MERGING only when no cast of an old value can fail") {
    val cases = Seq(
      (DataTypes.INT(), DataTypes.BIGINT(), true),
      (DataTypes.FLOAT(), DataTypes.DOUBLE(), true),
      (DataTypes.STRING(), DataTypes.VARCHAR(1), true),
      (DataTypes.STRING(), DataTypes.BIGINT(), false),
      // `BigDecimal.valueOf` rejects NaN and infinities.
      (DataTypes.DOUBLE(), DataTypes.DECIMAL(10, 2), false)
    ).map {
      case (from, to, declared) =>
        (s"$from -> $to", s"b ${from.asSQLString()}", Array("b"), to: DataType, declared)
    }
    val wrong = wronglyDeclared(cases)
    assert(wrong.isEmpty, wrong)
  }

  test("nested type changes are checked down to the changed field") {
    val cases = Seq(
      ("STRUCT<x: INT>", "x", true),
      ("STRUCT<x: STRING>", "x", false),
      ("ARRAY<INT>", "element", true),
      ("ARRAY<STRING>", "element", false),
      ("MAP<INT, INT>", "value", true),
      ("MAP<INT, STRING>", "value", false)
    ).map {
      case (columnType, nested, declared) =>
        (columnType, s"c $columnType", Array("c", nested), DataTypes.BIGINT(): DataType, declared)
    }
    val wrong = wronglyDeclared(cases)
    assert(wrong.isEmpty, wrong)
  }

  test("a type change in a fallback branch whose cast can fail withholds SCAN_MERGING") {
    withTable("T") {
      sql("CREATE TABLE T (id INT, b BIGINT, p INT) PARTITIONED BY (p)")
      sql("CALL sys.create_branch('test.T', 'fallback')")
      sql("ALTER TABLE T SET TBLPROPERTIES ('scan.fallback-branch' = 'fallback')")
      assert(capabilities("T").contains(TableCapability.SCAN_MERGING))
      // The branch ends with the types of the main branch, as a fallback read requires, but a file
      // written while `b` was a STRING may hold a value that is not a number.
      val branch = new PaimonIdentifier(dbName0, "T", "fallback")
      Seq(DataTypes.STRING(), DataTypes.BIGINT()).foreach {
        newType =>
          paimonCatalog.alterTable(branch, SchemaChange.updateColumnType("b", newType), false)
      }
      assert(!capabilities("T").contains(TableCapability.SCAN_MERGING))
    }
  }

  private def declares(table: FileStoreTable): Boolean =
    PaimonScanMerging.capabilities(table).nonEmpty

  test("the schema history check is cached per schema state, but not when it fails") {
    withTable("T") {
      sql("CREATE TABLE T (a INT, b INT)")
      sql("ALTER TABLE T ALTER COLUMN b TYPE BIGINT")
      def newInstance(): FileStoreTable =
        loadTable("T").copy(Collections.singletonMap("read.batch-size", "16"))
      val table = newInstance()
      val schema0 = Paths.get(new Path(table.location(), "schema/schema-0").toUri.getPath)
      val content = Files.readAllBytes(schema0)
      // Age schema-0 past the racy-mtime window so the cache stores the positive check.
      val time = FileTime.fromMillis(Files.getLastModifiedTime(schema0).toMillis - 5000L)
      Files.setLastModifiedTime(schema0, time)
      // A broken schema file left behind aborts the suite, so each step restores it.
      def restore(): Unit = {
        Files.write(schema0, content)
        Files.setLastModifiedTime(schema0, time)
      }
      // Unreadable content of the same length and given mtime.
      def garble(mtime: FileTime = time): Unit = {
        Files.write(schema0, Array.fill(content.length)(' '.toByte))
        Files.setLastModifiedTime(schema0, mtime)
      }
      garble()
      try assert(!declares(table))
      finally restore()
      assert(declares(table))
      // A copy reuses the result without reading schema-0.
      garble()
      try assert(declares(newInstance()))
      finally restore()
      // Changing the earlier schema's length (with the same aged mtime) invalidates the cache key.
      Files.write(schema0, "{".getBytes(StandardCharsets.UTF_8))
      Files.setLastModifiedTime(schema0, time)
      try assert(!declares(table))
      finally restore()
      // Changing the earlier schema's aged mtime (with the same length) also invalidates the key.
      garble(FileTime.fromMillis(time.toMillis - 1000L))
      try assert(!declares(table))
      finally restore()
      // A fresh schema-0 mtime inside the racy window is not cached even for the same table.
      val fresh = FileTime.fromMillis(System.currentTimeMillis())
      Files.setLastModifiedTime(schema0, fresh)
      try {
        assert(declares(table))
        garble(fresh)
        assert(!declares(newInstance()))
      } finally restore()
    }
  }

  test("a table recreated with the same schema ids does not reuse the result of the dropped one") {
    def createWithTypeChange(from: String): Unit = {
      sql(s"CREATE TABLE T (a BIGINT, b $from)")
      updateColumnType("T", Array("b"), DataTypes.BIGINT())
    }
    withTable("T") {
      createWithTypeChange("INT")
      assert(declares(loadTable("T")))
    }
    withTable("T") {
      createWithTypeChange("STRING")
      assert(!declares(loadTable("T")))
    }
  }

  Seq(("same-second live mtimes", 0L), ("pinned aged mtimes", 5000L)).foreach {
    case (label, backdateMs) =>
      test(s"recreating a table with same-length schemas and $label does not reuse stale cache") {
        def schemaPaths(table: FileStoreTable): Seq[java.nio.file.Path] =
          Seq(0, 1).map(
            i => Paths.get(new Path(table.location(), s"schema/schema-$i").toUri.getPath))

        val roundedSecondMs = (System.currentTimeMillis() / 1000L) * 1000L - backdateMs
        val sharedMtime = FileTime.fromMillis(roundedSecondMs)

        var gen1Sizes: Seq[Long] = Seq.empty
        withTable("T") {
          sql("CREATE TABLE T (a BIGINT, b BIGINT)")
          updateColumnType("T", Array("b"), DataTypes.DOUBLE())
          val paths = schemaPaths(loadTable("T"))
          paths.foreach(Files.setLastModifiedTime(_, sharedMtime))
          gen1Sizes = paths.map(Files.size)
          assert(declares(loadTable("T")))
        }

        // Wait 2ms so Gen 2's persisted schema creation timeMillis differs on aged-mtime mode.
        if (backdateMs > 0L) {
          Thread.sleep(2L)
        }

        withTable("T") {
          sql("CREATE TABLE T (a BIGINT, b STRING)")
          sql("INSERT INTO T VALUES (0, 'x')")
          sql("INSERT INTO T VALUES (10, '100')")
          updateColumnType("T", Array("b"), DataTypes.DOUBLE())
          val paths = schemaPaths(loadTable("T"))
          paths.foreach(Files.setLastModifiedTime(_, sharedMtime))
          assert(paths.map(Files.size) == gen1Sizes)
          sql("REFRESH TABLE T")

          assert(!declares(loadTable("T")))
          val query = "SELECT (SELECT sum(a) FROM T), (SELECT sum(b) FROM T WHERE a = 10)"
          assert(scanCount(query) == 2)
          checkAnswer(sql(query), Row(10L, 100.0))
        }
      }
  }

  test("do not merge scans when a fallback branch has a nullable column for NOT NULL main column") {
    withTable("T") {
      sql("CREATE TABLE T (id INT, b BIGINT NOT NULL, p INT) PARTITIONED BY (p)")
      sql("CALL sys.create_branch('test.T', 'fallback')")
      sql("ALTER TABLE `T$branch_fallback` ALTER COLUMN b DROP NOT NULL")
      sql("INSERT INTO `T$branch_fallback` VALUES (0, NULL, 0)")
      sql("INSERT INTO T VALUES (10, 100, 1)")
      sql("ALTER TABLE T SET TBLPROPERTIES ('scan.fallback-branch' = 'fallback')")

      assert(!capabilities("T").contains(TableCapability.SCAN_MERGING))
      val query = "SELECT (SELECT sum(id) FROM T), (SELECT sum(b) FROM T WHERE id = 10)"
      assert(scanCount(query) == 2)
      checkAnswer(sql(query), Row(10L, 100L))
    }
  }

  test("do not merge scans with statement-level time travel to a schema with NOT NULL addition") {
    withTable("T") {
      sql(
        "CREATE TABLE T (a BIGINT) " +
          "TBLPROPERTIES ('alter-column-null-to-not-null.disabled' = 'false')")
      sql("INSERT INTO T VALUES (0)")
      val manager = loadTable("T").schemaManager()
      manager.commitChanges(
        SchemaChange.addColumn("b", DataTypes.BIGINT()),
        SchemaChange.updateColumnNullability("b", false))
      sql("REFRESH TABLE T")
      sql("INSERT INTO T VALUES (10, 1)")
      paimonCatalog.alterTable(
        PaimonIdentifier.create(dbName0, "T"),
        SchemaChange.updateColumnNullability("b", true),
        false)
      sql("REFRESH TABLE T")
      assert(capabilities("T").contains(TableCapability.SCAN_MERGING))

      val query =
        "SELECT (SELECT sum(a) FROM T WITH ('scan.snapshot-id' = '2')), " +
          "(SELECT sum(b) FROM T WITH ('scan.snapshot-id' = '2') WHERE a = 10)"
      assert(scanCount(query) == 2)
      checkAnswer(sql(query), Row(10L, 1L))
    }
  }

  test("do not merge scans with a statement-level branch option") {
    withTable("T") {
      sql("CREATE TABLE T (a BIGINT, b BIGINT)")
      sql("CALL sys.create_branch('test.T', 'b1')")
      val branchId = new PaimonIdentifier(dbName0, "T", "b1")
      paimonCatalog.alterTable(
        branchId,
        SchemaChange.updateColumnType("b", DataTypes.STRING()),
        false)
      sql("INSERT INTO `T$branch_b1` VALUES (0, 'x')")
      sql("INSERT INTO `T$branch_b1` VALUES (10, '100')")
      paimonCatalog.alterTable(
        branchId,
        SchemaChange.updateColumnType("b", DataTypes.BIGINT()),
        false)
      assert(capabilities("T").contains(TableCapability.SCAN_MERGING))

      val query =
        "SELECT (SELECT sum(a) FROM T WITH ('branch' = 'b1')), " +
          "(SELECT sum(b) FROM T WITH ('branch' = 'b1') WHERE a = 10)"
      assert(scanCount(query) == 2)
      checkAnswer(sql(query), Row(10L, 100L))
    }
  }

  test("a table loaded before a type change whose cast can fail withholds SCAN_MERGING") {
    withTable("T") {
      sql("CREATE TABLE T (a BIGINT, b BIGINT)")
      sql("INSERT INTO T VALUES (0, 1)")
      val loaded = loadTable("T")
      assert(declares(loaded))
      // Files written after this change can hold a STRING that `loaded` reads as a BIGINT.
      updateColumnType("T", Array("b"), DataTypes.STRING())
      assert(!declares(loaded))
    }
  }

  test("type changes that can make a value null or have no cast rule withhold SCAN_MERGING") {
    val cases = Seq(
      ("INT NOT NULL", DataTypes.DECIMAL(12, 2).notNull(), true),
      // INT needs 10 digits before the point; a value that does not fit is read as null.
      ("INT NOT NULL", DataTypes.DECIMAL(5, 2).notNull(), false),
      ("INT", DataTypes.DECIMAL(5, 2), true),
      ("DECIMAL(10, 2) NOT NULL", DataTypes.DECIMAL(12, 4).notNull(), true),
      ("DECIMAL(10, 2) NOT NULL", DataTypes.DECIMAL(10, 4).notNull(), false)
    ).map {
      case (from, to, declared) =>
        (s"$from -> $to", s"b $from", Array("b"), to: DataType, declared)
    }
    val wrong = wronglyDeclared(cases)
    assert(wrong.isEmpty, wrong)
  }

  test("do not merge scans after an added column is made NOT NULL") {
    withTable("T") {
      sql(
        "CREATE TABLE T (a BIGINT) " +
          "TBLPROPERTIES ('alter-column-null-to-not-null.disabled' = 'false')")
      sql("INSERT INTO T VALUES (0)")
      sql("ALTER TABLE T ADD COLUMN b BIGINT")
      sql("INSERT INTO T VALUES (10, 1)")
      assert(declares(loadTable("T")))
      // As Flink's `ALTER TABLE T MODIFY b BIGINT NOT NULL` does.
      paimonCatalog.alterTable(
        PaimonIdentifier.create(dbName0, "T"),
        SchemaChange.updateColumnNullability("b", false),
        false)
      sql("REFRESH TABLE T")
      assert(!declares(loadTable("T")))
      // Reading `b` from the file written before it was added fails.
      val query = "SELECT (SELECT sum(a) FROM T), (SELECT sum(b) FROM T WHERE a = 10)"
      assert(scanCount(query) == 2)
      checkAnswer(sql(query), Row(10L, 1L))
    }
  }

  Seq(false, true).foreach {
    nested =>
      val column = if (nested) "s.b" else "b"
      test(s"do not merge scans when $column is added as NOT NULL in a single schema change") {
        withTable("T") {
          val columns = if (nested) "a BIGINT, s STRUCT<x: INT>" else "a BIGINT"
          sql(
            s"CREATE TABLE T ($columns) " +
              "TBLPROPERTIES ('alter-column-null-to-not-null.disabled' = 'false')")
          val oldRow = if (nested) "(0, named_struct('x', 0))" else "(0)"
          sql(s"INSERT INTO T VALUES $oldRow")

          val field = column.split("\\.")
          val manager = loadTable("T").schemaManager()
          manager.commitChanges(
            SchemaChange.addColumn(field, DataTypes.BIGINT(), null, null),
            SchemaChange.updateColumnNullability(field, false))
          sql("REFRESH TABLE T")
          val newRow =
            if (nested) "(10, named_struct('x', 0, 'b', CAST(1 AS BIGINT)))" else "(10, 1)"
          sql(s"INSERT INTO T VALUES $newRow")

          val query = s"SELECT (SELECT sum(a) FROM T), (SELECT sum($column) FROM T WHERE a = 10)"
          assert(!declares(loadTable("T")))
          assert(scanCount(query) == 2)
          checkAnswer(sql(query), Row(10L, 1L))
        }
      }
  }

  test("merge Data Evolution scans after a partial-column update only with safe options") {
    withTable("T") {
      sql(
        "CREATE TABLE T (id INT, a INT, b INT) TBLPROPERTIES (" +
          "'bucket' = '-1', 'row-tracking.enabled' = 'true', 'data-evolution.enabled' = 'true')")
      sql("INSERT INTO T VALUES (1, 10, 100), (2, 20, 200)")
      sql(
        "MERGE INTO T t USING (SELECT 1 AS id, 300 AS b) s ON t.id = s.id " +
          "WHEN MATCHED THEN UPDATE SET t.b = s.b")

      Seq("" -> 1, "WITH ('scan.ignore-lost-files' = 'true')" -> 2).foreach {
        case (options, count) =>
          val query = s"SELECT (SELECT sum(a) FROM T $options), (SELECT sum(b) FROM T $options)"
          assert(scanCount(query) == count)
          checkAnswer(sql(query), Row(30L, 500L))
      }
    }
  }

  test("statement options that change the rows read withhold SCAN_MERGING") {
    withTable("T") {
      sql("CREATE TABLE T (a INT, b INT)")
      sql("INSERT INTO T VALUES (1, 10)")
      // The filesystem catalog cannot plan a query-auth scan, so count scans before planning.
      def scanCountWith(options: String): Int = optimizedScanCount(
        s"SELECT (SELECT sum(a) FROM T $options), (SELECT sum(b) FROM T $options)")
      assert(scanCountWith("") == 1)
      assert(scanCountWith("WITH ('read.batch-size' = '16')") == 1)
      assert(scanCountWith("WITH ('scan.ignore-lost-files' = 'false')") == 1)
      Seq(
        "'query-auth.enabled' = 'true'",
        "'csv.mode' = 'dropmalformed'",
        "'mode' = 'dropmalformed'",
        "'csv.mode' = 'failfast'",
        "'scan.ignore-corrupt-files' = 'true'",
        "'scan.ignore-lost-files' = 'true'",
        "'json.ignore-parse-errors' = 'true'"
      ).foreach(option => assert(scanCountWith(s"WITH ($option)") == 2, option))

      withTempView("ta", "tb") {
        Seq(Map.empty[String, String] -> 1, Map("scan.ignore-lost-files" -> "true") -> 2).foreach {
          case (options, scans) =>
            val reader = spark.read.options(options)
            reader.table("T").select("a").createOrReplaceTempView("ta")
            reader.table("T").select("b").createOrReplaceTempView("tb")
            val query = "SELECT (SELECT sum(a) FROM ta), (SELECT sum(b) FROM tb)"
            assert(optimizedScanCount(query) == scans, options)
        }
      }
    }
  }

  test("scalar subqueries over a non-deterministic CTE under a limit") {
    withTable("T") {
      sql("CREATE TABLE T (c1 STRING, c2 STRING)")
      sql("INSERT INTO T VALUES ('a', 'b'), ('c', 'd')")
      val df = sql("""
                     |WITH cte AS (
                     |  SELECT c1, c2, monotonically_increasing_id() AS id FROM T
                     |),
                     |agg1 AS (
                     |  SELECT c1, count(*) / (SELECT count(c1) FROM cte) AS r
                     |  FROM cte WHERE c1 IS NOT NULL GROUP BY c1
                     |),
                     |agg2 AS (
                     |  SELECT c2, count(*) / (SELECT count(c2) FROM cte) AS r
                     |  FROM cte WHERE c2 IS NOT NULL GROUP BY c2
                     |)
                     |SELECT b.c1, a1.r, a2.r FROM cte b
                     |LEFT JOIN agg1 a1 ON b.c1 = a1.c1
                     |LEFT JOIN agg2 a2 ON b.c2 = a2.c2
                     |""".stripMargin)
      // `Dataset.show()` also puts a limit above the plan.
      checkAnswer(df.limit(10), Seq(Row("a", 0.5, 0.5), Row("c", 0.5, 0.5)))
    }
  }

  test("a scalar subquery nested in another") {
    withTable("T") {
      sql("CREATE TABLE T (a INT, b INT)")
      sql("INSERT INTO T VALUES (1, 10), (2, 20), (3, 30)")
      checkAnswer(sql("SELECT (SELECT sum((SELECT sum(a) FROM T)) FROM T)"), Row(18L))
    }
  }

  test("subqueries that read different fields of one struct") {
    withTable("T") {
      sql("CREATE TABLE T (id INT, s STRUCT<a: INT, b: INT>)")
      sql(
        "INSERT INTO T VALUES (1, named_struct('a', 1, 'b', 100)), " +
          "(2, named_struct('a', 2, 'b', 200))")
      checkAnswer(sql("SELECT (SELECT sum(s.a) FROM T), (SELECT max(s.b) FROM T)"), Row(3L, 200))
    }
  }
}
