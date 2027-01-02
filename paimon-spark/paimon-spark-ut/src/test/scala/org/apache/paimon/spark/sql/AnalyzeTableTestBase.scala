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

import org.apache.paimon.data.Decimal
import org.apache.paimon.fs.{FileIO, Path}
import org.apache.paimon.spark.{PaimonBaseScan, PaimonSparkTestBase}
import org.apache.paimon.stats.{ColStats, Statistics => PaimonStats}
import org.apache.paimon.utils.DateTimeUtils

import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.plans.logical.{Filter, Project, Statistics}
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanHelper
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2ScanRelation
import org.apache.spark.sql.execution.joins.{BroadcastHashJoinExec, SortMergeJoinExec}
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Assertions

import java.util.UUID

abstract class AnalyzeTableTestBase extends PaimonSparkTestBase with AdaptiveSparkPlanHelper {

  test("Paimon analyze: analyze table only") {
    spark.sql(s"""
                 |CREATE TABLE T (id STRING, name STRING, i INT, l LONG)
                 |USING PAIMON
                 |TBLPROPERTIES ('primary-key'='id')
                 |""".stripMargin)

    spark.sql(s"INSERT INTO T VALUES ('1', 'a', 1, 1)")
    spark.sql(s"INSERT INTO T VALUES ('2', 'aaa', 1, 2)")

    spark.sql(s"ANALYZE TABLE T COMPUTE STATISTICS")

    val stats = loadTable("T").statistics().get()
    Assertions.assertEquals(2L, stats.mergedRecordCount().getAsLong)
    Assertions.assertTrue(stats.mergedRecordSize().isPresent)
    Assertions.assertTrue(stats.colStats().isEmpty)
  }

  test("Paimon analyze: mergedRecordSize should not truncate to zero") {
    spark.sql(s"""
                 |CREATE TABLE T (id STRING, name STRING)
                 |USING PAIMON
                 |TBLPROPERTIES ('primary-key'='id')
                 |""".stripMargin)

    spark.sql(s"INSERT INTO T VALUES ('1', 'a')")
    spark.sql(s"INSERT INTO T VALUES ('1', 'bb')")
    spark.sql(s"INSERT INTO T VALUES ('1', 'ccc')")

    spark.sql(s"ANALYZE TABLE T COMPUTE STATISTICS")

    val stats = loadTable("T").statistics().get()
    Assertions.assertEquals(1L, stats.mergedRecordCount().getAsLong)

    Assertions.assertTrue(stats.mergedRecordSize().isPresent)
    Assertions.assertTrue(stats.mergedRecordSize().getAsLong > 0)
  }

  test("Paimon analyze: test statistic system table") {
    spark.sql(s"""
                 |CREATE TABLE T (id STRING, name STRING, i INT, l LONG)
                 |USING PAIMON
                 |TBLPROPERTIES ('primary-key'='id')
                 |""".stripMargin)

    spark.sql(s"INSERT INTO T VALUES ('1', 'a', 1, 1)")
    spark.sql(s"INSERT INTO T VALUES ('2', 'aaa', 1, 2)")
    Assertions.assertEquals(0, spark.sql("select * from `T$statistics`").count())

    spark.sql(s"ANALYZE TABLE T COMPUTE STATISTICS")

    val df =
      spark.sql("select snapshot_id, schema_id, mergedRecordCount, colstat from `T$statistics`")
    Assertions.assertEquals(df.collect().size, 1)
    checkAnswer(
      spark.sql("SELECT snapshot_id, schema_id, mergedRecordCount, colstat from `T$statistics`"),
      Row(2, 0, 2, "{ }"))
  }

  test("Paimon analyze: test statistic system table with snapshot") {
    spark.sql(s"""
                 |CREATE TABLE T (id STRING, name STRING, i INT, l LONG)
                 |USING PAIMON
                 |TBLPROPERTIES ('primary-key'='id')
                 |""".stripMargin)

    spark.sql(s"INSERT INTO T VALUES ('1', 'a', 1, 1)")
    spark.sql(s"INSERT INTO T VALUES ('2', 'aaa', 1, 2)")
    Assertions.assertEquals(0, spark.sql("select * from `T$statistics`").count())

    spark.sql(s"ANALYZE TABLE T COMPUTE STATISTICS")

    withSparkSQLConf("spark.paimon.scan.timestamp-millis" -> System.currentTimeMillis.toString) {
      checkAnswer(
        sql("SELECT snapshot_id, schema_id, mergedRecordCount, colstat FROM `T$statistics`"),
        Row(2, 0, 2, "{ }"))
    }

    spark.sql(s"INSERT INTO T VALUES ('3', 'b', 2, 1)")
    spark.sql(s"INSERT INTO T VALUES ('4', 'bbb', 3, 2)")

    spark.sql(s"ANALYZE TABLE T COMPUTE STATISTICS")

    withSparkSQLConf("spark.paimon.scan.timestamp-millis" -> System.currentTimeMillis.toString) {
      checkAnswer(
        sql("SELECT snapshot_id, schema_id, mergedRecordCount, colstat FROM `T$statistics`"),
        Row(5, 0, 4, "{ }"))
    }
    // create tag
    checkAnswer(
      spark.sql("CALL paimon.sys.create_tag(table => 'test.T', tag => 'test_tag5', snapshot => 5)"),
      Row(true) :: Nil)

    checkAnswer(
      spark.sql("CALL paimon.sys.create_tag(table => 'test.T', tag => 'test_tag6', snapshot => 6)"),
      Row(true) :: Nil)

    withSparkSQLConf("spark.paimon.scan.tag-name" -> "test_tag5") {
      checkAnswer(
        sql("SELECT snapshot_id, schema_id, mergedRecordCount, colstat FROM `T$statistics`"),
        Row(2, 0, 2, "{ }"))
    }

    withSparkSQLConf("spark.paimon.scan.tag-name" -> "test_tag6") {
      checkAnswer(
        sql("SELECT snapshot_id, schema_id, mergedRecordCount, colstat FROM `T$statistics`"),
        Row(5, 0, 4, "{ }"))
    }

    withSparkSQLConf("spark.paimon.scan.snapshot-id" -> "3") {
      checkAnswer(
        sql("SELECT snapshot_id, schema_id, mergedRecordCount, colstat FROM `T$statistics`"),
        Row(2, 0, 2, "{ }"))
    }

    withSparkSQLConf("spark.paimon.scan.snapshot-id" -> "4") {
      checkAnswer(
        sql("SELECT snapshot_id, schema_id, mergedRecordCount, colstat FROM `T$statistics`"),
        Row(2, 0, 2, "{ }"))
    }

    withSparkSQLConf("spark.paimon.scan.snapshot-id" -> "6") {
      checkAnswer(
        sql("SELECT snapshot_id, schema_id, mergedRecordCount, colstat FROM `T$statistics`"),
        Row(5, 0, 4, "{ }"))
    }
  }

  test("Paimon analyze: analyze table without snapshot") {
    spark.sql(s"CREATE TABLE T (id STRING, name STRING)")
    spark.sql(s"ANALYZE TABLE T COMPUTE STATISTICS")
    spark.sql(s"ANALYZE TABLE T COMPUTE STATISTICS FOR ALL COLUMNS")
    Assertions.assertEquals(0, spark.sql("select * from `T$statistics`").count())
  }

  test("Paimon analyze: analyze no scan") {
    spark.sql(s"CREATE TABLE T (id STRING, name STRING)")
    assertThatThrownBy(() => spark.sql(s"ANALYZE TABLE T COMPUTE STATISTICS NOSCAN"))
      .hasMessageContaining("NOSCAN is ineffective with paimon")
  }

  test("Paimon analyze: analyze table partition") {
    spark.sql(s"CREATE TABLE T (id STRING, name STRING, pt STRING) PARTITIONED BY (id, pt) ")
    assertThatThrownBy(() => spark.sql(s"ANALYZE TABLE T PARTITION (pt = '1') COMPUTE STATISTICS"))
      .hasMessageContaining("Analyze table partition is not supported")
  }

  test("Paimon analyze: collect statistics for a newly added column") {
    spark.sql("CREATE TABLE T (id INT) USING PAIMON")
    spark.sql("INSERT INTO T VALUES (1), (2)")
    val dataSnapshot = loadTable("T").snapshotManager().latestSnapshot()

    spark.sql("ALTER TABLE T ADD COLUMNS (label INT)")
    spark.sql("ANALYZE TABLE T COMPUTE STATISTICS FOR COLUMNS label")

    val table = loadTable("T")
    val stats = table.statistics().get()
    Assertions.assertEquals(dataSnapshot.id(), stats.snapshotId())
    Assertions.assertEquals(table.schema().id(), stats.schemaId())
    val labelStats = stats.colStats().get("label")
    Assertions.assertEquals(2L, labelStats.nullCount().getAsLong)
    Assertions.assertFalse(labelStats.min().isPresent)
    Assertions.assertFalse(labelStats.max().isPresent)
  }

  test("Paimon analyze: analyze all supported cols") {
    spark.sql(
      s"""
         |CREATE TABLE T (id STRING, name STRING, byte_col BYTE, short_col SHORT, int_col INT, long_col LONG,
         |float_col FLOAT, double_col DOUBLE, decimal_col DECIMAL(10, 5), boolean_col BOOLEAN, date_col DATE,
         |timestamp_col TIMESTAMP, binary BINARY, char_col CHAR(20), varchar_col VARCHAR(20))
         |USING PAIMON
         |TBLPROPERTIES ('primary-key'='id')
         |""".stripMargin)

    spark.sql(
      s"INSERT INTO T VALUES ('1', 'a', 1, 1, 1, 1, 1.0, 1.0, 12.12345, true, cast('2020-01-01' as date), cast('2020-01-01 00:00:00' as timestamp), binary('example binary1'), 'a', 'a')")
    spark.sql(
      s"INSERT INTO T VALUES ('2', 'aaa', 1, null, 1, 1, 1.0, 1.0, 12.12345, true, cast('2020-01-02' as date), cast('2020-01-02 00:00:00' as timestamp), binary('example binary1'), 'aaa', 'aaa')")
    spark.sql(
      s"INSERT INTO T VALUES ('3', 'bbbb', 2, 1, 1, 1, 1.0, 1.0, 22.12345, true, cast('2020-01-02' as date), cast('2020-01-02 00:00:00' as timestamp), null, 'bbbb', 'bbbb')")
    spark.sql(
      s"INSERT INTO T VALUES ('4', 'bbbbbbbb', 2, 2, 2, 2, 2.0, 2.0, 22.12345, false, cast('2020-01-01' as date), cast('2020-01-01 00:00:00' as timestamp), binary('example binary2'), 'bbbbbbbb', 'bbbbbbbb')")

    spark.sql(s"ANALYZE TABLE T COMPUTE STATISTICS FOR ALL COLUMNS")

    var stats = loadTable("T").statistics().get()
    Assertions.assertEquals(4L, stats.mergedRecordCount().getAsLong)
    Assertions.assertTrue(stats.mergedRecordSize().isPresent)

    var colStats = stats.colStats()
    Assertions.assertEquals(ColStats.newColStats(0, 4, null, null, 0, 1, 1), colStats.get("id"))
    Assertions.assertEquals(ColStats.newColStats(1, 4, null, null, 0, 4, 8), colStats.get("name"))
    Assertions.assertEquals(
      ColStats.newColStats(2, 2, 1.toByte, 2.toByte, 0, 1, 1),
      colStats.get("byte_col"))
    Assertions.assertEquals(
      ColStats.newColStats(3, 2, 1.toShort, 2.toShort, 1, 2, 2),
      colStats.get("short_col"))
    Assertions.assertEquals(ColStats.newColStats(4, 2, 1, 2, 0, 4, 4), colStats.get("int_col"))
    Assertions.assertEquals(ColStats.newColStats(5, 2, 1L, 2L, 0, 8, 8), colStats.get("long_col"))
    Assertions.assertEquals(
      ColStats.newColStats(6, 2, 1.0f, 2.0f, 0, 4, 4),
      colStats.get("float_col"))
    Assertions.assertEquals(
      ColStats.newColStats(7, 2, 1.0d, 2.0d, 0, 8, 8),
      colStats.get("double_col"))
    Assertions.assertEquals(
      ColStats.newColStats(
        8,
        2,
        Decimal.fromBigDecimal(new java.math.BigDecimal("12.12345"), 10, 5),
        Decimal.fromBigDecimal(new java.math.BigDecimal("22.12345"), 10, 5),
        0,
        8,
        8),
      colStats.get("decimal_col")
    )
    Assertions.assertEquals(
      ColStats.newColStats(9, 2, false, true, 0, 1, 1),
      colStats.get("boolean_col"))
    Assertions.assertEquals(
      ColStats.newColStats(10, 2, 18262, 18263, 0, 4, 4),
      colStats.get("date_col"))
    Assertions.assertEquals(
      ColStats.newColStats(
        11,
        2,
        DateTimeUtils.parseTimestampData("2020-01-01 00:00:00", 0),
        DateTimeUtils.parseTimestampData("2020-01-02 00:00:00", 0),
        0,
        8,
        8),
      colStats.get("timestamp_col")
    )
    Assertions.assertEquals(
      ColStats.newColStats(12, 2, null, null, 1, 15, 15),
      colStats.get("binary"))
    Assertions.assertEquals(
      ColStats.newColStats(13, 4, null, null, 0, 20, 20),
      colStats.get("char_col"))
    Assertions.assertEquals(
      ColStats.newColStats(14, 4, null, null, 0, 4, 8),
      colStats.get("varchar_col"))

    spark.sql(
      s"INSERT INTO T VALUES ('5', 'bbbbbbbbbbbbbbbb', 3, 3, 3, 3, 3.0, 3.0, 32.12345, false, cast('2020-01-03' as date), cast('2020-01-03 00:00:00' as timestamp), binary('binary3'), 'bbbbbbbbbbbbbbbb', 'bbbbbbbbbbbbbbbb')")

    spark.sql(s"ANALYZE TABLE T COMPUTE STATISTICS FOR ALL COLUMNS")

    stats = loadTable("T").statistics().get()
    Assertions.assertEquals(5L, stats.mergedRecordCount().getAsLong)
    Assertions.assertTrue(stats.mergedRecordSize().isPresent)

    colStats = stats.colStats()
    Assertions.assertEquals(ColStats.newColStats(0, 5, null, null, 0, 1, 1), colStats.get("id"))
    Assertions.assertEquals(ColStats.newColStats(1, 5, null, null, 0, 7, 16), colStats.get("name"))
    Assertions.assertEquals(
      ColStats.newColStats(2, 3, 1.toByte, 3.toByte, 0, 1, 1),
      colStats.get("byte_col"))
    Assertions.assertEquals(
      ColStats.newColStats(3, 3, 1.toShort, 3.toShort, 1, 2, 2),
      colStats.get("short_col"))
    Assertions.assertEquals(ColStats.newColStats(4, 3, 1, 3, 0, 4, 4), colStats.get("int_col"))
    Assertions.assertEquals(ColStats.newColStats(5, 3, 1L, 3L, 0, 8, 8), colStats.get("long_col"))
    Assertions.assertEquals(
      ColStats.newColStats(6, 3, 1.0f, 3.0f, 0, 4, 4),
      colStats.get("float_col"))
    Assertions.assertEquals(
      ColStats.newColStats(7, 3, 1.0d, 3.0d, 0, 8, 8),
      colStats.get("double_col"))
    Assertions.assertEquals(
      ColStats.newColStats(
        8,
        3,
        Decimal.fromBigDecimal(new java.math.BigDecimal("12.12345"), 10, 5),
        Decimal.fromBigDecimal(new java.math.BigDecimal("32.12345"), 10, 5),
        0,
        8,
        8),
      colStats.get("decimal_col")
    )
    Assertions.assertEquals(
      ColStats.newColStats(9, 2, false, true, 0, 1, 1),
      colStats.get("boolean_col"))
    Assertions.assertEquals(
      ColStats.newColStats(10, 3, 18262, 18264, 0, 4, 4),
      colStats.get("date_col"))
    Assertions.assertEquals(
      ColStats.newColStats(
        11,
        3,
        DateTimeUtils.parseTimestampData("2020-01-01 00:00:00", 0),
        DateTimeUtils.parseTimestampData("2020-01-03 00:00:00", 0),
        0,
        8,
        8),
      colStats.get("timestamp_col")
    )
    Assertions.assertEquals(
      ColStats.newColStats(12, 3, null, null, 1, 13, 15),
      colStats.get("binary"))
    Assertions.assertEquals(
      ColStats.newColStats(13, 5, null, null, 0, 20, 20),
      colStats.get("char_col"))
    Assertions.assertEquals(
      ColStats.newColStats(14, 5, null, null, 0, 7, 16),
      colStats.get("varchar_col"))
  }

  test("Paimon analyze: timestamp ntz column") {
    assume(gteqSpark3_4)

    spark.sql("CREATE TABLE T (ts TIMESTAMP_NTZ) USING PAIMON")
    spark.sql(s"""INSERT INTO T VALUES
                 |(TIMESTAMP_NTZ '2020-01-01 00:00:00.123456'),
                 |(TIMESTAMP_NTZ '2020-01-02 00:00:00.654321')
                 |""".stripMargin)

    spark.sql("ANALYZE TABLE T COMPUTE STATISTICS FOR COLUMNS ts")

    val colStats = loadTable("T").statistics().get().colStats()
    Assertions.assertEquals(
      ColStats.newColStats(
        0,
        2,
        DateTimeUtils.parseTimestampData("2020-01-01 00:00:00.123456", 6),
        DateTimeUtils.parseTimestampData("2020-01-02 00:00:00.654321", 6),
        0,
        8,
        8),
      colStats.get("ts")
    )

    // Catalyst cannot evaluate TIMESTAMP_NTZ bounds when estimating an equality filter.
    withSparkSQLConf("spark.sql.cbo.enabled" -> "true") {
      val df = sql("SELECT ts FROM T WHERE ts = TIMESTAMP_NTZ '2020-01-01 00:00:00.123456'")
      assert(df.queryExecution.optimizedPlan.stats.rowCount.exists(_ > 0))
    }
  }

  test("Paimon analyze: analyze unsupported cols") {
    spark.sql(
      s"""
         |CREATE TABLE T (id STRING, m MAP<INT, STRING>, l ARRAY<INT>, s STRUCT<i:INT, s:STRING>)
         |USING PAIMON
         |TBLPROPERTIES ('primary-key'='id')
         |""".stripMargin)

    spark.sql(s"INSERT INTO T VALUES ('1', map(1, 'a'), array(1), struct(1, 'a'))")

    assertThatThrownBy(() => spark.sql(s"ANALYZE TABLE T COMPUTE STATISTICS FOR COLUMNS m"))
      .hasMessageContaining("not supported")

    assertThatThrownBy(() => spark.sql(s"ANALYZE TABLE T COMPUTE STATISTICS FOR COLUMNS l"))
      .hasMessageContaining("not supported")

    assertThatThrownBy(() => spark.sql(s"ANALYZE TABLE T COMPUTE STATISTICS FOR COLUMNS s"))
      .hasMessageContaining("not supported")
  }

  test("Paimon analyze: analyze non-exist cols") {
    spark.sql(s"""
                 |CREATE TABLE T (id STRING, name STRING, i INT, l LONG)
                 |USING PAIMON
                 |TBLPROPERTIES ('primary-key'='id')
                 |""".stripMargin)

    assertThatThrownBy(() => spark.sql(s"ANALYZE TABLE T COMPUTE STATISTICS FOR COLUMNS fake_col"))
      .hasMessageContaining("not found")
  }

  test("Paimon analyze: analyze specialized cols") {
    spark.sql(s"""
                 |CREATE TABLE T (id STRING, name STRING, i INT, l LONG)
                 |USING PAIMON
                 |TBLPROPERTIES ('primary-key'='id')
                 |""".stripMargin)

    spark.sql(s"INSERT INTO T VALUES ('1', 'a', 1, 1)")
    spark.sql(s"INSERT INTO T VALUES ('2', 'aaa', 1, 2)")

    spark.sql(s"ANALYZE TABLE T COMPUTE STATISTICS FOR COLUMNS name, i")

    val colStats = loadTable("T").statistics().get().colStats()
    Assertions.assertEquals(null, colStats.get("id"))
    Assertions.assertEquals(ColStats.newColStats(1, 2, null, null, 0, 2, 3), colStats.get("name"))
    Assertions.assertEquals(ColStats.newColStats(2, 1, 1, 1, 0, 4, 4), colStats.get("i"))
    Assertions.assertEquals(null, colStats.get("l"))

    checkAnswer(
      spark.sql(s"SELECT * from T ORDER BY id"),
      Row("1", "a", 1, 1) :: Row("2", "aaa", 1, 2) :: Nil)
  }

  test("Paimon analyze: statistics expire and clean") {
    spark.sql(s"""
                 |CREATE TABLE T (id STRING, name STRING)
                 |USING PAIMON
                 |TBLPROPERTIES ('primary-key'='id')
                 |""".stripMargin)

    val table = loadTable("T")
    val tableLocation = table.location()
    val fileIO = table.fileIO()

    spark.sql(s"INSERT INTO T VALUES ('1', 'a')")
    spark.sql(s"ANALYZE TABLE T COMPUTE STATISTICS")

    spark.sql(s"INSERT INTO T VALUES ('2', 'b')")
    spark.sql(s"ANALYZE TABLE T COMPUTE STATISTICS")
    Assertions.assertEquals(2, statsFileCount(tableLocation, fileIO))

    // test expire statistic
    spark.sql("CALL sys.expire_snapshots(table => 'test.T', retain_max => 1, retain_min => 1)")
    Assertions.assertEquals(1, statsFileCount(tableLocation, fileIO))

    val orphanStats = new Path(tableLocation, "statistics/stats-orphan-0")
    fileIO.tryToWriteAtomic(orphanStats, "x")
    Assertions.assertEquals(2, statsFileCount(tableLocation, fileIO))

    // test clean orhan statistic
    Thread.sleep(1001)
    val older_than = DateTimeUtils.formatLocalDateTime(
      DateTimeUtils.toLocalDateTime(System.currentTimeMillis()),
      3)
    spark.sql(s"CALL sys.remove_orphan_files(table => 'T', older_than => '$older_than')")
    Assertions.assertEquals(1, statsFileCount(tableLocation, fileIO))
  }

  test("Paimon analyze: spark use table stats") {
    spark.sql(s"""
                 |CREATE TABLE T (id STRING, name STRING, i INT, l LONG)
                 |USING PAIMON
                 |TBLPROPERTIES ('primary-key'='id')
                 |""".stripMargin)

    spark.sql(s"INSERT INTO T VALUES ('1', 'a', 1, 1)")
    spark.sql(s"INSERT INTO T VALUES ('2', 'aaa', 1, 2)")
    spark.sql(s"ANALYZE TABLE T COMPUTE STATISTICS")

    val stats = getScanStatistic("SELECT * FROM T")
    Assertions.assertEquals(2L, stats.rowCount.get.longValue)
  }

  test("Paimon analyze: spark use col stats") {
    spark.sql(s"""
                 |CREATE TABLE T (id STRING, name STRING, i INT, l LONG)
                 |USING PAIMON
                 |TBLPROPERTIES ('primary-key'='id')
                 |""".stripMargin)

    spark.sql(s"INSERT INTO T VALUES ('1', 'a', 1, 1)")
    spark.sql(s"INSERT INTO T VALUES ('2', 'aaa', 1, 2)")
    spark.sql(s"ANALYZE TABLE T COMPUTE STATISTICS FOR ALL COLUMNS")

    val stats = getScanStatistic("SELECT * FROM T")
    Assertions.assertEquals(2L, stats.rowCount.get.longValue)
    Assertions.assertEquals(4, stats.attributeStats.size)
  }

  test("Paimon analyze: CBO filter and project estimation drives broadcast join") {
    withTable("fact_t", "dim_t") {
      sql("""
            |CREATE TABLE fact_t (f_sk BIGINT, d_sk BIGINT, payload STRING)
            |USING PAIMON
            |TBLPROPERTIES ('file.format' = 'parquet', 'file.compression' = 'zstd')
            |""".stripMargin)
      sql("""
            |CREATE TABLE dim_t (d_sk BIGINT, status STRING, pad STRING)
            |USING PAIMON
            |TBLPROPERTIES ('file.format' = 'parquet', 'file.compression' = 'zstd')
            |""".stripMargin)

      sql("""
            |INSERT INTO fact_t
            |SELECT id, id % 20000, repeat('x', 40)
            |FROM range(100000)
            |""".stripMargin)
      sql("""
            |INSERT INTO dim_t
            |SELECT
            |  id,
            |  element_at(array('S', 'M', 'D', 'W', 'U'), CAST(id % 5 AS INT) + 1),
            |  repeat('p', 64)
            |FROM range(20000)
            |""".stripMargin)

      sql("ANALYZE TABLE fact_t COMPUTE STATISTICS FOR ALL COLUMNS")
      sql("ANALYZE TABLE dim_t COMPUTE STATISTICS FOR ALL COLUMNS")

      val query =
        """
          |SELECT count(*)
          |FROM fact_t f
          |JOIN dim_t d ON f.d_sk = d.d_sk
          |WHERE d.status = 'S'
          |""".stripMargin

      withSparkSQLConf(
        "spark.sql.cbo.enabled" -> "true",
        "spark.sql.cbo.joinReorder.enabled" -> "false",
        "spark.sql.adaptive.enabled" -> "true",
        "spark.sql.autoBroadcastJoinThreshold" -> "100000"
      ) {
        val df = sql(query)
        val optimized = df.queryExecution.optimizedPlan
        val dimProject = optimized.collectFirst {
          case p: Project if p.output.map(_.name) == Seq("d_sk") => p
        }.get
        val dimFilter = dimProject.collectFirst { case f: Filter => f }.get
        val dimScan = dimFilter.collectFirst { case r: DataSourceV2ScanRelation => r }.get

        assert(dimScan.stats.rowCount.contains(BigInt(20000L)), s"scan stats=${dimScan.stats}")
        assert(dimScan.stats.attributeStats.size == 2, s"scan stats=${dimScan.stats}")
        assert(dimFilter.stats.rowCount.contains(BigInt(4000L)), s"filter stats=${dimFilter.stats}")
        assert(
          dimProject.stats.rowCount.contains(BigInt(4000L)),
          s"project stats=${dimProject.stats}")
        assert(
          dimProject.stats.sizeInBytes == BigInt(4000L * 16L),
          s"project stats=${dimProject.stats}")

        val initialPlan = df.queryExecution.sparkPlan
        assert(
          collect(initialPlan) { case j: BroadcastHashJoinExec => j }.nonEmpty,
          s"Expected BroadcastHashJoinExec in initial plan:\n$initialPlan")
        assert(
          collect(initialPlan) { case j: SortMergeJoinExec => j }.isEmpty,
          s"Unexpected SortMergeJoinExec in initial plan:\n$initialPlan")

        checkAnswer(df, Row(20000L) :: Nil)
        val finalPlan = df.queryExecution.executedPlan
        assert(
          collect(finalPlan) { case j: BroadcastHashJoinExec => j }.nonEmpty,
          s"Expected BroadcastHashJoinExec in final AQE plan:\n$finalPlan")
      }

      // With CBO disabled, SizeInBytesOnlyStatsPlanVisitor scales scan size across Project.
      withSparkSQLConf(
        "spark.sql.cbo.enabled" -> "false",
        "spark.sql.adaptive.enabled" -> "true",
        "spark.sql.autoBroadcastJoinThreshold" -> "100000"
      ) {
        val df = sql(query)
        val dimProject = df.queryExecution.optimizedPlan.collectFirst {
          case p: Project if p.output.map(_.name) == Seq("d_sk") => p
        }.get
        assert(dimProject.stats.rowCount.isEmpty)
        assert(dimProject.stats.sizeInBytes == BigInt(80000L), s"project stats=${dimProject.stats}")
        checkAnswer(df, Row(20000L) :: Nil)
      }
    }
  }

  test("Paimon analyze: CBO uses avgLen to avoid broadcasting wide compressed table") {
    withTable("fact_t", "item_t") {
      sql("""
            |CREATE TABLE fact_t (f_sk BIGINT, i_sk BIGINT)
            |USING PAIMON
            |TBLPROPERTIES ('file.format' = 'parquet', 'file.compression' = 'zstd')
            |""".stripMargin)
      sql("""
            |CREATE TABLE item_t (i_sk BIGINT, i_desc STRING)
            |USING PAIMON
            |TBLPROPERTIES ('file.format' = 'parquet', 'file.compression' = 'zstd')
            |""".stripMargin)

      sql("INSERT INTO fact_t SELECT id, id % 10000 FROM range(100000)")
      sql("INSERT INTO item_t SELECT id, repeat('a', 100) FROM range(10000)")

      sql("ANALYZE TABLE fact_t COMPUTE STATISTICS FOR ALL COLUMNS")
      sql("ANALYZE TABLE item_t COMPUTE STATISTICS FOR ALL COLUMNS")

      val query =
        """
          |SELECT count(i.i_desc)
          |FROM fact_t f
          |JOIN item_t i ON f.i_sk = i.i_sk
          |""".stripMargin

      withSparkSQLConf(
        "spark.sql.cbo.enabled" -> "true",
        "spark.sql.cbo.joinReorder.enabled" -> "false",
        "spark.sql.adaptive.enabled" -> "false",
        "spark.sql.autoBroadcastJoinThreshold" -> "500000"
      ) {
        val df = sql(query)
        val itemFilter = df.queryExecution.optimizedPlan.collectFirst {
          case f: Filter if f.output.exists(_.name == "i_desc") => f
        }.get
        // With avgLen=100, size is >= 10000 * (8 + 100) = 1,080,000 (vs 360,000 with defaultSize=20).
        assert(
          itemFilter.stats.sizeInBytes >= BigInt(10000L * (8L + 100L)),
          s"item filter stats=${itemFilter.stats}")
        val initialPlan = df.queryExecution.sparkPlan
        assert(
          collect(initialPlan) { case j: SortMergeJoinExec => j }.nonEmpty,
          s"Expected SortMergeJoinExec for wide in-memory table:\n$initialPlan")
        checkAnswer(df, Row(100000L) :: Nil)
      }
    }
  }

  test("Paimon analyze: pruned partition does not collapse IS NOT NULL estimate to zero") {
    withTable("part_t") {
      sql("""
            |CREATE TABLE part_t (id BIGINT, v STRING, pt INT)
            |USING PAIMON
            |PARTITIONED BY (pt)
            |""".stripMargin)
      sql("INSERT INTO part_t SELECT id, CAST(NULL AS STRING), 0 FROM range(1000)")
      sql("INSERT INTO part_t SELECT id, 'val', 1 FROM range(500)")
      sql("ANALYZE TABLE part_t COMPUTE STATISTICS FOR ALL COLUMNS")

      withSparkSQLConf("spark.sql.cbo.enabled" -> "true") {
        val df = sql("SELECT id FROM part_t WHERE pt = 1 AND v IS NOT NULL")
        val filter = df.queryExecution.optimizedPlan.collectFirst { case f: Filter => f }.get
        assert(filter.stats.rowCount.exists(_ > BigInt(0L)), s"filter stats=${filter.stats}")
        assert(filter.stats.sizeInBytes > BigInt(1L), s"filter stats=${filter.stats}")
        assert(df.count() == 500L)
      }
    }
  }

  test("Paimon analyze: pruned partition does not collapse IS NULL estimate to zero") {
    withTable("part_null_t") {
      sql("""
            |CREATE TABLE part_null_t (id BIGINT, v STRING, pt INT)
            |USING PAIMON
            |PARTITIONED BY (pt)
            |""".stripMargin)
      sql("INSERT INTO part_null_t SELECT id, 'val', 0 FROM range(10000)")
      sql("INSERT INTO part_null_t SELECT id, CAST(NULL AS STRING), 1 FROM range(10)")
      sql("ANALYZE TABLE part_null_t COMPUTE STATISTICS FOR ALL COLUMNS")

      withSparkSQLConf("spark.sql.cbo.enabled" -> "true") {
        val df = sql("SELECT id FROM part_null_t WHERE pt = 1 AND v IS NULL")
        val filter = df.queryExecution.optimizedPlan.collectFirst { case f: Filter => f }.get
        assert(filter.stats.rowCount.contains(BigInt(10L)), s"filter stats=${filter.stats}")
        assert(df.count() == 10L)
      }
    }
  }

  test("Paimon analyze: pruned partition after append falls back stale nullCount") {
    withTable("part_append_t") {
      sql("""
            |CREATE TABLE part_append_t (id BIGINT, v STRING, pt INT)
            |USING PAIMON
            |PARTITIONED BY (pt)
            |""".stripMargin)
      sql("INSERT INTO part_append_t SELECT id, CAST(NULL AS STRING), 0 FROM range(1000)")
      sql("ANALYZE TABLE part_append_t COMPUTE STATISTICS FOR ALL COLUMNS")
      sql("INSERT INTO part_append_t SELECT id, 'val', 1 FROM range(500)")

      withSparkSQLConf("spark.sql.cbo.enabled" -> "true") {
        val df = sql("SELECT id FROM part_append_t WHERE pt = 1 AND v IS NOT NULL")
        val filter = df.queryExecution.optimizedPlan.collectFirst { case f: Filter => f }.get
        assert(filter.stats.rowCount.exists(_ > BigInt(0L)), s"filter stats=${filter.stats}")
        assert(filter.stats.sizeInBytes > BigInt(1L), s"filter stats=${filter.stats}")
        assert(df.count() == 500L)
      }
    }
  }

  test("Paimon analyze: numeric equality after append does not estimate an empty result") {
    sql("CREATE TABLE T (k INT) USING PAIMON")
    sql("INSERT INTO T VALUES (1), (1)")
    sql("ANALYZE TABLE T COMPUTE STATISTICS FOR ALL COLUMNS")
    sql("INSERT INTO T VALUES (1)")

    withSparkSQLConf("spark.sql.cbo.enabled" -> "true") {
      val df = sql("SELECT k FROM T WHERE k = 1")
      val filter = df.queryExecution.optimizedPlan.collectFirst { case f: Filter => f }.get
      assert(filter.stats.rowCount.contains(BigInt(3)), s"filter stats=${filter.stats}")
      assert(df.count() == 3L)
    }
  }

  test("Paimon analyze: separate table and column statistics commits retain column stats") {
    sql("CREATE TABLE T (k INT, b BOOLEAN) USING PAIMON")
    sql("INSERT INTO T SELECT CAST(id % 2 AS INT), id % 2 = 0 FROM range(100)")
    sql("ANALYZE TABLE T COMPUTE STATISTICS")

    // Flink adds column stats in a second ANALYZE commit with the original snapshot ID.
    val table = loadTable("T")
    val stats = table.statistics().get()
    stats.colStats().put("k", ColStats.newColStats(0, 2L, 0, 1, 0L, null, null))
    stats.colStats().put("b", ColStats.newColStats(1, 2L, null, null, 0L, null, null))
    def commitColumnStats(columnStats: PaimonStats): Unit = {
      val commit = table.newBatchWriteBuilder().newCommit()
      try {
        commit.updateStatistics(columnStats)
      } finally {
        commit.close()
      }
    }

    commitColumnStats(stats)
    val scanStats = getScanStatistic("SELECT * FROM T")
    // Flink reports boolean counts without bounds. Catalyst would infer an all-null column.
    assert(scanStats.attributeStats.keys.map(_.name).toSet == Set("k"))
    assert(scanStats.attributeStats.values.head.distinctCount.contains(BigInt(2)))
    withSparkSQLConf("spark.sql.cbo.enabled" -> "true") {
      val df = sql("SELECT k FROM T WHERE k = 1")
      val filter = df.queryExecution.optimizedPlan.collectFirst { case f: Filter => f }.get
      assert(filter.stats.rowCount.contains(BigInt(50)), s"filter stats=${filter.stats}")
    }

    // An append between collecting stats and recording the snapshot ID changes the row count.
    commitColumnStats(
      new PaimonStats(stats.snapshotId(), stats.schemaId(), 99L, null, stats.colStats()))
    assert(getScanStatistic("SELECT k FROM T").attributeStats.isEmpty)

    // Even with the same row count, an intervening write invalidates the original stats.
    sql("INSERT OVERWRITE T SELECT 2, false FROM range(100)")
    commitColumnStats(stats)
    assert(getScanStatistic("SELECT k FROM T").attributeStats.isEmpty)
  }

  test("Paimon analyze: full outer join on all-null string keys does not divide by zero") {
    withTable("null_left_t", "null_right_t") {
      sql("CREATE TABLE null_left_t (k STRING, v INT) USING PAIMON")
      sql("CREATE TABLE null_right_t (k STRING, v INT) USING PAIMON")
      sql("INSERT INTO null_left_t SELECT CAST(NULL AS STRING), CAST(id AS INT) FROM range(10)")
      sql("INSERT INTO null_right_t SELECT CAST(NULL AS STRING), CAST(id AS INT) FROM range(10)")
      sql("ANALYZE TABLE null_left_t COMPUTE STATISTICS FOR ALL COLUMNS")
      sql("ANALYZE TABLE null_right_t COMPUTE STATISTICS FOR ALL COLUMNS")

      withSparkSQLConf("spark.sql.cbo.enabled" -> "true") {
        val df = sql("""
                       |SELECT count(*)
                       |FROM (
                       |  SELECT l.v
                       |  FROM null_left_t l
                       |  FULL OUTER JOIN null_right_t r ON l.k = r.k
                       |) j
                       |CROSS JOIN range(2)
                       |""".stripMargin)
        checkAnswer(df, Row(40L) :: Nil)

        val scanStats = getScanStatistic("SELECT k FROM null_left_t")
        val kStat = scanStats.attributeStats.values.head
        assert(kStat.distinctCount.isEmpty, s"kStat=$kStat")
        assert(kStat.nullCount.contains(BigInt(10L)), s"kStat=$kStat")
        assert(kStat.avgLen.isDefined, s"kStat=$kStat")
      }
    }
  }

  test("Paimon analyze: three-table join with joinReorder enabled plans cleanly") {
    withTable("t_a", "t_b", "t_c") {
      sql("CREATE TABLE t_a (k INT, a_v STRING) USING PAIMON")
      sql("CREATE TABLE t_b (k INT, b_v STRING) USING PAIMON")
      sql("CREATE TABLE t_c (k INT, tag STRING) USING PAIMON")
      sql("INSERT INTO t_a SELECT CAST(id AS INT), repeat('a', 32) FROM range(1000)")
      sql("INSERT INTO t_b SELECT CAST(id AS INT), repeat('b', 32) FROM range(1000)")
      sql("INSERT INTO t_c SELECT CAST(id AS INT), CAST(id AS STRING) FROM range(1000)")
      sql("ANALYZE TABLE t_a COMPUTE STATISTICS FOR ALL COLUMNS")
      sql("ANALYZE TABLE t_b COMPUTE STATISTICS FOR ALL COLUMNS")
      sql("ANALYZE TABLE t_c COMPUTE STATISTICS FOR ALL COLUMNS")

      withSparkSQLConf(
        "spark.sql.cbo.enabled" -> "true",
        "spark.sql.cbo.joinReorder.enabled" -> "true",
        "spark.sql.adaptive.enabled" -> "false",
        "spark.sql.autoBroadcastJoinThreshold" -> "5000"
      ) {
        val df = sql("""
                       |SELECT count(*)
                       |FROM t_a a
                       |JOIN t_b b ON a.k = b.k
                       |JOIN t_c c ON b.k = c.k
                       |WHERE c.tag = '1'
                       |""".stripMargin)
        val cFilter = df.queryExecution.optimizedPlan.collectFirst {
          case f: Filter if f.output.exists(_.name == "tag") => f
        }.get
        assert(cFilter.stats.rowCount.contains(BigInt(1L)), s"cFilter stats=${cFilter.stats}")
        val initialPlan = df.queryExecution.sparkPlan
        assert(
          collect(initialPlan) { case j: BroadcastHashJoinExec => j }.nonEmpty,
          s"Expected BroadcastHashJoinExec for filtered table c:\n$initialPlan")
        checkAnswer(df, Row(1L) :: Nil)
      }
    }
  }

  test("Paimon analyze: CBO propagates column stats through CTE, snapshot path, and edge tables") {
    withTable("fact_t", "dim_t", "empty_t", "no_stats_t") {
      sql("""
            |CREATE TABLE fact_t (f_sk BIGINT, d_sk BIGINT)
            |USING PAIMON
            |""".stripMargin)
      sql("""
            |CREATE TABLE dim_t (d_sk BIGINT, status STRING)
            |USING PAIMON
            |""".stripMargin)
      sql("CREATE TABLE empty_t (d_sk BIGINT, status STRING) USING PAIMON")
      sql("CREATE TABLE no_stats_t (d_sk BIGINT, status STRING) USING PAIMON")

      sql("INSERT INTO fact_t SELECT id, id % 20000 FROM range(40000)")
      sql("""
            |INSERT INTO dim_t
            |SELECT id, element_at(array('S', 'M', 'D', 'W', 'U'), CAST(id % 5 AS INT) + 1)
            |FROM range(20000)
            |""".stripMargin)
      sql("INSERT INTO no_stats_t SELECT id, 'S' FROM range(100)")

      sql("ANALYZE TABLE fact_t COMPUTE STATISTICS FOR ALL COLUMNS")
      sql("ANALYZE TABLE dim_t COMPUTE STATISTICS FOR ALL COLUMNS")

      withSparkSQLConf(
        "spark.sql.cbo.enabled" -> "true",
        "spark.sql.cbo.joinReorder.enabled" -> "false",
        "spark.sql.adaptive.enabled" -> "true",
        "spark.sql.autoBroadcastJoinThreshold" -> "100000"
      ) {
        // Unfiltered scan keeps snapshot statistics fast path while exposing column stats.
        val scanRel =
          sql("SELECT d_sk, status FROM dim_t").queryExecution.optimizedPlan.collectFirst {
            case r: DataSourceV2ScanRelation => r
          }.get
        assert(scanRel.stats.rowCount.contains(BigInt(20000L)))
        assert(scanRel.stats.attributeStats.size == 2)
        assert(scanRel.scan.asInstanceOf[PaimonBaseScan].reportDriverMetrics().isEmpty)

        // Multi-reference CTE keeps filtered stats through join selection.
        val cteQuery =
          """
            |WITH filtered_dim AS (
            |  SELECT d_sk, rand(0) AS r FROM dim_t WHERE status = 'S'
            |)
            |SELECT count(r) FROM (
            |  SELECT d.r FROM fact_t f JOIN filtered_dim d ON f.d_sk = d.d_sk
            |  UNION ALL
            |  SELECT d.r FROM fact_t f JOIN filtered_dim d ON f.d_sk = d.d_sk
            |)
            |""".stripMargin
        val cteDf = sql(cteQuery)
        val cteInitial = cteDf.queryExecution.sparkPlan
        assert(
          collect(cteInitial) { case j: BroadcastHashJoinExec => j }.size == 2,
          s"Expected 2 BroadcastHashJoinExec in CTE plan:\n$cteInitial")
        assert(
          collect(cteInitial) { case j: SortMergeJoinExec => j }.isEmpty,
          s"Unexpected SortMergeJoinExec in CTE plan:\n$cteInitial")
        checkAnswer(cteDf, Row(16000L) :: Nil)

        // Empty and unanalyzed tables plan cleanly without column stats.
        val emptyScan = sql(
          "SELECT * FROM empty_t WHERE status = 'S'").queryExecution.optimizedPlan.collectFirst {
          case r: DataSourceV2ScanRelation => r
        }.get
        assert(emptyScan.stats.rowCount.contains(BigInt(0L)))
        assert(emptyScan.stats.attributeStats.isEmpty)

        val unanalyzedDf = sql("SELECT d_sk FROM no_stats_t WHERE status = 'S'")
        val unanalyzedScan = unanalyzedDf.queryExecution.optimizedPlan.collectFirst {
          case r: DataSourceV2ScanRelation => r
        }.get
        assert(unanalyzedScan.stats.attributeStats.isEmpty)
        assert(unanalyzedDf.count() == 100L)
      }
    }
  }

  test("Paimon analyze: partition filter push down hit") {
    spark.sql(s"""
                 |CREATE TABLE T (id INT, name STRING, pt INT)
                 |TBLPROPERTIES ('primary-key'='id, pt', 'bucket'='2')
                 |PARTITIONED BY (pt)
                 |""".stripMargin)

    spark.sql("INSERT INTO T VALUES (1, 'a', 1), (2, 'b', 1), (3, 'c', 2), (4, 'd', 3)")
    spark.sql(s"ANALYZE TABLE T COMPUTE STATISTICS FOR ALL COLUMNS")

    // paimon will reserve partition filter and not return it to spark, we need to ensure stats are filtered correctly.
    // partition push down hit
    var sql = "SELECT * FROM T WHERE pt < 1"
    Assertions.assertEquals(0L, getScanStatistic(sql).rowCount.get.longValue)
    checkAnswer(spark.sql(sql), Nil)

    // partition push down hit and select without it
    sql = "SELECT id FROM T WHERE pt < 1"
    Assertions.assertEquals(0L, getScanStatistic(sql).rowCount.get.longValue)
    checkAnswer(spark.sql(sql), Nil)

    // partition push down not hit
    sql = "SELECT * FROM T WHERE id < 1"
    Assertions.assertEquals(0L, getScanStatistic(sql).rowCount.get.longValue)
    checkAnswer(spark.sql(sql), Nil)
  }

  test("Paimon analyze: partition filter push down hit with char/varchar") {
    Seq("char(10)", "varchar(10)").foreach(
      partitionType => {
        withTable("T") {
          sql(s"""
                 |CREATE TABLE T (id INT, name STRING, pt $partitionType)
                 |TBLPROPERTIES ('primary-key'='id, pt')
                 |PARTITIONED BY (pt)
                 |""".stripMargin)

          sql("INSERT INTO T VALUES (1, 'a', '1'), (2, 'b', '1'), (3, 'c', '2'), (4, 'd', '3')")
          sql(s"ANALYZE TABLE T COMPUTE STATISTICS FOR ALL COLUMNS")

          var sqlText = "SELECT * FROM T WHERE pt < '1'"
          Assertions.assertEquals(
            if (gteqSpark3_4 && partitionType == "char(10)") 4L else 0L,
            getScanStatistic(sqlText).rowCount.get.longValue)
          checkAnswer(sql(sqlText), Nil)

          sqlText = "SELECT id FROM T WHERE pt < '1'"
          Assertions.assertEquals(
            if (gteqSpark3_4 && partitionType == "char(10)") 4L else 0L,
            getScanStatistic(sqlText).rowCount.get.longValue)
          checkAnswer(sql(sqlText), Nil)
        }
      })
  }

  test("Fix reported statistics does not do column pruning") {
    spark.sql("""
                |CREATE TABLE T (c1 INT, c2 INT, c3 LONG, c4 STRING)
                |USING PAIMON
                |""".stripMargin)
    spark.sql("ANALYZE TABLE T COMPUTE STATISTICS")

    val wholeSize1 = getScanStatistic("SELECT * FROM T")
    assert(wholeSize1.rowCount.get.toLong == 0)
    assert(wholeSize1.sizeInBytes.toLong == 0)
    val metadataSize1 = getScanStatistic("SELECT __paimon_row_index FROM T")
    assert(metadataSize1.rowCount.get.toLong == 0)
    assert(metadataSize1.sizeInBytes.toLong == 0)

    spark.sql(s"INSERT INTO T VALUES (1, 1, 100, '${UUID.randomUUID().toString}')")
    spark.sql(s"INSERT INTO T VALUES (2, 2, 200, '${UUID.randomUUID().toString}')")
    spark.sql(s"INSERT INTO T VALUES (3, 3, 300, '${UUID.randomUUID().toString}')")

    def checkStatistics(): Long = {
      val wholeSize2 = getScanStatistic("SELECT * FROM T")
      assert(wholeSize2.rowCount.get.toLong == 3)
      assert(wholeSize2.sizeInBytes.toLong > 0)
      val wholeSizeWithMetadata = getScanStatistic("SELECT *, __paimon_file_path FROM T")
      assert(wholeSizeWithMetadata.rowCount.get.toLong == 3)
      assert(wholeSizeWithMetadata.sizeInBytes.toLong == wholeSize2.sizeInBytes.toLong + 20 * 3)

      val oneColSize = getScanStatistic("SELECT c3 FROM T")
      val threeColSize = getScanStatistic("SELECT c1, c2, c3 FROM T")
      val longMetadataSize = getScanStatistic("SELECT __paimon_row_index FROM T")
      assert(oneColSize.rowCount.get.toLong == 3)
      assert(threeColSize.rowCount.get.toLong == 3)
      assert(longMetadataSize.rowCount.get.toLong == 3)
      assert(longMetadataSize.sizeInBytes == 8 * 3)
      assert(oneColSize.sizeInBytes > 0 && oneColSize.sizeInBytes < wholeSize2.sizeInBytes)
      assert(threeColSize.sizeInBytes < wholeSize2.sizeInBytes)
      assert(threeColSize.sizeInBytes > oneColSize.sizeInBytes)
      wholeSize2.sizeInBytes.toLong
    }

    spark.sql("ANALYZE TABLE T COMPUTE STATISTICS")
    val noColStat = checkStatistics()

    spark.sql("ANALYZE TABLE T COMPUTE STATISTICS FOR ALL COLUMNS")
    val withColStat = checkStatistics()

    assert(withColStat != noColStat)
  }

  test("Query a non-existent catalog") {
    assert(intercept[Exception] {
      sql("SELECT * FROM paimon1.default.t")
    }.getMessage.contains("Current catalog is paimon, catalog paimon1 does not exist"))
  }

  test("Query a table with multiple namespaces") {
    assert(intercept[Exception] {
      sql("SELECT * FROM paimon.x.default.t")
    }.getMessage.contains("Paimon only support single namespace"))
  }

  protected def statsFileCount(tableLocation: Path, fileIO: FileIO): Int = {
    fileIO.listStatus(new Path(tableLocation, "statistics")).length
  }

  protected def getScanStatistic(sql: String): Statistics = {
    // Since Spark 4.3 (SPARK-58315), a V2 scan reports only its size without plan stats
    var stats: Statistics = null
    withSparkSQLConf("spark.sql.cbo.planStats.enabled" -> "true") {
      stats = spark
        .sql(sql)
        .queryExecution
        .optimizedPlan
        .collectFirst { case relation: DataSourceV2ScanRelation => relation }
        .get
        .computeStats()
    }
    stats
  }
}
