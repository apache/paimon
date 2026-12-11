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

import org.apache.paimon.CoreOptions
import org.apache.paimon.spark.{PaimonScan, PaimonScanBuilder, PaimonSparkTestBase}
import org.apache.paimon.table.FileStoreTable
import org.apache.paimon.tag.BatchReadTagCreator

import org.apache.spark.sql.connector.expressions.Expressions
import org.apache.spark.sql.connector.expressions.filter.Predicate

import scala.collection.JavaConverters._

class ScanStatisticsPlanningTest extends PaimonSparkTestBase {

  test("latest snapshot statistics avoid split planning without ANALYZE") {
    sql("CREATE TABLE T (a INT, p STRING) USING PAIMON PARTITIONED BY (p)")
    sql("INSERT INTO T VALUES (1, 'p0'), (2, 'p1')")
    val scan = buildScan(loadTable("T"))
    val statistics = scan.estimateStatistics()

    assert(statistics.numRows().getAsLong == 2L)
    assert(statistics.sizeInBytes().getAsLong > 0L)
    assert(scan.reportDriverMetrics().isEmpty)

    sql("INSERT INTO T VALUES (3, 'p0')")
    assert(scan.inputSplits.map(_.rowCount()).sum == 3L)

    scan.filter(
      Array(new Predicate("=", Array(Expressions.column("p"), Expressions.literal("p1")))))
    assert(scan.estimateStatistics().numRows().getAsLong == 1L)
  }

  test("a single-bucket ANALYZE leaves the full scan row count available") {
    sql("""
          |CREATE TABLE T (a INT, b STRING) USING PAIMON
          |TBLPROPERTIES ('primary-key' = 'a', 'bucket' = '2')
          |""".stripMargin)
    sql("INSERT INTO T SELECT CAST(id AS INT), CAST(id AS STRING) FROM range(32)")
    sql("ALTER TABLE T SET TBLPROPERTIES ('scan.bucket' = '0')")
    sql("ANALYZE TABLE T COMPUTE STATISTICS FOR ALL COLUMNS")
    val bucketCount = loadTable("T").statistics().get().mergedRecordCount().getAsLong
    assert(bucketCount > 0L && bucketCount < 32L)
    val bucketScan = buildScan(loadTable("T"))
    assert(bucketScan.estimateStatistics().numRows().getAsLong == bucketCount)
    assert(bucketScan.reportDriverMetrics().nonEmpty)

    sql("ALTER TABLE T UNSET TBLPROPERTIES ('scan.bucket')")
    val scan = buildScan(loadTable("T"))
    val statistics = scan.estimateStatistics()

    assert(statistics.numRows().getAsLong == 32L)
    assert(statistics.sizeInBytes().getAsLong > 0L)
    assert(!statistics.columnStats().isEmpty)
    assert(scan.reportDriverMetrics().isEmpty)
    assert(scan.inputSplits.map(_.rowCount()).sum == 32L)
  }

  test("a pushed null check uses the row counts of the remaining files") {
    sql("CREATE TABLE T (a INT, b STRING) USING PAIMON")
    sql("INSERT INTO T VALUES (CAST(NULL AS INT), 'n1'), (CAST(NULL AS INT), 'n2')")
    sql("INSERT INTO T VALUES (1, 'v1')")
    val scan =
      buildScan(loadTable("T"), Array(new Predicate("IS_NOT_NULL", Array(Expressions.column("a")))))

    assert(scan.estimateStatistics().numRows().getAsLong == 1L)
    assert(scan.reportDriverMetrics().nonEmpty)
  }

  test("scan statistics follow the batch startup mode") {
    sql("CREATE TABLE T (a INT) USING PAIMON")
    sql("INSERT INTO T VALUES (1)")
    sql("INSERT INTO T VALUES (2)")
    val table = loadTable("T")
    val scan = buildScan(table.copy(Map(CoreOptions.SCAN_SNAPSHOT_ID.key -> "1").asJava))

    assert(scan.estimateStatistics().numRows().getAsLong == 1L)
    assert(scan.reportDriverMetrics().isEmpty)

    val latest = buildScan(table.copy(Map(CoreOptions.SCAN_MODE.key -> "latest").asJava))
    assert(latest.estimateStatistics().numRows().getAsLong == 2L)
    assert(latest.reportDriverMetrics().isEmpty)

    val delta = buildScan(table.copy(Map(CoreOptions.SCAN_MODE.key -> "latest-delta").asJava))
    assert(delta.estimateStatistics().numRows().getAsLong == 1L)
    assert(delta.reportDriverMetrics().nonEmpty)
  }

  test("snapshot statistics can include level-zero files skipped by the scan") {
    sql("""
          |CREATE TABLE T (a INT, b STRING) USING PAIMON
          |TBLPROPERTIES ('primary-key' = 'a', 'bucket' = '1',
          |'merge-engine' = 'first-row', 'write-only' = 'true')
          |""".stripMargin)
    sql("INSERT INTO T VALUES (1, 'v1'), (2, 'v2')")
    val scan = buildScan(loadTable("T"))

    assert(scan.estimateStatistics().numRows().getAsLong == 2L)
    assert(scan.reportDriverMetrics().isEmpty)
    assert(scan.inputSplits.isEmpty)
  }

  test("scan statistics respect query authorization") {
    sql("CREATE TABLE T (a INT) USING PAIMON")
    sql("INSERT INTO T VALUES (1)")
    val table = loadTable("T").copy(Map(CoreOptions.QUERY_AUTH_ENABLED.key -> "true").asJava)
    val scan = buildScan(table)

    val error = intercept[RuntimeException] {
      scan.estimateStatistics()
    }
    assert(error.getCause.isInstanceOf[UnsupportedOperationException])
  }

  test("statistics for Data Evolution scans use the planned splits") {
    sql("""
          |CREATE TABLE T (a INT, b INT) USING PAIMON TBLPROPERTIES (
          |'bucket' = '-1', 'row-tracking.enabled' = 'true', 'data-evolution.enabled' = 'true')
          |""".stripMargin)
    sql("INSERT INTO T VALUES (1, 10), (2, 20)")
    val scan = buildScan(loadTable("T"))

    assert(scan.estimateStatistics().numRows().getAsLong == 2L)
    assert(scan.reportDriverMetrics().nonEmpty)
  }

  test("a read-protected scan creates its tag when planning splits") {
    sql("""
          |CREATE TABLE T (a INT, b STRING) USING PAIMON
          |TBLPROPERTIES ('scan.plan-auto-tag-for-read.time-retained' = '1 h')
          |""".stripMargin)
    sql("INSERT INTO T VALUES (1, 'v1'), (2, 'v2')")
    val table = loadTable("T")
    val scan = buildScan(table)

    assert(scan.estimateStatistics().numRows().getAsLong == 2L)
    assert(scan.reportDriverMetrics().isEmpty)
    assert(scan.inputSplits.map(_.rowCount()).sum == 2L)
    assert(table.tagManager().allTagNames().asScala.exists(BatchReadTagCreator.isBatchReadTag))
  }

  private def buildScan(
      table: FileStoreTable,
      predicates: Array[Predicate] = Array.empty): PaimonScan = {
    val builder = new PaimonScanBuilder(table)
    builder.pushPredicates(predicates)
    builder.build().asInstanceOf[PaimonScan]
  }
}
