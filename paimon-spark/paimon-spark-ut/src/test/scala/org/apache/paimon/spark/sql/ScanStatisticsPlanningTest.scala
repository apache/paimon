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
import org.apache.paimon.data.{BinaryString, GenericRow}
import org.apache.paimon.manifest.ManifestCommittable
import org.apache.paimon.options.ExpireConfig
import org.apache.paimon.partition.PartitionPredicate
import org.apache.paimon.predicate.{Predicate, TopN}
import org.apache.paimon.schema.TableSchema
import org.apache.paimon.spark.{PaimonScanBuilder, PaimonSparkTestBase}
import org.apache.paimon.spark.read.BaseScan
import org.apache.paimon.table.{DelegatedFileStoreTable, FileStoreTable}
import org.apache.paimon.table.sink.TableCommitImpl
import org.apache.paimon.table.source.{ReadBuilder, StreamTableScan, TableRead, TableScan}
import org.apache.paimon.tag.BatchReadTagCreator
import org.apache.paimon.types.RowType
import org.apache.paimon.utils.{Filter, Range, RowRangeIndex}

import org.apache.spark.sql.connector.expressions.{Expression, Literal}
import org.apache.spark.sql.connector.expressions.filter.{Predicate => SparkPredicate}
import org.apache.spark.sql.connector.read.SupportsReportStatistics
import org.apache.spark.sql.types.{DataType, IntegerType}

import java.time.Duration
import java.util.concurrent.atomic.AtomicInteger

import scala.collection.JavaConverters._

/** Wraps a table so that every split planning (scan.plan()) is counted. */
class ScanPlanCountingTable(wrappedTable: FileStoreTable, val planCount: AtomicInteger)
  extends DelegatedFileStoreTable(wrappedTable) {

  override def newReadBuilder(): ReadBuilder =
    new ScanPlanCountingReadBuilder(wrapped.newReadBuilder(), planCount)

  override def copy(schema: TableSchema): FileStoreTable = wrapped.copy(schema)

  override def copy(options: java.util.Map[String, String]): FileStoreTable =
    wrapped.copy(options)

  override def copyWithLatestSchema(): FileStoreTable = wrapped.copyWithLatestSchema()

  override def copyWithoutQueryAuth(): FileStoreTable = wrapped.copyWithoutQueryAuth()

  override def copyWithoutTimeTravel(options: java.util.Map[String, String]): FileStoreTable =
    wrapped.copyWithoutTimeTravel(options)

  override def switchToBranch(branch: String): FileStoreTable = wrapped.switchToBranch(branch)
}

/**
 * Delegates everything but counts newScan(), which BaseScan#getInputSplits calls per planning.
 * Fluent with* methods return this so the chain stays on the wrapper.
 */
class ScanPlanCountingReadBuilder(delegate: ReadBuilder, planCount: AtomicInteger)
  extends ReadBuilder {

  override def tableName(): String = delegate.tableName()

  override def readType(): RowType = delegate.readType()

  override def withFilter(predicates: java.util.List[Predicate]): ReadBuilder = {
    delegate.withFilter(predicates)
    this
  }

  override def withFilter(predicate: Predicate): ReadBuilder = {
    delegate.withFilter(predicate)
    this
  }

  override def withPartitionFilter(partitionSpec: java.util.Map[String, String]): ReadBuilder = {
    delegate.withPartitionFilter(partitionSpec)
    this
  }

  override def withPartitionFilter(partitionPredicate: PartitionPredicate): ReadBuilder = {
    delegate.withPartitionFilter(partitionPredicate)
    this
  }

  override def withBucket(bucket: Int): ReadBuilder = {
    delegate.withBucket(bucket)
    this
  }

  override def withBucketFilter(bucketFilter: Filter[Integer]): ReadBuilder = {
    delegate.withBucketFilter(bucketFilter)
    this
  }

  override def withReadType(readType: RowType): ReadBuilder = {
    delegate.withReadType(readType)
    this
  }

  override def withProjection(projection: Array[Int]): ReadBuilder = {
    delegate.withProjection(projection)
    this
  }

  override def withLimit(limit: Int): ReadBuilder = {
    delegate.withLimit(limit)
    this
  }

  override def withLimit(limit: Long): ReadBuilder = {
    delegate.withLimit(limit)
    this
  }

  override def withTopN(topN: TopN): ReadBuilder = {
    delegate.withTopN(topN)
    this
  }

  override def withShard(indexOfThisSubtask: Int, numberOfParallelSubtasks: Int): ReadBuilder = {
    delegate.withShard(indexOfThisSubtask, numberOfParallelSubtasks)
    this
  }

  override def withRowRanges(rowRanges: java.util.List[Range]): ReadBuilder = {
    delegate.withRowRanges(rowRanges)
    this
  }

  override def withRowRangeIndex(rowRangeIndex: RowRangeIndex): ReadBuilder = {
    delegate.withRowRangeIndex(rowRangeIndex)
    this
  }

  override def dropStats(): ReadBuilder = {
    delegate.dropStats()
    this
  }

  override def newScan(): TableScan = {
    planCount.incrementAndGet()
    delegate.newScan()
  }

  override def newStreamScan(): StreamTableScan = delegate.newStreamScan()

  override def newRead(): TableRead = delegate.newRead()
}

/** Statistics reporting must not trigger split planning when statistics alone can answer. */
class ScanStatisticsPlanningTest extends PaimonSparkTestBase {

  private def createTable(
      commits: Int,
      analyze: Boolean,
      analyzeColumns: Boolean = true,
      properties: String = ""): FileStoreTable = {
    sql(s"""
           |CREATE TABLE T (a INT, b INT, p STRING) USING PAIMON PARTITIONED BY (p) $properties
           |""".stripMargin)
    (1 to commits).foreach(i => sql(s"INSERT INTO T VALUES ($i, ${i}0, 'p${i % 2}')"))
    if (analyze) {
      if (analyzeColumns) {
        sql("ANALYZE TABLE T COMPUTE STATISTICS FOR ALL COLUMNS")
      } else {
        sql("ANALYZE TABLE T COMPUTE STATISTICS")
      }
    }
    loadTable("T")
  }

  private def buildScan(table: FileStoreTable, predicates: Array[SparkPredicate] = Array.empty)
      : (SupportsReportStatistics, AtomicInteger) = {
    val planCount = new AtomicInteger()
    val builder = new PaimonScanBuilder(new ScanPlanCountingTable(table, planCount))
    if (predicates.nonEmpty) {
      builder.pushPredicates(predicates)
    }
    val scan = builder.build().asInstanceOf[SupportsReportStatistics]
    (scan, planCount)
  }

  private def intLiteral(v: Int): Literal[Integer] = new Literal[Integer] {
    override def value(): Integer = v

    override def dataType(): DataType = IntegerType

    override def children(): Array[Expression] = Array.empty

    override def describe(): String = String.valueOf(v)
  }

  test("a scan hands split planning the snapshot it resolved for its statistics") {
    val table = createTable(commits = 4, analyze = true)
    val scan = new PaimonScanBuilder(table).build().asInstanceOf[BaseScan]

    assert(scan.estimateStatistics().numRows().getAsLong == 4L)
    assert(scan.pinnedScanSnapshot.map(_.id()).contains(table.latestSnapshot().get().id()))
    assert(scan.inputSplits.map(_.rowCount()).sum == 4L)
  }

  test("a time travelling scan is left to resolve its own snapshot") {
    val table = createTable(commits = 4, analyze = false)
    val travelled =
      table.copy(java.util.Collections.singletonMap(CoreOptions.SCAN_SNAPSHOT_ID.key, "2"))
    val scan = new PaimonScanBuilder(travelled).build().asInstanceOf[BaseScan]

    assert(scan.pinnedScanSnapshot.isEmpty)
    assert(scan.inputSplits.map(_.rowCount()).sum == 2L)
  }

  test("an explicit latest scan keeps reading the latest snapshot despite travel options") {
    sql("CREATE TABLE T (a INT, b INT, p STRING) USING PAIMON PARTITIONED BY (p)")
    val table = loadTable("T")
    (1 to 4).foreach {
      i =>
        val builder = table.newBatchWriteBuilder()
        val write = builder.newWrite()
        val commit = builder.newCommit().asInstanceOf[TableCommitImpl]
        try {
          write.write(
            GenericRow.of(Int.box(i), Int.box(i * 10), BinaryString.fromString(s"p${i % 2}")))
          commit.commit(new ManifestCommittable(i, Long.box(i * 100L), write.prepareCommit()))
        } finally {
          try commit.close()
          finally write.close()
        }
    }
    // The watermark alone would travel to the second snapshot; an explicit latest mode must not.
    val options = new java.util.HashMap[String, String]()
    options.put(CoreOptions.SCAN_MODE.key, "latest")
    options.put(CoreOptions.SCAN_WATERMARK.key, "150")
    val scan = new PaimonScanBuilder(table.copy(options)).build().asInstanceOf[BaseScan]

    assert(scan.pinnedScanSnapshot.map(_.id()).contains(table.latestSnapshot().get().id()))
    assert(scan.estimateStatistics().numRows().getAsLong == 4L)
    assert(scan.inputSplits.map(_.rowCount()).sum == 4L)
  }

  test("a Data Evolution scan keeps its splits on the snapshot its statistics resolved") {
    sql("""
          |CREATE TABLE T (a INT, b INT) USING PAIMON TBLPROPERTIES (
          |'bucket'='-1', 'row-tracking.enabled'='true', 'data-evolution.enabled'='true')
          |""".stripMargin)
    sql("INSERT INTO T VALUES (1, 10)")
    sql("ANALYZE TABLE T COMPUTE STATISTICS FOR ALL COLUMNS")
    val scan = new PaimonScanBuilder(loadTable("T")).build().asInstanceOf[BaseScan]

    assert(scan.estimateStatistics().numRows().getAsLong == 1L)

    // A commit between statistics resolution and split planning must not move the splits.
    sql("INSERT INTO T VALUES (2, 20)")
    assert(scan.inputSplits.map(_.rowCount()).sum == 1L)
  }

  test("analyze stamps the snapshot its statistics were computed from") {
    sql("CREATE TABLE T (a INT, b INT, p STRING) USING PAIMON PARTITIONED BY (p)")
    sql("INSERT INTO T VALUES (1, 10, 'p0')")
    sql("ANALYZE TABLE T COMPUTE STATISTICS FOR ALL COLUMNS")
    sql("INSERT INTO T VALUES (2, 20, 'p1')")
    sql("ALTER TABLE T SET TBLPROPERTIES ('scan.snapshot-id'='1')")
    sql("ANALYZE TABLE T COMPUTE STATISTICS FOR ALL COLUMNS")
    sql("ALTER TABLE T UNSET TBLPROPERTIES ('scan.snapshot-id')")
    val scan = new PaimonScanBuilder(loadTable("T")).build().asInstanceOf[BaseScan]

    // Statistics from the historical analysis must not pose as full-table statistics.
    assert(scan.estimateStatistics().numRows().getAsLong == 2L)
  }

  test("analyze follows the batch scan mode over travel options") {
    sql("CREATE TABLE T (a INT, b INT, p STRING) USING PAIMON PARTITIONED BY (p)")
    val table = loadTable("T")
    (1 to 4).foreach {
      i =>
        val builder = table.newBatchWriteBuilder()
        val write = builder.newWrite()
        val commit = builder.newCommit().asInstanceOf[TableCommitImpl]
        try {
          write.write(
            GenericRow.of(Int.box(i), Int.box(i * 10), BinaryString.fromString(s"p${i % 2}")))
          commit.commit(new ManifestCommittable(i, Long.box(i * 100L), write.prepareCommit()))
        } finally {
          try commit.close()
          finally write.close()
        }
    }
    // The analysis scan reads the latest snapshot in an explicit latest mode, and the row-count
    // check inside the command must not compare those rows against a travelled snapshot.
    sql("ALTER TABLE T SET TBLPROPERTIES ('scan.mode'='latest', 'scan.watermark'='150')")
    sql("ANALYZE TABLE T COMPUTE STATISTICS FOR ALL COLUMNS")
    val scan = new PaimonScanBuilder(loadTable("T")).build().asInstanceOf[BaseScan]

    assert(scan.estimateStatistics().numRows().getAsLong == 4L)
  }

  test("a read-protected scan plans its splits before statistics are returned") {
    sql("""
          |CREATE TABLE T (a INT, b STRING)
          |TBLPROPERTIES ('scan.plan-auto-tag-for-read.time-retained' = '1 h')
          |""".stripMargin)
    sql("INSERT INTO T VALUES (1, 'v1'), (2, 'v2')")
    sql("ANALYZE TABLE T COMPUTE STATISTICS FOR ALL COLUMNS")
    val table = loadTable("T")
    val scan = new PaimonScanBuilder(table).build().asInstanceOf[BaseScan]

    assert(scan.estimateStatistics().numRows().getAsLong == 2L)
    val tags = table.tagManager().allTagNames().asScala.map(_.toString)
    assert(tags.exists(BatchReadTagCreator.isBatchReadTag), "no protection tag after planning")

    // With the tag in place, expiring everything but the latest must not lose the pinned files.
    sql("INSERT OVERWRITE T VALUES (3, 'v3')")
    loadTable("T")
      .newExpireSnapshots()
      .config(
        ExpireConfig
          .builder()
          .snapshotMaxDeletes(Integer.MAX_VALUE)
          .snapshotRetainMax(1)
          .snapshotRetainMin(1)
          .snapshotTimeRetain(Duration.ZERO)
          .build())
      .expire()

    assert(scan.inputSplits.map(_.rowCount()).sum == 2L)
  }

  test("a single-bucket analysis cannot pose as whole-snapshot statistics") {
    sql("""
          |CREATE TABLE T (a INT, b INT, p STRING) USING PAIMON PARTITIONED BY (p)
          |TBLPROPERTIES ('primary-key' = 'a', 'bucket' = '2')
          |""".stripMargin)
    sql("INSERT INTO T VALUES (1, 10, 'p0'), (2, 20, 'p1'), (3, 30, 'p0')")
    sql("ALTER TABLE T SET TBLPROPERTIES ('scan.bucket' = '0')")
    sql("ANALYZE TABLE T COMPUTE STATISTICS FOR ALL COLUMNS")
    sql("ALTER TABLE T UNSET TBLPROPERTIES ('scan.bucket')")
    val scan = new PaimonScanBuilder(loadTable("T")).build().asInstanceOf[BaseScan]

    // A bucket-narrowed analysis covers only part of the snapshot, so the split-based row count
    // applies instead of the analyzed count.
    assert(scan.estimateStatistics().numRows().getAsLong == scan.inputSplits.map(_.rowCount()).sum)
  }

  test("a data-column null check falls back when the column has nulls") {
    sql("CREATE TABLE T (a INT, b STRING) USING PAIMON")
    // One all-null file and one non-null file.
    sql("INSERT INTO T VALUES (CAST(NULL AS INT), 'n1'), (CAST(NULL AS INT), 'n2')")
    sql("INSERT INTO T VALUES (1, 'v1')")
    sql("ANALYZE TABLE T COMPUTE STATISTICS FOR ALL COLUMNS")
    val (scan, _) =
      buildScan(loadTable("T"), Array(new SparkPredicate("IS_NOT_NULL", Array(intColumn("a")))))

    // The all-null file is skipped by the null check, so only the split-based count is safe.
    assert(scan.estimateStatistics().numRows().getAsLong == 1L)
  }

  test("estimateStatistics with ANALYZE statistics reports without planning splits") {
    val table = createTable(commits = 8, analyze = true)
    val (scan, planCount) = buildScan(table)

    val statistics = scan.estimateStatistics()
    assert(planCount.get == 0, "estimateStatistics planned splits for a whole-table scan")

    assert(statistics.numRows().isPresent)
    assert(statistics.numRows().getAsLong == 8L)
    assert(statistics.sizeInBytes().isPresent)
    assert(statistics.sizeInBytes().getAsLong > 0)
    assert(!statistics.columnStats().isEmpty)
    assert(planCount.get == 0, "reading the statistics planned splits")
  }

  test("estimateStatistics without ANALYZE statistics defers split planning") {
    val table = createTable(commits = 8, analyze = false)
    val (scan, planCount) = buildScan(table)

    val statistics = scan.estimateStatistics()
    assert(planCount.get == 0, "estimateStatistics planned splits before stats were read")

    assert(statistics.numRows().isPresent)
    assert(statistics.numRows().getAsLong == 8L)
    assert(statistics.sizeInBytes().isPresent)
    // The row count needs the split row counts, planning happens once.
    assert(planCount.get == 1)

    statistics.numRows()
    statistics.sizeInBytes()
    assert(planCount.get == 1, "split planning repeated for the same scan")
  }

  test("estimateStatistics with a partition filter still weighs the planned splits") {
    val table = createTable(commits = 8, analyze = true)
    // A partition filter narrows the scan, so split row counts must be planned again.
    val (scan, planCount) =
      buildScan(
        table,
        Array(new SparkPredicate("=", Array(stringColumn("p"), stringLiteral("p0")))))

    val statistics = scan.estimateStatistics()
    assert(planCount.get == 0)

    assert(statistics.numRows().isPresent)
    assert(statistics.numRows().getAsLong == 4L)
    assert(statistics.sizeInBytes().isPresent)
    assert(planCount.get == 1)
  }

  test("estimateStatistics with a null-check data filter still reports the table row count") {
    val table = createTable(commits = 8, analyze = true)
    // Join planning pushes IsNotNull on join keys; it cannot skip a file unless it is all null.
    val (scan, planCount) =
      buildScan(table, Array(new SparkPredicate("IS_NOT_NULL", Array(intColumn("a")))))

    val statistics = scan.estimateStatistics()
    assert(planCount.get == 0)

    assert(statistics.numRows().isPresent)
    assert(statistics.numRows().getAsLong == 8L)
    assert(planCount.get == 0)
  }

  test("estimateStatistics with a selective data filter still weighs the planned splits") {
    val table = createTable(commits = 8, analyze = true)
    // A data predicate can skip files, so the split row counts must be planned again.
    val (scan, planCount) =
      buildScan(table, Array(new SparkPredicate("<", Array(intColumn("a"), intLiteral(5)))))

    val statistics = scan.estimateStatistics()
    assert(planCount.get == 0)

    assert(statistics.numRows().isPresent)
    assert(statistics.numRows().getAsLong == 4L)
    assert(statistics.sizeInBytes().isPresent)
    assert(planCount.get == 1)
  }

  test("statistics inherited by later writes fall back to split row counts") {
    createTable(commits = 8, analyze = true)
    // Writes after ANALYZE inherit the statistics file, so its row count is stale.
    (9 to 16).foreach(i => sql(s"INSERT INTO T VALUES ($i, ${i}0, 'p${i % 2}')"))
    val (scan, planCount) = buildScan(loadTable("T"))

    val statistics = scan.estimateStatistics()
    assert(planCount.get == 0)

    assert(statistics.numRows().isPresent)
    assert(statistics.numRows().getAsLong == 16L)
    assert(planCount.get == 1)
  }

  test("estimateStatistics with a partition null check uses the statistics row count") {
    // Join planning pushes IsNotNull on partition join keys into the partition filters.
    val table = createTable(commits = 8, analyze = true)
    val (scan, planCount) =
      buildScan(table, Array(new SparkPredicate("IS_NOT_NULL", Array(stringColumn("p")))))

    val statistics = scan.estimateStatistics()
    assert(planCount.get == 0, "estimateStatistics planned splits for a partition null check")

    assert(statistics.numRows().isPresent)
    // The column null count of the partition field is subtracted from the table row count.
    assert(statistics.numRows().getAsLong == 8L)
    assert(statistics.sizeInBytes().isPresent)
    assert(planCount.get == 0)
  }

  test("a partition null check combined with a partition filter falls back to split planning") {
    // Spark pushes IsNotNull below an equality filter; both reach the partition filters, and the
    // equality must not be silently ignored.
    val table = createTable(commits = 8, analyze = true)
    val (scan, planCount) = buildScan(
      table,
      Array(
        new SparkPredicate("IS_NOT_NULL", Array(stringColumn("p"))),
        new SparkPredicate("=", Array(stringColumn("p"), stringLiteral("p0")))))

    val statistics = scan.estimateStatistics()
    assert(planCount.get == 0)

    assert(statistics.numRows().isPresent)
    assert(statistics.numRows().getAsLong == 4L)
    assert(planCount.get == 1)
  }

  test("statistics survive a transform-wrapped partition null check") {
    // UPPER(p) IS NOT NULL pushes a predicate on a transform, not on a plain field; join
    // planning asks the scan for statistics while that predicate is in the partition filters.
    sql("CREATE TABLE T (a INT, p STRING) USING PAIMON PARTITIONED BY (p)")
    (1 to 8).foreach(i => sql(s"INSERT INTO T VALUES ($i, 'p${i % 2}')"))
    sql("INSERT INTO T VALUES (9, NULL)")
    sql("ANALYZE TABLE T COMPUTE STATISTICS FOR ALL COLUMNS")

    withSparkSQLConf("spark.sql.cbo.enabled" -> "true") {
      val rows = sql("SELECT t1.a FROM T t1 JOIN T t2 ON t1.a = t2.a WHERE UPPER(t1.p) IS NOT NULL")
        .collect()
      assert(rows.map(_.getInt(0)).toSet == (1 to 8).toSet)
    }
  }

  test("estimateStatistics with a partition null check without column statistics falls back") {
    val table = createTable(commits = 8, analyze = true, analyzeColumns = false)
    val (scan, planCount) =
      buildScan(table, Array(new SparkPredicate("IS_NOT_NULL", Array(stringColumn("p")))))

    val statistics = scan.estimateStatistics()
    assert(planCount.get == 0)

    assert(statistics.numRows().isPresent)
    // Without the partition column null count the estimate cannot be corrected.
    assert(statistics.numRows().getAsLong == 8L)
    assert(planCount.get == 1)
  }

  test("estimateStatistics with a creation-time scan falls back to split planning") {
    val table = createTable(
      commits = 8,
      analyze = true,
      properties = "TBLPROPERTIES ('scan.file-creation-time-millis' = '1')")
    val (scan, planCount) = buildScan(table)

    val statistics = scan.estimateStatistics()
    assert(planCount.get == 0)

    assert(statistics.numRows().isPresent)
    assert(statistics.numRows().getAsLong == 8L)
    assert(planCount.get == 1)
  }

  test("estimateStatistics with query authorization falls back to split planning") {
    val table = createTable(commits = 8, analyze = true)
    val withAuth = table.copy(Map("query-auth.enabled" -> "true").asJava)
    val (scan, _) = buildScan(withAuth)

    val statistics = scan.estimateStatistics()
    // This catalog has no query authorization implementation, so planning splits for the row
    // count throws; the fallback itself proves the table row count was not used.
    assertThrows[RuntimeException](statistics.numRows())
  }

  test("estimateStatistics with a static scan bucket falls back to split planning") {
    val table =
      createTable(commits = 8, analyze = true, properties = "TBLPROPERTIES ('scan.bucket' = '0')")
    val (scan, planCount) = buildScan(table)

    val statistics = scan.estimateStatistics()
    assert(planCount.get == 0)

    assert(statistics.numRows().isPresent)
    assert(statistics.numRows().getAsLong == 8L)
    assert(planCount.get == 1)
  }

  private def intColumn(name: String): Expression = {
    import org.apache.spark.sql.connector.expressions.Expressions
    Expressions.column(name)
  }

  private def stringColumn(name: String): Expression = {
    import org.apache.spark.sql.connector.expressions.Expressions
    Expressions.column(name)
  }

  private def stringLiteral(v: String): Literal[String] = new Literal[String] {
    override def value(): String = v

    override def dataType(): DataType = org.apache.spark.sql.types.StringType

    override def children(): Array[Expression] = Array.empty

    override def describe(): String = v
  }
}
