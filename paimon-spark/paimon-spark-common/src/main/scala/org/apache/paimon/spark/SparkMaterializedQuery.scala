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

package org.apache.paimon.spark

import org.apache.paimon.CoreOptions.WRITE_ONLY
import org.apache.paimon.data.BinaryRow
import org.apache.paimon.data.serializer.InternalRowSerializer
import org.apache.paimon.memory.{MemorySegment, MemorySegmentUtils}
import org.apache.paimon.partition.PartitionPredicate
import org.apache.paimon.predicate.{Predicate, PredicateBuilder}
import org.apache.paimon.spark.data.SparkInternalRow
import org.apache.paimon.spark.read.PaimonSplitScanBuilder
import org.apache.paimon.spark.write.{PaimonV2DataWriter, WriteTaskResult}
import org.apache.paimon.table.{BlobDescriptorReaderFactory, FileStoreTable, KnownSplitsTable}
import org.apache.paimon.table.sink.CommitMessage
import org.apache.paimon.table.source.Split
import org.apache.paimon.types.RowType
import org.apache.paimon.utils.{InternalRowUtils, Range}

import org.apache.spark.TaskContext
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{DataFrame, PaimonUtils, SparkSession}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{AttributeReference, Expression, InSet}
import org.apache.spark.sql.catalyst.plans.logical.{Filter, LocalRelation, LogicalPlan}
import org.apache.spark.sql.connector.expressions.{Expression => V2Expression, Literal => V2Literal, NamedReference}
import org.apache.spark.sql.connector.expressions.aggregate.Aggregation
import org.apache.spark.sql.connector.expressions.filter.{Predicate => SparkPredicate}
import org.apache.spark.sql.connector.read.{Scan, ScanBuilder}
import org.apache.spark.sql.connector.write.WriterCommitMessage
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.functions.{abs, col, length, sum}
import org.apache.spark.sql.paimon.shims.SparkShimLoader
import org.apache.spark.sql.types.{DecimalType, StringType, StructType}
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.apache.spark.storage.StorageLevel
import org.apache.spark.unsafe.types.UTF8String

import java.util.{Collections, HashMap => JHashMap, List => JList, Map => JMap, Optional}

import scala.collection.JavaConverters._

private[spark] object SparkMaterializedQuery {

  def pinnedRelation(
      relation: DataSourceV2Relation,
      input: FileStoreTable,
      allowAggregation: Boolean = true,
      partitionFilter: Option[PartitionPredicate] = None): DataSourceV2Relation = {
    val partitions = input.partitionKeys().asScala.toSet
    def column(field: NamedReference): Option[AttributeReference] = field.fieldNames() match {
      case Array(name) => relation.output.find(_.name == name)
      case _ => None
    }
    def supports(expression: V2Expression): Boolean = expression match {
      case filter: SparkPredicate if filter.name() == "IS_NULL" || filter.name() == "IS_NOT_NULL" =>
        filter.children() match {
          case Array(field: NamedReference) => column(field).isDefined
          case _ => false
        }
      case field: NamedReference =>
        column(field).exists {
          attribute =>
            SparkMaterializedView.supportsFileComparison(attribute.dataType) ||
            (attribute.dataType == StringType && partitions.contains(attribute.name))
        }
      case literal: V2Literal[_] =>
        literal.value() match {
          case value: UTF8String => UTF8String.fromString(value.toString) == value
          case _ => true
        }
      case filter: SparkPredicate => filter.children().forall(supports)
      case _ => false
    }
    val table = new SparkTable(input) {
      override def newScanBuilder(options: CaseInsensitiveStringMap): ScanBuilder =
        new PaimonScanBuilder(input) {
          override def pushAggregation(aggregation: Aggregation): Boolean =
            allowAggregation && partitionFilter.isEmpty && super.pushAggregation(aggregation)

          override def pushPredicates(predicates: Array[SparkPredicate]): Array[SparkPredicate] = {
            val (safe, residual) = predicates.partition(supports)
            val unsupported = super.pushPredicates(safe)
            hasPostScanPredicates = hasPostScanPredicates || residual.nonEmpty
            unsupported ++ residual
          }

          override def build(): Scan = {
            val pushed = pushedPartitionFilters
            pushedPartitionFilters = pushed ++ partitionFilter
            try super.build()
            finally pushedPartitionFilters = pushed
          }
        }
    }
    SparkShimLoader.shim.copyDataSourceV2Relation(relation, table, relation.output)
  }

  def splitRelation(
      relation: DataSourceV2Relation,
      table: FileStoreTable,
      splits: Array[Split]): DataSourceV2Relation = {
    // Known splits keep the captured read schema, including after a schema-only change.
    val input = KnownSplitsTable.create(table, splits)
    val sparkTable = new SparkTable(input) {
      override def newScanBuilder(options: CaseInsensitiveStringMap): ScanBuilder =
        new PaimonSplitScanBuilder(input) {
          // Catalyst evaluates the exact predicates over the selected splits.
          override def pushPredicates(predicates: Array[SparkPredicate]): Array[SparkPredicate] =
            predicates
        }
    }
    SparkShimLoader.shim.copyDataSourceV2Relation(relation, sparkTable, relation.output)
  }
}

/** Pins source scans and computes projected-row changes for materialized queries. */
final private[spark] class SparkMaterializedQuery(spark: SparkSession, output: StructType) {

  private val driverResultLimit =
    spark.sparkContext.getConf.getSizeAsBytes("spark.driver.maxResultSize", "0")

  private val maxDriverDeltaBytes = {
    val deltaLimit = 16L * 1024 * 1024
    if (driverResultLimit > 0) math.min(deltaLimit, driverResultLimit) else deltaLimit
  }

  def write(target: FileStoreTable, rows: => DataFrame): JList[CommitMessage] =
    writeRows(target, rows.queryExecution.toRdd)

  def writeRows(target: FileStoreTable, rows: => RDD[InternalRow]): JList[CommitMessage] = {
    val table = target.copy(Collections.singletonMap(WRITE_ONLY.key(), "true"))
    val writeBuilder = table.newBatchWriteBuilder()
    val options = table.coreOptions()
    val uriReaderFactory = BlobDescriptorReaderFactory.create(table)
    val schema = output
    val input = rows
    // Leave room for task result and writer metadata even when partitions emit no data.
    val taskLimit = math.max(1L, driverResultLimit / 4096L)
    val bounded = if (driverResultLimit > 0L && input.getNumPartitions > taskLimit) {
      input.coalesce(taskLimit.toInt)
    } else input
    val writes = bounded.mapPartitions {
      rows =>
        val writer = PaimonV2DataWriter(writeBuilder, schema, schema, options, uriReaderFactory)
        val result = PaimonUtils.withFailureCleanup {
          rows.foreach(writer.write)
          writer.commit
        }(writer.close())
        Iterator.single(result: WriterCommitMessage)
    }
    val completed = new Array[WriterCommitMessage](writes.getNumPartitions)
    def messages: JList[CommitMessage] = WriteTaskResult.merge(completed.toSeq).asJava

    // Keep each successful task's messages so a later task failure can abort those files.
    PaimonUtils.withFailureCleanup {
      writes.context.runJob(
        writes,
        (_: TaskContext, result: Iterator[WriterCommitMessage]) => result.next(),
        writes.partitions.indices,
        (index: Int, result: WriterCommitMessage) => completed(index) = result
      )
      messages
    } {
      val staged = messages
      if (!staged.isEmpty) {
        val commit = writeBuilder.newCommit()
        try commit.abort(staged)
        finally commit.close()
      }
    }
  }

  def delta(
      outputType: RowType,
      before: => DataFrame,
      after: => DataFrame): Optional[JMap[BinaryRow, java.lang.Long]] =
    collectDelta(
      outputType,
      encodeChanges(outputType, before, Some(-1L))
        .union(encodeChanges(outputType, after, Some(1L))))

  def signedDelta(
      outputType: RowType,
      changes: DataFrame): Optional[JMap[BinaryRow, java.lang.Long]] =
    collectDelta(outputType, encodeChanges(outputType, changes, None))

  private def encodeChanges(
      outputType: RowType,
      result: DataFrame,
      change: Option[Long]): DataFrame = {
    import spark.implicits._
    val schema = output
    val rows = result.queryExecution.toRdd.mapPartitions {
      partition =>
        val serializer = new InternalRowSerializer(outputType)
        val wrapper = new SparkInternalRowWrapper(schema, schema.length)
        partition.map {
          row =>
            val binary = serializer.toBinaryRow(wrapper.replace(row))
            val bytes = MemorySegmentUtils.copyToBytes(
              binary.getSegments,
              binary.getOffset,
              binary.getSizeInBytes)
            (bytes, change.getOrElse(row.getLong(schema.length)))
        }
    }
    rows.toDF("projected_row", "change")
  }

  private def collectDelta(
      outputType: RowType,
      encoded: DataFrame): Optional[JMap[BinaryRow, java.lang.Long]] = {
    val changes = encoded
      .groupBy("projected_row")
      .agg(sum("change").as("difference"))
      .where(col("difference") =!= 0L)
      .persist(StorageLevel.MEMORY_AND_DISK)
    try {
      // Each copy may be written or looked up on the driver. Widen the count before
      // multiplying so a large multiplicity can still trigger the distributed rebuild.
      val rowBytes = length(col("projected_row")).cast("long") + 128L
      val expandedBytes = rowBytes * abs(col("difference").cast(DecimalType(20, 0)))
      val overBudget = changes
        .agg(sum(expandedBytes).as("expanded_bytes"))
        .where(col("expanded_bytes") > maxDriverDeltaBytes)
        .take(1)
        .nonEmpty
      if (overBudget) {
        Optional.empty()
      } else {
        val result = new JHashMap[BinaryRow, java.lang.Long]()
        changes.collect().foreach {
          row =>
            val bytes = row.getAs[Array[Byte]](0)
            val value = new BinaryRow(outputType.getFieldCount)
            value.pointTo(MemorySegment.wrap(bytes), 0, bytes.length)
            result.put(value, row.getLong(1))
        }
        Optional.of(result)
      }
    } finally {
      changes.unpersist()
    }
  }

  def pin(
      query: LogicalPlan,
      relation: DataSourceV2Relation,
      input: FileStoreTable,
      predicates: Seq[Predicate],
      ranges: Option[JList[Range]] = None): LogicalPlan = {
    val pinned = if (input == null || ranges.exists(_.isEmpty)) {
      LocalRelation(relation.output)
    } else {
      scan(relation, input, predicates, None, ranges)
    }
    query.transformUp { case source: DataSourceV2Relation if source == relation => pinned }
  }

  def scan(
      relation: DataSourceV2Relation,
      table: FileStoreTable,
      predicates: Seq[Predicate],
      rowFilter: Option[Expression],
      ranges: Option[JList[Range]] = None): LogicalPlan = {
    val reader = table.newReadBuilder()
    predicates.foreach(reader.withFilter(_))
    ranges.foreach(reader.withRowRanges)
    scan(relation, table, reader.newScan().plan().splits().asScala.toArray, rowFilter)
  }

  def scan(
      relation: DataSourceV2Relation,
      table: FileStoreTable,
      splits: Array[Split],
      rowFilter: Option[Expression]): LogicalPlan = {
    val pinned = SparkMaterializedQuery.splitRelation(relation, table, splits)
    rowFilter.map(Filter(_, pinned)).getOrElse(pinned)
  }

  def nonNullKeyFilters(
      table: FileStoreTable,
      key: AttributeReference,
      values: Seq[BinaryRow]): (Predicate, Expression) = {
    val keyType = table.rowType().project(key.name)
    val builder = new PredicateBuilder(table.rowType())
    val index = table.rowType().getFieldIndex(key.name)
    val fileFilter =
      if (
        SparkMaterializedView.supportsFileComparison(key.dataType) ||
        table.partitionKeys().contains(key.name)
      ) {
        val getter = InternalRowUtils.createNullCheckingFieldGetter(keyType.getTypeAt(0), 0)
        builder.in(index, values.map(getter.getFieldOrNull).asJava)
      } else {
        builder.isNotNull(index)
      }
    val row = SparkInternalRow.create(keyType)
    val literals = values.iterator.map(value => row.replace(value).get(0, key.dataType))
    (fileFilter, InSet(key, literals.toSet))
  }
}
