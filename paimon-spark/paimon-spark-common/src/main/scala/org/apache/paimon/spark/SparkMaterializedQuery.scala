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
import org.apache.paimon.predicate.{Predicate, PredicateBuilder}
import org.apache.paimon.spark.data.SparkInternalRow
import org.apache.paimon.spark.read.PaimonSplitScanBuilder
import org.apache.paimon.spark.write.{PaimonV2DataWriter, WriteTaskResult}
import org.apache.paimon.table.{BlobDescriptorReaderFactory, FileStoreTable, KnownSplitsTable}
import org.apache.paimon.table.sink.CommitMessage
import org.apache.paimon.types.RowType
import org.apache.paimon.utils.{InternalRowUtils, Range}

import org.apache.spark.sql.{DataFrame, PaimonUtils, SparkSession}
import org.apache.spark.sql.catalyst.expressions.{AttributeReference, Expression, InSet}
import org.apache.spark.sql.catalyst.plans.logical.{Filter, LocalRelation, LogicalPlan}
import org.apache.spark.sql.connector.expressions.filter.{Predicate => SparkPredicate}
import org.apache.spark.sql.connector.read.ScanBuilder
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.functions.{abs, col, length, sum}
import org.apache.spark.sql.paimon.shims.SparkShimLoader
import org.apache.spark.sql.types.{DecimalType, StructType}
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.apache.spark.storage.StorageLevel

import java.util.{Collections, HashMap => JHashMap, List => JList, Map => JMap, Optional}

import scala.collection.JavaConverters._

/** Pins source scans and computes projected-row changes for materialized queries. */
final private[spark] class SparkMaterializedQuery(spark: SparkSession, output: StructType) {

  private val maxDriverDeltaBytes = {
    val deltaLimit = 16L * 1024 * 1024
    val resultLimit = spark.sparkContext.getConf.getSizeAsBytes("spark.driver.maxResultSize", "0")
    if (resultLimit > 0) math.min(deltaLimit, resultLimit) else deltaLimit
  }

  def write(target: FileStoreTable, rows: => DataFrame): JList[CommitMessage] = {
    val table = target.copy(Collections.singletonMap(WRITE_ONLY.key(), "true"))
    val writeBuilder = table.newBatchWriteBuilder()
    val options = table.coreOptions()
    val uriReaderFactory = BlobDescriptorReaderFactory.create(table)
    val schema = output
    val messages = rows.queryExecution.toRdd
      .mapPartitions {
        rows =>
          val writer = PaimonV2DataWriter(writeBuilder, schema, schema, options, uriReaderFactory)
          PaimonUtils.withFailureCleanup(rows.foreach(writer.write))(writer.close())
          Iterator.single(writer.commit)
      }
      .collect()
    WriteTaskResult.merge(messages.toSeq).asJava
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
    // Known splits keep the captured read schema, including after a schema-only change.
    val splits = reader.newScan().plan().splits().asScala.toArray
    val input = KnownSplitsTable.create(table, splits)
    val sparkTable = new SparkTable(input) {
      override def newScanBuilder(options: CaseInsensitiveStringMap): ScanBuilder =
        new PaimonSplitScanBuilder(input) {
          // Split planning already applied safe pruning. Catalyst evaluates the exact predicates.
          override def pushPredicates(predicates: Array[SparkPredicate]): Array[SparkPredicate] =
            predicates
        }
    }
    val pinned =
      SparkShimLoader.shim.copyDataSourceV2Relation(relation, sparkTable, relation.output)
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
