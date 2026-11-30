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
import org.apache.paimon.table.materialized.DataEvolutionMaterializedJoinRefresh.{JoinQuery, Source}
import org.apache.paimon.table.sink.CommitMessage
import org.apache.paimon.types.RowType
import org.apache.paimon.utils.{InternalRowUtils, Range}

import org.apache.spark.sql.{DataFrame, PaimonUtils, SparkSession}
import org.apache.spark.sql.catalyst.expressions.{AttributeReference, Expression, InSet, IsNull}
import org.apache.spark.sql.catalyst.plans.logical.{Filter, LocalRelation, LogicalPlan, Union}
import org.apache.spark.sql.connector.expressions.filter.{Predicate => SparkPredicate}
import org.apache.spark.sql.connector.read.ScanBuilder
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.functions.{abs, col, length, sum}
import org.apache.spark.sql.paimon.shims.SparkShimLoader
import org.apache.spark.sql.types.{DecimalType, StructType}
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.apache.spark.storage.StorageLevel

import java.util.{Collections, HashMap => JHashMap, List => JList, Map => JMap, Optional, Set => JSet}

import scala.collection.JavaConverters._

/** Evaluates a join on the exact files and read schemas selected by the refresher. */
final private[spark] class SparkMaterializedJoin(
    spark: SparkSession,
    plan: LogicalPlan,
    sides: Seq[(DataSourceV2Relation, AttributeReference, Source)],
    output: StructType)
  extends JoinQuery {

  private val maxDriverDeltaBytes = {
    val deltaLimit = 16L * 1024 * 1024
    val resultLimit = spark.sparkContext.getConf.getSizeAsBytes("spark.driver.maxResultSize", "0")
    if (resultLimit > 0) math.min(deltaLimit, resultLimit) else deltaLimit
  }

  override def write(
      target: FileStoreTable,
      inputs: JList[FileStoreTable]): JList[CommitMessage] = {
    val table = target.copy(Collections.singletonMap(WRITE_ONLY.key(), "true"))
    val writeBuilder = table.newBatchWriteBuilder()
    val options = table.coreOptions()
    val uriReaderFactory = BlobDescriptorReaderFactory.create(table)
    val schema = output
    val messages = result(inputs, None).queryExecution.toRdd
      .mapPartitions {
        rows =>
          val writer = PaimonV2DataWriter(writeBuilder, schema, schema, options, uriReaderFactory)
          PaimonUtils.withFailureCleanup(rows.foreach(writer.write))(writer.close())
          Iterator.single(writer.commit)
      }
      .collect()
    WriteTaskResult.merge(messages.toSeq).asJava
  }

  override def delta(
      outputType: RowType,
      before: JList[FileStoreTable],
      after: JList[FileStoreTable],
      keys: JSet[BinaryRow]): Optional[JMap[BinaryRow, java.lang.Long]] =
    delta(outputType, before, after, keys, null, null)

  override def delta(
      outputType: RowType,
      before: JList[FileStoreTable],
      after: JList[FileStoreTable],
      keys: JSet[BinaryRow],
      leftNullKeyRanges: JList[Range],
      rightNullKeyRanges: JList[Range]): Optional[JMap[BinaryRow, java.lang.Long]] = {
    import spark.implicits._
    val schema = output
    val nullKeyRanges = Seq(Option(leftNullKeyRanges), Option(rightNullKeyRanges))
    def signedRows(inputs: JList[FileStoreTable], change: Long): DataFrame = {
      val rows = result(inputs, Some(keys), nullKeyRanges).queryExecution.toRdd.mapPartitions {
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
              (bytes, change)
          }
      }
      rows.toDF("projected_row", "change")
    }

    val changes = signedRows(before, -1)
      .union(signedRows(after, 1))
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

  private def result(
      inputs: JList[FileStoreTable],
      keys: Option[JSet[BinaryRow]],
      nullKeyRanges: Seq[Option[JList[Range]]] = Seq(None, None)): DataFrame = {
    val scans = sides
      .zip(inputs.asScala)
      .zip(nullKeyRanges)
      .map {
        case (((relation, key, source), table), ranges) =>
          relation -> scan(relation, key, table, source, keys, ranges)
      }
      .toMap
    val pinned = plan.transformUp { case relation: DataSourceV2Relation => scans(relation) }
    PaimonUtils.createDataset(spark, pinned)
  }

  private def scan(
      relation: DataSourceV2Relation,
      key: AttributeReference,
      table: FileStoreTable,
      source: Source,
      keys: Option[JSet[BinaryRow]],
      nullKeyRanges: Option[JList[Range]]): LogicalPlan = {
    if (table == null) {
      return LocalRelation(relation.output)
    }

    def scanRows(
        fileFilter: Option[Predicate],
        rowFilter: Option[Expression],
        ranges: Option[JList[Range]] = None): LogicalPlan = {
      val reader = table.newReadBuilder()
      Option(source.scanPredicate()).foreach(reader.withFilter(_))
      fileFilter.foreach(reader.withFilter(_))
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

    keys match {
      case None => scanRows(None, None)
      case Some(values) =>
        val (nullKeys, nonNullKeys) = values.asScala.toSeq.partition(_.isNullAt(0))
        val builder = new PredicateBuilder(table.rowType())
        val index = table.rowType().getFieldIndex(key.name)
        val scans = Seq.newBuilder[LogicalPlan]
        if (nonNullKeys.nonEmpty) {
          val keyType = table.rowType().project(key.name)
          val fileFilter =
            if (
              SparkMaterializedView.supportsFileComparison(key.dataType) ||
              table.partitionKeys().contains(key.name)
            ) {
              val getter = InternalRowUtils.createNullCheckingFieldGetter(keyType.getTypeAt(0), 0)
              builder.in(index, nonNullKeys.map(getter.getFieldOrNull).asJava)
            } else {
              builder.isNotNull(index)
            }
          val row = SparkInternalRow.create(keyType)
          val literals = nonNullKeys.iterator.map(value => row.replace(value).get(0, key.dataType))
          scans += scanRows(Some(fileFilter), Some(InSet(key, literals.toSet)))
        }
        // A NULL key only contributes its own unmatched row. Its peers stay outside this scan.
        if (
          nullKeys.nonEmpty && source.preservesUnmatchedRows() && nullKeyRanges.forall(!_.isEmpty)
        ) {
          scans += scanRows(Some(builder.isNull(index)), Some(IsNull(key)), nullKeyRanges)
        }
        scans.result() match {
          case Seq() => LocalRelation(relation.output)
          case Seq(single) => single
          case multiple => Union(multiple)
        }
    }
  }
}
