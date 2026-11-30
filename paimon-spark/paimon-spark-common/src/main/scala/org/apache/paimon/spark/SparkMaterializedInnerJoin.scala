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

import org.apache.paimon.data.BinaryRow
import org.apache.paimon.data.serializer.InternalRowSerializer
import org.apache.paimon.memory.MemorySegment
import org.apache.paimon.predicate.PredicateBuilder
import org.apache.paimon.spark.commands.PaimonSparkWriter
import org.apache.paimon.spark.data.SparkInternalRow
import org.apache.paimon.spark.schema.SparkSystemColumns.SPARK_SYSTEM_COLUMNS_NAME
import org.apache.paimon.table.{FileStoreTable, KnownSplitsTable}
import org.apache.paimon.table.materialized.DataEvolutionMaterializedJoinRefresh.JoinQuery
import org.apache.paimon.table.sink.CommitMessage
import org.apache.paimon.types.RowType
import org.apache.paimon.utils.InternalRowUtils

import org.apache.spark.sql.{DataFrame, PaimonUtils, SparkSession}
import org.apache.spark.sql.catalyst.expressions.{AttributeReference, InSet}
import org.apache.spark.sql.catalyst.plans.logical.{Filter, LocalRelation, LogicalPlan}
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.functions.{coalesce, col, length, lit, sum}
import org.apache.spark.sql.paimon.shims.SparkShimLoader
import org.apache.spark.sql.types.StructType
import org.apache.spark.storage.StorageLevel

import java.util.{HashMap => JHashMap, List => JList, Map => JMap, Optional, Set => JSet}

import scala.collection.JavaConverters._

/** Evaluates an inner join on the exact files and read schemas selected by the refresher. */
final private[spark] class SparkMaterializedInnerJoin(
    spark: SparkSession,
    plan: LogicalPlan,
    sides: Seq[(DataSourceV2Relation, AttributeReference)],
    output: StructType)
  extends JoinQuery {

  override def write(
      target: FileStoreTable,
      inputs: JList[FileStoreTable]): JList[CommitMessage] = {
    val data = result(inputs, None)
    val names = data.schema.fieldNames
    // The write-only append writer reads projection fields by position. Internal Spark
    // column names in SELECT aliases are data columns for this write.
    val rows = if (names.exists(SPARK_SYSTEM_COLUMNS_NAME.contains)) {
      data.toDF(names.indices.map(i => s"column_$i"): _*)
    } else {
      data
    }
    PaimonSparkWriter(target).writeOnly().write(rows).asJava
  }

  override def delta(
      outputType: RowType,
      before: JList[FileStoreTable],
      after: JList[FileStoreTable],
      keys: JSet[BinaryRow]): Optional[JMap[BinaryRow, java.lang.Long]] = {
    import spark.implicits._
    val schema = output
    def signedRows(inputs: JList[FileStoreTable], change: Long): DataFrame = {
      val rows = result(inputs, Some(keys)).queryExecution.toRdd.mapPartitions {
        partition =>
          val serializer = new InternalRowSerializer(outputType)
          val wrapper = new SparkInternalRowWrapper(schema, schema.length)
          partition.map(row => (serializer.toBinaryRow(wrapper.replace(row)).toBytes, change))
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
      val totalBytes = changes
        .agg(coalesce(sum(length(col("projected_row")).cast("long") + 128L), lit(0L)))
        .head()
        .getLong(0)
      if (totalBytes > 16L * 1024 * 1024) {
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

  private def result(inputs: JList[FileStoreTable], keys: Option[JSet[BinaryRow]]): DataFrame = {
    val scans = sides
      .zip(inputs.asScala)
      .map { case ((relation, key), table) => relation -> scan(relation, key, table, keys) }
      .toMap
    val pinned = plan.transformUp { case relation: DataSourceV2Relation => scans(relation) }
    PaimonUtils.createDataset(spark, pinned)
  }

  private def scan(
      relation: DataSourceV2Relation,
      key: AttributeReference,
      table: FileStoreTable,
      keys: Option[JSet[BinaryRow]]): LogicalPlan = {
    if (table == null) {
      return LocalRelation(relation.output)
    }
    val reader = table.newReadBuilder()
    val keyType = table.rowType().project(key.name)
    keys.foreach {
      values =>
        val getter = InternalRowUtils.createNullCheckingFieldGetter(keyType.getTypeAt(0), 0)
        reader.withFilter(
          new PredicateBuilder(table.rowType()).in(
            table.rowType().getFieldIndex(key.name),
            values.asScala.iterator.map(getter.getFieldOrNull).toList.asJava))
    }
    // Known splits keep the captured read schema, including after a schema-only change.
    val splits = reader.newScan().plan().splits().asScala.toArray
    val pinned = SparkShimLoader.shim.copyDataSourceV2Relation(
      relation,
      SparkTable(KnownSplitsTable.create(table, splits)),
      relation.output)
    keys match {
      case Some(values) =>
        val row = SparkInternalRow.create(keyType)
        val literals = values.asScala.iterator.map(value => row.replace(value).get(0, key.dataType))
        Filter(InSet(key, literals.toSet), pinned)
      case None => pinned
    }
  }
}
