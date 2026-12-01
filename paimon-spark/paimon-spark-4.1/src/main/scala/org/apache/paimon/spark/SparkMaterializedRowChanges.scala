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
import org.apache.paimon.deletionvectors.{Bitmap64DeletionVector, BitmapDeletionVector, DeletionVector}
import org.apache.paimon.memory.{MemorySegment, MemorySegmentUtils}
import org.apache.paimon.spark.utils.SparkProcedureUtils
import org.apache.paimon.table.FileStoreTable
import org.apache.paimon.table.materialized.DataEvolutionMaterializedQueryRefresh
import org.apache.paimon.table.materialized.DataEvolutionMaterializedQueryRefresh.{Target, TargetDeletionScan}
import org.apache.paimon.table.source.SplitSerializer
import org.apache.paimon.types.RowType
import org.apache.paimon.utils.{ByteArrayKey, SerializationUtils}

import org.apache.spark.TaskContext
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{DataFrame, PaimonUtils, SparkSession}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions.{col, count, lit}
import org.apache.spark.sql.types.StructType
import org.apache.spark.storage.StorageLevel

import scala.collection.JavaConverters._

/** Applies the multiset difference of two projections without exposing their maintenance keys. */
private[spark] object SparkMaterializedRowChanges {

  def stage(spark: SparkSession, before: LogicalPlan, after: LogicalPlan, sink: Target): Unit = {
    val writeTable = sink.writeTable()
    val rowType = writeTable.rowType()
    val schema = SparkTypeUtils.fromPaimonRowType(rowType)
    val changes = DataEvolutionMaterializedQueryRefresh.readChangedInputs(
      () =>
        signedRows(spark, before, rowType, schema, -1L)
          .union(signedRows(spark, after, rowType, schema, 1L))
          .reduceByKey {
            (left, right) => (Math.addExact(left._1, right._1), left._2.orElse(right._2))
          }
          .filter(_._2._1 != 0)
          .persist(StorageLevel.MEMORY_AND_DISK))
    try {
      val deleted = changes.filter(_._2._1 < 0).mapValues(change => Math.negateExact(change._1))
      val limit = Target.MAX_PROJECTED_DELETE_VALUES
      val budget = maxDriverBytes(spark)
      val maxKeyBytes = math.max(0L, budget / 2 / (limit + 1) - 128L)
      val sample = DataEvolutionMaterializedQueryRefresh.readChangedInputs(
        () =>
          deleted
            .map {
              case pair @ (key, _) => if (key.bytes().length <= maxKeyBytes) Some(pair) else None
            }
            .coalesce(1)
            .take(limit + 1))
      if (sample.length <= limit && sample.forall(_.isDefined)) {
        sink.deleteCopies(
          sample.iterator.flatten
            .map { case (key, copies) => key -> java.lang.Long.valueOf(copies) }
            .toMap
            .asJava)
      } else {
        deleteDistributed(spark, deleted, sink, writeTable)
      }
      val added = changes.values.flatMap {
        case (count, row) if count > 0 =>
          Iterator.iterate(0L)(_ + 1L).takeWhile(_ < count).map(_ => row.get)
        case _ => Iterator.empty
      }
      sink.addFiles(new SparkMaterializedQuery(spark, schema).writeRows(writeTable, added))
    } finally {
      changes.unpersist()
    }
  }

  private def maxDriverBytes(spark: SparkSession): Long = {
    val configured = spark.sparkContext.getConf.getSizeAsBytes("spark.driver.maxResultSize", "0")
    val limit = 16L * 1024 * 1024
    if (configured > 0) math.min(configured, limit) else limit
  }

  private def deleteDistributed(
      spark: SparkSession,
      deleted: RDD[(ByteArrayKey, Long)],
      sink: Target,
      table: FileStoreTable): Unit = {
    import spark.implicits._
    DataEvolutionMaterializedQueryRefresh.readChangedInputs(
      () => {
        val budget = maxDriverBytes(spark)
        val expected = deleted.values.treeAggregate(0L)(Math.addExact, Math.addExact, depth = 4)
        val bitmap64 = table.coreOptions().deletionVectorBitmap64()
        val requested = deleted
          .map { case (key, copies) => (key.bytes(), copies) }
          .toDF("encoded_row", "copies")
        val occurrences = Window
          .partitionBy("encoded_row")
          .orderBy("row_id")
          .rowsBetween(Window.unboundedPreceding, Window.currentRow)
        val vectors = targetRows(spark, sink.deletionScan())
          .join(requested.hint("merge"), Seq("encoded_row"))
          .withColumn("occurrence", count(lit(1)).over(occurrences))
          .where(col("occurrence") <= col("copies"))
          .select("partition_bytes", "anchor", "position")
          .as[(Array[Byte], String, Long)]
          .groupByKey { case (partition, anchor, _) => (partition, anchor) }
          .mapGroups {
            (file, rows) =>
              val vector: DeletionVector =
                if (bitmap64) new Bitmap64DeletionVector() else new BitmapDeletionVector()
              rows.foreach(row => vector.delete(row._3))
              (file._1, file._2, DeletionVector.serializeToBytes(vector), vector.getCardinality)
          }
          .rdd
          .persist(StorageLevel.MEMORY_AND_DISK)
        try {
          def addTotals(left: (Long, Long), right: (Long, Long)): (Long, Long) =
            (Math.addExact(left._1, right._1), Math.addExact(left._2, right._2))
          val (matched, bytes) = vectors
            .map {
              case (partition, anchor, vector, count) =>
                (count.toLong, partition.length.toLong + 4L * anchor.length + vector.length + 256L)
            }
            .treeAggregate((0L, 0L))(addTotals, addTotals, depth = 4)
          // Each value is capped at its requested count. The total verifies every value.
          if (matched != expected) {
            sink.rebuild("Projected rows from the previous source snapshots could not be matched.")
          }
          if (bytes > budget / 2 - 4096L) {
            sink.rebuild("Projected deletions exceed the driver budget.")
          }
          vectors.coalesce(1).collect().foreach {
            case (partition, anchor, vector, _) =>
              sink.deleteVector(
                SerializationUtils.deserializeBinaryRow(partition),
                anchor,
                DeletionVector.deserializeFromBytes(vector))
          }
        } finally {
          vectors.unpersist()
        }
      })
  }

  private def targetRows(spark: SparkSession, scan: TargetDeletionScan): DataFrame = {
    import spark.implicits._
    val splits = scan.splits()
    val parallelism = math.max(1, SparkProcedureUtils.readParallelism(splits, spark))
    // Use the split wire format so Spark's serializer preserves partition rows and file metadata.
    val serialized = splits.asScala.map(SplitSerializer.serialize).toSeq
    spark.sparkContext
      .parallelize(serialized, parallelism)
      .mapPartitions {
        taskSplits =>
          val rows = scan.read[(Array[Byte], Long, Array[Byte], String, Long)](
            taskSplits.map(bytes => SplitSerializer.deserialize(bytes)).toList.asJava,
            (value, rowId, partition, anchor, position) =>
              (value, rowId, partition, anchor, position)
          )
          TaskContext.get().addTaskCompletionListener[Unit](_ => rows.close())
          rows.asScala
      }
      .toDF("encoded_row", "row_id", "partition_bytes", "anchor", "position")
  }

  private def signedRows(
      spark: SparkSession,
      plan: LogicalPlan,
      rowType: RowType,
      schema: StructType,
      count: Long): RDD[(ByteArrayKey, (Long, Option[InternalRow]))] = {
    PaimonUtils.createDataset(spark, plan).queryExecution.toRdd.mapPartitions {
      rows =>
        val serializer = new InternalRowSerializer(rowType)
        val wrapper = new SparkInternalRowWrapper(schema, schema.size)
        rows.map {
          row =>
            val binary = serializer.toBinaryRow(wrapper.replace(row))
            val key = new ByteArrayKey(
              MemorySegmentUtils
                .copyToBytes(binary.getSegments, binary.getOffset, binary.getSizeInBytes))
            key -> (count, if (count == 1) Some(row.copy()) else None)
        }
    }
  }
}
