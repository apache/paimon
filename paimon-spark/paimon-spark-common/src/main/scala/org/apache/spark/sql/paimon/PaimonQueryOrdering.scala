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

package org.apache.spark.sql.paimon

import org.apache.spark.{SparkEnv, TaskContext}
import org.apache.spark.rdd.{DeterministicLevel, RDD}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{UnsafeArrayData, UnsafeRow}
import org.apache.spark.sql.catalyst.expressions.codegen.UnsafeRowWriter
import org.apache.spark.sql.execution.{RecordBinaryComparator, UnsafeExternalRowSorter}
import org.apache.spark.sql.types.{ArrayType, BinaryType, FloatType, IntegerType, StructType}
import org.apache.spark.util.collection.unsafe.sort.PrefixComparators

/** Keep positional query IDs stable when a lost shuffle map is recomputed in a different order. */
object PaimonQueryOrdering {

  private val schema = new StructType()
    .add("fields", IntegerType, nullable = false)
    .add("outer", BinaryType, nullable = false)
    .add("vector", ArrayType(FloatType, containsNull = false), nullable = false)

  def zipWithStableIds(
      queries: RDD[(UnsafeRow, Array[Float])]): RDD[((UnsafeRow, Array[Float]), Long)] = {
    // UNORDERED partitions have the same contents on retry but can return them in a new order.
    // Keep Spark's INDETERMINATE lineage so it can recompute dependent shuffle outputs.
    val ordered = if (queries.outputDeterministicLevel == DeterministicLevel.UNORDERED) {
      queries.mapPartitions(sortPartition)
    } else {
      queries
    }
    ordered.zipWithUniqueId()
  }

  private def sortPartition(
      input: Iterator[(UnsafeRow, Array[Float])]): Iterator[(UnsafeRow, Array[Float])] = {
    if (!input.hasNext) return Iterator.empty

    // Like Spark's round-robin exchange, break hash ties by comparing the complete binary row.
    val prefix = new UnsafeExternalRowSorter.PrefixComputer {
      private val result = new UnsafeExternalRowSorter.PrefixComputer.Prefix()

      override def computePrefix(
          row: InternalRow): UnsafeExternalRowSorter.PrefixComputer.Prefix = {
        result.value = row.hashCode().toLong
        result
      }
    }
    val sorter = UnsafeExternalRowSorter.createWithRecordComparator(
      schema,
      () => new RecordBinaryComparator(),
      PrefixComparators.LONG,
      prefix,
      SparkEnv.get.memoryManager.pageSizeBytes,
      false)
    val writer = new UnsafeRowWriter(3)
    input.foreach {
      case (outer, vector) =>
        writer.reset()
        writer.zeroOutNullBytes()
        writer.write(0, outer.numFields())
        writer.write(1, outer)
        val start = writer.cursor()
        writer.write(UnsafeArrayData.fromPrimitiveArray(vector))
        writer.setOffsetAndSizeFromPreviousCursor(2, start)
        sorter.insertRow(writer.getRow)
    }
    val sorted = sorter.sort()
    TaskContext.get().taskMetrics().incPeakExecutionMemory(sorter.getPeakMemoryUsage)
    sorted.map {
      row =>
        // The sorter reuses its buffer. Both values must survive until the routing batch is full.
        val outer = new UnsafeRow(row.getInt(0))
        val bytes = row.getBinary(1)
        outer.pointTo(bytes, bytes.length)
        (outer, row.getArray(2).toFloatArray())
    }
  }
}
