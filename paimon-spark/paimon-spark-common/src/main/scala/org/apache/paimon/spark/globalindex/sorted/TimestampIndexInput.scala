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

package org.apache.paimon.spark.globalindex.sorted

import org.apache.paimon.data.{GenericRow, InternalRow, Timestamp}
import org.apache.paimon.mergetree.compact.ConcatRecordReader
import org.apache.paimon.reader.ReaderSupplier
import org.apache.paimon.spark.utils.SparkProcedureUtils
import org.apache.paimon.table.FileStoreTable
import org.apache.paimon.table.source.Split
import org.apache.paimon.types.{DataTypeChecks, RowType}
import org.apache.paimon.utils.InstantiationUtil

import org.apache.spark.TaskContext
import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.apache.spark.sql.types.{IntegerType, LongType, StructType}

import java.util

import scala.collection.JavaConverters._

/** Carry the native timestamp through the Spark sort as a nullable, ordered (millis, nanos) pair. */
private[spark] object TimestampIndexInput {

  def read(
      spark: SparkSession,
      table: FileStoreTable,
      readType: RowType,
      taskIdField: String,
      taskSplits: util.List[util.List[Split]]): DataFrame = {
    val inputs = taskSplits.asScala.zipWithIndex.flatMap {
      case (splits, id) =>
        splits.asScala.map(split => (id.toLong, InstantiationUtil.serializeObject(split)))
    }.toVector
    val builder = table.newReadBuilder().withReadType(readType)
    val precision = DataTypeChecks.getPrecision(readType.getTypeAt(0)).intValue()
    val rows = spark.sparkContext
      .parallelize(inputs, SparkProcedureUtils.readParallelism(inputs.asJava, spark))
      .mapPartitions {
        partition =>
          val read = builder.newRead()
          val readers = partition.map {
            case (taskId, bytes) =>
              new ReaderSupplier[Row] {
                override def get() = {
                  val split =
                    InstantiationUtil.deserializeObject[Split](bytes, getClass.getClassLoader)
                  read.createReader(split).transform[Row](row => encode(taskId, row, precision))
                }
              }
          }.toList
          val input = ConcatRecordReader.create(readers.asJava).toCloseableIterator
          TaskContext.get().addTaskCompletionListener[Unit](_ => input.close())
          input.asScala
      }
    val keyType = new StructType().add("millis", LongType, false).add("nanos", IntegerType, false)
    val schema = new StructType()
      .add(taskIdField, LongType, false)
      .add(readType.getFieldNames.get(0), keyType, true)
      .add(readType.getFieldNames.get(1), LongType, false)
    spark.createDataFrame(rows, schema)
  }

  private def encode(taskId: Long, row: InternalRow, precision: Int): Row = {
    val key =
      if (row.isNullAt(0)) null
      else {
        val ts = row.getTimestamp(0, precision)
        Row(ts.getMillisecond, ts.getNanoOfMillisecond)
      }
    Row(taskId, key, row.getLong(1))
  }

  def decode(row: Row): InternalRow = {
    val ts =
      if (row.isNullAt(1)) null
      else {
        val key = row.getStruct(1)
        Timestamp.fromEpochMillis(key.getLong(0), key.getInt(1))
      }
    GenericRow.of(Long.box(row.getLong(0)), ts, Long.box(row.getLong(2)))
  }
}
