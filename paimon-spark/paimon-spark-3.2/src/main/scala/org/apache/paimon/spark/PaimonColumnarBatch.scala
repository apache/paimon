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

import org.apache.paimon.data.{InternalRow => PaimonRow}
import org.apache.paimon.data.columnar.{ColumnVectorUtils, RowToColumnConverter, VectorizedColumnBatch}
import org.apache.paimon.reader.{FileRecordIterator, RecordReader, VectorizedRecordIterator}
import org.apache.paimon.reader.RecordReader.RecordIterator
import org.apache.paimon.spark.util.SplitUtils
import org.apache.paimon.table.source.ReadBuilder
import org.apache.paimon.types.RowType

import org.apache.spark.sql.PaimonUtils
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.connector.metric.CustomTaskMetric
import org.apache.spark.sql.connector.read._
import org.apache.spark.sql.types._
import org.apache.spark.sql.vectorized._
import org.apache.spark.unsafe.types.UTF8String

import java.util.concurrent.TimeUnit.NANOSECONDS

import scala.collection.JavaConverters._

private[spark] case class PaimonColumnarBatch(base: PaimonBatch, schema: StructType) extends Batch {
  override def planInputPartitions(): Array[InputPartition] = base.planInputPartitions()

  override def createReaderFactory(): PartitionReaderFactory =
    PaimonColumnarReaderFactory(base.createReaderFactory(), base.readBuilder, schema)
}

private case class PaimonColumnarReaderFactory(
    base: PartitionReaderFactory,
    builder: ReadBuilder,
    schema: StructType)
  extends PartitionReaderFactory {

  override def createReader(partition: InputPartition): PartitionReader[InternalRow] =
    base.createReader(partition)

  override def supportColumnarReads(partition: InputPartition): Boolean = true

  override def createColumnarReader(partition: InputPartition): PartitionReader[ColumnarBatch] =
    new PaimonColumnarReader(builder, partition.asInstanceOf[PaimonInputPartition], schema)
}

/** The returned view is valid until the next batch, as for Spark's Parquet reader. */
final private[spark] class PaimonColumnarReader(
    builder: ReadBuilder,
    part: PaimonInputPartition,
    schema: StructType)
  extends PartitionReader[ColumnarBatch] {

  private val splits = part.splits.iterator
  private lazy val read = builder.newRead()
  private val prefetch = part match {
    case p: PrefetchPartition => new PrefetchingSplitReader(p, builder)
    case _ => null
  }
  private var reader: RecordReader[PaimonRow] = _
  private var iterator: RecordIterator[PaimonRow] = _
  private var timeNs = 0L
  private val columns = schema.fields.zipWithIndex.map {
    case (field, i) => new SparkColumn(field.dataType, i)
  }
  private val result = new ColumnarBatch(columns.map(c => c: ColumnVector))
  private lazy val fallback = new RowBatch(builder.readType())

  override def get(): ColumnarBatch = result

  override def next(): Boolean = {
    val start = System.nanoTime()
    try advance()
    finally timeNs += System.nanoTime() - start
  }

  private def advance(): Boolean = {
    if (iterator != null && (iterator.isInstanceOf[VectorizedRecordIterator] || fallback.exhausted))
      release()
    while (true) {
      if (reader == null) {
        if (prefetch == null) {
          if (!splits.hasNext) return false
          reader = read.createReader(splits.next())
        } else {
          if (!prefetch.hasNext) return false
          reader = prefetch.nextReader()
        }
      }
      if (iterator == null) {
        iterator = reader.readBatch()
        iterator match {
          case file: FileRecordIterator[_] => PaimonUtils.setInputFileName(file.filePath().toString)
          case _ => PaimonUtils.unsetInputFileName()
        }
      }
      if (iterator == null) {
        reader.close()
        reader = null
      } else {
        val batch = iterator match {
          case native: VectorizedRecordIterator => native.batch()
          case rows => fallback.fill(rows)
        }
        if (batch.getNumRows > 0) {
          columns.foreach(_.batch = batch)
          result.setNumRows(batch.getNumRows)
          return true
        }
        release()
      }
    }
    false
  }

  private def release(): Unit = {
    val current = iterator
    iterator = null
    if (current != null) current.releaseBatch()
  }

  private lazy val metrics: Array[CustomTaskMetric] = Array(
    PaimonNumSplitsTaskMetric(part.splits.size),
    PaimonPartitionSizeTaskMetric(part.splits.map(SplitUtils.splitSize).sum))

  override def currentMetricsValues(): Array[CustomTaskMetric] =
    metrics :+ PaimonReadBatchTimeTaskMetric(NANOSECONDS.toMillis(timeNs))

  override def close(): Unit = {
    try {
      try release()
      finally
        if (reader != null) {
          reader.close()
          reader = null
        }
    } finally {
      PaimonUtils.unsetInputFileName()
      if (prefetch != null) prefetch.close()
    }
  }
}

// A cast or position filter can turn a native batch into a row iterator. Consume the
// transformed rows; using the underlying vectors would silently undo the transformation.
final private[spark] class RowBatch(t: RowType) {
  private val capacity = 2048
  private val converter = new RowToColumnConverter(t)
  private val types = t.getFieldTypes
  private val data =
    types.asScala.map(ColumnVectorUtils.createWritableColumnVector(capacity, _)).toArray
  private val batch =
    new VectorizedColumnBatch(ColumnVectorUtils.createReadableColumnVectors(types, data))

  def exhausted: Boolean = batch.getNumRows < capacity

  def fill(rows: RecordIterator[PaimonRow]): VectorizedColumnBatch = {
    data.foreach(_.reset())
    var n = 0
    var row = rows.next()
    while (row != null) {
      converter.convert(row, data)
      n += 1
      row = if (n == capacity) null else rows.next()
    }
    batch.setNumRows(n)
    batch
  }
}

final private[spark] class SparkColumn(t: DataType, col: Int) extends ColumnVector(t) {
  var batch: VectorizedColumnBatch = _
  override def close(): Unit = ()
  override def hasNull(): Boolean = numNulls() > 0
  override def numNulls(): Int = {
    var i = 0
    var n = 0
    while (i < batch.getNumRows) {
      if (isNullAt(i)) n += 1
      i += 1
    }
    n
  }
  override def isNullAt(i: Int): Boolean = batch.isNullAt(i, col)
  override def getBoolean(i: Int): Boolean = batch.getBoolean(i, col)
  override def getByte(i: Int): Byte = batch.getByte(i, col)
  override def getShort(i: Int): Short = batch.getShort(i, col)
  override def getInt(i: Int): Int = batch.getInt(i, col)
  override def getLong(i: Int): Long = batch.getLong(i, col)
  override def getDouble(i: Int): Double = batch.getDouble(i, col)
  override def getFloat(i: Int): Float = batch.getFloat(i, col)
  override def getDecimal(i: Int, p: Int, s: Int): Decimal = {
    if (isNullAt(i)) return null
    val d = batch.getDecimal(i, col, p, s)
    if (d.isCompact && d.precision() == p && d.scale() == s) Decimal(d.toUnscaledLong(), p, s)
    else DataConverter.fromPaimon(d)
  }
  override def getUTF8String(i: Int): UTF8String = {
    if (isNullAt(i)) return null
    val v = batch.getByteArray(i, col)
    UTF8String.fromBytes(v.data, v.offset, v.len)
  }
  override def getBinary(i: Int): Array[Byte] = if (isNullAt(i)) null else batch.getBinary(i, col)
  override def getChild(i: Int): ColumnVector = throw new UnsupportedOperationException()
  override def getArray(i: Int): ColumnarArray = throw new UnsupportedOperationException()
  override def getMap(i: Int): ColumnarMap = throw new UnsupportedOperationException()
}
