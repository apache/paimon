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

import org.apache.paimon.data.{InternalRow => PaimonInternalRow}
import org.apache.paimon.disk.IOManager
import org.apache.paimon.spark.SparkUtils.createIOManager
import org.apache.paimon.spark.data.SparkInternalRow
import org.apache.paimon.spark.schema.PaimonMetadataColumn
import org.apache.paimon.spark.util.SplitUtils
import org.apache.paimon.table.FileStoreTable
import org.apache.paimon.table.source.{ReadBuilder, Split}
import org.apache.paimon.types.RowType
import org.apache.paimon.utils.{BlobDescriptorResolvingRow, IOUtils, ProjectedRow, UriReaderFactory}

import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.connector.metric.CustomTaskMetric
import org.apache.spark.sql.connector.read.PartitionReader

import javax.annotation.Nullable

import java.util.{ArrayList => JList}
import java.util.concurrent.TimeUnit.NANOSECONDS

import scala.collection.JavaConverters._

case class PaimonPartitionReader(
    readBuilder: ReadBuilder,
    partition: PaimonInputPartition,
    metadataColumns: Seq[PaimonMetadataColumn],
    blobAsDescriptor: Boolean,
    uriReaderFactory: UriReaderFactory,
    blobDescriptorFieldIndices: Array[Int],
    dataProjection: Array[Int] = null,
    charKeyVerifyTable: Option[FileStoreTable] = None
) extends PartitionReader[InternalRow] {

  private val splits: Iterator[Split] = partition.splits.toIterator
  private var advanced = false
  private var currentRow: PaimonInternalRow = _
  private val ioManager: IOManager = createIOManager()
  private val prefetch = partition match {
    case p: PrefetchPartition => new PrefetchingSplitReader(p, readBuilder)
    case _ => null
  }
  // Wait until Spark owns the partition reader before scheduling work that needs cleanup.
  @Nullable private var currentRecordReader = if (prefetch == null) readSplit() else null
  private val sparkRow: SparkInternalRow = {
    val outputType =
      if (dataProjection == null) readBuilder.readType()
      else readBuilder.readType().project(dataProjection)
    val dataFields = new JList(outputType.getFields)
    dataFields.addAll(metadataColumns.map(_.toPaimonDataField).asJava)
    val rowType = new RowType(dataFields)
    SparkInternalRow.create(rowType, blobAsDescriptor)
  }
  // Remove ordinary columns added for partition metadata. Metadata columns start after all
  // fields in the expanded read type, so retain their positions in the joined row.
  private lazy val outputProjection =
    if (dataProjection == null) null
    else {
      ProjectedRow.from(
        dataProjection ++ metadataColumns.indices.map(_ + readBuilder.readType().getFieldCount))
    }
  private var totalReadBatchTimeMs: Long = 0L

  private lazy val read = readBuilder.newRead().withIOManager(ioManager)
  private lazy val blobDescriptorResolvingRow =
    new BlobDescriptorResolvingRow(uriReaderFactory, blobDescriptorFieldIndices)

  override def next(): Boolean = {
    if (currentRecordReader == null && prefetch != null) {
      currentRecordReader = readSplit()
    }
    if (currentRecordReader == null) {
      false
    } else {
      advanceIfNeeded()
      currentRow != null
    }
  }

  override def get(): InternalRow = {
    if (!next) {
      null
    } else {
      advanced = false
      val row = resolveBlobDescriptors(currentRow)
      sparkRow.replace(if (outputProjection == null) row else outputProjection.replaceRow(row))
    }
  }

  private def resolveBlobDescriptors(row: PaimonInternalRow): PaimonInternalRow = {
    if (blobAsDescriptor || uriReaderFactory == null) {
      row
    } else {
      blobDescriptorResolvingRow.replace(row)
    }
  }

  private def advanceIfNeeded(): Unit = {
    if (!advanced) {
      advanced = true
      var stop = false
      while (!stop) {
        if (currentRecordReader.hasNext) {
          currentRow = currentRecordReader.next()
        } else {
          currentRow = null
        }

        if (currentRow != null) {
          stop = true
        } else {
          closeCurrentReader()
          currentRecordReader = readSplit()
          if (currentRecordReader == null) {
            stop = true
          }
        }
      }
    }
  }

  private def readSplit(): PaimonRecordReaderIterator = {
    if (prefetch != null) {
      if (!prefetch.hasNext) return null
      val start = System.nanoTime()
      val opened = prefetch.nextReader()
      totalReadBatchTimeMs += NANOSECONDS.toMillis(System.nanoTime() - start)
      try {
        PaimonRecordReaderIterator(opened, metadataColumns, opened.split, readBuilder.readType())
      } catch {
        case t: Throwable =>
          IOUtils.closeQuietly(opened)
          throw t
      }
    } else if (splits.hasNext) {
      val split = splits.next()
      PaimonRecordReaderIterator(
        read.createReader(split),
        metadataColumns,
        split,
        readBuilder.readType(),
        charKeyVerifyTable)
    } else {
      null
    }
  }

  // Partition metrics need to be computed only once.
  private lazy val partitionMetrics: Array[CustomTaskMetric] = {
    val numSplits = partition.splits.length
    val splitSize = partition.splits.map(SplitUtils.splitSize).sum
    Array(
      PaimonNumSplitsTaskMetric(numSplits),
      PaimonPartitionSizeTaskMetric(splitSize)
    )
  }

  override def currentMetricsValues(): Array[CustomTaskMetric] = {
    val currentReadBatchTimeMs =
      if (currentRecordReader == null) 0L else currentRecordReader.readBatchTimeMs
    partitionMetrics ++ Array(
      PaimonReadBatchTimeTaskMetric(totalReadBatchTimeMs + currentReadBatchTimeMs))
  }

  private def closeCurrentReader(): Unit = {
    if (currentRecordReader != null) {
      val reader = currentRecordReader
      reader.close()
      totalReadBatchTimeMs += reader.readBatchTimeMs
      currentRecordReader = null
    }
  }

  override def close(): Unit = {
    try {
      closeCurrentReader()
    } finally {
      try {
        if (prefetch != null) prefetch.close()
      } finally {
        ioManager.close()
      }
    }
  }
}
