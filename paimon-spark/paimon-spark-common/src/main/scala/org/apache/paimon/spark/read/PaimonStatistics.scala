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

package org.apache.paimon.spark.read

import org.apache.paimon.spark.DataConverter
import org.apache.paimon.spark.util.SplitUtils
import org.apache.paimon.stats
import org.apache.paimon.stats.ColStats
import org.apache.paimon.table.source.Split
import org.apache.paimon.types.{DataField, DataType, RowType}

import org.apache.spark.sql.PaimonUtils
import org.apache.spark.sql.catalyst.plans.logical.ColumnStat
import org.apache.spark.sql.connector.expressions.NamedReference
import org.apache.spark.sql.connector.read.Statistics
import org.apache.spark.sql.connector.read.colstats.ColumnStatistics

import java.util.{Optional, OptionalLong}

import scala.collection.JavaConverters._

/** @param splits split provider, invoked only when a statistic needs the split list. */
class PaimonStatistics(
    splits: () => Array[Split],
    readRowType: RowType,
    tableRowType: RowType,
    paimonStats: Optional[stats.Statistics],
    scanRowCount: OptionalLong = OptionalLong.empty(),
    tableRowCount: OptionalLong = OptionalLong.empty())
  extends Statistics {

  private lazy val resolvedSplits: Array[Split] = splits()

  // A corrupt negative count in the statistics file must not reach the reported statistics.
  private lazy val validTableRowCount: OptionalLong =
    if (tableRowCount.isPresent && tableRowCount.getAsLong >= 0) tableRowCount
    else OptionalLong.empty()

  private lazy val fileTotalSize: Long = resolvedSplits.map(SplitUtils.splitSize).sum

  lazy val numRows: OptionalLong = {
    if (scanRowCount.isPresent) {
      val rowCount = scanRowCount.getAsLong
      // A scan may use a non-positive row count for unknown. Only zero from a scan with no splits
      // proves that the result is empty.
      if (rowCount > 0 || (rowCount == 0 && resolvedSplits.isEmpty)) {
        scanRowCount
      } else {
        OptionalLong.empty()
      }
    } else if (validTableRowCount.isPresent) {
      validTableRowCount
    } else {
      sumSplitRowCounts
    }
  }

  private def sumSplitRowCounts: OptionalLong = {
    var totalRowCount = 0L
    val splits = resolvedSplits
    var index = 0
    while (index < splits.length) {
      val rowCount = splits(index).rowCount()
      if (rowCount <= 0) {
        return OptionalLong.empty()
      }
      try {
        totalRowCount = Math.addExact(totalRowCount, rowCount)
      } catch {
        case _: ArithmeticException => return OptionalLong.empty()
      }
      index += 1
    }
    OptionalLong.of(totalRowCount)
  }

  lazy val sizeInBytes: OptionalLong = {
    if (numRows.isPresent && numRows.getAsLong > 0) {
      val sizeInBytes = numRows.getAsLong * estimateRowSize(readRowType)
      // Avoid return 0 bytes if there are some valid rows.
      // Avoid return too small size in bytes which may less than row count,
      // note the compression ratio on disk is usually bigger than memory.
      OptionalLong.of(Math.max(sizeInBytes, numRows.getAsLong))
    } else if (validTableRowCount.isPresent) {
      // The table row count is authoritative for the whole-table scan; no files to weigh.
      OptionalLong.of(0L)
    } else if (fileTotalSize > 0) {
      // Zero rows times any row size is zero, so weigh the files instead.
      OptionalLong.of((fileTotalSize * readRowSizeRatio).toLong)
    } else if (numRows.isPresent) {
      OptionalLong.of(0L)
    } else {
      OptionalLong.empty()
    }
  }

  lazy val readRowSizeRatio: Double =
    estimateRowSize(readRowType).toDouble / estimateRowSize(tableRowType)

  private def estimateRowSize(rowType: RowType): Long = {
    rowType.getFields.asScala.map(estimateFieldSize).sum
  }

  private def estimateFieldSize(field: DataField): Long = {
    if (paimonStats.isPresent) {
      val colStat = paimonStats.get.colStats().get(field.name())
      if (colStat != null && colStat.avgLen().isPresent) {
        colStat.avgLen().getAsLong
      } else {
        field.`type`().defaultSize().toLong
      }
    } else {
      field.`type`().defaultSize().toLong
    }
  }

  override lazy val columnStats: java.util.Map[NamedReference, ColumnStatistics] = {
    val requiredFields = readRowType.getFieldNames.asScala
    val resultMap = new java.util.HashMap[NamedReference, ColumnStatistics]()
    if (paimonStats.isPresent) {
      val paimonColStats = paimonStats.get.colStats()
      tableRowType.getFields.asScala
        .filter {
          field => requiredFields.contains(field.name) && paimonColStats.containsKey(field.name())
        }
        .foreach {
          field =>
            resultMap.put(
              PaimonUtils.fieldReference(field.name()),
              PaimonColumnStats(field.`type`(), paimonColStats.get(field.name()))
            )
        }
    }
    resultMap
  }
}

object PaimonStatistics {

  def apply(
      splits: () => Array[Split],
      readRowType: RowType,
      tableRowType: RowType,
      paimonStats: Optional[stats.Statistics],
      scanRowCount: OptionalLong = OptionalLong.empty(),
      tableRowCount: OptionalLong = OptionalLong.empty()): PaimonStatistics =
    new PaimonStatistics(
      splits,
      readRowType,
      tableRowType,
      paimonStats,
      scanRowCount,
      tableRowCount)
}

case class PaimonColumnStats(
    override val nullCount: OptionalLong,
    override val min: Optional[Object],
    override val max: Optional[Object],
    override val distinctCount: OptionalLong,
    override val avgLen: OptionalLong,
    override val maxLen: OptionalLong)
  extends ColumnStatistics

object PaimonColumnStats {
  def apply(dateType: DataType, paimonColStats: ColStats[_]): PaimonColumnStats = {
    PaimonColumnStats(
      paimonColStats.nullCount,
      Optional.ofNullable(
        DataConverter
          .fromPaimon(paimonColStats.min().orElse(null), dateType)),
      Optional.ofNullable(DataConverter.fromPaimon(paimonColStats.max().orElse(null), dateType)),
      paimonColStats.distinctCount,
      paimonColStats.avgLen,
      paimonColStats.maxLen
    )
  }

  def apply(v1ColStats: ColumnStat): PaimonColumnStats = {
    import org.apache.paimon.spark.PaimonImplicits._
    PaimonColumnStats(
      if (v1ColStats.nullCount.isDefined) OptionalLong.of(v1ColStats.nullCount.get.longValue)
      else OptionalLong.empty(),
      v1ColStats.min,
      v1ColStats.max,
      if (v1ColStats.distinctCount.isDefined)
        OptionalLong.of(v1ColStats.distinctCount.get.longValue)
      else OptionalLong.empty(),
      if (v1ColStats.avgLen.isDefined) OptionalLong.of(v1ColStats.avgLen.get.longValue())
      else OptionalLong.empty(),
      if (v1ColStats.maxLen.isDefined) OptionalLong.of(v1ColStats.maxLen.get.longValue())
      else OptionalLong.empty()
    )
  }
}
