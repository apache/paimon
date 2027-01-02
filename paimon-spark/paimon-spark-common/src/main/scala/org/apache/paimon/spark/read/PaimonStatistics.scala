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

import org.apache.paimon.Snapshot
import org.apache.paimon.spark.DataConverter
import org.apache.paimon.spark.util.SplitUtils
import org.apache.paimon.spark.util.shim.TypeUtils
import org.apache.paimon.stats
import org.apache.paimon.stats.ColStats
import org.apache.paimon.table.FileStoreTable
import org.apache.paimon.table.source.Split
import org.apache.paimon.types.{DataField, DataType, DataTypeChecks, DataTypeFamily, RowType}
import org.apache.paimon.types.DataTypeRoot.TIMESTAMP_WITHOUT_TIME_ZONE

import org.apache.spark.sql.PaimonUtils
import org.apache.spark.sql.catalyst.expressions.{Attribute, AttributeMap}
import org.apache.spark.sql.catalyst.plans.logical.ColumnStat
import org.apache.spark.sql.connector.expressions.NamedReference
import org.apache.spark.sql.connector.read.Statistics
import org.apache.spark.sql.connector.read.colstats.ColumnStatistics

import java.io.FileNotFoundException
import java.util.{Optional, OptionalLong}

import scala.collection.JavaConverters._

case class PaimonStatistics(
    splits: Array[Split],
    readRowType: RowType,
    tableRowType: RowType,
    paimonStats: Optional[stats.Statistics],
    scanRowCount: OptionalLong = OptionalLong.empty(),
    statsMatchSnapshot: Boolean = true
) extends Statistics {

  private lazy val fileTotalSize: Long = splits.map(SplitUtils.splitSize).sum

  lazy val numRows: OptionalLong = {
    if (scanRowCount.isPresent) {
      val rowCount = scanRowCount.getAsLong
      // A scan may use a non-positive row count for unknown. Only zero from a scan with no splits
      // proves that the result is empty.
      if (rowCount > 0 || (rowCount == 0 && splits.isEmpty)) {
        scanRowCount
      } else {
        OptionalLong.empty()
      }
    } else {
      sumSplitRowCounts
    }
  }

  private def sumSplitRowCounts: OptionalLong = {
    var totalRowCount = 0L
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
    if (paimonStats.isPresent && paimonStats.get.colStats() != null) {
      val colStat = paimonStats.get.colStats().get(field.name())
      if (
        colStat != null && colStat.avgLen().isPresent &&
        (statsMatchSnapshot || colStat.avgLen().getAsLong > 0L)
      ) {
        colStat.avgLen().getAsLong
      } else {
        field.`type`().defaultSize().toLong
      }
    } else {
      field.`type`().defaultSize().toLong
    }
  }

  private lazy val catalystColumnStatsByName: Map[String, ColumnStat] = {
    if (!paimonStats.isPresent || (numRows.isPresent && numRows.getAsLong == 0L)) {
      Map.empty
    } else {
      val tableStats = paimonStats.get
      val paimonColStats = tableStats.colStats()
      if (paimonColStats == null || paimonColStats.isEmpty) {
        Map.empty
      } else {
        val requiredFields = readRowType.getFieldNames.asScala.toSet
        val tableRows = tableStats.mergedRecordCount()
        tableRowType.getFields.asScala.flatMap {
          case field
              if requiredFields.contains(field.name()) && paimonColStats.containsKey(
                field.name()) =>
            toCatalystColumnStat(field.`type`(), paimonColStats.get(field.name()), tableRows)
              .map(field.name() -> _)
          case _ => None
        }.toMap
      }
    }
  }

  // Build Catalyst ColumnStat directly so Spark 3.2/3.3 avoid loading 3.4+ V2 ColumnStatistics.
  private[spark] def catalystColumnStats(output: Seq[Attribute]): AttributeMap[ColumnStat] = {
    if (catalystColumnStatsByName.isEmpty) {
      AttributeMap(Nil)
    } else {
      AttributeMap(output.flatMap(attr => catalystColumnStatsByName.get(attr.name).map(attr -> _)))
    }
  }

  override lazy val columnStats: java.util.Map[NamedReference, ColumnStatistics] = {
    val resultMap = new java.util.HashMap[NamedReference, ColumnStatistics]()
    catalystColumnStatsByName.foreach {
      case (name, colStat) =>
        resultMap.put(PaimonUtils.fieldReference(name), PaimonColumnStats(colStat))
    }
    resultMap
  }

  private def toCatalystColumnStat(
      dataType: DataType,
      paimonColStats: ColStats[_],
      tableRows: OptionalLong): Option[ColumnStat] = {
    // Numeric bounds do not describe the string order Spark sees for wide decimals.
    if (DataTypeChecks.isDecimal256(dataType)) {
      return None
    }
    val stringOrBinary =
      dataType.isAnyOf(DataTypeFamily.CHARACTER_STRING, DataTypeFamily.BINARY_STRING)
    if (!statsMatchSnapshot) {
      if (!stringOrBinary) {
        return None
      }
      val avgLen = positiveLong(paimonColStats.avgLen())
      val maxLen = positiveLong(paimonColStats.maxLen())
      if (avgLen.isDefined || maxLen.isDefined) {
        Some(ColumnStat(avgLen = avgLen, maxLen = maxLen))
      } else {
        None
      }
    } else {
      // Catalyst cannot convert TIMESTAMP_NTZ bounds to a numeric interval.
      if (
        dataType.is(TIMESTAMP_WITHOUT_TIME_ZONE) &&
        !TypeUtils.treatPaimonTimestampTypeAsSparkTimestampType()
      ) {
        return None
      }
      // Catalyst interprets missing bounds as an all-null interval for non-string/binary
      // types, even when the column contains values (e.g. Flink BOOLEAN statistics).
      val min = paimonColStats.min()
      val max = paimonColStats.max()
      val allNull = tableRows.isPresent && tableRows == paimonColStats.nullCount()
      if (!stringOrBinary && !allNull && (!min.isPresent || !max.isPresent)) {
        return None
      }
      Some(
        ColumnStat(
          distinctCount = toOptionBigInt(adjustedDistinctCount(paimonColStats.distinctCount())),
          min = Option(DataConverter.fromPaimon(min.orElse(null), dataType)),
          max = Option(DataConverter.fromPaimon(max.orElse(null), dataType)),
          nullCount = toOptionBigInt(adjustedNullCount(paimonColStats.nullCount(), tableRows)),
          avgLen = toOptionLong(paimonColStats.avgLen()),
          maxLen = toOptionLong(paimonColStats.maxLen())
        )
      )
    }
  }

  private def adjustedNullCount(
      rawNullCount: OptionalLong,
      tableRows: OptionalLong): OptionalLong = {
    if (!rawNullCount.isPresent || !numRows.isPresent) {
      return rawNullCount
    }
    val scanRows = numRows.getAsLong
    val nulls = rawNullCount.getAsLong
    if (nulls <= 0L) {
      OptionalLong.of(0L)
    } else if (tableRows.isPresent && tableRows.getAsLong > scanRows) {
      val total = tableRows.getAsLong
      if (nulls >= total) {
        OptionalLong.of(scanRows)
      } else {
        val scaled = (nulls.toDouble * scanRows / total).toLong
        if (scaled <= 0L || scaled >= scanRows) {
          OptionalLong.empty()
        } else {
          OptionalLong.of(scaled)
        }
      }
    } else {
      OptionalLong.of(Math.min(nulls, scanRows))
    }
  }

  // Omit non-positive NDV so Spark JoinEstimation.computeByNdv never divides by zero.
  private def adjustedDistinctCount(rawDistinctCount: OptionalLong): OptionalLong = {
    if (!rawDistinctCount.isPresent || rawDistinctCount.getAsLong <= 0L) {
      OptionalLong.empty()
    } else if (!numRows.isPresent) {
      rawDistinctCount
    } else {
      OptionalLong.of(Math.min(rawDistinctCount.getAsLong, numRows.getAsLong))
    }
  }

  private def positiveLong(value: OptionalLong): Option[Long] = {
    if (value.isPresent && value.getAsLong > 0L) Some(value.getAsLong) else None
  }

  private def toOptionBigInt(value: OptionalLong): Option[BigInt] = {
    if (value.isPresent) Some(BigInt(value.getAsLong)) else None
  }

  private def toOptionLong(value: OptionalLong): Option[Long] = {
    if (value.isPresent) Some(value.getAsLong) else None
  }
}

object PaimonStatistics {

  private[spark] def matchesSnapshot(
      table: FileStoreTable,
      snapshot: Snapshot,
      tableStats: stats.Statistics): Boolean = {
    val statsId = tableStats.snapshotId()
    if (snapshot == null || snapshot.id() < statsId) {
      return false
    }
    if (snapshot.id() == statsId) {
      return true
    }
    if (snapshot.commitKind() != Snapshot.CommitKind.ANALYZE) {
      return false
    }
    if (snapshot.id() == statsId + 1L) {
      return true
    }

    // Flink records the latest snapshot ID after collecting stats. On ordinary append
    // tables a row count mismatch can reveal a concurrent write before publication.
    val rows = tableStats.mergedRecordCount()
    if (
      rows.isPresent && rows.getAsLong != snapshot.totalRecordCount() &&
      table.primaryKeys().isEmpty && !table.coreOptions().dataEvolutionEnabled() &&
      !table.coreOptions().deletionVectorsEnabled()
    ) {
      return false
    }

    // Flink commits table and column stats separately. Verify that every intermediate
    // commit is also ANALYZE before trusting the original snapshot ID.
    val snapshots = table.snapshotManager()
    var id = snapshot.id() - 1L
    try {
      while (id > statsId) {
        if (snapshots.tryGetSnapshot(id).commitKind() != Snapshot.CommitKind.ANALYZE) {
          return false
        }
        id -= 1
      }
      true
    } catch {
      // An expired intermediate snapshot prevents us from verifying the statistics.
      case _: FileNotFoundException => false
    }
  }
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
