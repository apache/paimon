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

import org.apache.paimon.data.Decimal
import org.apache.paimon.stats
import org.apache.paimon.stats.ColStats
import org.apache.paimon.table.source.Split
import org.apache.paimon.types.{DataTypes, RowType}

import org.apache.spark.sql.catalyst.expressions.AttributeReference
import org.apache.spark.sql.types.{IntegerType, StringType}
import org.scalatest.funsuite.AnyFunSuite

import java.math.BigDecimal
import java.util.{Collections, HashMap => JHashMap, Optional, OptionalLong}

class PaimonStatisticsTest extends AnyFunSuite {

  private val rowType = RowType.of(DataTypes.INT())

  test("non-positive split row counts are unknown") {
    Seq(Seq(0L), Seq(-2L), Seq(5L, 0L), Seq(5L, -2L)).foreach {
      rowCounts => assert(!statistics(rowCounts: _*).numRows.isPresent, rowCounts.toString())
    }

    assert(statistics(2L, 3L).numRows.getAsLong == 5L)
  }

  test("non-positive scan row counts are unknown for a non-empty scan") {
    Seq(0L, -1L, -2L).foreach {
      rowCount =>
        val result = statistics(OptionalLong.of(rowCount), -1L)
        assert(!result.numRows.isPresent, rowCount.toString)
    }
  }

  test("empty scans have an exact zero row count") {
    assert(statistics().numRows.getAsLong == 0L)
    assert(statistics(OptionalLong.of(0L)).numRows.getAsLong == 0L)
  }

  test("positive scan row count takes priority over split sentinels") {
    assert(statistics(OptionalLong.of(4L), -1L).numRows.getAsLong == 4L)
  }

  test("overflowed split row count is unknown") {
    assert(!statistics(Long.MaxValue, 1L).numRows.isPresent)
  }

  test("wide decimal bounds cannot be used for string comparisons") {
    val schema = RowType.builder().field("amount", DataTypes.DECIMAL(39, 0)).build()
    val min = Decimal.fromBigDecimal(BigDecimal.valueOf(2L), 39, 0)
    val max = Decimal.fromBigDecimal(BigDecimal.TEN, 39, 0)
    val columns = new JHashMap[String, ColStats[_]]()
    columns.put("amount", ColStats.newColStats(0, 2L, min, max, 0L, 32L, 32L))
    val tableStats = Optional.of(new stats.Statistics(1L, 0L, 2L, 64L, columns))
    val result = PaimonStatistics(Array(splitWithRows(2L)), schema, schema, tableStats)
    val amount = AttributeReference("amount", StringType)()
    assert(result.catalystColumnStats(Seq(amount)).isEmpty)
  }

  test("pruned scans scale nullCount and cap distinctCount without collapsing non-null columns") {
    val fullType = RowType
      .builder()
      .field("a", DataTypes.INT())
      .field("b", DataTypes.STRING())
      .field("c", DataTypes.STRING())
      .build()
    val projectedType = RowType
      .builder()
      .field("a", DataTypes.INT())
      .field("b", DataTypes.STRING())
      .build()
    val colStatsMap = new JHashMap[String, ColStats[_]]()
    colStatsMap.put("a", ColStats.newColStats(0, 1500L, 1, 1500, 1000L, 4L, 4L))
    colStatsMap.put("b", ColStats.newColStats(1, 5L, null, null, 1500L, 1L, 1L))
    colStatsMap.put("c", ColStats.newColStats(2, 10L, null, null, 0L, 8L, 8L))
    val tableStats = Optional.of(new stats.Statistics(1L, 0L, 1500L, 10000L, colStatsMap))

    val aAttr = AttributeReference("a", IntegerType)()
    val bAttr = AttributeReference("b", StringType)()
    val cAttr = AttributeReference("c", StringType)()

    val pruned = PaimonStatistics(Array(splitWithRows(500L)), projectedType, fullType, tableStats)
    val attrs = pruned.catalystColumnStats(Seq(aAttr, bAttr, cAttr))
    assert(attrs.size == 2)
    assert(!attrs.contains(cAttr))
    assert(attrs(aAttr).distinctCount.contains(BigInt(500L)))
    assert(attrs(aAttr).nullCount.contains(BigInt(333L)))
    assert(attrs(bAttr).distinctCount.contains(BigInt(5L)))
    assert(attrs(bAttr).nullCount.contains(BigInt(500L)))

    // Boundary-rounded mixed null ratios become unknown instead of collapsing to 0 or scanRows.
    val singleRow = PaimonStatistics(Array(splitWithRows(1L)), projectedType, fullType, tableStats)
    assert(singleRow.catalystColumnStats(Seq(aAttr))(aAttr).nullCount.isEmpty)

    val sparseNullMap = new JHashMap[String, ColStats[_]]()
    sparseNullMap.put("a", ColStats.newColStats(0, 10000L, 1, 10000, 10L, 4L, 4L))
    sparseNullMap.put("b", ColStats.newColStats(1, 0L, null, null, 10010L, 20L, 20L))
    val sparseNullStats = Optional.of(new stats.Statistics(1L, 0L, 10010L, 100000L, sparseNullMap))
    val sparsePruned =
      PaimonStatistics(Array(splitWithRows(10L)), projectedType, fullType, sparseNullStats)
    val sparseAttrs = sparsePruned.catalystColumnStats(Seq(aAttr, bAttr))
    assert(sparseAttrs(aAttr).nullCount.isEmpty)
    assert(sparseAttrs(bAttr).distinctCount.isEmpty)
    assert(sparseAttrs(bAttr).nullCount.contains(BigInt(10L)))
    assert(sparseAttrs(bAttr).avgLen.contains(20L))

    // Only string and binary columns can safely expose length-only stats to Catalyst.
    val stale = PaimonStatistics(
      Array(splitWithRows(500L)),
      projectedType,
      fullType,
      tableStats,
      statsMatchSnapshot = false)
    val staleAttrs = stale.catalystColumnStats(Seq(aAttr, bAttr))
    assert(!staleAttrs.contains(aAttr))
    assert(staleAttrs(bAttr).distinctCount.isEmpty)
    assert(staleAttrs(bAttr).nullCount.isEmpty)
    assert(staleAttrs(bAttr).avgLen.contains(1L))
    assert(staleAttrs(bAttr).maxLen.contains(1L))

    // Empty scan drops column stats; unknown row count keeps raw column stats.
    val emptyScan = PaimonStatistics(Array.empty, projectedType, fullType, tableStats)
    assert(emptyScan.catalystColumnStats(Seq(aAttr, bAttr)).isEmpty)
    assert(emptyScan.columnStats.isEmpty)

    val unknownRows =
      PaimonStatistics(Array(splitWithRows(-1L)), projectedType, fullType, tableStats)
    assert(unknownRows.catalystColumnStats(Seq(aAttr))(aAttr).nullCount.contains(BigInt(1000L)))

    // Null colStats map is handled safely.
    val nullCols = Optional.of(new stats.Statistics(1L, 0L, 10L, 100L, null))
    val withNullCols =
      PaimonStatistics(Array(splitWithRows(10L)), projectedType, fullType, nullCols)
    assert(withNullCols.catalystColumnStats(Seq(aAttr)).isEmpty)
    assert(withNullCols.sizeInBytes.getAsLong == 10L * (4L + 20L))

    val emptyCols = Optional.of(
      new stats.Statistics(1L, 0L, 10L, 100L, Collections.emptyMap[String, ColStats[_]]()))
    assert(
      PaimonStatistics(Array(splitWithRows(10L)), projectedType, fullType, emptyCols)
        .catalystColumnStats(Seq(aAttr))
        .isEmpty)
  }

  private def splitWithRows(count: Long): Split = new Split {
    override def rowCount(): Long = count

    override def mergedRowCount(): OptionalLong = OptionalLong.empty()
  }

  private def statistics(rowCounts: Long*): PaimonStatistics =
    statistics(OptionalLong.empty(), rowCounts: _*)

  private def statistics(scanRowCount: OptionalLong, rowCounts: Long*): PaimonStatistics = {
    val splits = rowCounts.map(splitWithRows).toArray
    PaimonStatistics(splits, rowType, rowType, Optional.empty(), scanRowCount)
  }
}
