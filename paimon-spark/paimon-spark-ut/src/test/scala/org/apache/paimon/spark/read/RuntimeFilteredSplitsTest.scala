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

import org.apache.paimon.catalog.TableQueryAuthResult
import org.apache.paimon.data.{BinaryRow, BinaryString}
import org.apache.paimon.globalindex.IndexedSplit
import org.apache.paimon.partition.PartitionPredicate
import org.apache.paimon.predicate.ConcatTransform
import org.apache.paimon.table.FallbackReadFileStoreTable
import org.apache.paimon.table.source.{DataSplit, QueryAuthSplit, SingletonSplit, Split}
import org.apache.paimon.types.{DataType, DataTypes, RowType}
import org.apache.paimon.utils.{JsonSerdeUtil, Range}

import org.scalatest.funsuite.AnyFunSuite

import java.util.{Collections, OptionalLong}

import scala.collection.JavaConverters._

class RuntimeFilteredSplitsTest extends AnyFunSuite {

  private val partitionType = RowType.of(Array[DataType](DataTypes.INT()), Array("pt"))

  private def onlyPartition(value: Int): PartitionPredicate =
    PartitionPredicate.fromMultiple(partitionType, Seq(BinaryRow.singleColumn(value)).asJava)

  private def dataSplit(partition: Int): DataSplit =
    DataSplit
      .builder()
      .withSnapshot(1)
      .withPartition(BinaryRow.singleColumn(partition))
      .withBucket(0)
      .withBucketPath("bucket-0")
      .withDataFiles(Collections.emptyList())
      .build()

  test("keeps the splits of the partitions the predicate accepts") {
    val splits: Array[Split] = Array(
      dataSplit(1),
      FallbackReadFileStoreTable.toFallbackSplit(dataSplit(2), true),
      new QueryAuthSplit(dataSplit(1), null),
      FallbackReadFileStoreTable.toFallbackSplit(new QueryAuthSplit(dataSplit(2), null), false),
      new IndexedSplit(dataSplit(1), Collections.singletonList(new Range(0, 0)), null)
    )

    val kept = RuntimeFilteredSplits.filter(splits, onlyPartition(1), Set("pt"))

    assert(kept.map(_.toSeq) == Some(Seq(splits(0), splits(2), splits(4))))
  }

  private def masking(column: String): TableQueryAuthResult = {
    val mask = new ConcatTransform(Collections.singletonList(BinaryString.fromString("***")))
    new TableQueryAuthResult(null, Collections.singletonMap(column, JsonSerdeUtil.toFlatJson(mask)))
  }

  test("returns None when a split masks a partition key") {
    val splits: Array[Split] = Array(dataSplit(1), new QueryAuthSplit(dataSplit(1), masking("pt")))

    assert(RuntimeFilteredSplits.filter(splits, onlyPartition(1), Set("pt")).isEmpty)
  }

  test("returns None when a fallback split wraps a split that masks a partition key") {
    val masked = new QueryAuthSplit(dataSplit(1), masking("pt"))
    val splits: Array[Split] =
      Array(dataSplit(1), FallbackReadFileStoreTable.toFallbackSplit(masked, true))

    assert(RuntimeFilteredSplits.filter(splits, onlyPartition(1), Set("pt")).isEmpty)
  }

  test("filters splits whose masks cover no field the predicate references") {
    val splits: Array[Split] = Array(
      new QueryAuthSplit(dataSplit(1), masking("payload")),
      new QueryAuthSplit(dataSplit(2), masking("payload")))

    val kept = RuntimeFilteredSplits.filter(splits, onlyPartition(1), Set("pt"))

    assert(kept.map(_.toSeq) == Some(Seq(splits(0))))
  }

  test("keeps an empty plan empty") {
    assert(
      RuntimeFilteredSplits.filter(Array.empty, onlyPartition(1), Set("pt")).map(_.toSeq) ==
        Some(Seq.empty))
  }

  test("returns None when a split has no known partition") {
    val unknown = new SingletonSplit {
      override def mergedRowCount(): OptionalLong = OptionalLong.empty()
    }
    val splits: Array[Split] = Array(dataSplit(1), unknown)

    assert(RuntimeFilteredSplits.filter(splits, onlyPartition(1), Set("pt")).isEmpty)
  }
}
