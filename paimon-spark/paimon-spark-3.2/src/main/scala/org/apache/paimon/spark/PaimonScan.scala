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

import org.apache.paimon.globalindex.IndexedSplit
import org.apache.paimon.partition.PartitionPredicate
import org.apache.paimon.predicate.{FullTextSearch, HybridSearch, Predicate, TopN, VectorSearch}
import org.apache.paimon.spark.read.VariantExtractionInfo
import org.apache.paimon.table.InnerTable
import org.apache.paimon.table.source.{DataSplit, Split}
import org.apache.paimon.utils.Range

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.types.StructType

import java.util.Collections

import scala.collection.JavaConverters._

case class PaimonScan(
    table: InnerTable,
    requiredSchema: StructType,
    pushedPartitionFilters: Seq[PartitionPredicate],
    pushedDataFilters: Seq[Predicate],
    override val pushedLimit: Option[Int] = None,
    override val pushedTopN: Option[TopN] = None,
    override val pushedVectorSearch: Option[VectorSearch] = None,
    override val pushedHybridSearch: Option[HybridSearch] = None,
    override val pushedFullTextSearch: Option[FullTextSearch] = None,
    override val pushedVariantExtractions: Map[Seq[String], Seq[VariantExtractionInfo]] = Map.empty,
    override val pushedMapSelectedKeys: Map[String, Seq[String]] = Map.empty,
    preserveDataGrouping: Boolean = false,
    override val pushedBucketFilters: Seq[Predicate] = Seq.empty)
  extends PaimonBaseScan(table) {

  private def rawParquet(split: Split): Boolean = split match {
    case ds: DataSplit if ds.getClass == classOf[DataSplit] =>
      ds.rawConvertible() && !ds.isStreaming && !ds.deletionFiles().isPresent &&
      !ds.dataFiles().isEmpty && ds.dataFiles().asScala.forall(_.fileFormat() == "parquet")
    case _ => false
  }

  override protected def getInputPartitions(splits: Array[Split]): Seq[PaimonInputPartition] = {
    val packed = super.getInputPartitions(splits)
    val target = conf.getConfString("spark.sql.paimon.parquet.targetRowsPerTask", "0").toLong
    if (target <= 0 || packed.isEmpty || !PaimonAppendScan.isSimple(this) || readTableRowType.getFieldCount == 0)
      return packed

    // Each task reopens the file. Only divide it when the packed scan leaves cores idle.
    val fanOut = math.min(16, SparkSession.active.sparkContext.defaultParallelism / packed.size)
    if (fanOut < 2) return packed
    packed.flatMap {
      case SimplePaimonInputPartition(Seq(ds: DataSplit))
          if rawParquet(ds) && ds.dataFiles().size() == 1 &&
            ds.rowCount() > target && ds.rowCount() <= Int.MaxValue =>
        val rows = ds.rowCount()
        val count = math.min(fanOut.toLong, 1L + (rows - 1) / target).toInt
        (0 until count).map {
          i =>
            val range = new Range(rows * i / count, rows * (i + 1) / count - 1)
            PaimonInputPartition(new IndexedSplit(ds, Collections.singletonList(range), null))
        }
      case other => Seq(other)
    }
  }
}
