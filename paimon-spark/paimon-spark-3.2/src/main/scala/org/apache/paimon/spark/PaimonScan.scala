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
import org.apache.spark.sql.connector.read.Batch
import org.apache.spark.sql.types._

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

  override def toBatch: Batch = {
    val batch = super.toBatch
    if (
      !conf.getConfString("spark.sql.paimon.vectorized", "false").toBoolean ||
      !PaimonAppendScan.isSimple(this) || requiredSchema.isEmpty || !requiredSchema.fields.forall(
        _.dataType match {
          case IntegerType | LongType | ShortType | FloatType | DoubleType | ByteType | DateType |
              BooleanType | StringType | _: DecimalType =>
            true
          case _ => false
        })
    ) return batch
    batch match {
      case pb: PaimonBatch
          if pb.dataProjection == null && pb.inputPartitions.nonEmpty &&
            pb.inputPartitions.forall(_.splits.forall(rawParquet)) =>
        PaimonColumnarBatch(pb, readSchema())
      case _ => batch
    }
  }

  private def rawParquet(split: Split): Boolean = split match {
    case ds: DataSplit if ds.getClass == classOf[DataSplit] =>
      ds.rawConvertible() && !ds.isStreaming && !ds.deletionFiles().isPresent &&
      !ds.dataFiles().isEmpty && ds.dataFiles().asScala.forall(_.fileFormat() == "parquet")
    case _ => false
  }

  override protected def getInputPartitions(splits: Array[Split]): Seq[PaimonInputPartition] = {
    val packed = super.getInputPartitions(splits)
    val target = conf.getConfString("spark.sql.paimon.parquet.targetRowsPerTask", "0").toLong
    val depth = math.min(3, conf.getConfString("spark.sql.paimon.parquet.prefetch", "0").toInt)
    if (
      (target <= 0 && depth <= 0) || packed.isEmpty ||
      !PaimonAppendScan.isSimple(this) || readTableRowType.getFieldCount == 0
    ) return packed

    // Only fan out under-parallelized scans. Each task still opens its own Parquet footer.
    val fanOut =
      if (target > 0)
        math.min(16, SparkSession.active.sparkContext.defaultParallelism / packed.size)
      else 1
    if (fanOut < 2 && depth <= 0) return packed
    packed.flatMap {
      part =>
        part.splits match {
          case ss
              if depth > 0 && ss.size > 1 && part.isInstanceOf[SimplePaimonInputPartition] &&
                ss.forall(rawParquet) =>
            Seq(PrefetchPartition(ss, math.min(depth, ss.size - 1)))
          case Seq(ds: DataSplit)
              if fanOut >= 2 && part.isInstanceOf[SimplePaimonInputPartition] &&
                rawParquet(ds) && ds.dataFiles().size() == 1 &&
                ds.rowCount() > target && ds.rowCount() <= Int.MaxValue =>
            val rows = ds.rowCount()
            val count = math.min(fanOut.toLong, 1L + (rows - 1) / target).toInt
            (0 until count).map {
              i =>
                val range = new Range(rows * i / count, rows * (i + 1) / count - 1)
                PaimonInputPartition(new IndexedSplit(ds, Collections.singletonList(range), null))
            }
          case _ => Seq(part)
        }
    }
  }
}
