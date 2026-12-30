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

import org.apache.paimon.CoreOptions
import org.apache.paimon.partition.PartitionPredicate
import org.apache.paimon.predicate.{FullTextSearch, HybridSearch, Predicate, PredicateBuilder, TopN, VectorSearch}
import org.apache.paimon.spark.{PaimonBatch, PaimonInputPartition, PaimonNumSplitMetric, PaimonPartitionSizeMetric, PaimonReadBatchTimeMetric, PaimonResultedTableFilesMetric, PaimonResultedTableFilesTaskMetric, PhysicalBucketFilter, SparkTypeUtils}
import org.apache.paimon.spark.schema.PaimonMetadataColumn
import org.apache.paimon.spark.schema.PaimonMetadataColumn._
import org.apache.paimon.spark.util.{OptionUtils, SplitUtils}
import org.apache.paimon.stats
import org.apache.paimon.table.{BucketMode, FallbackReadFileStoreTable, FileStoreTable, KnownSplitsTable, SpecialFields, Table}
import org.apache.paimon.table.BlobDescriptorReadUtils
import org.apache.paimon.table.source.{DataSplit, ReadBuilder, Split}
import org.apache.paimon.table.source.snapshot.TimeTravelUtil
import org.apache.paimon.types.RowType
import org.apache.paimon.utils.TypeUtils

import org.apache.spark.internal.Logging
import org.apache.spark.sql.connector.metric.{CustomMetric, CustomTaskMetric}
import org.apache.spark.sql.connector.read.{Batch, Scan, Statistics, SupportsReportStatistics}
import org.apache.spark.sql.types.StructType

import java.util.Optional

import scala.collection.JavaConverters._
import scala.collection.mutable.ListBuffer

/** Base scan. */
trait BaseScan extends Scan with SupportsReportStatistics with Logging {

  def table: Table

  // Column pruning
  def requiredSchema: StructType

  // Push down
  def pushedPartitionFilters: Seq[PartitionPredicate]
  def pushedDataFilters: Seq[Predicate]
  def pushedBucketFilters: Seq[Predicate] = Seq.empty
  def pushedLimit: Option[Int] = None
  def pushedTopN: Option[TopN] = None
  def pushedVectorSearch: Option[VectorSearch] = None
  def pushedHybridSearch: Option[HybridSearch] = None
  def pushedFullTextSearch: Option[FullTextSearch] = None
  def pushedVariantExtractions: Map[Seq[String], Seq[VariantExtractionInfo]] = Map.empty
  def pushedMapSelectedKeys: Map[String, Seq[String]] = Map.empty

  // Runtime push down: appended under the scan's monitor, read as a snapshot.
  private val runtimePartitionFilters: ListBuffer[PartitionPredicate] = ListBuffer.empty

  /** Snapshot of the accumulated runtime partition filters. */
  def pushedRuntimePartitionFilters: Seq[PartitionPredicate] = synchronized {
    runtimePartitionFilters.toList
  }

  protected def appendRuntimePartitionFilters(filters: Seq[PartitionPredicate]): Unit =
    synchronized {
      runtimePartitionFilters.appendAll(filters)
    }

  // Input splits and partitions
  def inputSplits: Array[Split] = getInputSplits
  def inputPartitions: Seq[PaimonInputPartition] = getInputPartitions(inputSplits)

  protected def getInputSplits: Array[Split]
  protected def parquetPrefetchDepth: Int = 0

  protected def getInputPartitions(splits: Array[Split]): Seq[PaimonInputPartition] = {
    BinPackingSplits(coreOptions, readRowSizeRatio).pack(splits, parquetPrefetchDepth)
  }

  val coreOptions: CoreOptions = CoreOptions.fromMap(table.options())

  lazy val tableRowType: RowType = {
    if (
      coreOptions
        .rowTrackingEnabled() && !table.rowType().containsField(SpecialFields.ROW_ID.name())
    ) {
      SpecialFields.rowTypeWithRowTracking(table.rowType())
    } else {
      table.rowType()
    }
  }

  /**
   * Pruned read RowType, with variant fields rewritten if variant pushdown was accepted, with
   * accepted nested field pushdowns rewritten.
   */
  private[paimon] val (readTableRowType, metadataFields) = {
    requiredSchema.fields.foreach(f => checkMetadataColumn(f.name))
    val (_requiredTableFields, _metadataFields) =
      requiredSchema.fields.partition(field => tableRowType.containsField(field.name))
    val pruned =
      SparkTypeUtils.prunePaimonRowType(StructType(_requiredTableFields), tableRowType)
    val withVariants =
      if (pushedVariantExtractions.isEmpty) pruned
      else VariantPushDownUtils.rewriteRowType(pruned, pushedVariantExtractions)
    val withMapSelectedKeys =
      if (pushedMapSelectedKeys.isEmpty) withVariants
      else MapSelectedKeysPushDownUtils.rewriteRowType(withVariants, pushedMapSelectedKeys)
    (withMapSelectedKeys, _metadataFields)
  }

  private def checkMetadataColumn(fieldName: String): Unit = {
    if (PATH_AND_INDEX_META_COLUMNS.contains(fieldName)) {
      if (!table.primaryKeys().isEmpty && !coreOptions.deletionVectorsEnabled()) {
        // Here we only issue a warning because after full compaction, primary-key tables can query the
        // index and file path too.
        logWarning(
          s"Only non-primary-key or deletion-vector or full compacted tables support metadata column: $fieldName")
      }
    }

    if (ROW_TRACKING_META_COLUMNS.contains(fieldName)) {
      val physicalPosition = fieldName == ROW_ID_COLUMN && !table.primaryKeys().isEmpty &&
        pushedVectorSearch.exists(_.distanceRange() != null)
      if (!coreOptions.rowTrackingEnabled() && !physicalPosition) {
        throw new UnsupportedOperationException(
          s"Only row-tracking tables support metadata column: $fieldName")
      }
    }
  }

  private lazy val charKeyBucketColumn = PaimonMetadataColumn.charKeyBucketColumn(table)

  private lazy val needsCharKeyBucketMetadata: Boolean =
    metadataFields.exists(_.name == charKeyBucketColumn.name)

  private def collectBranchTables(fileStore: FileStoreTable): Seq[FileStoreTable] =
    fileStore match {
      case fallback: FallbackReadFileStoreTable =>
        collectBranchTables(fallback.wrapped()) ++ collectBranchTables(fallback.other())
      case other => Seq(other)
    }

  private lazy val fileStoreTable: Option[FileStoreTable] = table match {
    case fileStore: FileStoreTable => Some(fileStore)
    case known: KnownSplitsTable =>
      known.origin() match {
        case fileStore: FileStoreTable => Some(fileStore)
        case _ => None
      }
    case _ => None
  }

  private lazy val charKeyVerifyTable: Option[FileStoreTable] =
    if (needsCharKeyBucketMetadata) fileStoreTable else None

  // Metadata fields are user-visible dependencies: read and authorize only the requested
  // partition fields, including when no ordinary columns are projected.
  private lazy val readRowTypeWithPartitions: RowType = {
    val partitionFields = metadataFields
      .filter(_.name == PARTITION_COLUMN)
      .flatMap(_.dataType.asInstanceOf[StructType].fieldNames)
      .toSet
    val charKeyFields = charKeyVerifyTable
      .map {
        fileStore =>
          collectBranchTables(fileStore)
            .flatMap {
              branch =>
                branch.bucketMode() match {
                  case BucketMode.HASH_DYNAMIC =>
                    branch.schema().trimmedPrimaryKeys().asScala
                  case BucketMode.HASH_FIXED | BucketMode.POSTPONE_MODE =>
                    branch.schema().bucketKeys().asScala
                  case _ => Seq.empty
                }
            }
            .filter(tableRowType.containsField)
            .toSet
      }
      .getOrElse(Set.empty[String])
    TypeUtils.withMissingFields(
      tableRowType,
      readTableRowType,
      (partitionFields ++ charKeyFields).asJava)
  }

  private lazy val effectiveDataFilters: Seq[Predicate] = {
    val branchTables = fileStoreTable.map(collectBranchTables).getOrElse(Seq.empty)
    val clusteringBranches = branchTables.filter(_.coreOptions().pkClusteringMergeOnRead())
    if (pushedDataFilters.nonEmpty && needsCharKeyBucketMetadata && clusteringBranches.nonEmpty) {
      // Pushing value predicates into clustered files hides older versions of a key, forcing
      // MergeFileSplitRead to clear per-key CHAR provenance for the whole split. Keep only
      // key predicates here and let Spark apply value predicates after merging.
      val commonTrimmedPrimaryKeys = clusteringBranches
        .map(_.schema().trimmedPrimaryKeys().asScala.toSet)
        .reduce(_ intersect _)
      val nonPrimaryKeys =
        tableRowType.getFieldNames.asScala.filterNot(commonTrimmedPrimaryKeys.contains).toSet
      pushedDataFilters.flatMap(PredicateBuilder.splitAnd(_).asScala).filterNot {
        predicate => PredicateBuilder.containsFields(predicate, nonPrimaryKeys.asJava)
      }
    } else {
      pushedDataFilters
    }
  }

  private lazy val initialReadBuilder: ReadBuilder = buildReadBuilder(pushedPartitionFilters)

  /**
   * The scan's ReadBuilder; runtime filtering swaps in a rebuilt instance, so readers pairing it
   * with inputPartitions must use batchInputPartitionsAndReadBuilder.
   */
  def readBuilder: ReadBuilder = initialReadBuilder

  /** Builds a ReadBuilder; runtime filtering rebuilds one instead of mutating the previous. */
  protected def buildReadBuilder(partitionFilters: Seq[PartitionPredicate]): ReadBuilder = {
    val _readBuilder = table.newReadBuilder().withReadType(readRowTypeWithPartitions)
    if (partitionFilters.nonEmpty) {
      _readBuilder.withPartitionFilter(PartitionPredicate.and(partitionFilters.asJava))
    }
    if (effectiveDataFilters.nonEmpty) {
      _readBuilder.withFilter(effectiveDataFilters.asJava)
    }
    PhysicalBucketFilter.push(
      _readBuilder,
      pushedBucketFilters,
      Option(coreOptions.scanBucket()).map(_.intValue()))
    pushedLimit.foreach(_readBuilder.withLimit)
    pushedTopN.foreach(_readBuilder.withTopN)
    _readBuilder.dropStats()
  }

  /** Partitions and ReadBuilder of the same filter generation, published together by toBatch. */
  protected def batchInputPartitionsAndReadBuilder: (Seq[PaimonInputPartition], ReadBuilder) = {
    (inputPartitions, readBuilder)
  }

  override def readSchema(): StructType = {
    // Preserve Spark's nullability for ordinary columns: a partition column declared NOT NULL
    // in storage can be nullable in the relation schema because of a column mask.
    val dataFields = SparkTypeUtils.fromPaimonRowType(readTableRowType).fields.map {
      field => field.copy(nullable = requiredSchema(field.name).nullable)
    }
    val _readSchema = StructType(dataFields ++ metadataFields)
    if (!_readSchema.equals(requiredSchema)) {
      logInfo(
        s"Actual readSchema: ${_readSchema} is not equal to spark pushed requiredSchema: $requiredSchema")
    }
    _readSchema
  }

  override def toBatch: Batch = {
    val metadataColumns = metadataFields.map {
      case field if field.name == charKeyBucketColumn.name => charKeyBucketColumn
      case field if field.name == PARTITION_COLUMN =>
        // Preserve nested column pruning in both the output struct and its read dependencies.
        PaimonMetadataColumn.PARTITION(field.dataType)
      case field =>
        PaimonMetadataColumn.get(field.name, SparkTypeUtils.toSparkPartitionType(table))
    }
    val dataProjection =
      if (readRowTypeWithPartitions == readTableRowType) null
      else readRowTypeWithPartitions.getFieldIndices(readTableRowType.getFieldNames)
    val blobAsDescriptor = coreOptions.blobAsDescriptor()
    val blobDescriptorFieldIndices =
      BlobDescriptorReadUtils.blobDescriptorFieldIndices(
        table,
        readRowTypeWithPartitions,
        blobAsDescriptor)
    val uriReaderFactory =
      BlobDescriptorReadUtils.createUriReaderFactory(table, blobDescriptorFieldIndices)
    val (batchPartitions, batchReadBuilder) = batchInputPartitionsAndReadBuilder
    PaimonBatch(
      inputPartitions = batchPartitions,
      readBuilder = batchReadBuilder,
      blobAsDescriptor = blobAsDescriptor,
      metadataColumns = metadataColumns,
      dataProjection = dataProjection,
      charKeyVerifyTable = charKeyVerifyTable
    )(uriReaderFactory = uriReaderFactory, blobDescriptorFieldIndices = blobDescriptorFieldIndices)
  }

  protected def tableStatisticsWithFreshness(
      splits: Array[Split]): (Optional[stats.Statistics], Boolean) = {
    table match {
      case fileStore: FileStoreTable =>
        val snapshot = TimeTravelUtil.tryTravelOrLatest(fileStore)
        val tableStats = fileStore.statistics(snapshot)
        val splitSnapshotMismatch = snapshot != null && splits.exists {
          case ds: DataSplit => ds.snapshotId() > 0L && ds.snapshotId() != snapshot.id()
          case _ => false
        }
        val matches =
          tableStats.isPresent && !splitSnapshotMismatch &&
            PaimonStatistics.matchesSnapshot(fileStore, snapshot, tableStats.get)
        (tableStats, matches)
      case _ =>
        (table.statistics(), true)
    }
  }

  def estimateStatistics: Statistics = {
    val splits = inputSplits
    val (tableStats, statsMatchSnapshot) = tableStatisticsWithFreshness(splits)
    PaimonStatistics(
      splits,
      SparkTypeUtils.toPaimonRowType(readSchema()),
      table.rowType(),
      tableStats,
      statsMatchSnapshot = statsMatchSnapshot)
  }

  def readRowSizeRatio: Double = {
    if (OptionUtils.sourceSplitTargetSizeWithColumnPruning()) {
      estimateStatistics match {
        case stats: PaimonStatistics => stats.readRowSizeRatio
        case _ => 1.0
      }
    } else {
      1.0
    }
  }

  override def supportedCustomMetrics: Array[CustomMetric] = {
    Array(
      PaimonNumSplitMetric(),
      PaimonPartitionSizeMetric(),
      PaimonReadBatchTimeMetric(),
      PaimonResultedTableFilesMetric()
    )
  }

  override def reportDriverMetrics(): Array[CustomTaskMetric] = {
    val filesCount = inputSplits.map(SplitUtils.dataFileCount).sum
    Array(
      PaimonResultedTableFilesTaskMetric(filesCount)
    )
  }

  override def description(): String = {
    val pushedPartitionFiltersStr = if (pushedPartitionFilters.nonEmpty) {
      ", PartitionFilters: [" + pushedPartitionFilters.mkString(",") + "]"
    } else {
      ""
    }
    val pushedRuntimePartitionFiltersStr = if (pushedRuntimePartitionFilters.nonEmpty) {
      ", RuntimePartitionFilters: [" + pushedRuntimePartitionFilters.mkString(",") + "]"
    } else {
      ""
    }
    val pushedDataFiltersStr = if (pushedDataFilters.nonEmpty) {
      ", DataFilters: [" + pushedDataFilters.mkString(",") + "]"
    } else {
      ""
    }
    val pushedBucketFiltersStr = if (pushedBucketFilters.nonEmpty) {
      s", BucketFilters: [${pushedBucketFilters.mkString(",")}]"
    } else {
      ""
    }
    val pushedVariantsStr =
      if (pushedVariantExtractions.isEmpty) ""
      else
        VariantPushDownUtils
          .describeRewrittenRowType(readTableRowType)
          .map(s => s", PushedVariants: [$s]")
          .getOrElse("")
    val pushedMapSelectedKeysStr =
      if (pushedMapSelectedKeys.isEmpty) ""
      else
        MapSelectedKeysPushDownUtils
          .describeRewrittenRowType(readTableRowType)
          .map(s => s", PushedMapSelectedKeys: [$s]")
          .getOrElse("")
    s"${getClass.getSimpleName}: [${table.name}]" +
      pushedPartitionFiltersStr +
      pushedRuntimePartitionFiltersStr +
      pushedDataFiltersStr +
      pushedBucketFiltersStr +
      pushedTopN.map(topN => s", TopN: [$topN]").getOrElse("") +
      pushedLimit.map(limit => s", Limit: [$limit]").getOrElse("") +
      pushedVectorSearch.map(vs => s", VectorSearch: [$vs]").getOrElse("") +
      pushedHybridSearch.map(hs => s", HybridSearch: [$hs]").getOrElse("") +
      pushedFullTextSearch.map(fts => s", FullTextSearch: [$fts]").getOrElse("") +
      pushedVariantsStr +
      pushedMapSelectedKeysStr
  }
}
