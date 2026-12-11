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
import org.apache.paimon.Snapshot
import org.apache.paimon.partition.PartitionPredicate
import org.apache.paimon.partition.PartitionPredicate.{AndPartitionPredicate, DefaultPartitionPredicate}
import org.apache.paimon.predicate.{FullTextSearch, HybridSearch, IsNotNull, LeafPredicate, Predicate, PredicateBuilder, TopN, VectorSearch}
import org.apache.paimon.spark.{PaimonBatch, PaimonInputPartition, PaimonNumSplitMetric, PaimonPartitionSizeMetric, PaimonReadBatchTimeMetric, PaimonResultedTableFilesMetric, PaimonResultedTableFilesTaskMetric, PhysicalBucketFilter, SparkTypeUtils}
import org.apache.paimon.spark.schema.PaimonMetadataColumn
import org.apache.paimon.spark.schema.PaimonMetadataColumn._
import org.apache.paimon.spark.util.{OptionUtils, SplitUtils}
import org.apache.paimon.stats.{Statistics => TableStats}
import org.apache.paimon.table.{DelegatedFileStoreTable, FallbackReadFileStoreTable, FileStoreTable, SpecialFields, Table}
import org.apache.paimon.table.BlobDescriptorReadUtils
import org.apache.paimon.table.source.{ReadBuilder, Split}
import org.apache.paimon.table.source.snapshot.TimeTravelUtil
import org.apache.paimon.types.RowType
import org.apache.paimon.utils.TypeUtils

import org.apache.spark.internal.Logging
import org.apache.spark.sql.connector.metric.{CustomMetric, CustomTaskMetric}
import org.apache.spark.sql.connector.read.{Batch, Scan, Statistics, SupportsReportStatistics}
import org.apache.spark.sql.types.StructType

import java.util.{Optional, OptionalLong}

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
  protected def getInputPartitions(splits: Array[Split]): Seq[PaimonInputPartition] = {
    BinPackingSplits(coreOptions, readRowSizeRatio).pack(splits)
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
      if (!coreOptions.rowTrackingEnabled()) {
        throw new UnsupportedOperationException(
          s"Only row-tracking tables support metadata column: $fieldName")
      }
    }
  }

  // Metadata fields are user-visible dependencies: read and authorize only the requested
  // partition fields, including when no ordinary columns are projected.
  private lazy val readRowTypeWithPartitions: RowType = {
    val partitionFields = metadataFields
      .filter(_.name == PARTITION_COLUMN)
      .flatMap(_.dataType.asInstanceOf[StructType].fieldNames)
      .toSet
    TypeUtils.withMissingFields(tableRowType, readTableRowType, partitionFields.asJava)
  }

  // The snapshot split planning should read: resolving the latest one again would cost another
  // catalog lookup, and leave the statistics and the splits describing different snapshots.
  private[paimon] def pinnedScanSnapshot: Option[Snapshot] =
    if (isLatestBatchMode) Option(scanSnapshot) else None

  // In these modes a batch scan reads the latest snapshot whatever travel options are set; other
  // modes resolve their own starting snapshot, so they must not be pinned.
  private def isLatestBatchMode: Boolean = {
    val mode = coreOptions.startupMode()
    mode == CoreOptions.StartupMode.LATEST || mode == CoreOptions.StartupMode.LATEST_FULL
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
    if (pushedDataFilters.nonEmpty) {
      _readBuilder.withFilter(pushedDataFilters.asJava)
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
      dataProjection = dataProjection
    )(uriReaderFactory = uriReaderFactory, blobDescriptorFieldIndices = blobDescriptorFieldIndices)
  }

  def estimateStatistics: Statistics = {
    val (snapshot, paimonStats) = scanSnapshotAndStats
    val tableRowCount =
      if (
        snapshot != null && canUseTableRowCount && paimonStats.isPresent &&
        analyzedSnapshotStats(snapshot, paimonStats.get) &&
        nullCheckedDataFieldsHaveNoNulls(paimonStats.get)
      ) {
        tableRowCountOf(paimonStats.get)
      } else {
        OptionalLong.empty()
      }
    // A read protection tag is created while planning splits; with deferred planning it would
    // appear only at execution, after the pinned snapshot's files may have been expired.
    if (coreOptions.scanPlanAutoTagTimeRetained() != null) {
      inputSplits
    }
    PaimonStatistics(
      () => inputSplits,
      SparkTypeUtils.toPaimonRowType(readSchema()),
      table.rowType(),
      paimonStats,
      tableRowCount = tableRowCount)
  }

  // The statistics file is attached by the ANALYZE commit, but a write racing that ANALYZE lands
  // between the statistics computation and the commit, so the count is exact only when the
  // statistics cover the analyzed data snapshot, one commit below, and cover it entirely: a
  // narrowed analysis (for example a single bucket) still produces that relationship.
  private def analyzedSnapshotStats(snapshot: Snapshot, stats: TableStats): Boolean = {
    snapshot.commitKind() == Snapshot.CommitKind.ANALYZE &&
    stats.snapshotId() == snapshot.id() - 1 &&
    java.lang.Boolean.TRUE.equals(stats.wholeSnapshot())
  }

  // One snapshot resolution per scan instance, shared with split planning and resolved the way
  // the scan itself resolves: explicit latest modes take the head even with travel options set.
  @transient private lazy val scanSnapshot: Snapshot = table match {
    case fileStoreTable: FileStoreTable => TimeTravelUtil.batchScanSnapshot(fileStoreTable)
    case _ => null
  }

  // The statistics read goes through the table's shared statistics cache, so repeat scans do not
  // re-read the statistics file.
  @transient private lazy val scanSnapshotAndStats: (Snapshot, Optional[TableStats]) =
    table match {
      case fileStoreTable: FileStoreTable =>
        if (scanSnapshot == null) {
          (null, Optional.empty[TableStats]())
        } else {
          (scanSnapshot, fileStoreTable.statistics(scanSnapshot))
        }
      case _ =>
        (null, table.statistics())
    }

  // A null-checked partition field reduces the row count by its column null count; without that
  // statistic the count cannot be corrected, so splits must be planned again.
  private def tableRowCountOf(stats: TableStats): OptionalLong = {
    val mergedRecordCount = stats.mergedRecordCount()
    if (!mergedRecordCount.isPresent || mergedRecordCount.getAsLong < 0) {
      OptionalLong.empty()
    } else {
      nullCheckedPartitionFields match {
        case Some(fields) if fields.size == 1 =>
          val colStats = stats.colStats().get(fields.head)
          if (colStats == null) {
            OptionalLong.empty()
          } else {
            val nullCount = colStats.nullCount()
            if (!nullCount.isPresent || nullCount.getAsLong < 0) {
              OptionalLong.empty()
            } else {
              OptionalLong.of(Math.max(0L, mergedRecordCount.getAsLong - nullCount.getAsLong))
            }
          }
        case _ => mergedRecordCount
      }
    }
  }

  // Row-count-affecting pushdown (partition/bucket pruning, limit, TopN, runtime filters, data
  // predicates that can skip files) must keep the split-based row count. Null checks from join
  // planning cannot skip a file unless it is entirely null, so the table row count stays a safe
  // estimate for them.
  protected def canUseTableRowCount: Boolean = {
    isFullSnapshotScan &&
    pushedBucketFilters.isEmpty &&
    pushedLimit.isEmpty &&
    pushedTopN.isEmpty &&
    pushedRuntimePartitionFilters.isEmpty &&
    pushedVectorSearch.isEmpty &&
    pushedHybridSearch.isEmpty &&
    pushedFullTextSearch.isEmpty &&
    pushedDataFilters.forall(isNullCheck) &&
    nullCheckedPartitionFields.exists(_.size <= 1)
  }

  // An all-null file is skipped by a null check on its column, so the whole-table count is safe
  // for data-column null checks only when those columns have no nulls anywhere; otherwise the
  // planned splits see fewer rows than the statistics report.
  private def nullCheckedDataFieldsHaveNoNulls(stats: TableStats): Boolean = {
    val fields = nullCheckedDataFields
    fields.isEmpty || fields.forall {
      field =>
        val colStats = stats.colStats().get(field)
        colStats != null && colStats.nullCount().isPresent && colStats.nullCount().getAsLong == 0
    }
  }

  private def nullCheckedDataFields: Set[String] =
    pushedDataFilters.toSeq
      .flatMap(PredicateBuilder.splitAnd(_).asScala)
      .collect {
        case leaf: LeafPredicate if isNotNullLeaf(leaf) => leaf.fieldRefOptional().get().name()
      }
      .toSet

  // The row count describes only a full read of one snapshot; these modes and options narrow or
  // reinterpret the scan, and query authorization also hides rows.
  private def isFullSnapshotScan: Boolean = {
    val mode = coreOptions.startupMode()
    (mode == CoreOptions.StartupMode.LATEST ||
      mode == CoreOptions.StartupMode.LATEST_FULL ||
      mode == CoreOptions.StartupMode.FROM_SNAPSHOT ||
      mode == CoreOptions.StartupMode.FROM_SNAPSHOT_FULL) &&
    coreOptions.scanBucket() == null &&
    !coreOptions.queryAuthEnabled() &&
    !isFallbackReadTable(table) &&
    !coreOptions.toConfiguration.getOptional(CoreOptions.SCAN_BOUNDED_WATERMARK).isPresent &&
    !coreOptions.toConfiguration.getOptional(CoreOptions.INCREMENTAL_TO_AUTO_TAG).isPresent
  }

  // A fallback table may sit under options-carrying delegating tables.
  private def isFallbackReadTable(table: Table): Boolean = table match {
    case fallback: FallbackReadFileStoreTable => true
    case delegated: DelegatedFileStoreTable => isFallbackReadTable(delegated.wrapped())
    case _ => false
  }

  // None when a partition predicate is not a null check, or null checks name more than one
  // partition field; such predicates prune partitions and need split row counts.
  private def nullCheckedPartitionFields: Option[Set[String]] = {
    val fields = pushedPartitionFilters.map(nullCheckedPartitionField)
    if (fields.exists(_.isEmpty)) {
      None
    } else {
      Some(fields.flatten.toSet)
    }
  }

  private def nullCheckedPartitionField(predicate: PartitionPredicate): Option[String] =
    predicate match {
      case and: AndPartitionPredicate =>
        val fields = and.predicates().asScala.map(nullCheckedPartitionField)
        if (fields.exists(_.isEmpty)) {
          None
        } else {
          val names = fields.flatten.toSet
          if (names.size == 1) names.headOption else None
        }
      case default: DefaultPartitionPredicate => nullCheckedField(default.predicate())
      case _ => None
    }

  private def nullCheckedField(predicate: Predicate): Option[String] = {
    val leaves = PredicateBuilder.splitAnd(predicate).asScala
    if (leaves.forall(isNullCheck)) {
      val fields = leaves.collect {
        case leaf: LeafPredicate if leaf.fieldRefOptional().isPresent =>
          leaf.fieldRefOptional().get().name()
      }.toSet
      if (fields.size == 1) fields.headOption else None
    } else {
      None
    }
  }

  private def isNullCheck(predicate: Predicate): Boolean =
    PredicateBuilder.splitAnd(predicate).asScala.forall(isNotNullLeaf)

  // A null check on a transform, such as IsNotNull(UPPER(p)), is not a plain field null check.
  private def isNotNullLeaf(predicate: Predicate): Boolean = predicate match {
    case leaf: LeafPredicate =>
      leaf.fieldRefOptional().isPresent && leaf.function().isInstanceOf[IsNotNull]
    case _ => false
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
