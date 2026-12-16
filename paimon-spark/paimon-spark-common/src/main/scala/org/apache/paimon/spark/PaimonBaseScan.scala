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

import org.apache.paimon.{CoreOptions, Snapshot}
import org.apache.paimon.globalindex.{DataEvolutionBatchScan, GlobalIndexResult, GlobalIndexResultSerializer, IndexedSplit, ScoredGlobalIndexResult}
import org.apache.paimon.partition.PartitionPredicate
import org.apache.paimon.predicate.{Predicate, PredicateBuilder, VectorSearch}
import org.apache.paimon.spark.PostponeMergeOnRead.MergePlan
import org.apache.paimon.spark.metric.SparkMetricRegistry
import org.apache.paimon.spark.read.{BaseScan, BatchReadTagCleanupListener, BinPackingSplits, PaimonStatistics, PaimonSupportsRuntimeFiltering, SparkHybridSearchBuilderImpl, SparkVectorSearchBuilderImpl}
import org.apache.paimon.spark.sources.PaimonMicroBatchStream
import org.apache.paimon.spark.util.OptionUtils
import org.apache.paimon.table.{DataTable, FileStoreTable, InnerTable}
import org.apache.paimon.table.source.{AbstractBatchTableScan, DataSplit, FullTextSearchBuilder, InnerTableScan, Split, VectorRangeRead, VectorSearchBuilder}
import org.apache.paimon.utils.{InstantiationUtil, Range}

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.SQLConfHelper
import org.apache.spark.sql.connector.expressions.NamedReference
import org.apache.spark.sql.connector.metric.{CustomMetric, CustomTaskMetric}
import org.apache.spark.sql.connector.read.{Batch, Statistics}
import org.apache.spark.sql.connector.read.streaming.MicroBatchStream
import org.apache.spark.sql.execution.SQLExecution
import org.apache.spark.sql.types._

import java.util.{Collections, OptionalLong}

import scala.collection.JavaConverters._

abstract class PaimonBaseScan(table: InnerTable)
  extends BaseScan
  with PaimonSupportsRuntimeFiltering
  with SQLConfHelper {

  import PaimonBaseScan._

  private[spark] lazy val paimonMetricsRegistry: SparkMetricRegistry = SparkMetricRegistry()

  @transient private lazy val postponeMergeOnRead = new PostponeMergeOnRead(this)

  protected def getInputSplits: Array[Split] = {
    val baseScan = readBuilder.newScan().asInstanceOf[InnerTableScan]
    val scan = evalGlobalIndexSearch()
      .map(search => withSearchResult(baseScan, search.result, search.snapshot))
      .getOrElse(baseScan)
      .withMetricRegistry(paimonMetricsRegistry)

    val plan = scan.plan()
    registerReadProtectionTagCleanup(scan.readProtectionTagName)
    plan.splits().asScala.toArray
  }

  final private[spark] def registerReadProtectionTagCleanup(tagName: String): Unit = {
    Option(tagName).foreach {
      name =>
        val spark = SparkSession.active
        val executionId =
          Option(spark.sparkContext.getLocalProperty(SQLExecution.EXECUTION_ID_KEY)).map(_.toLong)
        BatchReadTagCleanupListener.getOrCreate(spark).registerCleanup(executionId, name, table)
    }
  }

  private def evalGlobalIndexSearch(): Option[SearchResult] = {
    val globalSearchCount =
      Seq(pushedVectorSearch, pushedHybridSearch, pushedFullTextSearch).count(_.isDefined)
    if (globalSearchCount > 1) {
      throw new UnsupportedOperationException(
        "Cannot push down vector search, hybrid search and full-text search simultaneously.")
    }
    if (globalSearchCount > 0) {
      requireSingleSnapshotForIndexSearch(CoreOptions.fromMap(table.options()))
    }
    pushedVectorSearch
      .map(
        search =>
          evalVectorSearchWithSnapshot(table, search, pushedPartitionFilters, pushedDataFilters))
      .orElse(pushedHybridSearch.map(_ => evalHybridSearch()))
      .orElse(pushedFullTextSearch.map(_ => evalFullTextSearch()))
  }

  override def filterAttributes(): Array[NamedReference] = {
    if (postponeMergeOnRead.enabled) Array.empty else super.filterAttributes()
  }

  private def evalHybridSearch(): SearchResult = {
    val hybridSearch = pushedHybridSearch.get
    val hybridSearchBuilder =
      if (CoreOptions.fromMap(table.options).vectorSearchDistributeEnabled()) {
        new SparkHybridSearchBuilderImpl(table)
      } else {
        table.newHybridSearchBuilder()
      }
    val builder = hybridSearchBuilder
      .withLimit(hybridSearch.limit())
      .withRanker(hybridSearch.ranker())
    hybridSearch.routes().asScala.foreach(route => builder.addRoute(route))
    if (pushedPartitionFilters.nonEmpty) {
      builder.withPartitionFilter(PartitionPredicate.and(pushedPartitionFilters.asJava))
    }
    if (pushedDataFilters.nonEmpty) {
      builder.withFilter(PredicateBuilder.and(pushedDataFilters.asJava))
    }
    val routeResults = builder.routeBuilders().asScala.map {
      route =>
        val search =
          if (route.route().isVector()) {
            readVectorSearch(route.vectorSearchBuilder())
          } else {
            readFullTextSearch(route.fullTextSearchBuilder())
          }
        (builder.toRouteResult(route, search.result), search.snapshot)
    }
    val snapshots = routeResults.flatMap { case (_, snapshot) => Option(snapshot) }
    require(snapshots.map(_.id()).distinct.size <= 1, "Hybrid search routes must use one snapshot.")
    SearchResult(builder.rank(routeResults.map(_._1).asJava), snapshots.headOption.orNull)
  }

  private def evalFullTextSearch(): SearchResult = {
    val fullTextSearch = pushedFullTextSearch.get
    val ftBuilder = table
      .newFullTextSearchBuilder()
      .withQuery(fullTextSearch.column(), fullTextSearch.query())
      .withLimit(fullTextSearch.limit())
    if (pushedPartitionFilters.nonEmpty) {
      ftBuilder.withPartitionFilter(PartitionPredicate.and(pushedPartitionFilters.asJava))
    }
    if (pushedDataFilters.nonEmpty) {
      ftBuilder.withFilter(PredicateBuilder.and(pushedDataFilters.asJava))
    }
    readFullTextSearch(ftBuilder)
  }

  override def toBatch: Batch = {
    if (postponeMergeOnRead.enabled) {
      throw new UnsupportedOperationException(
        "Postpone merge-on-read must be executed by PostponeMergeOnReadExec.")
    }
    ensureNoFullScan()
    val batch = super.toBatch
    if (
      !OptionUtils
        .getOptionString(SparkConnectorOptions.READ_PARQUET_VECTORIZED_ENABLED)
        .toBoolean ||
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
            pb.inputPartitions.forall {
              case p: SimplePaimonInputPartition => p.splits.forall(rawParquet)
              case p: PrefetchPartition => p.splits.forall(rawParquet)
              case _ => false
            } =>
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

  // Version-specific bucket planning bypasses this path when preserving data grouping.
  override protected def getInputPartitions(splits: Array[Split]): Seq[PaimonInputPartition] = {
    val packed = super.getInputPartitions(splits)
    val target =
      OptionUtils.getOptionString(SparkConnectorOptions.READ_PARQUET_TARGET_ROWS_PER_TASK).toLong
    val depth =
      math.min(3, OptionUtils.getOptionString(SparkConnectorOptions.READ_PARQUET_PREFETCH).toInt)
    require(
      target >= 0,
      s"spark.paimon.${SparkConnectorOptions.READ_PARQUET_TARGET_ROWS_PER_TASK.key()} must be non-negative")
    require(
      depth >= 0,
      s"spark.paimon.${SparkConnectorOptions.READ_PARQUET_PREFETCH.key()} must be non-negative")
    if (
      (target == 0 && depth == 0) || packed.isEmpty ||
      !PaimonAppendScan.isSimple(this) || readTableRowType.getFieldCount == 0
    ) return packed

    // A runtime filter can leave just one file in a formerly packed partition.
    // Spark 3.2 may already have eliminated an exchange on the original single
    // partition. Never introduce extra ranges after runtime filtering.
    val fanOut =
      if (target > 0 && pushedRuntimePartitionFilters.isEmpty)
        math.min(16, SparkSession.active.sparkContext.defaultParallelism / packed.size)
      else 1
    if (fanOut < 2 && depth == 0) return packed
    lazy val packing = BinPackingSplits(coreOptions, readRowSizeRatio)
    packed.flatMap {
      part =>
        part.splits match {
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
          case ss
              if depth > 0 && part.isInstanceOf[SimplePaimonInputPartition] &&
                ss.forall(rawParquet) =>
            // Packing can combine all files in one bucket into a single DataSplit.
            // Keep the Spark task intact and open its files in the original order.
            val files = ss.flatMap {
              case ds: DataSplit if ds.dataFiles().size() > 1 =>
                ds.dataFiles().asScala.map(file => packing.copyDataSplit(ds, Seq(file), Nil))
              case single => Seq(single)
            }
            if (files.size > 1) Seq(PrefetchPartition(files, math.min(depth, files.size - 1)))
            else Seq(part)
          case _ => Seq(part)
        }
    }
  }

  override def toMicroBatchStream(checkpointLocation: String): MicroBatchStream = {
    if (PostponeMergeOnRead.enabled(table)) {
      throw new UnsupportedOperationException(
        "Option 'postpone.merge-on-read' is only supported for batch reads.")
    }
    new PaimonMicroBatchStream(table.asInstanceOf[DataTable], readBuilder, checkpointLocation)
  }

  override def estimateStatistics: Statistics = {
    if (postponeMergeOnRead.enabled) {
      val splits =
        planPostponeMerge()
          .map(_.corePlan.splits().asScala.toArray)
          .getOrElse(Array.empty[Split])
      val (tableStats, statsMatchSnapshot) = tableStatisticsWithFreshness(splits)
      return PaimonStatistics(
        splits,
        readTableRowType,
        table.rowType(),
        tableStats,
        statsMatchSnapshot = statsMatchSnapshot)
    }
    if (!canEstimateFromSnapshot) {
      return super.estimateStatistics
    }
    snapshotStatistics.getOrElse(super.estimateStatistics)
  }

  @transient private lazy val snapshotStatistics: Option[PaimonStatistics] = table match {
    case fileStore: FileStoreTable =>
      fileStore.newScan() match {
        case scan: AbstractBatchTableScan =>
          Option(scan.prepareSnapshot()).filter(_.totalRecordCount() > 0).map {
            snapshot =>
              val tableStats = fileStore.statistics(snapshot)
              PaimonStatistics(
                Array.empty[Split],
                SparkTypeUtils.toPaimonRowType(readSchema()),
                fileStore.rowType(),
                tableStats,
                OptionalLong.of(snapshot.totalRecordCount()),
                statsMatchSnapshot = tableStats.isPresent &&
                  PaimonStatistics.matchesSnapshot(fileStore, snapshot, tableStats.get)
              )
          }
        case _ => None
      }
    case _ => None
  }

  private def canEstimateFromSnapshot: Boolean = {
    // Split planning applies query authorization before returning statistics.
    if (
      coreOptions.queryAuthEnabled() || coreOptions.scanBucket() != null ||
      !OptionUtils.readAllowFullScan()
    ) {
      return false
    }
    Seq(
      pushedPartitionFilters,
      pushedBucketFilters,
      pushedDataFilters,
      pushedRuntimePartitionFilters).forall(_.isEmpty) &&
    Seq(pushedLimit, pushedTopN, pushedVectorSearch, pushedHybridSearch, pushedFullTextSearch)
      .forall(_.isEmpty)
  }

  final private[spark] def planPostponeMerge(): Option[MergePlan] = {
    postponeMergeOnRead.plan()
  }

  override def supportedCustomMetrics: Array[CustomMetric] = {
    super.supportedCustomMetrics ++
      Array(
        PaimonPlanningDurationMetric(),
        PaimonScannedSnapshotIdMetric(),
        PaimonScannedManifestsMetric(),
        PaimonSkippedTableFilesMetric()
      )
  }

  override def reportDriverMetrics(): Array[CustomTaskMetric] = {
    paimonMetricsRegistry.buildSparkScanMetrics()
  }

  final protected def ensureNoFullScan(): Unit = ensureNoFullScan(0L, inputSplits.nonEmpty)

  final private[spark] def ensureNoFullScan(
      externallyReadFiles: Long,
      hasDataSplits: => Boolean = true): Unit = {
    if (OptionUtils.readAllowFullScan()) {
      return
    }

    table match {
      case t: FileStoreTable if !t.partitionKeys().isEmpty =>
        val skippedFiles = paimonMetricsRegistry.buildSparkScanMetrics().collectFirst {
          case m: PaimonSkippedTableFilesTaskMetric => m.value
        }
        if (skippedFiles.exists(_ <= externallyReadFiles) && hasDataSplits) {
          throw new RuntimeException("Full scan is not supported.")
        }
      case _ =>
    }
  }
}

object PaimonBaseScan {

  private case class SearchResult(result: GlobalIndexResult, snapshot: Snapshot)

  private[spark] def withSearchResult(
      scan: InnerTableScan,
      result: GlobalIndexResult,
      snapshot: Snapshot): InnerTableScan = scan match {
    case dataEvolution: DataEvolutionBatchScan =>
      dataEvolution.withGlobalIndexResult(result, snapshot)
    case _ => scan.withGlobalIndexResult(result)
  }

  private[spark] def requireSingleSnapshotForIndexSearch(options: CoreOptions): Unit = {
    require(
      !options
        .dataEvolutionEnabled() || options.startupMode() != CoreOptions.StartupMode.INCREMENTAL,
      "Spark index search requires a single snapshot for Data Evolution tables."
    )
  }

  /**
   * Distance-range searches scan every partition the filters admit, and their projections may be
   * served without a regular table scan. Check the full-scan setting up front so that every entry
   * point and projection obeys it.
   */
  private[spark] def requireFullScanForDistanceRange(table: InnerTable, entry: String): Unit = {
    require(
      table.partitionKeys().isEmpty || OptionUtils.readAllowFullScan(),
      s"$entry on partitioned tables requires spark.paimon.read.allow.fullScan=true.")
  }

  private[spark] def evalVectorSearch(
      table: InnerTable,
      vectorSearch: VectorSearch,
      pushedPartitionFilters: Seq[PartitionPredicate],
      pushedDataFilters: Seq[Predicate]): GlobalIndexResult = {
    requireSingleSnapshotForIndexSearch(CoreOptions.fromMap(table.options()))
    evalVectorSearchWithSnapshot(
      table,
      vectorSearch,
      pushedPartitionFilters,
      pushedDataFilters).result
  }

  private def evalVectorSearchWithSnapshot(
      table: InnerTable,
      vectorSearch: VectorSearch,
      pushedPartitionFilters: Seq[PartitionPredicate],
      pushedDataFilters: Seq[Predicate]): SearchResult = {
    val distributed = CoreOptions.fromMap(table.options).vectorSearchDistributeEnabled()
    val vectorSearchBuilder =
      if (distributed) {
        new SparkVectorSearchBuilderImpl(table)
      } else {
        table.newVectorSearchBuilder()
      }
    val vectorBuilder = vectorSearchBuilder
      .withVectorColumn(vectorSearch.fieldName())
      .withLimit(vectorSearch.limit())
      .withOptions(vectorSearch.options())
    if (pushedPartitionFilters.nonEmpty) {
      vectorBuilder.withPartitionFilter(PartitionPredicate.and(pushedPartitionFilters.asJava))
    }
    if (pushedDataFilters.nonEmpty) {
      vectorBuilder.withFilter(PredicateBuilder.and(pushedDataFilters.asJava))
    }
    if (vectorSearch.distanceRange() != null) {
      requireFullScanForDistanceRange(table, "vector_search with distance bounds")
      val rangeRead = vectorBuilder.newVectorRangeRead(vectorSearch.distanceRange())
      val query = vectorSearch.vector()
      return if (distributed) {
        searchRangeTopKInSpark(rangeRead, query, vectorSearch.limit())
      } else {
        val topK = rangeRead.searchTopK(Array(query))
        SearchResult(topK.results().get(0), topK.snapshot())
      }
    }
    val matrix = vectorSearch.multiVector()
    if (matrix == null) {
      vectorBuilder.withVector(vectorSearch.vector())
    } else {
      vectorBuilder.withMultiVector(matrix)
    }
    readVectorSearch(vectorBuilder)
  }

  /**
   * Searches each planned range task in its own Spark task and merges the per-task top-k on the
   * driver. The plan assigns each row ID to exactly one task, so the merged result equals a local
   * search, including the higher-score-first and smaller-row-ID tie-breaking order.
   */
  private def searchRangeTopKInSpark(
      rangeRead: VectorRangeRead,
      query: Array[Float],
      limit: Int): SearchResult = {
    val tasks = rangeRead.plan()
    if (tasks.size() <= 1) {
      val topK = rangeRead.searchTopK(tasks, Array(query))
      return SearchResult(topK.results().get(0), topK.snapshot())
    }
    // Tasks use Java serialization even when the RDD uses Kryo.
    val encodedTasks = tasks.asScala.map(task => InstantiationUtil.serializeObject(task)).toVector
    val remoteResults = SparkSession.active.sparkContext
      .parallelize(encodedTasks, encodedTasks.size)
      .map {
        bytes =>
          val task = InstantiationUtil.deserializeObject[VectorRangeRead.Task](
            bytes,
            Thread.currentThread().getContextClassLoader)
          val result =
            rangeRead.searchTopK(Collections.singletonList(task), Array(query)).results().get(0)
          if (result.results().isEmpty) null
          else new GlobalIndexResultSerializer().serialize(result)
      }
      .collect()
    val serializer = new GlobalIndexResultSerializer()
    val results = remoteResults.filter(_ != null).map(bytes => serializer.deserialize(bytes)).toSeq
    SearchResult(ScoredGlobalIndexResult.merge(results.asJava).topK(limit), tasks.get(0).snapshot())
  }

  private def readVectorSearch(builder: VectorSearchBuilder): SearchResult = {
    val reader = builder.newVectorRead()
    val plan = builder.newVectorScan().scan()
    SearchResult(reader.read(plan), plan.snapshot())
  }

  private def readFullTextSearch(builder: FullTextSearchBuilder): SearchResult = {
    val reader = builder.newFullTextRead()
    val plan = builder.newFullTextScan().scan()
    SearchResult(reader.read(plan), plan.snapshot())
  }
}
