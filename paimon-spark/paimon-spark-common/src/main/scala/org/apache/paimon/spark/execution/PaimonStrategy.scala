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

package org.apache.paimon.spark.execution

import org.apache.paimon.{CoreOptions, Snapshot}
import org.apache.paimon.data.BinaryRow
import org.apache.paimon.globalindex.{GlobalIndexResult, IndexedSplit, ScoredGlobalIndexResult}
import org.apache.paimon.options.Options
import org.apache.paimon.partition.PartitionPredicate
import org.apache.paimon.partition.PartitionPredicate.splitPartitionPredicatesAndDataPredicates
import org.apache.paimon.predicate.{Predicate, PredicateBuilder, VectorDistanceRange}
import org.apache.paimon.spark.{PaimonBaseScan, PaimonRecordReaderIterator, PaimonScan, PostponeMergeInputScan, PostponeMergeOnRead, SparkCatalog, SparkConnectorOptions, SparkGenericCatalog, SparkTable, SparkUtils}
import org.apache.paimon.spark.catalog.{SparkBaseCatalog, SupportView}
import org.apache.paimon.spark.catalyst.analysis.ResolvedPaimonView
import org.apache.paimon.spark.catalyst.optimizer.PushDownMapSelectedKeys
import org.apache.paimon.spark.catalyst.optimizer.RepartitionLateralVectorSearchInput
import org.apache.paimon.spark.catalyst.plans.logical.{CopyIntoLocationCommand, CopyIntoLocationSource, CopyIntoTableCommand, CreateOrReplaceTagCommand, CreatePaimonView, DeleteTagCommand, DropPaimonView, LateralVectorSearch, PaimonCallCommand, PaimonDropPartitions, PaimonTableValuedFunctions, RenameTagCommand, ResolvedIdentifier, ShowPaimonViews, ShowTagsCommand, TruncatePaimonTableWithFilter, VectorRangeSearch}
import org.apache.paimon.spark.data.SparkInternalRow
import org.apache.paimon.spark.format.PaimonFormatTable
import org.apache.paimon.spark.read.{VectorRangeSearchStream, VectorSearchResultUtils}
import org.apache.paimon.spark.schema.PaimonMetadataColumn
import org.apache.paimon.spark.util.OptionUtils
import org.apache.paimon.table.{FileStoreTable, InnerTable, SpecialFields, Table}
import org.apache.paimon.table.source.{BatchVectorSearchBuilder, CentroidVectorSearchPlan, DataSplit, InnerTableScan, PrimaryKeyScoredResult, PrimaryKeySearchPosition, ReadBuilder, VectorRangeRead}
import org.apache.paimon.types.RowType
import org.apache.paimon.utils.{InstantiationUtil, RoaringNavigableMap64}

import org.apache.spark.TaskContext
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.analysis.{ResolvedNamespace, ResolvedTable}
import org.apache.spark.sql.catalyst.expressions.{And, Attribute, AttributeSet, Expression, GenericInternalRow, JoinedRow, PredicateHelper, UnsafeProjection}
import org.apache.spark.sql.catalyst.optimizer.BuildRight
import org.apache.spark.sql.catalyst.planning.PhysicalOperation
import org.apache.spark.sql.catalyst.plans.logical.{AddPartitions, CreateTableAsSelect, DescribeRelation, DropPartitions, LogicalPlan, OneRowRelation, RepairTable, ReplaceTable, ReplaceTableAsSelect, ShowCreateTable}
import org.apache.spark.sql.catalyst.plans.physical.{Distribution, UnspecifiedDistribution}
import org.apache.spark.sql.catalyst.util.ArrayData
import org.apache.spark.sql.connector.catalog.{Identifier, PaimonLookupCatalog, TableCatalog}
import org.apache.spark.sql.execution.{FilterExec, GlobalLimitExec, LeafExecNode, PaimonDescribeTableExec, ProjectExec, SparkPlan, SparkStrategy, UnaryExecNode}
import org.apache.spark.sql.execution.datasources.v2.{DataSourceV2Implicits, DataSourceV2Relation, DataSourceV2ScanRelation}
import org.apache.spark.sql.execution.exchange.ShuffleExchangeLike
import org.apache.spark.sql.execution.joins.{BroadcastHashJoinExec, BroadcastNestedLoopJoinExec}
import org.apache.spark.sql.execution.shim.{PaimonCreateTableAsSelectStrategy, PaimonReplaceTableAsSelectStrategy, PaimonReplaceTableStrategy}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.paimon.shims.SparkShimLoader
import org.apache.spark.sql.types.ArrayType

import scala.collection.JavaConverters._
import scala.collection.mutable.ArrayBuffer

case class PaimonStrategy(spark: SparkSession)
  extends SparkStrategy
  with PredicateHelper
  with PaimonLookupCatalog {

  import DataSourceV2Implicits._
  protected lazy val catalogManager = spark.sessionState.catalogManager

  override def apply(plan: LogicalPlan): Seq[SparkPlan] = {
    // Spark creates DataSourceV2ScanRelation after injected optimizer rules have run. Apply this
    // rewrite during physical planning, when the scan relation is available, and let the regular
    // Spark strategies plan the rewritten logical subtree.
    val rewritten = PushDownMapSelectedKeys(plan)
    if (!rewritten.fastEquals(plan)) {
      planLater(rewritten) :: Nil
    } else {
      applyWithoutMapSelectedKeysPushDown(plan)
    }
  }

  private def applyWithoutMapSelectedKeysPushDown(plan: LogicalPlan): Seq[SparkPlan] = plan match {

    case PhysicalOperation(projects, filters, relation: DataSourceV2ScanRelation) =>
      relation.scan match {
        case scan: PaimonScan if PostponeMergeOnRead.usesCustomSource(scan.table) =>
          scan.planPostponeMerge() match {
            case Some(mergePlan) =>
              val inputScan = PostponeMergeInputScan(scan.table, mergePlan)
              val inputOutput =
                org.apache.spark.sql.PaimonUtils.toAttributes(inputScan.readSchema())
              val inputRelation =
                SparkShimLoader.shim.createDataSourceV2ScanRelation(
                  relation,
                  inputScan,
                  inputOutput)
              val merge =
                PostponeMergeOnReadExec(
                  relation.output,
                  mergePlan,
                  PostponeMergeOnReadExec.computeShufflePartitions(
                    mergePlan.corePlan,
                    scan.coreOptions,
                    spark.sessionState.conf),
                  planLater(inputRelation)
                )
              val filtered =
                filters.reduceLeftOption(And).map(FilterExec(_, merge)).getOrElse(merge)
              ProjectExec(projects, filtered) :: Nil
            case None =>
              ProjectExec(projects, EmptyPostponeMergeExec(relation.output)) :: Nil
          }
        case _ => Nil
      }

    case ctas: CreateTableAsSelect =>
      PaimonCreateTableAsSelectStrategy(spark)(ctas)

    case rtas: ReplaceTableAsSelect =>
      PaimonReplaceTableAsSelectStrategy(spark)(rtas)

    case rt: ReplaceTable =>
      PaimonReplaceTableStrategy(spark)(rt)

    case c @ PaimonCallCommand(procedure, args) =>
      val input = buildInternalRow(args)
      PaimonCallExec(c.output, procedure, input) :: Nil

    case PhysicalOperation(projects, filters, search: VectorRangeSearch) =>
      PaimonBaseScan.requireSingleSnapshotForIndexSearch(
        CoreOptions.fromMap(search.innerTable.options()))
      val (pushedPredicates, postFilters) =
        PaimonTableValuedFunctions.partitionRangeFilters(search.innerTable, search.output, filters)
      val required = AttributeSet.fromAttributeSets((projects ++ postFilters).map(_.references))
      val readOutput = search.output.filter(required.contains)
      val exec = LateralVectorSearchExec(
        search.innerTable,
        search.columnName,
        search.queryVectorExpr,
        limit = 0,
        search.options,
        vectorSearchOutput = readOutput,
        projectList = if (postFilters.isEmpty) projects else readOutput,
        projectOutput = if (postFilters.isEmpty) projects.map(_.toAttribute) else readOutput,
        searchFilters = Nil,
        child = planLater(OneRowRelation()),
        outerOutput = Nil,
        distanceRange = Some(search.distanceRange),
        rangePredicates = pushedPredicates,
        distributeConstantQuery = search.queryVectorExpr.foldable
      )
      if (postFilters.isEmpty) {
        exec :: Nil
      } else {
        val filtered = FilterExec(postFilters.reduceLeft(And), exec)
        if (projects == readOutput) {
          filtered :: Nil
        } else {
          ProjectExec(projects, filtered) :: Nil
        }
      }

    case PhysicalOperation(projects, filters, lvs: LateralVectorSearch) =>
      PaimonBaseScan.requireSingleSnapshotForIndexSearch(
        CoreOptions.fromMap(lvs.innerTable.options()))
      val centroidShuffleEnabled = OptionUtils
        .getOptionString(SparkConnectorOptions.VECTOR_SEARCH_LATERAL_JOIN_CENTROID_SHUFFLE_ENABLED)
        .toBoolean
      require(
        !centroidShuffleEnabled || lvs.distanceRange.isEmpty,
        "Centroid shuffle does not support distance bounds.")
      val outerOutput = if (centroidShuffleEnabled) {
        // The query vector still binds against the full child output.
        val required =
          AttributeSet.fromAttributeSets((projects ++ filters ++ lvs.projectList).map(_.references))
        lvs.left.output.filter(required.contains)
      } else {
        lvs.left.output
      }
      val search = LateralVectorSearchExec(
        lvs.innerTable,
        lvs.columnName,
        lvs.queryVectorExpr,
        lvs.limit,
        lvs.options,
        lvs.vectorSearchOutput,
        lvs.projectList,
        lvs.projectOutput,
        lvs.searchFilters,
        planLater(lvs.left),
        outerOutput,
        centroidShuffleEnabled,
        lvs.distanceRange,
        rangePredicates = lvs.rangePredicates
      )
      val filtered = filters.reduceLeftOption(And).map(FilterExec(_, search)).getOrElse(search)
      (if (projects == filtered.output) filtered else ProjectExec(projects, filtered)) :: Nil

    case t @ ShowTagsCommand(PaimonCatalogAndIdentifier(catalog, ident)) =>
      ShowTagsExec(catalog, ident, t.output) :: Nil

    case CreateOrReplaceTagCommand(
          PaimonCatalogAndIdentifier(table, ident),
          tagName,
          tagOptions,
          create,
          replace,
          ifNotExists) =>
      CreateOrReplaceTagExec(table, ident, tagName, tagOptions, create, replace, ifNotExists) :: Nil

    case DeleteTagCommand(PaimonCatalogAndIdentifier(catalog, ident), tagStr, ifExists) =>
      DeleteTagExec(catalog, ident, tagStr, ifExists) :: Nil

    case RenameTagCommand(PaimonCatalogAndIdentifier(catalog, ident), sourceTag, targetTag) =>
      RenameTagExec(catalog, ident, sourceTag, targetTag) :: Nil

    case CreatePaimonView(
          ResolvedIdentifier(viewCatalog: SupportView, ident),
          queryText,
          query,
          columnAliases,
          columnComments,
          queryColumnNames,
          comment,
          properties,
          allowExisting,
          replace
        ) =>
      CreatePaimonViewExec(
        spark,
        viewCatalog,
        ident,
        queryText,
        query.schema,
        columnAliases,
        columnComments,
        queryColumnNames,
        comment,
        properties,
        allowExisting,
        replace) :: Nil

    case DropPaimonView(ResolvedIdentifier(viewCatalog: SupportView, ident), ifExists) =>
      DropPaimonViewExec(viewCatalog, ident, ifExists) :: Nil

    // A new member was added to ResolvedNamespace since spark4.0,
    // unapply pattern matching is not used here to ensure compatibility across multiple spark versions.
    case ShowPaimonViews(r: ResolvedNamespace, pattern, output)
        if r.catalog.isInstanceOf[SupportView] =>
      ShowPaimonViewsExec(output, r.catalog.asInstanceOf[SupportView], r.namespace, pattern) :: Nil

    case ShowCreateTable(ResolvedPaimonView(viewCatalog, ident), _, output) =>
      ShowCreatePaimonViewExec(output, viewCatalog, ident) :: Nil

    case d: DescribeRelation =>
      d.relation match {
        case ResolvedPaimonView(viewCatalog, ident) =>
          DescribePaimonViewExec(d.output, viewCatalog, ident, d.isExtended) :: Nil
        case r: ResolvedTable
            if r.table.isInstanceOf[SparkTable] &&
              r.catalog.isInstanceOf[SparkBaseCatalog] =>
          // Spark 4.2 moved partition descriptions to a separate logical command.
          val partitionSpec = d.getClass.getMethods
            .find(_.getName == "partitionSpec")
            .map(_.invoke(d).asInstanceOf[Map[String, String]])
            .getOrElse(Map.empty)
          PaimonDescribeTableExec(
            d.output,
            r.catalog.asInstanceOf[SparkBaseCatalog],
            r.identifier,
            r.table.asInstanceOf[SparkTable],
            partitionSpec,
            d.isExtended) :: Nil
        case _ => Nil
      }

    case AddPartitions(r @ ResolvedTable(_, _, table: PaimonFormatTable, _), parts, ifNotExists) =>
      PaimonAddFormatTablePartitionsExec(
        table,
        parts.asResolvedPartitionSpecs,
        ifNotExists,
        recacheTable(r)) :: Nil

    // Spark's DataSourceV2Strategy rejects RepairTable for every v2 table; Format Tables with
    // catalog-managed partitions support it through the sync engine, so intercept here (extension
    // strategies run first). Tables using filesystem partition discovery fall through and keep
    // the upstream rejection.
    case RepairTable(
          r @ ResolvedTable(_, _, table: PaimonFormatTable, _),
          enableAddPartitions,
          enableDropPartitions) if table.hasCatalogManagedPartitions =>
      PaimonRepairFormatTablePartitionsExec(
        table,
        enableAddPartitions,
        enableDropPartitions,
        recacheTable(r)) :: Nil

    case DropPartitions(
          r @ ResolvedTable(_, _, table: PaimonFormatTable, _),
          parts,
          ifExists,
          purge) =>
      PaimonDropFormatTablePartitionsExec(
        table,
        parts.asResolvedPartitionSpecs,
        ifExists,
        purge,
        recacheTable(r)) :: Nil

    case PaimonDropPartitions(
          r @ ResolvedTable(_, _, table: PaimonFormatTable, _),
          parts,
          ifExists,
          purge) =>
      PaimonDropFormatTablePartitionsExec(
        table,
        parts.asResolvedPartitionSpecs,
        ifExists,
        purge,
        recacheTable(r)) :: Nil

    case PaimonDropPartitions(
          r @ ResolvedTable(_, _, table: SparkTable, _),
          parts,
          ifExists,
          purge) =>
      PaimonDropPartitionsExec(
        table,
        parts.asResolvedPartitionSpecs,
        ifExists,
        purge,
        recacheTable(r)) :: Nil

    case TruncatePaimonTableWithFilter(
          table: Table,
          partitionPredicate: Option[PartitionPredicate]) =>
      TruncatePaimonTableWithFilterExec(table, partitionPredicate) :: Nil

    case c @ CopyIntoTableCommand(PaimonCatalogAndIdentifier(catalog, ident), _, _, _, _, _, _) =>
      CopyIntoTableExec(
        spark,
        catalog,
        ident,
        c.sourcePath,
        c.columns,
        c.fileFormat,
        c.pattern,
        c.force,
        c.onError,
        c.output) :: Nil

    case c @ CopyIntoLocationCommand(_, CopyIntoLocationSource.Query(query), _, _) =>
      CopyIntoLocationExec(
        spark,
        CopyIntoSource.QuerySource(query),
        c.targetPath,
        c.fileFormat,
        c.overwrite,
        c.output) :: Nil

    case c @ CopyIntoLocationCommand(
          _,
          CopyIntoLocationSource.TableName(PaimonCatalogAndIdentifier(catalog, ident)),
          _,
          _) =>
      CopyIntoLocationExec(
        spark,
        CopyIntoSource.TableSource(catalog, ident),
        c.targetPath,
        c.fileFormat,
        c.overwrite,
        c.output) :: Nil

    case _ => Nil
  }

  private def buildInternalRow(exprs: Seq[Expression]): InternalRow = {
    val values = new Array[Any](exprs.size)
    for (index <- exprs.indices) {
      values(index) = exprs(index).eval()
    }
    new GenericInternalRow(values)
  }

  private object PaimonCatalogAndIdentifier {
    def unapply(identifier: Seq[String]): Option[(TableCatalog, Identifier)] = {
      val catalogAndIdentifier =
        SparkUtils.catalogAndIdentifier(spark, identifier.asJava, catalogManager.currentCatalog)
      catalogAndIdentifier.catalog match {
        case paimonCatalog: SparkCatalog =>
          Some((paimonCatalog, catalogAndIdentifier.identifier()))
        case paimonCatalog: SparkGenericCatalog =>
          Some((paimonCatalog, catalogAndIdentifier.identifier()))
        case _ =>
          None
      }
    }
  }

  private def recacheTable(r: ResolvedTable)(): Unit = {
    val v2Relation = DataSourceV2Relation.create(r.table, Some(r.catalog), Some(r.identifier))
    SparkShimLoader.shim.classicApi.recacheByPlan(spark, v2Relation)
  }
}

private case class EmptyPostponeMergeExec(output: Seq[Attribute]) extends LeafExecNode {

  override protected def doExecute(): RDD[InternalRow] = sparkContext.emptyRDD[InternalRow]
}

case class LateralVectorSearchExec(
    innerTable: InnerTable,
    columnName: String,
    queryVectorExpr: Expression,
    limit: Int,
    options: Map[String, String],
    vectorSearchOutput: Seq[Attribute],
    projectList: Seq[Expression],
    projectOutput: Seq[Attribute],
    searchFilters: Seq[Expression],
    child: SparkPlan,
    outerOutput: Seq[Attribute],
    centroidShuffleEnabled: Boolean = false,
    distanceRange: Option[VectorDistanceRange] = None,
    rangePredicates: Seq[Predicate] = Nil,
    distributeConstantQuery: Boolean = false)
  extends SparkPlan
  with PredicateHelper {

  override def children: Seq[SparkPlan] = Seq(child)

  override def output: Seq[Attribute] = outerOutput ++ projectOutput

  // Statistics-based broadcast selection is only known after physical planning. Request a
  // distribution here so EnsureRequirements can restore the streamed LIMIT side's parallelism.
  override def requiredChildDistribution: Seq[Distribution] = {
    if (hasUnrepartitionedGlobalLimit(child)) {
      Seq(
        SparkShimLoader.shim.createClusteredDistribution(
          child.output,
          RepartitionLateralVectorSearchInput.parallelism))
    } else {
      Seq(UnspecifiedDistribution)
    }
  }

  private def hasUnrepartitionedGlobalLimit(plan: SparkPlan): Boolean = plan match {
    case _: ShuffleExchangeLike => false
    case _: GlobalLimitExec => true
    case join: BroadcastHashJoinExec =>
      hasUnrepartitionedGlobalLimit(if (join.buildSide == BuildRight) join.left else join.right)
    case join: BroadcastNestedLoopJoinExec =>
      hasUnrepartitionedGlobalLimit(if (join.buildSide == BuildRight) join.left else join.right)
    case unary: UnaryExecNode => hasUnrepartitionedGlobalLimit(unary.child)
    case _ => false
  }

  @transient override lazy val producedAttributes: AttributeSet = {
    AttributeSet(vectorSearchOutput ++ output.filterNot(attr => inputSet.contains(attr)))
  }

  @transient
  override lazy val references: AttributeSet = {
    AttributeSet.fromAttributeSets(expressions.map(_.references)) -- producedAttributes
  }

  override protected def withNewChildrenInternal(newChildren: IndexedSeq[SparkPlan]): SparkPlan = {
    copy(child = newChildren.head)
  }

  override protected def doExecute(): RDD[InternalRow] = {
    if (centroidShuffleEnabled) {
      val table = innerTable match {
        case table: FileStoreTable => table
        case _ =>
          throw new IllegalArgumentException("Centroid shuffle requires a file store table.")
      }
      val builder = newVectorSearchBuilder()
      val partitionFilter = pushSearchFilters(Nil, builder)
      val scan = builder.newVectorScan().scan()
      val plan = CentroidVectorSearchPlan.create(table, columnName, limit, options.asJava, scan)
      if (plan.rangeCount() == 0) {
        return sparkContext.emptyRDD[InternalRow]
      }
      return executeCentroidShuffle(plan, scan.snapshot(), partitionFilter)
    }

    distanceRange match {
      case Some(range) if limit == 0 => return executeRange(range)
      case _ =>
    }
    val plannedRangeTopK: Option[(VectorRangeRead, Vector[Array[Byte]])] =
      distanceRange.map {
        range =>
          PaimonBaseScan.requireFullScanForDistanceRange(
            innerTable,
            "vector_search with distance bounds")
          val builder = innerTable
            .newVectorSearchBuilder()
            .withVectorColumn(columnName)
            .withLimit(limit)
            .withOptions(options.asJava)
          applyPredicates(convertSearchFilters(), builder.withPartitionFilter, builder.withFilter)
          val rangeRead = builder.newVectorRangeRead(range)
          val encodedTasks =
            rangeRead.plan().asScala.toVector.map(InstantiationUtil.serializeObject)
          (rangeRead, encodedTasks)
      }
    child.execute().mapPartitions {
      outerRows =>
        val queryVectorProjection = UnsafeProjection.create(Seq(queryVectorExpr), child.output)
        val rightProjection =
          UnsafeProjection.create(projectList, child.output ++ vectorSearchOutput)
        val resultProjection =
          UnsafeProjection.create(output, child.output ++ projectOutput)
        val joinedRow = new JoinedRow
        val context = createReadContext(rightProjection, vectorSearchOutput)
        val readBatch = createBatchSearch(context, plannedRangeTopK)

        outerRows.map(_.copy()).grouped(batchSize).flatMap {
          outerRowBatch =>
            val searchBatch = ArrayBuffer[LateralVectorSearchQuery]()
            outerRowBatch.foreach {
              outerRow =>
                toFloatArray(queryVectorProjection(outerRow).get(0, queryVectorExpr.dataType))
                  .foreach(
                    queryVector => searchBatch += LateralVectorSearchQuery(outerRow, queryVector))
            }

            if (searchBatch.isEmpty) {
              Iterator.empty
            } else {
              search(searchBatch.toVector, readBatch, context).map {
                case (outerRow, rightRow) =>
                  resultProjection(joinedRow(outerRow, rightRow)).copy()
              }
            }
        }
    }
  }

  private def batchSize: Int =
    math.max(1, new CoreOptions(innerTable.options()).vectorSearchLateralJoinBatchSize())

  private def newVectorSearchBuilder(): BatchVectorSearchBuilder =
    innerTable
      .newBatchVectorSearchBuilder()
      .withVectorColumn(columnName)
      .withLimit(limit)
      .withOptions(options.asJava)

  private def executeCentroidShuffle(
      plan: CentroidVectorSearchPlan,
      snapshot: Snapshot,
      partitionFilter: Option[PartitionPredicate]): RDD[InternalRow] = {
    val partitions = SQLConf.get.numShufflePartitions
    val size = batchSize
    // Columns used only to prune partitions are not needed to project the hits.
    val required = AttributeSet.fromAttributeSets(projectList.map(_.references))
    val resultOutput = vectorSearchOutput.filter(required.contains)
    val queries = child.execute().mapPartitions {
      input =>
        val vectorProjection = UnsafeProjection.create(Seq(queryVectorExpr), child.output)
        val outerProjection = UnsafeProjection.create(outerOutput, child.output)
        input.flatMap {
          row =>
            toFloatArray(vectorProjection(row).get(0, queryVectorExpr.dataType)).iterator.map {
              vector => (outerProjection(row).copy(), vector)
            }
        }
    }

    CentroidQueryShuffle.execute(queries, plan, partitions, size, limit).mapPartitions {
      queryResults =>
        val project = UnsafeProjection.create(projectList, outerOutput ++ resultOutput)
        val projection = UnsafeProjection.create(output, output)
        val joined = new JoinedRow
        if (
          resultOutput.isEmpty ||
          VectorSearchResultUtils.isVectorSearchMetaOnly(resultOutput.map(_.name))
        ) {
          val right = new GenericInternalRow(resultOutput.size)
          val rowIdColumns = resultOutput.map(_.name == SpecialFields.ROW_ID.name()).zipWithIndex
          queryResults.flatMap(CentroidQueryShuffle.resultRows).map {
            case (outer, rowId, score) =>
              rowIdColumns.foreach {
                case (true, index) => right.setLong(index, rowId)
                case (false, index) => right.setFloat(index, score)
              }
              val projected = project(joined(outer, right))
              projection(joined(outer, projected)).copy()
          }
        } else {
          val context = createReadContext(project, resultOutput)
          partitionFilter.foreach(filter => context.readBuilder.withPartitionFilter(filter))
          // As in the regular lateral path, batch by query before expanding the Top-K hits.
          queryResults.grouped(size).flatMap {
            batch =>
              // Deduplicate only the lookup. Each hit keeps its own query row and score.
              val byRowId =
                scala.collection.mutable.LongMap.empty[ArrayBuffer[LateralVectorSearchMatch]]
              batch.iterator.flatMap(CentroidQueryShuffle.resultRows).foreach {
                case (outer, rowId, score) =>
                  byRowId.getOrElseUpdate(rowId, ArrayBuffer()) +=
                    LateralVectorSearchMatch(outer, score)
              }
              val ids = new RoaringNavigableMap64()
              byRowId.keysIterator.foreach(ids.add)
              fetchRows(byRowId, GlobalIndexResult.create(ids), snapshot, context).map {
                case (outer, projected) => projection(joined(outer, projected)).copy()
              }
          }
        }
    }
  }

  private def executeRange(range: VectorDistanceRange): RDD[InternalRow] = {
    PaimonBaseScan.requireFullScanForDistanceRange(innerTable, "vector_search with k = 0")
    val effectiveOptions = new CoreOptions(new Options(innerTable.options(), options.asJava))
    require(
      effectiveOptions.scanPlanAutoTagTimeRetained() == null,
      "vector_search with k = 0 does not support scan.plan-auto-tag-for-read.time-retained.")
    val builder = innerTable
      .newVectorSearchBuilder()
      .withVectorColumn(columnName)
      .withOptions(options.asJava)
    applyPredicates(
      rangePredicates,
      builder.withPartitionFilter,
      builder.withFilter
    )
    val rangeRead = builder.newVectorRangeRead(range)
    val tasks = rangeRead.plan().asScala.toVector
    val spark = SparkSession.active
    val tableOptions = CoreOptions.fromMap(innerTable.options())
    val batchSize = Math.max(1, tableOptions.vectorSearchLateralJoinBatchSize())
    // Match the table options used by VectorRangeRead.createBatchReader for BLOB columns.
    val blobAsDescriptor = tableOptions.blobAsDescriptor()
    val dataOutput = vectorSearchOutput.filterNot(
      attr => PaimonMetadataColumn.VECTOR_SEARCH_META_COLUMN_NAMES.contains(attr.name))
    val metadataColumns = PaimonMetadataColumn.VECTOR_SEARCH_META_COLUMNS
      .filter(column => vectorSearchOutput.exists(_.name == column.name))
    val metaOutput =
      metadataColumns.map(column => vectorSearchOutput.find(_.name == column.name).get)
    val resultOutput = dataOutput ++ metaOutput
    val readType = innerTable.rowType().project(dataOutput.map(_.name).asJava)
    val resultType = new RowType(
      (readType.getFields.asScala ++ metadataColumns.map(_.toPaimonDataField)).asJava)

    def searchPartition(
        outerRows: Iterator[InternalRow],
        partitionTasks: Seq[VectorRangeRead.Task]): Iterator[InternalRow] = {
      if (partitionTasks.isEmpty || !outerRows.hasNext) {
        Iterator.empty
      } else {
        val stream = new VectorRangeSearchStream(rangeRead)
        val tracker = new LateralVectorSearchReaderTracker
        Option(TaskContext.get()).foreach(_.addTaskCompletionListener[Unit] {
          _ =>
            try stream.close()
            finally tracker.closeCurrent()
        })
        val queryProjection = UnsafeProjection.create(Seq(queryVectorExpr), child.output)
        val outputProjection =
          UnsafeProjection.create(child.output ++ projectList, child.output ++ resultOutput)
        val partitionId = TaskContext.getPartitionId()
        queryProjection.initialize(partitionId)
        outputProjection.initialize(partitionId)
        val sparkRow = SparkInternalRow.create(resultType, blobAsDescriptor)
        val metadataNames = metadataColumns.map(_.name)
        val joined = new JoinedRow

        outerRows.map(_.copy()).grouped(batchSize).flatMap {
          rows =>
            val queries = rows.flatMap {
              row =>
                toFloatArray(queryProjection(row).get(0, queryVectorExpr.dataType))
                  .map(vector => LateralVectorSearchQuery(row, vector))
            }
            if (queries.isEmpty) {
              Iterator.empty
            } else {
              stream.search(partitionTasks, queries.map(_.queryVector).toArray).flatMap {
                chunk =>
                  val outerRow = queries(chunk.query).outerRow
                  if (dataOutput.isEmpty) {
                    VectorSearchResultUtils.metadataRows(chunk.matches, metadataNames).map {
                      metaRow => outputProjection(joined(outerRow, metaRow)).copy()
                    }
                  } else {
                    val records = rangeRead.createBatchReader(chunk.task, chunk.matches, readType)
                    val reader =
                      try {
                        PaimonRecordReaderIterator(
                          records,
                          metadataColumns,
                          null,
                          scoredBatches = true)
                      } catch {
                        case scala.util.control.NonFatal(e) =>
                          try records.close()
                          catch {
                            case scala.util.control.NonFatal(close) => e.addSuppressed(close)
                          }
                          throw e
                      }
                    val state = tracker.track(reader)
                    new Iterator[InternalRow] {
                      override def hasNext: Boolean = {
                        val available = reader.hasNext
                        if (!available) {
                          state.closeOnce()
                        }
                        available
                      }

                      override def next(): InternalRow = {
                        if (!hasNext) {
                          throw new NoSuchElementException("Vector range rows are exhausted.")
                        }
                        outputProjection(joined(outerRow, sparkRow.replace(reader.next()))).copy()
                      }
                    }
                  }
              }
            }
        }
      }
    }

    if (tasks.isEmpty) {
      spark.sparkContext.emptyRDD[InternalRow]
    } else if (distributeConstantQuery) {
      // The logical child is a bare OneRowRelation, so it can be synthesized per reference task.
      // The split metadata uses Java's custom serialization even when the RDD uses Kryo.
      val encodedTasks = tasks.map(InstantiationUtil.serializeObject)
      spark.sparkContext
        .parallelize(encodedTasks, encodedTasks.size)
        .mapPartitions {
          work =>
            val loader = Thread.currentThread().getContextClassLoader
            val decoded =
              work.map(
                bytes => InstantiationUtil.deserializeObject[VectorRangeRead.Task](bytes, loader))
            searchPartition(Iterator.single(InternalRow.empty), decoded.toVector)
        }
    } else {
      child.execute().mapPartitions(rows => searchPartition(rows, tasks))
    }
  }

  private def createReadContext(
      rightProjection: UnsafeProjection,
      resultOutput: Seq[Attribute]): LateralVectorSearchContext = {
    val readerTracker = new LateralVectorSearchReaderTracker
    Option(TaskContext.get())
      .foreach(_.addTaskCompletionListener[Unit](_ => readerTracker.closeCurrent()))
    val rowType = innerTable.rowType()
    val readFieldNames = resultOutput
      .filterNot(
        attr =>
          attr.name == PaimonMetadataColumn.SEARCH_SCORE_COLUMN ||
            attr.name == SpecialFields.ROW_ID.name())
      .map(_.name)
    val readFieldNamesWithRowId = readFieldNames :+ SpecialFields.ROW_ID.name()
    val rowTypeWithRowId = SpecialFields.rowTypeWithRowId(rowType)
    val readRowType = rowType.project(readFieldNames.asJava)
    val readRowTypeWithRowId = SpecialFields.rowTypeWithRowId(readRowType)
    val readBuilder = innerTable
      .newReadBuilder()
      .withReadType(rowTypeWithRowId.project(readFieldNamesWithRowId.asJava))
    val physicalReadBuilder = innerTable
      .newReadBuilder()
      .withReadType(readRowType)
    val scoreMetadataColumns =
      if (resultOutput.exists(_.name == PaimonMetadataColumn.SEARCH_SCORE_COLUMN)) {
        Seq(PaimonMetadataColumn.SEARCH_SCORE)
      } else {
        Seq.empty
      }
    val resultRowType =
      if (scoreMetadataColumns.isEmpty) {
        readRowTypeWithRowId
      } else {
        new RowType(
          (readRowTypeWithRowId.getFields.asScala ++ scoreMetadataColumns.map(
            _.toPaimonDataField)).asJava)
      }
    val sparkRow =
      SparkInternalRow.create(
        resultRowType,
        CoreOptions.fromMap(innerTable.options()).blobAsDescriptor())
    LateralVectorSearchContext(
      readBuilder,
      physicalReadBuilder,
      resultOutput,
      scoreMetadataColumns,
      sparkRow,
      rowIdOrdinal = resultRowType.getFieldIndex(SpecialFields.ROW_ID.name()),
      metaColumnsOnly = VectorSearchResultUtils.isVectorSearchMetaOnly(resultOutput.map(_.name)),
      projectionInputOrdinals = resultOutput.map {
        attr =>
          if (attr.name == PaimonMetadataColumn.SEARCH_SCORE_COLUMN) {
            -1
          } else {
            resultRowType.getFieldIndex(attr.name)
          }
      },
      rightProjection,
      readerTracker
    )
  }

  private def createBatchSearch(
      context: LateralVectorSearchContext,
      plannedRangeTopK: Option[(VectorRangeRead, Vector[Array[Byte]])])
      : Array[Array[Float]] => (Seq[GlobalIndexResult], Snapshot) = {
    val readBuilders = Seq(context.readBuilder, context.physicalReadBuilder)
    plannedRangeTopK match {
      case Some((rangeRead, encodedTasks)) =>
        applyPredicates(
          convertSearchFilters(),
          partitionFilter => readBuilders.foreach(_.withPartitionFilter(partitionFilter)),
          dataFilter => readBuilders.foreach(_.withFilter(dataFilter))
        )
        val loader = Thread.currentThread().getContextClassLoader
        val decodedTasks = encodedTasks
          .map(bytes => InstantiationUtil.deserializeObject[VectorRangeRead.Task](bytes, loader))
          .asJava
        vectors => {
          val topK = rangeRead.searchTopK(decodedTasks, vectors)
          (topK.results().asScala.toVector, topK.snapshot())
        }
      case None =>
        val builder = newVectorSearchBuilder()
        pushSearchFilters(readBuilders, builder)
        val plan = builder.newVectorScan().scan()
        vectors => {
          val results = builder.withVectors(vectors).newBatchVectorRead().readBatch(plan)
          (results.asScala.toVector, plan.snapshot())
        }
    }
  }

  private def pushSearchFilters(
      readBuilders: Seq[ReadBuilder],
      vectorSearchBuilder: BatchVectorSearchBuilder): Option[PartitionPredicate] = {
    applyPredicates(
      convertSearchFilters(),
      partitionFilter => {
        readBuilders.foreach(_.withPartitionFilter(partitionFilter))
        vectorSearchBuilder.withPartitionFilter(partitionFilter)
      },
      dataFilter => {
        readBuilders.foreach(_.withFilter(dataFilter))
        vectorSearchBuilder.withFilter(dataFilter)
      }
    )
  }

  private def applyPredicates(
      predicates: Seq[Predicate],
      onPartitionFilter: PartitionPredicate => Unit,
      onDataFilter: Predicate => Unit): Option[PartitionPredicate] = {
    if (predicates.nonEmpty) {
      val split = splitPartitionPredicatesAndDataPredicates(
        predicates.asJava,
        innerTable.rowType(),
        innerTable.partitionKeys())
      require(
        !centroidShuffleEnabled || split.getRight.isEmpty,
        "Centroid shuffle only supports partition predicates on the searched table.")
      if (split.getLeft.isPresent) {
        onPartitionFilter(split.getLeft.get())
      }
      if (!split.getRight.isEmpty) {
        onDataFilter(PredicateBuilder.and(split.getRight))
      }
      Option(split.getLeft.orElse(null))
    } else {
      None
    }
  }

  private def convertSearchFilters(): Seq[Predicate] = {
    if (searchFilters.isEmpty) {
      Seq.empty
    } else {
      PaimonTableValuedFunctions
        .convertLateralVectorSearchFilters(
          innerTable,
          vectorSearchOutput,
          projectList,
          projectOutput,
          searchFilters)
        .getOrElse {
          throw new UnsupportedOperationException(
            s"Cannot convert searched-table predicates for LATERAL vector_search: $searchFilters")
        }
    }
  }

  private def search(
      queries: Seq[LateralVectorSearchQuery],
      readBatch: Array[Array[Float]] => (Seq[GlobalIndexResult], Snapshot),
      context: LateralVectorSearchContext): Iterator[(InternalRow, InternalRow)] = {
    val vectors = queries.map(_.queryVector).toArray
    val (globalIndexResults, searchSnapshot) = readBatch(vectors)
    // Batch vector search must return one result per input query vector and preserve the input
    // order, because createRowIdToMatches pairs each result with its original outer row by index.
    require(
      globalIndexResults.size == queries.size,
      s"Batch vector search returned ${globalIndexResults.size} results for ${queries.size} " +
        "query vectors. The result count must match the query count."
    )
    if (context.metaColumnsOnly) {
      return searchMetaColumns(queries, globalIndexResults, context)
    }
    val primaryKeyResults = globalIndexResults.flatMap(VectorSearchResultUtils.primaryKeyResult)
    if (primaryKeyResults.nonEmpty) {
      require(
        primaryKeyResults.size == globalIndexResults.size,
        "Batch vector search cannot mix primary-key physical results with global row-ID results."
      )
      return searchPrimaryKeyRows(queries, primaryKeyResults, context)
    }
    val rowIdToMatches = createRowIdToMatches(queries, globalIndexResults)
    val batchGlobalIndexResult = createBatchGlobalIndexResult(globalIndexResults)
    fetchRows(rowIdToMatches, batchGlobalIndexResult, searchSnapshot, context)
  }

  private def fetchRows(
      rowIdToMatches: scala.collection.Map[Long, scala.collection.Seq[LateralVectorSearchMatch]],
      batchGlobalIndexResult: GlobalIndexResult,
      snapshot: Snapshot,
      context: LateralVectorSearchContext): Iterator[(InternalRow, InternalRow)] = {
    if (batchGlobalIndexResult.results().isEmpty) {
      return Iterator.empty
    }
    val scan = PaimonBaseScan.withSearchResult(
      context.readBuilder.newScan().asInstanceOf[InnerTableScan],
      batchGlobalIndexResult,
      snapshot)
    val read = context.readBuilder.newRead()

    scan.plan().splits().asScala.iterator.flatMap {
      split =>
        val reader =
          PaimonRecordReaderIterator(read.createReader(split), context.scoreMetadataColumns, split)
        val readerState = context.readerTracker.track(reader)
        new Iterator[Iterator[(InternalRow, InternalRow)]] {
          override def hasNext: Boolean = {
            val hasNext = reader.hasNext
            if (!hasNext) {
              readerState.closeOnce()
            }
            hasNext
          }

          override def next(): Iterator[(InternalRow, InternalRow)] = {
            val rightRow = context.sparkRow.replace(reader.next())
            val rowId = rightRow.getLong(context.rowIdOrdinal)
            rowIdToMatches.getOrElse(rowId, Seq.empty).iterator.map {
              searchMatch =>
                val projectedRow = projectRightRow(rightRow, searchMatch, context)
                (searchMatch.outerRow, projectedRow)
            }
          }
        }.flatMap(identity)
    }
  }

  private def searchPrimaryKeyRows(
      queries: Seq[LateralVectorSearchQuery],
      results: Seq[VectorSearchResultUtils.PhysicalResult],
      context: LateralVectorSearchContext): Iterator[(InternalRow, InternalRow)] = {
    val snapshotId = results.head.snapshotId
    require(
      results.forall(_.snapshotId == snapshotId),
      "Primary-key batch vector results must belong to the same snapshot."
    )

    val positionToMatches = scala.collection.mutable
      .LinkedHashMap[LateralVectorSearchPhysicalPosition, ArrayBuffer[LateralVectorSearchMatch]]()
    val uniquePositions = scala.collection.mutable
      .LinkedHashMap[LateralVectorSearchPhysicalPosition, PrimaryKeySearchPosition]()
    queries.zip(results).foreach {
      case (query, result) =>
        result.positions.asScala.foreach {
          position =>
            val key = LateralVectorSearchPhysicalPosition.from(position)
            positionToMatches.getOrElseUpdate(key, ArrayBuffer()) +=
              LateralVectorSearchMatch(query.outerRow, position.score())
            uniquePositions.getOrElseUpdate(key, position)
        }
    }

    val sourceSplits =
      scala.collection.mutable.LinkedHashMap[LateralVectorSearchPhysicalFile, DataSplit]()
    results.foreach {
      result =>
        result.files.foreach {
          dataSplit =>
            val key = LateralVectorSearchPhysicalFile.from(dataSplit)
            sourceSplits.getOrElseUpdate(key, dataSplit)
        }
    }
    val batchResult = new PrimaryKeyScoredResult(
      snapshotId,
      sourceSplits.values.toList.asJava,
      uniquePositions.values.toList.asJava)
    val scan = context.physicalReadBuilder
      .newScan()
      .withGlobalIndexResult(batchResult)
      .asInstanceOf[InnerTableScan]
    val read = context.physicalReadBuilder.newRead()

    scan.plan().splits().asScala.iterator.flatMap {
      split =>
        val indexedSplit = split.asInstanceOf[IndexedSplit]
        val dataSplit = indexedSplit.dataSplit()
        val file = LateralVectorSearchPhysicalFile.from(dataSplit)
        val reader =
          PaimonRecordReaderIterator(
            read.createReader(split),
            Seq(PaimonMetadataColumn.ROW_ID) ++ context.scoreMetadataColumns,
            split)
        val readerState = context.readerTracker.track(reader)
        new Iterator[Iterator[(InternalRow, InternalRow)]] {
          override def hasNext: Boolean = {
            val hasNext = reader.hasNext
            if (!hasNext) {
              readerState.closeOnce()
            }
            hasNext
          }

          override def next(): Iterator[(InternalRow, InternalRow)] = {
            val rightRow = context.sparkRow.replace(reader.next())
            val position = LateralVectorSearchPhysicalPosition(
              file.partition,
              file.bucket,
              file.dataFileName,
              rightRow.getLong(context.rowIdOrdinal))
            positionToMatches.getOrElse(position, Seq.empty).iterator.map {
              searchMatch =>
                val projectedRow = projectRightRow(rightRow, searchMatch, context)
                (searchMatch.outerRow, projectedRow)
            }
          }
        }.flatMap(identity)
    }
  }

  private def searchMetaColumns(
      queries: Seq[LateralVectorSearchQuery],
      globalIndexResults: Seq[GlobalIndexResult],
      context: LateralVectorSearchContext): Iterator[(InternalRow, InternalRow)] = {
    val names = vectorSearchOutput.map(_.name)
    queries.zip(globalIndexResults).iterator.flatMap {
      case (query, result) =>
        VectorSearchResultUtils.metadataRows(result, names).map {
          row => (query.outerRow, context.rightProjection(new JoinedRow(query.outerRow, row)))
        }
    }
  }

  private def projectRightRow(
      rightRow: InternalRow,
      searchMatch: LateralVectorSearchMatch,
      context: LateralVectorSearchContext): InternalRow = {
    val values = new Array[Any](context.resultOutput.size)
    context.resultOutput.zipWithIndex.foreach {
      case (attr, index) =>
        val ordinal = context.projectionInputOrdinals(index)
        values(index) = if (ordinal < 0) {
          searchMatch.score
        } else {
          rightRow.get(ordinal, attr.dataType)
        }
    }
    context.rightProjection(new JoinedRow(searchMatch.outerRow, new GenericInternalRow(values)))
  }

  private def createRowIdToMatches(
      queries: Seq[LateralVectorSearchQuery],
      globalIndexResults: Seq[GlobalIndexResult]): Map[Long, Seq[LateralVectorSearchMatch]] = {
    val rowIdToMatches =
      scala.collection.mutable.LinkedHashMap[Long, ArrayBuffer[LateralVectorSearchMatch]]()
    queries.zip(globalIndexResults).foreach {
      case (query, result) =>
        val scoreGetter = result match {
          case scored: ScoredGlobalIndexResult => Some(scored.scoreGetter())
          case _ => None
        }
        result.results().iterator().asScala.foreach {
          rowId =>
            rowIdToMatches.getOrElseUpdate(rowId, ArrayBuffer()) +=
              LateralVectorSearchMatch(
                query.outerRow,
                scoreGetter.map(_.score(rowId)).getOrElse(Float.NaN))
        }
    }
    rowIdToMatches.iterator.map { case (rowId, matches) => rowId -> matches.toSeq }.toMap
  }

  private def createBatchGlobalIndexResult(
      globalIndexResults: Seq[GlobalIndexResult]): GlobalIndexResult = {
    val rowIds = new RoaringNavigableMap64()
    globalIndexResults.foreach(result => rowIds.or(result.results()))
    GlobalIndexResult.create(rowIds)
  }

  private def toFloatArray(value: Any): Option[Array[Float]] = {
    value match {
      case null => None
      case arrayData: ArrayData =>
        val elementType = queryVectorExpr.dataType.asInstanceOf[ArrayType].elementType
        Some(PaimonTableValuedFunctions.readQueryVector(arrayData, elementType))
      case _ =>
        throw new RuntimeException(s"Cannot extract query vector from expression value: $value")
    }
  }

  private class LateralVectorSearchReaderTracker {
    @volatile private var currentReader: LateralVectorSearchReaderState = _

    def track(reader: PaimonRecordReaderIterator): LateralVectorSearchReaderState = {
      val state = new LateralVectorSearchReaderState(reader, this)
      this.synchronized {
        currentReader = state
      }
      state
    }

    def clear(state: LateralVectorSearchReaderState): Unit = {
      this.synchronized {
        if (currentReader eq state) {
          currentReader = null
        }
      }
    }

    def closeCurrent(): Unit = {
      val reader = currentReader
      if (reader != null) {
        reader.closeOnce()
      }
    }
  }

  private class LateralVectorSearchReaderState(
      reader: PaimonRecordReaderIterator,
      tracker: LateralVectorSearchReaderTracker) {
    private var closed = false

    def closeOnce(): Unit = {
      this.synchronized {
        if (!closed) {
          closed = true
          try {
            reader.close()
          } finally {
            tracker.clear(this)
          }
        }
      }
    }
  }

  private case class LateralVectorSearchContext(
      readBuilder: ReadBuilder,
      physicalReadBuilder: ReadBuilder,
      resultOutput: Seq[Attribute],
      scoreMetadataColumns: Seq[PaimonMetadataColumn],
      sparkRow: SparkInternalRow,
      rowIdOrdinal: Int,
      metaColumnsOnly: Boolean,
      projectionInputOrdinals: Seq[Int],
      rightProjection: UnsafeProjection,
      readerTracker: LateralVectorSearchReaderTracker)

  private case class LateralVectorSearchQuery(outerRow: InternalRow, queryVector: Array[Float])

  private case class LateralVectorSearchMatch(outerRow: InternalRow, score: Float)

  private case class LateralVectorSearchPhysicalFile(
      partition: BinaryRow,
      bucket: Int,
      dataFileName: String)

  private object LateralVectorSearchPhysicalFile {
    def from(split: DataSplit): LateralVectorSearchPhysicalFile = {
      require(
        split.dataFiles().size() == 1,
        "Primary-key indexed split must contain exactly one data file."
      )
      LateralVectorSearchPhysicalFile(
        split.partition().copy(),
        split.bucket(),
        split.dataFiles().get(0).fileName())
    }
  }

  private case class LateralVectorSearchPhysicalPosition(
      partition: BinaryRow,
      bucket: Int,
      dataFileName: String,
      rowPosition: Long)

  private object LateralVectorSearchPhysicalPosition {
    def from(position: PrimaryKeySearchPosition): LateralVectorSearchPhysicalPosition = {
      LateralVectorSearchPhysicalPosition(
        position.partition().copy(),
        position.bucket(),
        position.dataFileName(),
        position.rowPosition())
    }
  }
}
