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

package org.apache.paimon.spark.commands

import org.apache.paimon.CoreOptions
import org.apache.paimon.CoreOptions.GlobalIndexColumnUpdateAction
import org.apache.paimon.Snapshot
import org.apache.paimon.data.BinaryRow
import org.apache.paimon.deletionvectors.DeletionVector
import org.apache.paimon.format.blob.BlobFileFormat.isBlobFile
import org.apache.paimon.fs.Path
import org.apache.paimon.index.GlobalIndexMeta
import org.apache.paimon.io.{CompactIncrement, DataFileMeta, DataIncrement}
import org.apache.paimon.manifest.IndexManifestEntry
import org.apache.paimon.options.Options
import org.apache.paimon.predicate.{Predicate, PredicateBuilder}
import org.apache.paimon.shade.caffeine2.com.github.benmanes.caffeine.cache.Caffeine
import org.apache.paimon.spark.{SparkTable, SparkUtils}
import org.apache.paimon.spark.catalyst.analysis.PaimonRelation
import org.apache.paimon.spark.catalyst.analysis.PaimonUpdateTable.toColumn
import org.apache.paimon.spark.catalyst.analysis.expressions.ExpressionHelper
import org.apache.paimon.spark.leafnode.PaimonLeafRunnableCommand
import org.apache.paimon.spark.util.ScanPlanHelper.createNewScanPlan
import org.apache.paimon.spark.write.CommitMessageSeq
import org.apache.paimon.table.{FallbackReadFileStoreTable, FileStoreTable}
import org.apache.paimon.table.sink.{CommitMessage, CommitMessageImpl}
import org.apache.paimon.table.source.DataSplit
import org.apache.paimon.table.source.snapshot.SnapshotReader
import org.apache.paimon.table.source.snapshot.TimeTravelUtil
import org.apache.paimon.types.{BlobType, RowType, VectorType}
import org.apache.paimon.types.VectorType.isVectorStoreFile
import org.apache.paimon.utils.BranchManager

import org.apache.spark.internal.Logging
import org.apache.spark.sql.{Column, Dataset, Row, SparkSession}
import org.apache.spark.sql.PaimonUtils._
import org.apache.spark.sql.catalyst.analysis.EliminateSubqueryAliases
import org.apache.spark.sql.catalyst.analysis.SimpleAnalyzer.resolver
import org.apache.spark.sql.catalyst.expressions.{Alias, And, Attribute, AttributeReference, AttributeSet, CreateNamedStruct, EqualNullSafe, EqualTo, Expression, ExprId, GetStructField, If, IsNotNull, IsNull, Literal, Or, PythonUDF, SubqueryExpression}
import org.apache.spark.sql.catalyst.expressions.Literal.{FalseLiteral, TrueLiteral}
import org.apache.spark.sql.catalyst.plans.{FullOuter, LeftAnti, LeftOuter, LeftSemi}
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.execution.columnar.InMemoryRelation
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.functions.{col, udf}
import org.apache.spark.sql.paimon.shims.SparkShimLoader
import org.apache.spark.sql.types.{BooleanType, IntegerType, LongType, StructType}

import java.util.{HashMap => JHashMap}

import scala.collection.{immutable, mutable}
import scala.collection.JavaConverters._
import scala.collection.Searching.{search, Found, InsertionPoint}
import scala.collection.mutable.{ArrayBuffer, ListBuffer}
import scala.util.control.NonFatal

/** Command for Merge Into for Data Evolution paimon table. */
case class MergeIntoPaimonDataEvolutionTable(
    v2Table: SparkTable,
    targetTable: LogicalPlan,
    sourceTable: LogicalPlan,
    matchedCondition: Expression,
    matchedActions: Seq[MergeAction],
    notMatchedActions: Seq[MergeAction],
    notMatchedBySourceActions: Seq[MergeAction],
    allowPinnedSelfMergeShortcut: Boolean = false)
  extends PaimonRowLevelCommand
  with Logging {

  assert(
    matchedActions.forall {
      case _: UpdateAction | _: DeleteAction => true
      case _ => false
    },
    "Only SET and DELETE clauses are supported in MergeIntoPaimonDataEvolutionTable for SQL: " +
      "WHEN MATCHED."
  )
  assert(
    notMatchedActions.forall(x => x.isInstanceOf[InsertAction]),
    "Only INSERT clause is supported in MergeIntoPaimonDataEvolutionTable for SQL: WHEN NOT MATCHED."
  )
  assert(
    notMatchedBySourceActions.forall(x => x.isInstanceOf[DeleteAction]),
    "Only DELETE clause is supported in MergeIntoPaimonDataEvolutionTable for SQL: WHEN NOT " +
      "MATCHED BY SOURCE."
  )

  import MergeIntoPaimonDataEvolutionTable._

  private lazy val originalTargetRelation: DataSourceV2Relation =
    PaimonRelation.getPaimonRelation(targetTable)

  private lazy val matchedUpdateScanTarget: (SparkTable, DataSourceV2Relation) =
    if (matchedActions.nonEmpty) {
      withMatchedUpdateScanOptions(v2Table, originalTargetRelation)
    } else {
      (v2Table, originalTargetRelation)
    }

  private lazy val targetSparkTable: SparkTable = matchedUpdateScanTarget._1

  override lazy val table: FileStoreTable = targetSparkTable.getTable.asInstanceOf[FileStoreTable]

  private lazy val hasTargetSideDeleteActions: Boolean =
    matchedActions.exists(_.isInstanceOf[DeleteAction]) ||
      notMatchedBySourceActions.exists(_.isInstanceOf[DeleteAction])

  private lazy val hasMatchedDeleteActions: Boolean =
    matchedActions.exists(_.isInstanceOf[DeleteAction])

  assert(
    !hasTargetSideDeleteActions || table.coreOptions().deletionVectorsEnabled(),
    "MERGE INTO DELETE on DataEvolution table requires deletion-vectors.enabled=true."
  )

  private val updateColumns: Set[AttributeReference] = {
    val columns = mutable.Set[AttributeReference]()
    for (action <- matchedActions) {
      action match {
        case updateAction: UpdateAction =>
          for (assignment <- updateAction.assignments) {
            if (isModifiedAssignment(assignment)) {
              columns += assignmentKeyAttribute(assignment)
            }
          }
        case _ =>
      }
    }
    columns.toSet
  }

  /**
   * Self-Merge pattern:
   * {{{
   * MERGE INTO T AS t
   * USING T AS s
   * ON t._ROW_ID = s._ROW_ID
   * WHEN MATCHED THEN UPDATE ... SET ...
   * }}}
   * For this pattern, the execution can be optimized to:
   *
   * `Scan -> MergeRows -> Write`
   *
   * without any extra shuffle, join, or sort.
   */
  private case class SelfMergeSpec(residualCondition: Option[Expression])

  private def passthroughSourceRelation(plan: LogicalPlan): Option[DataSourceV2Relation] = {
    EliminateSubqueryAliases(plan) match {
      case relation: DataSourceV2Relation if isEligibleSelfMergeSource(relation) =>
        Some(relation)
      case Project(projectList, child) if isPassthroughProject(projectList, child) =>
        passthroughSourceRelation(child)
      case _ =>
        None
    }
  }

  private def isEligibleSelfMergeSource(relation: DataSourceV2Relation): Boolean =
    relation.table match {
      case sparkTable: SparkTable =>
        !TimeTravelUtil.hasTimeTravelOptions(Options.fromMap(sparkTable.getTable.options())) ||
        // Reference equality proves that both sides use the exact same pinned table and snapshot.
        // Keep this exception scoped to callers that explicitly construct such a self-merge.
        (allowPinnedSelfMergeShortcut && (sparkTable eq targetSparkTable))
      case _ => false
    }

  private def isPassthroughProject(projectList: Seq[Expression], child: LogicalPlan): Boolean = {
    val childAttributes = child.output ++ child.metadataOutput

    def isChildAttribute(attr: AttributeReference): Boolean =
      childAttributes.exists(_.exprId == attr.exprId)

    projectList.forall {
      case attr: AttributeReference => isChildAttribute(attr)
      case alias: Alias =>
        alias.child match {
          case attr: AttributeReference =>
            resolver(alias.name, attr.name) && isChildAttribute(attr)
          case _ => false
        }
      case _ => false
    }
  }

  /**
   * Identity of the Paimon table behind a relation: its storage location and branch. The relation
   * name is not enough: two catalogs can expose different tables under the same `database.table`
   * name, and a self-merge that only compares names would drop the source scan and silently rewrite
   * the source columns to the target's own.
   */
  private def paimonTableIdentity(relation: DataSourceV2Relation): Option[(String, String)] =
    relation.table match {
      case sparkTable: SparkTable =>
        sparkTable.getTable match {
          case fileStoreTable: FileStoreTable =>
            Some(
              (
                fileStoreTable.location().toString,
                BranchManager.normalizeBranch(CoreOptions.branch(fileStoreTable.options()))))
          case _ => None
        }
      case _ => None
    }

  private lazy val sameSourceAndTargetTable: Boolean = {
    val targetIdentity = paimonTableIdentity(originalTargetRelation)
    targetIdentity.isDefined && passthroughSourceRelation(sourceTable).exists {
      sourceRelation => paimonTableIdentity(sourceRelation) == targetIdentity
    }
  }

  private def isTargetRowId(attr: AttributeReference): Boolean = {
    attr.name == ROW_ID_NAME && (originalTargetRelation.output ++
      originalTargetRelation.metadataOutput).exists(_.exprId == attr.exprId)
  }

  private def isSourceRowId(attr: AttributeReference): Boolean = {
    attr.name == ROW_ID_NAME && (sourceTable.output ++ sourceTable.metadataOutput)
      .exists(_.exprId == attr.exprId)
  }

  private def isRowIdEquality(expression: Expression): Boolean = expression match {
    case EqualTo(left: AttributeReference, right: AttributeReference) =>
      (isTargetRowId(left) && isSourceRowId(right)) ||
      (isSourceRowId(left) && isTargetRowId(right))
    case _ => false
  }

  private lazy val isExactSelfMergeOnRowId: Boolean =
    sameSourceAndTargetTable && isRowIdEquality(matchedCondition)

  private lazy val selfMergeSpec: Option[SelfMergeSpec] = {
    if (!sameSourceAndTargetTable) {
      None
    } else {
      val conjuncts = splitConjunctivePredicates(matchedCondition)
      val rowIdEqualities = conjuncts.filter(isRowIdEquality)
      val residualConditions = conjuncts.filterNot(isRowIdEquality)
      val partitionRowType = table.schema().logicalPartitionType()
      val targetOnlyResidualConditions = residualConditions.filter {
        condition => canEvaluate(condition, targetTable) && canEvaluateWithinJoin(condition)
      }
      val allResidualConditionsArePartitionPredicates =
        extractMergePartitionFilters(targetOnlyResidualConditions, partitionRowType).size ==
          residualConditions.size && residualConditions.forall(canConvertToPaimonPredicate)

      if (rowIdEqualities.size != 1 || !allResidualConditionsArePartitionPredicates) {
        None
      } else {
        Some(SelfMergeSpec(residualConditions.reduceOption(And)))
      }
    }
  }

  private lazy val useSelfMergeShortcut: Boolean =
    selfMergeSpec.isDefined && notMatchedActions.isEmpty && notMatchedBySourceActions.isEmpty

  assert(
    !(isExactSelfMergeOnRowId &&
      (notMatchedActions.nonEmpty || notMatchedBySourceActions.nonEmpty)),
    "Self-Merge on _ROW_ID only supports WHEN MATCHED actions. WHEN NOT MATCHED and " +
      "WHEN NOT MATCHED BY SOURCE are not supported."
  )

  private lazy val targetRelation: DataSourceV2Relation = matchedUpdateScanTarget._2

  private lazy val sourceToTargetAttributes: Map[ExprId, AttributeReference] = {
    val targetAttrs = targetRelation.output ++ targetRelation.metadataOutput
    val sourceAttrs = sourceTable.output ++ sourceTable.metadataOutput
    sourceAttrs.flatMap {
      source =>
        targetAttrs.find(target => resolver(target.name, source.name)).map(source.exprId -> _)
    }.toMap
  }

  private def rewriteSourceToTarget(expression: Expression): Expression = {
    expression.transform {
      case attr: AttributeReference if sourceToTargetAttributes.contains(attr.exprId) =>
        sourceToTargetAttributes(attr.exprId)
    }
  }

  private def rewriteToTargetOnly(expression: Expression): Option[Expression] = {
    val rewritten = rewriteSourceToTarget(expression)
    val targetExprIds = targetRelation.output.map(_.exprId).toSet
    if (rewritten.references.forall(attr => targetExprIds.contains(attr.exprId))) {
      Some(rewritten)
    } else {
      None
    }
  }

  lazy val tableSchema: StructType = targetSparkTable.schema

  override def run(sparkSession: SparkSession): Seq[Row] = {
    val pinnedSource =
      if (
        table.coreOptions().dataEvolutionMergeIntoNarrowSource() &&
        !table.coreOptions().dataEvolutionMergeIntoSourcePersist() &&
        canReuseMergeJoin(sparkSession) && narrowSharedSourceKey.isDefined &&
        sourceTable.output.exists(
          attr =>
            allSharedDependencies.contains(attr.exprId) &&
              !updateSharedDependencies.contains(attr.exprId))
      ) {
        // Pinning replaces the scan and can bypass Spark's cache for the source or a child.
        val cachedPlan = createDataset(sparkSession, sourceTable).queryExecution.withCachedData
        if (cachedPlan.exists(_.isInstanceOf[InMemoryRelation])) {
          None
        } else {
          pinNarrowSource(sourceTable, originalTargetRelation)
        }
      } else {
        None
      }
    val command = pinnedSource.map(source => copy(sourceTable = source)).getOrElse(this)
    // Persist the schema that the analyzer evolved in memory (commit deferred to execution).
    SchemaEvolutionHelper.commitEvolvedSchemaAtExecution(table, targetRelation, sparkSession)
    command.invokeMergeWithPartitionPruning(sparkSession, pinnedSource.isDefined)
    Seq.empty[Row]
  }

  private def invokeMergeWithPartitionPruning(
      sparkSession: SparkSession,
      narrowSource: Boolean): Unit = {
    val optimized = table.coreOptions().dataEvolutionMetadataMemoryOptimizationEnabled()
    val (updates, otherMessages, readSnapshotId) =
      prepareMergeInto(sparkSession, optimized, narrowSource)
    if (optimized) commitPrepared(sparkSession, updates, otherMessages, readSnapshotId)
  }

  private def commitPrepared(
      sparkSession: SparkSession,
      updates: Seq[CommitMessage],
      otherMessages: Seq[CommitMessage],
      readSnapshotId: Long): Unit = {
    DataEvolutionRowIdConflictCommitter.commit(
      sparkSession,
      table,
      targetRelation,
      writer,
      updates,
      otherMessages,
      readSnapshotId,
      Snapshot.Operation.MERGE)
  }

  // All preparation jobs have completed when this returns. Keep their plans and cached outputs
  // out of the commit frame, while retaining the messages needed for conflict retries.
  private def prepareMergeInto(
      sparkSession: SparkSession,
      optimized: Boolean,
      narrowSource: Boolean): (Seq[CommitMessage], Seq[CommitMessage], Long) = {
    if (!table.coreOptions().dataEvolutionMetadataStreamingEnabled()) {
      return prepareMergeJobs(sparkSession, optimized, narrowSource, None)
    }
    val maxDiskBytes = table.coreOptions().dataEvolutionMetadataMaxDiskSize()
    val metadata = new DataEvolutionMergeMetadata(SparkUtils.createIOManager(), maxDiskBytes)
    try {
      val prepared = prepareMergeJobs(sparkSession, optimized, narrowSource, Some(metadata))
      metadata.close()
      prepared
    } catch {
      case failure: Throwable =>
        try metadata.close()
        catch {
          case cleanupFailure: Throwable =>
            if (cleanupFailure ne failure) failure.addSuppressed(cleanupFailure)
        }
        throw failure
    }
  }

  private def prepareMergeJobs(
      sparkSession: SparkSession,
      optimized: Boolean,
      narrowSource: Boolean,
      metadataOwner: Option[DataEvolutionMergeMetadata])
      : (Seq[CommitMessage], Seq[CommitMessage], Long) = {
    val staticPartitions =
      if (
        notMatchedBySourceActions.isEmpty && !table.partitionKeys().isEmpty && !useSelfMergeShortcut
      ) {
        val keys = table
          .partitionKeys()
          .asScala
          .flatMap(key => targetRelation.output.find(attr => resolver(attr.name, key)))
          .toSeq
        if (keys.size == table.partitionKeys().size()) {
          MergeStaticPartitions.restrict(sourceTable, keys, matchedCondition)
        } else None
      } else None

    val rewrite =
      staticPartitions.filterNot(_ => MergeStaticPartitions.usesCache(sparkSession, sourceTable))
    val rewrittenSource = rewrite.map(_._1)
    val staticTargetFilter = rewrite.flatMap(_._2)
    val staticTargetPredicate = staticTargetFilter.flatMap(tryConvertToPaimonPredicate)

    val readSnapshot = TimeTravelUtil.tryTravelOrLatest(table)
    if (
      readSnapshot != null && !narrowSource &&
      sparkSession.conf.getOption(MergeRuntimePartitions.Enabled).exists(_.toBoolean) &&
      notMatchedBySourceActions.isEmpty &&
      !useSelfMergeShortcut && mergePartitionPredicate.isEmpty &&
      staticTargetPredicate.isEmpty
    ) {
      var prepared: (Seq[CommitMessage], Seq[CommitMessage], Long) = (Nil, Nil, -1L)
      MergeRuntimePartitions.withPrunedSource(
        sparkSession,
        table,
        targetRelation,
        rewrittenSource.getOrElse(sourceTable),
        matchedCondition,
        AttributeSet(mergeReadExpressions.flatMap(_.references))) {
        (partitions, source) =>
          prepared = invokeMergeInto(
            sparkSession,
            optimized,
            readSnapshot,
            partitions,
            source,
            rewrittenSource,
            staticTargetPredicate,
            narrowSource,
            metadataOwner)
      }
      prepared
    } else {
      invokeMergeInto(
        sparkSession,
        optimized,
        readSnapshot,
        None,
        None,
        rewrittenSource,
        staticTargetPredicate,
        narrowSource,
        metadataOwner)
    }
  }

  private def invokeMergeInto(
      sparkSession: SparkSession,
      optimized: Boolean,
      readSnapshot: Snapshot,
      runtimePartitions: Option[Seq[BinaryRow]],
      checkpointedSource: Option[Dataset[Row]],
      rewrittenSource: Option[LogicalPlan],
      staticTargetPredicate: Option[Predicate],
      narrowSource: Boolean,
      metadataOwner: Option[DataEvolutionMergeMetadata])
      : (Seq[CommitMessage], Seq[CommitMessage], Long) = {
    val snapshotReader = table.newSnapshotReader()
    if (readSnapshot != null) {
      snapshotReader.withSnapshot(readSnapshot)
    }
    pushDownMergeFilters(snapshotReader, staticTargetPredicate)
    if (optimized) {
      // Preparation only needs file identity and row-id ranges after pruning.
      snapshotReader.dropStats()
    }
    val tableSplits: Seq[DataSplit] = runtimePartitions match {
      case Some(partitions) if partitions.isEmpty => Seq.empty
      case partitions =>
        partitions.foreach(values => snapshotReader.withPartitionFilter(values.asJava))
        val plan = metadataOwner match {
          case Some(owner) => owner.read(snapshotReader)
          case None => snapshotReader.read()
        }
        plan.splits().asScala.map(_.asInstanceOf[DataSplit]).toSeq
    }

    val (firstRowIds, rowIdRangeEnds, firstRowIdToBlobFirstRowIds) =
      if (metadataOwner.isDefined) {
        val summary = DataEvolutionMergeMetadata.summarize(tableSplits)
        (summary.firstRowIds, summary.rowIdRangeEnds, summary.firstRowIdToBlobFirstRowIds)
      } else {
        val normalDataFiles: Seq[DataFileMeta] = tableSplits
          .flatMap(_.dataFiles().asScala)
          .filter {
            file =>
              file.firstRowId() != null &&
              !isBlobFile(file.fileName()) &&
              !isVectorStoreFile(file.fileName())
          }
        val starts: immutable.IndexedSeq[Long] = normalDataFiles
          .map(file => file.firstRowId().asInstanceOf[Long])
          .distinct
          .sorted
          .toIndexedSeq
        val rangeEnds = normalDataFiles
          .groupBy(_.firstRowId().longValue())
          .map { case (first, files) => first -> files.map(file => first + file.rowCount()).max }
        val ends: immutable.IndexedSeq[Long] = starts.map(rangeEnds)
        val mapping = new mutable.HashMap[Long, List[Long]]()
        val files = tableSplits
          .flatMap(_.dataFiles().asScala)
          .filter(file => isBlobFile(file.fileName()))
          .sortBy(f => f.firstRowId())
        for (file <- files) {
          val firstRowId = file.firstRowId().asInstanceOf[Long]
          val firstIdInNormalFile = floorBinarySearch(starts, firstRowId)
          mapping.update(
            firstIdInNormalFile,
            mapping.getOrElseUpdate(firstIdInNormalFile, List.empty[Long]) :+ firstRowId)
        }
        (starts, ends, mapping.toMap)
      }

    val cachedSourceDss: Option[Dataset[Row]] =
      if (
        checkpointedSource.isEmpty &&
        table.coreOptions().dataEvolutionMergeIntoSourcePersist() &&
        (matchedActions.nonEmpty || notMatchedActions.nonEmpty || notMatchedBySourceActions.nonEmpty)
      ) {
        val dss = createDataset(sparkSession, rewrittenSource.getOrElse(sourceTable))
        dss.persist()
        Some(dss)
      } else {
        None
      }

    val preparedSourceDss = checkpointedSource.orElse(cachedSourceDss).orElse {
      rewrittenSource.map(plan => createDataset(sparkSession, plan))
    }

    var targetActionCleanup = () => ()
    var sharedMatches: Option[SharedMergeJoin] = None
    try {
      // step 1: find the related data splits for matched / insert actions.
      lazy val matchedOrInsertDataSplits: Seq[DataSplit] = targetRelatedSplits(
        sparkSession,
        tableSplits,
        firstRowIds,
        rowIdRangeEnds,
        firstRowIdToBlobFirstRowIds,
        preparedSourceDss,
        metadataOwner,
        runtimePartitions.isDefined || staticTargetPredicate.isDefined
      )
      lazy val touchedFileTargetRelation =
        createNewScanPlan(matchedOrInsertDataSplits, targetRelation)

      if (canReuseMergeJoin(sparkSession) && matchedOrInsertDataSplits.nonEmpty) {
        sharedMatches = Some(
          createSharedMergeJoin(
            sparkSession,
            touchedFileTargetRelation,
            preparedSourceDss,
            narrowSource))
      }

      // step 2: invoke target-side action
      val matchedResult =
        if (matchedActions.nonEmpty) {
          val result = targetActionInvoke(
            matchedOrInsertDataSplits,
            sparkSession,
            touchedFileTargetRelation,
            firstRowIds,
            preparedSourceDss,
            sharedMatches)
          targetActionCleanup = result.cleanup
          result
        } else {
          TargetActionResult(Nil, None, () => ())
        }
      val notMatchedBySourceDvs =
        if (notMatchedBySourceActions.nonEmpty) {
          notMatchedBySourceDeletionVectors(
            sparkSession,
            readSnapshot,
            preparedSourceDss,
            metadataOwner)
        } else None

      // Merge deletion vectors generated from NMBS and matched conditions
      // These two statement branch could generate deletion vectors for same files!
      val deleteCommit = persistMergedDeletionVectors(
        Seq(matchedResult.deletionVectors, notMatchedBySourceDvs).flatten,
        readSnapshot)

      // step 3: invoke insert action
      val insertCommit =
        if (notMatchedActions.nonEmpty)
          insertActionInvoke(
            sparkSession,
            touchedFileTargetRelation,
            preparedSourceDss,
            sharedMatches)
        else Nil

      val updates = matchedResult.commitMessages
      val otherMessages =
        if (optimized) CommitMessageSeq.concat(Seq(deleteCommit, insertCommit))
        else deleteCommit ++ insertCommit
      val readSnapshotId = if (readSnapshot == null) -1L else readSnapshot.id()
      if (optimized) {
        (updates, otherMessages, readSnapshotId)
      } else {
        commitPrepared(sparkSession, updates, otherMessages, readSnapshotId)
        (Nil, Nil, -1L)
      }
    } finally {
      try {
        targetActionCleanup()
      } finally {
        try {
          sharedMatches.foreach(_.cleanup())
        } finally {
          cachedSourceDss.foreach(_.unpersist(blocking = false))
        }
      }
    }
  }

  private lazy val mergeReadExpressions: Seq[Expression] = {
    Seq(matchedCondition) ++ (matchedActions ++ notMatchedActions).flatMap {
      case update: UpdateAction =>
        update.condition.toSeq ++ update.assignments
          .filter(a => updateColumns.contains(assignmentKeyAttribute(a)))
          .map(_.value)
      case insert: InsertAction =>
        insert.condition.toSeq ++ insert.assignments.map(_.value)
      case action => action.condition.toSeq
    }
  }

  private def canReuseMergeJoin(sparkSession: SparkSession): Boolean = {
    table.coreOptions().dataEvolutionMergeIntoJoinReuse() &&
    sparkSession.conf.get("spark.sql.adaptive.enabled").toBoolean &&
    sparkSession.conf.get("spark.sql.adaptive.coalescePartitions.enabled").toBoolean &&
    matchedActions.nonEmpty && matchedActions.forall(_.isInstanceOf[UpdateAction]) &&
    notMatchedActions.nonEmpty && notMatchedBySourceActions.isEmpty &&
    mergeReadExpressions.forall(e => e.deterministic && !SubqueryExpression.hasSubquery(e)) &&
    !sourceTable.exists(
      p => p.expressions.exists(e => !e.deterministic || SubqueryExpression.hasSubquery(e))) &&
    !matchedCondition.exists(_.isInstanceOf[PythonUDF]) &&
    !table.rowType().getFields.asScala.exists {
      field => BlobType.isBlobFileField(field.`type`()) || field.`type`().isInstanceOf[VectorType]
    }
  }

  private lazy val updateSharedDependencies: Set[ExprId] = {
    val expressions = Seq(matchedCondition) ++ matchedActions.flatMap {
      case update: UpdateAction =>
        update.condition.toSeq ++ update.assignments
          .filter(a => updateColumns.contains(assignmentKeyAttribute(a)))
          .map(_.value)
      case action => action.condition.toSeq
    }
    (expressions.flatMap(extractFields) ++ updateColumns).map(_.exprId).toSet
  }

  private lazy val allSharedDependencies: Set[ExprId] =
    (mergeReadExpressions.flatMap(extractFields) ++ updateColumns).map(_.exprId).toSet

  private def narrowSharedSourceKey: Option[AttributeReference] = {
    val sourceIds = sourceTable.output.map(_.exprId).toSet
    val targetIds = targetRelation.output.map(_.exprId).toSet
    def eligible(source: AttributeReference, target: AttributeReference): Boolean =
      sourceIds.contains(source.exprId) && targetIds.contains(target.exprId) &&
        (source.dataType == IntegerType || source.dataType == LongType) &&
        source.dataType == target.dataType
    matchedCondition match {
      case EqualTo(left: AttributeReference, right: AttributeReference) =>
        if (eligible(left, right)) Some(left)
        else if (eligible(right, left)) Some(right)
        else None
      case _ => None
    }
  }

  private case class SharedMergeJoin(
      dataset: Dataset[Row],
      targetMarkerId: ExprId,
      sourceMarkerId: ExprId,
      cleanup: () => Unit,
      rereadSourceKey: Option[AttributeReference]) {
    def targetMarker(plan: LogicalPlan): Attribute =
      plan.output.find(_.exprId == targetMarkerId).get

    def sourceMarker(plan: LogicalPlan): Attribute =
      plan.output.find(_.exprId == sourceMarkerId).get
  }

  private def createSharedMergeJoin(
      sparkSession: SparkSession,
      touchedFileTargetRelation: DataSourceV2Relation,
      persistSourceDss: Option[Dataset[Row]],
      narrowSource: Boolean): SharedMergeJoin = {
    val rereadKey = if (narrowSource) narrowSharedSourceKey else None
    val needed = if (rereadKey.isDefined) updateSharedDependencies else allSharedDependencies
    val targetAttributes = (targetRelation.output ++ targetRelation.metadataOutput)
      .foldLeft(Seq.empty[AttributeReference]) {
        (attrs, attr) => if (attrs.exists(_.exprId == attr.exprId)) attrs else attrs :+ attr
      }
      .filter(attr => needed.contains(attr.exprId) || attr.name == ROW_ID_NAME)
    val targetRead = touchedFileTargetRelation.copy(output = targetAttributes)
    val targetMarker = Alias(TrueLiteral, ROW_FROM_TARGET)()
    val sourceMarker = Alias(TrueLiteral, ROW_FROM_SOURCE)()
    val targetProject = Project(targetRead.output :+ targetMarker, targetRead)
    val sourceRead = persistSourceDss.map(_.queryExecution.logical).getOrElse(sourceTable)
    val sourceProject = Project(
      sourceRead.output.filter(attr => needed.contains(attr.exprId)) :+ sourceMarker,
      sourceRead)
    val (dataset, cleanup) = createDiskCachedDataset(
      sparkSession,
      Join(targetProject, sourceProject, FullOuter, Some(matchedCondition), JoinHint.NONE))
    SharedMergeJoin(dataset, targetMarker.exprId, sourceMarker.exprId, cleanup, rereadKey)
  }

  private def pushDownMergeFilters(
      snapshotReader: SnapshotReader,
      staticTargetPredicate: Option[Predicate]): Unit = {
    val predicates =
      Seq(mergePartitionPredicate, selfMergeActionPredicate, staticTargetPredicate).flatten
    if (predicates.nonEmpty) {
      snapshotReader.withFilter(PredicateBuilder.and(predicates: _*))
    }
  }

  private def mergePartitionPredicate: Option[Predicate] = {
    val partitionRowType = table.schema().logicalPartitionType()
    if (partitionRowType.getFieldCount == 0) {
      return None
    }

    // matchedCondition comes from MergeIntoTable.mergeCondition, which is the MERGE ON condition.
    val partitionPredicates = getExpressionOnlyRelated(matchedCondition, targetTable)
      .map(splitConjunctivePredicates)
      .map(extractMergePartitionFilters(_, partitionRowType))
      .getOrElse(Seq.empty)

    if (partitionPredicates.nonEmpty) {
      convertConditionToPaimonPredicate(
        partitionPredicates.reduce(And),
        targetRelation.output,
        rowType,
        ignorePartialFailure = true)
    } else {
      None
    }
  }

  private def selfMergeActionPredicate: Option[Predicate] = {
    if (
      !useSelfMergeShortcut ||
      !table.coreOptions().dataEvolutionMergeIntoFilePruning() ||
      matchedActions.isEmpty ||
      matchedActions.exists(_.condition.isEmpty)
    ) {
      return None
    }

    val actionCondition = matchedActions.flatMap(_.condition).reduce(Or)
    if (!actionCondition.deterministic) {
      return None
    }

    rewriteToTargetOnly(actionCondition).flatMap {
      targetOnlyCondition =>
        try {
          convertConditionToPaimonPredicate(
            targetOnlyCondition,
            targetRelation.output,
            rowType,
            ignorePartialFailure = false)
        } catch {
          case NonFatal(_) => None
        }
    }
  }

  private def extractMergePartitionFilters(
      filters: Seq[Expression],
      partitionRowType: RowType): Seq[Expression] = {
    val partitionColumns = partitionRowType.getFieldNames.asScala.toSet
    filters.filter {
      f =>
        f.deterministic &&
        f.references.forall(attr => partitionColumns.exists(_.equalsIgnoreCase(attr.name))) &&
        !SubqueryExpression.hasSubquery(f) &&
        f.collect { case _: PythonUDF => true }.isEmpty
    }
  }

  private def canConvertToPaimonPredicate(expression: Expression): Boolean =
    tryConvertToPaimonPredicate(expression).isDefined

  private def tryConvertToPaimonPredicate(expression: Expression): Option[Predicate] = {
    try {
      convertConditionToPaimonPredicate(
        expression,
        targetRelation.output,
        rowType,
        ignorePartialFailure = false)
    } catch {
      case NonFatal(_) => None
    }
  }

  private def targetRelatedSplits(
      sparkSession: SparkSession,
      tableSplits: Seq[DataSplit],
      firstRowIds: immutable.IndexedSeq[Long],
      rowIdRangeEnds: immutable.IndexedSeq[Long],
      firstRowIdToBlobFirstRowIds: Map[Long, List[Long]],
      preparedSourceDss: Option[Dataset[Row]],
      metadataOwner: Option[DataEvolutionMergeMetadata],
      targetPruned: Boolean): Seq[DataSplit] = {
    // Self-Merge shortcut:
    // Snapshot-level merge filters have already removed unrelated splits. MergeRows preserves
    // rows in the remaining splits which do not satisfy any matched action condition.
    if (useSelfMergeShortcut || (targetPruned && tableSplits.isEmpty)) {
      return tableSplits
    }

    if (!table.coreOptions().dataEvolutionMergeIntoFilePruning()) {
      logInfo(
        "Skip file-level pruning for MergeInto partial column update on data-evolution table " +
          s"${table.name()}.")
      return tableSplits
    }

    val sourceDss = preparedSourceDss.getOrElse(createDataset(sparkSession, sourceTable))

    // Candidate splits with deletion vectors can hide deleted _ROW_IDs inside physical file
    // ranges; keep the newly admitted compound conditions on the target-join pruning path so
    // unmatched partitions with deletion vectors are not pulled into partial-column rewrites.
    val hasDeletionFiles = tableSplits.exists {
      split =>
        split.deletionFiles().isPresent &&
        split.deletionFiles().get().asScala.exists(_ != null)
    }

    val firstRowIdsTouched = extractSourceRowIdMapping match {
      case Some((sourceRowIdAttr, sourceFilter)) if !(sourceFilter.isDefined && hasDeletionFiles) =>
        // Shortcut: Directly get _FIRST_ROW_IDs from the source table after source-only pruning.
        val filteredSourceDss =
          sourceFilter.map(f => sourceDss.filter(toColumn(f))).getOrElse(sourceDss)
        findRelatedFirstRowIds(
          filteredSourceDss,
          sparkSession,
          firstRowIds,
          rowIdRangeEnds,
          firstRowIdToBlobFirstRowIds,
          toColumn(sourceRowIdAttr)).toSet

      case _ =>
        // Perform the full join to find related _FIRST_ROW_IDs.
        val targetScan =
          if (targetPruned) createNewScanPlan(tableSplits, targetRelation)
          else targetRelation
        // Bind the target RowID before joining. Spark 3.2 can otherwise add metadata columns
        // to the source UNION while resolving the RowID projection above the join.
        val neededMetadata = targetRelation.metadataOutput.filter {
          attr =>
            !targetScan.outputSet.contains(attr) &&
            (attr.name == ROW_ID_NAME || matchedCondition.references.contains(attr))
        }
        val probe = targetScan.copy(output = targetScan.output ++ neededMetadata)
        val targetRowId = probe.output.find(_.name == ROW_ID_NAME).get
        val targetDss = createDataset(sparkSession, probe)
        findRelatedFirstRowIds(
          targetDss.alias("_left").join(sourceDss, toColumn(matchedCondition), "inner"),
          sparkSession,
          firstRowIds,
          rowIdRangeEnds,
          firstRowIdToBlobFirstRowIds,
          toColumn(targetRowId)
        ).toSet
    }

    if (metadataOwner.isDefined) {
      if (firstRowIdsTouched.isEmpty) return Nil
      return metadataOwner.get.prune(
        tableSplits,
        file => file.firstRowId() != null && firstRowIdsTouched.contains(file.firstRowId()))
    }

    tableSplits
      .map(
        split =>
          split.filterDataFile(
            file => file.firstRowId() != null && firstRowIdsTouched.contains(file.firstRowId())))
      .filter(optional => optional.isPresent)
      .map(_.get())
  }

  private case class TargetActionResult(
      commitMessages: Seq[CommitMessage],
      deletionVectors: Option[Dataset[SparkDeletionVector]],
      cleanup: () => Unit)

  private def targetActionInvoke(
      dataSplits: Seq[DataSplit],
      sparkSession: SparkSession,
      touchedFileTargetRelation: DataSourceV2Relation,
      firstRowIds: immutable.IndexedSeq[Long],
      persistSourceDss: Option[Dataset[Row]],
      sharedMatches: Option[SharedMergeJoin]): TargetActionResult = {
    if (dataSplits.isEmpty) {
      return TargetActionResult(Nil, None, () => ())
    }

    val conditionFields = extractFields(matchedCondition)
    val allFields = mutable.SortedSet.empty[AttributeReference](
      (o1, o2) => {
        o1.toString().compareTo(o2.toString())
      }) ++ conditionFields

    val updateColumnsSorted = updateColumns.toSeq.sortBy(
      s => targetTable.output.map(x => x.toString()).indexOf(s.toString()))

    // Different Spark versions might produce duplicate attributes between `output` and
    // `metadataOutput`, so manually deduplicate by `exprId`.
    val metadataColumns = (targetRelation.output ++ targetRelation.metadataOutput)
      .filter(attr => attr.name.equals(ROW_ID_NAME))
      .groupBy(_.exprId)
      .map { case (_, attrs) => attrs.head }
      .toSeq

    // Find raw blob update columns and avoid reading them from target table
    val blobInlineFields = table.coreOptions().blobInlineField().asScala.toSet
    val rawBlobFields = table
      .rowType()
      .getFields
      .asScala
      .filter(
        field =>
          BlobType.isBlobFileField(field.`type`()) &&
            !blobInlineFields.exists(inlineField => resolver(inlineField, field.name())))
    val rawBlobFieldNames = rawBlobFields
      .map(_.name())
      .toSet
    def isRawBlobUpdateColumn(attr: AttributeReference): Boolean = {
      rawBlobFieldNames.exists(rawBlobFieldName => resolver(rawBlobFieldName, attr.name))
    }

    // The final output is composed by updated columns, metadata columns and blob marker columns.
    // Marker columns are used to mark whether a blob field should be written with placeholder
    val rawBlobUpdateColumns = updateColumnsSorted.filter(isRawBlobUpdateColumn)

    def modifiedRawBlobNames(action: UpdateAction): Set[String] = {
      action.assignments.flatMap {
        assignment =>
          if (isModifiedAssignment(assignment)) {
            val key = assignmentKeyAttribute(assignment)
            rawBlobUpdateColumns.find(_.sameRef(key)).map(_.name)
          } else {
            None
          }
      }.toSet
    }

    val rawBlobMarkerNames =
      rawBlobMarkerNamesAvoiding(
        rawBlobUpdateColumns.size,
        updateColumnsSorted.map(_.name) ++ sourceTable.output.map(_.name))
    val rawBlobMarkerNamesByColumn = rawBlobUpdateColumns
      .zip(rawBlobMarkerNames)
      .map { case (attr, markerName) => attr.name -> markerName }
      .toMap
    val rawBlobMarkerAttributes = rawBlobUpdateColumns.map(
      attr =>
        AttributeReference(rawBlobMarkerNamesByColumn(attr.name), BooleanType, nullable = false)())
    val deletedAttribute =
      AttributeReference(MERGE_DELETED_NAME, BooleanType, nullable = false)()
    // Row metadata, _FIRST_ROW_ID added by addFirstRowId, and the delete marker.
    val fixedMergeOutputColumnCount = metadataColumns.size + 2

    // Sub-field-level pruning: for a struct column whose SET only touches some sub-fields, only the
    // changed leaves are written (an incremental column-group file containing the partial struct);
    // the rest are copied from the target. Falls back to whole-column write when the changed leaves
    // cannot be safely determined, so behaviour never regresses.
    val matchedUpdateActions = matchedActions.collect { case ua: UpdateAction => ua }
    // Gated by data-evolution.nested-field.enabled (default off): when disabled, no column is
    // pruned, so every struct column is rewritten whole (behaviour identical to before this
    // feature). When enabled, struct columns whose SET only touches some sub-fields are pruned.
    val nestedFieldEnabled = table.coreOptions().dataEvolutionNestedFieldEnabled()
    val prunedByExprId: Map[ExprId, (Seq[Seq[String]], StructType)] =
      if (!nestedFieldEnabled) Map.empty
      else
        updateColumnsSorted.flatMap {
          attr =>
            if (rawBlobUpdateColumns.exists(_.sameRef(attr))) {
              None
            } else {
              attr.dataType match {
                case st: StructType =>
                  val perAction = matchedUpdateActions.flatMap {
                    ua =>
                      ua.assignments
                        .find(
                          a => isModifiedAssignment(a) && assignmentKeyAttribute(a).sameRef(attr))
                        .map(a => changedLeaves(a.value, st, attr))
                  }
                  if (perAction.isEmpty || perAction.exists(_.isEmpty)) {
                    None
                  } else {
                    val actionOrderedUnion = perAction.flatten.flatten.map(_._1).distinct
                    // The reader composes a split struct only one level deep, so only prune when
                    // every change addresses a direct sub-field of the top-level struct (depth 1).
                    // A deeper change (e.g. nest.inner.x) would split an inner struct across files,
                    // which the read path does not support, so fall back to a whole-column write.
                    // Prune only when the changed direct sub-fields are a strict subset of all of
                    // them (otherwise the whole column is rewritten anyway).
                    val allDepthOne = actionOrderedUnion.forall(_.size == 1)
                    if (
                      actionOrderedUnion.isEmpty || !allDepthOne ||
                      actionOrderedUnion.size >= st.fields.length
                    ) {
                      None
                    } else {
                      // actionOrderedUnion reflects the order the SET clauses were written in,
                      // which need not match st's field declaration order. buildPrunedStruct /
                      // prunedStructType always lay the physical output struct out in st's
                      // declaration order (they use the path set only as a filter, not an
                      // ordering), so canonicalize here once and reuse this exact order for
                      // writePaths below - otherwise the persisted writeType/writeCols order can
                      // disagree with the physical column order and a reader would decode values
                      // under the wrong field names.
                      val fieldOrder = st.fieldNames.zipWithIndex.toMap
                      val union = actionOrderedUnion.sortBy(p => fieldOrder(p.head))
                      Some(attr.exprId -> (union, prunedStructType(st, union)))
                    }
                  }
                case _ => None
              }
            }
        }.toMap

    val prunedUpdateColumns = updateColumnsSorted.map {
      attr =>
        prunedByExprId.get(attr.exprId) match {
          case Some((_, prunedType)) =>
            AttributeReference(attr.name, prunedType, attr.nullable)()
          case None => attr
        }
    }
    val mergeOutput = (prunedUpdateColumns ++ metadataColumns ++ rawBlobMarkerAttributes) :+
      deletedAttribute

    val targetMatchedActions = matchedActions.map {
      case update: UpdateAction =>
        UpdateAction.apply(
          update.condition,
          update.assignments.filter(a => updateColumnsSorted.contains(assignmentKeyAttribute(a))))
      case delete: DeleteAction => delete
      case other =>
        throw new UnsupportedOperationException(s"Unsupported matched action: $other.")
    }

    // All fields are composed by:
    // 1. Match condition fields
    // 2. For each target-side action, the condition fields and the assignment value fields
    // 3. All updated fields exclude raw blob fields
    for (action <- targetMatchedActions) {
      action.condition.foreach(condition => allFields ++= extractFields(condition))
      action match {
        case update: UpdateAction =>
          for (assignment <- update.assignments) {
            if (isModifiedAssignment(assignment)) {
              allFields ++= extractFields(assignment.value)
            }
          }
        case _ =>
      }
    }
    allFields ++= updateColumnsSorted.filterNot(isRawBlobUpdateColumn)

    def assignmentValue(action: UpdateAction, attr: AttributeReference): Expression = {
      action.assignments
        .find(assignment => assignmentKeyAttribute(assignment).sameRef(attr))
        .map(_.value)
        .getOrElse(attr)
    }

    // the output projection for update from source table
    def updateOutput(action: UpdateAction, rawBlobModified: Set[String]): Seq[Expression] = {
      val updatedColumns = updateColumnsSorted.map {
        attr =>
          if (
            rawBlobUpdateColumns.exists(_.sameRef(attr)) && !rawBlobModified.contains(attr.name)
          ) {
            Literal(null, attr.dataType)
          } else {
            prunedByExprId.get(attr.exprId) match {
              case Some((paths, prunedType)) =>
                val st = attr.dataType.asInstanceOf[StructType]
                val actionMap =
                  changedLeaves(assignmentValue(action, attr), st, attr)
                    .getOrElse(Seq.empty)
                    .toMap
                val built = buildPrunedStruct(
                  st,
                  Nil,
                  paths,
                  p => actionMap.getOrElse(p, passthroughExpr(attr, st, p)))
                if (actionMap.isEmpty) {
                  // This action's assignment doesn't touch any leaf of this column (e.g. a
                  // different WHEN MATCHED clause set it, or the rebuild was a no-op), so this is
                  // a pure passthrough of attr - same guard as copyOutput below, a NULL source
                  // struct must stay NULL rather than becoming a non-null struct of null leaves.
                  If(IsNull(attr), Literal(null, prunedType), built)
                } else {
                  // At least one leaf was explicitly set by this action: the struct must
                  // materialize even if attr was NULL (e.g. `SET nest.a = 5` on a previously NULL
                  // nest), or the explicit assignment would be silently discarded.
                  built
                }
              case None => assignmentValue(action, attr)
            }
          }
      }
      val metadata = metadataColumns.map(attr => assignmentValue(action, attr))
      val markers = rawBlobUpdateColumns.map {
        attr =>
          if (rawBlobModified.contains(attr.name)) {
            FalseLiteral
          } else {
            TrueLiteral
          }
      }
      updatedColumns ++ metadata ++ markers :+ FalseLiteral
    }

    // the output projection for target table copy
    def copyOutput(deleted: Boolean): Seq[Expression] = {
      val copiedColumns = updateColumnsSorted.map {
        attr =>
          if (rawBlobUpdateColumns.exists(_.sameRef(attr))) {
            Literal(null, attr.dataType)
          } else {
            prunedByExprId.get(attr.exprId) match {
              case Some((paths, prunedType)) =>
                val st = attr.dataType.asInstanceOf[StructType]
                val built = buildPrunedStruct(st, Nil, paths, p => passthroughExpr(attr, st, p))
                // Same NULL guard as updateOutput: a copied-through NULL struct must stay NULL.
                If(IsNull(attr), Literal(null, prunedType), built)
              case None => attr
            }
          }
      }
      val deletedLiteral = if (deleted) TrueLiteral else FalseLiteral
      copiedColumns ++ metadataColumns ++ rawBlobUpdateColumns.map(_ => TrueLiteral) :+
        deletedLiteral
    }

    def reorderPartialWriteColumns(dataset: Dataset[Row]): Dataset[Row] = {
      val columns =
        updateColumnsSorted.map(attr => quotedColumn(attr.name)) ++
          Seq(quotedColumn(ROW_ID_NAME), quotedColumn(FIRST_ROW_ID_NAME)) ++
          rawBlobMarkerAttributes.map(attr => quotedColumn(attr.name))
      dataset.select(columns: _*)
    }

    val keepCopyInstructions = Seq(
      SparkShimLoader.shim
        .mergeRowsKeepCopy(TrueLiteral, copyOutput(deleted = false))
        .asInstanceOf[MergeRows.Instruction])

    def matchedActionInstruction(action: MergeAction): MergeRows.Instruction = {
      action match {
        case update: UpdateAction =>
          SparkShimLoader.shim
            .mergeRowsKeepUpdate(
              update.condition.getOrElse(TrueLiteral),
              updateOutput(update, modifiedRawBlobNames(update)))
            .asInstanceOf[MergeRows.Instruction]
        case DeleteAction(condition) =>
          SparkShimLoader.shim
            .mergeRowsKeepUpdate(condition.getOrElse(TrueLiteral), copyOutput(deleted = true))
            .asInstanceOf[MergeRows.Instruction]
        case other =>
          throw new UnsupportedOperationException(s"Unsupported matched action: $other.")
      }
    }

    def matchedActionInstructions(actions: Seq[MergeAction]): Seq[MergeRows.Instruction] =
      actions.map(matchedActionInstruction) ++ keepCopyInstructions

    val targetActionOutput: Dataset[Row] = if (useSelfMergeShortcut) {
      // Self-Merge shortcut:
      // - Scan the target table only (no source scan, no join), and read all columns required by
      //   merge condition and update expressions.
      // - Rewrite all source-side AttributeReferences to the corresponding target attributes.
      // - The scan output already satisfies the required partitioning and ordering for partial
      //   updates, so no extra shuffle or sort is needed.

      val targetAttrsDedup: Seq[AttributeReference] =
        (targetRelation.output ++ targetRelation.metadataOutput)
          .groupBy(_.exprId)
          .map { case (_, attrs) => attrs.head }
          .toSeq

      val neededNames: Set[String] = (allFields ++ metadataColumns).map(_.name).toSet
      val allReadFieldsOnTarget: Seq[AttributeReference] =
        targetAttrsDedup.filter(a => neededNames.exists(n => resolver(n, a.name)))
      val readPlan = touchedFileTargetRelation.copy(output = allReadFieldsOnTarget)

      val rewrittenMatchedActions: Seq[MergeAction] = targetMatchedActions.map {
        case action: UpdateAction =>
          val newCond = action.condition.map(rewriteSourceToTarget)
          val newAssignments =
            action.assignments.map(a => Assignment(a.key, rewriteSourceToTarget(a.value)))
          action.copy(condition = newCond, assignments = newAssignments)
        case DeleteAction(condition) =>
          DeleteAction(condition.map(rewriteSourceToTarget))
        case other =>
          throw new UnsupportedOperationException(s"Unsupported matched action: $other.")
      }

      // The shortcut removes the source scan and join. A target row has a matching source only
      // when the residual ON condition holds.
      val sourceRowPresentCondition =
        selfMergeSpec.flatMap(_.residualCondition).getOrElse(TrueLiteral)

      val mergeRows = MergeRows(
        isSourceRowPresent = sourceRowPresentCondition,
        isTargetRowPresent = TrueLiteral,
        matchedInstructions = matchedActionInstructions(rewrittenMatchedActions),
        notMatchedInstructions = Nil,
        notMatchedBySourceInstructions = keepCopyInstructions,
        checkCardinality = false,
        output = mergeOutput,
        child = readPlan
      )

      val withFirstRowId = addFirstRowId(sparkSession, mergeRows, firstRowIds)
      val expectedOutputColumnCount =
        updateColumnsSorted.size + fixedMergeOutputColumnCount + rawBlobUpdateColumns.size
      assert(withFirstRowId.schema.fields.length == expectedOutputColumnCount)
      withFirstRowId
    } else {
      val allReadFieldsOnTarget = allFields.filter(
        field =>
          targetTable.output.exists(attr => attr.exprId.equals(field.exprId))) ++ metadataColumns
      val allReadFieldsOnSource =
        allFields.filter(
          field => sourceTable.output.exists(attr => attr.exprId.equals(field.exprId)))

      val targetReadPlan =
        touchedFileTargetRelation.copy(output = allReadFieldsOnTarget.toSeq)
      val targetTableProjExprs = targetReadPlan.output :+ Alias(TrueLiteral, ROW_FROM_TARGET)()
      val targetTableProj = Project(targetTableProjExprs, targetReadPlan)

      val sourceTableProjExprs =
        allReadFieldsOnSource.toSeq :+ Alias(TrueLiteral, ROW_FROM_SOURCE)()
      val sourceChild = persistSourceDss.map(_.queryExecution.logical).getOrElse(sourceTable)
      val sourceTableProj = Project(sourceTableProjExprs, sourceChild)

      val (joinPlan, rowFromSourceAttr, rowFromTargetAttr) = sharedMatches match {
        case Some(shared) =>
          val plan = shared.dataset.queryExecution.analyzed
          val targetMarker = shared.targetMarker(plan)
          (Filter(IsNotNull(targetMarker), plan), shared.sourceMarker(plan), targetMarker)
        case None =>
          val plan =
            Join(targetTableProj, sourceTableProj, LeftOuter, Some(matchedCondition), JoinHint.NONE)
          (plan, attribute(ROW_FROM_SOURCE, plan), attribute(ROW_FROM_TARGET, plan))
      }

      val mergeRows = MergeRows(
        isSourceRowPresent = rowFromSourceAttr,
        isTargetRowPresent = rowFromTargetAttr,
        matchedInstructions = matchedActionInstructions(targetMatchedActions),
        notMatchedInstructions = Nil,
        notMatchedBySourceInstructions = keepCopyInstructions,
        checkCardinality = false,
        output = mergeOutput,
        child = joinPlan
      )
      val withFirstRowId = addFirstRowId(sparkSession, mergeRows, firstRowIds)
      val expectedOutputColumnCount =
        updateColumnsSorted.size + fixedMergeOutputColumnCount + rawBlobUpdateColumns.size
      assert(withFirstRowId.schema.fields.length == expectedOutputColumnCount)
      withFirstRowId
        .repartition(col(FIRST_ROW_ID_NAME))
        .sortWithinPartitions(FIRST_ROW_ID_NAME, ROW_ID_NAME)
    }

    // dotted write paths: a whole column -> its name; a pruned struct -> "col.subfield..." leaves
    val writePaths = updateColumnsSorted.flatMap {
      attr =>
        prunedByExprId.get(attr.exprId) match {
          case Some((paths, _)) => paths.map(p => (attr.name +: p).mkString("."))
          case None => Seq(attr.name)
        }
    }
    val writeType =
      if (nestedFieldEnabled) table.rowType().projectByPaths(writePaths.asJava)
      else table.rowType().project(writePaths.asJava)

    val writePartialFields = updateColumnsSorted.nonEmpty
    val shouldPersistOutput = writePartialFields && hasMatchedDeleteActions
    val output: Dataset[Row] =
      if (shouldPersistOutput) targetActionOutput.persist()
      else targetActionOutput
    var success = false
    try {
      val updateCommit =
        if (writePartialFields) {
          val dataEvolutionWriter = DataEvolutionPaimonWriter(table, dataSplits)
          val partialCommit = dataEvolutionWriter.writePartialFields(
            reorderPartialWriteColumns(output),
            writeType,
            rawBlobUpdateColumns
              .map(attr => attr.name -> rawBlobMarkerNamesByColumn(attr.name))
              .toMap
          )
          checkUpdateResult(partialCommit)
        } else {
          Nil
        }

      val deletionVectors =
        if (hasMatchedDeleteActions) {
          val dataFilePathToMeta = candidateFileMap(dataSplits)
          Some(
            collectDataEvolutionDeletionVectors(
              dataSplits,
              dataFilePathToMeta,
              output.filter(quotedColumn(MERGE_DELETED_NAME)).select(quotedColumn(ROW_ID_NAME)),
              sparkSession))
        } else {
          None
        }

      success = true
      TargetActionResult(
        updateCommit,
        deletionVectors,
        if (shouldPersistOutput) () => output.unpersist(blocking = false) else () => ())
    } finally {
      if (!success && shouldPersistOutput) {
        output.unpersist(blocking = false)
      }
    }
  }

  private def notMatchedBySourceDeletionVectors(
      sparkSession: SparkSession,
      readSnapshot: Snapshot,
      persistSourceDss: Option[Dataset[Row]],
      metadataOwner: Option[DataEvolutionMergeMetadata]): Option[Dataset[SparkDeletionVector]] = {
    // Do not reuse tableSplits here because they may have been pruned by the MERGE ON
    // partition filter. NOT MATCHED BY SOURCE must scan target rows independently.
    val snapshotReader = table.newSnapshotReader()
    if (readSnapshot != null) {
      snapshotReader.withSnapshot(readSnapshot)
    }
    if (table.coreOptions().manifestDeleteFileDropStats()) {
      snapshotReader.dropStats()
    }
    val plan = metadataOwner match {
      case Some(owner) => owner.read(snapshotReader)
      case None => snapshotReader.read()
    }
    val dataSplits = plan.splits().asScala.collect { case split: DataSplit => split }.toSeq
    if (dataSplits.isEmpty) {
      return None
    }

    val rowIdMetadataColumn = (targetRelation.output ++ targetRelation.metadataOutput)
      .filter(attr => attr.name.equals(ROW_ID_NAME))
      .groupBy(_.exprId)
      .map { case (_, attrs) => attrs.head }
      .head

    // No need to project source/target, spark optimizer will take care of it
    val deleteCondition = notMatchedBySourceDeleteCondition
    val targetReadPlan = createNewScanPlan(dataSplits, targetRelation)
      .copy(output = targetRelation.output :+ rowIdMetadataColumn)
    val targetFilteredPlan =
      if (deleteCondition == TrueLiteral) targetReadPlan
      else Filter(deleteCondition, targetReadPlan)
    val sourceChild = persistSourceDss.map(_.queryExecution.logical).getOrElse(sourceTable)
    val antiJoinPlan =
      Join(targetFilteredPlan, sourceChild, LeftAnti, Some(matchedCondition), JoinHint.NONE)
    val deletePlan = Project(Seq(rowIdMetadataColumn), antiJoinPlan)

    val dataFilePathToMeta = candidateFileMap(dataSplits)
    val deletionVectors = collectDataEvolutionDeletionVectors(
      dataSplits,
      dataFilePathToMeta,
      createDataset(sparkSession, deletePlan).select(quotedColumn(ROW_ID_NAME)),
      sparkSession)
    Some(deletionVectors)
  }

  private def persistMergedDeletionVectors(
      deletionVectorDatasets: Seq[Dataset[SparkDeletionVector]],
      readSnapshot: Snapshot): Seq[CommitMessage] = {
    if (deletionVectorDatasets.isEmpty) {
      return Nil
    }

    val sparkSession = deletionVectorDatasets.head.sparkSession
    import sparkSession.implicits._
    val deletionVectors = deletionVectorDatasets
      .reduce(_.union(_))
      .groupByKey(_.dataFilePath)
      .mapGroups {
        (_, iter) =>
          var first: SparkDeletionVector = null
          var merged: DeletionVector = null
          while (iter.hasNext) {
            val current = iter.next()
            val deletionVector = DeletionVector.deserializeFromBytes(current.deletionVector)
            if (first == null) {
              first = current
              merged = deletionVector
            } else {
              merged.merge(deletionVector)
            }
          }

          SparkDeletionVector(
            first.bucketPath,
            first.partition,
            first.bucket,
            first.dataFilePath,
            DeletionVector.serializeToBytes(merged))
      }

    writer.persistDeletionVectors(deletionVectors, readSnapshot)
  }

  private def notMatchedBySourceDeleteCondition: Expression = {
    if (notMatchedBySourceActions.exists(_.condition.isEmpty)) {
      TrueLiteral
    } else {
      notMatchedBySourceActions.flatMap(_.condition).reduce(Or)
    }
  }

  private def sourceLiteralEquality(
      expression: Expression): Option[(AttributeReference, Literal)] = {
    expression match {
      case EqualTo(attribute: AttributeReference, literal: Literal)
          if sourceTable.outputSet.contains(attribute) && literal.value != null &&
            attribute.dataType == literal.dataType =>
        Some((attribute, literal))
      case EqualTo(literal: Literal, attribute: AttributeReference) =>
        sourceLiteralEquality(EqualTo(attribute, literal))
      case _ => None
    }
  }

  private def disjointInsertFilter: Option[Expression] = {
    if (!matchedCondition.deterministic || SubqueryExpression.hasSubquery(matchedCondition)) {
      return None
    }
    val matchEqualities =
      splitConjunctivePredicates(matchedCondition).flatMap(sourceLiteralEquality)
    val disjointConditions = notMatchedActions.collect {
      case InsertAction(Some(condition), _) if sourceLiteralEquality(condition).exists {
            case (attribute, insertValue) =>
              matchEqualities.exists {
                case (matchAttribute, matchValue) =>
                  attribute.exprId == matchAttribute.exprId &&
                  EqualTo(insertValue, matchValue).eval() == false
              }
          } =>
        condition
    }
    // Keep all potentially eligible rows. MergeRows still selects the first applicable action.
    if (disjointConditions.size == notMatchedActions.size) disjointConditions.reduceOption(Or)
    else None
  }

  private def insertActionInvoke(
      sparkSession: SparkSession,
      touchedFileTargetRelation: => DataSourceV2Relation,
      persistSourceDss: Option[Dataset[Row]],
      sharedMatches: Option[SharedMergeJoin]): Seq[CommitMessage] = {
    val sourceReadPlan = persistSourceDss.map(_.queryExecution.logical).getOrElse(sourceTable)

    val joinPlan = sharedMatches match {
      case Some(shared) =>
        val plan = shared.dataset.queryExecution.analyzed
        val sourceIds = sourceTable.output.map(_.exprId).toSet
        shared.rereadSourceKey match {
          case Some(key) =>
            val cachedKey = plan.output.find(_.exprId == key.exprId).get
            val membershipKey = Alias(cachedKey, "__paimon_unmatched_source_key")()
            val unmatched =
              Project(Seq(membershipKey), Filter(IsNull(shared.targetMarker(plan)), plan))
            // Membership must retain NULL keys and every duplicate row in the fixed source.
            Join(
              sourceReadPlan,
              unmatched,
              LeftSemi,
              Some(EqualNullSafe(key, membershipKey.toAttribute)),
              JoinHint.NONE)
          case None =>
            Project(
              plan.output.filter(attr => sourceIds.contains(attr.exprId)),
              Filter(IsNull(shared.targetMarker(plan)), plan))
        }
      case None =>
        disjointInsertFilter match {
          case Some(condition) =>
            // Rows passing this INSERT condition cannot satisfy ON for any target row.
            Filter(condition, sourceReadPlan)
          case None =>
            val targetFields =
              extractFields(matchedCondition).filter(targetTable.output.contains)
            val targetReadPlan = touchedFileTargetRelation.copy(output = targetFields)
            Join(sourceReadPlan, targetReadPlan, LeftAnti, Some(matchedCondition), JoinHint.NONE)
        }
    }

    // merge rows as there are multiple not matched actions
    val mergeRows = MergeRows(
      isSourceRowPresent = TrueLiteral,
      isTargetRowPresent = FalseLiteral,
      matchedInstructions = Nil,
      notMatchedInstructions = notMatchedActions.map {
        case insertAction: InsertAction =>
          SparkShimLoader.shim
            .mergeRowsKeepInsert(
              insertAction.condition.getOrElse(TrueLiteral),
              insertAction.assignments.map(
                a =>
                  if (
                    !a.value.isInstanceOf[AttributeReference] || joinPlan.output.exists(
                      attr => attr.toString().equals(a.value.toString()))
                  ) a.value
                  else Literal(null))
            )
            .asInstanceOf[MergeRows.Instruction]
        case other =>
          throw new UnsupportedOperationException(s"Unsupported not matched action: $other.")
      }.toSeq,
      notMatchedBySourceInstructions = Nil,
      checkCardinality = false,
      output = targetTable.output,
      child = joinPlan
    )

    val toWrite = createDataset(sparkSession, mergeRows)
    writer.write(toWrite)
  }

  /**
   * Attempts to identify a direct mapping from sourceTable's attribute to the target table's
   * `_ROW_ID`.
   *
   * <p>This is a shortcut optimization for `MERGE INTO` to avoid a full, expensive join when the
   * merge condition is an equality on the target's `_ROW_ID`, optionally combined with source-only
   * filters and/or pushable target partition predicates. Cross-table and non-partition target
   * residual conjuncts fall back to the target pruning join so unmatched target files are not
   * pulled into partial-column rewrites or global-index checks.
   *
   * @return
   *   An `Option` containing `(sourceRowIdAttr, combinedSourceFilter)` if safe to short-circuit,
   *   otherwise `None`.
   */
  private def extractSourceRowIdMapping: Option[(AttributeReference, Option[Expression])] = {

    // Helper to check if an attribute is the target's _ROW_ID
    def isTargetRowId(attr: AttributeReference): Boolean = {
      attr.name == ROW_ID_NAME && (targetRelation.output ++ targetRelation.metadataOutput)
        .exists(_.exprId.equals(attr.exprId))
    }

    // Helper to check if an attribute belongs to the source table
    def isSourceAttribute(attr: AttributeReference): Boolean = {
      (sourceTable.output ++ sourceTable.metadataOutput).exists(_.exprId.equals(attr.exprId))
    }

    def isPushableSourceFilter(expr: Expression): Boolean = {
      expr.deterministic &&
      !SubqueryExpression.hasSubquery(expr) &&
      expr.collect { case _: PythonUDF => true }.isEmpty &&
      canEvaluate(expr, sourceTable) &&
      canEvaluateWithinJoin(expr)
    }

    val conjuncts = splitConjunctivePredicates(matchedCondition)
    val rowIdMappings = conjuncts.flatMap {
      case equality @ EqualTo(left: AttributeReference, right: AttributeReference)
          if isTargetRowId(left) && isSourceAttribute(right) =>
        Some((equality, right))
      case equality @ EqualTo(left: AttributeReference, right: AttributeReference)
          if isSourceAttribute(left) && isTargetRowId(right) =>
        Some((equality, left))
      case _ => None
    }
    if (rowIdMappings.size != 1) {
      return None
    }

    val (rowIdEquality, sourceRowId) = rowIdMappings.head
    val residualConditions = conjuncts.filterNot(_ == rowIdEquality)
    val (sourceOnlyConditions, targetOrCrossConditions) =
      residualConditions.partition(isPushableSourceFilter)
    val targetOnlyConditions = targetOrCrossConditions.filter {
      condition => canEvaluate(condition, targetTable) && canEvaluateWithinJoin(condition)
    }
    // Only admit residual target filters that snapshot planning already applies to target splits.
    val partitionRowType = table.schema().logicalPartitionType()
    if (
      targetOrCrossConditions.isEmpty ||
      (partitionRowType.getFieldCount > 0 &&
        extractMergePartitionFilters(targetOnlyConditions, partitionRowType).size ==
        targetOrCrossConditions.size &&
        targetOrCrossConditions.forall(canConvertToPaimonPredicate))
    ) {
      Some((sourceRowId, sourceOnlyConditions.reduceOption(And)))
    } else {
      None
    }
  }

  private def checkUpdateResult(updateCommit: Seq[CommitMessage]): Seq[CommitMessage] = {
    if (
      updateCommit.isEmpty ||
      table.coreOptions().globalIndexColumnUpdateAction() == GlobalIndexColumnUpdateAction.IGNORE
    ) {
      return updateCommit
    }

    val affectedParts: Set[BinaryRow] = updateCommit.iterator.map(_.partition()).toSet
    val rowType = table.rowType()
    val updatedFieldIds: Set[Int] = rowType.getFields.asScala
      .filter(field => updateColumns.exists(col => resolver(field.name(), col.name)))
      .map(_.id())
      .toSet
    if (updatedFieldIds.isEmpty) {
      return updateCommit
    }

    // find all global index files of affected partitions and updated columns
    val latestSnapshot = table.latestSnapshot()
    if (!latestSnapshot.isPresent) {
      return updateCommit
    }

    val filter: org.apache.paimon.utils.Filter[IndexManifestEntry] =
      (entry: IndexManifestEntry) => {
        val globalIndexMeta = entry.indexFile().globalIndexMeta()
        globalIndexMeta != null &&
        affectedParts.contains(entry.partition()) &&
        globalIndexMeta.getIndexedFieldIds.asScala.exists(
          id => updatedFieldIds.contains(id.intValue()))
      }

    val affectedIndexEntries = table
      .store()
      .newIndexFileHandler()
      .scan(latestSnapshot.get(), filter)
      .asScala

    if (affectedIndexEntries.isEmpty) {
      updateCommit
    } else {
      table.coreOptions().globalIndexColumnUpdateAction() match {
        case GlobalIndexColumnUpdateAction.THROW_ERROR =>
          val updatedColNames = updateColumns.map(_.name)
          val conflicted = affectedIndexEntries
            .flatMap(e => e.indexFile().globalIndexMeta().getIndexedFieldIds.asScala)
            .map(_.intValue())
            .filter(updatedFieldIds.contains)
            .map(id => rowType.getField(id).name())
            .toSet
          throw new RuntimeException(
            s"""MergeInto: update columns contain globally indexed columns, not supported now.
               |Updated columns: ${updatedColNames.toSeq.sorted.mkString("[", ", ", "]")}
               |Conflicted columns: ${conflicted.toSeq.sorted.mkString("[", ", ", "]")}
               |""".stripMargin)
        case GlobalIndexColumnUpdateAction.DROP_PARTITION_INDEX =>
          val grouped = affectedIndexEntries.groupBy(_.partition())
          val deleteCommitMessages = ArrayBuffer.empty[CommitMessage]
          grouped.foreach {
            case (part, entries) =>
              deleteCommitMessages += new CommitMessageImpl(
                part,
                0,
                null,
                DataIncrement.deleteIndexIncrement(entries.map(_.indexFile()).asJava),
                CompactIncrement.emptyIncrement())
          }
          if (table.coreOptions().dataEvolutionMetadataMemoryOptimizationEnabled()) {
            CommitMessageSeq.concat(Seq(updateCommit, deleteCommitMessages.toSeq))
          } else {
            updateCommit ++ deleteCommitMessages
          }
      }
    }
  }

  private def findRelatedFirstRowIds(
      dataset: Dataset[Row],
      sparkSession: SparkSession,
      firstRowIds: immutable.IndexedSeq[Long],
      rowIdRangeEnds: immutable.IndexedSeq[Long],
      firstRowIdToBlobFirstRowIds: Map[Long, List[Long]],
      rowIdColumn: Column): Array[Long] = {
    import sparkSession.implicits._
    // The column may come straight from the source table, so it can hold row ids that no longer
    // exist (rows overwritten or dropped since the source was built) or arbitrary values. Those
    // match no target row: they map to no file at all rather than to the nearest one.
    val firstRowIdUdf =
      udf((rowId: Long) => rowIdRangeStart(firstRowIds, rowIdRangeEnds, rowId))
    dataset
      .select(firstRowIdUdf(rowIdColumn).as(FIRST_ROW_ID_NAME))
      .filter(col(FIRST_ROW_ID_NAME).isNotNull)
      .distinct()
      .as[Long]
      .flatMap(
        f => {
          if (firstRowIdToBlobFirstRowIds.contains(f)) {
            firstRowIdToBlobFirstRowIds(f)
          } else {
            Seq(f)
          }
        })
      .collect()
  }

  private def extractFields(expression: Expression): Seq[AttributeReference] = {
    val fields = new ListBuffer[AttributeReference]()

    def traverse(expr: Expression): Unit = {
      expr match {
        case attr: AttributeReference =>
          fields += attr
        case other =>
          other.children.foreach(traverse)
      }
    }

    traverse(expression)
    fields.distinct.toSeq
  }

  private def attribute(name: String, plan: LogicalPlan) =
    plan.output.find(attr => resolver(name, attr.name)).get

  private def addFirstRowId(
      sparkSession: SparkSession,
      plan: LogicalPlan,
      firstRowIds: immutable.IndexedSeq[Long]): Dataset[Row] = {
    assert(plan.output.exists(_.name.equals(ROW_ID_NAME)))
    val firstRowIdUdf = udf((rowId: Long) => floorBinarySearch(firstRowIds, rowId))
    val firstRowIdColumn = firstRowIdUdf(col(ROW_ID_NAME))
    createDataset(sparkSession, plan).withColumn(FIRST_ROW_ID_NAME, firstRowIdColumn)
  }
}

object MergeIntoPaimonDataEvolutionTable {

  final private val ROW_FROM_SOURCE = "__row_from_source"
  final private val ROW_FROM_TARGET = "__row_from_target"
  final private val ROW_ID_NAME = "_ROW_ID"
  final private val FIRST_ROW_ID_NAME = "_FIRST_ROW_ID";
  final private val MERGE_DELETED_NAME = "_PAIMON_MERGE_INTO_DELETED"
  final private val RAW_BLOB_PLACEHOLDER_MARKER_PREFIX = "__paimon_raw_blob_placeholder_"

  private[commands] def pinNarrowSource(
      plan: LogicalPlan,
      targetRelation: DataSourceV2Relation): Option[LogicalPlan] = {
    def identity(table: FileStoreTable): (String, String) =
      (
        table.location().toString,
        BranchManager.normalizeBranch(CoreOptions.branch(table.options())))

    val target = targetRelation.table match {
      case sparkTable: SparkTable => sparkTable.getTable.asInstanceOf[FileStoreTable]
      case _ => return None
    }

    def pin(current: LogicalPlan): Option[LogicalPlan] = current match {
      case alias: SubqueryAlias => pin(alias.child).map(child => alias.copy(child = child))
      case project: Project if project.projectList.forall {
            case _: AttributeReference => true
            case Alias(_: AttributeReference, _) => true
            case _ => false
          } =>
        pin(project.child).map(child => project.copy(child = child))
      // Spark applies relation options when building the scan, after replacing the table.
      // Keep such sources on the wide path so reader overrides cannot change the pinned scan.
      case relation: DataSourceV2Relation if relation.options.isEmpty =>
        relation.table match {
          case sparkTable: SparkTable =>
            sparkTable.getTable match {
              // Pinning one branch would time-travel the other branch as well.
              case _: FallbackReadFileStoreTable => None
              case source: FileStoreTable
                  if source.primaryKeys().isEmpty && identity(source) != identity(target) &&
                    !source.coreOptions().scanIgnoreLostFile() &&
                    !source.coreOptions().scanIgnoreCorruptFile() &&
                    Set(
                      CoreOptions.StartupMode.LATEST_FULL,
                      CoreOptions.StartupMode.LATEST,
                      CoreOptions.StartupMode.FROM_TIMESTAMP,
                      CoreOptions.StartupMode.FROM_SNAPSHOT,
                      CoreOptions.StartupMode.FROM_SNAPSHOT_FULL
                    )
                      .contains(source.coreOptions().startupMode()) =>
                val timestampMillis = CoreOptions.SCAN_TIMESTAMP_MILLIS
                val (readTable, resolvedSnapshot) = source.coreOptions().startupMode() match {
                  case CoreOptions.StartupMode.LATEST_FULL | CoreOptions.StartupMode.LATEST =>
                    // Batch scans in these modes ignore time-travel selectors.
                    (source, source.latestSnapshot().orElse(null))
                  case _ =>
                    // Resolving scan.version can mutate options; work on a private copy.
                    val copied = source.copy(new JHashMap[String, String]())
                    val scanOptions = copied.coreOptions().toConfiguration()
                    if (!scanOptions.containsKey(timestampMillis.key())) {
                      // TimeTravelUtil only resolves canonical keys.
                      Option(copied.coreOptions().scanTimestampMills())
                        .foreach(value => scanOptions.set(timestampMillis, value))
                    }
                    (copied, TimeTravelUtil.tryTravelOrLatest(copied))
                }
                Option(resolvedSnapshot)
                  .filter(snapshot => readTable.snapshotManager().snapshotExists(snapshot.id()))
                  .flatMap {
                    snapshot =>
                      val options = new JHashMap[String, String]()
                      timeTravelOptionKeys.foreach(options.put(_, null))
                      timestampMillis
                        .fallbackKeys()
                        .asScala
                        .foreach(key => options.put(key.getKey(), null))
                      options.put(CoreOptions.SCAN_SNAPSHOT_ID.key(), snapshot.id().toString)
                      options.put(
                        CoreOptions.SCAN_MODE.key(),
                        CoreOptions.StartupMode.FROM_SNAPSHOT.toString)
                      // A schema-only change is newer than the data snapshot's read schema.
                      if (snapshot.schemaId() != source.schema().id()) {
                        None
                      } else {
                        // Rollback can reuse a snapshot ID. Keep the resolved snapshot private to
                        // this MERGE so both scans plan from the same manifest lists.
                        val pinned = readTable.copyWithoutTimeTravel(options)
                        val cache = Caffeine.newBuilder().build[Path, Snapshot]()
                        cache.put(pinned.snapshotManager().snapshotPath(snapshot.id()), snapshot)
                        pinned.setSnapshotCache(cache)
                        Some(
                          SparkShimLoader.shim.copyDataSourceV2Relation(
                            relation,
                            SparkTable.of(pinned),
                            relation.output))
                      }
                  }
              case _ => None
            }
          case _ => None
        }
      case _ => None
    }

    pin(plan)
  }

  private[commands] def withMatchedUpdateScanOptions(
      v2Table: SparkTable,
      relation: DataSourceV2Relation): (SparkTable, DataSourceV2Relation) = {
    val table = v2Table.getTable.asInstanceOf[FileStoreTable]
    val fullSearchMode = CoreOptions.GlobalIndexSearchMode.FULL.toString
    Option(TimeTravelUtil.tryTravelOrLatest(table)) match {
      case None =>
        (v2Table, relation)
      case Some(snapshot) =>
        val configuredSnapshotId =
          Option(table.options().get(CoreOptions.SCAN_SNAPSHOT_ID.key()))
        val snapshotId = snapshot.id().toString
        if (
          configuredSnapshotId.contains(snapshotId) &&
          table.coreOptions().scalarIndexSearchMode() == CoreOptions.GlobalIndexSearchMode.FULL
        ) {
          (v2Table, relation)
        } else {
          val dynamicOptions = new JHashMap[String, String]()
          timeTravelOptionKeys.foreach(dynamicOptions.put(_, null))
          dynamicOptions.put(CoreOptions.SCALAR_INDEX_SEARCH_MODE.key(), fullSearchMode)
          dynamicOptions.put(CoreOptions.SCAN_SNAPSHOT_ID.key(), snapshotId)

          // Pin the files to read without replacing the target schema used by the writer.
          val scanTable = SparkTable.of(table.copyWithoutTimeTravel(dynamicOptions))
          val scanRelation =
            SparkShimLoader.shim.copyDataSourceV2Relation(relation, scanTable, relation.output)
          (scanTable, scanRelation)
        }
    }
  }

  private def timeTravelOptionKeys: Seq[String] = Seq(
    CoreOptions.SCAN_SNAPSHOT_ID.key(),
    CoreOptions.SCAN_TAG_NAME.key(),
    CoreOptions.SCAN_WATERMARK.key(),
    CoreOptions.SCAN_TIMESTAMP.key(),
    CoreOptions.SCAN_TIMESTAMP_MILLIS.key(),
    CoreOptions.SCAN_VERSION.key()
  )

  private[commands] def isModifiedAssignment(assignment: Assignment): Boolean = {
    !sameAttributeReference(assignment.key, assignment.value)
  }

  private[commands] def assignmentKeyAttribute(assignment: Assignment): AttributeReference = {
    assignment.key match {
      case key: AttributeReference => key
      case other =>
        throw new UnsupportedOperationException(
          s"Unsupported update assignment key: $other. Only top-level attributes are supported.")
    }
  }

  private[commands] def rawBlobMarkerName(index: Int): String = {
    RAW_BLOB_PLACEHOLDER_MARKER_PREFIX + index
  }

  private[commands] def rawBlobMarkerNamesAvoiding(
      count: Int,
      reservedNames: Seq[String]): Seq[String] = {
    var nextIndex = 0
    (0 until count).map {
      _ =>
        var markerName = rawBlobMarkerName(nextIndex)
        while (reservedNames.exists(reservedName => resolver(reservedName, markerName))) {
          nextIndex += 1
          markerName = rawBlobMarkerName(nextIndex)
        }
        nextIndex += 1
        markerName
    }
  }

  private def quotedColumn(name: String) = {
    col("`" + name.replace("`", "``") + "`")
  }

  /**
   * For an aligned UPDATE value of a struct column, return the changed leaf paths (relative to the
   * column) paired with their new value expression, or `None` if the value is not a recognizable
   * named-struct rebuild (in which case the whole column must be written).
   */
  private[commands] def changedLeaves(
      value: Expression,
      structType: StructType,
      base: Expression): Option[Seq[(Seq[String], Expression)]] = {
    val out = mutable.LinkedHashMap.empty[Seq[String], Expression]
    if (collectChanges(value, structType, base, Nil, out)) Some(out.toSeq) else None
  }

  private def collectChanges(
      value: Expression,
      structType: StructType,
      base: Expression,
      prefix: Seq[String],
      out: mutable.LinkedHashMap[Seq[String], Expression]): Boolean = {
    value match {
      case cns: CreateNamedStruct =>
        val pairs = cns.children.grouped(2).toSeq
        if (pairs.exists(_.size != 2)) {
          return false
        }
        var ok = true
        pairs.foreach {
          pair =>
            val nameExpr = pair.head
            val v = pair(1)
            nameExpr match {
              case Literal(nameVal, _) if nameVal != null =>
                val name = nameVal.toString
                val ordinalOpt = {
                  val i = structType.fieldNames.indexOf(name)
                  if (i >= 0) Some(i) else None
                }
                ordinalOpt match {
                  case Some(ordinal) =>
                    val fieldType = structType(ordinal).dataType
                    val passthrough = GetStructField(base, ordinal, Some(name))
                    if (!v.semanticEquals(passthrough)) {
                      (fieldType, v) match {
                        case (st: StructType, inner: CreateNamedStruct) =>
                          ok = collectChanges(
                            inner,
                            st,
                            GetStructField(base, ordinal, Some(name)),
                            prefix :+ name,
                            out) && ok
                        case _ =>
                          out.put(prefix :+ name, v)
                      }
                    }
                  case None => ok = false
                }
              case _ => ok = false
            }
        }
        ok
      case _ => false
    }
  }

  /** Build a Spark StructType containing only the given (possibly nested) leaf paths. */
  private[commands] def prunedStructType(
      structType: StructType,
      paths: Seq[Seq[String]]): StructType = {
    val byHead = paths.filter(_.nonEmpty).groupBy(_.head)
    val fields = structType.fields.filter(f => byHead.contains(f.name)).map {
      f =>
        val sub = byHead(f.name)
        if (sub.exists(_.size == 1)) {
          f
        } else {
          f.copy(dataType = prunedStructType(f.dataType.asInstanceOf[StructType], sub.map(_.tail)))
        }
    }
    StructType(fields)
  }

  /** Build a named_struct over the given leaf paths; each terminal leaf value comes from valueFn. */
  private[commands] def buildPrunedStruct(
      structType: StructType,
      prefix: Seq[String],
      paths: Seq[Seq[String]],
      valueFn: Seq[String] => Expression): CreateNamedStruct = {
    val byHead = paths.filter(_.nonEmpty).groupBy(_.head)
    val args = structType.fields.flatMap {
      f =>
        byHead.get(f.name) match {
          case None => Seq.empty[Expression]
          case Some(sub) =>
            val fieldPath = prefix :+ f.name
            val expr =
              if (sub.exists(_.size == 1)) {
                valueFn(fieldPath)
              } else {
                buildPrunedStruct(
                  f.dataType.asInstanceOf[StructType],
                  fieldPath,
                  sub.map(_.tail),
                  valueFn)
              }
            Seq(Literal(f.name): Expression, expr)
        }
    }
    CreateNamedStruct(args.toSeq)
  }

  /** Read a (possibly nested) leaf from a base expression via GetStructField chain. */
  private[commands] def passthroughExpr(
      base: Expression,
      structType: StructType,
      path: Seq[String]): Expression = {
    if (path.isEmpty) {
      base
    } else {
      val head = path.head
      val ordinal = structType.fieldIndex(head)
      val child = GetStructField(base, ordinal, Some(head))
      if (path.tail.isEmpty) {
        child
      } else {
        passthroughExpr(child, structType(ordinal).dataType.asInstanceOf[StructType], path.tail)
      }
    }
  }

  private def sameAttributeReference(left: Expression, right: Expression): Boolean = {
    (left, right) match {
      case (leftAttr: AttributeReference, rightAttr: AttributeReference) =>
        leftAttr.sameRef(rightAttr)
      case _ => false
    }
  }

  /**
   * The start of the row-id range `[firstRowIds(i), rowIdRangeEnds(i))` holding `rowId`, or `None`
   * when no range does.
   */
  private def rowIdRangeStart(
      firstRowIds: immutable.IndexedSeq[Long],
      rowIdRangeEnds: immutable.IndexedSeq[Long],
      rowId: Long): Option[Long] = {
    val index = firstRowIds.search(rowId) match {
      case Found(foundIndex) => foundIndex
      case InsertionPoint(insertionIndex) => insertionIndex - 1
    }
    if (index >= 0 && rowId < rowIdRangeEnds(index)) Some(firstRowIds(index)) else None
  }

  private def floorBinarySearch(indexed: immutable.IndexedSeq[Long], value: Long): Long = {
    if (indexed.isEmpty) {
      throw new IllegalArgumentException("The input sorted sequence is empty.")
    }

    indexed.search(value) match {
      case Found(foundIndex) => indexed(foundIndex)
      case InsertionPoint(insertionIndex) =>
        if (insertionIndex == 0) {
          throw new IllegalArgumentException(
            s"Value $value is less than the first element in the sorted sequence.")
        } else {
          indexed(insertionIndex - 1)
        }
    }
  }
}
