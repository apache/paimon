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

import org.apache.paimon.CoreOptions.{BUCKET, DATA_EVOLUTION_ENABLED, DELETION_VECTORS_ENABLED, FILE_FORMAT, ROW_TRACKING_ENABLED, TYPE}
import org.apache.paimon.TableType
import org.apache.paimon.catalog.Identifier.DEFAULT_MAIN_BRANCH
import org.apache.paimon.fs.local.LocalFileIO
import org.apache.paimon.spark.utils.CatalogUtils.toIdentifier
import org.apache.paimon.table.{FileStoreTable, SpecialFields}
import org.apache.paimon.table.materialized.DataEvolutionMaterializedQueryRefresh
import org.apache.paimon.table.materialized.MaterializedTableFields.DISTINCT_MEMBER_COUNT

import org.apache.spark.SparkContext
import org.apache.spark.sql.{PaimonUtils, SparkSession}
import org.apache.spark.sql.catalyst.expressions.{Alias, AttributeReference, AttributeSet, Cast, Expression, Literal, NamedExpression, RowNumber, WindowExpression}
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, Count}
import org.apache.spark.sql.catalyst.optimizer.{ColumnPruning, InferFiltersFromConstraints, PushDownPredicates}
import org.apache.spark.sql.catalyst.planning.PhysicalOperation
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, Expand, GlobalLimit, Join, LocalRelation, LogicalPlan, Project, Window}
import org.apache.spark.sql.catalyst.util.QuotingUtils.quoteNameParts
import org.apache.spark.sql.connector.catalog.{Identifier, StagingTableCatalog, Table, TableCatalog, TableChange}
import org.apache.spark.sql.connector.expressions.Transform
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.types.{StructField, StructType}

import java.util.WeakHashMap
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicLong

import scala.collection.JavaConverters._
import scala.util.control.NonFatal

/** Persists query results that a downstream query can refresh from committed snapshots. */
private[spark] object SparkMaterializedIntermediateRefresh {

  import SparkMaterializedQueryRefresh.{optimizerRuleEnabled, pushDownFilters}

  private val GroupsSuffix = "__mv_groups"
  private val LatestSuffix = "__mv_latest"
  private val CandidatesSuffix = "__mv_candidates"
  private val stageCacheStates =
    new WeakHashMap[SparkContext, ConcurrentHashMap[StageCacheKey, StageCacheState]]()
  private val cacheInvalidationFailureGen = new AtomicLong()

  private case class StageCacheKey(catalogName: String, tableId: String)
  private case class StageVersion(snapshotId: Option[Long], schemaId: Long)
  private case class StageCacheState(baseline: StageVersion, active: Int, pendingFailureGen: Long)

  def supportsDistinctCount(query: LogicalPlan): Boolean = distinctCount(query).nonEmpty

  def bind(
      spark: SparkSession,
      query: LogicalPlan,
      catalog: StagingTableCatalog,
      identifier: Identifier,
      creating: Boolean): FileStoreTable => Unit =
    bind(
      spark,
      query,
      catalog,
      identifier,
      creating,
      (session, nameParts) => session.catalog.refreshTable(quoteNameParts(nameParts)))

  private[spark] def bind(
      spark: SparkSession,
      query: LogicalPlan,
      catalog: StagingTableCatalog,
      identifier: Identifier,
      creating: Boolean,
      invalidateCache: (SparkSession, Seq[String]) => Unit): FileStoreTable => Unit = {
    if (query.subqueriesAll.nonEmpty) return SparkMaterializedQueryRefresh.bind(spark, query)
    val stages = planStages(query)
    // Keep ordered operators from the original query for direct refresh, even if storage is rejected.
    def directRefresh: FileStoreTable => Unit = SparkMaterializedQueryRefresh.bind(
      spark,
      query,
      nestedOrderedLimit = stages.toSeq.flatMap(_.orderedLimit))
    val guarded =
      if (stages.nonEmpty && optimizerRuleEnabled(spark, PushDownPredicates.ruleName)) {
        // Preserve the filters Spark moves across the boundary when executing the whole query.
        val passes = spark.sessionState.conf.optimizerMaxIterations
        val pushed = pushDownFilters(query, passes)
        val filtered =
          if (optimizerRuleEnabled(spark, InferFiltersFromConstraints.ruleName)) {
            pushDownFilters(InferFiltersFromConstraints(pushed), passes)
          } else pushed
        if (filtered.fastEquals(query)) stages else planStages(filtered)
      } else {
        stages
      }
    val prepared =
      if (optimizerRuleEnabled(spark, ColumnPruning.ruleName)) guarded.map(pruneStage) else guarded
    prepared.filter(canSeparate) match {
      case Some(Stages(producer, suffix, consumer, _, _)) =>
        val view = toIdentifier(identifier, catalog.name())
        val stage = Identifier.of(Array(view.getDatabaseName), view.getTableName + suffix)
        // Keep the direct and staged progress distinguishable by name.
        if (sources(producer).exists(_.name() == stage.name())) return directRefresh

        val output = producer.output.map(_.asInstanceOf[AttributeReference])
        val schema = StructType(
          output.map(field => StructField(field.name, field.dataType, field.nullable)))
        val refreshIntermediate =
          SparkMaterializedQueryRefresh.bind(spark, producer, preserveIntermediateRows = true)
        val directSourceNames = sources(query).map(_.name())
        DataEvolutionMaterializedQueryRefresh.validateSourceNames(directSourceNames.asJava)
        val stageSourceNames =
          stage.name() +: sources(consumer(LocalRelation(output))).map(_.name())
        if (creating) {
          DataEvolutionMaterializedQueryRefresh.validateSourceNames(stageSourceNames.asJava)
        }
        target => {
          val committedSources =
            if (creating) Set.empty[String]
            else {
              Option(target.snapshotManager().latestSnapshot())
                .flatMap(snapshot => Option(snapshot.refreshState()))
                .fold(Set.empty[String])(_.sourceSnapshots().keySet().asScala.toSet)
            }
          // Schema changes can make a previously direct plan eligible for an intermediate.
          val wasDirect = committedSources == directSourceNames.toSet
          if (target.snapshotManager().branch() != DEFAULT_MAIN_BRANCH || wasDirect) {
            directRefresh(target)
          } else {
            if (!creating) {
              DataEvolutionMaterializedQueryRefresh.validateSourceNames(stageSourceNames.asJava)
            }
            def refresh(): Unit = {
              catalog.invalidateTable(stage)
              val loaded = stageTable(stage, catalog.loadTable(stage))
              val initialSnapshotId =
                if (!creating) {
                  val stageSnapshot = Option(loaded.snapshotManager().latestSnapshot())
                  require(
                    committedSources.contains(stage.name()) && stageSnapshot.exists(
                      _.refreshState() != null),
                    s"Intermediate table $stage does not match the view's source snapshot."
                  )
                  stageSnapshot.map(_.id())
                } else {
                  None
                }
              val initialSchemaId = loaded.schema().id()
              var currentStage = loaded
              var schemaAlterInProgress = false
              val stageKey =
                if (!creating) {
                  val key = stageCacheKey(catalog.name(), loaded)
                  // Track active refreshes from the pre-refresh baseline so overlapping refreshes
                  // still invalidate snapshots or schemas published before invalidation finishes.
                  beginStageCacheRefresh(
                    spark,
                    key,
                    StageVersion(initialSnapshotId, initialSchemaId))
                  Some(key)
                } else {
                  None
                }
              var cacheRefreshFinished = false

              def refreshCacheIfNeeded(): Unit = {
                if (!cacheRefreshFinished) {
                  cacheRefreshFinished = true
                  stageKey.foreach {
                    key =>
                      val nameParts = (catalog.name() +: stage.namespace().toSeq) :+ stage.name()
                      finishStageCacheRefresh(
                        spark,
                        key,
                        currentStageVersion(currentStage, checkLatestSchema = schemaAlterInProgress)
                      ) {
                        invalidateCache(spark, nameParts)
                      }
                  }
                }
              }

              // The intermediate snapshot or schema is published independently of the consumer.
              // Refresh caches separately on success. Failure cleanup attaches any cache refresh
              // error as suppressed to the original schema-alter or publish exception, which
              // try/finally could mask.
              val refreshConsumer = PaimonUtils.withFailureCleanup {
                currentStage = withOutputSchema(catalog, stage, loaded, schema, creating) {
                  schemaAlterInProgress = true
                }
                schemaAlterInProgress = false
                // Keep the resolved IDs used by the downstream query.
                val relation = DataSourceV2Relation
                  .create(SparkTable(currentStage), None, None)
                  .copy(output = output)
                val consumerRefresh = SparkMaterializedQueryRefresh.bind(spark, consumer(relation))
                refreshIntermediate(currentStage)
                consumerRefresh
              }(refreshCacheIfNeeded())
              refreshCacheIfNeeded()
              refreshConsumer(target)
            }

            if (creating) {
              val options = Map(
                TableCatalog.PROP_PROVIDER -> SparkSource.NAME,
                TYPE.key() -> TableType.TABLE.toString,
                BUCKET.key() -> "-1",
                ROW_TRACKING_ENABLED.key() -> "true",
                DATA_EVOLUTION_ENABLED.key() -> "true",
                DELETION_VECTORS_ENABLED.key() -> "true",
                FILE_FORMAT.key() -> target.coreOptions().fileFormatString()
              )
              val staged =
                catalog.stageCreate(stage, schema, Array.empty[Transform], options.asJava)
              PaimonUtils.withFailureCleanup {
                refresh()
                staged.commitStagedChanges()
              }(staged.abortStagedChanges())
            } else {
              refresh()
            }
          }
        }
      case _ => directRefresh
    }
  }

  private case class Stages(
      producer: LogicalPlan,
      suffix: String,
      consumer: LogicalPlan => LogicalPlan,
      keepProducerOutput: Boolean = false,
      orderedLimit: Seq[LogicalPlan] = Nil)

  private def planStages(query: LogicalPlan): Option[Stages] =
    rankedStages(query)
      .orElse(distinctCount(query))
      .orElse(latestAggregate(query))
      .orElse(nestedAggregate(query))
      .orElse(windowStages(query))
      .orElse(joinedStages(query))

  private def stageTable(stage: Identifier, table: Table): FileStoreTable = table match {
    case SparkTable(fileStore: FileStoreTable) => fileStore
    case _ => throw new IllegalArgumentException(s"$stage must be a Paimon table.")
  }

  private def stageCacheStatesFor(
      spark: SparkSession): ConcurrentHashMap[StageCacheKey, StageCacheState] =
    stageCacheStates.synchronized {
      stageCacheStates.computeIfAbsent(
        spark.sparkContext,
        _ => new ConcurrentHashMap[StageCacheKey, StageCacheState]())
    }

  private def stageCacheKey(catalogName: String, table: FileStoreTable): StageCacheKey = {
    val tableId = Option(table.catalogEnvironment()).flatMap(env => Option(env.uuid())) match {
      case Some(uuid) => s"uuid:$uuid"
      case None =>
        val location =
          if (table.fileIO().isInstanceOf[LocalFileIO]) {
            try {
              LocalFileIO.INSTANCE.toFile(table.location()).toPath.toRealPath().toString
            } catch {
              case NonFatal(_) => table.location().toString
            }
          } else {
            table.location().toString
          }
        s"location:$location"
    }
    StageCacheKey(catalogName, tableId)
  }

  private def currentStageVersion(
      stage: FileStoreTable,
      checkLatestSchema: Boolean): StageVersion = {
    val schemaId =
      if (checkLatestSchema) {
        val latestSchema = stage.schemaManager().latest()
        if (latestSchema.isPresent) latestSchema.get().id() else stage.schema().id()
      } else {
        stage.schema().id()
      }
    val snapshotId = Option(stage.snapshotManager().latestSnapshot()).map(_.id())
    StageVersion(snapshotId, schemaId)
  }

  private def coversVersion(target: StageVersion, existing: StageVersion): Boolean =
    target.schemaId >= existing.schemaId &&
      target.snapshotId.getOrElse(-1L) >= existing.snapshotId.getOrElse(-1L)

  private def beginStageCacheRefresh(
      spark: SparkSession,
      stageKey: StageCacheKey,
      initialVersion: StageVersion): Unit = {
    stageCacheStatesFor(spark).compute(
      stageKey,
      (_, existing) =>
        if (existing == null) StageCacheState(initialVersion, active = 1, pendingFailureGen = 0L)
        else existing.copy(active = existing.active + 1))
  }

  private def releaseActiveStageRefresh(
      states: ConcurrentHashMap[StageCacheKey, StageCacheState],
      stageKey: StageCacheKey): Unit = {
    states.computeIfPresent(
      stageKey,
      (_, existing) => {
        val remaining = math.max(0, existing.active - 1)
        if (remaining == 0 && existing.pendingFailureGen == 0L) null
        else existing.copy(active = remaining)
      }
    )
  }

  private def finishStageCacheRefresh(
      spark: SparkSession,
      stageKey: StageCacheKey,
      currentVersion: => StageVersion)(refreshCache: => Unit): Unit = {
    val states = stageCacheStatesFor(spark)
    val before = states.get(stageKey)
    val observed =
      try {
        Some(currentVersion)
      } catch {
        case NonFatal(_) => None
        case fatal: Throwable =>
          releaseActiveStageRefresh(states, stageKey)
          throw fatal
      }
    val needsRefresh =
      before == null || before.pendingFailureGen != 0L || observed.isEmpty ||
        observed.get != before.baseline
    if (!needsRefresh) {
      releaseActiveStageRefresh(states, stageKey)
      return
    }

    try {
      refreshCache
    } catch {
      case failure: Throwable =>
        val failureGen = cacheInvalidationFailureGen.incrementAndGet()
        states.compute(
          stageKey,
          (_, existing) => {
            val baseline =
              if (existing != null) existing.baseline
              else observed.getOrElse(StageVersion(None, -1L))
            val remaining = if (existing != null) math.max(0, existing.active - 1) else 0
            StageCacheState(baseline, remaining, failureGen)
          }
        )
        throw failure
    }

    states.computeIfPresent(
      stageKey,
      (_, existing) => {
        val remaining = math.max(0, existing.active - 1)
        val pendingGen =
          if (before != null && existing.pendingFailureGen == before.pendingFailureGen) 0L
          else existing.pendingFailureGen
        val baseline = observed match {
          case Some(target)
              if before == null || existing.baseline == before.baseline ||
                coversVersion(target, existing.baseline) =>
            target
          case _ => existing.baseline
        }
        if (remaining == 0 && pendingGen == 0L) null
        else StageCacheState(baseline, remaining, pendingGen)
      }
    )
  }

  private def withOutputSchema(
      catalog: StagingTableCatalog,
      stage: Identifier,
      table: FileStoreTable,
      output: StructType,
      creating: Boolean)(beforeAlter: => Unit): FileStoreTable = {
    val existing = SparkTypeUtils.fromPaimonRowType(table.rowType())
    if (PaimonUtils.equalsIgnoreCompatibleNullability(output, existing)) return table

    val fields = existing.fields.zip(output.fields)
    require(
      !creating && existing.length == output.length && fields.forall {
        case (before, after) =>
          before.name == after.name && Cast.canUpCast(before.dataType, after.dataType)
      },
      s"Intermediate table $stage schema must match its query output."
    )
    val changes = fields.flatMap {
      case (before, after) =>
        val column = Array(before.name)
        val widenType =
          if (before.dataType != after.dataType) {
            Some(TableChange.updateColumnType(column, after.dataType))
          } else None
        val relaxNullability =
          if (!before.nullable && after.nullable) {
            Some(TableChange.updateColumnNullability(column, true))
          } else None
        widenType.toSeq ++ relaxNullability.toSeq
    }
    // Keep the table identity and field IDs. The snapshot schema change requests a recompute.
    beforeAlter
    stageTable(stage, catalog.alterTable(stage, changes: _*))
  }

  private def pruneStage(stages: Stages): Stages = {
    val input = stages.producer
    if (stages.keepProducerOutput) return stages.copy(producer = ColumnPruning(input))

    val placeholder = LocalRelation(input.output)
    val consumer = ColumnPruning(stages.consumer(placeholder))
    val required = consumer.outputSet ++ AttributeSet(consumer.flatMap {
      case node if node ne placeholder => node.references.toSeq
      case _ => Nil
    })
    val producer = input match {
      case aggregate: Aggregate =>
        val maintained =
          required ++ SparkGroupedAggregateRefresh.maintenanceOutputs(aggregate, required)
        // Keep the group keys and measures used to update the persisted groups.
        val expressions = aggregate.aggregateExpressions.filter {
          expression =>
            val value = expression match {
              case alias: Alias => alias.child
              case _ => expression
            }
            maintained.contains(expression.toAttribute) ||
            aggregate.groupingExpressions.exists(_.semanticEquals(value))
        }
        aggregate.copy(aggregateExpressions = expressions)
      case _ =>
        // Keep visible window keys so the intermediate identifies the rows it retains.
        val windowKeys = input match {
          case PhysicalOperation(_, _, window: Window) =>
            AttributeSet((window.partitionSpec ++ window.orderSpec).flatMap(_.references))
          case _ => AttributeSet.empty
        }
        val columns = input.output.filter((required ++ windowKeys).contains)
        if (columns == input.output) input else Project(columns, input)
    }
    // Spark can prune inside the prefix at execution time. Binding needs the adjacent limits.
    val pruned = if (stages.orderedLimit.nonEmpty) producer else ColumnPruning(producer)
    stages.copy(
      producer = pruned,
      consumer =
        relation => consumer.transformDown { case node if node eq placeholder => relation })
  }

  private def canSeparate(stages: Stages): Boolean = {
    val producer = stages.producer
    if (!hasStorableOutput(producer)) return false
    producer match {
      // An outer predicate may prevent Spark from evaluating these measures at all.
      case aggregate: Aggregate if !SparkMaterializedQueryRefresh.canStageAggregate(aggregate) =>
        return false
      case _ =>
    }
    val inputs = sources(producer)
    !sources(stages.consumer(LocalRelation(producer.output))).exists {
      peer => inputs.exists(DataEvolutionMaterializedQueryRefresh.sameSource(_, peer))
    }
  }

  private def sources(plan: LogicalPlan): Seq[FileStoreTable] =
    plan.collect { case relation: DataSourceV2Relation => relation.table }.collect {
      case SparkTable(table: FileStoreTable) => table
    }

  private def rankedStages(query: LogicalPlan): Option[Stages] =
    SparkMaterializedTopKRefresh
      .bind(query)
      .flatMap(prefix => materializedInput(query, prefix.input))
      .orElse {
        SparkMaterializedTopKRefresh
          .partitionedRowNumberWindow(query)
          .flatMap(window => materializedInput(query, window.child))
      }

  private def groupStages(query: LogicalPlan, groups: Aggregate): Stages =
    through(query, groups, GroupsSuffix)

  private def through(query: LogicalPlan, input: LogicalPlan, suffix: String): Stages =
    Stages(
      input,
      suffix,
      relation => query.transformDown { case node if node eq input => relation },
      orderedLimit = SparkMaterializedTopKRefresh.orderedLimitOperators(input))

  private def distinctCount(query: LogicalPlan): Option[Stages] = query match {
    case aggregate: Aggregate if aggregate.groupingExpressions.nonEmpty =>
      val keys = aggregate.groupingExpressions.collect { case key: AttributeReference => key }
      val counts = aggregate.aggregateExpressions.collect {
        case alias @ Alias(
              count @ AggregateExpression(Count(Seq(member: AttributeReference)), _, true, None, _),
              _) =>
          (alias, count, member)
      }
      counts match {
        case Seq((alias, count, member))
            if keys.size == aggregate.groupingExpressions.size &&
              aggregate.aggregateExpressions.size == keys.size + 1 && !keys.contains(member) &&
              SparkGroupedAggregateRefresh.projectsAllGroupKeys(aggregate, aggregate.output) =>
          val memberKeys = keys :+ member
          val copies =
            Alias(Count(Seq(Literal(1))).toAggregateExpression(), DISTINCT_MEMBER_COUNT)()
          val groups = aggregate.copy(
            groupingExpressions = memberKeys,
            aggregateExpressions = memberKeys :+ copies)
          if (memberKeys.exists(_.name.equalsIgnoreCase(copies.name)) || !eligible(groups)) {
            None
          } else {
            // A NULL member preserves its group, and COUNT(member) excludes it from the result.
            val outputs = aggregate.aggregateExpressions.map {
              case output if output eq alias =>
                alias
                  .withNewChildren(Seq(count.copy(isDistinct = false)))
                  .asInstanceOf[NamedExpression]
              case output => output
            }
            Some(
              Stages(
                groups,
                GroupsSuffix,
                relation => aggregate.copy(aggregateExpressions = outputs, child = relation),
                keepProducerOutput = true))
          }
        case _ => None
      }
    case _ => None
  }

  private def latestAggregate(query: LogicalPlan): Option[Stages] = query match {
    case aggregate: Aggregate if SparkMaterializedQueryRefresh.canApplyGroupedChanges(aggregate) =>
      val latest = aggregate.child
      for {
        keys <- latestKeys(latest)
        required = aggregate.references ++ AttributeSet(keys.flatMap(_.references))
        columns = latest.output.filter(required.contains)
        if columns.forall(SparkMaterializedQueryRefresh.supportedKey) &&
          columns.map(_.name).distinct.size == columns.size
      } yield Stages(
        Project(columns, latest),
        LatestSuffix,
        relation => aggregate.copy(child = relation),
        keepProducerOutput = true)
    case _ => None
  }

  private def nestedAggregate(query: LogicalPlan): Option[Stages] = query match {
    case PhysicalOperation(_, _, aggregate: Aggregate)
        if SparkMaterializedQueryRefresh.canReplayAggregateOverTable(aggregate) =>
      val input = aggregate.child match {
        case expand: Expand
            if SparkMaterializedQueryRefresh.canProbeExpressions(expand.expressions) =>
          expand.child
        case inner: Aggregate if SparkMaterializedQueryRefresh.pivotCells(aggregate) => inner.child
        case child => child
      }
      materializedInput(query, input)
    case _ => None
  }

  private def windowStages(query: LogicalPlan): Option[Stages] = query match {
    case PhysicalOperation(_, _, window: Window)
        if SparkMaterializedQueryRefresh.windowReplayKeys(window).exists(_.nonEmpty) ||
          SparkMaterializedWindowRefresh.bind(window).nonEmpty =>
      materializedInput(query, window.child)
    case _ => None
  }

  private def joinedStages(query: LogicalPlan): Option[Stages] = {
    val join = query match {
      case aggregate: Aggregate
          if SparkMaterializedQueryRefresh.canReplayAggregateOverTable(aggregate) =>
        aggregate.child match {
          case PhysicalOperation(projects, filters, input: Join)
              if SparkMaterializedQueryRefresh.canProbeExpressions(projects ++ filters) =>
            Some(input)
          case _ => None
        }
      case PhysicalOperation(_, _, input: Join) => Some(input)
      case _ => None
    }
    def stage(input: LogicalPlan, other: LogicalPlan): Option[Stages] =
      if (hasSingleTableInput(other) && SparkMaterializedQueryRefresh.canProbeKeys(other)) {
        materializedInput(query, input)
      } else {
        None
      }
    join.filter(SparkMaterializedQueryRefresh.joinKeys(_).nonEmpty).flatMap {
      input => stage(input.left, input.right).orElse(stage(input.right, input.left))
    }
  }

  private def materializedInput(query: LogicalPlan, input: LogicalPlan): Option[Stages] =
    groupedInput(input)
      .map(groups => groupStages(query, groups))
      .orElse {
        if (latestKeys(input).nonEmpty) {
          Some(through(query, input, LatestSuffix))
        } else if (
          SparkMaterializedTopKRefresh
            .partitionedRowNumberWindow(input)
            .flatMap(partitionedKeys)
            .nonEmpty
        ) {
          Some(through(query, input, CandidatesSuffix))
        } else if (filteredWindow(input)) {
          Some(through(query, input, "__mv_window"))
        } else {
          // Filters and projections above an ordered limit belong to its consumer.
          val prefixInput = input match {
            case PhysicalOperation(_, _, limit: GlobalLimit) => limit
            case _ => input
          }
          SparkMaterializedTopKRefresh
            .bind(prefixInput)
            .filter(
              prefix =>
                hasSingleTableInput(prefix.input) &&
                  SparkMaterializedQueryRefresh.canProbeKeys(prefix.input))
            .map(_ => through(query, prefixInput, "__mv_topk"))
        }
      }

  private def latestKeys(query: LogicalPlan): Option[Seq[Expression]] =
    SparkMaterializedTopKRefresh
      .firstRowWindow(query)
      .flatMap(partitionedKeys)

  private def partitionedKeys(window: Window): Option[Seq[Expression]] =
    if (hasSingleTableInput(window.child)) {
      SparkMaterializedQueryRefresh.windowKeys(window).filter(_.nonEmpty)
    } else {
      None
    }

  private def filteredWindow(query: LogicalPlan): Boolean = query match {
    case PhysicalOperation(_, filters, window: Window) if hasSingleTableInput(window.child) =>
      // ROW_NUMBER candidates use the explicit rank bound above.
      val windowOutput = AttributeSet(window.windowExpressions.collect {
        case result @ Alias(WindowExpression(function, _), _)
            if !function.isInstanceOf[RowNumber] =>
          result.toAttribute
      })
      filters.exists(_.references.exists(windowOutput.contains)) &&
      (SparkMaterializedQueryRefresh.windowKeys(window).nonEmpty ||
        (SparkMaterializedQueryRefresh.canProbeKeys(window.child) &&
          SparkMaterializedWindowRefresh.bind(window).nonEmpty))
    case _ => false
  }

  private def groupedInput(query: LogicalPlan): Option[Aggregate] = query match {
    case PhysicalOperation(projects, filters, groups: Aggregate)
        if eligiblePreaggregation(groups) &&
          SparkMaterializedQueryRefresh.canProbeExpressions(projects ++ filters) =>
      Some(groups)
    case _ => None
  }

  private def eligiblePreaggregation(groups: Aggregate): Boolean =
    hasSingleTableInput(groups.child) &&
      SparkGroupedAggregateRefresh.projectsAllGroupKeys(groups, groups.output) &&
      SparkMaterializedQueryRefresh.canReplayAggregate(groups) &&
      SparkMaterializedQueryRefresh.canProbeKeys(groups.child)

  private def hasStorableOutput(plan: LogicalPlan): Boolean = {
    val names = plan.output.map(_.name)
    names.nonEmpty && names.distinct.size == names.size &&
    names.forall(name => !SpecialFields.isSystemField(name)) &&
    plan.output.forall(SparkMaterializedQueryRefresh.supportedKey)
  }

  private def eligible(groups: Aggregate): Boolean =
    hasGroupedTableInput(groups) &&
      groups.output.forall(SparkMaterializedQueryRefresh.canPushKeyFilter) &&
      SparkMaterializedQueryRefresh.preferIncrementalQuery(groups)

  private def hasGroupedTableInput(groups: Aggregate): Boolean =
    hasSingleTableInput(groups.child) && groups.groupingExpressions.nonEmpty &&
      groups.output.map(_.name).distinct.size == groups.output.size

  private def hasSingleTableInput(plan: LogicalPlan): Boolean = plan match {
    case PhysicalOperation(_, _, _: DataSourceV2Relation) => true
    case _ => false
  }

}
