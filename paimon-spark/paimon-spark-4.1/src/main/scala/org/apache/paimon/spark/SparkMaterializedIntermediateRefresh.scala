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
import org.apache.paimon.spark.utils.CatalogUtils.toIdentifier
import org.apache.paimon.table.FileStoreTable

import org.apache.spark.sql.{PaimonUtils, SparkSession}
import org.apache.spark.sql.catalyst.expressions.{Alias, AttributeReference, AttributeSet, Expression, Literal, NamedExpression, RowNumber, WindowExpression}
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, Count}
import org.apache.spark.sql.catalyst.planning.PhysicalOperation
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, Expand, Join, LogicalPlan, Project, Window}
import org.apache.spark.sql.connector.catalog.{Identifier, StagingTableCatalog, TableCatalog}
import org.apache.spark.sql.connector.expressions.Transform
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.types.{StructField, StructType}

import scala.collection.JavaConverters._

/** Persists query results that a downstream query can refresh from committed snapshots. */
private[spark] object SparkMaterializedIntermediateRefresh {

  private val GroupsSuffix = "__mv_groups"
  private val LatestSuffix = "__mv_latest"
  private val CandidatesSuffix = "__mv_candidates"

  def supportsDistinctCount(query: LogicalPlan): Boolean = distinctCount(query).nonEmpty

  def bind(
      spark: SparkSession,
      query: LogicalPlan,
      catalog: StagingTableCatalog,
      identifier: Identifier,
      creating: Boolean,
      directRefresh: => FileStoreTable => Unit): FileStoreTable => Unit = {
    if (query.subqueriesAll.nonEmpty) return directRefresh
    val stages = rankedStages(query)
      .orElse(distinctCount(query))
      .orElse(latestAggregate(query))
      .orElse(nestedAggregate(query))
      .orElse(windowStages(query))
      .orElse(joinedStages(query))
    stages match {
      case Some(Stages(producer, suffix, consumer)) =>
        val output = producer.output.map(_.asInstanceOf[AttributeReference])
        val schema = StructType(
          output.map(field => StructField(field.name, field.dataType, field.nullable)))
        val refreshIntermediate =
          SparkMaterializedQueryRefresh.bind(spark, producer, preserveIntermediateRows = true)
        target => {
          if (target.snapshotManager().branch() != DEFAULT_MAIN_BRANCH) {
            directRefresh(target)
          } else {
            val view = toIdentifier(identifier, catalog.name())
            val stage = Identifier.of(Array(view.getDatabaseName), view.getTableName + suffix)

            def refresh(): Unit = {
              catalog.invalidateTable(stage)
              val intermediate = catalog.loadTable(stage) match {
                case SparkTable(table: FileStoreTable) => table
                case _ => throw new IllegalArgumentException(s"$stage must be a Paimon table.")
              }
              val existing = SparkTypeUtils.fromPaimonRowType(intermediate.rowType())
              require(
                PaimonUtils.equalsIgnoreCompatibleNullability(schema, existing),
                s"Intermediate table $stage schema must match its query output.")
              if (!creating) {
                val source = s"${intermediate.uuid()}@${intermediate.snapshotManager().branch()}"
                val previous = Option(target.snapshotManager().latestSnapshot())
                  .flatMap(snapshot => Option(snapshot.refreshState()))
                require(
                  previous.exists(_.sourceSnapshots().containsKey(source)),
                  s"Intermediate table $stage does not match the view's source snapshot.")
              }
              // Keep the resolved IDs used by the downstream query.
              val relation = DataSourceV2Relation
                .create(SparkTable(intermediate), None, None)
                .copy(output = output)
              val refreshConsumer = SparkMaterializedQueryRefresh.bind(spark, consumer(relation))
              refreshIntermediate(intermediate)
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
      consumer: DataSourceV2Relation => LogicalPlan)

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
      relation => query.transformDown { case node if node eq input => relation })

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
          val copies = Alias(Count(Seq(Literal(1))).toAggregateExpression(), "__mv_count")()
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
                relation => aggregate.copy(aggregateExpressions = outputs, child = relation)))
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
        relation => aggregate.copy(child = relation))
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
        if (!hasStorableOutput(input)) {
          None
        } else if (latestKeys(input).nonEmpty) {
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
          SparkMaterializedTopKRefresh
            .bind(input)
            .filter(
              prefix =>
                hasSingleTableInput(prefix.input) &&
                  SparkMaterializedQueryRefresh.canProbeKeys(prefix.input))
            .map(_ => through(query, input, "__mv_topk"))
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
    hasSingleTableInput(groups.child) && hasStorableOutput(groups) &&
      SparkGroupedAggregateRefresh.projectsAllGroupKeys(groups, groups.output) &&
      SparkMaterializedQueryRefresh.canReplayAggregate(groups) &&
      SparkMaterializedQueryRefresh.canProbeKeys(groups.child)

  private def hasStorableOutput(plan: LogicalPlan): Boolean =
    plan.output.nonEmpty && plan.output.forall(SparkMaterializedQueryRefresh.supportedKey) &&
      plan.output.map(_.name).distinct.size == plan.output.size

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
