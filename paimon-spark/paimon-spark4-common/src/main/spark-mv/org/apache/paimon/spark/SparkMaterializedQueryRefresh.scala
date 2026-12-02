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

import org.apache.paimon.partition.PartitionPredicate
import org.apache.paimon.schema.TableSchema
import org.apache.paimon.table.{AppendOnlyFileStoreTable, DelegatedFileStoreTable, FileStoreTable}
import org.apache.paimon.table.materialized.DataEvolutionMaterializedQueryRefresh
import org.apache.paimon.table.materialized.DataEvolutionMaterializedQueryRefresh.{FullRefreshDiff, Input, Source, Target}
import org.apache.paimon.table.source.{InnerTableScan, ReadBuilder, ReadBuilderImpl}
import org.apache.paimon.utils.Range

import org.apache.spark.sql.{AnalysisException, PaimonUtils, SparkSession}
import org.apache.spark.sql.catalyst.{InternalRow => CatalystRow}
import org.apache.spark.sql.catalyst.expressions.{Add, Alias, And, Attribute, AttributeReference, AttributeSet, BinaryComparison, Cast, Coalesce, EqualNullSafe, EqualTo, ExplodeBase, Expression, GreaterThan, In, Inline, InSet, IsNotNull, IsNull, JsonTuple, Literal, MetadataAttribute, Multiply, NamedExpression, Not, Or, Predicate, PredicateHelper, Stack, TruncDate, TruncTimestamp}
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, Average, Count, Max, Min, PivotFirst, Sum}
import org.apache.spark.sql.catalyst.optimizer.{ColumnPruning, PullupCorrelatedPredicates, PushDownPredicates, RewritePredicateSubquery}
import org.apache.spark.sql.catalyst.planning.PhysicalOperation
import org.apache.spark.sql.catalyst.plans.{Cross, FullOuter, Inner, LeftAnti, LeftOuter, LeftSemi, RightOuter}
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, Distinct, Expand, Filter, Generate, GlobalLimit, HintInfo, Join, JoinHint, LeafNode, Limit, LocalLimit, LocalRelation, LogicalPlan, Project, SetOperation, SHUFFLE_MERGE, Sort, Union, Window}
import org.apache.spark.sql.catalyst.trees.TreePattern.WINDOW
import org.apache.spark.sql.catalyst.util.UnsafeRowUtils
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.paimon.shims.SparkShimLoader
import org.apache.spark.sql.types.{DateType, DoubleType, FloatType, StringType, TimestampNTZType, TimestampType}

import java.util.{List => JList, Map => JMap}

import scala.annotation.tailrec
import scala.collection.JavaConverters._
import scala.collection.mutable
import scala.util.control.NoStackTrace

/** Builds snapshot-pinned Spark plans for multi-row queries. */
private[spark] object SparkMaterializedQueryRefresh extends PredicateHelper {

  private val MaxLocalKeys = 128
  private val MaxKeyPredicateTerms = 256
  private val MaxMeasuredChangeRows = 4096L
  private val MaxReplayKeyRows = 16384L
  private val DistributedLookupHint = JoinHint(None, Some(HintInfo(Some(SHUFFLE_MERGE))))
  private val SelectRequirement = "Query refresh requires a SELECT over Data Evolution tables."

  // A key probe runs independently of the surrounding query and must preserve its evaluation.
  private[spark] def canProbeKeys(plan: LogicalPlan): Boolean =
    !plan.exists(node => !canProbeExpressions(node.expressions))

  private[spark] def canProbeExpressions(expressions: Seq[Expression]): Boolean =
    !expressions.exists(_.exists {
      case _: Attribute | _: Literal | _: Alias | _: BinaryComparison | _: In | _: InSet | _: And |
          _: Or | _: Not | _: IsNull | _: IsNotNull | _: TruncDate | _: TruncTimestamp =>
        false
      case cast: Cast
          if cast.child.isInstanceOf[Literal] &&
            Cast.canUpCast(cast.child.dataType, cast.dataType) =>
        false
      case cast: Cast
          if cast.dataType == DateType &&
            (cast.child.dataType == TimestampType || cast.child.dataType == TimestampNTZType) =>
        false
      case _ => true
    })

  private def canMeasureGroups(aggregate: Aggregate): Boolean =
    // A derived delta can evaluate FILTER and its arguments in a different order.
    canProbeExpressions(aggregateFunctions(aggregate).flatMap {
      call => call.aggregateFunction.children ++ call.filter.toSeq
    })

  private[spark] def canStageAggregate(aggregate: Aggregate): Boolean =
    aggregateFunctions(aggregate).nonEmpty && canMeasureGroups(aggregate) &&
      aggregate.aggregateExpressions.forall {
        case Alias(_: AggregateExpression, _) => true
        case expression => canProbeExpressions(Seq(expression))
      }

  private[spark] def optimizerRuleEnabled(spark: SparkSession, rule: String): Boolean =
    !spark.sessionState.conf.optimizerExcludedRules.exists {
      rules => rules.split(",").exists(_.trim == rule)
    }

  @tailrec
  private[spark] def pushDownFilters(plan: LogicalPlan, passes: Int): LogicalPlan =
    if (passes <= 0) plan
    else {
      val rewritten = PushDownPredicates(plan)
      if (rewritten.fastEquals(plan)) rewritten
      else pushDownFilters(rewritten, passes - 1)
    }

  private[spark] def canApplyGroupedChanges(aggregate: Aggregate): Boolean =
    canReplayGroupKeys(aggregate) && canMeasureGroups(aggregate) &&
      SparkGroupedAggregateRefresh.bind(aggregate).nonEmpty

  private def canReplayGroupKeys(aggregate: Aggregate): Boolean =
    aggregate.groupingExpressions.nonEmpty && aggregate.groupingExpressions.forall {
      case key: AttributeReference =>
        supportedKey(key) && UnsafeRowUtils.isBinaryStable(key.dataType)
      case _ => false
    }

  private[spark] def canReplayAggregate(aggregate: Aggregate): Boolean =
    canReplayGroupKeys(aggregate) && aggregateFunctions(aggregate).forall {
      expression =>
        expression.aggregateFunction match {
          case _: Count => true
          case min: Min => supportedKey(min.child)
          case max: Max => supportedKey(max.child)
          case _: PivotFirst => pivotCells(aggregate)
          case function @ (_: Sum | _: Average) =>
            SparkMaterializedView.groupReplayRows(function) > 0L
          case _ => false
        }
    }

  private[spark] def canReplayAggregateOverTable(aggregate: Aggregate): Boolean =
    canReplayAggregate(aggregate) || (aggregate.groupingExpressions.isEmpty &&
      canMeasureGroups(aggregate) && SparkScalarAggregateRefresh.bind(aggregate).nonEmpty)

  private def bindScalarProbe(
      aggregate: Aggregate,
      wrappers: Seq[Expression]): Option[SparkGroupedAggregateRefresh.Plan] =
    if (
      aggregate.groupingExpressions.isEmpty && canProbeKeys(aggregate.child) &&
      canMeasureGroups(aggregate) && canProbeExpressions(wrappers)
    ) SparkGroupedAggregateRefresh.bindChangedKeys(aggregate)
    else None

  private def canDiffGroupedOutput(aggregate: Aggregate, projects: Seq[NamedExpression]): Boolean =
    projects.forall(canPushKeyFilter) &&
      SparkGroupedAggregateRefresh.projectsAllGroupKeys(aggregate, projects)

  def preferIncrementalQuery(plan: LogicalPlan): Boolean = plan match {
    case aggregate: Aggregate if canProbeKeys(aggregate.child) && canMeasureGroups(aggregate) =>
      SparkScalarAggregateRefresh.bind(aggregate).isDefined ||
      SparkGroupedAggregateRefresh.bind(aggregate).isDefined ||
      (aggregate.groupingExpressions.nonEmpty &&
        SparkGroupedAggregateRefresh.bindAppend(aggregate).isDefined)
    case PhysicalOperation(projects, filters, aggregate: Aggregate)
        if (plan ne aggregate) && aggregate.groupingExpressions.nonEmpty =>
      canDiffGroupedOutput(aggregate, projects) &&
      canProbeExpressions(projects ++ filters) &&
      preferIncrementalQuery(aggregate)
    case PhysicalOperation(projects, filters, aggregate: Aggregate) if plan ne aggregate =>
      // Keep schema-dependent constants on the native path even before the first snapshot.
      val projectedMeasures = aggregate.aggregateExpressions.forall {
        case Alias(_: AggregateExpression, _) => true
        case _ => false
      }
      val aliasesOnly = projects.forall {
        case _: Attribute | Alias(_: Attribute, _) => true
        case _ => false
      }
      val measureFilters = !filters.exists(_.exists {
        case predicate: Predicate => predicate.references.isEmpty
        case _ => false
      })
      projectedMeasures && aliasesOnly && measureFilters &&
      bindScalarProbe(aggregate, projects ++ filters).isDefined
    case PhysicalOperation(projects, filters, join: Join) =>
      joinKeys(join).nonEmpty && canProbeExpressions(projects ++ filters)
    case _ => false
  }

  private def rowPreservingSource(plan: LogicalPlan): Option[DataSourceV2Relation] = plan match {
    case PhysicalOperation(_, _, relation: DataSourceV2Relation) => Some(relation)
    case _ => None
  }

  private def appendRowsQuery(plan: LogicalPlan, onlyInnerJoins: Boolean = false): Boolean =
    plan match {
      case PhysicalOperation(_, _, _: DataSourceV2Relation) => true
      case PhysicalOperation(_, _, join: Join) =>
        (!onlyInnerJoins || join.joinType == Inner) &&
        join.children.forall(appendRowsQuery(_, onlyInnerJoins))
      case PhysicalOperation(_, _, union: Union) =>
        union.children.forall(appendRowsQuery(_, onlyInnerJoins))
      case _ => false
    }

  private def appendAggregateOrDistinct(plan: LogicalPlan): Boolean = plan match {
    case PhysicalOperation(_, _, child @ (_: Aggregate | _: Distinct)) =>
      appendRowsQuery(child.children.head)
    case _ => false
  }

  def bind(
      spark: SparkSession,
      query: LogicalPlan,
      preserveIntermediateRows: Boolean = false,
      nestedOrderedLimit: Seq[LogicalPlan] = Nil): FileStoreTable => Unit = {
    val appendSource = query
      .collectWithSubqueries { case relation: DataSourceV2Relation => relation }
      .exists(r => SparkMaterializedView.isOrdinaryAppendSource(r.table))
    require(
      !appendSource || (query.subqueriesAll.isEmpty &&
        (appendRowsQuery(query) || appendAggregateOrDistinct(query))),
      "A materialized view over an ordinary Append table requires projections, equality-based " +
        "joins, or UNION ALL of those queries, with optional aggregation or DISTINCT."
    )
    val orderedLimit =
      SparkMaterializedTopKRefresh.orderedLimitOperators(query) ++ nestedOrderedLimit
    query.foreachWithSubqueries {
      case _: Project | _: Filter | _: Distinct | _: Expand | _: SetOperation | _: Union |
          _: DataSourceV2Relation | _: Window =>
      case node @ (_: GlobalLimit | _: LocalLimit | _: Sort) if orderedLimit.exists(_ eq node) =>
      case join: Join =>
        require(
          joinEqualities(join, allowResidual = appendSource).nonEmpty,
          if (appendSource)
            "A materialized JOIN requires a same-type scalar equality between its inputs."
          else
            "A materialized JOIN requires a conjunction of same-type scalar equalities between its inputs."
        )
      case aggregate: Aggregate =>
        val groups = aggregate.groupingExpressions
        require(
          groups.forall {
            case key: AttributeReference => supportedKey(key)
            case _ => false
          },
          "A compound materialized GROUP BY requires supported scalar columns."
        )
        val functions = aggregateFunctions(aggregate)
        require(
          functions.nonEmpty && functions.forall {
            expression =>
              expression.aggregateFunction match {
                case _: Count => true
                case _: Min | _: Max | _: Sum | _: Average => !expression.isDistinct
                case _: PivotFirst => pivotCells(aggregate)
                case _ => false
              }
          },
          "A compound materialized aggregate requires GROUP BY with COUNT, MIN, MAX, SUM, or AVG."
        )
      case generate: Generate =>
        val supported = generate.generator match {
          case _: ExplodeBase | _: Inline | _: JsonTuple | _: Stack => true
          case generator =>
            generator.isInstanceOf[org.apache.spark.sql.catalyst.expressions.variant.VariantExplode]
        }
        require(supported, SelectRequirement)
      case _ =>
        throw new IllegalArgumentException(SelectRequirement)
    }
    val lowered = lowerPredicateSubqueries(query)
    val plans = Seq(query, lowered).distinct
    val relations = plans
      .flatMap(_.collectWithSubqueries { case relation: DataSourceV2Relation => relation })
      .distinct
    require(relations.nonEmpty, "Query refresh requires a Data Evolution source.")
    val tables = relations.map {
      relation =>
        val table = relation.table match {
          case SparkTable(table: AppendOnlyFileStoreTable) => table
          case _ =>
            val expected =
              if (appendSource) "Expected a Paimon append source."
              else "Expected a Data Evolution source."
            throw new IllegalArgumentException(expected)
        }
        relation -> table
    }.toMap
    val references = AttributeSet(
      plans.flatMap(
        plan => (plan +: plan.subqueriesAll).flatMap(p => sourceAttributes(p, p.outputSet))))
    val declared = AttributeSet(plans.flatMap(_.collectWithSubqueries {
      case node => node.references.toSeq
    }.flatten))
    val referencedColumns = relations.map {
      relation =>
        val source = tables(relation)
        val columns = relation.output.filter(references.contains).map(_.name)
        val metadata = (relation.output ++ relation.metadataOutput)
          .filter(attribute => MetadataAttribute.isValid(attribute.metadata))
        require(
          !metadata.exists(
            attribute => references.contains(attribute) || declared.contains(attribute)) &&
            source.rowType().getFieldNames.containsAll(columns.asJava),
          "The materialized table definition can use only physical source columns."
        )
        SparkMaterializedView.requireBlobData(
          source,
          source.rowType().project(columns.asJava),
          "source")
        relation -> columns
    }.toMap
    val sourceTables = mutable.ArrayBuffer.empty[FileStoreTable]
    val indexes = relations.map {
      relation =>
        val table = tables(relation)
        val index =
          sourceTables.indexWhere(DataEvolutionMaterializedQueryRefresh.sameSource(_, table))
        if (index >= 0) {
          require(
            Option(sourceTables(index).coreOptions().scanTagName()) ==
              Option(table.coreOptions().scanTagName()),
            "Repeated materialized view inputs must use the same tag or all read the branch head."
          )
          relation -> index
        } else {
          sourceTables += table
          relation -> (sourceTables.size - 1)
        }
    }.toMap
    DataEvolutionMaterializedQueryRefresh.validateSourceNames(sourceTables.map(_.name()).asJava)
    val sources = sourceTables.zipWithIndex.map {
      case (table, index) =>
        val columns = relations.filter(indexes(_) == index).flatMap(referencedColumns).distinct
        new Source(table, columns.asJava)
    }.toList
    // An append can retract an unmatched outer row or change semi or anti membership.
    val appendRowsDirectly = appendSource && appendRowsQuery(query, onlyInnerJoins = true)
    val renderer = new QueryPlans(spark, indexes, tables, appendRowsDirectly)
    val strategy = renderer.strategy(lowered)
    val canDiffResult = query match {
      case PhysicalOperation(projects, _, aggregate: Aggregate) =>
        canDiffGroupedOutput(aggregate, projects)
      case _ => false
    }
    val canDiffIntermediate = preserveIntermediateRows && query.output.forall {
      field => supportedKey(field) && UnsafeRowUtils.isBinaryStable(field.dataType)
    }
    val fullRefreshDiff: FullRefreshDiff =
      if (strategy.incremental && (canDiffResult || canDiffIntermediate)) {
        (inputs, sink) =>
          DataEvolutionMaterializedQueryRefresh.readChangedInputs(
            () => {
              val previous = DataSourceV2Relation.create(SparkTable(sink.readTable()), None, None)
              val current = renderer.pin(query, inputs.asScala.toSeq, before = false)
              SparkMaterializedRowChanges.stage(spark, previous, current, sink)
            })
      } else {
        null
      }
    target =>
      new DataEvolutionMaterializedQueryRefresh(target, sources.asJava).refresh(
        strategy.incremental,
        fullRefreshDiff,
        (inputs, full, sink) => {
          val versions = inputs.asScala.toSeq
          try {
            if (full) {
              renderer.stage(renderer.pin(query, versions, before = false), sink)
            } else if (versions.exists(_.hasChanges())) {
              DataEvolutionMaterializedQueryRefresh.readChangedInputs(
                () => strategy.write(versions, sink))
            }
          } catch {
            case fallback: WindowReplayFallback => sink.rebuild(fallback.getMessage)
          } finally {
            renderer.releaseCachedPlans()
          }
        }
      )
  }

  private def aggregateFunctions(aggregate: Aggregate): Seq[AggregateExpression] =
    aggregate.aggregateExpressions.flatMap(_.collect {
      case expression: AggregateExpression => expression
    })

  // Spark lowers PIVOT to two aggregates. Each cell receives one inner group.
  private[spark] def pivotCells(aggregate: Aggregate): Boolean = aggregate.child match {
    case inner: Aggregate =>
      val groups = AttributeSet(aggregate.groupingExpressions.flatMap(_.references))
      val innerGroups = AttributeSet(inner.groupingExpressions.flatMap(_.references))
      val calls = aggregateFunctions(aggregate)
      calls.nonEmpty && calls.forall {
        case AggregateExpression(pivot: PivotFirst, _, false, None, _) =>
          inner.groupingExpressions.size == aggregate.groupingExpressions.size + 1 &&
          pivot.pivotColumn.isInstanceOf[AttributeReference] &&
          innerGroups == (groups ++ pivot.pivotColumn.references) &&
          pivot.valueColumn.isInstanceOf[AttributeReference] &&
          inner.outputSet.contains(pivot.valueColumn.asInstanceOf[AttributeReference])
        case _ => false
      }
    case _ => false
  }

  private def lowerPredicateSubqueries(query: LogicalPlan): LogicalPlan = {
    if (query.subqueriesAll.isEmpty) return query
    try {
      RewritePredicateSubquery(PullupCorrelatedPredicates(query))
    } catch {
      // The complete optimizer can eliminate a predicate before the standalone rewrite.
      case _: AnalysisException | _: NoSuchElementException => query
    }
  }

  private def sourceAttributes(plan: LogicalPlan, required: AttributeSet): Seq[Attribute] = {
    def positions: Seq[Int] = plan.output.zipWithIndex.collect {
      case (attribute, index) if required.contains(attribute) => index
    }
    plan match {
      case relation: DataSourceV2Relation =>
        (relation.output ++ relation.metadataOutput).filter(required.contains)
      case project: Project =>
        val expressions =
          project.projectList.filter(expression => required.contains(expression.toAttribute))
        sourceAttributes(project.child, AttributeSet(expressions.flatMap(_.references)))
      case expand: Expand =>
        val selected = positions
        val expressions = expand.projections.flatMap(projection => selected.map(projection(_)))
        sourceAttributes(expand.child, AttributeSet(expressions.flatMap(_.references)))
      case union: Union =>
        val selected = positions
        union.children.flatMap(
          child => sourceAttributes(child, AttributeSet(selected.map(child.output(_)))))
      case _: SetOperation | _: Distinct =>
        // Every field can affect the multiplicity even when an outer SELECT drops the field.
        plan.children.flatMap(child => sourceAttributes(child, child.outputSet))
      case _ =>
        // Filter and generator expressions can add columns the SELECT does not project.
        val needed = required ++ plan.references
        plan.children.flatMap(child => sourceAttributes(child, needed))
    }
  }

  private trait Strategy {
    def incremental: Boolean = true
    def write(inputs: Seq[Input], sink: Target): Unit
  }

  private class WindowReplayFallback(reason: String)
    extends RuntimeException(reason)
    with NoStackTrace

  private object FullQuery extends Strategy {
    override val incremental: Boolean = false
    override def write(inputs: Seq[Input], sink: Target): Unit =
      throw new IllegalStateException("Expected a full query refresh.")
  }

  private[spark] def canPushKeyFilter(expression: Expression): Boolean =
    SparkMaterializedView.supportsFileComparison(expression.dataType)

  private[spark] def supportedKey(expression: Expression): Boolean = expression.dataType match {
    case StringType | TimestampType | TimestampNTZType => true
    case _ => canPushKeyFilter(expression)
  }

  private[spark] def windowKeys(window: Window): Option[Seq[Expression]] =
    windowReplayKeys(window).filter(keys => keys.isEmpty || canProbeKeys(window.child))

  private[spark] def windowReplayKeys(window: Window): Option[Seq[Expression]] =
    SparkMaterializedWindowRefresh.refreshKeys(window).filter {
      keys =>
        keys.isEmpty || (keys.forall {
          case key: AttributeReference => supportedKey(key)
          case _ => false
        } && (!SparkMaterializedWindowRefresh.needsUniqueOrder(window) ||
          window.orderSpec.forall(order => supportedKey(order.child))))
    }

  private case class JoinEquality(
      left: AttributeReference,
      right: AttributeReference,
      nullSafe: Boolean)

  private def joinEqualities(join: Join, allowResidual: Boolean): Seq[JoinEquality] = {
    def orient(
        a: AttributeReference,
        b: AttributeReference,
        nullSafe: Boolean): Option[JoinEquality] = {
      val (left, right) = if (join.left.outputSet.contains(a)) (a, b) else (b, a)
      if (
        join.left.outputSet.contains(left) && join.right.outputSet.contains(right) &&
        left.dataType == right.dataType && supportedKey(left)
      ) Some(JoinEquality(left, right, nullSafe))
      else None
    }

    join.joinType match {
      case Inner | LeftOuter | RightOuter | FullOuter | LeftSemi | LeftAnti =>
        val terms = join.condition.toSeq.flatMap(splitConjunctivePredicates)
        val keys = terms.flatMap {
          case EqualTo(left: AttributeReference, right: AttributeReference) =>
            orient(left, right, nullSafe = false)
          case EqualNullSafe(left: AttributeReference, right: AttributeReference) =>
            orient(left, right, nullSafe = true)
          case _ => None
        }
        if (allowResidual || keys.size == terms.size) keys else Nil
      case _ => Nil
    }
  }

  private[spark] def joinKeys(join: Join): Seq[(AttributeReference, AttributeReference)] =
    joinEqualities(join, allowResidual = false).map(key => key.left -> key.right).distinct

  private def notInKeys(join: Join): Option[(AttributeReference, AttributeReference)] =
    join match {
      case Join(_, _, LeftAnti, Some(Or(equal: EqualTo, IsNull(check))), _)
          if equal.semanticEquals(check) =>
        joinKeys(join.copy(condition = Some(equal))).headOption
      case _ => None
    }

  sealed private trait NotInRight
  private case object EmptyRight extends NotInRight
  private case object NullRight extends NotInRight
  private case object NonNullRight extends NotInRight

  // Equivalent keys with different bytes can expose different values in an outer projection.
  private def stableDistinctKeys(distinct: Distinct): Boolean =
    distinct.output.forall(key => UnsafeRowUtils.isBinaryStable(key.dataType))

  def compactSample(
      spark: SparkSession,
      plan: LogicalPlan,
      limit: Int): Option[Array[CatalystRow]] = {
    val compact = plan.output.forall {
      attribute =>
        attribute.dataType match {
          case TimestampType | TimestampNTZType | FloatType | DoubleType => true
          case _ => canPushKeyFilter(attribute)
        }
    }
    val budget = spark.sparkContext.getConf.getSizeAsBytes("spark.driver.maxResultSize", "0")
    val bytes = (64L + 24L * plan.output.size) * limit
    if (!compact || (budget > 0L && bytes > budget / 2 - 4096L)) None
    else
      Some(
        DataEvolutionMaterializedQueryRefresh.readChangedInputs(
          () =>
            PaimonUtils
              .createDataset(spark, plan)
              .coalesce(1)
              .queryExecution
              .executedPlan
              .executeTake(limit)))
  }

  private def conjunction(expressions: Seq[Expression]): Option[Expression] =
    expressions.reduceLeftOption(And)

  private def keyFilter(key: Expression, values: Set[Any]): Expression = {
    val nonNull = values - null
    if (nonNull.isEmpty) {
      if (values.contains(null)) IsNull(key) else Literal(false)
    } else {
      val in = InSet(key, nonNull)
      if (values.contains(null)) Or(IsNull(key), in) else in
    }
  }

  private[spark] def localKeyFilter(
      expressions: Seq[Expression],
      rows: Seq[CatalystRow],
      matchTuples: Boolean = true): Option[Expression] = {
    val columns = expressions.zipWithIndex.filter { case (column, _) => canPushKeyFilter(column) }
    if (matchTuples && columns.size > 1 && rows.size <= MaxKeyPredicateTerms / columns.size) {
      rows
        .map {
          row =>
            columns
              .map {
                case (column, index) =>
                  if (row.isNullAt(index)) IsNull(column)
                  else
                    EqualTo(
                      column,
                      Literal.create(row.get(index, column.dataType), column.dataType))
              }
              .reduceLeft[Expression](And)
        }
        .reduceLeftOption[Expression](Or)
    } else {
      conjunction(columns.map {
        case (column, index) =>
          val values = rows.iterator.map[Any](_.get(index, column.dataType)).toSet
          keyFilter(column, values)
      })
    }
  }

  private class AffectedRows(val changed: LogicalPlan, complement: => LogicalPlan) {
    lazy val remaining: LogicalPlan = complement
  }

  private case class KeyLookup(plan: LogicalPlan, localRows: Option[Seq[CatalystRow]])

  // A logical marker replaced by the selected snapshot scan before Spark executes the plan.
  private case class AppendRows(source: DataSourceV2Relation, affected: Boolean) extends LeafNode {
    override def output: Seq[Attribute] = source.output
  }

  final private case class RowRangeTable(input: FileStoreTable, ranges: JList[Range])
    extends DelegatedFileStoreTable(input) {

    override def newReadBuilder(): ReadBuilder = new RowRangeReadBuilder(input, ranges)

    override def copy(options: JMap[String, String]): FileStoreTable =
      RowRangeTable(input.copy(options), ranges)

    override def copy(schema: TableSchema): FileStoreTable =
      RowRangeTable(input.copy(schema), ranges)

    override def copyWithoutQueryAuth(): FileStoreTable =
      RowRangeTable(input.copyWithoutQueryAuth(), ranges)

    override def copyWithoutTimeTravel(options: JMap[String, String]): FileStoreTable =
      RowRangeTable(input.copyWithoutTimeTravel(options), ranges)

    override def copyWithLatestSchema(): FileStoreTable =
      RowRangeTable(input.copyWithLatestSchema(), ranges)

    override def switchToBranch(branch: String): FileStoreTable =
      RowRangeTable(input.switchToBranch(branch), ranges)

    override def equals(other: Any): Boolean = other match {
      case that: RowRangeTable => super.equals(that) && ranges == that.ranges
      case _ => false
    }
  }

  private class RowRangeReadBuilder(input: FileStoreTable, @transient ranges: JList[Range])
    extends ReadBuilderImpl(input) {

    // Readers use the ranges in their splits. Keep the full range list on the driver.
    override def newScan(): InnerTableScan =
      super.newScan().asInstanceOf[InnerTableScan].withRowRanges(ranges)
  }

  private class QueryPlans(
      spark: SparkSession,
      indexes: Map[DataSourceV2Relation, Int],
      tables: Map[DataSourceV2Relation, FileStoreTable],
      appendRowsDirectly: Boolean) {

    private val cachedPlanReleases = mutable.ArrayBuffer.empty[() => Unit]
    private val notInReplacements = mutable.Map.empty[Join, (LogicalPlan, LogicalPlan)]
    private val keyMultiplicities = mutable.Map
      .empty[(DataSourceV2Relation, Seq[AttributeReference], Seq[AttributeReference]), Long]

    def releaseCachedPlans(): Unit = {
      try {
        cachedPlanReleases.reverseIterator.foreach(_())
      } finally {
        cachedPlanReleases.clear()
        notInReplacements.clear()
        keyMultiplicities.clear()
      }
    }

    private def cache(plan: LogicalPlan): LogicalPlan = {
      val (data, release) = DataEvolutionMaterializedQueryRefresh.readChangedInputs(
        () => SparkShimLoader.shim.classicApi.createDiskCachedDataset(spark, plan))
      cachedPlanReleases += release
      data.queryExecution.analyzed
    }

    def pin(plan: LogicalPlan, inputs: Seq[Input], before: Boolean): LogicalPlan =
      plan.transformDownWithSubqueries {
        case join: Join if notInReplacements.contains(join) =>
          val (previous, current) = notInReplacements(join)
          if (before) previous else current
        case AppendRows(source, affected) =>
          val version = inputs(indexes(source))
          val partitionFilter = Option(version.appendPartitionFilter(affected))
          if (partitionFilter.isDefined) {
            pinSource(
              source,
              if (before) version.before() else version.after(),
              partitionFilter = partitionFilter)
          } else if (!affected) {
            // Previous rows are the unchanged part of both snapshots even after compaction.
            pinSource(source, version.before())
          } else if (before) {
            LocalRelation(source.output)
          } else {
            SparkMaterializedQuery.splitRelation(
              source,
              version.after(),
              version.appendSplits().asScala.toArray)
          }
        case relation: DataSourceV2Relation =>
          val (source, ranges) = relation.table match {
            case SparkTable(RowRangeTable(table, ranges)) =>
              (relation.copy(table = SparkTable(table)), Some(ranges))
            case _ => (relation, None)
          }
          val version = inputs(indexes(source))
          pinSource(source, if (before) version.before() else version.after(), ranges)
      }

    private def pinSource(
        source: DataSourceV2Relation,
        table: FileStoreTable,
        ranges: Option[JList[Range]] = None,
        partitionFilter: Option[PartitionPredicate] = None): LogicalPlan = {
      if (table == null) {
        LocalRelation(source.output)
      } else {
        SparkMaterializedQuery.pinnedRelation(
          source,
          ranges.map(RowRangeTable(table, _)).getOrElse(table),
          allowAggregation = ranges.isEmpty,
          partitionFilter = partitionFilter)
      }
    }

    def stage(plan: LogicalPlan, sink: Target): Unit = {
      val output = SparkTypeUtils.fromPaimonRowType(sink.writeTable().rowType())
      val execution = new SparkMaterializedQuery(spark, output)
      sink.addFiles(execution.write(sink.writeTable(), PaimonUtils.createDataset(spark, plan)))
    }

    private def selectRows(relation: DataSourceV2Relation, ranges: JList[Range]): LogicalPlan = {
      if (ranges.isEmpty) {
        LocalRelation(relation.output)
      } else {
        relation.copy(table = SparkTable(RowRangeTable(tables(relation), ranges)))
      }
    }

    private def keyScope(key: Expression, values: Set[Any], affected: Boolean): Expression = {
      val inside = keyFilter(key, values)
      if (affected) inside else Not(Coalesce(Seq(inside, Literal(false))))
    }

    private def pruneWindowOutputs(plan: LogicalPlan): LogicalPlan =
      if (plan.containsPattern(WINDOW) && optimizerRuleEnabled(spark, ColumnPruning.ruleName)) {
        ColumnPruning(plan)
      } else plan

    def strategy(query: LogicalPlan): Strategy = {
      if (query.subqueriesAll.nonEmpty) return FullQuery
      val pruned = pruneWindowOutputs(query)
      val plan =
        if (
          needsSetInputFilter(pruned) && optimizerRuleEnabled(spark, PushDownPredicates.ruleName)
        ) {
          PushDownPredicates(pruned)
        } else pruned
      // Key collection must see the same guards as the original query, including under ANSI mode.
      if (needsSetInputFilter(plan)) FullQuery
      else {
        val selected = distinctStrategy(plan)
          .orElse(joinCountStrategy(plan))
          .orElse(scalarAggregateStrategy(plan))
          .orElse(groupedAggregateStrategy(plan))
          .orElse(groupingSetStrategy(plan))
          .orElse(fullOuterStrategy(plan))
          .getOrElse {
            val rows = rowStrategy(plan)
            if (rows.incremental) rows
            else topKStrategy(plan).orElse(finiteWindowStrategy(plan)).getOrElse(FullQuery)
          }
        if (selected.incremental) withAggregateReplayBounds(plan, selected) else selected
      }
    }

    private def withAggregateReplayBounds(plan: LogicalPlan, strategy: Strategy): Strategy = {
      val bounds = plan.collect {
        case aggregate: Aggregate =>
          aggregateFunctions(aggregate)
            .collect {
              case call if numericAggregate(call) =>
                SparkMaterializedView.groupReplayRows(call.aggregateFunction)
            }
            .reduceOption((left, right) => math.min(left, right))
            .map(aggregate.child -> _)
      }.flatten
      if (bounds.isEmpty) strategy
      else
        new Strategy {
          override def write(inputs: Seq[Input], sink: Target): Unit = {
            if (bounds.exists { case (child, limit) => exceedsReplayRows(child, inputs, limit) }) {
              sink.rebuild("A grouped aggregate cannot reproduce the previous result exactly.")
            }
            strategy.write(inputs, sink)
          }
        }
    }

    private def exceedsReplayRows(plan: LogicalPlan, inputs: Seq[Input], limit: Long): Boolean =
      inputRows(plan, inputs) > limit &&
        (limit <= 0 || !inputs.exists(_.isOrdinaryAppend()) ||
          inputRows(plan, inputs, measureJoinKeys = true) > limit)

    private def inputRows(
        plan: LogicalPlan,
        inputs: Seq[Input],
        measureJoinKeys: Boolean = false): BigInt = plan match {
      case relation: DataSourceV2Relation => BigInt(inputs(indexes(relation)).allocatedRows())
      case local: LocalRelation => BigInt(local.data.size)
      case join: Join if join.joinType == LeftSemi || join.joinType == LeftAnti =>
        inputRows(join.left, inputs, measureJoinKeys)
      case join: Join =>
        val left = inputRows(join.left, inputs, measureJoinKeys)
        val right = inputRows(join.right, inputs, measureJoinKeys)
        val keys = if (measureJoinKeys) joinEqualities(join, allowResidual = true) else Nil
        val (leftMatches, rightMatches) = if (keys.nonEmpty) {
          (
            maxJoinMatches(join.left, keys.map(k => k.left -> k.nullSafe), left, inputs),
            maxJoinMatches(join.right, keys.map(k => k.right -> k.nullSafe), right, inputs))
        } else (left, right)
        val pairs = (left * rightMatches).min(right * leftMatches)
        join.joinType match {
          case Inner => pairs
          case LeftOuter => (left * rightMatches.max(BigInt(1))).min(pairs + left)
          case RightOuter => (right * leftMatches.max(BigInt(1))).min(pairs + right)
          case FullOuter if keys.nonEmpty =>
            (left * rightMatches.max(BigInt(1)) + right)
              .min(right * leftMatches.max(BigInt(1)) + left)
          case _ => pairs + left + right
        }
      case expand: Expand =>
        inputRows(expand.child, inputs, measureJoinKeys) * expand.projections.size
      case aggregate: Aggregate =>
        val rows = inputRows(aggregate.child, inputs, measureJoinKeys)
        if (aggregate.groupingExpressions.isEmpty) rows.max(BigInt(1)) else rows
      case _: Union | _: SetOperation =>
        plan.children.map(inputRows(_, inputs, measureJoinKeys)).sum
      case _: Project | _: Filter | _: Distinct =>
        inputRows(plan.children.head, inputs, measureJoinKeys)
      case _ => BigInt(Long.MaxValue)
    }

    // A physical key can be counted without evaluating the join, its residual, or a
    // guarded expression. Ignoring filters can only increase the multiplicity.
    private def maxJoinMatches(
        plan: LogicalPlan,
        keys: Seq[(AttributeReference, Boolean)],
        rows: BigInt,
        inputs: Seq[Input]): BigInt = plan match {
      case PhysicalOperation(projects, _, source: DataSourceV2Relation)
          if rows <= MaxReplayKeyRows =>
        val mapped = keys.flatMap {
          case (key, nullSafe) =>
            projects.collectFirst {
              case column: AttributeReference if column.exprId == key.exprId => column -> nullSafe
              case alias @ Alias(column: AttributeReference, _) if alias.exprId == key.exprId =>
                column -> nullSafe
            }
        }
        if (
          mapped.size != keys.size || !mapped.forall {
            case (column, _) =>
              source.outputSet.contains(column) && UnsafeRowUtils.isBinaryStable(column.dataType)
          }
        ) return rows

        val columns = mapped.map(_._1).distinct
        val required = mapped.collect { case (column, false) => column }.distinct
        BigInt(
          keyMultiplicities.getOrElseUpdate(
            (source, columns, required), {
              val nonNull = conjunction(required.map(IsNotNull(_)))
              val eligible = nonNull.map(Filter(_, source)).getOrElse(source)
              val count = Alias(Count(Seq(Literal(1))).toAggregateExpression(), "key_rows")()
              val counts = Aggregate(columns, Seq(count), eligible)
              val max = Alias(Max(count.toAttribute).toAggregateExpression(), "max_key_rows")()
              val summary = Aggregate(Nil, Seq(max), counts)
              def multiplicity(before: Boolean): Long =
                takeRows(pin(summary, inputs, before), 1).headOption
                  .filterNot(_.isNullAt(0))
                  .fold(0L)(_.getLong(0))

              val head = multiplicity(before = false)
              if (inputs(indexes(source)).hasChanges()) math.max(head, multiplicity(before = true))
              else head
            }
          ))
      case _ => rows
    }

    private def numericAggregate(call: AggregateExpression): Boolean =
      call.aggregateFunction match {
        case _: Sum | _: Average => true
        case _ => false
      }

    private def needsSetInputFilter(plan: LogicalPlan): Boolean = plan.exists {
      case filter: Filter =>
        filter.child.exists {
          case set @ (_: Distinct | _: SetOperation) => !canProbeKeys(set)
          case _ => false
        }
      case _ => false
    }

    private def rowStrategy(original: LogicalPlan): Strategy = {
      if (!canFindChanges(original)) {
        FullQuery
      } else {
        new Strategy {
          override def write(inputs: Seq[Input], sink: Target): Unit = {
            affectedPlan(original, inputs).foreach {
              affected =>
                if (emptyNotIn(original, before = false)) sink.clear()
                else if (
                  (appendRowsDirectly && inputs.forall(_.onlyNewRows())) ||
                  emptyNotIn(original, before = true)
                ) {
                  stage(replay(affected, inputs, before = false), sink)
                } else stageDifference(affected, inputs, sink)
            }
          }
        }
      }
    }

    private def emptyNotIn(plan: LogicalPlan, before: Boolean): Boolean = plan match {
      case join: Join =>
        notInReplacements.get(join).exists {
          case (previous, current) =>
            (if (before) previous else current) match {
              case empty: LocalRelation => empty.data.isEmpty
              case _ => false
            }
        }
      case wrapper @ (_: Project | _: Filter) if canProbeExpressions(wrapper.expressions) =>
        emptyNotIn(wrapper.children.head, before)
      case _ => false
    }

    private def joinCountStrategy(plan: LogicalPlan): Option[Strategy] = plan match {
      case aggregate: Aggregate if aggregate.groupingExpressions.isEmpty =>
        (aggregate.aggregateExpressions, aggregate.child) match {
          case (Seq(Alias(call: AggregateExpression, _)), join: Join)
              if join.joinType == Inner && joinKeys(join).nonEmpty && canFindChanges(
                join) && !call.isDistinct &&
                call.filter.isEmpty && call.aggregateFunction.isInstanceOf[Count] &&
                call.aggregateFunction.children == Seq(Literal(1)) =>
            val (leftKeys, rightKeys) = joinKeys(join).unzip
            Some(new Strategy {
              override def write(inputs: Seq[Input], sink: Target): Unit = {
                if (inputRows(join, inputs) * 2 > Long.MaxValue) {
                  sink.rebuild("The join count can exceed the signed delta range.")
                }
                val leftChanges =
                  joinCountContribution(join, fromLeft = true, leftKeys, rightKeys, inputs)
                val rightChanges =
                  joinCountContribution(join, fromLeft = false, rightKeys, leftKeys, inputs)
                val contributions = Seq(leftChanges, rightChanges).flatten
                if (contributions.nonEmpty) {
                  val delta = union(contributions)
                  val count =
                    Alias(Sum(delta.output.head).toAggregateExpression(), "count_change")()
                  val total = Aggregate(Nil, Seq(count), delta)
                  val target = DataSourceV2Relation.create(SparkTable(sink.readTable()), None, None)
                  val result = Project(
                    Seq(
                      Alias(
                        Add(target.output.head, Coalesce(Seq(count.toAttribute, Literal(0L)))),
                        aggregate.output.head.name)()),
                    Join(target, total, Cross, None, JoinHint.NONE)
                  )
                  SparkMaterializedRowChanges.stage(spark, target, result, sink)
                }
              }
            })
          case _ => None
        }
      case _ => None
    }

    private def joinCountContribution(
        join: Join,
        fromLeft: Boolean,
        keys: Seq[AttributeReference],
        peerKeys: Seq[AttributeReference],
        inputs: Seq[Input]): Option[LogicalPlan] = {
      val (side, peer) = if (fromLeft) (join.left, join.right) else (join.right, join.left)
      def eligible(plan: LogicalPlan, source: LogicalPlan): LogicalPlan =
        conjunction(nonNullJoinKeys(join, source).map(IsNotNull(_)))
          .map(Filter(_, plan))
          .getOrElse(plan)

      // Each tuple position needs a distinct output even when it uses the same input column.
      def aliasKeys(columns: Seq[AttributeReference]): Seq[Alias] =
        columns.zipWithIndex.map { case (key, index) => Alias(key, s"${key.name}_$index")() }

      splitAffected(side, inputs).flatMap {
        rows =>
          def signed(before: Boolean, sign: Long): LogicalPlan =
            Project(
              aliasKeys(keys) :+ Alias(Literal(sign), "direction")(),
              eligible(pin(rows.changed, inputs, before), side))
          val changes = union(Seq(signed(before = true, -1L), signed(before = false, 1L)))
          val direction = Alias(Sum(changes.output.last).toAggregateExpression(), "key_change")()
          val changedKeys = changes.output.dropRight(1)
          val delta = cache(
            Filter(
              Not(EqualTo(direction.toAttribute, Literal(0L))),
              Aggregate(changedKeys, changedKeys :+ direction, changes)))
          lookupKeys(Project(changedKeys, delta)).map {
            lookup =>
              // delta(L join R) = delta(L) join R_after + L_before join delta(R).
              val scoped = restrictJoinPeer(eligible(peer, peer), peerKeys, lookup)
              val count = Alias(Count(Seq(Literal(1))).toAggregateExpression(), "peer_count")()
              val peers = Aggregate(
                peerKeys.distinct,
                aliasKeys(peerKeys) :+ count,
                pin(scoped, inputs, before = !fromLeft))
              val condition = conjunction(delta.output.dropRight(1).zip(peers.output).map {
                case (left, right) => EqualNullSafe(left, right)
              })
              val pairs = Join(delta, peers, Inner, condition, JoinHint.NONE)
              Project(
                Seq(Alias(Multiply(delta.output.last, peers.output.last), "pair_change")()),
                pairs)
          }
      }
    }

    private def scalarAggregateStrategy(plan: LogicalPlan): Option[Strategy] = plan match {
      case aggregate: Aggregate
          if aggregate.groupingExpressions.isEmpty && canFindChanges(aggregate.child) &&
            canProbeKeys(aggregate.child) && canMeasureGroups(aggregate) =>
        SparkScalarAggregateRefresh.bind(aggregate).map {
          scalar =>
            new Strategy {
              override def write(inputs: Seq[Input], sink: Target): Unit = {
                if (exceedsReplayRows(aggregate.child, inputs, scalar.maxRows)) {
                  sink.rebuild("A scalar aggregate cannot reproduce the previous result exactly.")
                }
                splitAffected(aggregate.child, inputs).foreach {
                  rows =>
                    val target =
                      DataSourceV2Relation.create(SparkTable(sink.readTable()), None, None)
                    val result = scalar.result(
                      target,
                      replay(rows.changed, inputs, before = true),
                      replay(rows.changed, inputs, before = false),
                      replay(rows.remaining, inputs, before = false),
                      distinctScalarChanges(_, rows, inputs),
                      cache,
                      plan => compactSample(spark, plan, 1).flatMap(_.headOption),
                      hasRows
                    )
                    result match {
                      case Some(updated) =>
                        SparkMaterializedRowChanges.stage(spark, target, updated, sink)
                      case None => sink.rebuild("The scalar aggregate needs a new baseline.")
                    }
                }
              }
            }
        }
      case PhysicalOperation(projects, filters, aggregate: Aggregate)
          if (plan ne aggregate) && canFindChanges(aggregate.child) =>
        bindScalarProbe(aggregate, projects ++ filters).map {
          measured =>
            new Strategy {
              override def write(inputs: Seq[Input], sink: Target): Unit = {
                if (exceedsReplayRows(aggregate.child, inputs, measured.maxSourceRows)) {
                  sink.rebuild("A scalar aggregate cannot reproduce the previous result exactly.")
                }
                affectedPlan(aggregate.child, inputs).foreach {
                  changed =>
                    val delta = measured.changes(
                      replay(changed, inputs, before = true),
                      replay(changed, inputs, before = false))
                    if (hasRows(delta)) sink.rebuild("A scalar aggregate has unprojected state.")
                }
              }
            }
        }
      case _ => None
    }

    private def distinctScalarChanges(
        call: AggregateExpression,
        rows: AffectedRows,
        inputs: Seq[Input]): Option[LogicalPlan] = {
      val arguments = call.aggregateFunction.children
      def qualifying(plan: LogicalPlan): LogicalPlan = {
        val condition = conjunction(call.filter.toSeq ++ arguments.map(IsNotNull(_)))
        val filtered = condition.map(Filter(_, plan)).getOrElse(plan)
        Project(arguments.map(Alias(_, "distinct_arg")()), filtered)
      }
      SparkQueryDistinctChanges.plan(
        spark,
        replay(qualifying(rows.changed), inputs, before = true),
        replay(qualifying(rows.changed), inputs, before = false),
        (candidates, sample) => pinSurvivors(qualifying(rows.remaining), inputs, candidates, sample)
      )
    }

    private def groupedAggregateStrategy(plan: LogicalPlan): Option[Strategy] = plan match {
      case aggregate: Aggregate if canFindChanges(aggregate) && canMeasureGroups(aggregate) =>
        SparkGroupedAggregateRefresh
          .bind(aggregate)
          .map {
            grouped =>
              new Strategy {
                override def write(inputs: Seq[Input], sink: Target): Unit = {
                  if (exceedsReplayRows(aggregate.child, inputs, grouped.maxSourceRows)) {
                    rowStrategy(plan).write(inputs, sink)
                  } else {
                    affectedPlan(aggregate.child, inputs).foreach {
                      changed =>
                        val delta = grouped.changes(
                          pin(changed, inputs, before = true),
                          pin(changed, inputs, before = false))
                        stageGroupChanges(delta, grouped.keyPositions, sink)(grouped.applyChanges)
                    }
                  }
                }
              }
          }
          .orElse {
            for {
              relation <- rowPreservingSource(aggregate.child)
              grouped <- SparkGroupedAggregateRefresh.bindAppend(aggregate)
            } yield new Strategy {
              override def write(inputs: Seq[Input], sink: Target): Unit = {
                val version = inputs(indexes(relation))
                if (
                  !version.onlyNewRows() || grouped.maxSourceRows.exists(
                    _ < version.allocatedRows())
                ) {
                  rowStrategy(plan).write(inputs, sink)
                } else {
                  affectedPlan(aggregate.child, inputs).foreach {
                    changed =>
                      val added = aggregate.copy(child = pin(changed, inputs, before = false))
                      stageGroupChanges(added, grouped.keyPositions, sink)(grouped.merge)
                  }
                }
              }
            }
          }
      case _ => None
    }

    private def groupingSetStrategy(plan: LogicalPlan): Option[Strategy] = plan match {
      case aggregate: Aggregate if canFindChanges(aggregate) && canMeasureGroups(aggregate) =>
        aggregate.child match {
          case expand: Expand =>
            for {
              relation <- rowPreservingSource(expand.child)
              totals <- SparkGroupingSetTotals.bind(aggregate, expand)
            } yield new Strategy {
              override def write(inputs: Seq[Input], sink: Target): Unit = {
                val version = inputs(indexes(relation))
                if (
                  version.allocatedRows() > totals.maxRows ||
                  !version.hasAtMostAffectedRows(MaxMeasuredChangeRows)
                ) {
                  rowStrategy(plan).write(inputs, sink)
                  return
                }
                splitAffected(totals.totalInput, inputs).foreach {
                  total =>
                    val before = cache(replay(total.changed, inputs, before = true))
                    val after = cache(replay(total.changed, inputs, before = false))
                    val details = affectedPlan(totals.details, inputs)
                    if (!hasRows(totals.measured.changes(before, after))) {
                      details.foreach(stageDifference(_, inputs, sink))
                    } else {
                      val target =
                        DataSourceV2Relation.create(SparkTable(sink.readTable()), None, None)
                      val previous = cache(totals.previous(target))
                      val updated = totals.refresh.result(
                        previous,
                        before,
                        after,
                        replay(total.remaining, inputs, before = false),
                        _ => None,
                        cache,
                        plan => compactSample(spark, plan, 1).flatMap(_.headOption),
                        hasRows)
                      updated match {
                        case Some(current) =>
                          def combine(grand: LogicalPlan, before: Boolean): LogicalPlan =
                            union(
                              totals.total(grand) +: details.toSeq.map(replay(_, inputs, before)))
                          SparkMaterializedRowChanges.stage(
                            spark,
                            combine(previous, before = true),
                            combine(current, before = false),
                            sink)
                        case None => sink.rebuild("The grouping-set total needs a new baseline.")
                      }
                    }
                }
              }
            }
          case _ => None
        }
      case _ => None
    }

    private def stageGroupChanges(changes: LogicalPlan, keys: Seq[Int], sink: Target)(
        applyChanges: (LogicalPlan, LogicalPlan) => LogicalPlan): Unit = {
      val delta = cache(changes)
      lookupKeys(Project(keys.map(delta.output), delta)).foreach {
        lookup =>
          val target = DataSourceV2Relation.create(SparkTable(sink.readTable()), None, None)
          val previous = restrictToKeys(target, keys.map(target.output), lookup, affected = true)
          SparkMaterializedRowChanges.stage(spark, previous, applyChanges(delta, previous), sink)
      }
    }

    private def stageDifference(plan: LogicalPlan, inputs: Seq[Input], sink: Target): Unit = {
      SparkMaterializedRowChanges.stage(
        spark,
        replay(plan, inputs, before = true),
        replay(plan, inputs, before = false),
        sink)
    }

    private def replay(plan: LogicalPlan, inputs: Seq[Input], before: Boolean): LogicalPlan =
      verifyWindowOrder(pin(plan, inputs, before))

    private def topKStrategy(query: LogicalPlan): Option[Strategy] =
      SparkMaterializedTopKRefresh
        .bind(query)
        .filter(prefix => canProbeKeys(prefix.input) && canFindChanges(prefix.input))
        .map {
          prefix =>
            new Strategy {
              override def write(inputs: Seq[Input], sink: Target): Unit = {
                def take(plan: LogicalPlan): Option[CatalystRow] =
                  compactSample(spark, plan, 1).getOrElse {
                    sink.rebuild("The top-K boundary exceeds the driver budget.")
                    Array.empty[CatalystRow]
                  }.headOption

                affectedPlan(prefix.input, inputs).foreach {
                  changed =>
                    val target =
                      DataSourceV2Relation.create(SparkTable(sink.readTable()), None, None)
                    val previousBound =
                      prefix.previousBound(target, pin(prefix.input, inputs, before = true), take)
                    if (
                      previousBound.forall(
                        bound => hasRows(Filter(bound, atBothSnapshots(changed, inputs))))
                    ) {
                      val current = pin(prefix.input, inputs, before = false)
                      // The persisted target records the rows actually chosen among ties.
                      SparkMaterializedRowChanges.stage(
                        spark,
                        target,
                        prefix.refresh(current, previousBound, take),
                        sink)
                    }
                }
              }
            }
        }

    private def verifyWindowOrder(plan: LogicalPlan): LogicalPlan = {
      val pruned = pruneWindowOutputs(plan)
      pruned.foreachUp {
        case window: Window if SparkMaterializedWindowRefresh.needsUniqueOrder(window) =>
          if (
            !window.orderSpec.forall(_.child match {
              case _: AttributeReference | _: Literal => true
              case _ => false
            })
          ) {
            throw new WindowReplayFallback("A window order expression cannot be probed safely.")
          }
          // A different tie order could reproduce different rows from the previous snapshot.
          val keys = (window.partitionSpec ++ window.orderSpec.map(_.child)).map {
            key => Alias(key, "window_key")()
          }
          val input = Project(keys, window.child)
          val count = Alias(Count(Seq(Literal(1))).toAggregateExpression(), "peers")()
          val grouped = Aggregate(input.output, input.output :+ count, input)
          if (hasRows(Filter(GreaterThan(count.toAttribute, Literal(1L)), grouped))) {
            throw new WindowReplayFallback("A replayed window has tied order keys.")
          }
        case _ =>
      }
      pruned
    }

    private def finiteWindowStrategy(original: LogicalPlan): Option[Strategy] = original match {
      case PhysicalOperation(_, _, window: Window)
          if canProbeKeys(window.child) && canFindChanges(window.child) =>
        SparkMaterializedWindowRefresh.bind(window).map {
          scope =>
            new Strategy {
              override def write(inputs: Seq[Input], sink: Target): Unit = {
                def sample(plan: LogicalPlan, limit: Int): Array[CatalystRow] =
                  compactSample(spark, plan, limit).getOrElse {
                    sink.rebuild("The window key sample exceeds the driver budget.")
                    Array.empty[CatalystRow]
                  }

                affectedPlan(window.child, inputs).foreach {
                  changed =>
                    val keys = Distinct(Project(Seq(scope.key), atBothSnapshots(changed, inputs)))
                    val changedKeys = sample(keys, scope.changedKeyLimit + 1)
                    if (changedKeys.length > scope.changedKeyLimit) {
                      sink.rebuild("Too many changed sort keys for local window refresh.")
                    } else if (changedKeys.nonEmpty) {
                      scope.restrict(
                        pin(window.child, inputs, before = true),
                        pin(window.child, inputs, before = false),
                        changedKeys,
                        sample) match {
                        case Some((before, after)) =>
                          def replaceWindow(plan: LogicalPlan): LogicalPlan =
                            original.transformDown { case node if node eq window => plan }
                          SparkMaterializedRowChanges.stage(
                            spark,
                            replaceWindow(before),
                            replaceWindow(after),
                            sink)
                        case None => sink.rebuild("Unable to bound the affected window frames.")
                      }
                    }
                }
              }
            }
        }
      case _ => None
    }

    private def canFindChanges(plan: LogicalPlan): Boolean = plan match {
      case _: DataSourceV2Relation => true
      case _: Project | _: Filter | _: Expand | _: Generate | _: Union =>
        plan.children.forall(canFindChanges)
      case distinct: Distinct =>
        stableDistinctKeys(distinct) && canSplitPartitions(distinct.output, distinct.child)
      case window: Window =>
        windowKeys(window).isDefined && canFindChanges(window.child)
      case aggregate: Aggregate =>
        canReplayAggregate(aggregate) && canFindChanges(aggregate.child) &&
        (canProbeKeys(aggregate.child) || pivotCells(aggregate))
      case set: SetOperation =>
        set.output.forall(supportedKey) && set.children.forall(canFindChanges)
      case join: Join =>
        (joinEqualities(join, allowResidual = true).nonEmpty || notInKeys(join).nonEmpty) &&
        canProbeExpressions(join.condition.toSeq) &&
        join.children.forall(child => canProbeKeys(child) && canFindChanges(child))
      case _ => false
    }

    private def affectedPlan(plan: LogicalPlan, inputs: Seq[Input]): Option[LogicalPlan] =
      splitAffected(plan, inputs).map(_.changed)

    private def canSplitPartitions(groups: Seq[Expression], child: LogicalPlan): Boolean =
      groups.nonEmpty && groups.forall(supportedKey) && canFindChanges(child)

    private def splitUnary(operator: LogicalPlan, inputs: Seq[Input]): Option[AffectedRows] =
      splitAffected(operator.children.head, inputs).map {
        rows =>
          new AffectedRows(
            operator.withNewChildren(Seq(rows.changed)),
            operator.withNewChildren(Seq(rows.remaining)))
      }

    /** The two plans partition the input multiset at either snapshot. */
    private def splitAffected(plan: LogicalPlan, inputs: Seq[Input]): Option[AffectedRows] =
      plan match {
        case relation: DataSourceV2Relation =>
          val version = inputs(indexes(relation))
          if (!version.hasChanges()) {
            None
          } else if (version.isOrdinaryAppend()) {
            Some(
              new AffectedRows(
                AppendRows(relation, affected = true),
                AppendRows(relation, affected = false)))
          } else {
            Some(
              new AffectedRows(
                selectRows(relation, version.ranges()),
                selectRows(relation, version.unchangedRanges())))
          }
        case unary @ (_: Project | _: Filter | _: Expand | _: Generate) =>
          splitUnary(unary, inputs)
        case branches: Union =>
          val children = branches.children.zip(branches.children.map(splitAffected(_, inputs)))
          if (children.forall(_._2.isEmpty)) {
            None
          } else {
            val changed = children.map {
              case (child, rows) => rows.map(_.changed).getOrElse(LocalRelation(child.output))
            }
            Some(
              new AffectedRows(
                branches.copy(children = changed),
                branches.copy(children = children.map {
                  case (child, rows) => rows.map(_.remaining).getOrElse(child)
                })))
          }
        case distinct: Distinct =>
          splitPartitions(distinct, distinct.output, inputs)
        case window: Window =>
          val keys = windowKeys(window).get
          if (keys.isEmpty) splitUnary(window, inputs)
          else splitPartitions(window, keys, inputs)
        case aggregate: Aggregate =>
          splitPartitions(aggregate, aggregate.groupingExpressions, inputs)
        case set: SetOperation =>
          changedSetKeys(set, inputs).flatMap(lookupKeys).map {
            keys =>
              def restrict(affected: Boolean): LogicalPlan =
                set.withNewChildren(
                  set.children.map(child => restrictToKeys(child, child.output, keys, affected)))
              new AffectedRows(restrict(affected = true), restrict(affected = false))
          }
        case join: Join =>
          notInKeys(join) match {
            case Some((left, right)) => splitNotIn(join, left, right, inputs)
            case None => splitJoin(join, inputs)
          }
        case _ => throw new IllegalArgumentException("Expected an incremental query input.")
      }

    private def splitNotIn(
        join: Join,
        leftKey: AttributeReference,
        rightKey: AttributeReference,
        inputs: Seq[Input]): Option[AffectedRows] = {
      val rightChanged = hasChangedInput(join.right, inputs)
      val leftChanged = hasChangedInput(join.left, inputs)
      if (!rightChanged && !leftChanged) return None

      def state(before: Boolean): NotInRight = {
        val right = replay(join.right, inputs, before)
        if (hasNullKey(right, rightKey)) NullRight
        else if (hasRows(right)) NonNullRight
        else EmptyRight
      }
      val after = state(before = false)
      val before = if (rightChanged) state(before = true) else after
      val versioned = versionNotIn(join, leftKey, rightKey, before, after)

      def nullFreeJoin: Join = nullFreeNotIn(join, leftKey, rightKey)

      if (before != after) {
        if (before != NullRight && after != NullRight) {
          return splitNotInEmptyTransition(join, leftKey, rightKey, inputs, before, after)
        }
        // A first or last right NULL can change the entire predicate result.
        Some(new AffectedRows(versioned, LocalRelation(join.output)))
      } else {
        after match {
          case NullRight => None
          case EmptyRight => splitAffected(join.left, inputs)
          case NonNullRight if leftChanged => splitJoin(nullFreeJoin, inputs)
          case NonNullRight =>
            // A right key affects membership only when its first or last copy changes.
            rightMembershipChanges(join.right, rightKey, inputs).map {
              keys => scopeJoin(nullFreeJoin, Seq(leftKey), Seq(rightKey), keys)
            }
        }
      }
    }

    private def nullFreeNotIn(
        join: Join,
        leftKey: AttributeReference,
        rightKey: AttributeReference): Join =
      join.copy(
        left = Filter(IsNotNull(leftKey), join.left),
        condition = Some(EqualTo(leftKey, rightKey)))

    private def versionNotIn(
        join: Join,
        leftKey: AttributeReference,
        rightKey: AttributeReference,
        before: NotInRight,
        after: NotInRight): Join = {
      def replacement(state: NotInRight): LogicalPlan = state match {
        case EmptyRight => Project(join.output, join.left)
        case NullRight => LocalRelation(join.output)
        case NonNullRight => nullFreeNotIn(join, leftKey, rightKey)
      }
      notInReplacements(join) = (replacement(before), replacement(after))
      join
    }

    private def splitNotInEmptyTransition(
        join: Join,
        leftKey: AttributeReference,
        rightKey: AttributeReference,
        inputs: Seq[Input],
        before: NotInRight,
        after: NotInRight): Option[AffectedRows] = {
      val left = Seq(leftKey)
      val right = Seq(rightKey)
      val changed = changedJoinKeys(join, left, right, inputs)
      def wholeResult: Option[AffectedRows] =
        Some(new AffectedRows(join, LocalRelation(join.output)))
      if (changed.isEmpty) return wholeResult
      // NULL left keys qualify exactly when the right result is empty.
      val nullKey = if (leftKey.nullable) {
        Seq(LocalRelation(Seq(leftKey.newInstance()), Seq(CatalystRow.fromSeq(Seq(null)))))
      } else Nil
      lookupKeys(Distinct(union(changed ++ nullKey)))
        .map {
          keys =>
            def restrict(affected: Boolean): Join = {
              val scoped = join.copy(
                left = restrictToKeys(join.left, left, keys, affected),
                right = restrictToKeys(join.right, right, keys, affected))
              versionNotIn(scoped, leftKey, rightKey, before, after)
            }
            new AffectedRows(restrict(affected = true), restrict(affected = false))
        }
        .orElse(wholeResult)
    }

    private def rightMembershipChanges(
        right: LogicalPlan,
        key: AttributeReference,
        inputs: Seq[Input]): Option[KeyLookup] =
      splitAffected(right, inputs).flatMap {
        rows =>
          membershipDelta(rows, Seq(key), Nil, inputs)
            .flatMap(delta => lookupKeys(Project(delta.output.dropRight(1), delta)))
      }

    private def membershipDelta(
        rows: AffectedRows,
        keys: Seq[AttributeReference],
        nonNull: Seq[AttributeReference],
        inputs: Seq[Input]): Option[LogicalPlan] = {
      def keyRows(plan: LogicalPlan): LogicalPlan = {
        val eligible = conjunction(nonNull.map(IsNotNull(_))).map(Filter(_, plan)).getOrElse(plan)
        Project(keys.map(key => Alias(key, key.name)()), eligible)
      }
      SparkQueryDistinctChanges.plan(
        spark,
        replay(keyRows(rows.changed), inputs, before = true),
        replay(keyRows(rows.changed), inputs, before = false),
        (candidates, localRows) =>
          pinSurvivors(keyRows(rows.remaining), inputs, candidates, localRows)
      )
    }

    private def hasChangedInput(plan: LogicalPlan, inputs: Seq[Input]): Boolean = plan.exists {
      case relation: DataSourceV2Relation => inputs(indexes(relation)).hasChanges()
      case _ => false
    }

    // Ordinary SQL equality does not match a tuple with a NULL in this component.
    private def nonNullJoinKeys(join: Join, side: LogicalPlan): Seq[AttributeReference] =
      joinEqualities(join, allowResidual = true).collect {
        case JoinEquality(left, right, false) => if (side eq join.left) left else right
      }.distinct

    private def splitJoin(join: Join, inputs: Seq[Input]): Option[AffectedRows] = {
      val (leftKeys, rightKeys) =
        joinEqualities(join, allowResidual = true).map(key => key.left -> key.right).distinct.unzip
      join.joinType match {
        case Inner =>
          innerJoinChanges(join, leftKeys, rightKeys, inputs)
        case LeftOuter | LeftSemi | LeftAnti if !hasChangedInput(join.right, inputs) =>
          preservedJoinChanges(join, leftKeys, rightKeys, inputs, fromLeft = true)
        case RightOuter if !hasChangedInput(join.left, inputs) =>
          preservedJoinChanges(join, leftKeys, rightKeys, inputs, fromLeft = false)
        case LeftSemi | LeftAnti
            if joinKeys(join).nonEmpty && !hasChangedInput(join.left, inputs) =>
          splitAffected(join.right, inputs).flatMap {
            rows =>
              membershipDelta(rows, rightKeys, nonNullJoinKeys(join, join.right), inputs)
                .flatMap(delta => lookupKeys(Project(delta.output.dropRight(1), delta)))
                .map(keys => scopeJoin(join, leftKeys, rightKeys, keys))
          }
        case _ =>
          val changed = changedJoinKeys(join, leftKeys, rightKeys, inputs)
          if (changed.isEmpty) None
          else
            lookupKeys(Distinct(union(changed))).map(
              keys => scopeJoin(join, leftKeys, rightKeys, keys))
      }
    }

    private def changedKeyLookup(
        rows: LogicalPlan,
        keys: Seq[AttributeReference],
        inputs: Seq[Input]): Option[KeyLookup] =
      lookupKeys(
        Distinct(atBothSnapshots(Project(keys.map(key => Alias(key, key.name)()), rows), inputs)))

    private def innerJoinChanges(
        join: Join,
        leftKeys: Seq[AttributeReference],
        rightKeys: Seq[AttributeReference],
        inputs: Seq[Input]): Option[AffectedRows] = {
      val left = splitAffected(join.left, inputs)
      val right = splitAffected(join.right, inputs)
      lazy val remainingLeft = left.map(_.remaining).getOrElse(join.left)
      val changed = left.toSeq.flatMap {
        rows =>
          changedKeyLookup(rows.changed, leftKeys, inputs).map {
            lookup =>
              join.copy(
                left = rows.changed,
                right = restrictJoinPeer(join.right, rightKeys, lookup))
          }
      } ++ right.toSeq.flatMap {
        rows =>
          changedKeyLookup(rows.changed, rightKeys, inputs).map {
            lookup =>
              join.copy(
                left = restrictJoinPeer(remainingLeft, leftKeys, lookup),
                right = rows.changed)
          }
      }
      // The second branch uses only unchanged left rows, so each pair has one owner.
      if (changed.isEmpty) None
      else
        Some(
          new AffectedRows(
            union(changed),
            join.copy(left = remainingLeft, right = right.map(_.remaining).getOrElse(join.right))))
    }

    private def preservedJoinChanges(
        join: Join,
        leftKeys: Seq[AttributeReference],
        rightKeys: Seq[AttributeReference],
        inputs: Seq[Input],
        fromLeft: Boolean): Option[AffectedRows] = {
      val (side, peer, keys, peerKeys) =
        if (fromLeft) (join.left, join.right, leftKeys, rightKeys)
        else (join.right, join.left, rightKeys, leftKeys)
      splitAffected(side, inputs).flatMap {
        rows =>
          changedKeyLookup(rows.changed, keys, inputs).map {
            lookup =>
              def pair(input: LogicalPlan, other: LogicalPlan): Join =
                if (fromLeft) join.copy(left = input, right = other)
                else join.copy(left = other, right = input)
              new AffectedRows(
                pair(rows.changed, restrictJoinPeer(peer, peerKeys, lookup)),
                pair(rows.remaining, peer))
          }
      }
    }

    private def fullOuterStrategy(original: LogicalPlan): Option[Strategy] = original match {
      case PhysicalOperation(_, _, join: Join)
          if join.joinType == FullOuter && joinKeys(join).nonEmpty && canFindChanges(join) &&
            join.children.forall(_.isInstanceOf[DataSourceV2Relation]) =>
        Some(new Strategy {
          override def write(inputs: Seq[Input], sink: Target): Unit = {
            fullOuterChanges(join, inputs).foreach {
              case (before, after) =>
                def replace(input: LogicalPlan): LogicalPlan =
                  original.transformDown { case node if node eq join => input }
                SparkMaterializedRowChanges.stage(spark, replace(before), replace(after), sink)
            }
          }
        })
      case _ => None
    }

    private def fullOuterChanges(
        join: Join,
        inputs: Seq[Input]): Option[(LogicalPlan, LogicalPlan)] = {
      val (leftKeys, rightKeys) = joinKeys(join).unzip
      val left = splitAffected(join.left, inputs)
      val right = splitAffected(join.right, inputs)
      if (left.isEmpty && right.isEmpty) return None
      lazy val stableLeft = left.map(_.remaining).getOrElse(join.left)
      lazy val stableRight = right.map(_.remaining).getOrElse(join.right)

      def pad(input: LogicalPlan): LogicalPlan = Project(
        join.output.map {
          column =>
            if (input.outputSet.contains(column)) column
            else
              Alias(Literal.create(null, column.dataType), column.name)(
                exprId = column.exprId,
                qualifier = column.qualifier)
        },
        input
      )

      val changedLeft = left.toSeq.flatMap {
        rows =>
          changedKeyLookup(rows.changed, leftKeys, inputs).map {
            lookup =>
              join.copy(
                left = rows.changed,
                right = restrictJoinPeer(join.right, rightKeys, lookup),
                joinType = LeftOuter)
          }
      }
      val changedRight = right.toSeq.flatMap {
        rows =>
          changedKeyLookup(rows.changed, rightKeys, inputs).toSeq.flatMap {
            lookup =>
              val peer = restrictJoinPeer(join.left, leftKeys, lookup)
              if (left.isEmpty)
                Seq(join.copy(left = peer, right = rows.changed, joinType = RightOuter))
              else {
                val matched = join.copy(
                  left = restrictJoinPeer(stableLeft, leftKeys, lookup),
                  right = rows.changed,
                  joinType = Inner)
                val unmatched = Join(rows.changed, peer, LeftAnti, join.condition, JoinHint.NONE)
                Seq(matched, pad(unmatched))
              }
          }
      }

      def boundaries(
          stable: => LogicalPlan,
          stableKeys: Seq[AttributeReference],
          peer: LogicalPlan,
          peerKeys: Seq[AttributeReference],
          changes: Option[AffectedRows]): Seq[(Boolean, LogicalPlan)] =
        changes
          .flatMap(membershipDelta(_, peerKeys, nonNullJoinKeys(join, peer), inputs))
          .toSeq
          .flatMap {
            delta =>
              val measured = cache(delta)
              Seq(true, false).flatMap {
                before =>
                  // A first match removes a padded row. Losing the last match adds one.
                  val direction = if (before) 1L else -1L
                  val selected = Filter(EqualTo(measured.output.last, Literal(direction)), measured)
                  lookupKeys(Project(selected.output.dropRight(1), selected)).map {
                    lookup =>
                      before -> pad(
                        pin(restrictJoinPeer(stable, stableKeys, lookup), inputs, before = false))
                  }
              }
          }

      val padded = boundaries(stableLeft, leftKeys, join.right, rightKeys, right) ++
        boundaries(stableRight, rightKeys, join.left, leftKeys, left)
      def output(before: Boolean): LogicalPlan = {
        val branches = (changedLeft ++ changedRight).map(pin(_, inputs, before)) ++
          padded.collect { case (previous, plan) if previous == before => plan }
        if (branches.isEmpty) LocalRelation(join.output) else union(branches)
      }
      Some(output(before = true) -> output(before = false))
    }

    private def changedJoinKeys(
        join: Join,
        leftKeys: Seq[AttributeReference],
        rightKeys: Seq[AttributeReference],
        inputs: Seq[Input]): Seq[LogicalPlan] = {
      val leftKeepsNull = join.joinType == LeftOuter || join.joinType == LeftAnti ||
        join.joinType == FullOuter
      val rightKeepsNull = join.joinType == RightOuter || join.joinType == FullOuter
      val changed =
        Seq((join.left, leftKeys, leftKeepsNull), (join.right, rightKeys, rightKeepsNull))
          .flatMap {
            case (side, keys, keepsNull) =>
              affectedPlan(side, inputs).map {
                rows =>
                  val eligible = if (!keepsNull && notInKeys(join).isEmpty) {
                    conjunction(nonNullJoinKeys(join, side).map(IsNotNull(_)))
                      .map(Filter(_, rows))
                      .getOrElse(rows)
                  } else rows
                  Project(keys.map(key => Alias(key, key.name)()), eligible)
              }
          }
      if (changed.isEmpty) Nil else Seq(atBothSnapshots(union(changed), inputs))
    }

    private def scopeJoin(
        join: Join,
        leftKeys: Seq[AttributeReference],
        rightKeys: Seq[AttributeReference],
        keys: KeyLookup): AffectedRows = {
      def restrict(affected: Boolean): Join = join.copy(
        left =
          if (affected) restrictJoinPeer(join.left, leftKeys, keys)
          else restrictToKeys(join.left, leftKeys, keys, affected = false),
        right =
          if (affected) restrictJoinPeer(join.right, rightKeys, keys)
          else restrictToKeys(join.right, rightKeys, keys, affected = false)
      )
      new AffectedRows(restrict(affected = true), restrict(affected = false))
    }

    private def restrictJoinPeer(
        child: LogicalPlan,
        columns: Seq[AttributeReference],
        keys: KeyLookup): LogicalPlan = {
      // A mixed key can still yield a small file predicate over its fixed-width columns.
      val positions = keys.plan.output.zipWithIndex.collect {
        case (key, index) if canPushKeyFilter(key) => index
      }
      val pruningRows =
        if (
          keys.localRows.isEmpty && positions.nonEmpty &&
          positions.size < keys.plan.output.size
        ) {
          val projected = Distinct(Project(positions.map(keys.plan.output), keys.plan))
          compactSample(spark, projected, MaxLocalKeys + 1)
            .filter(_.length <= MaxLocalKeys)
            .map(_.toSeq)
        } else None

      val filter = pruningRows.flatMap(localKeyFilter(positions.map(columns), _))
      restrictToKeys(filter.map(Filter(_, child)).getOrElse(child), columns, keys, affected = true)
    }

    private def union(branches: Seq[LogicalPlan]): LogicalPlan =
      if (branches.size == 1) branches.head else Union(branches)

    private def changedSetKeys(set: SetOperation, inputs: Seq[Input]): Option[LogicalPlan] = {
      val tagged = set.children.zipWithIndex.flatMap {
        case (child, index) =>
          affectedPlan(child, inputs).toSeq.flatMap {
            changed =>
              Seq(-1L, 1L).map {
                direction =>
                  val pinned = replay(changed, inputs, before = direction < 0L)
                  val (left, right) = if (index == 0) (direction, 0L) else (0L, direction)
                  val leftDelta = Alias(Literal(left), "left_delta")()
                  val rightDelta = Alias(Literal(right), "right_delta")()
                  Project(pinned.output ++ Seq(leftDelta, rightDelta), pinned)
              }
          }
      }
      if (tagged.isEmpty) return None
      val changes = union(tagged)
      val fields = changes.output.dropRight(2)
      val counts = changes.output.takeRight(2).map {
        delta => Alias(Sum(delta).toAggregateExpression(), delta.name)()
      }
      // A rewrite can touch a range without changing its copy counts. Cancel within each
      // operand, since an identical tuple can move from one operand to the other.
      val changed = Or(
        Not(EqualTo(counts.head.toAttribute, Literal(0L))),
        Not(EqualTo(counts.last.toAttribute, Literal(0L))))
      Some(Project(fields, Filter(changed, Aggregate(fields, fields ++ counts, changes))))
    }

    private def lookupKeys(keys: LogicalPlan): Option[KeyLookup] = {
      val sample = compactSample(spark, keys, MaxLocalKeys + 1)
      if (sample.fold(!hasRows(keys))(_.isEmpty)) return None
      val localRows = sample.filter(_.length <= MaxLocalKeys).map(_.toSeq)
      Some(localRows.fold(distributedLookup(keys)) {
        rows =>
          val local = LocalRelation(keys.output, rows)
          KeyLookup(Project(local.output.map(key => Alias(key, key.name)()), local), Some(rows))
      })
    }

    private def distributedLookup(keys: LogicalPlan): KeyLookup = {
      val lookup = cache(keys)
      KeyLookup(Project(lookup.output.map(key => Alias(key, key.name)()), lookup), None)
    }

    private def restrictToKeys(
        child: LogicalPlan,
        expressions: Seq[Expression],
        keys: KeyLookup,
        affected: Boolean): LogicalPlan = {
      keys.localRows match {
        case Some(rows) if expressions.size == 1 =>
          val key = expressions.head
          val values = rows.iterator.map[Any](_.get(0, key.dataType)).toSet
          return Filter(keyScope(key, values, affected), child)
        case _ =>
      }
      val condition = conjunction(
        expressions.zip(keys.plan.output).map { case (value, key) => EqualNullSafe(value, key) })
      // The join verifies whole tuples even when only part of the filter can be pushed.
      val filter = keys.localRows.filter(_ => affected).flatMap(localKeyFilter(expressions, _))
      val input = filter.map(Filter(_, child)).getOrElse(child)
      val hint = if (keys.localRows.isDefined) JoinHint.NONE else DistributedLookupHint
      Join(input, keys.plan, if (affected) LeftSemi else LeftAnti, condition, hint)
    }

    private def pinSurvivors(
        plan: LogicalPlan,
        inputs: Seq[Input],
        candidates: LogicalPlan,
        localRows: Option[Seq[CatalystRow]]): LogicalPlan = {
      val pinned = pin(plan, inputs, before = false).transformUp {
        // An unchanged NOT IN can reach the survivor scan without probing its right side.
        case join: Join
            if notInKeys(join).exists { case (_, key) => hasNullKey(join.right, key) } =>
          LocalRelation(join.output)
      }
      if (!pinned.containsPattern(WINDOW)) return pinned

      // A candidate filter must not make Spark evaluate a guarded projection earlier.
      val unsafeProjection = pinned.exists {
        case project: Project => !canProbeExpressions(project.projectList)
        case _ => false
      }
      if (unsafeProjection || !optimizerRuleEnabled(spark, PushDownPredicates.ruleName)) {
        return verifyWindowOrder(pinned)
      }

      // Keep per-column predicates separate so Spark can move partition keys through Window.
      val filter = localRows match {
        case Some(rows) => localKeyFilter(pinned.output, rows, matchTuples = false)
        case None =>
          val positions = pinned.output.zipWithIndex.collect {
            case (key, index) if canPushKeyFilter(key) => index
          }
          if (positions.nonEmpty && positions.size < pinned.output.size) {
            val keys = Distinct(Project(positions.map(candidates.output), candidates))
            compactSample(spark, keys, MaxLocalKeys + 1)
              .filter(_.length <= MaxLocalKeys)
              .flatMap(
                rows =>
                  localKeyFilter(positions.map(pinned.output), rows.toSeq, matchTuples = false))
          } else None
      }
      val scoped = filter
        .map(
          condition =>
            pushDownFilters(
              Filter(condition, pinned),
              spark.sessionState.conf.optimizerMaxIterations))
        .getOrElse(pinned)
      verifyWindowOrder(scoped)
    }

    private def hasNullKey(plan: LogicalPlan, key: AttributeReference): Boolean =
      key.nullable && hasRows(Filter(IsNull(key), plan))

    private def hasRows(plan: LogicalPlan): Boolean =
      takeRows(Project(Seq(Alias(Literal(1), "present")()), plan), 1).nonEmpty

    private def takeRows(plan: LogicalPlan, limit: Int): Array[CatalystRow] =
      DataEvolutionMaterializedQueryRefresh.readChangedInputs(
        // Many empty task results can exhaust a small driver budget even for a one-row probe.
        () =>
          PaimonUtils
            .createDataset(spark, Limit(Literal(limit), plan))
            .coalesce(1)
            .queryExecution
            .executedPlan
            .executeTake(limit))

    private def distinctStrategy(original: LogicalPlan): Option[Strategy] = {
      def distinctOperator(plan: LogicalPlan): Option[Distinct] = plan match {
        case distinct: Distinct => Some(distinct)
        case _: Project | _: Filter => distinctOperator(plan.children.head)
        case _ => None
      }
      distinctOperator(original)
        .filter(operator => stableDistinctKeys(operator) && canFindChanges(operator.child))
        .map {
          distinct =>
            new Strategy {
              override def write(inputs: Seq[Input], sink: Target): Unit = {
                splitAffected(distinct.child, inputs).foreach {
                  rows =>
                    val delta = DataEvolutionMaterializedQueryRefresh.readChangedInputs(
                      () =>
                        SparkQueryDistinctChanges.plan(
                          spark,
                          replay(rows.changed, inputs, before = true),
                          replay(rows.changed, inputs, before = false),
                          (candidates, localRows) =>
                            pinSurvivors(rows.remaining, inputs, candidates, localRows)
                        ))
                    delta.foreach {
                      plan =>
                        val signed = cache(plan)
                        def withDirection(direction: Long): LogicalPlan = {
                          val selected =
                            Filter(EqualTo(signed.output.last, Literal(direction)), signed)
                          original.transformDown {
                            case operator if operator eq distinct =>
                              Project(signed.output.dropRight(1), selected)
                          }
                        }
                        SparkMaterializedRowChanges.stage(
                          spark,
                          withDirection(-1L),
                          withDirection(1L),
                          sink)
                    }
                }
              }
            }
        }
    }

    private def atBothSnapshots(plan: LogicalPlan, inputs: Seq[Input]): LogicalPlan =
      Union(Seq(replay(plan, inputs, before = true), replay(plan, inputs, before = false)))

    private def changedPartitionKeys(
        groups: Seq[Expression],
        operator: LogicalPlan,
        inputs: Seq[Input]): Option[KeyLookup] =
      affectedPlan(operator.children.head, inputs).flatMap {
        changed =>
          val measured = operator match {
            case aggregate: Aggregate if canMeasureGroups(aggregate) =>
              for {
                measuredInput <- aggregate.child match {
                  case expand: Expand =>
                    rowPreservingSource(expand.child).map(_ -> expand.projections.size)
                  case child => rowPreservingSource(child).map(_ -> 1)
                }
                (relation, copies) = measuredInput
                version = inputs(indexes(relation))
                if !version.onlyNewRows() &&
                  version.hasAtMostAffectedRows(MaxMeasuredChangeRows / copies)
                plan <- SparkGroupedAggregateRefresh.bindChangedKeys(aggregate)
                if version.allocatedRows() <= plan.maxSourceRows / copies
              } yield plan
            case _ => None
          }
          measured match {
            case Some(grouped) =>
              val delta = grouped.changes(
                pin(changed, inputs, before = true),
                pin(changed, inputs, before = false))
              lookupKeys(Project(grouped.keys(delta), delta))
            case None => partitionKeysForChanges(groups, changed, inputs)
          }
      }

    private def partitionKeysForChanges(
        groups: Seq[Expression],
        changed: LogicalPlan,
        inputs: Seq[Input]): Option[KeyLookup] = {
      val labels = groups.zipWithIndex.map {
        case (group, index) => Alias(group, s"partition_$index")()
      }
      lookupKeys(Distinct(atBothSnapshots(Project(labels, changed), inputs)))
    }

    private def restrictPartition(
        operator: LogicalPlan,
        groups: Seq[Expression],
        keys: KeyLookup,
        affected: Boolean): LogicalPlan = {
      val child = operator.children.head
      val input = (child, keys.localRows) match {
        case (expand: Expand, Some(rows)) if affected => pruneExpand(expand, groups, rows)
        case _ => child
      }
      operator.withNewChildren(Seq(restrictToKeys(input, groups, keys, affected)))
    }

    private def pruneExpand(
        expand: Expand,
        groups: Seq[Expression],
        rows: Seq[CatalystRow]): Expand = {
      val columns = groups.zipWithIndex.flatMap {
        case (attribute: Attribute, position) =>
          val index = expand.output.indexWhere(_.exprId == attribute.exprId)
          if (index >= 0) Some(index -> position) else None
        case _ => None
      }
      val branches = expand.projections.flatMap {
        projection =>
          val constants = columns.collect {
            case (index, position) if projection(index).isInstanceOf[Literal] =>
              position -> projection(index)
          }
          val candidates = rows.filter {
            row =>
              constants.forall {
                case (position, value) =>
                  val key = Literal.create(row.get(position, value.dataType), value.dataType)
                  EqualNullSafe(key, value).eval() == true
              }
          }
          if (candidates.isEmpty) None else Some(projection -> candidates)
      }
      if (branches.isEmpty) return expand
      val scoped = expand.copy(projections = branches.map(_._1))

      def filter(keys: Seq[(Expression, Int)], values: Seq[CatalystRow]): Option[Expression] = {
        val projected = values.map {
          row => CatalystRow.fromSeq(keys.map { case (key, index) => row.get(index, key.dataType) })
        }
        localKeyFilter(keys.map(_._1), projected, matchTuples = false)
      }

      // The join above Expand still matches the complete grouping tuple.
      val common = columns.flatMap {
        case (index, position) =>
          val value = scoped.projections.head(index)
          if (
            value.references.nonEmpty && value.references.subsetOf(expand.child.outputSet) &&
            scoped.projections.forall(_(index).semanticEquals(value))
          ) {
            Some(value -> position)
          } else None
      }
      val predicate = filter(common, rows).orElse {
        if (branches.size.toLong * columns.size * rows.size > MaxKeyPredicateTerms) None
        else {
          val filters = branches.map {
            case (projection, values) =>
              val keys = columns.collect {
                case (index, position) if projection(index).isInstanceOf[Attribute] =>
                  projection(index) -> position
              }
              filter(keys, values)
          }
          if (filters.forall(_.isDefined)) filters.flatten.reduceLeftOption[Expression](Or)
          else None
        }
      }
      predicate
        .map(condition => scoped.copy(child = Filter(condition, expand.child)))
        .getOrElse(scoped)
    }

    private def splitPartitions(
        operator: LogicalPlan,
        groups: Seq[Expression],
        inputs: Seq[Input]): Option[AffectedRows] =
      changedPartitionKeys(groups, operator, inputs).map {
        keys =>
          // Each group or partition can be evaluated independently at either snapshot.
          new AffectedRows(
            restrictPartition(operator, groups, keys, affected = true),
            restrictPartition(operator, groups, keys, affected = false))
      }

  }
}
