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

import org.apache.paimon.data.BinaryRow
import org.apache.paimon.data.serializer.InternalRowSerializer
import org.apache.paimon.spark.data.SparkInternalRow
import org.apache.paimon.table.FileStoreTable
import org.apache.paimon.table.materialized.DataEvolutionMaterializedQueryRefresh
import org.apache.paimon.table.materialized.DataEvolutionMaterializedQueryRefresh.{Input, Source, Target}
import org.apache.paimon.utils.Range

import org.apache.spark.sql.{PaimonUtils, SparkSession}
import org.apache.spark.sql.catalyst.{InternalRow => CatalystRow}
import org.apache.spark.sql.catalyst.expressions.{Alias, And, Ascending, Attribute, AttributeReference, AttributeSet, Coalesce, CumeDist, CurrentRow, DenseRank, EqualNullSafe, EqualTo, ExplodeBase, Expression, FrameLessOffsetWindowFunction, FrameType, GreaterThan, GreaterThanOrEqual, Inline, InSet, IsNotNull, IsNull, JsonTuple, LessThan, LessThanOrEqual, Literal, MetadataAttribute, Multiply, NamedExpression, Not, NthValue, NullsFirst, NullsLast, Or, PercentRank, RangeFrame, Rank, RowFrame, RowNumber, SortOrder, SpecifiedWindowFrame, Stack, UnboundedFollowing, UnboundedPreceding, VirtualColumn, WindowExpression, WindowSpecDefinition}
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, Average, Count, Max, Min, PivotFirst, Sum}
import org.apache.spark.sql.catalyst.planning.PhysicalOperation
import org.apache.spark.sql.catalyst.plans.{Cross, FullOuter, Inner, LeftAnti, LeftOuter, LeftSemi, RightOuter}
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, Distinct, Expand, Filter, Generate, HintInfo, Join, JoinHint, Limit, LocalRelation, LogicalPlan, Offset, Project, SetOperation, SHUFFLE_MERGE, Sort, Union, Window}
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.paimon.shims.SparkShimLoader
import org.apache.spark.sql.types.{BooleanType, ByteType, DateType, DecimalType, DoubleType, FloatType, IntegerType, LongType, ShortType, StringType, StructField, StructType, TimestampNTZType, TimestampType}

import java.util.{HashSet => JHashSet, Set => JSet}

import scala.collection.JavaConverters._
import scala.collection.mutable
import scala.util.control.NonFatal

/** Builds snapshot-pinned Spark plans for multi-row queries. */
private[spark] object SparkMaterializedQueryRefresh {

  private val RowId = "_ROW_ID"
  private val MaxRowRangeDisjunctions = 128
  private val MaxLocalKeys = 128
  private val MaxLocalRows = 128
  private val MaxKeyPredicateTerms = 256
  private val DistributedLookupHint = JoinHint(None, Some(HintInfo(Some(SHUFFLE_MERGE))))

  def bind(spark: SparkSession, query: LogicalPlan): FileStoreTable => Unit = {
    require(
      !query.exists {
        case _: Project | _: Filter | _: Join | _: Aggregate | _: Distinct | _: Expand |
            _: SetOperation | _: Union | _: Window | _: DataSourceV2Relation =>
          false
        case generate: Generate =>
          generate.generator match {
            case _: ExplodeBase | _: Inline | _: JsonTuple | _: Stack => false
            case generator =>
              !generator
                .isInstanceOf[org.apache.spark.sql.catalyst.expressions.variant.VariantExplode]
          }
        case _ => true
      },
      "Query refresh requires a SELECT over Data Evolution tables."
    )
    val relations = query.collect { case relation: DataSourceV2Relation => relation }.distinct
    require(relations.nonEmpty, "Query refresh requires a Data Evolution source.")
    val tables = relations.map {
      relation =>
        val table = relation.table match {
          case SparkTable(table: FileStoreTable) => table
          case _ => throw new IllegalArgumentException("Expected a Data Evolution source.")
        }
        relation -> table
    }.toMap
    val references = AttributeSet(sourceAttributes(query, query.outputSet))
    val declared = AttributeSet(query.flatMap(_.references.toSeq))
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
        require(table.coreOptions().dataEvolutionEnabled(), "Expected a Data Evolution source.")
        val index =
          sourceTables.indexWhere(DataEvolutionMaterializedQueryRefresh.sameSource(_, table))
        if (index >= 0) relation -> index
        else {
          sourceTables += table
          relation -> (sourceTables.size - 1)
        }
    }.toMap
    val sources = sourceTables.zipWithIndex.map {
      case (table, index) =>
        val columns = relations.filter(indexes(_) == index).flatMap(referencedColumns).distinct
        new Source(table, columns.asJava)
    }.toList
    val renderer = new QueryPlans(spark, indexes)
    val strategy = query match {
      case PhysicalOperation(projects, filters, join: Join) =>
        join match {
          case Join(l: DataSourceV2Relation, r: DataSourceV2Relation, _, _, _) =>
            require(indexes(l) != indexes(r), "A materialized JOIN requires two distinct sources.")
          case _ =>
        }
        renderer.joinStrategy(projects, filters, join)
      case _ =>
        renderer
          .scalarStrategy(query)
          .orElse(renderer.groupingTotalStrategy(query))
          .orElse(renderer.groupedAggregateStrategy(query))
          .orElse(renderer.partitionStrategy(query))
          .orElse(renderer.topRankStrategy(query))
          .orElse(renderer.finiteWindowStrategy(query))
          .orElse(renderer.distinctStrategy(query))
          .getOrElse(renderer.rowStrategy(query))
    }
    target =>
      new DataEvolutionMaterializedQueryRefresh(target, sources.asJava)
        .refresh(
          strategy.incremental,
          (inputs, full, sink) => {
            val versions = inputs.asScala.toSeq
            try {
              if (full) {
                val initialized =
                  try strategy.bootstrap(versions, sink)
                  catch {
                    case NonFatal(error) if SparkMaterializedScalar.isEvaluationError(error) =>
                      false
                  }
                if (!initialized) {
                  renderer.stage(renderer.pin(strategy.query, versions, before = false), sink)
                }
              } else {
                try
                  DataEvolutionMaterializedQueryRefresh.readChangedInputs(
                    () => strategy.write(versions, sink))
                catch {
                  case NonFatal(error) if SparkMaterializedScalar.isEvaluationError(error) =>
                    sink.rebuild("Replay could not reproduce Spark expression evaluation.")
                }
              }
            } finally {
              renderer.releaseCachedPlans()
            }
          }
        )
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
        // Conditions, grouping keys and window specs also determine refresh scopes.
        val needed = required ++ plan.references
        plan.children.flatMap(child => sourceAttributes(child, needed))
    }
  }

  private trait Strategy {
    def query: LogicalPlan
    def incremental: Boolean = true
    def bootstrap(inputs: Seq[Input], sink: Target): Boolean = false
    def write(inputs: Seq[Input], sink: Target): Unit
  }

  private case class FullQuery(query: LogicalPlan) extends Strategy {
    override val incremental: Boolean = false
    override def write(inputs: Seq[Input], sink: Target): Unit =
      throw new IllegalStateException("Expected a full query refresh.")
  }

  private[spark] def canPushKeyFilter(expression: Expression): Boolean =
    SparkMaterializedView.supportsFileComparison(expression.dataType)

  private def supportedKey(expression: Expression): Boolean = expression.dataType match {
    case StringType | TimestampType | TimestampNTZType => true
    case _ => canPushKeyFilter(expression)
  }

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
      rows: Seq[CatalystRow]): Option[Expression] = {
    val columns = expressions.zipWithIndex.filter { case (column, _) => canPushKeyFilter(column) }
    if (columns.size > 1 && rows.size <= MaxKeyPredicateTerms / columns.size) {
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

  private case class AffectedRows(changed: LogicalPlan, remaining: LogicalPlan)

  private case class KeyLookup(plan: LogicalPlan, localRows: Option[Seq[CatalystRow]])

  private case class FullOuterInput(
      rows: AffectedRows,
      lookup: Option[KeyLookup],
      membership: Option[LogicalPlan],
      keysAtBothSnapshots: Set[CatalystRow])

  private case class JoinKey(
      leftKey: AttributeReference,
      rightKey: AttributeReference,
      includeNull: Boolean)

  private class QueryPlans(spark: SparkSession, indexes: Map[DataSourceV2Relation, Int]) {

    private val cachedPlanReleases = mutable.ArrayBuffer.empty[() => Unit]
    private val nullAwareReplacements = mutable.Map.empty[(Join, Boolean), LogicalPlan]

    def releaseCachedPlans(): Unit = {
      try {
        cachedPlanReleases.reverseIterator.foreach(_())
      } finally {
        cachedPlanReleases.clear()
        nullAwareReplacements.clear()
      }
    }

    private def cache(plan: LogicalPlan): LogicalPlan = {
      val (data, release) = DataEvolutionMaterializedQueryRefresh.readChangedInputs(
        () => SparkShimLoader.shim.classicApi.createDiskCachedDataset(spark, plan))
      cachedPlanReleases += release
      data.queryExecution.analyzed
    }

    private def input(relation: DataSourceV2Relation, inputs: Seq[Input]): Input = {
      // Adding row ID metadata retains the resolved physical attributes of the original relation.
      val index = indexes.getOrElse(
        relation,
        indexes.collectFirst {
          case (original, index)
              if original.table == relation.table &&
                original.output.forall(relation.outputSet.contains) =>
            index
        }.get)
      inputs(index)
    }

    def pin(plan: LogicalPlan, inputs: Seq[Input], before: Boolean): LogicalPlan =
      plan.transformDown {
        case join: Join if nullAwareReplacements.contains(join -> before) =>
          nullAwareReplacements(join -> before)
        case relation: DataSourceV2Relation =>
          val version = input(relation, inputs)
          val table = if (before) version.before() else version.after()
          if (table == null) {
            LocalRelation(relation.output)
          } else {
            SparkMaterializedQuery.pinnedRelation(relation, table)
          }
      }

    def stage(plan: LogicalPlan, sink: Target): Unit = {
      val output = SparkTypeUtils.fromPaimonRowType(sink.writeTable().rowType())
      val execution = new SparkMaterializedQuery(spark, output)
      sink.addFiles(execution.write(sink.writeTable(), PaimonUtils.createDataset(spark, plan)))
    }

    private def asScan(plan: LogicalPlan): LogicalPlan = {
      val relation = plan.asInstanceOf[DataSourceV2Relation]
      relation.withMetadataColumns()
    }

    private def rowId(plan: LogicalPlan): Attribute =
      plan.output.find(_.name == RowId).getOrElse {
        throw new IllegalArgumentException("Expected a row-tracking source.")
      }

    private def orientKeys(
        join: Join,
        a: AttributeReference,
        b: AttributeReference,
        includeNull: Boolean): Option[JoinKey] = {
      val (left, right) = if (join.left.outputSet.contains(a)) (a, b) else (b, a)
      if (
        join.left.outputSet.contains(left) && join.right.outputSet.contains(right) &&
        left.dataType == right.dataType && supportedKey(left)
      ) {
        Some(JoinKey(left, right, includeNull))
      } else {
        None
      }
    }

    private def nullAwareAntiKeys(join: Join): Option[JoinKey] = {
      if (join.joinType != LeftAnti) return None
      join.condition
        .collect {
          case Or(equal: EqualTo, IsNull(test)) if test.semanticEquals(equal) => equal
          case Or(IsNull(test), equal: EqualTo) if test.semanticEquals(equal) => equal
        }
        .flatMap {
          case EqualTo(a: AttributeReference, b: AttributeReference) =>
            orientKeys(join, a, b, includeNull = true)
          case _ => None
        }
    }

    private def equalityConjuncts(join: Join): Seq[Option[JoinKey]] = {
      def equalities(expression: Expression): Seq[Option[JoinKey]] = expression match {
        case And(left, right) => equalities(left) ++ equalities(right)
        case EqualTo(left: AttributeReference, right: AttributeReference) =>
          Seq(orientKeys(join, left, right, includeNull = false))
        case EqualNullSafe(left: AttributeReference, right: AttributeReference) =>
          Seq(orientKeys(join, left, right, includeNull = true))
        case _ => Seq(None)
      }
      join.condition.toSeq.flatMap(equalities)
    }

    private def joinKeys(join: Join): Seq[JoinKey] =
      join.joinType match {
        case Inner | LeftOuter | RightOuter | FullOuter | LeftSemi | LeftAnti =>
          equalityConjuncts(join).flatten
            .map(key => if (join.joinType == Inner) key else key.copy(includeNull = true))
            .distinct
        case _ => Seq.empty
      }

    private def sparkKeys(
        relation: DataSourceV2Relation,
        key: AttributeReference,
        values: JSet[BinaryRow]): Set[Any] = {
      val reader = SparkInternalRow.create(
        relation.table.asInstanceOf[SparkTable].getTable.rowType().project(key.name))
      values.asScala.iterator.map(row => reader.replace(row).get(0, key.dataType)).toSet
    }

    private def keyScope(key: Expression, values: Set[Any], affected: Boolean): Expression = {
      val inside = keyFilter(key, values)
      if (affected) inside else Not(Coalesce(Seq(inside, Literal(false))))
    }

    private def joinKeyProjection(
        plan: LogicalPlan,
        columns: Seq[AttributeReference],
        keys: Seq[JoinKey]): LogicalPlan = {
      val required = conjunction(columns.zip(keys).collect {
        case (column, key) if !key.includeNull => IsNotNull(column)
      })
      val projected = columns.map(column => Alias(column, column.name)())
      Project(projected, required.map(Filter(_, plan)).getOrElse(plan))
    }

    private def localJoinKeys(
        relation: DataSourceV2Relation,
        column: AttributeReference,
        includeNull: Boolean,
        inputs: Seq[Input]): Option[Set[Any]] = {
      val values = input(relation, inputs).affectedKeys(column.name, includeNull, MaxLocalKeys)
      if (values.isPresent) Some(sparkKeys(relation, column, values.get())) else None
    }

    private def affectedJoinTuples(
        join: Join,
        keys: Seq[JoinKey],
        inputs: Seq[Input],
        collectLocal: Boolean = true): Option[KeyLookup] = {
      val sides = Seq(join.left -> keys.map(_.leftKey), join.right -> keys.map(_.rightKey))
      val changed = sides.flatMap {
        case (side, columns) => affectedPlan(side, inputs).map(joinKeyProjection(_, columns, keys))
      }
      if (changed.isEmpty) None
      else {
        val tuples = Distinct(atBothSnapshots(union(changed), inputs))
        if (collectLocal) lookupKeys(tuples) else Some(distributedLookup(tuples))
      }
    }

    private def affectedJoinKeys(
        join: Join,
        keys: Seq[JoinKey],
        inputs: Seq[Input]): Option[KeyLookup] = {
      if (
        (join.joinType == LeftSemi || join.joinType == LeftAnti) &&
        !hasChangedInput(join.left, inputs) && canReplayRows(join.right)
      ) {
        val equalities = equalityConjuncts(join)
        if (equalities.nonEmpty && equalities.forall(_.isDefined)) {
          return rightMembershipChanges(join.right, keys, equalities.flatten, inputs)
        }
      }
      (keys, join.left, join.right) match {
        case (Seq(key), left: DataSourceV2Relation, right: DataSourceV2Relation)
            if canPushKeyFilter(key.leftKey) =>
          val sample = for {
            a <- localJoinKeys(left, key.leftKey, key.includeNull, inputs)
            b <- localJoinKeys(right, key.rightKey, key.includeNull, inputs)
            combined = a ++ b
            if combined.size <= MaxLocalKeys
          } yield combined
          sample match {
            case Some(values) if values.isEmpty => None
            case Some(values) => Some(localKeyLookup(key.leftKey, values))
            case None => affectedJoinTuples(join, keys, inputs, collectLocal = false)
          }
        case _ => affectedJoinTuples(join, keys, inputs)
      }
    }

    private def rightMembershipChanges(
        right: LogicalPlan,
        keys: Seq[JoinKey],
        equalities: Seq[JoinKey],
        inputs: Seq[Input]): Option[KeyLookup] =
      splitAffected(right, inputs)
        .flatMap(
          rows =>
            joinMembershipChanges(
              rows,
              keys.map(_.rightKey),
              equalities.filterNot(_.includeNull).map(_.rightKey),
              inputs))
        .flatMap(delta => lookupKeys(Project(delta.output.dropRight(1), delta)))

    private def joinMembershipChanges(
        rows: AffectedRows,
        keys: Seq[AttributeReference],
        required: Seq[AttributeReference],
        inputs: Seq[Input]): Option[LogicalPlan] = {
      // Ordinary equality cannot match a NULL component, even beside a null-safe equality.
      val nonNull = conjunction(required.map(IsNotNull))
      def keyProjection(plan: LogicalPlan, before: Boolean): LogicalPlan = {
        val pinned = pin(plan, inputs, before)
        val columns = keys.map(key => Alias(key, key.name)())
        Project(columns, nonNull.map(Filter(_, pinned)).getOrElse(pinned))
      }
      DataEvolutionMaterializedQueryRefresh.readChangedInputs(
        () =>
          SparkQueryDistinctChanges.plan(
            spark,
            keyProjection(rows.changed, before = true),
            keyProjection(rows.changed, before = false),
            keyProjection(rows.remaining, before = false)))
    }

    private def restrictJoinTuples(
        join: Join,
        keys: Seq[JoinKey],
        tuples: KeyLookup,
        affected: Boolean): Join =
      join.copy(
        left = restrictToKeys(join.left, keys.map(_.leftKey), tuples, affected),
        right = restrictToKeys(join.right, keys.map(_.rightKey), tuples, affected))

    def joinStrategy(
        projects: Seq[NamedExpression],
        filters: Seq[Expression],
        join: Join): Strategy = {
      val keys = joinKeys(join)
      require(
        keys.nonEmpty || join.joinType == Inner || join.joinType == Cross ||
          nullAwareAntiKeys(join).nonEmpty,
        "A materialized outer or existence JOIN requires equality on physical columns."
      )
      val resultKeys = keys.map {
        key =>
          def output(attribute: Attribute): Attribute =
            join.output.find(_.exprId == attribute.exprId).get
          join.joinType match {
            case RightOuter => output(key.rightKey)
            case FullOuter => Coalesce(Seq(output(key.leftKey), output(key.rightKey)))
            case _ => output(key.leftKey)
          }
      }
      val targetKeys = resultKeys.flatMap {
        expression =>
          projects.find(named => projectedValue(named).semanticEquals(expression)).map(_.name)
      }
      val where = conjunction(filters)
      def project(results: LogicalPlan): LogicalPlan =
        Project(projects, where.map(Filter(_, results)).getOrElse(results))
      val full = project(join)
      val replaceByKey =
        keys.nonEmpty && targetKeys.distinct.size == keys.size && canFindChanges(join)
      val fallback = if (replaceByKey) {
        new Strategy {
          override val query: LogicalPlan = full
          override def write(inputs: Seq[Input], sink: Target): Unit = {
            affectedJoinKeys(join, keys, inputs).foreach {
              tuples =>
                val query = project(restrictJoinTuples(join, keys, tuples, affected = true))
                tuples.localRows match {
                  case Some(rows) =>
                    stage(replay(query, inputs, before = false), sink)
                    deleteKeys(sink, targetKeys, rows.iterator)
                  case None => stageDifference(query, inputs, sink)
                }
            }
          }
        }
      } else {
        rowStrategy(full)
      }

      val direct = join.children.forall(_.isInstanceOf[DataSourceV2Relation])
      if (direct && join.joinType == FullOuter) {
        val equalities = equalityConjuncts(join)
        if (equalities.nonEmpty && equalities.forall(_.isDefined)) {
          val bindings = equalities.flatten.distinct
          return new Strategy {
            override val query: LogicalPlan = full

            override def write(inputs: Seq[Input], sink: Target): Unit = {
              fullOuterJoinChanges(join, bindings, inputs).foreach {
                case (before, after) =>
                  SparkMaterializedRowChanges.stage(spark, project(before), project(after), sink)
              }
            }
          }
        }
      }
      val canScopeRows = join.joinType == Inner || (keys.nonEmpty && join.joinType != FullOuter)
      if (!direct || !canScopeRows) {
        fallback
      } else {
        new Strategy {
          override val query: LogicalPlan = full

          override def write(inputs: Seq[Input], sink: Target): Unit = {
            val onlyNewRows = inputs.forall(_.onlyNewRows())
            val scoped = join.joinType == Inner || changedPreservedSide(join, inputs).nonEmpty
            if (scoped) {
              affectedPlan(full, inputs).foreach {
                plan =>
                  if (onlyNewRows) stage(replay(plan, inputs, before = false), sink)
                  else stageDifference(plan, inputs, sink)
              }
            } else fallback.write(inputs, sink)
          }
        }
      }
    }

    def rowStrategy(original: LogicalPlan): Strategy = {
      if (!canFindChanges(original)) {
        FullQuery(original)
      } else {
        new Strategy {
          override val query: LogicalPlan = original

          override def write(inputs: Seq[Input], sink: Target): Unit = {
            affectedPlan(original, inputs).foreach {
              plan =>
                if (nullAwareEmptyResult(original, before = false)) {
                  sink.clear()
                } else if (nullAwareEmptyResult(original, before = true)) {
                  stage(replay(plan, inputs, before = false), sink)
                } else {
                  stageDifference(plan, inputs, sink)
                }
            }
          }
        }
      }
    }

    private def nullAwareEmptyResult(plan: LogicalPlan, before: Boolean): Boolean = plan match {
      case _: Project | _: Filter => nullAwareEmptyResult(plan.children.head, before)
      case join: Join =>
        nullAwareReplacements.get(join -> before).exists {
          case empty: LocalRelation => empty.data.isEmpty
          case _ => false
        }
      case _ => false
    }

    private def stageDifference(plan: LogicalPlan, inputs: Seq[Input], sink: Target): Unit = {
      SparkMaterializedRowChanges.stage(
        spark,
        replay(plan, inputs, before = true),
        replay(plan, inputs, before = false),
        sink)
    }

    private def replay(plan: LogicalPlan, inputs: Seq[Input], before: Boolean): LogicalPlan = {
      val pinned = pin(plan, inputs, before)
      checkWindowReplay(pinned)
      pinned
    }

    private def checkWindowReplay(plan: LogicalPlan): Unit = {
      plan
        .collect {
          case window: Window if window.partitionSpec.nonEmpty && !peerStable(window) => window
        }
        .distinct
        .foreach {
          window =>
            val keys = (window.partitionSpec ++ window.orderSpec.map(_.child)).map {
              key => Alias(key, "window_key")()
            }
            val input = Project(keys, window.child)
            val count = Alias(Count(Seq(Literal(1))).toAggregateExpression(), "peers")()
            val grouped = Aggregate(input.output, input.output :+ count, input)
            if (hasRows(Filter(GreaterThan(count.toAttribute, Literal(1L)), grouped))) {
              DataEvolutionMaterializedQueryRefresh.rebuild(
                "A replayed window has tied order keys.")
            }
        }
    }

    private def peerStable(window: Window): Boolean =
      window.windowExpressions.map(projectedValue).forall {
        case WindowExpression(_: Rank | _: DenseRank | _: PercentRank | _: CumeDist, _) => true
        case WindowExpression(function, WindowSpecDefinition(_, _, frame: SpecifiedWindowFrame)) =>
          frame.frameType match {
            case RangeFrame => peerWindowFunction(function)
            case RowFrame =>
              (currentRowBound(frame.lower) && currentRowBound(frame.upper) &&
                rowLocalWindowFunction(function)) ||
              (frame.lower == UnboundedPreceding && frame.upper == UnboundedFollowing &&
                peerWindowFunction(function))
          }
        case _ => false
      }

    private def union(branches: Seq[LogicalPlan]): LogicalPlan =
      if (branches.size == 1) branches.head else Union(branches)

    private def projectedValue(expression: NamedExpression): Expression = expression match {
      case alias: Alias => alias.child
      case value => value
    }

    private def canFindChanges(plan: LogicalPlan): Boolean = plan match {
      case _: DataSourceV2Relation => true
      case _: Project | _: Filter | _: Expand | _: Generate | _: Union =>
        plan.children.forall(canFindChanges)
      case distinct: Distinct => canSplitPartitions(distinct.output, distinct.child)
      case aggregate: Aggregate =>
        replayLimit(aggregate) > 0 && canSplitPartitions(
          aggregate.groupingExpressions,
          aggregate.child)
      case window: Window =>
        windowRefreshKeys(window).exists(
          keys => keys.forall(supportedKey) && canFindChanges(window.child))
      case set: SetOperation =>
        set.output.forall(supportedKey) && set.children.forall(canFindChanges)
      case join: Join =>
        (join.joinType == Inner || join.joinType == Cross || joinKeys(join).nonEmpty ||
          nullAwareAntiKeys(join).nonEmpty) &&
        join.children.forall(canFindChanges)
      case _ => false
    }

    private def affectedPlan(plan: LogicalPlan, inputs: Seq[Input]): Option[LogicalPlan] =
      splitAffected(plan, inputs).map(_.changed)

    private def canSplitPartitions(groups: Seq[Expression], child: LogicalPlan): Boolean =
      groups.nonEmpty && groups.forall(supportedKey) && canFindChanges(child)

    private def replayLimit(aggregate: Aggregate): Long =
      aggregate.aggregateExpressions
        .flatMap(_.collect {
          case call: AggregateExpression =>
            call.aggregateFunction match {
              // Spark's PIVOT emits one input per pivot value from an inner grouped plan.
              case _: PivotFirst if aggregate.child.isInstanceOf[Aggregate] => Long.MaxValue
              case min: Min if supportedKey(min.child) => Long.MaxValue
              case max: Max if supportedKey(max.child) => Long.MaxValue
              case _: Count | _: Sum | _: Average | _: Min | _: Max =>
                SparkMaterializedView.groupReplayRows(call.aggregateFunction)
              case _ => 0L
            }
        })
        .foldLeft(Long.MaxValue)(math.min)

    private def checkAggregateReplay(aggregate: Aggregate, inputs: Seq[Input]): Unit = {
      // Cardinality bounds are for the aggregate's input, including copies created by joins
      // and grouping sets. A reordered scan must still produce exactly the same accumulator.
      def maxRows(plan: LogicalPlan): BigInt = plan match {
        case relation: DataSourceV2Relation => BigInt(input(relation, inputs).allocatedRows())
        case local: LocalRelation => BigInt(local.data.size)
        case join: Join =>
          val left = maxRows(join.left)
          val right = maxRows(join.right)
          join.joinType match {
            case LeftSemi | LeftAnti => left
            case Inner | Cross => left * right
            case _ => left * right + left + right
          }
        case expand: Expand => maxRows(expand.child) * expand.projections.size
        case union: Union => union.children.map(maxRows).sum
        case set: SetOperation => set.children.map(maxRows).sum
        case _: Project | _: Filter | _: Distinct | _: Window => maxRows(plan.children.head)
        case grouped: Aggregate => maxRows(grouped.child).max(BigInt(1))
        case _ => BigInt(Long.MaxValue)
      }
      val limit = replayLimit(aggregate)
      if (limit == 0L || (limit < Long.MaxValue && maxRows(aggregate.child) > limit)) {
        DataEvolutionMaterializedQueryRefresh.rebuild(
          "A replayed aggregate cannot reproduce the previous result exactly.")
      }
    }

    private def zeroRowOffset(expression: Expression): Boolean =
      expression.foldable && expression.dataType == IntegerType && expression.eval() == 0

    private def currentRowBound(expression: Expression): Boolean =
      expression == CurrentRow || zeroRowOffset(expression)

    private def rowLocalWindowFunction(function: Expression): Boolean = function match {
      case _: AggregateExpression | _: NthValue => true
      case offset: FrameLessOffsetWindowFunction => zeroRowOffset(offset.offset)
      case _ => false
    }

    private def peerWindowFunction(function: Expression): Boolean = function match {
      case aggregate: AggregateExpression =>
        // A scoped scan can visit peers in a different order. Use only order-independent calls.
        aggregate.aggregateFunction match {
          case _: Count => true
          case min: Min => supportedKey(min.child)
          case max: Max => supportedKey(max.child)
          case _ => false
        }
      case _ => false
    }

    // An empty key list means the window can be evaluated independently for every row.
    private def windowRefreshKeys(window: Window): Option[Seq[Expression]] = {
      val frames: Seq[Option[FrameType]] = window.windowExpressions.map(projectedValue).map {
        case WindowExpression(
              function,
              WindowSpecDefinition(_, _, SpecifiedWindowFrame(RowFrame, lower, upper)))
            if currentRowBound(lower) && currentRowBound(upper) && rowLocalWindowFunction(
              function) =>
          Some(RowFrame)
        case WindowExpression(
              function,
              WindowSpecDefinition(_, _, SpecifiedWindowFrame(RangeFrame, CurrentRow, CurrentRow)))
            if peerWindowFunction(function) =>
          Some(RangeFrame)
        case _ => None
      }
      if (frames.nonEmpty && frames.forall(_.contains(RowFrame))) {
        Some(Nil)
      } else if (window.partitionSpec.nonEmpty) {
        Some(window.partitionSpec)
      } else if (window.orderSpec.nonEmpty && frames.nonEmpty && frames.forall(_.isDefined)) {
        // RANGE CURRENT ROW compares the full ORDER BY tuple, including NULL peers.
        Some(window.orderSpec.map(_.child))
      } else None
    }

    private def splitUnary(operator: LogicalPlan, inputs: Seq[Input]): Option[AffectedRows] =
      splitAffected(operator.children.head, inputs).map {
        rows =>
          AffectedRows(
            operator.withNewChildren(Seq(rows.changed)),
            operator.withNewChildren(Seq(rows.remaining)))
      }

    /** The two plans partition the input multiset at either snapshot. */
    private def splitAffected(plan: LogicalPlan, inputs: Seq[Input]): Option[AffectedRows] =
      plan match {
        case relation: DataSourceV2Relation =>
          val ranges = input(relation, inputs).ranges()
          if (ranges.isEmpty) {
            None
          } else {
            val scan = asScan(relation)
            val id = rowId(scan)
            val condition = Range
              .coalesceSorted(ranges, MaxRowRangeDisjunctions)
              .asScala
              .map {
                range =>
                  val start = range.from
                  val end = range.to
                  if (start == end) EqualTo(id, Literal(start))
                  else
                    And(GreaterThanOrEqual(id, Literal(start)), LessThanOrEqual(id, Literal(end)))
              }
              .reduceLeft[Expression](Or)
            Some(
              AffectedRows(
                Project(relation.output, Filter(condition, scan)),
                Project(relation.output, Filter(Not(condition), scan))))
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
            val remaining = children.map {
              case (child, rows) => rows.map(_.remaining).getOrElse(child)
            }
            Some(
              AffectedRows(branches.copy(children = changed), branches.copy(children = remaining)))
          }
        case aggregate: Aggregate =>
          if (hasChangedInput(aggregate, inputs)) checkAggregateReplay(aggregate, inputs)
          splitPartitions(aggregate, aggregate.groupingExpressions, inputs)
        case distinct: Distinct =>
          splitPartitions(distinct, distinct.output, inputs)
        case window: Window =>
          windowRefreshKeys(window).flatMap {
            case Nil => splitUnary(window, inputs)
            case keys => splitPartitions(window, keys, inputs)
          }
        case set: SetOperation =>
          changedSetKeys(set, inputs).flatMap(lookupKeys).map {
            keys =>
              def restrict(affected: Boolean): LogicalPlan =
                set.withNewChildren(
                  set.children.map(child => restrictToKeys(child, child.output, keys, affected)))
              AffectedRows(restrict(affected = true), restrict(affected = false))
          }
        case join: Join if nullAwareAntiKeys(join).nonEmpty =>
          nullAwareAntiChanges(join, nullAwareAntiKeys(join).get, inputs)
        case join: Join if join.joinType == Inner || join.joinType == Cross =>
          val direct = join.children.forall(_.isInstanceOf[DataSourceV2Relation])
          innerJoinChanges(join, if (direct) joinKeys(join) else Nil, inputs)
        case join: Join =>
          val keys = joinKeys(join)
          changedPreservedSide(join, inputs) match {
            case Some(fromLeft) => preservedJoinChanges(join, keys, inputs, fromLeft)
            case None =>
              affectedJoinKeys(join, keys, inputs).map {
                tuples =>
                  AffectedRows(
                    restrictJoinTuples(join, keys, tuples, affected = true),
                    restrictJoinTuples(join, keys, tuples, affected = false))
              }
          }
        case _ => throw new IllegalArgumentException("Expected an incremental query input.")
      }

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

    private def localKeyLookup(key: Attribute, values: Set[Any]): KeyLookup = {
      val rows = values.iterator.map(value => CatalystRow(value)).toVector
      val field =
        Alias(key, key.name)().toAttribute.withNullability(key.nullable || values.contains(null))
      KeyLookup(LocalRelation(Seq(field), rows), Some(rows))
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

    private def hasChangedInput(plan: LogicalPlan, inputs: Seq[Input]): Boolean = plan.exists {
      case relation: DataSourceV2Relation => !input(relation, inputs).ranges().isEmpty
      case _ => false
    }

    private def changedPreservedSide(join: Join, inputs: Seq[Input]): Option[Boolean] = {
      if (!join.children.forall(_.isInstanceOf[DataSourceV2Relation])) return None
      join.joinType match {
        case LeftOuter | LeftSemi | LeftAnti if !hasChangedInput(join.right, inputs) => Some(true)
        case RightOuter if !hasChangedInput(join.left, inputs) => Some(false)
        case _ => None
      }
    }

    private def restrictJoinPeer(
        join: Join,
        keys: Seq[JoinKey],
        inputs: Seq[Input],
        rows: LogicalPlan,
        peer: LogicalPlan,
        fromLeft: Boolean): Option[LogicalPlan] = {
      if (keys.isEmpty) return Some(peer)
      val peerKeys = keys.map(key => if (fromLeft) key.rightKey else key.leftKey)
      joinPeerKeys(join, keys, inputs, rows, fromLeft)
        .map(restrictToKeys(peer, peerKeys, _, affected = true))
    }

    private def joinPeerKeys(
        join: Join,
        keys: Seq[JoinKey],
        inputs: Seq[Input],
        rows: LogicalPlan,
        fromLeft: Boolean): Option[KeyLookup] = {
      val side = if (fromLeft) join.left else join.right
      val sideKeys = keys.map(key => if (fromLeft) key.leftKey else key.rightKey)
      def tuples = Distinct(atBothSnapshots(joinKeyProjection(rows, sideKeys, keys), inputs))
      (keys, side) match {
        case (Seq(key), relation: DataSourceV2Relation)
            if canPushKeyFilter(sideKeys.head) &&
              input(relation, inputs).ranges().size() <= MaxRowRangeDisjunctions =>
          localJoinKeys(relation, sideKeys.head, key.includeNull, inputs) match {
            case Some(values) if values.isEmpty => None
            case Some(values) => Some(localKeyLookup(sideKeys.head, values))
            case None => Some(distributedLookup(tuples))
          }
        // After coalescing row-ID ranges, probe keys from the same rows as the join branch.
        case _ => lookupKeys(tuples)
      }
    }

    private def preservedJoinChanges(
        join: Join,
        keys: Seq[JoinKey],
        inputs: Seq[Input],
        fromLeft: Boolean): Option[AffectedRows] = {
      val side = if (fromLeft) join.left else join.right
      val peer = if (fromLeft) join.right else join.left
      splitAffected(side, inputs).flatMap {
        rows =>
          restrictJoinPeer(join, keys, inputs, rows.changed, peer, fromLeft).map {
            lookup =>
              def withSide(retained: LogicalPlan, other: LogicalPlan): Join =
                if (fromLeft) join.copy(left = retained, right = other)
                else join.copy(left = other, right = retained)
              AffectedRows(withSide(rows.changed, lookup), withSide(rows.remaining, peer))
          }
      }
    }

    private def innerJoinChanges(
        join: Join,
        keys: Seq[JoinKey],
        inputs: Seq[Input]): Option[AffectedRows] = {
      val left = splitAffected(join.left, inputs)
      val right = splitAffected(join.right, inputs)
      val remainingLeft = left.map(_.remaining).getOrElse(join.left)
      val remainingRight = right.map(_.remaining).getOrElse(join.right)

      // Use only the remaining left rows in the second branch, so each pair occurs once.
      val branches = Seq(
        left.flatMap {
          rows =>
            restrictJoinPeer(join, keys, inputs, rows.changed, join.right, fromLeft = true).map {
              peer => join.copy(left = rows.changed, right = peer)
            }
        },
        right.flatMap {
          rows =>
            restrictJoinPeer(join, keys, inputs, rows.changed, remainingLeft, fromLeft = false).map {
              peer => join.copy(left = peer, right = rows.changed)
            }
        }
      ).flatten
      if (branches.isEmpty) None
      else
        Some(AffectedRows(union(branches), join.copy(left = remainingLeft, right = remainingRight)))
    }

    private def fullOuterJoinChanges(
        join: Join,
        keys: Seq[JoinKey],
        inputs: Seq[Input]): Option[(LogicalPlan, LogicalPlan)] = {
      val leftKeys = keys.map(_.leftKey)
      val rightKeys = keys.map(_.rightKey)

      def changedInput(
          relation: DataSourceV2Relation,
          columns: Seq[AttributeReference]): Option[FullOuterInput] =
        splitAffected(relation, inputs).map {
          rows =>
            def keyRows(source: LogicalPlan, before: Boolean): LogicalPlan =
              joinKeyProjection(pin(source, inputs, before), columns, keys)

            // Share one key summary between the peer lookup and membership transitions.
            val grouped = SparkQueryDistinctChanges.summarize(
              keyRows(rows.changed, before = true),
              keyRows(rows.changed, before = false))
            val version = input(relation, inputs)
            // A row ID can contribute a different key at each snapshot.
            val localLimit = if (version.onlyNewRows()) MaxLocalKeys else MaxLocalKeys / 2
            val reusable =
              if (version.hasAtMostAffectedRows(localLimit)) grouped else cache(grouped)
            val sample = compactSample(spark, reusable, MaxLocalKeys + 1)
            if (sample.fold(!hasRows(reusable))(_.isEmpty)) {
              FullOuterInput(rows, None, None, Set.empty)
            } else {
              val local = sample.filter(_.length <= MaxLocalKeys)
              val summary =
                local.map(rows => LocalRelation(reusable.output, rows.toSeq)).getOrElse(reusable)
              val fields = summary.output.dropRight(2)
              val probe = Project(fields.map(key => Alias(key, key.name)()), summary)
              val entries = local.map {
                rows =>
                  rows.iterator.map {
                    row =>
                      val key = CatalystRow.fromSeq(fields.zipWithIndex.map {
                        case (field, i) => row.get(i, field.dataType)
                      })
                      key -> (row.getLong(fields.size) != row.getLong(fields.size + 1))
                  }.toVector
              }
              val membership = DataEvolutionMaterializedQueryRefresh.readChangedInputs(
                () =>
                  SparkQueryDistinctChanges.fromSummary(
                    spark,
                    summary,
                    keyRows(rows.remaining, before = false)))
              val both = entries.toSeq.flatten.collect { case (key, true) => key }.toSet
              FullOuterInput(
                rows,
                Some(KeyLookup(probe, entries.map(_.map(_._1)))),
                membership,
                both)
            }
        }

      val left = changedInput(join.left.asInstanceOf[DataSourceV2Relation], leftKeys)
      val right = changedInput(join.right.asInstanceOf[DataSourceV2Relation], rightKeys)
      if (left.isEmpty && right.isEmpty) return None

      def pad(input: LogicalPlan): LogicalPlan = {
        val columns = join.output.map {
          column =>
            if (input.outputSet.contains(column)) column
            else
              Alias(Literal.create(null, column.dataType), column.name)(
                exprId = column.exprId,
                qualifier = column.qualifier)
        }
        Project(columns, input)
      }

      val changedLeft = left.map {
        changed =>
          val rows = changed.rows.changed
          // Changed rows that cannot match still own their null-extended outputs.
          changed.lookup.fold(pad(rows)) {
            lookup =>
              val peer = restrictToKeys(join.right, rightKeys, lookup, affected = true)
              join.copy(joinType = LeftOuter, left = rows, right = peer)
          }
      }
      val changedRight = right.toSeq.flatMap {
        changed =>
          val rows = changed.rows.changed
          changed.lookup match {
            case None => Seq(pad(rows))
            case Some(lookup) =>
              def scoped(plan: LogicalPlan): LogicalPlan =
                restrictToKeys(plan, leftKeys, lookup, affected = true)
              val peer = scoped(join.left)
              left match {
                case None =>
                  Seq(join.copy(joinType = RightOuter, left = peer, right = rows))
                case Some(other) =>
                  // The left branch already owns pairs in which both rows changed.
                  val matched =
                    join.copy(joinType = Inner, left = scoped(other.rows.remaining), right = rows)
                  val unmatched =
                    if (lookup.localRows.exists(_.forall(other.keysAtBothSnapshots))) {
                      // Every matchable key has a changed-left match at both versions.
                      keys
                        .collect {
                          case key if !key.includeNull && key.rightKey.nullable =>
                            IsNull(key.rightKey)
                        }
                        .reduceLeftOption[Expression](Or)
                        .map(Filter(_, rows))
                    } else {
                      Some(Join(rows, peer, LeftAnti, join.condition, JoinHint.NONE))
                    }
                  matched +: unmatched.toSeq.map(pad)
              }
          }
      }

      def boundary(
          stable: LogicalPlan,
          stableKeys: Seq[AttributeReference],
          other: Option[FullOuterInput]): Seq[(Boolean, LogicalPlan)] = {
        other.flatMap(_.membership).toSeq.flatMap {
          delta =>
            val measured = cache(delta)
            val sample =
              compactSample(spark, measured, MaxLocalKeys + 1).filter(_.length <= MaxLocalKeys)
            val columns = measured.output.dropRight(1)
            Seq(true, false).flatMap {
              before =>
                // First match removes the old padded row. Last match adds the new padded row.
                val direction = if (before) 1L else -1L
                val lookup = if (sample.isDefined) {
                  val rows = sample.get.iterator
                    .filter(_.getLong(columns.size) == direction)
                    .map {
                      row =>
                        CatalystRow.fromSeq(columns.zipWithIndex.map {
                          case (column, i) => row.get(i, column.dataType)
                        })
                    }
                    .toVector
                  if (rows.isEmpty) None
                  else {
                    val local = LocalRelation(columns, rows)
                    val probe = Project(columns.map(key => Alias(key, key.name)()), local)
                    Some(
                      KeyLookup(probe, if (columns.forall(canPushKeyFilter)) Some(rows) else None))
                  }
                } else {
                  val filtered = Filter(EqualTo(measured.output.last, Literal(direction)), measured)
                  Some(
                    KeyLookup(Project(columns.map(key => Alias(key, key.name)()), filtered), None))
                }
                lookup.map {
                  selected =>
                    val retained = restrictToKeys(
                      pin(stable, inputs, before = false),
                      stableKeys,
                      selected,
                      affected = true)
                    (before, pad(retained))
                }
            }
        }
      }

      val boundaries = boundary(left.map(_.rows.remaining).getOrElse(join.left), leftKeys, right) ++
        boundary(right.map(_.rows.remaining).getOrElse(join.right), rightKeys, left)
      val owned = changedLeft.toSeq ++ changedRight
      def output(before: Boolean): LogicalPlan = {
        val rows = owned.map(pin(_, inputs, before)) ++ boundaries.collect {
          case (previous, plan) if previous == before => plan
        }
        if (rows.isEmpty) LocalRelation(join.output) else union(rows)
      }
      Some(output(before = true) -> output(before = false))
    }

    private def nullAwareAntiChanges(
        join: Join,
        keys: JoinKey,
        inputs: Seq[Input]): Option[AffectedRows] = {
      val empty = LocalRelation(join.output)
      def suppressedInBothSnapshots(): Option[AffectedRows] = {
        nullAwareReplacements(join -> true) = empty
        nullAwareReplacements(join -> false) = empty
        None
      }

      def leftChanges: Option[AffectedRows] = splitAffected(join.left, inputs).flatMap {
        rows =>
          if (!canReplayRows(join.right)) {
            Some(AffectedRows(join.copy(left = rows.changed), join.copy(left = rows.remaining)))
          } else {
            val right = pin(join.right, inputs, before = false)
            if (keys.rightKey.nullable && hasRows(Filter(IsNull(keys.rightKey), right))) {
              suppressedInBothSnapshots()
            } else if (keys.leftKey.nullable && !hasRows(right)) {
              Some(
                AffectedRows(
                  Project(join.output, rows.changed),
                  Project(join.output, rows.remaining)))
            } else {
              // The right membership is unchanged. An equality anti join can use a bounded
              // lookup for the affected left keys, without broadcasting the entire right input.
              val anti = nullFreeAntiJoin(join, keys)
              def nonNull(left: LogicalPlan): LogicalPlan = Filter(IsNotNull(keys.leftKey), left)
              restrictJoinPeer(
                join,
                Seq(keys.copy(includeNull = false)),
                inputs,
                rows.changed,
                join.right,
                fromLeft = true).map {
                scoped =>
                  AffectedRows(
                    anti.copy(left = nonNull(rows.changed), right = scoped),
                    anti.copy(left = nonNull(rows.remaining)))
              }
            }
          }
      }

      val right = splitAffected(join.right, inputs)
      if (right.isEmpty) return leftChanges

      val rows = right.get
      val before = replay(rows.changed, inputs, before = true)
      val after = replay(rows.changed, inputs, before = false)
      def tagged(snapshot: LogicalPlan, previous: Boolean): LogicalPlan =
        Project(Seq(keys.rightKey, Alias(Literal(previous), "previous_snapshot")()), snapshot)
      val versions = Distinct(
        Union(Seq(tagged(before, previous = true), tagged(after, previous = false))))
      val sample =
        compactSample(spark, versions, 2 * MaxLocalKeys + 1).getOrElse(Array.empty[CatalystRow])
      val local =
        if (sample.isEmpty || sample.length > 2 * MaxLocalKeys) None
        else {
          val (removed, added) = sample.partition(_.getBoolean(1))
          def values(rows: Array[CatalystRow]): Set[Any] = rows.iterator.map {
            row => if (row.isNullAt(0)) null else row.get(0, keys.rightKey.dataType)
          }.toSet
          Some((values(removed), values(added)))
        }
      def containsNull(snapshot: LogicalPlan, previous: Boolean): Boolean =
        sample.exists(row => row.getBoolean(1) == previous && row.isNullAt(0)) ||
          (local.isEmpty && hasRows(Filter(IsNull(keys.rightKey), snapshot)))

      val oldNull = containsNull(before, previous = true)
      val newNull = containsNull(after, previous = false)
      if (oldNull && newNull) return suppressedInBothSnapshots()
      if (local.exists { case (oldKeys, newKeys) => oldKeys == newKeys }) return leftChanges

      val unchanged = replay(rows.remaining, inputs, before = false)
      if (hasRows(Filter(IsNull(keys.rightKey), unchanged))) return suppressedInBothSnapshots()
      if (oldNull || newNull) {
        val unblockedBefore = !oldNull
        val changedRight = if (unblockedBefore) before else after
        val rightHasRows = sample.exists(_.getBoolean(1) == unblockedBefore) ||
          (local.isEmpty && hasRows(changedRight)) || hasRows(unchanged)
        // An empty right input admits NULL left keys as well. The Project keeps the left
        // relation below the replacement so it is still pinned to the selected snapshot.
        val unblocked =
          if (rightHasRows) nullFreeAntiJoin(join, keys)
          else Project(join.output, join.left)
        nullAwareReplacements(join -> oldNull) = empty
        nullAwareReplacements(join -> unblockedBefore) = unblocked
        return Some(AffectedRows(join, empty))
      }

      val changedSideEmpty = local.fold(!hasRows(before) || !hasRows(after)) {
        case (oldKeys, newKeys) => oldKeys.isEmpty || newKeys.isEmpty
      }
      val emptinessChanged = changedSideEmpty && !hasRows(unchanged)
      val leftKeys = affectedPlan(join.left, inputs).map {
        changed =>
          val key = keys.leftKey
          val candidates = if (emptinessChanged) changed else Filter(IsNotNull(key), changed)
          atBothSnapshots(Project(Seq(Alias(key, key.name)()), candidates), inputs)
      }
      val localRight = local.map {
        case (oldKeys, newKeys) =>
          val different = (oldKeys -- newKeys) ++ (newKeys -- oldKeys)
          if (emptinessChanged) different + null else different
      }
      val lookup = localRight match {
        case Some(values)
            if emptinessChanged && leftKeys.isEmpty && values.size <= MaxLocalKeys &&
              canPushKeyFilter(keys.rightKey) =>
          Some(localKeyLookup(keys.rightKey, values))
        case _ =>
          val changedKeys =
            localRight.map(values => localKeyLookup(keys.rightKey, values).plan).getOrElse {
              val key = versions.output.head
              val different = keysInOneSnapshot(versions, key)
              if (emptinessChanged) Union(Seq(different, localKeyLookup(key, Set[Any](null)).plan))
              else different
            }
          val rightKeys =
            if (emptinessChanged || !canReplayRows(join.right)) changedKeys
            else {
              // No right NULL survives. Keys already present outside the affected rows do not
              // change membership, so their left rows can stay untouched.
              val probe = localRight
                .filter(values => values.size <= MaxLocalKeys && canPushKeyFilter(keys.rightKey))
                .map(values => Filter(keyFilter(keys.rightKey, values), unchanged))
                .getOrElse(unchanged)
              val existing = Project(Seq(Alias(keys.rightKey, keys.rightKey.name)()), probe)
              val equal = EqualTo(changedKeys.output.head, existing.output.head)
              val hint = if (localRight.isDefined) JoinHint.NONE else DistributedLookupHint
              Join(changedKeys, existing, LeftAnti, Some(equal), hint)
            }
          val candidates = leftKeys.fold(rightKeys)(left => Distinct(Union(Seq(rightKeys, left))))
          lookupKeys(candidates)
      }
      lookup.map {
        selected =>
          def restrict(affected: Boolean): Join = {
            if (emptinessChanged) {
              // A NULL left key passes only when the right side is empty.
              join.copy(left = restrictToKeys(join.left, Seq(keys.leftKey), selected, affected))
            } else {
              // With a nonempty, NULL-free right input at both snapshots, both sides can be
              // pruned by key after excluding NULL left keys.
              restrictJoinTuples(nullFreeAntiJoin(join, keys), Seq(keys), selected, affected)
            }
          }
          AffectedRows(restrict(affected = true), restrict(affected = false))
      }
    }

    private def nullFreeAntiJoin(join: Join, keys: JoinKey): Join =
      join.copy(
        left = Filter(IsNotNull(keys.leftKey), join.left),
        condition = Some(EqualTo(keys.leftKey, keys.rightKey)))

    private def keysInOneSnapshot(versions: LogicalPlan, key: Attribute): LogicalPlan = {
      // The input contains one row per key and snapshot, regardless of the key's multiplicity.
      val count = Alias(Count(Seq(Literal(1))).toAggregateExpression(), "snapshot_count")()
      val counts = Aggregate(Seq(key), Seq(key, count), versions)
      Project(Seq(key), Filter(EqualTo(count.toAttribute, Literal(1L)), counts))
    }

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

    def distinctStrategy(original: LogicalPlan): Option[Strategy] = {
      def distinctOperator(plan: LogicalPlan): Option[Distinct] = plan match {
        case distinct: Distinct => Some(distinct)
        case _: Project | _: Filter => distinctOperator(plan.children.head)
        case _ => None
      }
      distinctOperator(original).filter(operator => canFindChanges(operator.child)).map {
        distinct =>
          new Strategy {
            override val query: LogicalPlan = original
            override def write(inputs: Seq[Input], sink: Target): Unit = {
              splitAffected(distinct.child, inputs).foreach {
                rows =>
                  val delta = DataEvolutionMaterializedQueryRefresh.readChangedInputs(
                    () =>
                      SparkQueryDistinctChanges.plan(
                        spark,
                        replay(rows.changed, inputs, before = true),
                        replay(rows.changed, inputs, before = false),
                        replay(rows.remaining, inputs, before = false)))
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

    private def topPartitionOperator(
        query: LogicalPlan): Option[(LogicalPlan, Seq[Expression], Seq[NamedExpression])] =
      query match {
        case aggregate: Aggregate =>
          Some((aggregate, aggregate.groupingExpressions, aggregate.aggregateExpressions))
        case window: Window => windowRefreshKeys(window).map(keys => (window, keys, window.output))
        case project: Project => topPartitionOperator(project.child)
        case filter: Filter => topPartitionOperator(filter.child)
        case _ => None
      }

    def scalarStrategy(original: LogicalPlan): Option[Strategy] = {
      topPartitionOperator(original)
        .collect {
          case (aggregate: Aggregate, groups, _)
              if groups.isEmpty && canFindChanges(aggregate.child) =>
            aggregate
        }
        .flatMap {
          aggregate =>
            SparkScalarAggregateRefresh.bind(original, aggregate).map {
              scalar =>
                val equiJoin = aggregate.child match {
                  case join: Join
                      if scalar.isUnfilteredRowCount && join.joinType == Inner &&
                        join.children.forall(_.isInstanceOf[DataSourceV2Relation]) =>
                    val conditions = equalityConjuncts(join)
                    if (conditions.nonEmpty && conditions.forall(_.isDefined)) {
                      Some(join -> conditions.flatten.distinct)
                    } else None
                  case _ => None
                }
                new Strategy {
                  override val query: LogicalPlan = original
                  override def bootstrap(inputs: Seq[Input], sink: Target): Boolean =
                    scalar
                      .bootstrap(spark, pin(aggregate.child, inputs, before = false), sink)
                      .exists {
                        result =>
                          stage(result, sink)
                          true
                      }

                  override def write(inputs: Seq[Input], sink: Target): Unit = {
                    val outputs = equiJoin match {
                      // The sum of the absolute contributions is bounded by twice the
                      // product of the two input cardinalities.
                      case Some((join, keys))
                          if inputs.forall(_.hasAtMostAllocatedRows(Int.MaxValue)) &&
                            inputs.exists(!_.hasAtMostAllocatedRows(MaxLocalRows)) =>
                        scalar.advanceRowCount(spark, joinCountChanges(join, keys, inputs), sink)
                      case _ =>
                        val changed =
                          splitAffected(aggregate.child, inputs).map(scalarChanges(_, inputs))
                        scalar.advance(spark, changed, sink)
                    }
                    outputs.foreach {
                      case (before, after) =>
                        SparkMaterializedRowChanges.stage(spark, before, after, sink)
                    }
                  }
                }
            }
        }
    }

    private def joinCountChanges(
        join: Join,
        keys: Seq[JoinKey],
        inputs: Seq[Input]): Option[LogicalPlan] = {
      val leftKeys = keys.map(_.leftKey)
      val rightKeys = keys.map(_.rightKey)

      def contribution(
          side: DataSourceV2Relation,
          sideKeys: Seq[AttributeReference],
          other: LogicalPlan,
          otherKeys: Seq[AttributeReference],
          probeBefore: Boolean): Option[LogicalPlan] =
        affectedPlan(side, inputs).flatMap {
          changed =>
            val nonNull = conjunction(sideKeys.zip(keys).collect {
              case (key, binding) if !binding.includeNull => IsNotNull(key)
            })
            def signed(before: Boolean, direction: Long): LogicalPlan = {
              val rows = pin(changed, inputs, before)
              val eligible = nonNull.map(Filter(_, rows)).getOrElse(rows)
              val columns = sideKeys.map(key => Alias(key, key.name)())
              Project(columns :+ Alias(Literal(direction), "direction")(), eligible)
            }
            val added = signed(before = false, direction = 1L)
            val deltas =
              if (input(side, inputs).onlyNewRows()) added
              else Union(Seq(signed(before = true, direction = -1L), added))
            val group = deltas.output.dropRight(1)
            val count = Alias(Sum(deltas.output.last).toAggregateExpression(), "net_count")()
            val measured = cache(
              Filter(
                Not(EqualTo(count.toAttribute, Literal(0L))),
                Aggregate(group, group :+ count, deltas)))
            lookupKeys(Project(group, measured)).map {
              lookup =>
                val probe = restrictToKeys(
                  pin(other, inputs, probeBefore),
                  otherKeys,
                  lookup,
                  affected = true)
                val copies = Alias(Count(Seq(Literal(1))).toAggregateExpression(), "copies")()
                val byKey = Aggregate(otherKeys, otherKeys :+ copies, probe)
                val matches = conjunction(group.zip(otherKeys).map {
                  case (left, right) => EqualNullSafe(left, right)
                })
                val paired = Join(measured, byKey, Inner, matches, JoinHint.NONE)
                Project(
                  Seq(Alias(Multiply(count.toAttribute, copies.toAttribute), "contribution")()),
                  paired)
            }
        }

      // For each key, L1*R1 - L0*R0 = (L1-L0)*R1 + L0*(R1-R0).
      val branches = Seq(
        contribution(
          join.left.asInstanceOf[DataSourceV2Relation],
          leftKeys,
          join.right,
          rightKeys,
          probeBefore = false),
        contribution(
          join.right.asInstanceOf[DataSourceV2Relation],
          rightKeys,
          join.left,
          leftKeys,
          probeBefore = true)
      ).flatten
      if (branches.isEmpty) None else Some(union(branches))
    }

    private def scalarChanges(
        rows: AffectedRows,
        inputs: Seq[Input]): SparkScalarAggregateRefresh.Changes =
      SparkScalarAggregateRefresh.Changes(
        replay(rows.changed, inputs, before = true),
        replay(rows.changed, inputs, before = false),
        replay(rows.remaining, inputs, before = false))

    def groupingTotalStrategy(original: LogicalPlan): Option[Strategy] = {
      topPartitionOperator(original).flatMap {
        case (aggregate: Aggregate, groups, _) =>
          aggregate.child match {
            case expand: Expand if canSplitPartitions(groups, expand.child) =>
              val fields = groups.collect { case field: Attribute => field }
              val positions =
                fields.map(field => expand.output.indexWhere(_.exprId == field.exprId))
              if (
                fields.size != groups.size || positions.contains(-1) ||
                !fields.exists(_.name == VirtualColumn.groupingIdName)
              ) None
              else {
                val (totals, details) = expand.projections.partition {
                  projection => positions.forall(i => projection(i).isInstanceOf[Literal])
                }
                totals match {
                  case Seq(total) =>
                    val constants = fields.zip(positions.map(i => total(i).asInstanceOf[Literal]))
                    SparkScalarAggregateRefresh.bind(original, aggregate, constants).map {
                      scalar => groupedTotal(original, aggregate, expand, scalar, total, details)
                    }
                  case _ => None
                }
              }
            case _ => None
          }
        case _ => None
      }
    }

    private def groupingInput(expand: Expand, projections: Seq[Seq[Expression]]): LogicalPlan =
      projections match {
        case Seq(projection) =>
          // A single projection allows the detail key filter to reach the source scan.
          val columns = projection.zip(expand.output).map {
            case (attribute: Attribute, output) if attribute.exprId == output.exprId => attribute
            case (expression, output) => Alias(expression, output.name)(exprId = output.exprId)
          }
          Project(columns, expand.child)
        case _ => expand.copy(projections = projections)
      }

    private def groupedTotal(
        original: LogicalPlan,
        aggregate: Aggregate,
        expand: Expand,
        scalar: SparkScalarAggregateRefresh.Plan,
        total: Seq[Expression],
        details: Seq[Seq[Expression]]): Strategy = new Strategy {
      override val query: LogicalPlan = original
      private val totalInput = groupingInput(expand, Seq(total))
      private val detailAggregate =
        if (details.isEmpty) None else Some(aggregate.copy(child = groupingInput(expand, details)))

      private def detailQuery(detail: LogicalPlan): LogicalPlan =
        original.transformDown { case node if node eq aggregate => detail }

      override def bootstrap(inputs: Seq[Input], sink: Target): Boolean =
        scalar.bootstrap(spark, pin(totalInput, inputs, before = false), sink).exists {
          totalResult =>
            val fullDetails =
              detailAggregate.map(detail => pin(detailQuery(detail), inputs, before = false))
            stage(union(totalResult +: fullDetails.toSeq), sink)
            true
        }

      override def write(inputs: Seq[Input], sink: Target): Unit = {
        val changes = splitAffected(expand.child, inputs)
        val totalChanges = changes.map {
          rows =>
            val changed = totalInput.withNewChildren(Seq(rows.changed))
            val remaining = totalInput.withNewChildren(Seq(rows.remaining))
            scalarChanges(AffectedRows(changed, remaining), inputs)
        }
        val totalOutputs = scalar.advance(spark, totalChanges, sink)
        val detailOutputs = for {
          operator <- detailAggregate
          rows <- changes
          groups = operator.groupingExpressions
          changed = operator.child.withNewChildren(Seq(rows.changed))
          keys <- partitionKeysForChanges(groups, changed, inputs)
        } yield {
          checkAggregateReplay(operator, inputs)
          val affected = detailQuery(restrictPartition(operator, groups, keys, affected = true))
          (replay(affected, inputs, before = true), replay(affected, inputs, before = false))
        }
        // A detail row and the total can project to the same value. Match their copies together.
        val outputs = totalOutputs.toSeq ++ detailOutputs.toSeq
        if (outputs.nonEmpty) {
          SparkMaterializedRowChanges.stage(
            spark,
            union(outputs.map(_._1)),
            union(outputs.map(_._2)),
            sink)
        }
      }
    }

    private def rowPreservingSource(plan: LogicalPlan): Option[DataSourceV2Relation] = plan match {
      case PhysicalOperation(_, _, relation: DataSourceV2Relation) => Some(relation)
      case _ => None
    }

    private def exactGroupChanges(
        limit: Option[Long],
        source: Option[DataSourceV2Relation],
        inputs: Seq[Input]): Boolean =
      limit.forall(bound => source.exists(input(_, inputs).hasAtMostAllocatedRows(bound)))

    private def stageGroupedChanges(changes: LogicalPlan, positions: Seq[Int], sink: Target)(
        applyChanges: (LogicalPlan, LogicalPlan) => LogicalPlan): Unit = {
      val measured = cache(changes)
      val sample = compactSample(spark, measured, MaxLocalKeys + 1)
      if (sample.fold(hasRows(measured))(_.nonEmpty)) {
        val local = sample.filter(_.length <= MaxLocalKeys).map(_.toSeq)
        val delta = local.fold(measured)(LocalRelation(measured.output, _))
        val keys = positions.map(delta.output)
        val rows = local.filter(_ => keys.forall(canPushKeyFilter)).map {
          measuredRows =>
            measuredRows.map(
              row => CatalystRow.fromSeq(positions.map(i => row.get(i, delta.output(i).dataType))))
        }
        val lookup = KeyLookup(Project(keys.map(key => Alias(key, key.name)()), delta), rows)
        val target = DataSourceV2Relation.create(SparkTable(sink.readTable()), None, None)
        val previous = restrictToKeys(target, positions.map(target.output), lookup, affected = true)
        SparkMaterializedRowChanges.stage(spark, previous, applyChanges(delta, previous), sink)
      }
    }

    def groupedAggregateStrategy(original: LogicalPlan): Option[Strategy] = original match {
      case aggregate: Aggregate
          if aggregate.groupingExpressions.nonEmpty &&
            aggregate.groupingExpressions.forall(supportedKey) && canReplayRows(aggregate.child) =>
        val directSource = rowPreservingSource(aggregate.child)
        SparkGroupedAggregateRefresh
          .bind(aggregate)
          .filter(grouped => grouped.maxSourceRows.isEmpty || directSource.nonEmpty)
          .map {
            grouped =>
              new Strategy {
                override val query: LogicalPlan = original

                override def write(inputs: Seq[Input], sink: Target): Unit = {
                  if (!exactGroupChanges(grouped.maxSourceRows, directSource, inputs)) {
                    partitionStrategy(original).get.write(inputs, sink)
                    return
                  }
                  affectedPlan(aggregate.child, inputs).foreach {
                    changed =>
                      val delta = grouped.changes(
                        pin(changed, inputs, before = true),
                        pin(changed, inputs, before = false))
                      stageGroupedChanges(delta, grouped.keyPositions, sink)(grouped.applyChanges)
                  }
                }
              }
          }
          .orElse {
            for {
              source <- directSource
              grouped <- SparkGroupedAggregateRefresh.bindAppend(aggregate)
            } yield new Strategy {
              override val query: LogicalPlan = original

              override def write(inputs: Seq[Input], sink: Target): Unit = {
                val version = input(source, inputs)
                if (
                  !version.onlyNewRows() ||
                  !grouped.maxSourceRows.forall(version.hasAtMostAllocatedRows)
                ) {
                  partitionStrategy(original).get.write(inputs, sink)
                } else {
                  affectedPlan(aggregate.child, inputs).foreach {
                    changed =>
                      val added = aggregate.copy(child = pin(changed, inputs, before = false))
                      stageGroupedChanges(added, grouped.keyPositions, sink)(grouped.merge)
                  }
                }
              }
            }
          }
      case _ => None
    }

    def partitionStrategy(original: LogicalPlan): Option[Strategy] = {
      topPartitionOperator(original).flatMap {
        case (operator, groups, outputs) =>
          val columns = groups.flatMap {
            group =>
              outputs
                .find(expression => projectedValue(expression).semanticEquals(group))
                .flatMap(expression => original.output.find(_.exprId == expression.exprId))
                .map(_.name)
          }
          val child = operator.children.head
          if (!canSplitPartitions(groups, child)) {
            None
          } else {
            val comparison = operator match {
              case aggregate: Aggregate if canReplayRows(child) =>
                SparkGroupedAggregateRefresh.bindChangedKeys(aggregate)
              case _ => None
            }
            val directSource = rowPreservingSource(child)
            Some(new Strategy {
              override val query: LogicalPlan = original
              override def write(inputs: Seq[Input], sink: Target): Unit = {
                val eligible = comparison.filter {
                  measured =>
                    !inputs.forall(_.onlyNewRows()) &&
                    inputs.forall(_.hasAtMostAffectedRows(MaxLocalRows)) &&
                    exactGroupChanges(measured.maxSourceRows, directSource, inputs)
                }
                val changedKeys = eligible
                  .map {
                    measured =>
                      affectedPlan(child, inputs).flatMap {
                        changed =>
                          val delta = measured.changes(
                            pin(changed, inputs, before = true),
                            pin(changed, inputs, before = false))
                          lookupKeys(Project(measured.keys(delta), delta))
                      }
                  }
                  .getOrElse(changedPartitionKeys(groups, child, inputs))
                changedKeys.foreach {
                  keys =>
                    operator match {
                      case aggregate: Aggregate => checkAggregateReplay(aggregate, inputs)
                      case _ =>
                    }
                    val restricted = restrictPartition(operator, groups, keys, affected = true)
                    val queryForGroups =
                      original.transformDown { case node if node eq operator => restricted }
                    keys.localRows match {
                      case Some(rows) if columns.distinct.size == groups.size =>
                        stage(pin(queryForGroups, inputs, before = false), sink)
                        deleteKeys(sink, columns, rows.iterator)
                      case _ =>
                        stageDifference(queryForGroups, inputs, sink)
                    }
                }
              }
            })
          }
      }
    }

    private def changedPartitionKeys(
        groups: Seq[Expression],
        child: LogicalPlan,
        inputs: Seq[Input]): Option[KeyLookup] =
      affectedPlan(child, inputs).flatMap {
        changed => partitionKeysForChanges(groups, changed, inputs)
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

    private def canReplayRows(plan: LogicalPlan): Boolean =
      // An aggregate or a nested window can choose a different representative each time it is
      // evaluated, even with deterministic Catalyst expressions (for example, FIRST or ties).
      !plan.exists {
        case _: Aggregate | _: Window => true
        case _ => false
      } && canFindChanges(plan)

    def topRankStrategy(original: LogicalPlan): Option[Strategy] = original match {
      case PhysicalOperation(
            projects,
            Seq(LessThanOrEqual(rank: AttributeReference, Literal(limit: Int, IntegerType))),
            window: Window)
          if limit > 0 && window.partitionSpec.isEmpty && window.orderSpec.nonEmpty &&
            window.orderSpec.forall(order => canPushKeyFilter(order.child)) &&
            canReplayRows(window.child) =>
        val rankColumn = projects.indexWhere(projectedValue(_).semanticEquals(rank))
        val sortColumns = window.orderSpec.map {
          order => projects.indexWhere(projectedValue(_).semanticEquals(order.child))
        }
        val isRowNumber = window.windowExpressions match {
          case Seq(output) if output.exprId == rank.exprId =>
            projectedValue(output) match {
              case WindowExpression(_: RowNumber, _) => true
              case _ => false
            }
          case _ => false
        }
        if (!isRowNumber || rankColumn < 0 || sortColumns.contains(-1)) None
        else
          Some(new Strategy {
            override val query: LogicalPlan = original

            override def write(inputs: Seq[Input], sink: Target): Unit = {
              affectedPlan(window.child, inputs).foreach {
                changed =>
                  val target = DataSourceV2Relation.create(SparkTable(sink.readTable()), None, None)
                  val lastRank = Filter(EqualTo(target.output(rankColumn), Literal(limit)), target)
                  val cutoffs =
                    compactSample(spark, Project(sortColumns.map(target.output), lastRank), 2)
                      .getOrElse {
                        sink.rebuild("The row-number cutoff exceeds the driver budget.");
                        Array.empty[CatalystRow]
                      }
                  if (cutoffs.length > 1) {
                    sink.rebuild("The materialized row-number prefix has multiple cutoff rows.")
                  }
                  val order = window.orderSpec
                  val previousBound = cutoffs.headOption.map(atOrBeforeCutoff(order, _))
                  if (
                    previousBound.forall(
                      bound => hasRows(Filter(bound, atBothSnapshots(changed, inputs))))
                  ) {
                    val current = pin(window.child, inputs, before = false)
                    val bound = previousBound match {
                      case Some(oldBound) =>
                        val missing = limit - countPrefix(Filter(oldBound, current), limit)
                        if (missing == 0) Some(oldBound)
                        else rankCutoff(Filter(Not(oldBound), current), order, missing)
                      case None => rankCutoff(current, order, limit)
                    }
                    val ranked =
                      window.copy(child = bound.map(Filter(_, current)).getOrElse(current))
                    val result = original.transformDown { case node if node eq window => ranked }
                    // Tied rows from another evaluation of the old query can differ from the
                    // rows actually stored in the target. Delete against the stored prefix.
                    SparkMaterializedRowChanges.stage(spark, target, result, sink)
                  }
              }
            }
          })
      case _ => None
    }

    def finiteWindowStrategy(original: LogicalPlan): Option[Strategy] = original match {
      case PhysicalOperation(_, _, window: Window) if canReplayRows(window.child) =>
        SparkMaterializedWindowRefresh.bind(window).map {
          scope =>
            new Strategy {
              override val query: LogicalPlan = original

              override def write(inputs: Seq[Input], sink: Target): Unit = {
                affectedPlan(window.child, inputs).foreach {
                  changed =>
                    val keys = Distinct(Project(Seq(scope.key), atBothSnapshots(changed, inputs)))
                    val sample = compactSample(spark, keys, scope.changedKeyLimit + 1)
                      .getOrElse {
                        sink.rebuild("The changed window keys exceed the driver budget.");
                        Array.empty[CatalystRow]
                      }
                    if (sample.length > scope.changedKeyLimit) {
                      sink.rebuild("Too many changed sort keys for local window refresh.")
                    } else if (sample.nonEmpty) {
                      scope.restrict(
                        pin(window.child, inputs, before = true),
                        pin(window.child, inputs, before = false),
                        sample,
                        (plan, limit) =>
                          compactSample(spark, plan, limit).getOrElse {
                            sink.rebuild("The window context exceeds the driver budget.")
                            Array.empty[CatalystRow]
                          }
                      ) match {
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

    private def countPrefix(input: LogicalPlan, limit: Int): Int = {
      val count = Alias(Count(Seq(Literal(1))).toAggregateExpression(), "prefix_size")()
      takeRows(Aggregate(Nil, Seq(count), Limit(Literal(limit), Project(Nil, input))), 1).head
        .getLong(0)
        .toInt
    }

    private def rankCutoff(
        input: LogicalPlan,
        order: Seq[SortOrder],
        limit: Int): Option[Expression] = {
      val keys = order.zipWithIndex.map {
        case (sort, index) => Alias(sort.child, s"sort_key_$index")()
      }
      val ordering = order.zip(keys).map {
        case (sort, key) => sort.copy(child = key.toAttribute, sameOrderExpressions = Nil)
      }
      val prefix = Limit(Literal(limit), Sort(ordering, global = true, Project(keys, input)))
      val last = if (limit == 1) prefix else Offset(Literal(limit - 1), prefix)
      takeRows(last, 1).headOption.map(atOrBeforeCutoff(order, _))
    }

    private def atOrBeforeCutoff(order: Seq[SortOrder], cutoff: CatalystRow): Expression = {
      order.zipWithIndex.foldRight[Expression](Literal(true)) {
        case ((sort, index), remaining) =>
          val key = sort.child
          val value = if (cutoff.isNullAt(index)) null else cutoff.get(index, key.dataType)
          val bound = Literal.create(value, key.dataType)
          val earlier = if (value == null) {
            if (sort.nullOrdering == NullsLast) IsNotNull(key) else Literal(false)
          } else {
            val compare =
              if (sort.direction == Ascending) LessThan(key, bound)
              else GreaterThan(key, bound)
            if (sort.nullOrdering == NullsFirst) Or(IsNull(key), compare)
            else And(IsNotNull(key), compare)
          }
          // A change tied with every cutoff component can change the chosen rows.
          Or(earlier, And(EqualNullSafe(key, bound), remaining))
      }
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
      val common = groups.zipWithIndex.flatMap {
        case (attribute: Attribute, position) =>
          val index = expand.output.indexWhere(_.exprId == attribute.exprId)
          if (index < 0) None
          else {
            val value = expand.projections.head(index)
            if (
              value.references.nonEmpty && value.references.subsetOf(expand.child.outputSet) &&
              expand.projections.forall(projection => projection(index).semanticEquals(value))
            ) Some(value -> position)
            else None
          }
        case _ => None
      }
      // This is a necessary filter on the source. The join above Expand matches each full key.
      val sample = rows.map {
        row =>
          CatalystRow.fromSeq(common.map { case (value, index) => row.get(index, value.dataType) })
      }
      localKeyFilter(common.map(_._1), sample)
        .map(filter => expand.copy(child = Filter(filter, expand.child)))
        .getOrElse(expand)
    }

    private def splitPartitions(
        operator: LogicalPlan,
        groups: Seq[Expression],
        inputs: Seq[Input]): Option[AffectedRows] =
      changedPartitionKeys(groups, operator.children.head, inputs).map {
        keys =>
          // Each group or partition can be evaluated independently at either snapshot.
          AffectedRows(
            restrictPartition(operator, groups, keys, affected = true),
            restrictPartition(operator, groups, keys, affected = false))
      }

    private def deleteKeys(
        sink: Target,
        columns: Seq[String],
        keys: Iterator[CatalystRow]): Unit = {
      val fields = columns.asJava
      val typeForKeys = sink.writeTable().rowType().project(fields)
      val wrapper =
        new SparkInternalRowWrapper(SparkTypeUtils.fromPaimonRowType(typeForKeys), fields.size())
      val serializer = new InternalRowSerializer(typeForKeys)
      val deleted = new JHashSet[BinaryRow]()
      keys.foreach(key => deleted.add(serializer.toBinaryRow(wrapper.replace(key)).copy()))
      sink.deleteKeys(fields, deleted)
    }
  }
}
