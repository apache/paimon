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

import org.apache.paimon.ScalarAggregateState
import org.apache.paimon.table.materialized.DataEvolutionMaterializedQueryRefresh
import org.apache.paimon.table.materialized.DataEvolutionMaterializedQueryRefresh.Target

import org.apache.spark.sql.{PaimonUtils, SparkSession}
import org.apache.spark.sql.catalyst.{FunctionIdentifier, InternalRow}
import org.apache.spark.sql.catalyst.analysis.FunctionRegistry
import org.apache.spark.sql.catalyst.expressions.{Abs, Alias, And, Attribute, AttributeReference, Cast, EqualNullSafe, EqualTo, Expression, GreaterThan, If, IsNotNull, LessThan, Literal, NamedExpression, Or, UnsafeProjection, UnsafeRow}
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, AggregateFunction, Average, Count, DeclarativeAggregate, Max, Min, Sum}
import org.apache.spark.sql.catalyst.optimizer.ReplaceExpressions
import org.apache.spark.sql.catalyst.plans.LeftSemi
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, Filter, Join, JoinHint, LocalRelation, LogicalPlan, Project}
import org.apache.spark.sql.catalyst.util.TypeUtils
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.types.{ByteType, DataType, Decimal, DecimalType, DoubleType, IntegerType, LongType, ShortType, TimestampNTZType, TimestampType}

import java.math.{BigDecimal => JBigDecimal}
import java.util.Base64

import scala.collection.JavaConverters._

/** Maintains scalar aggregates from the affected inputs of a materialized query. */
private[spark] object SparkScalarAggregateRefresh {

  final case class Changes(before: LogicalPlan, after: LogicalPlan, remaining: LogicalPlan)

  def isUnfilteredRowCount(call: AggregateExpression): Boolean =
    !call.isDistinct && call.filter.isEmpty && (call.aggregateFunction match {
      case count: Count =>
        count.children.forall {
          case value: Literal => value.value != null
          case _ => false
        }
      case _ => false
    })

  def bind(
      query: LogicalPlan,
      aggregate: Aggregate,
      constantGroup: Seq[(Attribute, Literal)] = Nil): Option[Plan] = {
    val calls = aggregate.aggregateExpressions
      .flatMap(_.collect { case call: AggregateExpression => call })
      .distinct
    if (!SparkMaterializedScalar.supportsDistinctReplay(calls)) return None
    def compactExtremum(child: Expression): Boolean =
      SparkMaterializedView.supportsFileComparison(child.dataType) ||
        child.dataType == TimestampType || child.dataType == TimestampNTZType

    // A constant grouping key produces no group when the input is empty.
    val presence =
      if (constantGroup.isEmpty) Nil else Seq(Count(Seq(Literal(1))).toAggregateExpression())
    val slots = (calls ++ presence).map {
      call =>
        call.aggregateFunction match {
          case count: Count if call.isDistinct => Some(DistinctCountSlot(call, count.children))
          case count: Count => Some(AdditiveSlot(call, count.children, None))
          // Repeated values do not affect an extremum.
          case min: Min if compactExtremum(min.child) =>
            Some(ExtremeSlot(call.copy(isDistinct = false), min.child, minimum = true))
          case max: Max if compactExtremum(max.child) =>
            Some(ExtremeSlot(call.copy(isDistinct = false), max.child, minimum = false))
          case sum: Sum if !call.isDistinct => numericSlot(call, sum.child)
          case avg: Average if !call.isDistinct && !avg.child.dataType.isInstanceOf[DecimalType] =>
            numericSlot(call, avg.child)
          case _ => None
        }
    }
    if (slots.isEmpty || slots.exists(_.isEmpty)) None
    else Some(new Plan(query, aggregate, slots.flatten, constantGroup))
  }

  private def numericSlot(call: AggregateExpression, child: Expression): Option[Slot] = {
    val scale = child.dataType match {
      case ByteType | ShortType | IntegerType | LongType => Some(0)
      case decimal: DecimalType => Some(decimal.scale)
      case _ => None
    }
    scale.map(s => AdditiveSlot(call, Seq(child), Some(s)))
  }

  private def countState(count: Long): ScalarAggregateState =
    new ScalarAggregateState(count, null, null)

  private def countValue(state: ScalarAggregateState): Option[Literal] =
    if (state.count() < 0) None else Some(Literal(state.count()))

  private def function(name: String, child: Expression): AggregateFunction =
    FunctionRegistry.builtin
      .lookupFunction(FunctionIdentifier(name), Seq(child))
      .asInstanceOf[AggregateFunction]

  private def sparkPlan(spark: SparkSession, plan: LogicalPlan): SparkPlan =
    PaimonUtils.createDataset(spark, plan).queryExecution.executedPlan

  private def collectAggregate(
      spark: SparkSession,
      input: LogicalPlan,
      measures: Seq[NamedExpression]): InternalRow =
    sparkPlan(spark, ReplaceExpressions(Aggregate(Nil, measures, input))).executeCollect().head

  private def restrict(input: LogicalPlan, predicates: Seq[Expression]): LogicalPlan =
    predicates.reduceLeftOption(And).map(Filter(_, input)).getOrElse(input)

  private def filteredValue(call: AggregateExpression, value: Expression): Expression =
    call.filter.map(test => If(test, value, Literal.create(null, value.dataType))).getOrElse(value)

  sealed private trait Slot {
    def call: AggregateExpression
    def measures(index: Int): Seq[NamedExpression]
    def read(row: InternalRow, offset: Int): Option[ScalarAggregateState]
    def value(state: ScalarAggregateState): Option[Literal]
  }

  private case class AdditiveSlot(
      call: AggregateExpression,
      args: Seq[Expression],
      scale: Option[Int])
    extends Slot {
    override def measures(index: Int): Seq[NamedExpression] = {
      def measure(aggregate: AggregateFunction, name: String): NamedExpression =
        Alias(
          call.copy(
            aggregateFunction = aggregate,
            filter = None,
            resultId = NamedExpression.newExprId),
          s"${name}_$index")()

      val operands = if (args.isEmpty) Seq(Literal(1)) else args
      val guarded = operands.map(filteredValue(call, _))
      val count = measure(Count(guarded), "count")
      scale
        .map {
          s =>
            val numeric = Cast(guarded.head, DecimalType(38, s))
            Seq(
              count,
              measure(function("try_sum", numeric), "sum"),
              measure(function("try_sum", Abs(numeric)), "absolute_sum"))
        }
        .getOrElse(Seq(count))
    }

    override def read(row: InternalRow, offset: Int): Option[ScalarAggregateState] = {
      val count = row.getLong(offset)
      scale match {
        case None => Some(countState(count))
        case Some(_) if count == 0 => Some(new ScalarAggregateState(0L, "0", "0"))
        case Some(_) if row.isNullAt(offset + 1) || row.isNullAt(offset + 2) => None
        case Some(s) =>
          def unscaled(index: Int): String =
            row.getDecimal(index, 38, s).toJavaBigDecimal.unscaledValue().toString
          Some(new ScalarAggregateState(count, unscaled(offset + 1), unscaled(offset + 2)))
      }
    }

    def advance(
        previous: ScalarAggregateState,
        removed: ScalarAggregateState,
        added: ScalarAggregateState): ScalarAggregateState = {
      val count =
        Math.addExact(Math.subtractExact(previous.count(), removed.count()), added.count())
      def adjust(old: String, remove: String, add: String): String =
        if (old == null) null else (BigInt(old) - BigInt(remove) + BigInt(add)).toString
      new ScalarAggregateState(
        count,
        adjust(previous.sum(), removed.sum(), added.sum()),
        adjust(previous.absoluteSum(), removed.absoluteSum(), added.absoluteSum()))
    }

    override def value(state: ScalarAggregateState): Option[Literal] = {
      if (state.count() < 0) {
        return None
      }
      call.aggregateFunction match {
        case _: Count => Some(Literal(state.count()))
        case aggregate: DeclarativeAggregate =>
          if (state.count() == 0) {
            Some(Literal.create(null, call.dataType))
          } else {
            val magnitude = BigInt(state.absoluteSum())
            val total = BigInt(state.sum())
            // Bound the sum in any input order, including Spark's partial merges.
            val sum = aggregate.aggBufferAttributes.head.dataType match {
              case LongType if magnitude >= total.abs && magnitude <= BigInt(Long.MaxValue) =>
                Some(Literal(total.longValue))
              case DoubleType if magnitude >= total.abs && magnitude <= (BigInt(1) << 53) =>
                Some(Literal(total.doubleValue))
              case decimal: DecimalType
                  if magnitude >= total.abs &&
                    magnitude < BigInt(10).pow(decimal.precision) =>
                val exact = new JBigDecimal(total.bigInteger, scale.get)
                Some(Literal.create(Decimal(exact, decimal.precision, decimal.scale), decimal))
              case _ => None
            }
            sum.map {
              sumValue =>
                val buffer = aggregate match {
                  case _: Average => Seq(sumValue, Literal(state.count()))
                  case _: Sum if aggregate.aggBufferAttributes.size == 2 =>
                    Seq(sumValue, Literal(false))
                  case _ => Seq(sumValue)
                }
                val values = aggregate.aggBufferAttributes.map(_.exprId).zip(buffer).toMap
                val result = aggregate.evaluateExpression.transformDown {
                  case attribute: AttributeReference => values(attribute.exprId)
                }
                Literal.create(result.eval(), call.dataType)
            }
          }
      }
    }
  }

  private case class ExtremumReplacement(
      slot: ExtremeSlot,
      condition: Expression,
      added: ScalarAggregateState)

  private case class ExtremeSlot(call: AggregateExpression, child: Expression, minimum: Boolean)
    extends Slot {
    private val ordering = TypeUtils.getInterpretedOrdering(child.dataType)
    private val directColumn = child.isInstanceOf[Attribute]
    private val eligible = if (directColumn) child else filteredValue(call, child)
    private lazy val encode = UnsafeProjection.create(Array[DataType](child.dataType))

    override def measures(index: Int): Seq[NamedExpression] = {
      val value = filteredValue(call, child)
      val function = if (minimum) Min(value) else Max(value)
      Seq(Alias(call.copy(aggregateFunction = function, filter = None), s"extremum_$index")())
    }

    private def state(row: InternalRow, offset: Int): ScalarAggregateState = {
      if (row.isNullAt(offset)) {
        countState(0L)
      } else {
        val value = encode(InternalRow(row.get(offset, child.dataType)))
        new ScalarAggregateState(1L, null, null, Base64.getEncoder.encodeToString(value.getBytes))
      }
    }

    override def read(row: InternalRow, offset: Int): Option[ScalarAggregateState] =
      Some(state(row, offset))

    private def literal(state: ScalarAggregateState): Literal = {
      val value = Option(state.extremum()).map {
        encoded =>
          val bytes = Base64.getDecoder.decode(encoded)
          val row = new UnsafeRow(1)
          row.pointTo(bytes, bytes.length)
          row.get(0, child.dataType)
      }.orNull
      Literal.create(value, child.dataType)
    }

    override def value(state: ScalarAggregateState): Option[Literal] =
      if (state.count() == (if (state.extremum() == null) 0L else 1L)) Some(literal(state))
      else None

    def probe(
        spark: SparkSession,
        remaining: LogicalPlan,
        previous: ScalarAggregateState,
        removed: ScalarAggregateState,
        added: ScalarAggregateState): Either[ExtremumReplacement, ScalarAggregateState] = {
      val old = literal(previous)
      val candidate = literal(added)
      def atLeastAsGood(value: Any, boundary: Any): Boolean =
        if (minimum) ordering.lteq(value, boundary) else ordering.gteq(value, boundary)

      if (
        old.value == null || (candidate.value != null && atLeastAsGood(candidate.value, old.value))
      ) {
        return Right(added)
      }
      val removedValue = literal(removed).value
      if (removedValue == null || !ordering.equiv(removedValue, old.value)) {
        return Right(previous)
      }

      // A direct column can keep its comparison independent of the aggregate filter for pruning.
      val eligibleRows = if (directColumn) restrict(remaining, call.filter.toSeq) else remaining
      val matching = if (SparkMaterializedQueryRefresh.canPushKeyFilter(eligible)) {
        Filter(EqualTo(eligible, old), eligibleRows)
      } else {
        val key = AttributeReference("previous_extremum", old.dataType)()
        val extremum = LocalRelation(Seq(key), Seq(InternalRow(old.value)))
        Join(eligibleRows, extremum, LeftSemi, Some(EqualNullSafe(eligible, key)), JoinHint.NONE)
      }
      val surviving =
        sparkPlan(spark, Project(Seq(Alias(eligible, "extremum")()), matching)).executeTake(1)
      if (surviving.nonEmpty) {
        return Right(state(surviving.head, 0))
      }

      // Only unchanged rows worse than the old extremum and better than the new candidate can win.
      val afterOld = if (minimum) GreaterThan(eligible, old) else LessThan(eligible, old)
      val beforeCandidate = Option(candidate.value).map {
        _ => if (minimum) LessThan(eligible, candidate) else GreaterThan(eligible, candidate)
      }
      val filters = if (directColumn) call.filter.toSeq else Nil
      val bounds = (Seq(afterOld) ++ beforeCandidate ++ filters).reduceLeft[Expression](And)
      Left(ExtremumReplacement(this, bounds, added))
    }
  }

  private case class DistinctCountSlot(call: AggregateExpression, args: Seq[Expression])
    extends Slot {
    private val directColumns = args.forall(_.isInstanceOf[Attribute])
    private val eligible = if (directColumns) args else args.map(filteredValue(call, _))

    override def measures(index: Int): Seq[NamedExpression] = Seq(Alias(call, s"distinct_$index")())

    override def read(row: InternalRow, offset: Int): Option[ScalarAggregateState] =
      Some(countState(row.getLong(offset)))

    override def value(state: ScalarAggregateState): Option[Literal] = countValue(state)

    private def projectKeys(input: LogicalPlan): LogicalPlan = {
      val keys = eligible.zipWithIndex.map { case (arg, i) => Alias(arg, s"key_$i")() }
      val predicates = if (directColumns) call.filter.toSeq else Nil
      Project(keys, restrict(input, predicates ++ eligible.map(IsNotNull)))
    }

    def advance(
        spark: SparkSession,
        changes: Changes,
        previous: ScalarAggregateState): ScalarAggregateState = {
      SparkQueryDistinctChanges
        .plan(
          spark,
          projectKeys(changes.before),
          projectKeys(changes.after),
          projectKeys(changes.remaining))
        .map {
          delta =>
            val sum = Alias(function("sum", delta.output.last).toAggregateExpression(), "delta")()
            val result = collectAggregate(spark, delta, Seq(sum))
            if (result.isNullAt(0)) previous
            else countState(Math.addExact(previous.count(), result.getLong(0)))
        }
        .getOrElse(previous)
    }
  }

  final class Plan private[SparkScalarAggregateRefresh] (
      query: LogicalPlan,
      aggregate: Aggregate,
      slots: Seq[Slot],
      constantGroup: Seq[(Attribute, Literal)]) {

    private val deltaSlots = slots.filterNot(_.isInstanceOf[DistinctCountSlot])

    def isUnfilteredRowCount: Boolean =
      slots.size == 1 && constantGroup.isEmpty &&
        SparkScalarAggregateRefresh.isUnfilteredRowCount(slots.head.call)

    private def read(
        spark: SparkSession,
        input: LogicalPlan,
        measured: Seq[Slot]): Option[Map[Slot, ScalarAggregateState]] = {
      if (measured.isEmpty) {
        return Some(Map.empty)
      }
      val measures = measured.zipWithIndex.map { case (slot, i) => slot.measures(i) }
      val row = collectAggregate(spark, input, measures.flatten)
      var position = 0
      val states = measured.zip(measures).map {
        case (slot, fields) =>
          val state = slot.read(row, position).map(slot -> _)
          position += fields.size
          state
      }
      if (states.exists(_.isEmpty)) None else Some(states.flatten.toMap)
    }

    private def output(states: Seq[ScalarAggregateState]): Option[LogicalPlan] = {
      val values = slots.zip(states).map { case (slot, state) => slot.value(state) }
      if (values.exists(_.isEmpty)) {
        None
      } else {
        val literals = slots.map(_.call.resultId).zip(values.flatten).toMap
        val projects = aggregate.aggregateExpressions.map {
          expression =>
            expression
              .transformDown { case call: AggregateExpression => literals(call.resultId) }
              .asInstanceOf[NamedExpression]
        }
        val input = LocalRelation(
          constantGroup.map(_._1),
          Seq(InternalRow.fromSeq(constantGroup.map(_._2.value))))
        val result = if (constantGroup.nonEmpty && states.last.count() == 0L) {
          LocalRelation(aggregate.output)
        } else Project(projects, input)
        Some(query.transformDown { case node if node eq aggregate => result })
      }
    }

    def bootstrap(spark: SparkSession, input: LogicalPlan, sink: Target): Option[LogicalPlan] =
      read(spark, input, slots).flatMap {
        measured =>
          val states = slots.map(measured)
          output(states).map {
            projected =>
              sink.setScalarAggregates(states.asJava)
              projected
          }
      }

    def advance(
        spark: SparkSession,
        changed: Option[Changes],
        sink: Target): Option[(LogicalPlan, LogicalPlan)] = {
      val previous = previousState(sink)
      changed match {
        case None =>
          sink.setScalarAggregates(previous.asJava)
          None
        case Some(changes) =>
          val projections = DataEvolutionMaterializedQueryRefresh.readChangedInputs(
            () => {
              for {
                oldChanges <- read(spark, changes.before, deltaSlots)
                newChanges <- read(spark, changes.after, deltaSlots)
                oldOutput <- output(previous)
                extremes = advanceExtrema(
                  spark,
                  changes.remaining,
                  previous,
                  oldChanges,
                  newChanges)
                updated = slots.zip(previous).map {
                  case (slot, state) =>
                    slot match {
                      case additive: AdditiveSlot =>
                        additive.advance(state, oldChanges(slot), newChanges(slot))
                      case extreme: ExtremeSlot => extremes(extreme)
                      case distinct: DistinctCountSlot => distinct.advance(spark, changes, state)
                    }
                }
                newOutput <- output(updated)
              } yield (oldOutput, newOutput, updated)
            })
          projections match {
            case Some((oldOutput, newOutput, updated)) =>
              sink.setScalarAggregates(updated.asJava)
              Some((oldOutput, newOutput))
            case None =>
              sink.rebuild("The scalar aggregate exceeds the exact incremental range.")
              None
          }
      }
    }

    private def advanceExtrema(
        spark: SparkSession,
        remaining: LogicalPlan,
        previous: Seq[ScalarAggregateState],
        removed: Map[Slot, ScalarAggregateState],
        added: Map[Slot, ScalarAggregateState]): Map[ExtremeSlot, ScalarAggregateState] = {
      val probes = slots.zip(previous).collect {
        case (slot: ExtremeSlot, state) =>
          slot -> slot.probe(spark, remaining, state, removed(slot), added(slot))
      }
      val resolved = probes.collect { case (slot, Right(state)) => slot -> state }
      val pending = probes.collect { case (_, Left(replacement)) => replacement }
      val replacements = pending
        .groupBy(request => request.slot.child -> request.slot.call.filter)
        .valuesIterator
        .flatMap {
          requests =>
            // Missing extrema over the same input and filter can share a single replacement scan.
            // Each measure still sees only rows inside its own candidate bounds.
            val inAnyRange = requests.map(_.condition).reduceLeft[Expression](Or)
            val measures =
              if (requests.size == 1) requests.head.slot.measures(0)
              else
                requests.zipWithIndex.map {
                  case (request, index) =>
                    val aggregate = request.slot.call
                      .copy(filter = Some(request.condition), resultId = NamedExpression.newExprId)
                    Alias(aggregate, s"replacement_$index")()
                }
            val result = collectAggregate(spark, Filter(inAnyRange, remaining), measures)
            requests.zipWithIndex.map {
              case (request, index) =>
                val state =
                  if (result.isNullAt(index)) request.added
                  else request.slot.read(result, index).get
                request.slot -> state
            }
        }
      (resolved.iterator ++ replacements).toMap
    }

    private def previousState(sink: Target): Seq[ScalarAggregateState] = {
      val previous = sink.previousScalarAggregates().asScala.toSeq
      if (previous.size != slots.size) {
        sink.rebuild("The scalar aggregate state needs initialization.")
      }
      previous
    }

    def advanceRowCount(
        spark: SparkSession,
        contributions: Option[LogicalPlan],
        sink: Target): Option[(LogicalPlan, LogicalPlan)] = {
      val previous = previousState(sink)
      val delta = contributions.fold(0L) {
        rows =>
          val total = Alias(Sum(rows.output.head).toAggregateExpression(), "count_delta")()
          val value = DataEvolutionMaterializedQueryRefresh.readChangedInputs(
            () => collectAggregate(spark, rows, Seq(total)))
          if (value.isNullAt(0)) 0L else value.getLong(0)
      }
      if (delta == 0L) {
        sink.setScalarAggregates(previous.asJava)
        None
      } else {
        val next = Seq(countState(Math.addExact(previous.head.count(), delta)))
        val result = for {
          before <- output(previous)
          after <- output(next)
        } yield (before, after)
        if (result.isEmpty) {
          sink.rebuild("The scalar count exceeds the exact incremental range.")
        }
        sink.setScalarAggregates(next.asJava)
        result
      }
    }
  }
}
