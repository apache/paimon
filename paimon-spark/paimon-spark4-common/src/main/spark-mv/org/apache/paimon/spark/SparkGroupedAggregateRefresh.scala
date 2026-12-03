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

import org.apache.spark.sql.catalyst.expressions.{Add, Alias, And, Attribute, AttributeSet, Cast, Coalesce, Divide, EqualNullSafe, EqualTo, EvalMode, Expression, GreaterThan, Greatest, If, IsNotNull, Least, Literal, Multiply, NamedExpression, Not, NumericEvalContext, Or}
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, Average, Count, Max, Min, Sum}
import org.apache.spark.sql.catalyst.plans.LeftOuter
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, Filter, Join, JoinHint, LogicalPlan, Project, Union}
import org.apache.spark.sql.types.{ByteType, DoubleType, IntegerType, LongType, ShortType}

/** Maintains grouped aggregates whose state is available in the projected target columns. */
private[spark] object SparkGroupedAggregateRefresh {

  private case class SumInput(call: AggregateExpression, nonNullCount: Int, maxMagnitude: Long)

  private case class AverageInput(measure: SumInput, sumPosition: Int)

  private def maxMagnitude(child: Expression): Option[Long] = child.dataType match {
    case ByteType => Some(1L << 7)
    case ShortType => Some(1L << 15)
    case IntegerType => Some(1L << 31)
    case _ => None
  }

  def sameInput(call: AggregateExpression, child: Expression, filter: Option[Expression]): Boolean =
    call.aggregateFunction.children match {
      case Seq(value) =>
        value.semanticEquals(child) && ((call.filter, filter) match {
          case (None, None) => true
          case (Some(left), Some(right)) => left.semanticEquals(right)
          case _ => false
        })
      case _ => false
    }

  def withAverageState(aggregate: Aggregate, creating: Boolean): Aggregate = {
    val outputs = values(aggregate)
    val keys = groupingPositions(aggregate, outputs)
    val averages = outputs.collect {
      case call @ AggregateExpression(average: Average, _, false, _, _) => call -> average.child
    }
    if (
      averages.isEmpty || keys.contains(-1) || keys.distinct.size != keys.size ||
      keys.size + averages.size != outputs.size
    ) return aggregate

    if (creating) {
      val exactInputs = averages.forall {
        case (call, value) =>
          maxMagnitude(value).isDefined &&
          SparkMaterializedQueryRefresh.canProbeExpressions(value +: call.filter.toSeq)
      }
      if (!exactInputs || !SparkMaterializedQueryRefresh.canProbeKeys(aggregate.child)) {
        return aggregate
      }
    }

    val sumsAndCounts = averages.flatMap {
      case (call, value) =>
        // A source column can widen without changing AVG's output type. Keep the backing
        // schema and let the refresh replay the original AVG if its exact delta is unsupported.
        val sum = if (maxMagnitude(value).isDefined) {
          call.copy(
            aggregateFunction = Sum(value, NumericEvalContext(EvalMode.TRY)),
            resultId = NamedExpression.newExprId)
        } else Literal.create(null, LongType)
        val count =
          call.copy(aggregateFunction = Count(Seq(value)), resultId = NamedExpression.newExprId)
        Seq(sum, count)
    }
    val state =
      if (keys.isEmpty) sumsAndCounts
      else Count(Seq(Literal(1))).toAggregateExpression() +: sumsAndCounts
    val names = Iterator
      .from(0)
      .map(index => s"_paimon_mv_state_$index")
      .filterNot(name => aggregate.output.exists(_.name.equalsIgnoreCase(name)))
    val hidden = state.map(expression => Alias(expression, names.next())())
    aggregate.copy(aggregateExpressions = aggregate.aggregateExpressions ++ hidden)
  }

  def bind(aggregate: Aggregate): Option[Plan] = {
    val outputs = values(aggregate)
    val keys = groupingPositions(aggregate, outputs)
    val counts = outputs.zipWithIndex.collect {
      case (call: AggregateExpression, index)
          if !call.isDistinct && call.aggregateFunction.isInstanceOf[Count] =>
        index -> call
    }.toMap
    // The unfiltered row count distinguishes a removed group from a group with all NULL values.
    val rowCount = counts.collectFirst {
      case (index, call)
          if call.filter.isEmpty && call.aggregateFunction.children.forall(!_.nullable) =>
        index
    }
    def sumInput(call: AggregateExpression, child: Expression): Option[SumInput] =
      for {
        magnitude <- maxMagnitude(child)
        nonNull <- counts.collectFirst {
          case (position, count) if sameInput(count, child, call.filter) => position
        }
      } yield SumInput(call, nonNull, magnitude)

    val sums = outputs.zipWithIndex.flatMap {
      case (call: AggregateExpression, index) if !call.isDistinct =>
        call.aggregateFunction match {
          case sum: Sum => sumInput(call, sum.child).map(index -> _)
          case _ => None
        }
      case _ => None
    }.toMap
    val averages = outputs.zipWithIndex.flatMap {
      case (call: AggregateExpression, index) if !call.isDistinct =>
        call.aggregateFunction match {
          case avg: Average =>
            val input = sums.collectFirst {
              case (position, sum) if sameInput(sum.call, avg.child, call.filter) =>
                AverageInput(sum, position)
            }
            input.map(index -> _)
          case _ => None
        }
      case _ => None
    }.toMap
    if (
      keys.contains(-1) || keys.distinct.size != keys.size ||
      keys.size + counts.size + sums.size + averages.size != outputs.size
    ) None
    else rowCount.map(new Plan(aggregate, keys, counts, sums, averages, _))
  }

  // Keep the layout independent of changes to the types and nullability of the input columns.
  def maintenanceOutputs(aggregate: Aggregate, required: AttributeSet): AttributeSet = {
    val measures = values(aggregate).zip(aggregate.output).collect {
      case (call: AggregateExpression, output)
          if !call.isDistinct && SparkMaterializedQueryRefresh.canProbeExpressions(
            call.aggregateFunction.children ++ call.filter.toSeq) =>
        call -> output
    }
    val selected = measures.filter {
      case (call, output) =>
        required.contains(output) && (call.aggregateFunction match {
          case _: Count | _: Sum | _: Average => true
          case _ => false
        })
    }
    if (selected.isEmpty) return AttributeSet.empty

    val counts = measures.filter(_._1.aggregateFunction.isInstanceOf[Count])
    val sums = measures.filter(_._1.aggregateFunction.isInstanceOf[Sum])
    val averageSums = selected.flatMap {
      case (AggregateExpression(avg: Average, _, _, filter, _), _) =>
        sums.find { case (sum, _) => sameInput(sum, avg.child, filter) }
      case _ => None
    }
    val sumCounts = (selected ++ averageSums).flatMap {
      case (AggregateExpression(sum: Sum, _, _, filter, _), _) =>
        counts.find { case (count, _) => sameInput(count, sum.child, filter) }
      case _ => None
    }
    val unfilteredCounts = counts.filter {
      case (count, _) =>
        // A comparison over a column can acquire or lose a cast as the column type changes.
        count.filter.isEmpty && count.aggregateFunction.children.forall {
          case _: Attribute => true
          case child => child.foldable
        }
    }
    // Prefer COUNT(*) or an equivalent constant count. Other counts can become nullable.
    val presence = unfilteredCounts
      .find {
        case (count, _) => count.aggregateFunction.children.forall(c => c.foldable && !c.nullable)
      }
      .map(Seq(_))
      .getOrElse(unfilteredCounts)
    AttributeSet((presence ++ averageSums ++ sumCounts).map(_._2))
  }

  private def values(aggregate: Aggregate): Seq[Expression] =
    aggregate.aggregateExpressions.map {
      case alias: Alias => alias.child
      case value => value
    }

  private def groupingPositions(aggregate: Aggregate, outputs: Seq[Expression]): Seq[Int] =
    aggregate.groupingExpressions.map(key => outputs.indexWhere(_.semanticEquals(key)))

  def projectsAllGroupKeys(aggregate: Aggregate, projects: Seq[NamedExpression]): Boolean = {
    val visible = AttributeSet(projects.collect {
      case attribute: Attribute => attribute
      case Alias(attribute: Attribute, _) => attribute
    })
    val outputs = values(aggregate).zip(aggregate.output).collect {
      case (value, attribute) if visible.contains(attribute) => value
    }
    val keys = groupingPositions(aggregate, outputs)
    keys.nonEmpty && !keys.contains(-1)
  }

  def bindAppend(aggregate: Aggregate): Option[AppendPlan] = {
    val outputs = values(aggregate)
    val keys = groupingPositions(aggregate, outputs)
    val calls = outputs.zipWithIndex.collect {
      case (call: AggregateExpression, index) if !call.isDistinct => index -> call.aggregateFunction
    }
    val counts = calls.collect { case (index, _: Count) => index }.toSet
    val sums = calls.flatMap {
      case (index, sum: Sum) => maxMagnitude(sum.child).map(index -> _)
      case _ => None
    }.toMap
    val minima = calls.collect {
      case (index, min: Min) if SparkMaterializedQueryRefresh.canPushKeyFilter(min.child) => index
    }.toSet
    val maxima = calls.collect {
      case (index, max: Max) if SparkMaterializedQueryRefresh.canPushKeyFilter(max.child) => index
    }.toSet
    val measureCount = counts.size + sums.size + minima.size + maxima.size
    if (
      keys.contains(-1) || keys.distinct.size != keys.size ||
      keys.size + measureCount != outputs.size || measureCount == 0
    ) None
    else Some(new AppendPlan(keys, counts, sums, minima, maxima))
  }

  def bindChangedKeys(aggregate: Aggregate): Option[Plan] = {
    val calls = aggregate.aggregateExpressions
      .flatMap(_.collect { case call: AggregateExpression => call })
      .distinct
    val measures = calls.map {
      call =>
        if (call.isDistinct) None
        else {
          def count(value: Expression): AggregateExpression =
            call.copy(aggregateFunction = Count(Seq(value)), resultId = NamedExpression.newExprId)
          call.aggregateFunction match {
            case _: Count => Some(Seq(call))
            case sum: Sum => Some(Seq(count(sum.child), call))
            case avg: Average =>
              val sum =
                call.copy(aggregateFunction = Sum(avg.child), resultId = NamedExpression.newExprId)
              Some(Seq(count(avg.child), sum, call))
            case _ => None
          }
        }
    }
    if (measures.isEmpty || measures.exists(_.isEmpty)) return None

    // Include group presence even when no aggregate or grouping key exposes it to the target.
    val rowCount = Count(Seq(Literal(1))).toAggregateExpression()
    val groups = aggregate.groupingExpressions.zipWithIndex.map {
      case (group, i) => Alias(group, s"group_$i")()
    }
    val statistics = (rowCount +: measures.flatten.flatten).zipWithIndex.map {
      case (call, i) => Alias(call, s"statistic_$i")()
    }
    bind(aggregate.copy(aggregateExpressions = groups ++ statistics))
  }

  private def joinPrevious(
      delta: LogicalPlan,
      previous: LogicalPlan,
      keyPositions: Seq[Int]): Join = {
    val condition = keyPositions
      .map(position => EqualNullSafe(delta.output(position), previous.output(position)))
      .reduceLeft[Expression](And)
    Join(delta, previous, LeftOuter, Some(condition), JoinHint.NONE)
  }

  final class AppendPlan private[SparkGroupedAggregateRefresh] (
      val keyPositions: Seq[Int],
      counts: Set[Int],
      sums: Map[Int, Long],
      minima: Set[Int],
      maxima: Set[Int]) {
    val maxSourceRows: Option[Long] =
      sums.values.map(magnitude => Long.MaxValue / magnitude).reduceOption((a, b) => math.min(a, b))

    def merge(added: LogicalPlan, previous: LogicalPlan): LogicalPlan = {
      val joined = joinPrevious(added, previous, keyPositions)
      val old = joined.output.drop(added.output.size)
      val columns = added.output.zipWithIndex.map {
        case (value, index) if counts.contains(index) =>
          Alias(Add(Coalesce(Seq(old(index), Literal(0L))), value), value.name)()
        case (value, index) if sums.contains(index) =>
          // SUM stays NULL only when neither side has a contributing value.
          Alias(Coalesce(Seq(Add(old(index), value), old(index), value)), value.name)()
        case (value, index) if minima.contains(index) =>
          Alias(Least(Seq(old(index), value)), value.name)()
        case (value, index) if maxima.contains(index) =>
          Alias(Greatest(Seq(old(index), value)), value.name)()
        case (key, _) => key
      }
      Project(columns, joined)
    }
  }

  final class Plan private[SparkGroupedAggregateRefresh] (
      aggregate: Aggregate,
      val keyPositions: Seq[Int],
      counts: Map[Int, AggregateExpression],
      sums: Map[Int, SumInput],
      averages: Map[Int, AverageInput],
      rowCountPosition: Int) {

    // Signed changes can aggregate rows from both snapshots. AVG uses Spark's double sum.
    val maxSourceRows: Long = (
      Seq(Long.MaxValue / 2L) ++
        sums.values.map(sum => Long.MaxValue / (2L * sum.maxMagnitude)) ++
        averages.values.map(avg => (1L << 53) / avg.measure.maxMagnitude)
    ).min

    def keys(plan: LogicalPlan): Seq[Attribute] = keyPositions.map(plan.output)

    def changes(before: LogicalPlan, after: LogicalPlan): LogicalPlan = {
      def signed(input: LogicalPlan, sign: Long): LogicalPlan =
        Project(input.output :+ Alias(Literal(sign), "direction")(), input)
      val inputs = Union(Seq(signed(before, -1L), signed(after, 1L)))
      val sign = inputs.output.last
      val measured = aggregate.aggregateExpressions.zipWithIndex.map {
        case (output, index) =>
          val count = counts.get(index).map {
            call =>
              val eligible = call.aggregateFunction.children
                .map(IsNotNull)
                .reduceLeftOption[Expression](And)
                .getOrElse(Literal(true))
              val contributes = call.filter.map(If(_, eligible, Literal(false))).getOrElse(eligible)
              If(contributes, sign, Literal(0L))
          }
          val weighted = count.orElse(sums.get(index).map {
            sum =>
              val value = Cast(sum.call.aggregateFunction.children.head, LongType)
              val nonNull = Coalesce(Seq(value, Literal(0L)))
              val eligible = sum.call.filter.map(If(_, nonNull, Literal(0L))).getOrElse(nonNull)
              Multiply(eligible, sign)
          })
          weighted
            .map(contribution => Alias(Sum(contribution).toAggregateExpression(), output.name)())
            .getOrElse {
              if (averages.contains(index)) Alias(Literal(0.0), output.name)() else output
            }
      }
      val delta = Aggregate(aggregate.groupingExpressions, measured, inputs)
      val changed = delta.output.zipWithIndex
        .collect {
          case (value, index) if counts.contains(index) || sums.contains(index) =>
            Not(EqualTo(value, Literal(0L)))
        }
        .reduceLeft[Expression](Or)
      Filter(changed, delta)
    }

    def applyChanges(delta: LogicalPlan, previous: LogicalPlan): LogicalPlan = {
      val joined = joinPrevious(delta, previous, keyPositions)
      val old = joined.output.drop(delta.output.size)
      def add(index: Int): Expression =
        Add(Coalesce(Seq(old(index), Literal(0L))), delta.output(index))
      def sumValue(index: Int): Expression =
        If(
          EqualTo(add(sums(index).nonNullCount), Literal(0L)),
          Literal.create(null, LongType),
          add(index))
      val columns = delta.output.zipWithIndex.map {
        case (value, index) if counts.contains(index) => Alias(add(index), value.name)()
        case (value, index) if sums.contains(index) => Alias(sumValue(index), value.name)()
        case (value, index) if averages.contains(index) =>
          val spec = averages(index)
          val count = spec.measure.nonNullCount
          val sum = sumValue(spec.sumPosition)
          val average = Divide(Cast(sum, DoubleType), Cast(add(count), DoubleType), EvalMode.LEGACY)
          Alias(average, value.name)()
        case (key, _) => key
      }
      val updated = Project(columns, joined)
      Filter(GreaterThan(updated.output(rowCountPosition), Literal(0L)), updated)
    }
  }
}
