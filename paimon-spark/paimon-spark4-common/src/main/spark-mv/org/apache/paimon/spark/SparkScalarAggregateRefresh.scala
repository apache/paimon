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

import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Add, Alias, And, AttributeReference, Cast, Coalesce, Divide, EqualNullSafe, EqualTo, EvalMode, Expression, GreaterThan, GreaterThanOrEqual, Greatest, If, IsNotNull, IsNull, Least, LessThan, LessThanOrEqual, Literal, Multiply, NamedExpression, Or, Rint, Subtract}
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, Average, Count, Max, Min, Sum}
import org.apache.spark.sql.catalyst.plans.Cross
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, Filter, Join, JoinHint, LogicalPlan, OneRowRelation, Project}
import org.apache.spark.sql.types.{ByteType, DoubleType, IntegerType, LongType, ShortType}

import scala.collection.mutable

/** Applies scalar changes using only the values stored in the target snapshot. */
private[spark] object SparkScalarAggregateRefresh {

  private case class AverageState(count: Int, sum: Int)

  private def magnitude(value: Expression): Option[Long] = value.dataType match {
    case ByteType => Some(1L << 7)
    case ShortType => Some(1L << 15)
    case IntegerType => Some(1L << 31)
    case _ => None
  }

  def bind(aggregate: Aggregate): Option[Plan] = {
    if (aggregate.groupingExpressions.nonEmpty) return None
    val calls = aggregate.aggregateExpressions.collect {
      case Alias(call: AggregateExpression, _) => call
    }
    if (calls.isEmpty || calls.size != aggregate.aggregateExpressions.size) return None
    def countPosition(call: AggregateExpression, child: Expression): Int =
      calls.indexWhere {
        peer =>
          !peer.isDistinct && peer.aggregateFunction.isInstanceOf[Count] &&
          peer.aggregateFunction.children == Seq(child) && peer.filter == call.filter
      }
    def sumPosition(call: AggregateExpression, child: Expression): Int =
      calls.indexWhere {
        peer =>
          !peer.isDistinct && peer.aggregateFunction.isInstanceOf[Sum] &&
          peer.aggregateFunction.children == Seq(child) && peer.filter == call.filter
      }

    val bounds = calls.map {
      call =>
        call.aggregateFunction match {
          case _: Count => Some(Long.MaxValue)
          case _ if call.isDistinct => None
          case min: Min if SparkMaterializedQueryRefresh.canPushKeyFilter(min.child) =>
            Some(Long.MaxValue)
          case max: Max if SparkMaterializedQueryRefresh.canPushKeyFilter(max.child) =>
            Some(Long.MaxValue)
          case sum: Sum => magnitude(sum.child).map(Long.MaxValue / _)
          case avg: Average if countPosition(call, avg.child) >= 0 =>
            val exact = if (sumPosition(call, avg.child) >= 0) 1L << 53 else 1L << 50
            magnitude(avg.child).map(exact / _)
          case _ => None
        }
    }
    if (bounds.exists(_.isEmpty)) return None
    val averages = calls.zipWithIndex.collect {
      case (call @ AggregateExpression(avg: Average, _, _, _, _), index) =>
        index -> AverageState(countPosition(call, avg.child), sumPosition(call, avg.child))
    }.toMap
    val sumCounts = calls.zipWithIndex.collect {
      case (call @ AggregateExpression(sum: Sum, _, _, _, _), index) =>
        index -> countPosition(call, sum.child)
    }.toMap
    Some(new Plan(aggregate, calls, bounds.flatten.min, averages, sumCounts))
  }

  private def cross(left: LogicalPlan, right: LogicalPlan): LogicalPlan =
    Join(left, right, Cross, None, JoinHint.NONE)

  private def zero(value: Expression): Expression =
    Coalesce(Seq(value, Literal(0L)))

  private def update(previous: Expression, before: Expression, after: Expression): Expression =
    Add(Subtract(zero(previous), zero(before)), zero(after))

  private def count(call: AggregateExpression, child: Expression): AggregateExpression =
    call.copy(aggregateFunction = Count(Seq(child)), resultId = NamedExpression.newExprId)

  def exactNumerator(mean: Expression, count: Expression): Expression =
    Cast(Rint(Multiply(mean, Cast(count, DoubleType))), LongType)

  final class Plan private[SparkScalarAggregateRefresh] (
      aggregate: Aggregate,
      calls: Seq[AggregateExpression],
      val maxRows: Long,
      averages: Map[Int, AverageState],
      sumCounts: Map[Int, Int]) {

    private val measures = calls.zipWithIndex.map {
      case (call, index) =>
        call.aggregateFunction match {
          case _ if call.isDistinct => Nil
          case sum: Sum if sumCounts(index) < 0 => Seq(call, count(call, sum.child))
          case avg: Average =>
            Seq(call.copy(aggregateFunction = Sum(avg.child), resultId = NamedExpression.newExprId))
          case _ => Seq(call)
        }
    }
    private val offsets =
      measures.scanLeft(0)((offset, values) => offset + values.size).dropRight(1)

    private def measure(input: LogicalPlan): LogicalPlan = {
      val outputs = measures.flatten.map(call => Alias(call, "measure")())
      if (outputs.isEmpty) OneRowRelation() else Aggregate(Nil, outputs, input)
    }

    def result(
        previous: LogicalPlan,
        before: LogicalPlan,
        after: LogicalPlan,
        remaining: => LogicalPlan,
        distinctChanges: AggregateExpression => Option[LogicalPlan],
        cache: LogicalPlan => LogicalPlan,
        sample: LogicalPlan => Option[InternalRow],
        hasRows: LogicalPlan => Boolean): Option[LogicalPlan] = {
      val old = previous.output
      val removed = measure(before)
      val added = measure(after)
      val values = cache(cross(cross(previous, removed), added))
      def oldPart(index: Int, offset: Int = 0) = removed.output(offsets(index) + offset)
      def newPart(index: Int, offset: Int = 0) = added.output(offsets(index) + offset)
      def updated(index: Int): Expression = update(old(index), oldPart(index), newPart(index))
      def withoutValue(index: Int): Expression = {
        val count = sumCounts(index)
        if (count >= 0) EqualTo(updated(count), Literal(0L))
        else And(EqualTo(zero(newPart(index, 1)), Literal(0L)), IsNull(old(index)))
      }

      val probes = calls.zipWithIndex.flatMap {
        case (call, index) =>
          call.aggregateFunction match {
            case _: Sum if sumCounts(index) < 0 =>
              val zeroResult = EqualTo(updated(index), Literal(0L))
              val needsCount = And(
                And(zeroResult, IsNotNull(old(index))),
                And(
                  GreaterThan(zero(oldPart(index, 1)), Literal(0L)),
                  EqualTo(zero(newPart(index, 1)), Literal(0L))))
              Some(index -> needsCount)
            case _: Min | _: Max =>
              val worse = call.aggregateFunction match {
                case _: Min => GreaterThan(newPart(index), old(index))
                case _ => LessThan(newPart(index), old(index))
              }
              val lost = And(
                IsNotNull(old(index)),
                And(EqualNullSafe(oldPart(index), old(index)), Or(IsNull(newPart(index)), worse)))
              Some(index -> lost)
            case _ => None
          }
      }

      val extrema = probes.collect {
        case (index, _) if (calls(index).aggregateFunction match {
              case min: Min => min.child.isInstanceOf[AttributeReference]
              case max: Max => max.child.isInstanceOf[AttributeReference]
              case _ => false
            }) =>
          index
      }
      val cutoffs = extrema.zipWithIndex.map {
        case (index, position) => index -> (probes.size + position * 2)
      }.toMap
      val measured =
        if (probes.isEmpty) Some(InternalRow.empty)
        else {
          val flags = probes.map { case (_, condition) => Alias(condition, "reprobe")() }
          val bounds = extrema.flatMap(index => Seq(old(index), newPart(index)))
          sample(Project(flags ++ bounds, values))
        }

      measured.map {
        row =>
          val indexes = probes.zipWithIndex.collect {
            case ((index, _), position) if row.getBoolean(position) => index
          }
          lazy val survivors = remaining
          val oldValues = mutable.Map.empty[Expression, Boolean]
          val replacements = indexes.flatMap {
            index =>
              val call = calls(index)
              call.aggregateFunction match {
                case sum: Sum => Some((index, count(call, sum.child), Option.empty[Expression]))
                case extreme =>
                  val key = extreme.children.head
                  val cutoff = cutoffs.get(index)
                  val survivingOld = cutoff.exists {
                    position =>
                      val oldValue = Literal.create(row.get(position, key.dataType), key.dataType)
                      val equality = EqualTo(key, oldValue)
                      val condition = call.filter.map(And(_, equality)).getOrElse(equality)
                      oldValues.getOrElseUpdate(
                        condition.canonicalized,
                        hasRows(Filter(condition, survivors)))
                  }
                  if (survivingOld) None
                  else {
                    val bound = cutoff.filterNot(position => row.isNullAt(position + 1)).map {
                      position =>
                        val value =
                          Literal.create(row.get(position + 1, key.dataType), key.dataType)
                        extreme match {
                          case _: Min => LessThanOrEqual(key, value)
                          case _ => GreaterThanOrEqual(key, value)
                        }
                    }
                    val filter = (call.filter.toSeq ++ bound).reduceLeftOption[Expression](And)
                    Some((index, call.copy(filter = filter), filter))
                  }
              }
          }
          val replacementColumns = replacements.map {
            case (index, call, _) => index -> Alias(call, "remaining_measure")()
          }
          val replacementPlan =
            if (replacements.isEmpty) Nil
            else {
              val scan = if (replacements.forall(_._3.isDefined)) {
                Filter(replacements.flatMap(_._3).reduceLeft[Expression](Or), survivors)
              } else survivors
              Seq(Aggregate(Nil, replacementColumns.map(_._2), scan))
            }
          val replacementValues = replacementColumns.map {
            case (index, alias) => index -> alias.toAttribute
          }.toMap

          val memberships = calls.zipWithIndex.flatMap {
            case (call, index) if call.isDistinct =>
              distinctChanges(call).map {
                delta =>
                  val direction =
                    Alias(Sum(delta.output.last).toAggregateExpression(), "membership")()
                  index -> (Aggregate(Nil, Seq(direction), delta), direction.toAttribute)
              }
            case _ => None
          }.toMap
          val inputs = (replacementPlan ++ memberships.values.map(_._1)).foldLeft(values)(cross)
          val result = calls.zipWithIndex.map {
            case (call, index) =>
              val value = call.aggregateFunction match {
                case _: Count if call.isDistinct =>
                  memberships.get(index).map(p => Add(old(index), zero(p._2))).getOrElse(old(index))
                case _: Count => updated(index)
                case _: Sum =>
                  val empty = replacementValues
                    .get(index)
                    .map(EqualTo(_, Literal(0L)))
                    .getOrElse(withoutValue(index))
                  If(empty, Literal.create(null, LongType), updated(index))
                case _: Average =>
                  val state = averages(index)
                  val numerator =
                    if (state.sum >= 0) old(state.sum)
                    else
                      exactNumerator(old(index), old(state.count))
                  val sum = update(numerator, oldPart(index), newPart(index))
                  Divide(
                    Cast(sum, DoubleType),
                    Cast(updated(state.count), DoubleType),
                    EvalMode.LEGACY)
                case _: Min =>
                  Least(Seq(replacementValues.getOrElse(index, old(index)), newPart(index)))
                case _: Max =>
                  Greatest(Seq(replacementValues.getOrElse(index, old(index)), newPart(index)))
              }
              Alias(value, aggregate.output(index).name)()
          }
          Project(result, inputs)
      }
    }
  }
}
