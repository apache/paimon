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

import org.apache.spark.sql.catalyst.expressions.{Alias, Attribute, AttributeSet, Cast, Coalesce, Divide, EqualNullSafe, EvalMode, Expression, GreaterThan, IntegralDivide, Literal}
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, Average, Count, Sum}
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, Expand, Filter, LogicalPlan, Project}
import org.apache.spark.sql.types.DoubleType

/** Reconstructs an unprojected grand-total key from the visible grouping-set results. */
private[spark] object SparkGroupingSetTotals {

  def bind(aggregate: Aggregate, expand: Expand): Option[Plan] = {
    val groupPositions =
      aggregate.groupingExpressions.map(key => expand.output.indexWhere(_.semanticEquals(key)))
    if (groupPositions.contains(-1)) return None

    val (totals, details) =
      expand.projections.partition(branch => groupPositions.forall(branch(_).isInstanceOf[Literal]))
    if (totals.size != 1 || details.isEmpty) return None

    val grandTotal = totals.head
    // The grand total must be isolated even when every physical grouping key is NULL.
    val separators = groupPositions.filter {
      position =>
        details.forall {
          branch =>
            branch(position).isInstanceOf[Literal] &&
            !branch(position).semanticEquals(grandTotal(position))
        }
    }
    if (separators.isEmpty) return None

    val projected = aggregate.aggregateExpressions.map {
      case alias: Alias => alias.child
      case attribute => attribute
    }
    val measurePositions = projected.zipWithIndex.collect {
      case (_: AggregateExpression, position) => position
    }
    val calls = measurePositions.map(projected(_).asInstanceOf[AggregateExpression])
    val groups =
      groupPositions.map(position => expand.output(position).exprId -> grandTotal(position)).toMap
    val separatingKeys = separators.map(index => expand.output(index).exprId).toSet
    val discriminator = projected.zipWithIndex.collectFirst {
      case (attr: Attribute, position) if separatingKeys.contains(attr.exprId) =>
        position -> groups(attr.exprId)
    }
    val groupingValues = projected.zipWithIndex.flatMap {
      case (attr: Attribute, position) => groups.get(attr.exprId).map(position -> _)
      case (literal: Literal, position) => Some(position -> literal)
      case _ => None
    }.toMap
    if (
      measurePositions.size + groupingValues.size != projected.size || calls.exists {
        call =>
          call.isDistinct || (call.aggregateFunction match {
            case _: Count | _: Sum | _: Average => false
            case _ => true
          })
      }
    ) return None

    // Every grouping level must use the same inputs for each measure.
    val referenced = AttributeSet(calls.flatMap(_.references))
    val sameInputs = expand.output.zipWithIndex.forall {
      case (attr, position) =>
        !referenced.contains(attr) ||
        expand.projections.forall(_(position).semanticEquals(grandTotal(position)))
    }
    if (!sameInputs) return None

    val rowCount = calls.indexWhere {
      call =>
        call.filter.isEmpty && call.aggregateFunction.isInstanceOf[Count] &&
        call.aggregateFunction.children == Seq(Literal(1))
    }
    if (rowCount < 0) return None

    val averages = calls.zipWithIndex.collect {
      case (call @ AggregateExpression(avg: Average, _, _, _, _), index) =>
        val count = calls.indexWhere {
          peer =>
            peer.aggregateFunction.isInstanceOf[Count] &&
            SparkGroupedAggregateRefresh.sameInput(peer, avg.child, call.filter)
        }
        val sum = calls.indexWhere {
          peer =>
            peer.aggregateFunction.isInstanceOf[Sum] &&
            SparkGroupedAggregateRefresh.sameInput(peer, avg.child, call.filter)
        }
        index -> (count, sum)
    }.toMap

    val totalInput = expand.copy(projections = totals)
    val scalar = Aggregate(Nil, measurePositions.map(aggregate.aggregateExpressions), totalInput)
    for {
      refresh <- SparkScalarAggregateRefresh.bind(scalar)
      measured <- SparkGroupedAggregateRefresh.bindChangedKeys(scalar)
    } yield new Plan(
      aggregate.copy(child = expand.copy(projections = details)),
      totalInput,
      refresh,
      measured,
      measurePositions,
      calls,
      groupingValues,
      rowCount,
      averages,
      discriminator,
      expand.projections.size
    )
  }

  final class Plan private[SparkGroupingSetTotals] (
      val details: Aggregate,
      val totalInput: Expand,
      val refresh: SparkScalarAggregateRefresh.Plan,
      val measured: SparkGroupedAggregateRefresh.Plan,
      measurePositions: Seq[Int],
      calls: Seq[AggregateExpression],
      groupingValues: Map[Int, Expression],
      rowCount: Int,
      averages: Map[Int, (Int, Int)],
      discriminator: Option[(Int, Expression)],
      levels: Int) {

    private val copies = if (discriminator.isDefined) 1L else levels.toLong
    val maxRows: Long = math.min(refresh.maxRows / copies, measured.maxSourceRows)

    def previous(target: LogicalPlan): LogicalPlan = {
      def value(index: Int): Attribute = target.output(measurePositions(index))
      val measures = calls.zipWithIndex.map {
        case (_, index) =>
          val contribution = averages.get(index) match {
            case Some((_, sum)) if sum >= 0 => value(sum)
            case Some((count, _)) =>
              SparkScalarAggregateRefresh.exactNumerator(value(index), value(count))
            case None => value(index)
          }
          Alias(Sum(contribution).toAggregateExpression(), "rollup")()
      }
      val input = discriminator
        .map { case (position, key) => Filter(EqualNullSafe(target.output(position), key), target) }
        .getOrElse(target)
      val combined = Aggregate(Nil, measures, input)
      // When the grouping level is hidden, each source row appears once per grouping set.
      val states =
        combined.output.map(value => IntegralDivide(value, Literal(copies), EvalMode.LEGACY))
      val values = calls.zipWithIndex.map {
        case (call, index) =>
          val state = states(index)
          val value = call.aggregateFunction match {
            case _: Count => Coalesce(Seq(state, Literal(0L)))
            case _: Sum => state
            case _: Average =>
              Divide(
                Cast(state, DoubleType),
                Cast(states(averages(index)._1), DoubleType),
                EvalMode.LEGACY)
          }
          Alias(value, target.output(measurePositions(index)).name)()
      }
      Project(values, combined)
    }

    def total(values: LogicalPlan): LogicalPlan = {
      val present = Filter(GreaterThan(values.output(rowCount), Literal(0L)), values)
      val measures = measurePositions.zip(values.output).toMap
      val columns = details.output.zipWithIndex.map {
        case (column, index) =>
          Alias(groupingValues.getOrElse(index, measures(index)), column.name)()
      }
      Project(columns, present)
    }
  }
}
