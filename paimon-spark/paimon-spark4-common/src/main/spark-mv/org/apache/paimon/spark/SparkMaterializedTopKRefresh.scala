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
import org.apache.spark.sql.catalyst.expressions.{Alias, And, Ascending, AttributeReference, EqualNullSafe, EqualTo, Expression, GreaterThan, IsNotNull, IsNull, LessThan, LessThanOrEqual, Literal, NamedExpression, Not, NullsFirst, NullsLast, Or, RowNumber, SortOrder, WindowExpression}
import org.apache.spark.sql.catalyst.expressions.aggregate.Count
import org.apache.spark.sql.catalyst.planning.PhysicalOperation
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, Filter, GlobalLimit, Limit, LocalLimit, LogicalPlan, Offset, Project, Sort, Window}
import org.apache.spark.sql.types.IntegerType

import scala.util.Try

/** Bounds the source scan used to refresh a global top-K result. */
private[spark] object SparkMaterializedTopKRefresh {

  def bind(query: LogicalPlan): Option[Prefix] =
    rowNumber(query).orElse(orderedPrefix(query))

  private def orderedPrefix(query: LogicalPlan): Option[Prefix] =
    orderedLimit(query).filter(limit => supportedOrder(limit.sort.order)).flatMap {
      limit =>
        Try(limit.global.limitExpr.eval()).toOption.collect {
          case size: Int if size > 0 =>
            val keys = limit.sort.order.map(sort => outputIndex(query.output, sort.child))
            new Prefix(query, limit.sort, limit.sort.order, size, keys, -1)
        }
    }

  def orderedLimitOperators(query: LogicalPlan): Seq[LogicalPlan] =
    orderedLimit(query).map(limit => Seq(limit.global, limit.local, limit.sort)).getOrElse(Nil)

  def partitionedRowNumberWindow(query: LogicalPlan): Option[Window] = query match {
    case PhysicalOperation(_, filters, window: Window)
        if window.partitionSpec.nonEmpty && supportedOrder(window.orderSpec) &&
          window.partitionSpec.forall {
            case key: AttributeReference => SparkMaterializedQueryRefresh.canPushKeyFilter(key)
            case _ => false
          } =>
      rowNumberAlias(window)
        .filter(
          alias => filters.exists(filter => rankLimit(filter).exists(_._1.exprId == alias.exprId)))
        .map(_ => window)
    case _ => None
  }

  def firstRowWindow(query: LogicalPlan): Option[Window] = query match {
    case PhysicalOperation(_, filters, window: Window)
        if window.partitionSpec.nonEmpty && window.orderSpec.nonEmpty &&
          window.orderSpec.forall(_.child.isInstanceOf[AttributeReference]) =>
      rowNumberAlias(window)
        .filter {
          alias =>
            val rank = alias.toAttribute
            filters.exists {
              case EqualTo(left, right) =>
                (left.semanticEquals(rank) && right == Literal(1)) ||
                (right.semanticEquals(rank) && left == Literal(1))
              case filter =>
                rankLimit(filter).exists {
                  case (key, limit) => key.exprId == rank.exprId && limit == 1
                }
            }
        }
        .map(_ => window)
    case _ => None
  }

  private case class OrderedLimit(global: GlobalLimit, local: LocalLimit, sort: Sort)

  private def orderedLimit(query: LogicalPlan): Option[OrderedLimit] = {
    def withoutProjects(plan: LogicalPlan): LogicalPlan = plan match {
      case project: Project => withoutProjects(project.child)
      case _ => plan
    }
    withoutProjects(query) match {
      case global @ GlobalLimit(size, local @ LocalLimit(localSize, input))
          if size.foldable && size.dataType == IntegerType && size.semanticEquals(localSize) =>
        // Spark has already checked that the limit evaluates to a nonnegative integer.
        // The analyzer may add a projection to hide unselected ORDER BY columns.
        withoutProjects(input) match {
          case sort: Sort if sort.global && sort.order.nonEmpty =>
            Some(OrderedLimit(global, local, sort))
          case _ => None
        }
      case _ => None
    }
  }

  private def rowNumber(query: LogicalPlan): Option[Prefix] =
    rowNumberLimit(query).collect {
      case RowNumberLimit(window, projects, rank, limit) if window.partitionSpec.isEmpty =>
        val keys = window.orderSpec.map(sort => outputIndex(projects, sort.child))
        new Prefix(query, window, window.orderSpec, limit, keys, outputIndex(projects, rank))
    }

  private case class RowNumberLimit(
      window: Window,
      projects: Seq[NamedExpression],
      rank: AttributeReference,
      limit: Int)

  private def rowNumberLimit(query: LogicalPlan): Option[RowNumberLimit] = query match {
    case PhysicalOperation(projects, Seq(filter), window: Window)
        if supportedOrder(window.orderSpec) =>
      for {
        alias <- rowNumberAlias(window)
        (rank, limit) <- rankLimit(filter)
        if rank.exprId == alias.exprId
      } yield RowNumberLimit(window, projects, rank, limit)
    case _ => None
  }

  private def rowNumberAlias(window: Window): Option[Alias] = window.windowExpressions match {
    case Seq(alias @ Alias(WindowExpression(_: RowNumber, _), _)) => Some(alias)
    case _ => None
  }

  private def rankLimit(filter: Expression): Option[(AttributeReference, Int)] = filter match {
    case LessThanOrEqual(rank: AttributeReference, Literal(limit: Int, IntegerType)) if limit > 0 =>
      Some(rank -> limit)
    case LessThan(rank: AttributeReference, Literal(limit: Int, IntegerType)) if limit > 1 =>
      Some(rank -> (limit - 1))
    case _ => None
  }

  private def supportedOrder(order: Seq[SortOrder]): Boolean = order.nonEmpty && order.forall {
    sort =>
      sort.child.isInstanceOf[AttributeReference] &&
      SparkMaterializedQueryRefresh.canPushKeyFilter(sort.child)
  }

  private def outputIndex(projects: Seq[NamedExpression], key: Expression): Int =
    projects.indexWhere {
      case alias: Alias => alias.child.semanticEquals(key)
      case value => value.semanticEquals(key)
    }

  final class Prefix private[SparkMaterializedTopKRefresh] (
      query: LogicalPlan,
      operator: LogicalPlan,
      order: Seq[SortOrder],
      limit: Int,
      targetKeys: Seq[Int],
      targetRank: Int) {

    val input: LogicalPlan = operator.children.head

    def previousBound(
        target: LogicalPlan,
        previous: => LogicalPlan,
        take: LogicalPlan => Option[InternalRow]): Option[Expression] = {
      val cutoff = if (targetKeys.contains(-1)) {
        take(cutoffPlan(previous, order, limit))
      } else {
        val keys = targetKeys.map(target.output)
        if (targetRank >= 0) {
          val last = Filter(EqualTo(target.output(targetRank), Literal(limit)), target)
          take(Project(keys, last))
        } else {
          take(cutoffPlan(target, onKeys(order, keys), limit))
        }
      }
      cutoff.map(atOrBefore(order, _))
    }

    def refresh(
        current: LogicalPlan,
        previousBound: Option[Expression],
        take: LogicalPlan => Option[InternalRow]): LogicalPlan = {
      def cutoff(input: LogicalPlan, needed: Int): Option[Expression] =
        take(cutoffPlan(input, order, needed)).map(atOrBefore(order, _))

      val bound = previousBound match {
        case Some(previous) =>
          val prefix = Filter(previous, current)
          // Use key-only scans to find the new boundary and fill vacancies from the tail.
          cutoff(prefix, limit).orElse {
            val missing = limit - countPrefix(prefix, take)
            cutoff(Filter(Not(previous), current), missing)
          }
        case None => cutoff(current, limit)
      }
      val selected = bound.map(Filter(_, current)).getOrElse(current)
      query.transformDown {
        case node if node eq operator => operator.withNewChildren(Seq(selected))
      }
    }
  }

  private def countPrefix(input: LogicalPlan, take: LogicalPlan => Option[InternalRow]): Int = {
    val count = Alias(Count(Seq(Literal(1))).toAggregateExpression(), "prefix_size")()
    take(Aggregate(Nil, Seq(count), Project(Nil, input))).get.getLong(0).toInt
  }

  private def onKeys(order: Seq[SortOrder], keys: Seq[Expression]): Seq[SortOrder] =
    order.zip(keys).map { case (sort, key) => sort.copy(child = key, sameOrderExpressions = Nil) }

  private def cutoffPlan(input: LogicalPlan, order: Seq[SortOrder], limit: Int): LogicalPlan = {
    val keys = order.zipWithIndex.map {
      case (sort, index) => Alias(sort.child, s"sort_key_$index")()
    }
    val ordering = onKeys(order, keys.map(_.toAttribute))
    val prefix = Limit(Literal(limit), Sort(ordering, global = true, Project(keys, input)))
    if (limit == 1) prefix else Offset(Literal(limit - 1), prefix)
  }

  private def atOrBefore(order: Seq[SortOrder], cutoff: InternalRow): Expression =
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
        // Keep every tie at the boundary so Spark can choose the new prefix.
        Or(earlier, And(EqualNullSafe(key, bound), remaining))
    }
}
