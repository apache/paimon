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

package org.apache.paimon.spark.extensions

import org.apache.paimon.spark.SparkConnectorOptions
import org.apache.paimon.spark.util.OptionUtils

import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, Average, Complete, Count}
import org.apache.spark.sql.catalyst.plans.{Cross, Inner}
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.types.{DecimalType, NumericType}

/**
 * Combine products of single-row aggregates before column pruning and filter pushdown give each
 * input a different scan. Preserve the shared predicates outside the aggregate so that Catalyst
 * still sees join keys and Paimon can prune files.
 */
private[spark] object MergeFilteredAggregates extends Rule[LogicalPlan] with PredicateHelper {

  override def apply(plan: LogicalPlan): LogicalPlan = {
    if (
      !OptionUtils
        .getOptionString(SparkConnectorOptions.MERGE_FILTERED_AGGREGATES_ENABLED)
        .toBoolean ||
      !plan.resolved || plan.isStreaming || conf.ansiEnabled || !conf.subqueryReuseEnabled
    ) {
      return plan
    }
    plan.transformDown {
      case join: Join if product(join) => combine(join).getOrElse(join)
    }
  }

  private def product(j: Join): Boolean =
    (j.joinType == Cross || j.joinType == Inner) && j.condition.isEmpty && j.hint == JoinHint.NONE

  private def flatten(p: LogicalPlan): Seq[LogicalPlan] = p match {
    case j: Join if product(j) => flatten(j.left) ++ flatten(j.right)
    case _ => Seq(p)
  }

  private case class Branch(fields: Seq[Alias], predicates: Seq[Expression], input: LogicalPlan)

  private def branch(p: LogicalPlan): Option[Branch] = p match {
    case GlobalAppendAggregate(fields, child) if fields.forall(supported) && allowedInput(child) =>
      val predicates = child.collect { case Filter(c, _) => splitConjunctivePredicates(c) }.flatten
      // Keep join conditions in the input compared by sameResult. In particular, a shared
      // tenant key must not turn different composite join keys into a residual OR.
      val input = child.transformUp {
        case Project(_, c) => c
        case Filter(_, c) => c
      }
      Some(Branch(fields.map(_.asInstanceOf[Alias]), predicates, input))
    case _ => None
  }

  private def combine(join: Join): Option[LogicalPlan] = {
    val children = flatten(join)
    if (children.length > 16) return None
    val branches = children.flatMap(branch)
    if (
      branches.length != children.length || branches.forall(_.fields.isEmpty) ||
      branches.map(_.fields.size).sum > 32
    ) return None
    val input = branches.head.input
    if (!branches.tail.forall(b => sameInputs(input, b.input))) {
      return None
    }

    val normalized: Seq[Branch] = branches.map {
      b =>
        val attrs = AttributeMap(b.input.output.zip(input.output))
        def rebind(e: Expression): Expression =
          e.transform { case a: Attribute => attrs(a) }
        b.copy(
          fields = b.fields.map(a => rebind(a).asInstanceOf[Alias]),
          predicates = b.predicates.map(rebind))
    }
    val common = normalized.map(_.predicates).reduceLeft(_.intersect(_))
    val residuals = normalized.flatMap(_.predicates.diff(common).reduceLeftOption(And))
    if (residuals.exists(_.references.isEmpty) || residuals.distinct.size != branches.size)
      return None
    val keys = AttributeSet(residuals)
    val relations = sources(input)
    if (!relations.exists(r => keys.subsetOf(r.outputSet))) return None
    // Only predicate columns used by every branch are guaranteed to survive pruning.
    val shared = normalized.map(b => AttributeSet(b.predicates)).reduceLeft(_ intersect _)
    val extra = (keys ++ AttributeSet(normalized.flatMap(_.fields))) -- shared
    if (!relations.forall(PaimonAppendRelation.canMergeScans(_, keys, extra))) return None

    val fields = normalized.zip(residuals).flatMap {
      case (b, filter) =>
        b.fields.map {
          alias =>
            val agg = alias.child.asInstanceOf[AggregateExpression]
            alias
              .withNewChildren(Seq(GlobalAppendAggregate.filtered(agg, filter)))
              .asInstanceOf[NamedExpression]
        }
    }
    val predicate = (common :+ residuals.reduceLeft(Or)).reduceLeft(And)
    val result = Aggregate(Nil, fields, Filter(predicate, input))
    Option(result).filter(r => r.resolved && r.schema == join.schema)
  }

  private def sources(p: LogicalPlan): Seq[DataSourceV2Relation] =
    p.collect { case r: DataSourceV2Relation => r }

  private def sameInputs(a: LogicalPlan, b: LogicalPlan): Boolean = {
    val left = sources(a)
    val right = sources(b)
    a.schema == b.schema && a.sameResult(b) && left.size == right.size &&
    left.zip(right).forall {
      case (l, r) =>
        l.table == r.table && l.catalog == r.catalog &&
        l.identifier == r.identifier && l.options == r.options
    }
  }

  private def allowedInput(p: LogicalPlan): Boolean = p match {
    case Project(cols, child) => cols.forall(_.isInstanceOf[Attribute]) && allowedInput(child)
    case Filter(c, child) => simple(c) && allowedInput(child)
    case Join(left, right, Inner, Some(on), JoinHint.NONE) =>
      splitConjunctivePredicates(on).forall {
        case EqualTo(l: Attribute, r: Attribute) =>
          (left.outputSet.contains(l) && right.outputSet.contains(r)) ||
          (left.outputSet.contains(r) && right.outputSet.contains(l))
        case _ => false
      } && allowedInput(left) && allowedInput(right)
    case r: DataSourceV2Relation => PaimonAppendRelation.ordinaryAppend(r)
    case _ => false
  }

  // Hoisting a predicate can expose rows skipped by a branch. Expressions can retain ANSI
  // evaluation even after the session switches to legacy mode.
  private def simple(e: Expression): Boolean = {
    val safe = e match {
      case _: Literal | _: AttributeReference | _: And | _: Or | _: BinaryComparison |
          _: IsNotNull =>
        true
      case a: Add => a == new Add(a.left, a.right)
      case s: Subtract => s == new Subtract(s.left, s.right)
      case c: Cast => !c.ansiEnabled && c.dataType.isInstanceOf[NumericType]
      case _ => false
    }
    safe && e.children.forall(simple)
  }

  private def supported(e: NamedExpression): Boolean = e match {
    case Alias(a: AggregateExpression, _) if a.mode == Complete && a.filter.isEmpty =>
      a.aggregateFunction match {
        case Count(Seq(_: Attribute)) => true
        case Count(Seq(Literal(1, _))) => !a.isDistinct
        case avg: Average =>
          !a.isDistinct && avg.child.isInstanceOf[Attribute] &&
          avg.child.dataType.isInstanceOf[DecimalType]
        case _ => false
      }
    case _ => false
  }
}
