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
    plan.resolveOperatorsDown {
      case join: Join if product(join) => combine(join).getOrElse(join)
    }
  }

  private def product(j: Join): Boolean =
    (j.joinType == Cross || j.joinType == Inner) && j.condition.isEmpty && j.hint == JoinHint.NONE

  private def flatten(p: LogicalPlan): Seq[LogicalPlan] = p match {
    case j: Join if product(j) => flatten(j.left) ++ flatten(j.right)
    case a: SubqueryAlias => flatten(a.child)
    case _ => Seq(p)
  }

  private case class Branch(fields: Seq[Alias], predicates: Seq[Expression], input: LogicalPlan)

  private def branch(p: LogicalPlan): Option[Branch] = p match {
    case GlobalAppendAggregate(fields, Filter(condition, input))
        if fields.nonEmpty && fields.forall(supported) && allowedInput(input) =>
      val predicate = PaimonAggregateSupport.normalizeRanges(condition)
      if (!simple(predicate) || !predicate.references.subsetOf(input.outputSet)) return None
      Some(Branch(fields.map(_.asInstanceOf[Alias]), splitConjunctivePredicates(predicate), input))
    case _ => None
  }

  private def combine(join: Join): Option[LogicalPlan] = {
    val children = flatten(join)
    if (children.length > 16) return None
    val branches = children.flatMap(branch)
    if (branches.length != children.length || branches.map(_.fields.size).sum > 32) return None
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
    // Never introduce a Cartesian product below the aggregate.
    if (!connected(input, common)) return None
    val residuals = normalized.flatMap(_.predicates.diff(common).reduceLeftOption(And))
    if (residuals.exists(_.references.isEmpty) || residuals.distinct.size != branches.size)
      return None
    val keys = AttributeSet(residuals)
    // Spark can prune unused aggregate outputs. Count only columns used in every
    // branch predicate as shared, even when the aggregate lists are identical.
    val shared = normalized.map(b => AttributeSet(b.predicates)).reduceLeft(_ intersect _)
    val extra = (keys ++ AttributeSet(normalized.flatMap(_.fields))) -- shared
    if (!sources(input).forall(PaimonAppendRelation.canMergeScans(_, keys, extra))) return None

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
    if (result.resolved && result.schema == join.schema) {
      // Later DataFrame operations may reference qualifiers stripped by flatten.
      Some(Project(join.output, result))
    } else None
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

  private def connected(plan: LogicalPlan, common: Seq[Expression]): Boolean = plan match {
    case a: SubqueryAlias => connected(a.child, common)
    case j: Join =>
      common.exists {
        case EqualTo(l: Attribute, r: Attribute) =>
          (j.left.outputSet.contains(l) && j.right.outputSet.contains(r)) ||
          (j.left.outputSet.contains(r) && j.right.outputSet.contains(l))
        case _ => false
      } && connected(j.left, common) && connected(j.right, common)
    case _ => true
  }

  private def allowedInput(p: LogicalPlan): Boolean = p match {
    case a: SubqueryAlias => allowedInput(a.child)
    case j: Join if product(j) => allowedInput(j.left) && allowedInput(j.right)
    case r: DataSourceV2Relation => PaimonAppendRelation.ordinaryAppend(r)
    case _ => false
  }

  // Hoisting a predicate can expose rows skipped by a branch. Expressions can retain ANSI
  // evaluation even after the session switches to legacy mode.
  private def simple(e: Expression): Boolean = {
    val safe = e match {
      case _: Literal | _: AttributeReference | _: And | _: Or | _: BinaryComparison => true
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
