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
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, AggregateFunction, Average, Complete, Count}
import org.apache.spark.sql.catalyst.plans.Cross
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.types.{DecimalType, IntegerType}

// Spark 4 adds an optional hint to Aggregate. Match the common fields by name.
private[spark] object GlobalAppendAggregate {
  def unapply(p: LogicalPlan): Option[(Seq[NamedExpression], LogicalPlan)] = p match {
    case a: Aggregate if a.groupingExpressions.isEmpty && !PaimonAggregateSupport.hasHint(a) =>
      Some(a.aggregateExpressions -> a.child)
    case _ => None
  }

  // Reused Columns can share both a result ID and the function's partial buffer attributes.
  def filtered(a: AggregateExpression, filter: Expression): AggregateExpression = {
    val fresh = a.aggregateFunction.clone().asInstanceOf[AggregateFunction]
    fresh.toAggregateExpression(a.isDistinct, Some(filter))
  }
}

/** Share the scan before individual subqueries prune columns and push down filters. */
private[spark] object MergeRangeAggregates extends Rule[LogicalPlan] {

  private case class Candidate(
      scalar: ScalarSubquery,
      aggregate: AggregateExpression,
      condition: Expression,
      source: DataSourceV2Relation)

  override def apply(plan: LogicalPlan): LogicalPlan = plan match {
    case _
        if !OptionUtils
          .getOptionString(SparkConnectorOptions.MERGE_RANGE_AGGREGATES_ENABLED)
          .toBoolean =>
      plan
    case p: Project
        if p.resolved && !p.isStreaming && !conf.ansiEnabled &&
          conf.subqueryReuseEnabled && p.projectList.forall(_.deterministic) =>
      // Limit generated code and skip projections where even one subquery is unsupported.
      val scalars = p.projectList.flatMap(_.collect { case s: ScalarSubquery => s })
      if (scalars.size < 2 || scalars.size > 32) return p
      val inputs = scalars.flatMap(candidate)
      if (inputs.size != scalars.size) return p
      val base = inputs.head.source
      if (!inputs.forall(i => sameSource(base, i.source))) return p

      val mapped = inputs.map {
        i =>
          val attrs = AttributeMap(i.source.output.zip(base.output))
          def rebind(e: Expression): Expression = e.transform { case a: Attribute => attrs(a) }
          val agg = rebind(i.aggregate).asInstanceOf[AggregateExpression]
          GlobalAppendAggregate.filtered(agg, rebind(i.condition))
      }
      val predicates = mapped.flatMap(_.filter).distinct
      val keys = AttributeSet(predicates)
      if (
        keys.size != 1 || mapped.groupBy(_.filter).values.exists(_.size < 2) ||
        !PaimonAppendRelation.canMergeScans(base, keys, AttributeSet(mapped) -- keys)
      ) return p
      val aliases = mapped.zipWithIndex.map { case (a, i) => Alias(a, s"range_$i")() }
      val aggregate = Aggregate(Nil, aliases, Filter(predicates.reduceLeft(Or), base))
      val replacements = scalars.map(_.exprId).zip(aggregate.output).toMap
      val fields = p.projectList.map {
        field =>
          field
            .transform { case s: ScalarSubquery => replacements(s.exprId) }
            .asInstanceOf[NamedExpression]
      }
      // A global aggregate always emits one row, including when the filtered input is empty.
      val result = Project(fields, Join(p.child, aggregate, Cross, None, JoinHint.NONE))
      if (result.resolved && result.schema == p.schema) result else p
    case _ => plan
  }

  private def sameSource(base: DataSourceV2Relation, other: DataSourceV2Relation): Boolean = {
    base.catalog == other.catalog && base.identifier == other.identifier &&
    base.options == other.options && base.table == other.table &&
    base.schema == other.schema && base.sameResult(other)
  }

  private def candidate(s: ScalarSubquery): Option[Candidate] = s.plan match {
    case GlobalAppendAggregate(Seq(Alias(a: AggregateExpression, _)), Filter(cond, child))
        if s.children.isEmpty && !s.plan.isStreaming && a.mode == Complete &&
          !a.isDistinct && a.filter.isEmpty && supported(a) =>
      val range = PaimonAggregateSupport.normalizeRanges(cond)
      if (!isRange(range)) return None
      stripAlias(child) match {
        case r: DataSourceV2Relation
            if PaimonAppendRelation.ordinaryAppend(r) &&
              a.references.subsetOf(r.outputSet) && range.references.subsetOf(r.outputSet) =>
          Some(Candidate(s, a, range, r))
        case _ => None
      }
    case _ => None
  }

  private def stripAlias(plan: LogicalPlan): LogicalPlan = plan match {
    case alias: SubqueryAlias => stripAlias(alias.child)
    case _ => plan
  }

  private def supported(a: AggregateExpression): Boolean = a.aggregateFunction match {
    case Count(Seq(Literal(1, IntegerType))) => true
    case avg: Average =>
      avg.child.isInstanceOf[Attribute] && avg.child.dataType.isInstanceOf[DecimalType]
    case _ => false
  }

  private def isRange(e: Expression): Boolean = e match {
    case And(
          GreaterThanOrEqual(left: Attribute, Literal(_: Int, IntegerType)),
          LessThanOrEqual(right: Attribute, Literal(_: Int, IntegerType))) =>
      left.dataType == IntegerType && left.semanticEquals(right)
    case _ => false
  }
}
