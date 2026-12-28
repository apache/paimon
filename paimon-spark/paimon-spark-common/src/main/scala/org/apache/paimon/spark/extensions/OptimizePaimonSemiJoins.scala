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

import org.apache.paimon.spark.{PaimonAppendScan, PaimonScan, SparkConnectorOptions, SparkTable}
import org.apache.paimon.spark.util.OptionUtils

import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.plans.{Inner, LeftSemi}
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.execution.datasources.v2.{DataSourceV2Relation, DataSourceV2ScanRelation}
import org.apache.spark.sql.types.{IntegerType, LongType}

/** Reduce repeated matches only where the caller needs membership. Preserve the join order. */
private[spark] object OptimizePaimonSemiJoins extends Rule[LogicalPlan] with PredicateHelper {

  override def apply(plan: LogicalPlan): LogicalPlan = {
    val optimizeIn =
      OptionUtils.getOptionString(SparkConnectorOptions.OPTIMIZE_IN_SUBQUERY_ENABLED).toBoolean
    val deduplicate = OptionUtils
      .getOptionString(SparkConnectorOptions.DEDUPLICATE_SEMI_JOIN_KEYS_ENABLED)
      .toBoolean
    if (
      (!optimizeIn && !deduplicate) || plan.isStreaming || conf.ansiEnabled ||
      conf.joinReorderEnabled
    ) return plan

    plan.transformDown {
      case f @ Filter(condition, child)
          if optimizeIn && condition.deterministic && SubqueryExpression.hasSubquery(condition) &&
            relation(child).exists(partitioned) =>
        f.copy(condition = optimizePredicate(condition))
      case j @ Join(_, right: Project, LeftSemi, Some(cond), JoinHint.NONE)
          if deduplicate && projectedKeys(right, cond) =>
        j.copy(right = Aggregate(right.output, right.output, right))
    }
  }

  // Only inspect positive conjuncts. Neither the IN check nor any lookup moves
  // past another join. A selective filter alone cannot predict key multiplicity.
  private def optimizePredicate(condition: Expression): Expression = condition match {
    case And(l, r) => And(optimizePredicate(l), optimizePredicate(r))
    case in @ InSubquery(Seq(_: Attribute), query) if query.outerAttrs.isEmpty =>
      query.plan match {
        case p @ Project(Seq(key: Attribute), j @ Join(left, right, Inner, Some(on), JoinHint.NONE))
            if left.outputSet.contains(key) && safe(on) &&
              splitConjunctivePredicates(on).exists(connected(left, right, _)) &&
              relation(left).isDefined && relation(right).isDefined =>
          // Only the presence of a matching right row affects membership, including a null key.
          in.copy(query = query.withNewPlan(p.copy(child = j.copy(joinType = LeftSemi))))
        case _ => in
      }
    case _ => condition
  }

  private def relation(p: LogicalPlan): Option[DataSourceV2Relation] = p match {
    case Project(fields, child) if fields.forall(_.isInstanceOf[Attribute]) => relation(child)
    case Filter(condition, child) if safe(condition) => relation(child)
    case r: DataSourceV2Relation if PaimonAppendRelation.ordinaryAppend(r) => Some(r)
    // A subquery can already have a scan at this stage.
    case r: DataSourceV2ScanRelation =>
      r.scan match {
        case s: PaimonScan if PaimonAppendScan.isSimple(s) => relation(r.relation)
        case _ => None
      }
    case _ => None
  }

  private def safe(e: Expression): Boolean =
    e.deterministic && !SubqueryExpression.hasSubquery(e) && canEvaluateWithinJoin(e)

  private def filtered(p: LogicalPlan): Boolean = p.find {
    case Filter(cond, _) =>
      splitConjunctivePredicates(cond).exists {
        case _: IsNotNull => false
        case e => e.references.nonEmpty
      }
    case _ => false
  }.isDefined

  private case class Step(input: LogicalPlan, conditions: Seq[Expression])

  private def steps(p: LogicalPlan): Seq[Step] = p match {
    case Join(left, right, Inner, Some(on), JoinHint.NONE) =>
      steps(left) :+ Step(right, splitConjunctivePredicates(on))
    case Project(fields, j: Join) if fields.forall(_.isInstanceOf[Attribute]) => steps(j)
    case _ => Seq(Step(p, Nil))
  }

  private def connected(left: LogicalPlan, right: LogicalPlan, e: Expression): Boolean = e match {
    case EqualTo(a: Attribute, b: Attribute) =>
      (left.outputSet.contains(a) && right.outputSet.contains(b)) ||
      (left.outputSet.contains(b) && right.outputSet.contains(a))
    case _ => false
  }

  private def partitioned(r: DataSourceV2Relation): Boolean =
    !r.table.asInstanceOf[SparkTable].table.partitionKeys().isEmpty

  private def lookup(fact: LogicalPlan, step: Step): Boolean =
    relation(step.input).exists(r => !partitioned(r)) &&
      step.conditions.size == 1 && connected(fact, step.input, step.conditions.head)

  // Spark lowers INTERSECT to a null-safe semi join. If its right side projects only
  // attributes of one lookup, the fact rows may repeat a small set of dimension values.
  // Deduplicate locally before exchanging those keys. Leave the semi join itself intact.
  private def projectedKeys(right: Project, condition: Expression): Boolean = {
    if (
      right.output.size < 2 || !right.projectList.forall(_.isInstanceOf[Attribute]) ||
      !right.output.forall(a => a.dataType == IntegerType || a.dataType == LongType) ||
      condition.references.intersect(right.outputSet) != right.outputSet ||
      !splitConjunctivePredicates(condition).forall {
        case EqualNullSafe(a: Attribute, b: Attribute) =>
          right.outputSet.contains(a) != right.outputSet.contains(b)
        case _ => false
      }
    ) return false

    val chain = steps(right.child)
    val fact = chain.head.input
    chain.size >= 3 && relation(fact).exists(partitioned) &&
    chain.tail.forall(lookup(fact, _)) && chain.tail.exists(s => filtered(s.input)) &&
    chain.tail.exists(
      s =>
        right.outputSet.subsetOf(s.input.outputSet) &&
          s.conditions.head.references.intersect(right.outputSet).isEmpty)
  }
}
