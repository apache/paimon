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

import org.apache.paimon.spark.{PaimonScan, SparkTable}

import org.apache.spark.sql.SparkSessionExtensions
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.plans.{Inner, LeftSemi}
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.trees.TreeNodeTag
import org.apache.spark.sql.execution.datasources.v2.{DataSourceV2Relation, DataSourceV2ScanRelation}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{IntegerType, LongType}

/**
 * Attach filtered lookups before joining two large inputs on a compound predicate. Do not override
 * hints or CBO join order.
 */
class PaimonJoinExtensions extends (SparkSessionExtensions => Unit) {
  override def apply(extensions: SparkSessionExtensions): Unit = {
    extensions.injectPreCBORule(_ => PushDownLookupJoins)
    extensions.injectPlannerStrategy(spark => new PaimonJoinStrategy(spark))
  }
}

private[spark] object PushDownLookupJoins extends Rule[LogicalPlan] with PredicateHelper {

  private val reordered = TreeNodeTag[Boolean]("paimon.lookupJoins.reordered")

  override def apply(plan: LogicalPlan): LogicalPlan = {
    if (plan.isStreaming || conf.ansiEnabled || conf.joinReorderEnabled) return plan
    // Subqueries can already have planned their V2 scans. Compare at the same
    // logical stage without modifying the actual subquery or its pushed filters.
    lazy val nested = plan.subqueriesAll.flatMap {
      sub =>
        sub
          .transformUp {
            case r: DataSourceV2ScanRelation
                if r.scan.isInstanceOf[PaimonScan] && r.sameOutput(r.relation) =>
              r.relation
          }
          .collect {
            case j: Join if j.joinType == Inner && j.hint == JoinHint.NONE => j
          }
    }
    plan.transformDown {
      case a: Aggregate
          if a.groupingExpressions.nonEmpty &&
            (a.groupingExpressions ++ a.aggregateExpressions).forall(_.isInstanceOf[Attribute]) =>
        a.child match {
          case p @ Project(attrs, j: Join)
              if attrs.forall(_.isInstanceOf[Attribute]) &&
                p.references.subsetOf(j.left.outputSet) && distinctProbe(j) =>
            val right = Aggregate(j.right.output, j.right.output, j.right)
            a.copy(child = p.copy(child = j.copy(right = right, joinType = LeftSemi)))
          case _ => a
        }
      case j: Join if eligible(j) => reorder(j, nested).getOrElse(j)
      case j @ Join(_, right: Project, LeftSemi, Some(cond), JoinHint.NONE)
          if projectedKeys(right, cond) =>
        j.copy(right = Aggregate(right.output, right.output, right))
    }
  }

  private def eligible(j: Join): Boolean =
    j.joinType == Inner && j.hint == JoinHint.NONE && j.condition.isDefined &&
      j.getTagValue(reordered).isEmpty

  private def relation(p: LogicalPlan): Option[DataSourceV2Relation] = p match {
    case Project(fields, child) if fields.forall(_.isInstanceOf[Attribute]) => relation(child)
    case Filter(condition, child) if safe(condition) => relation(child)
    case r: DataSourceV2Relation if PaimonAppendRelation.ordinaryAppend(r) => Some(r)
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
    case j: Join if eligible(j) =>
      steps(j.left) :+ Step(j.right, splitConjunctivePredicates(j.condition.get))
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

  // A distinct projection of left attributes only needs to know if a right key exists.
  // Restrict key aggregation to single-key fact scans opposite a filtered dimension.
  private def distinctProbe(j: Join): Boolean = {
    if (
      !eligible(j) || j.right.output.size != 1 || !relation(j.right).exists(partitioned) ||
      filtered(j.right) || !connected(j.left, j.right, j.condition.get)
    ) return false
    val t = j.right.output.head.dataType
    if (t != IntegerType && t != LongType) return false

    // Before V2 pushdown we cannot ask the left input for statistics. A semi
    // join cannot broadcast its left side, so leave that choice to Spark
    // whenever static or adaptive planning can select a broadcast join.
    if (
      conf.autoBroadcastJoinThreshold >= 0 ||
      (conf.adaptiveExecutionEnabled &&
        conf.getConf(SQLConf.ADAPTIVE_AUTO_BROADCASTJOIN_THRESHOLD).exists(_ >= 0))
    ) return false

    val chain = steps(j.left)
    chain.size >= 2 && chain.forall(
      s => relation(s.input).isDefined && s.conditions.forall(safe)) &&
    chain.exists {
      s =>
        j.condition.get.references.intersect(s.input.outputSet).nonEmpty &&
        filtered(s.input) && relation(s.input).exists(r => !partitioned(r))
    }
  }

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

  // When IN and EXISTS are still represented as filters, let the independent
  // dimension filters shrink the probe side before Spark builds the semi/anti joins.
  private def deferChecks(join: Join, chain: Seq[Step]): Option[LogicalPlan] = {
    val (condition, fact) = chain.head.input match {
      case Project(cols, Filter(cond, child)) if cols.forall(_.isInstanceOf[Attribute]) =>
        (cond, child)
      case Filter(cond, child) => (cond, child)
      case _ => return None
    }
    if (!SubqueryExpression.hasSubquery(condition) || !condition.deterministic) return None
    val (checks, local) =
      splitConjunctivePredicates(condition).partition(SubqueryExpression.hasSubquery)
    if (
      !local.forall(safe) || !checks.forall {
        case e: Exists => e.references.nonEmpty && simpleSubquery(e.plan)
        case Not(e: Exists) => e.references.nonEmpty && simpleSubquery(e.plan)
        case InSubquery(Seq(_: Attribute), query) =>
          query.outerAttrs.isEmpty && simpleSubquery(query.plan)
        case _ => false
      }
    ) return None

    if (!relation(fact).exists(partitioned)) return None
    if (!chain.tail.forall(step => lookup(fact, step) && filtered(step.input))) return None

    val left = local.reduceLeftOption(And).map(Filter(_, fact)).getOrElse(fact)
    val joined = chain.tail.foldLeft(left: LogicalPlan) {
      (l, step) => Join(l, step.input, Inner, step.conditions.headOption, JoinHint.NONE)
    }
    val predicates = checks.map {
      case InSubquery(values, query) => InSubquery(values, query.withNewPlan(keyOnly(query.plan)))
      case check => check
    }
    val result = Project(join.output, Filter(predicates.reduceLeft(And), joined))
    if (result.resolved) Some(result) else None
  }

  private def simpleSubquery(plan: LogicalPlan): Boolean = plan match {
    case Project(cols, child) if cols.forall {
          case _: Attribute | Alias(_: Literal, _) => true
          case _ => false
        } =>
      simpleSubquery(child)
    case Filter(cond, child) if safe(cond) => simpleSubquery(child)
    case j: Join if eligible(j) && j.condition.forall(safe) =>
      simpleSubquery(j.left) && simpleSubquery(j.right)
    case r: DataSourceV2Relation => relation(r).isDefined
    case r: DataSourceV2ScanRelation if r.scan.isInstanceOf[PaimonScan] =>
      relation(r.relation).isDefined
    case _ => false
  }

  // A positive IN only needs the set of keys (including null). Repeated matches on the
  // unprojected side cannot add a key. The right side of a semi join is also existence-only.
  private def keyOnly(plan: LogicalPlan): LogicalPlan = plan match {
    case Project(Seq(key: Attribute), j: Join)
        if j.left.outputSet.contains(key) &&
          splitConjunctivePredicates(j.condition.get).exists(connected(j.left, j.right, _)) =>
      Project(Seq(key), j.copy(right = keyOnly(j.right), joinType = LeftSemi))
    case _ => plan
  }

  // A grouped key lookup can stay in place while moving a separate, filtered dimension.
  // Keep the aggregate and its post-aggregate filter together with the original join.
  private def groupedKeys(plan: LogicalPlan): Boolean = plan match {
    case Project(Seq(k: Attribute), Filter(c, a: Aggregate)) =>
      a.groupingExpressions match {
        case Seq(g: Attribute) =>
          k.semanticEquals(g) && safe(c) && simpleSubquery(a.child) &&
          a.aggregateExpressions.forall(e => e.deterministic && !SubqueryExpression.hasSubquery(e))
        case _ => false
      }
    case _ => false
  }

  private def reorder(join: Join, nested: => Seq[Join]): Option[LogicalPlan] = {
    val chain = steps(join)
    if (chain.size < 3 || chain.size > 32) return None
    if (chain(1).conditions.size < 2) return deferChecks(join, chain)
    if (!chain.take(2).forall(s => relation(s.input).isDefined)) return None
    if (!chain.drop(2).forall(s => relation(s.input).isDefined || groupedKeys(s.input))) return None
    if (!chain.forall(_.conditions.forall(safe))) return None
    val first = chain.head.input
    val second = chain(1).input
    if (!chain(1).conditions.exists(connected(first, second, _))) return None

    var left = first
    var right = second
    var remaining = chain.flatMap(_.conditions)
    val deferred = Seq.newBuilder[LogicalPlan]
    val wanted = join.outputSet

    // Consume each conjunct exactly once. A predicate spanning both sides becomes a key
    // or a residual of the final join once all its attributes are available.
    def attach(l: LogicalPlan, r: LogicalPlan): LogicalPlan = {
      val available = l.outputSet ++ r.outputSet
      val (ready, pending) = remaining.partition(_.references.subsetOf(available))
      remaining = pending
      val next = Join(l, r, Inner, ready.reduceLeftOption(And), JoinHint.NONE)
      // A Project wraps the new tree. Visiting its joins again could swap two compound
      // joins back and forth indefinitely. Only tag nodes created by this rule.
      next.setTagValue(reordered, true)
      val required = wanted ++ AttributeSet(pending.flatMap(_.references))
      val fields = next.output.filter(required.contains)
      if (fields.size == next.output.size) next else Project(fields, next)
    }

    // A scalar subquery may already have planned the same compound join on a shared CTE.
    // Once a lookup has exposed that input here, pushing a branch-specific filter below the
    // exchange can duplicate a fact scan. Leave further lookups above it. Spark still checks
    // physical plan equivalence before actually reusing an exchange.
    lazy val keys = chain(1).conditions.reduceLeft(And)
    def matchesSubquery: Boolean = {
      if (!conf.exchangeReuseEnabled || ((left eq first) && (right eq second)) || nested.isEmpty) {
        return false
      }
      // Inlining a CTE can allocate fresh expression IDs for either reference.
      // Compare the whole join, including its filters and normalized condition.
      val compound = Join(left, right, Inner, Some(keys), JoinHint.NONE)
      nested.exists(_.sameResult(compound))
    }

    chain.drop(2).foreach {
      step =>
        val lookup = step.input
        val local = step.conditions.exists(connected(first, lookup, _))
        val remote = step.conditions.exists(connected(second, lookup, _))
        val dimension = relation(lookup)
        if (
          local != remote && dimension.exists(r => !partitioned(r)) &&
          (filtered(lookup) || step.conditions.length > 1) && !matchesSubquery
        ) {
          if (local) left = attach(left, lookup)
          else right = attach(right, lookup)
        } else {
          deferred += lookup
        }
    }
    if ((left eq first) && (right eq second)) return None
    val rebuilt = deferred.result().foldLeft(attach(left, right))(attach)
    if (remaining.nonEmpty || !rebuilt.resolved || !wanted.subsetOf(rebuilt.outputSet)) None
    else Some(Project(join.output, rebuilt))
  }
}
