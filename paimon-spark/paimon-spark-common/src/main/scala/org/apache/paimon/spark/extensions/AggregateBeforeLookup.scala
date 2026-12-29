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

import org.apache.paimon.spark.{SparkConnectorOptions, SparkTable}
import org.apache.paimon.spark.catalyst.Compatibility
import org.apache.paimon.spark.read.PaimonStatistics
import org.apache.paimon.spark.util.OptionUtils
import org.apache.paimon.table.AppendOnlyFileStoreTable
import org.apache.paimon.table.source.snapshot.TimeTravelUtil

import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, Complete, Count, Sum}
import org.apache.spark.sql.catalyst.optimizer.DecimalAggregates
import org.apache.spark.sql.catalyst.plans.Inner
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.types.{DecimalType, IntegerType, LongType, NumericType, StringType}

import scala.util.Try

/** Compute subtotals before a lookup and aggregate again to preserve join multiplicity. */
private[spark] object AggregateBeforeLookup extends Rule[LogicalPlan] with PredicateHelper {

  override def apply(plan: LogicalPlan): LogicalPlan = {
    if (
      !OptionUtils
        .getOptionString(SparkConnectorOptions.AGGREGATE_BEFORE_LOOKUP_ENABLED)
        .toBoolean ||
      plan.isStreaming || conf.ansiEnabled || conf.joinReorderEnabled
    ) return plan
    plan.transformUp {
      case a: Aggregate if a.groupingExpressions.nonEmpty && !PaimonAggregateSupport.hasHint(a) =>
        rewrite(a).getOrElse(a)
    }
  }

  private def rewrite(a: Aggregate): Option[LogicalPlan] = {
    val (root, computed) = a.child match {
      case Project(cols, j: Join) =>
        val derived = cols.filterNot(_.isInstanceOf[Attribute])
        if (
          !derived.forall {
            case Alias(s: Substring, _) =>
              s.children.forall(simple(_, wide = false)) && s.references.subsetOf(j.right.outputSet)
            case _ => false
          }
        ) return None
        (j, derived)
      case j: Join => (j, Nil)
      case _ => return None
    }
    if (!equiJoin(root) || appendTable(root.right).isEmpty) return None
    val keys = a.groupingExpressions.collect { case k: Attribute => k }
    if (keys.size != a.groupingExpressions.size) return None
    val byLastKey =
      keys.exists(k => root.right.outputSet.contains(k) && root.references.contains(k))
    val (join, fact, lookup) =
      if (byLastKey) (root, root.left, root.right)
      else {
        if (computed.nonEmpty) return None
        val first = root.left match {
          case Project(cols, j: Join) if cols.forall(_.isInstanceOf[Attribute]) => j
          case j: Join => j
          case _ => return None
        }
        val labels = keys.filter(_.dataType == StringType)
        val columns =
          if (keys.size == 1 && first.references.contains(keys.head)) keys
          else if (labels.size >= 2 && keys.exists(root.right.outputSet.contains)) labels
          else return None
        val (input, dim) =
          if (first.left.outputSet.contains(columns.head)) (first.right, first.left)
          else (first.left, first.right)
        if (
          !equiJoin(first) || !columns.forall(dim.outputSet.contains) || appendTable(dim).isEmpty ||
          !partitionedOn(input, root.references)
        ) return None
        (first, input, dim)
      }
    val measures = a.aggregateExpressions.collect {
      case field @ Alias(agg: AggregateExpression, _) => (field, agg)
    }
    if (measures.size != 1) return None
    val (field, agg) = measures.head
    val others = a.aggregateExpressions.filterNot(_ == field)
    if (
      agg.mode != Complete || agg.isDistinct || agg.filter.isDefined ||
      !agg.references.subsetOf(fact.outputSet) ||
      !others.forall {
        case _: Attribute | Alias(_: Attribute, _) => true
        case _ => false
      }
    ) return None

    val subtotal = agg.aggregateFunction match {
      case count @ Count(Seq(Literal(1, IntegerType))) if byLastKey && star(fact) => count
      case s: Sum if s == new Sum(s.child) && compact(s.child, wide = !byLastKey) =>
        if (byLastKey) {
          if (keys.size != 1 || (appendTable(fact).isEmpty && !star(fact))) return None
        } else if (s.references.isEmpty) return None

        // Restore precision only after the join. Spark 4.3 also uses unscaled longs
        // for some widening casts, so the result precision alone is insufficient.
        val unscaled = DecimalAggregates(a).expressions.collectFirst {
          case Alias(MakeDecimal(sum: AggregateExpression, _, _, _), _) => sum.aggregateFunction
        }
        unscaled match {
          case Some(sum) =>
            if (conf.optimizerExcludedRules.exists(_.contains(DecimalAggregates.ruleName)))
              return None
            sum
          case None if byLastKey => s
          case None =>
            // Use all 38 digits until opposite signs from different fact keys can cancel.
            val d = agg.dataType.asInstanceOf[DecimalType]
            new Sum(new Cast(s.child, DecimalType(28, d.scale), None))
        }
      case _ => return None
    }
    if (filtered(lookup, join.references) || (!byLastKey && !filtered(root.right, root.references)))
      return None
    val partial = Alias(subtotal.toAggregateExpression(), "_paimon_partial")()
    val total = new Sum(partial.toAttribute).toAggregateExpression()
    val result = agg.dataType match {
      case LongType => Coalesce(Seq(total, Literal(0L)))
      case d: DecimalType if partial.dataType == LongType =>
        MakeDecimal(total, d.precision, d.scale, true)
      case d: DecimalType => new Cast(total, d, None)
      case _ => return None
    }
    // Keep both join keys in the subtotal. Neither uniqueness nor selectivity can be
    // inferred from a distinct count estimate, so preserve the original join order.
    val group = AttributeSet(keys ++ others) ++ join.references ++ root.references
    val attrs = fact.output.filter(group.contains)
    val lower = Aggregate(attrs, attrs :+ partial, fact)
    val fields = a.aggregateExpressions.map {
      case f if f == field => field.withNewChildren(Seq(result)).asInstanceOf[NamedExpression]
      case f => f
    }
    val partialJoin = if (join.left eq fact) join.copy(left = lower) else join.copy(right = lower)
    val rebuilt = if (byLastKey) partialJoin else root.copy(left = partialJoin)
    val source = if (computed.isEmpty) rebuilt else Project(rebuilt.output ++ computed, rebuilt)
    val upper = Aggregate(keys, fields, source)
    if (upper.resolved && upper.schema == a.schema) Some(upper) else None
  }

  private def appendTable(plan: LogicalPlan): Option[AppendOnlyFileStoreTable] = plan match {
    case Project(cols, child) if cols.forall(_.isInstanceOf[Attribute]) => appendTable(child)
    case Filter(c, child) if c.deterministic && !SubqueryExpression.hasSubquery(c) =>
      appendTable(child)
    case r: DataSourceV2Relation if PaimonAppendRelation.ordinaryAppend(r) =>
      r.table match {
        case SparkTable(t: AppendOnlyFileStoreTable) => Some(t)
        case _ => None
      }
    case _ => None
  }

  private def partitionedOn(plan: LogicalPlan, keys: AttributeSet): Boolean =
    appendTable(plan).exists {
      t => plan.output.exists(a => keys.contains(a) && t.partitionKeys().contains(a.name))
    }

  private def equiJoin(join: Join): Boolean = join match {
    case Join(left, right, Inner, Some(EqualTo(x: Attribute, _: Attribute)), JoinHint.NONE) =>
      (x.dataType == IntegerType || x.dataType == LongType) &&
      join.references.intersect(left.outputSet).nonEmpty &&
      join.references.intersect(right.outputSet).nonEmpty
    case _ => false
  }

  // An inferred null check on an equality key is redundant. Other filters can remove
  // almost all matches, even IS NOT NULL on a grouping column.
  private def filtered(lookup: LogicalPlan, keys: AttributeSet): Boolean = {
    lazy val stats = appendTable(lookup).flatMap {
      table =>
        Try {
          val snapshot = TimeTravelUtil.tryTravelOrLatest(table)
          Option(table.statistics(snapshot).orElse(null)).filter {
            s => s.colStats() != null && PaimonStatistics.matchesSnapshot(table, snapshot, s)
          }
        }.getOrElse(None)
    }
    lookup.collect { case Filter(c, _) => splitConjunctivePredicates(c) }.flatten.exists {
      case IsNotNull(a: Attribute) =>
        !keys.contains(a) && !stats.exists {
          s => Option(s.colStats().get(a.name)).exists(_.nullCount().orElse(-1L) == 0L)
        }
      case _ => true
    }
  }

  private def simple(e: Expression, wide: Boolean): Boolean = e match {
    case _: Attribute | _: Literal => !wide || e.dataType.isInstanceOf[NumericType]
    // A view can retain ANSI evaluation after the session switches to legacy mode.
    // Moving a throwing expression would evaluate it even on unmatched fact rows.
    // Compare against legacy constructors to handle Spark's different eval-mode APIs.
    case a: Add if wide && a == new Add(a.left, a.right) => a.children.forall(simple(_, wide))
    case s: Subtract if wide && s == new Subtract(s.left, s.right) =>
      s.children.forall(simple(_, wide))
    case d: Divide if wide && d == new Divide(d.left, d.right) => d.children.forall(simple(_, wide))
    case m: Multiply if m == new Multiply(m.left, m.right) => m.children.forall(simple(_, wide))
    case c: Cast =>
      !c.ansiEnabled && c.dataType.isInstanceOf[NumericType] &&
      c.child.dataType.isInstanceOf[NumericType] && simple(c.child, wide)
    case c: CheckOverflow if c.nullOnOverflow => simple(c.child, wide)
    case m: MakeDecimal if m.nullOnOverflow => simple(m.child, wide)
    case u: UnscaledValue => simple(u.child, wide)
    case other =>
      val child = Compatibility.unwrapDecimalOperand(other)
      (child ne other) && simple(child, wide)
  }

  private def compact(e: Expression, wide: Boolean): Boolean = e.dataType match {
    case d: DecimalType if d.precision <= 18 && d.scale >= 0 =>
      simple(e, wide)
    case _ => false
  }

  private def star(p: LogicalPlan): Boolean = p match {
    case Project(cols, child) if cols.forall(_.isInstanceOf[Attribute]) => star(child)
    case j: Join => equiJoin(j) && appendTable(j.left).isDefined && appendTable(j.right).isDefined
    case _ => false
  }
}
