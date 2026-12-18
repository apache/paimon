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
import org.apache.paimon.spark.catalyst.Compatibility
import org.apache.paimon.spark.extensions.PaimonAppendRelation.ordinaryAppend
import org.apache.paimon.spark.util.OptionUtils

import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, Complete, Count, Sum}
import org.apache.spark.sql.catalyst.plans.Inner
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.types.{DecimalType, IntegerType, LongType, NumericType, StringType}

/** Opt in to partial aggregation before a many-to-one or many-to-many dimension join. */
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
    if (root.joinType != Inner || root.hint != JoinHint.NONE || !ordinaryAppend(root.right))
      return None
    val keys = a.groupingExpressions
    if (!keys.forall(_.isInstanceOf[Attribute])) return None
    val labels = keys.collect { case k: Attribute if k.dataType == StringType => k }
    val join = keys match {
      case Seq(key: Attribute) if computed.isEmpty => lookupLast(root, key)
      case _ if computed.isEmpty && labels.size >= 2 => lookupLast(root, labels.head)
      case _ => root
    }
    val (left, right) = (join.left, join.right)
    val (fk, key) = join.condition match {
      case Some(EqualTo(x: Attribute, y: Attribute)) if left.outputSet.contains(x) =>
        (x, y)
      case Some(EqualTo(x: Attribute, y: Attribute)) => (y, x)
      case _ => return None
    }
    if (
      !left.outputSet.contains(fk) || !right.outputSet.contains(key) ||
      (key.dataType != IntegerType && key.dataType != LongType)
    ) return None
    val byKey = keys.exists(_.semanticEquals(key))
    val groupedLabels = (join ne root) && labels.size >= 2 &&
      labels.forall(right.outputSet.contains) && keys.exists(
        _.references.subsetOf(root.right.outputSet))
    if (!byKey && !groupedLabels) return None
    val measures = a.aggregateExpressions.collect {
      case field @ Alias(agg: AggregateExpression, _) => (field, agg)
    }
    if (measures.size != 1) return None
    val (field, agg) = measures.head
    val others = a.aggregateExpressions.filterNot(_ == field)
    if (
      agg.mode != Complete || agg.isDistinct || agg.filter.isDefined ||
      !agg.references.subsetOf(left.outputSet) ||
      !others.forall {
        case _: Attribute | Alias(_: Attribute, _) => true
        case _ => false
      }
    ) return None

    // Group by the physical fact key before carrying any descriptive columns. Keep the
    // original join and final grouping so missing and duplicate dimension keys still count.
    val subtotal = agg.aggregateFunction match {
      // Preserve non-default evaluation modes such as try_sum.
      case s: Sum if s != new Sum(s.child) => return None
      case Count(Seq(Literal(1, IntegerType))) if byKey && star(left) =>
        agg.copy(resultId = NamedExpression.newExprId)
      case s: Sum
          if byKey && keys.size == 1 && (ordinaryAppend(left) || star(left)) && compact(s.child) =>
        agg.copy(resultId = NamedExpression.newExprId)
      case s: Sum
          if !byKey && star(left) &&
            s.references.nonEmpty && s.references.intersect(root.right.outputSet).isEmpty &&
            compact(s.child, wide = true) =>
        // Different lookup keys may contribute opposite signs to the same group.
        // Keep the subtotal in Spark's accumulator type until the final range check.
        val d = agg.dataType.asInstanceOf[DecimalType]
        if (d.precision <= 18) {
          // Match Spark DecimalAggregates, which sums unscaled longs.
          if (conf.optimizerExcludedRules.exists(_.contains("DecimalAggregates"))) return None
          new Sum(UnscaledValue(s.child)).toAggregateExpression()
        } else {
          // A decimal SUM adds ten digits of precision. Use all 38 digits for
          // intermediate groups before restoring the original result precision.
          new Sum(new Cast(s.child, DecimalType(28, d.scale), None)).toAggregateExpression()
        }
      case _ => return None
    }
    if (!shouldPreAggregate(join, root)) return None
    val partial = Alias(subtotal, "_paimon_partial")()
    val total = new Sum(partial.toAttribute).toAggregateExpression()
    val result = agg.dataType match {
      case LongType => Coalesce(Seq(total, Literal(0L)))
      case d: DecimalType if partial.dataType == LongType =>
        MakeDecimal(total, d.precision, d.scale, true)
      case d: DecimalType => new Cast(total, d, None)
      case _ => return None
    }
    val group =
      (AttributeSet(keys.flatMap(_.references)) ++ AttributeSet(others.flatMap(_.references)))
        .intersect(left.outputSet) + fk
    val attrs = left.output.filter(group.contains)
    val lower = Aggregate(attrs, attrs :+ partial, left)
    val fields = a.aggregateExpressions.map {
      case f if f == field => field.withNewChildren(Seq(result)).asInstanceOf[NamedExpression]
      case f => f
    }
    val rebuilt = join.copy(left = lower)
    val source = if (computed.isEmpty) rebuilt else Project(rebuilt.output ++ computed, rebuilt)
    val upper = Aggregate(keys, fields, source)
    if (upper.resolved && upper.schema == a.schema) Some(upper) else None
  }

  // An inferred null check on an equality key is redundant. Other filters can remove
  // almost all matches, even IS NOT NULL on a grouping column.
  private def filters(join: Join): Seq[Expression] =
    join.right.collect { case Filter(c, _) => splitConjunctivePredicates(c) }.flatten.filterNot {
      case IsNotNull(a: Attribute) => join.references.contains(a)
      case _ => false
    }

  private def shouldPreAggregate(lookup: Join, root: Join): Boolean = {
    lazy val stats = PaimonAppendRelation.lookupStats(lookup.right)
    if (
      filters(lookup).exists {
        case IsNotNull(a: Attribute) =>
          !stats.exists {
            s => Option(s.colStats().get(a.name)).exists(_.nullCount().orElse(-1L) == 0L)
          }
        case _ => true
      }
    ) return false

    if (lookup eq root) return true
    // Only move a filtered lookup with an estimated unique key ahead of the
    // subtotal. Both joins still run, so duplicates are never discarded.
    val key = root.references.intersect(root.right.outputSet).head
    filters(root).nonEmpty && PaimonAppendRelation.lookupStats(root.right).exists {
      s =>
        val rows = s.mergedRecordCount().orElse(0L)
        rows > 0 && Option(s.colStats().get(key.name)).exists(_.distinctCount().orElse(0L) >= rows)
    }
  }

  // Only consider reordering a lookup on a fact partition key.
  private def lookupLast(root: Join, key: Attribute): Join = {
    val first = root.left match {
      case Project(cols, j: Join) if cols.forall(_.isInstanceOf[Attribute]) => j
      case j: Join => j
      case _ => return root
    }
    val pair =
      if (key.dataType == StringType && first.left.outputSet.contains(key))
        first.copy(left = first.right, right = first.left)
      else first
    if (
      pair.joinType != Inner || pair.hint != JoinHint.NONE ||
      !pair.right.outputSet.contains(key) || !ordinaryAppend(pair.right)
    ) return root
    root.condition match {
      case Some(eq: EqualTo)
          if eq.left.isInstanceOf[Attribute] && eq.right.isInstanceOf[Attribute] &&
            eq.references.intersect(pair.right.outputSet).isEmpty &&
            PaimonAppendRelation.partitionedOn(pair.left, eq.references) &&
            eq.references.intersect(root.right.outputSet).nonEmpty =>
        pair.copy(left = root.copy(left = pair.left))
      case _ => root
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

  private def compact(e: Expression, wide: Boolean = false): Boolean = e.dataType match {
    case d: DecimalType if d.precision <= 18 && d.scale >= 0 =>
      simple(e, wide)
    case _ => false
  }

  private def star(p: LogicalPlan): Boolean = p match {
    case Project(cols, child) if cols.forall(_.isInstanceOf[Attribute]) => star(child)
    case Join(l, r, Inner, Some(_: EqualTo), JoinHint.NONE) =>
      ordinaryAppend(l) && ordinaryAppend(r)
    case _ => false
  }
}
