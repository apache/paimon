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

import org.apache.paimon.CoreOptions
import org.apache.paimon.format.csv.CsvOptions
import org.apache.paimon.spark.{PaimonAppendScan, PaimonScan, SparkConnectorOptions, SparkTable}
import org.apache.paimon.spark.read.ScanOptionChecks
import org.apache.paimon.spark.util.OptionUtils
import org.apache.paimon.table.AppendOnlyFileStoreTable

import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, AggregateFunction, Average, Complete, Count}
import org.apache.spark.sql.catalyst.planning.PhysicalOperation
import org.apache.spark.sql.catalyst.plans.{Cross, Inner}
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.execution.datasources.v2.{DataSourceV2Relation, DataSourceV2ScanRelation}
import org.apache.spark.sql.types.{DecimalType, IntegerType, NumericType}

/** Share one scan across global aggregates with different filters on the same append table. */
private[spark] object MergePaimonAggregates extends Rule[LogicalPlan] {

  override def apply(plan: LogicalPlan): LogicalPlan = {
    val ranges =
      OptionUtils.getOptionString(SparkConnectorOptions.MERGE_RANGE_AGGREGATES_ENABLED).toBoolean
    val filtered =
      OptionUtils.getOptionString(SparkConnectorOptions.MERGE_FILTERED_AGGREGATES_ENABLED).toBoolean
    if (
      (!ranges && !filtered) || !plan.resolved || plan.isStreaming || conf.ansiEnabled ||
      !conf.subqueryReuseEnabled
    ) return plan

    plan match {
      case p: Project
          if ranges && p.projectList.exists(SubqueryExpression.hasSubquery) &&
            p.projectList.forall(_.deterministic) && p.child.find(_.isInstanceOf[Join]).isEmpty =>
        mergeRanges(p).getOrElse(p)
      case _ if filtered =>
        plan.transformDown {
          case j: Join if product(j) =>
            val inputs = flatten(j)
            if (inputs.size > 16) j
            else merge(inputs, ranges = false).filter(_.schema == j.schema).getOrElse(j)
        }
      case _ => plan
    }
  }

  private def product(j: Join): Boolean =
    (j.joinType == Cross || j.joinType == Inner) && j.condition.isEmpty && j.hint == JoinHint.NONE

  private def flatten(p: LogicalPlan): Seq[LogicalPlan] = p match {
    case j: Join if product(j) => flatten(j.left) ++ flatten(j.right)
    case _ => Seq(p)
  }

  private def mergeRanges(p: Project): Option[Project] = {
    val scalars = p.projectList.flatMap(_.collect { case s: ScalarSubquery => s })
    if (scalars.size < 2 || scalars.size > 32 || scalars.exists(_.children.nonEmpty)) return None

    merge(scalars.map(_.plan), ranges = true)
      .map {
        aggregate =>
          val replacements = scalars.map(_.exprId).zip(aggregate.output).toMap
          val fields = p.projectList.map {
            field =>
              field
                .transform { case s: ScalarSubquery => replacements(s.exprId) }
                .asInstanceOf[NamedExpression]
          }
          // The aggregate emits one row even when the filtered input is empty.
          Project(fields, Join(p.child, aggregate, Cross, None, JoinHint.NONE))
      }
      .filter(r => r.resolved && r.schema == p.schema)
  }

  private case class Branch(
      source: DataSourceV2Relation,
      filters: Seq[Expression],
      fields: Seq[NamedExpression]) {

    def rebind(base: DataSourceV2Relation): Branch = {
      val attrs = AttributeMap(source.output.zip(base.output))
      def replace(e: Expression): Expression = e.transform { case a: Attribute => attrs(a) }
      Branch(base, filters.map(replace), fields.map(f => replace(f).asInstanceOf[NamedExpression]))
    }

    def withFilter(condition: Expression): Seq[NamedExpression] = fields.map {
      field =>
        field
          .transform {
            // A reused Column can share both the result ID and the partial buffer attributes.
            case a: AggregateExpression =>
              val fresh = a.aggregateFunction.clone().asInstanceOf[AggregateFunction]
              fresh.toAggregateExpression(a.isDistinct, Some(condition))
          }
          .asInstanceOf[NamedExpression]
    }
  }

  private def branch(plan: LogicalPlan, ranges: Boolean): Option[Branch] = plan match {
    case a: Aggregate if a.groupingExpressions.isEmpty && !PaimonAggregateSupport.hasHint(a) =>
      val fields = a.aggregateExpressions
      a.child match {
        // Scalar subqueries have already gone through scan pushdown. Rebuild from the
        // original relation only if the residual predicates still describe the full range.
        case PhysicalOperation(cols, filters, r: DataSourceV2ScanRelation)
            if ranges && cols.forall(_.isInstanceOf[Attribute]) && isRange(filters) =>
          (fields, r.scan) match {
            case (Seq(Alias(value, _)), scan: PaimonScan)
                if supported(value, ranges = true) &&
                  PaimonAppendScan.isSimple(scan) && scan.pushedPartitionFilters.isEmpty =>
              Some(Branch(r.relation, filters, Seq(Alias(value, "range")())))
            case _ => None
          }
        case PhysicalOperation(cols, filters, r: DataSourceV2Relation)
            if !ranges && cols.forall(_.isInstanceOf[Attribute]) &&
              filters.forall(simple) && fields.forall(supported(_, ranges = false)) =>
          Some(Branch(r, filters, fields))
        case _ => None
      }
    case _ => None
  }

  private def merge(inputs: Seq[LogicalPlan], ranges: Boolean): Option[Aggregate] = {
    val branches = inputs.flatMap(branch(_, ranges))
    if (
      branches.size != inputs.size || branches.forall(_.fields.isEmpty) ||
      branches.map(_.fields.size).sum > 32
    ) return None

    val base = branches.head.source
    if (
      !branches.forall {
        b =>
          val r = b.source
          PaimonAppendRelation.ordinaryAppend(r) && base.table == r.table &&
          base.catalog == r.catalog && base.identifier == r.identifier &&
          base.schema == r.schema && base.sameResult(r) &&
          AttributeSet(b.filters ++ b.fields).subsetOf(r.outputSet)
      }
    ) return None

    val normalized = branches.map(_.rebind(base))
    val predicates = normalized.map(_.filters)
    // Repeated ranges can all be identical. Keep the whole range on each aggregate.
    val common = if (ranges) Nil else predicates.reduceLeft(_.intersect(_))
    val residuals = predicates.flatMap(_.diff(common).reduceLeftOption(And))
    if (residuals.size != branches.size || residuals.exists(_.references.isEmpty)) return None

    val keys = AttributeSet(residuals)
    if (ranges) {
      if (keys.size != 1 || residuals.groupBy(identity).values.exists(_.size < 2)) return None
    } else if (residuals.distinct.size != branches.size) return None

    val shared = predicates.map(AttributeSet(_)).reduceLeft(_ intersect _)
    val extra = (keys ++ AttributeSet(normalized.flatMap(_.fields))) -- shared
    if (!canMergeScans(base, keys, extra)) return None

    val fields = normalized.zip(residuals).flatMap { case (b, filter) => b.withFilter(filter) }
    val predicate = (common :+ residuals.distinct.reduceLeft(Or)).reduceLeft(And)
    Some(Aggregate(Nil, fields, Filter(predicate, base))).filter(_.resolved)
  }

  private def canMergeScans(
      r: DataSourceV2Relation,
      keys: AttributeSet,
      extra: AttributeSet): Boolean =
    r.table match {
      case SparkTable(t: AppendOnlyFileStoreTable) =>
        val options = t.coreOptions()
        val format = options.fileFormatString()
        (format == CoreOptions.FILE_FORMAT_PARQUET || format == CoreOptions.FILE_FORMAT_ORC) &&
        (t.partitionKeys().isEmpty || OptionUtils.readAllowFullScan()) &&
        // Different filters can expose a malformed field in a file only one branch read.
        ScanOptionChecks.readsSameRowsForAnyColumns(
          t,
          r.options.asCaseSensitiveMap(),
          _ == CsvOptions.Mode.PERMISSIVE,
          allowInvalidCsvMode = false) &&
        // Dropping an index option does not remove indexes from old files.
        (!options.fileIndexReadEnabled() || extra.isEmpty ||
          (t.schema().id() == 0 && options.indexColumnsOptions().isEmpty)) &&
        r.output.forall(a => t.rowType().containsField(a.name)) &&
        !keys.exists(
          a => t.partitionKeys().contains(a.name) || t.schema().bucketKeys().contains(a.name))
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

  private def supported(value: Expression, ranges: Boolean): Boolean = value match {
    case Alias(child, _) => supported(child, ranges)
    // DecimalAggregates can wrap AVG in a scale conversion. Keep Spark's expression intact.
    case c: Cast if ranges && !c.ansiEnabled && c.dataType.isInstanceOf[DecimalType] =>
      c.child match {
        case d: Divide if d.right.isInstanceOf[Literal] && d == new Divide(d.left, d.right) =>
          supported(d.left, ranges)
        case _ => false
      }
    case a: AggregateExpression if a.mode == Complete && a.filter.isEmpty =>
      a.aggregateFunction match {
        case Count(Seq(_: Attribute)) => !ranges
        case Count(Seq(Literal(1, IntegerType))) => !a.isDistinct
        case avg: Average if !a.isDistinct =>
          avg.child match {
            case a: Attribute => a.dataType.isInstanceOf[DecimalType]
            case UnscaledValue(_: Attribute) => ranges
            case _ => false
          }
        case _ => false
      }
    case _ => false
  }

  private def isRange(filters: Seq[Expression]): Boolean =
    filters.filterNot {
      case IsNotNull(_: Attribute) => true
      case _ => false
    } match {
      case Seq(
            GreaterThanOrEqual(left: Attribute, Literal(_: Int, IntegerType)),
            LessThanOrEqual(right: Attribute, Literal(_: Int, IntegerType))) =>
        left.dataType == IntegerType && left.semanticEquals(right)
      case _ => false
    }
}
