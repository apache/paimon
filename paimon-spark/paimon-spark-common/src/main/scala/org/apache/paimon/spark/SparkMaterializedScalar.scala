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

import org.apache.paimon.ScalarAggregateState
import org.apache.paimon.data.BinaryRow
import org.apache.paimon.data.serializer.InternalRowSerializer
import org.apache.paimon.predicate.Predicate
import org.apache.paimon.table.FileStoreTable
import org.apache.paimon.table.materialized.DataEvolutionMaterializedScalarRefresh.{Result, ScalarQuery}
import org.apache.paimon.types.RowType
import org.apache.paimon.utils.Range

import org.apache.spark.sql.{PaimonUtils, SparkSession}
import org.apache.spark.sql.catalyst.{FunctionIdentifier, InternalRow}
import org.apache.spark.sql.catalyst.analysis.FunctionRegistry
import org.apache.spark.sql.catalyst.expressions.{Abs, Alias, Cast, Expression, Literal, NamedExpression}
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, AggregateFunction, Average, Count, Sum}
import org.apache.spark.sql.catalyst.optimizer.ReplaceExpressions
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, LocalRelation, LogicalPlan, Project}
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.types.{ByteType, Decimal, DecimalType, DoubleType, IntegerType, LongType, ShortType, StructType}

import java.math.{BigDecimal => JBigDecimal}
import java.util.{Collections, List => JList, Objects, Optional}

import scala.collection.JavaConverters._

/** Evaluates scalar aggregates from exact additive measures on pinned source ranges. */
final private[spark] class SparkMaterializedScalar(
    spark: SparkSession,
    plan: LogicalPlan,
    aggregate: Aggregate,
    calls: Seq[AggregateExpression],
    relation: DataSourceV2Relation,
    scanPredicate: Option[Predicate],
    output: StructType,
    outputType: RowType)
  extends ScalarQuery {

  private val execution = new SparkMaterializedQuery(spark, output)
  private val serializer = new InternalRowSerializer(outputType)
  private val wrapper = new SparkInternalRowWrapper(output, output.length)

  // The order persisted in the snapshot must be independent of Catalyst expression IDs.
  private val slots = {
    val supported = calls.distinct.sortBy(_.sql).map {
      call =>
        call.aggregateFunction match {
          case count: Count => Some(Slot(call, count.children, None))
          case sum: Sum => numericSlot(call, sum.child, allowDecimal = true)
          case avg: Average => numericSlot(call, avg.child, allowDecimal = false)
          case _ => None
        }
    }
    if (supported.forall(_.isDefined)) supported.flatten else Nil
  }
  private val measures = slots.zipWithIndex.flatMap { case (slot, index) => slot.measures(index) }
  private val offsets = slots.scanLeft(0)((offset, slot) => offset + slot.width)

  override def bootstrap(input: FileStoreTable): Result = {
    if (slots.isEmpty) {
      return new Result(collectRow(pin(plan, input, None)), Collections.emptyList(), true)
    }
    // Compute Spark's result and the auxiliary measures in the same source scan. The
    // measures can be unavailable when their exact accumulator would overflow.
    val measured = aggregate.copy(
      aggregateExpressions = aggregate.aggregateExpressions ++ measures,
      child = pin(aggregate.child, input, None))
    val row = collect(ReplaceExpressions(measured)).head
    val fields = aggregate.output
    val values = fields.zipWithIndex.map { case (field, index) => row.get(index, field.dataType) }
    val state = read(row, fields.size).filter(replay(_).isDefined).getOrElse(Nil)
    val result = substitute(LocalRelation(fields, Seq(InternalRow.fromSeq(values))))
    new Result(collectRow(result), state.asJava, true)
  }

  override def advance(
      aggregates: JList[ScalarAggregateState],
      before: FileStoreTable,
      after: FileStoreTable,
      ranges: JList[Range]): Optional[Result] = {
    val previous = aggregates.asScala.toSeq
    val result = for {
      oldPlan <- replay(previous)
      removed <- readChanges(before, ranges)
      added <- readChanges(after, ranges)
      updated = slots.indices.map(i => slots(i).advance(previous(i), removed(i), added(i)))
      newPlan <- replay(updated)
    } yield {
      val oldRow = collectRow(oldPlan)
      val newRow = collectRow(newPlan)
      val changed = !Objects.equals(oldRow, newRow)
      new Result(if (changed) newRow else null, updated.asJava, changed)
    }
    Optional.ofNullable(result.orNull)
  }

  private def readChanges(
      input: FileStoreTable,
      ranges: JList[Range]): Option[Seq[ScalarAggregateState]] = {
    val measured = aggregate.copy(
      aggregateExpressions = measures,
      child = pin(aggregate.child, input, Some(ranges)))
    read(collect(ReplaceExpressions(measured)).head, 0)
  }

  private def read(row: InternalRow, start: Int): Option[Seq[ScalarAggregateState]] = {
    val states = slots.zip(offsets).map { case (slot, offset) => slot.read(row, start + offset) }
    if (states.forall(_.isDefined)) Some(states.flatten) else None
  }

  private def replay(states: Seq[ScalarAggregateState]): Option[LogicalPlan] = {
    if (slots.isEmpty || states.size != slots.size) {
      return None
    }
    val values = slots.zip(states).map { case (slot, state) => slot.value(state) }
    if (!values.forall(_.isDefined)) {
      return None
    }
    val literals = slots.map(_.call.resultId).zip(values.flatten).toMap
    val projects = aggregate.aggregateExpressions.map {
      expression =>
        expression
          .transformDown { case call: AggregateExpression => literals(call.resultId) }
          .asInstanceOf[NamedExpression]
    }
    val rows = LocalRelation(Nil, Seq(InternalRow.empty))
    Some(substitute(Project(projects, rows)))
  }

  private def substitute(replacement: LogicalPlan): LogicalPlan =
    plan.transformDown { case node if node eq aggregate => replacement }

  private def pin(
      query: LogicalPlan,
      input: FileStoreTable,
      ranges: Option[JList[Range]]): LogicalPlan = {
    val scan = if (input == null) {
      LocalRelation(relation.output)
    } else {
      execution.scan(relation, input, scanPredicate.toSeq, None, ranges)
    }
    query.transformUp { case source: DataSourceV2Relation if source == relation => scan }
  }

  private def collect(query: LogicalPlan): Array[InternalRow] =
    PaimonUtils.createDataset(spark, query).queryExecution.executedPlan.executeCollect()

  private def collectRow(query: LogicalPlan): BinaryRow =
    collect(query).headOption
      .map(row => serializer.toBinaryRow(wrapper.replace(row)).copy())
      .orNull

  private def numericSlot(
      call: AggregateExpression,
      child: Expression,
      allowDecimal: Boolean): Option[Slot] =
    child.dataType match {
      case ByteType | ShortType | IntegerType | LongType => Some(Slot(call, Seq(child), Some(0)))
      case decimal: DecimalType if allowDecimal => Some(Slot(call, Seq(child), Some(decimal.scale)))
      case _ => None
    }

  private case class Slot(call: AggregateExpression, args: Seq[Expression], scale: Option[Int]) {

    def width: Int = if (scale.isDefined) 3 else 1

    def measures(index: Int): Seq[NamedExpression] = {
      def measure(function: AggregateFunction, name: String): NamedExpression =
        Alias(
          call.copy(aggregateFunction = function, resultId = NamedExpression.newExprId),
          s"${name}_$index")()

      def trySum(child: Expression): AggregateFunction =
        FunctionRegistry.builtin
          .lookupFunction(FunctionIdentifier("try_sum"), Seq(child))
          .asInstanceOf[AggregateFunction]

      val count = measure(Count(args), "count")
      scale match {
        case Some(s) =>
          val widened = Cast(args.head, DecimalType(38, s))
          Seq(count, measure(trySum(widened), "sum"), measure(trySum(Abs(widened)), "absolute_sum"))
        case None => Seq(count)
      }
    }

    def read(row: InternalRow, offset: Int): Option[ScalarAggregateState] = {
      val count = row.getLong(offset)
      scale match {
        case None => Some(new ScalarAggregateState(count, null, null))
        case Some(_) if count == 0L => Some(new ScalarAggregateState(0L, "0", "0"))
        case Some(_) if row.isNullAt(offset + 1) || row.isNullAt(offset + 2) => None
        case Some(s) =>
          def unscaled(index: Int): String =
            row.getDecimal(index, 38, s).toJavaBigDecimal.unscaledValue().toString
          Some(new ScalarAggregateState(count, unscaled(offset + 1), unscaled(offset + 2)))
      }
    }

    def advance(
        previous: ScalarAggregateState,
        removed: ScalarAggregateState,
        added: ScalarAggregateState): ScalarAggregateState = {
      val count =
        Math.addExact(Math.subtractExact(previous.count(), removed.count()), added.count())
      def update(old: String, remove: String, add: String): String =
        if (old == null) null else (BigInt(old) - BigInt(remove) + BigInt(add)).toString
      new ScalarAggregateState(
        count,
        update(previous.sum(), removed.sum(), added.sum()),
        update(previous.absoluteSum(), removed.absoluteSum(), added.absoluteSum()))
    }

    def value(state: ScalarAggregateState): Option[Literal] = {
      if (state.count() < 0L) {
        return None
      }
      if (scale.isEmpty) {
        return Some(Literal(state.count()))
      }
      if (state.count() == 0L) {
        return Some(Literal.create(null, call.dataType))
      }
      val sum = BigInt(state.sum())
      val magnitude = BigInt(state.absoluteSum())
      if (magnitude < sum.abs) {
        return None
      }
      // Bound the accumulator in any merge order, including Spark's partial sums.
      call.dataType match {
        case LongType if magnitude <= BigInt(Long.MaxValue) => Some(Literal(sum.longValue))
        case DoubleType if magnitude <= (BigInt(1) << 53) =>
          Some(Literal(sum.doubleValue / state.count().toDouble))
        case decimal: DecimalType if magnitude < BigInt(10).pow(decimal.precision) =>
          val exact = new JBigDecimal(sum.bigInteger, decimal.scale)
          Some(Literal.create(Decimal(exact, decimal.precision, decimal.scale), decimal))
        case _ => None
      }
    }
  }
}
