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
import org.apache.paimon.predicate.{Predicate, PredicateBuilder}
import org.apache.paimon.table.FileStoreTable
import org.apache.paimon.table.materialized.DataEvolutionMaterializedScalarRefresh.{Result, ScalarQuery}
import org.apache.paimon.types.RowType
import org.apache.paimon.utils.{ExceptionUtils, Range}

import org.apache.spark.SparkThrowable
import org.apache.spark.sql.{DataFrame, PaimonUtils, SparkSession}
import org.apache.spark.sql.catalyst.{FunctionIdentifier, InternalRow}
import org.apache.spark.sql.catalyst.analysis.FunctionRegistry
import org.apache.spark.sql.catalyst.expressions.{Abs, Alias, And, AttributeReference, BinaryComparison, Cast, EqualTo, Expression, ExprId, GreaterThan, GreaterThanOrEqual, If, In, IsNotNull, IsNull, LessThan, LessThanOrEqual, Literal, NamedExpression, Not, Or}
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, AggregateFunction, Average, Count, Max, Min, Sum}
import org.apache.spark.sql.catalyst.optimizer.ReplaceExpressions
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, Filter, LocalRelation, LogicalPlan, Project}
import org.apache.spark.sql.catalyst.util.TypeUtils
import org.apache.spark.sql.connector.expressions.{Expression => V2Expression, Literal => V2Literal, NamedReference}
import org.apache.spark.sql.connector.expressions.filter.{Predicate => SparkPredicate}
import org.apache.spark.sql.connector.read.ScanBuilder
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.paimon.shims.SparkShimLoader
import org.apache.spark.sql.types.{BooleanType, ByteType, DateType, Decimal, DecimalType, DoubleType, IntegerType, LongType, ShortType, StringType, StructType}
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.apache.spark.unsafe.types.UTF8String

import java.math.{BigDecimal => JBigDecimal}
import java.util.{Collections, List => JList, Optional}
import java.util.function.Supplier

import scala.collection.JavaConverters._
import scala.util.control.NonFatal

/** Evaluates scalar aggregates using exact measures on pinned snapshots. */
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
  private val aggregateCalls = calls.distinct
  private lazy val membership =
    new SparkMaterializedDistinctChanges(spark, execution, relation, scanPredicate)

  // The order persisted in the snapshot must be independent of Catalyst expression IDs.
  private val slots = {
    val supported = aggregateCalls.sortBy(_.sql).map {
      call =>
        call.aggregateFunction match {
          case count: Count if call.isDistinct => Some(DistinctCountSlot(call, count.children))
          case count: Count => Some(AdditiveSlot(call, count.children, None))
          case sum: Sum => numericSlot(call, sum.child, allowDecimal = true)
          case avg: Average => numericSlot(call, avg.child, allowDecimal = false)
          case min: Min => extremumSlot(call, min.child, minimum = true)
          case max: Max => extremumSlot(call, max.child, minimum = false)
          case _ => None
        }
    }
    val canReplay =
      !aggregateCalls.exists(_.isDistinct) || aggregateCalls.forall(safeDistinctInputs)
    if (canReplay && supported.forall(_.isDefined)) supported.flatten else Nil
  }
  private val measuredSlots = slots.filterNot(_.isInstanceOf[DistinctCountSlot])
  private val changeMeasures =
    measuredSlots.zipWithIndex.flatMap { case (slot, index) => slot.measures(index) }

  private def safeDistinctInputs(call: AggregateExpression): Boolean = {
    // Spark can evaluate DISTINCT keys and filtered operands inside Expand before FILTER or
    // null rejection. Leave computed operands that can fail to the original Spark aggregate.
    val simpleOperands = call.aggregateFunction.children.forall {
      case _: AttributeReference | _: Literal => true
      case _ => false
    }
    (!call.isDistinct && call.filter.isEmpty || simpleOperands) &&
    call.filter.forall(!_.exists {
      case _: AttributeReference | _: Literal | _: BinaryComparison | _: In | _: And | _: Or |
          _: Not | _: IsNotNull | _: IsNull =>
        false
      case _ => true
    })
  }

  override def bootstrap(target: FileStoreTable, input: FileStoreTable): Result = {
    val initialized =
      if (slots.isEmpty) None
      else
        evaluateState {
          val results = aggregateCalls.zipWithIndex.map {
            case (call, index) => Alias(call, s"aggregate_result_$index")()
          }
          val measures = slots.zipWithIndex.flatMap { case (slot, index) => slot.measures(index) }
          // Keep the collected values small. Spark writes the SELECT result on the executor.
          val measured = aggregate.copy(
            aggregateExpressions = results ++ measures,
            child = pin(aggregate.child, input, None))
          val row = collect(ReplaceExpressions(measured)).head
          val literals = aggregateCalls.zipWithIndex.map {
            case (call, index) =>
              call.resultId -> Literal.create(row.get(index, call.dataType), call.dataType)
          }.toMap
          val state = read(slots, row, results.size).filter(replay(_).isDefined).getOrElse(Nil)
          Some(new Result(execution.write(target, dataset(project(literals))), state.asJava, true))
        }
    initialized.getOrElse(
      new Result(
        execution.write(target, dataset(fullResult(input))),
        Collections.emptyList(),
        true))
  }

  override def advance(
      target: FileStoreTable,
      aggregates: JList[ScalarAggregateState],
      before: FileStoreTable,
      after: FileStoreTable,
      ranges: JList[Range],
      unchanged: Supplier[JList[Range]]): Optional[Result] = {
    val previous = aggregates.asScala.toSeq
    val result = evaluateState {
      for {
        oldPlan <- replay(previous)
        removed <- readChanges(before, ranges)
        added <- readChanges(after, ranges)
        updated = advanceStates(previous, removed, added, before, after, ranges, unchanged.get())
        newPlan <- replay(updated)
      } yield {
        val newRows = dataset(newPlan)
        if (sameResult(dataset(oldPlan), newRows)) {
          new Result(Collections.emptyList(), updated.asJava, false)
        } else {
          new Result(execution.write(target, newRows), updated.asJava, true)
        }
      }
    }
    Optional.ofNullable(result.orNull)
  }

  private def readChanges(
      input: FileStoreTable,
      ranges: JList[Range]): Option[Map[Slot, ScalarAggregateState]] = {
    if (measuredSlots.isEmpty) {
      return Some(Map.empty)
    }
    val measured = aggregate.copy(
      aggregateExpressions = changeMeasures,
      child = pin(aggregate.child, input, Some(ranges)))
    read(measuredSlots, collect(ReplaceExpressions(measured)).head, 0)
      .map(states => measuredSlots.zip(states).toMap)
  }

  private def advanceStates(
      previous: Seq[ScalarAggregateState],
      removed: Map[Slot, ScalarAggregateState],
      added: Map[Slot, ScalarAggregateState],
      before: FileStoreTable,
      after: FileStoreTable,
      changes: JList[Range],
      unchanged: => JList[Range]): Seq[ScalarAggregateState] = {
    lazy val remaining = unchanged
    val advanced = slots.zip(previous).map {
      case (slot: AdditiveSlot, state) => Right(slot.advance(state, removed(slot), added(slot)))
      case (slot: ExtremumSlot, state) => slot.advance(state, removed(slot), added(slot), after)
      case (slot: DistinctCountSlot, state) =>
        Right(slot.advance(state, before, after, changes, remaining))
    }
    val replacements =
      replaceExtrema(advanced.collect { case Left(request) => request }, after).iterator
    advanced.map {
      case Right(state) => state
      case Left(_) => replacements.next()
    }
  }

  private def replaceExtrema(
      requests: Seq[ExtremumReplacement],
      input: FileStoreTable): Seq[ScalarAggregateState] = {
    if (requests.isEmpty) {
      return Nil
    }
    val predicates = requests.map {
      request => pruning(request.bounds(request.slot.child) ++ request.slot.call.filter, input)
    }
    // Each request supplies a necessary predicate. Their union covers every replacement.
    val extra =
      if (predicates.forall(_.isDefined)) Seq(PredicateBuilder.or(predicates.flatten.asJava))
      else Nil
    val measures = requests.zipWithIndex.map {
      case (request, index) =>
        val value = request.slot.eligible
        val inRange = request.bounds(value).reduceLeft[Expression](And)
        request.slot.measure(
          request.slot.extremum(If(inRange, value, Literal.create(null, value.dataType))),
          s"replacement_$index")
    }
    val measured = aggregate.copy(
      aggregateExpressions = measures,
      child = pin(aggregate.child, input, None, extra))
    val row = collect(ReplaceExpressions(measured)).head
    requests.zipWithIndex.map {
      case (request, index) =>
        if (row.isNullAt(index)) request.added
        else request.slot.read(row, index).get
    }
  }

  private def pruning(filters: Seq[Expression], input: FileStoreTable): Option[Predicate] =
    Option(input).flatMap(SparkMaterializedView.sourcePredicate(filters, relation, _))

  private def read(
      slots: Seq[Slot],
      row: InternalRow,
      start: Int): Option[Seq[ScalarAggregateState]] = {
    val offsets = slots.scanLeft(start)((offset, slot) => offset + slot.width)
    val states = slots.zip(offsets).map { case (slot, offset) => slot.read(row, offset) }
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
    Some(project(literals))
  }

  private def project(literals: Map[ExprId, Literal]): LogicalPlan = {
    val projects = aggregate.aggregateExpressions.map {
      expression =>
        expression
          .transformDown { case call: AggregateExpression => literals(call.resultId) }
          .asInstanceOf[NamedExpression]
    }
    val rows = LocalRelation(Nil, Seq(InternalRow.empty))
    plan.transformDown { case node if node eq aggregate => Project(projects, rows) }
  }

  private def pin(
      query: LogicalPlan,
      input: FileStoreTable,
      ranges: Option[JList[Range]],
      extraPredicates: Seq[Predicate] = Nil): LogicalPlan =
    execution.pin(query, relation, input, scanPredicate.toSeq ++ extraPredicates, ranges)

  private def fullResult(input: FileStoreTable): LogicalPlan = {
    if (input == null) {
      return pin(plan, input, None)
    }
    val partitions = input.partitionKeys().asScala.toSet
    val table = new SparkTable(input) {
      override def newScanBuilder(options: CaseInsensitiveStringMap): ScanBuilder =
        new PaimonScanBuilder(input) {
          override def pushPredicates(predicates: Array[SparkPredicate]): Array[SparkPredicate] = {
            val (safe, residual) = predicates.partition(canPushFilter(_, partitions))
            val unsupported = super.pushPredicates(safe)
            hasPostScanPredicates = hasPostScanPredicates || residual.nonEmpty
            unsupported ++ residual
          }
        }
    }
    // Preserve both the pinned read schema and Spark's normal aggregate pushdown.
    val scan = SparkShimLoader.shim.copyDataSourceV2Relation(relation, table, relation.output)
    plan.transformUp { case source: DataSourceV2Relation if source == relation => scan }
  }

  // Catalyst simplifies filters before handing them to the scan builder. Keep predicates
  // whose file comparisons can differ from Spark's equality or ordering as residuals.
  private def canPushFilter(expression: V2Expression, partitions: Set[String]): Boolean =
    expression match {
      case filter: SparkPredicate if filter.name() == "IS_NULL" || filter.name() == "IS_NOT_NULL" =>
        filter.children() match {
          case Array(field: NamedReference) => sourceColumn(field).isDefined
          case _ => false
        }
      case field: NamedReference =>
        sourceColumn(field).exists {
          attribute =>
            SparkMaterializedView.supportsFileComparison(attribute.dataType) ||
            (attribute.dataType == StringType && partitions.contains(attribute.name))
        }
      case literal: V2Literal[_] =>
        literal.value() match {
          case value: UTF8String => UTF8String.fromString(value.toString) == value
          case _ => true
        }
      case filter: SparkPredicate => filter.children().forall(canPushFilter(_, partitions))
      case _ => false
    }

  private def sourceColumn(field: NamedReference): Option[AttributeReference] =
    field.fieldNames() match {
      case Array(name) => relation.output.find(_.name == name)
      case _ => None
    }

  private def dataset(query: LogicalPlan): DataFrame = PaimonUtils.createDataset(spark, query)

  private def collect(query: LogicalPlan): Array[InternalRow] =
    dataset(query).queryExecution.executedPlan.executeCollect()

  private def localRows(result: DataFrame): Option[Seq[BinaryRow]] =
    result.queryExecution.optimizedPlan match {
      case local: LocalRelation =>
        Some(local.data.map(row => serializer.toBinaryRow(wrapper.replace(row)).copy()))
      case _ => None
    }

  private def sameResult(before: DataFrame, after: DataFrame): Boolean =
    (localRows(before), localRows(after)) match {
      case (Some(oldRows), Some(newRows)) => oldRows == newRows
      case _ =>
        val delta = execution.delta(outputType, before, after)
        delta.isPresent && delta.get().isEmpty
    }

  private def evaluateState[T](evaluate: => Option[T]): Option[T] =
    try {
      evaluate
    } catch {
      case NonFatal(error)
          if ExceptionUtils
            .findThrowable(
              error,
              (cause: Throwable) =>
                cause match {
                  case sparkError: SparkThrowable =>
                    Option(sparkError.getSqlState).exists(
                      state => state.startsWith("22") || state == "P0001")
                  case _ => false
                }
            )
            .isPresent =>
        // Replay may evaluate an expression that the original Spark plan would prune.
        None
    }

  private def numericSlot(
      call: AggregateExpression,
      child: Expression,
      allowDecimal: Boolean): Option[Slot] =
    child.dataType match {
      case ByteType | ShortType | IntegerType | LongType =>
        Some(AdditiveSlot(call, Seq(child), Some(0)))
      case decimal: DecimalType if allowDecimal =>
        Some(AdditiveSlot(call, Seq(child), Some(decimal.scale)))
      case _ => None
    }

  private def extremumSlot(
      call: AggregateExpression,
      child: Expression,
      minimum: Boolean): Option[Slot] =
    if (SparkMaterializedView.supportsFileComparison(child.dataType)) {
      Some(ExtremumSlot(call, child, minimum))
    } else {
      None
    }

  sealed private trait Slot {
    def call: AggregateExpression

    def width: Int

    def measures(index: Int): Seq[NamedExpression]

    def read(row: InternalRow, offset: Int): Option[ScalarAggregateState]

    def value(state: ScalarAggregateState): Option[Literal]

    final def measure(function: AggregateFunction, name: String): NamedExpression =
      Alias(
        call.copy(
          aggregateFunction = function,
          filter = None,
          resultId = NamedExpression.newExprId),
        name)()

    // Keep shared operands conditional so Spark cannot evaluate them before FILTER.
    final def filteredValue(value: Expression): Expression =
      call.filter.fold(value)(
        condition => If(condition, value, Literal.create(null, value.dataType)))
  }

  private case class AdditiveSlot(
      call: AggregateExpression,
      args: Seq[Expression],
      scale: Option[Int])
    extends Slot {

    override def width: Int = if (scale.isDefined) 3 else 1

    override def measures(index: Int): Seq[NamedExpression] = {

      def trySum(child: Expression): AggregateFunction =
        FunctionRegistry.builtin
          .lookupFunction(FunctionIdentifier("try_sum"), Seq(child))
          .asInstanceOf[AggregateFunction]

      val inputs = if (args.isEmpty) Seq(Literal(1)) else args
      val filtered = inputs.map(filteredValue)
      val count = measure(Count(filtered), s"count_$index")
      scale match {
        case Some(s) =>
          val widened = Cast(filtered.head, DecimalType(38, s))
          Seq(
            count,
            measure(trySum(widened), s"sum_$index"),
            measure(trySum(Abs(widened)), s"absolute_sum_$index"))
        case None => Seq(count)
      }
    }

    override def read(row: InternalRow, offset: Int): Option[ScalarAggregateState] = {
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

    override def value(state: ScalarAggregateState): Option[Literal] = {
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

  private case class ExtremumSlot(call: AggregateExpression, child: Expression, minimum: Boolean)
    extends Slot {
    private val dataType = child.dataType
    private val ordering = TypeUtils.getInterpretedOrdering(dataType)
    val eligible: Expression = filteredValue(child)

    override def width: Int = 1

    def extremum(value: Expression): AggregateFunction = if (minimum) Min(value) else Max(value)

    override def measures(index: Int): Seq[NamedExpression] =
      Seq(measure(extremum(eligible), s"extremum_$index"))

    override def read(row: InternalRow, offset: Int): Option[ScalarAggregateState] = {
      val value = row.get(offset, dataType)
      Some(value match {
        case null => new ScalarAggregateState(0L, null, null)
        case decimal: Decimal =>
          new ScalarAggregateState(1L, null, null, decimal.toJavaBigDecimal.unscaledValue.toString)
        case other => new ScalarAggregateState(1L, null, null, other.toString)
      })
    }

    private def literal(state: ScalarAggregateState): Literal = {
      val value = Option(state.extremum()).map {
        encoded =>
          dataType match {
            case BooleanType => encoded.toBoolean
            case ByteType => encoded.toByte
            case ShortType => encoded.toShort
            case IntegerType | DateType => encoded.toInt
            case LongType => encoded.toLong
            case decimal: DecimalType =>
              val exact = new JBigDecimal(BigInt(encoded).bigInteger, decimal.scale)
              Decimal(exact, decimal.precision, decimal.scale)
            case _ => throw new IllegalStateException(s"Unsupported extremum type $dataType")
          }
      }.orNull
      Literal.create(value, dataType)
    }

    override def value(state: ScalarAggregateState): Option[Literal] =
      if (state.count() == (if (state.extremum() == null) 0L else 1L)) {
        Some(literal(state))
      } else {
        None
      }

    def advance(
        previous: ScalarAggregateState,
        removed: ScalarAggregateState,
        added: ScalarAggregateState,
        after: FileStoreTable): Either[ExtremumReplacement, ScalarAggregateState] = {
      val old = literal(previous)
      val candidate = literal(added)
      def atLeastAsGood(value: Any): Boolean =
        if (minimum) ordering.lteq(value, old.value) else ordering.gteq(value, old.value)

      if (old.value == null || (candidate.value != null && atLeastAsGood(candidate.value))) {
        return Right(added)
      }
      val removedValue = literal(removed).value
      if (removedValue == null || !ordering.equiv(removedValue, old.value)) {
        return Right(previous)
      }

      val equality = pruning(Seq(EqualTo(child, old)), after)
      if (equality.isEmpty) {
        // Let the batched search find a surviving copy as well as a replacement.
        return Left(ExtremumReplacement(this, old, candidate, added, includeOld = true))
      }
      val extra = equality.toSeq ++ pruning(call.filter.toSeq, after)
      val pinned = pin(aggregate.child, after, None, extra)
      val matching = Filter(EqualTo(eligible, old), pinned)
      val probe = Project(Seq(Alias(Literal(1), "present")()), matching)
      if (dataset(probe).queryExecution.executedPlan.executeTake(1).nonEmpty) {
        Right(previous)
      } else {
        Left(ExtremumReplacement(this, old, candidate, added))
      }
    }
  }

  private case class ExtremumReplacement(
      slot: ExtremumSlot,
      old: Literal,
      candidate: Literal,
      added: ScalarAggregateState,
      includeOld: Boolean = false) {

    def bounds(value: Expression): Seq[Expression] = {
      val afterOld = if (includeOld) {
        if (slot.minimum) GreaterThanOrEqual(value, old) else LessThanOrEqual(value, old)
      } else {
        if (slot.minimum) GreaterThan(value, old) else LessThan(value, old)
      }
      if (candidate.value == null) {
        Seq(afterOld)
      } else {
        // The new extremum from the changed rows is already known.
        val beforeCandidate =
          if (slot.minimum) LessThan(value, candidate) else GreaterThan(value, candidate)
        Seq(afterOld, beforeCandidate)
      }
    }
  }

  private case class DistinctCountSlot(call: AggregateExpression, args: Seq[Expression])
    extends Slot {
    override def width: Int = 1

    override def measures(index: Int): Seq[NamedExpression] = Seq(Alias(call, s"distinct_$index")())

    override def read(row: InternalRow, offset: Int): Option[ScalarAggregateState] =
      Some(new ScalarAggregateState(row.getLong(offset), null, null))

    override def value(state: ScalarAggregateState): Option[Literal] =
      if (state.count() < 0L) None else Some(Literal(state.count()))

    def advance(
        previous: ScalarAggregateState,
        before: FileStoreTable,
        after: FileStoreTable,
        changes: JList[Range],
        unchanged: JList[Range]): ScalarAggregateState = {
      val keys = args.zipWithIndex.map { case (arg, index) => Alias(arg, s"key_$index")() }
      val condition = (args.map(IsNotNull) ++ call.filter).reduceLeft[Expression](And)
      val tuples = Project(keys, Filter(condition, aggregate.child))
      val delta = membership.delta(
        tuples,
        args,
        before,
        after,
        changes,
        unchanged,
        call.filter.toSeq,
        nullableKeys = false)
      val sum = Alias(Sum(delta.output.last).toAggregateExpression(), "difference")()
      val result = collect(Aggregate(Nil, Seq(sum), delta)).head
      if (result.isNullAt(0)) {
        previous
      } else {
        new ScalarAggregateState(Math.addExact(previous.count(), result.getLong(0)), null, null)
      }
    }
  }
}
