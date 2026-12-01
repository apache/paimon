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

import org.apache.paimon.utils.Range

import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Alias, And, Ascending, AttributeReference, CumeDist, CurrentRow, DenseRank, EqualTo, Expression, FrameLessOffsetWindowFunction, FrameType, GreaterThanOrEqual, IsNull, LessThanOrEqual, Literal, NthValue, NullsFirst, Or, PercentRank, RangeFrame, Rank, RowFrame, SortOrder, SpecifiedWindowFrame, UnboundedFollowing, UnboundedPreceding, WindowExpression, WindowSpecDefinition}
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, Count, First, Last, Max, Min, Sum}
import org.apache.spark.sql.catalyst.plans.logical.{Filter, LogicalPlan, Project, Union, Window}
import org.apache.spark.sql.types.{ByteType, IntegerType, LongType, ShortType}

import scala.collection.JavaConverters._
import scala.util.Try

/** Identifies independent window groups and scopes finite global frames to affected rows. */
private[spark] object SparkMaterializedWindowRefresh {

  private val MaxDisjunctions = 128
  private val MaxRowOffset = 128
  private val MaxSampledKeys = 4096
  private val MinProbeRadius = 64L
  private val ProbeExpansion = 16L

  /** An empty key list means each output row can be refreshed on its own. */
  def refreshKeys(window: Window): Option[Seq[Expression]] = {
    val independentFrames = window.windowExpressions.map {
      case Alias(
            WindowExpression(function, WindowSpecDefinition(_, _, frame: SpecifiedWindowFrame)),
            _) if rowLocal(function, frame) =>
        Some(RowFrame)
      case Alias(
            WindowExpression(
              function,
              WindowSpecDefinition(_, _, SpecifiedWindowFrame(RangeFrame, CurrentRow, CurrentRow))),
            _) if peerIndependent(function) =>
        Some(RangeFrame)
      case _ => None
    }
    if (independentFrames.forall(_.contains(RowFrame))) {
      Some(Nil)
    } else if (window.partitionSpec.nonEmpty) {
      Some(window.partitionSpec)
    } else if (window.orderSpec.nonEmpty && independentFrames.forall(_.isDefined)) {
      // RANGE CURRENT ROW compares the full ORDER BY tuple, including NULL peers.
      Some(window.orderSpec.map(_.child))
    } else None
  }

  def needsUniqueOrder(window: Window): Boolean = window.windowExpressions.exists {
    case Alias(WindowExpression(_: Rank | _: DenseRank | _: PercentRank | _: CumeDist, _), _) =>
      false
    case Alias(
          WindowExpression(function, WindowSpecDefinition(_, _, frame: SpecifiedWindowFrame)),
          _) =>
      val wholePartition = frame.lower == UnboundedPreceding && frame.upper == UnboundedFollowing
      !rowLocal(function, frame) &&
      !((frame.frameType == RangeFrame || wholePartition) && peerIndependent(function))
    case _ => true
  }

  private def rowLocal(function: Expression, frame: SpecifiedWindowFrame): Boolean = {
    def currentRow(bound: Expression): Boolean = bound == CurrentRow || zeroRowOffset(bound)

    frame.frameType == RowFrame && currentRow(frame.lower) && currentRow(frame.upper) &&
    (function match {
      case _: AggregateExpression | _: NthValue => true
      case function: FrameLessOffsetWindowFunction => zeroRowOffset(function.offset)
      case _ => false
    })
  }

  private def zeroRowOffset(expression: Expression): Boolean =
    expression.dataType == IntegerType && offset(expression).contains(BigInt(0))

  def bind(window: Window): Option[Plan] = window.orderSpec match {
    case Seq(order @ SortOrder(key: AttributeReference, _, _, _))
        if window.partitionSpec.isEmpty && (key.dataType == IntegerType || key.dataType == LongType) =>
      val domain = new IntegralKey(key)
      val frames = window.windowExpressions.flatMap {
        case Alias(
              WindowExpression(
                function,
                WindowSpecDefinition(_, _, SpecifiedWindowFrame(kind, lower, upper))),
              _) if supportedFunction(function, kind) =>
          for {
            first <- offset(lower)
            last <- offset(upper)
            // Express both frame types in ascending key order.
            frame =
              if (order.direction == Ascending) Offsets(first, last) else Offsets(-last, -first)
            min = if (kind == RowFrame) BigInt(-MaxRowOffset) else domain.min
            max = if (kind == RowFrame) BigInt(MaxRowOffset) else domain.max
            if frame.lower >= min && frame.upper <= max && frame.lower <= frame.upper
          } yield kind -> frame
        case _ => None
      }
      if (frames.isEmpty || frames.size != window.windowExpressions.size) return None
      val kind = frames.head._1
      val offsets = frames.map(_._2).distinct
      if (frames.exists(_._1 != kind)) None
      else Some(new Plan(window, domain, kind, offsets))
    case _ => None
  }

  private def supportedFunction(function: Expression, frameType: FrameType): Boolean =
    function match {
      case _ if peerIndependent(function) => true
      case aggregate: AggregateExpression if frameType == RowFrame =>
        aggregate.aggregateFunction match {
          case _: First | _: Last => true
          case _ => false
        }
      case _: NthValue => frameType == RowFrame
      case offset: FrameLessOffsetWindowFunction =>
        frameType == RowFrame && !offset.ignoreNulls
      case _ => false
    }

  private def peerIndependent(function: Expression): Boolean = function match {
    case AggregateExpression(_: Count, _, _, _, _) => true
    case AggregateExpression(min: Min, _, _, _, _) =>
      SparkMaterializedQueryRefresh.canPushKeyFilter(min.child)
    case AggregateExpression(max: Max, _, _, _, _) =>
      SparkMaterializedQueryRefresh.canPushKeyFilter(max.child)
    case AggregateExpression(sum: Sum, _, _, _, _) =>
      // These inputs use an exact BIGINT accumulator and cannot overflow in a Spark frame.
      sum.child.dataType match {
        case ByteType | ShortType | IntegerType => true
        case _ => false
      }
    case _ => false
  }

  private def offset(bound: Expression): Option[BigInt] = bound match {
    case CurrentRow => Some(BigInt(0))
    case value if value.foldable =>
      // An empty input can eliminate the window before Spark evaluates its bounds.
      Try(value.eval()).toOption.flatMap {
        case number: Int => Some(BigInt(number))
        case number: Long => Some(BigInt(number))
        case _ => None
      }
    case _ => None
  }

  private case class Offsets(lower: BigInt, upper: BigInt)

  private case class Scope(affected: Expression, before: Expression, after: Expression)

  private case class Neighbors(range: Range, lowerOpen: Boolean, upperOpen: Boolean) {
    def verifyAlso(other: Neighbors): Neighbors =
      copy(lowerOpen = lowerOpen || other.lowerOpen, upperOpen = upperOpen || other.upperOpen)
  }

  private case class BandScope(band: Range, affected: Range, before: Neighbors, after: Neighbors)

  private class IntegralKey(val attribute: AttributeReference) {
    private val intKey = attribute.dataType == IntegerType
    val min: BigInt = if (intKey) BigInt(Int.MinValue) else BigInt(Long.MinValue)
    val max: BigInt = if (intKey) BigInt(Int.MaxValue) else BigInt(Long.MaxValue)

    def value(row: InternalRow): Long = if (intKey) row.getInt(0).toLong else row.getLong(0)

    def interval(lower: BigInt, upper: BigInt): Option[Range] = {
      val from = lower.max(min)
      val to = upper.min(max)
      if (from <= to) Some(new Range(from.toLong, to.toLong)) else None
    }

    private def literal(value: Long): Literal = if (intKey) Literal(value.toInt) else Literal(value)

    def predicate(ranges: Seq[Range], includeNull: Boolean = false): Expression = {
      val numeric = ranges.map {
        range =>
          if (range.from == range.to) EqualTo(attribute, literal(range.from))
          else
            And(
              GreaterThanOrEqual(attribute, literal(range.from)),
              LessThanOrEqual(attribute, literal(range.to)))
      }
      val conditions = if (includeNull) numeric :+ IsNull(attribute) else numeric
      conditions.reduceLeftOption[Expression](Or).getOrElse(Literal(false))
    }
  }

  private def merge(ranges: Seq[Range]): Seq[Range] =
    Range
      .coalesceSorted(Range.sortAndMergeOverlap(ranges.asJava, true), MaxDisjunctions)
      .asScala
      .toSeq

  final class Plan private[SparkMaterializedWindowRefresh] (
      window: Window,
      domain: IntegralKey,
      frameType: FrameType,
      frames: Seq[Offsets]) {
    val key: AttributeReference = domain.attribute
    // Adjacent RANGE keys can share one predicate. ROWS probes one band per changed key.
    val changedKeyLimit: Int = if (frameType == RangeFrame) MaxSampledKeys else MaxDisjunctions

    def restrict(
        before: LogicalPlan,
        after: LogicalPlan,
        changed: Array[InternalRow],
        takeRows: (LogicalPlan, Int) => Array[InternalRow]): Option[(LogicalPlan, LogicalPlan)] = {
      val includeNull = changed.exists(_.isNullAt(0))
      val values = changed.iterator.filterNot(_.isNullAt(0)).map(domain.value).toVector
      val scope = frameType match {
        case RangeFrame => rangeScope(before, after, values, includeNull, takeRows)
        case RowFrame if !includeNull => rowsScope(before, after, values, takeRows)
        case _ => None
      }
      scope.map {
        selected =>
          def scoped(input: LogicalPlan, required: Expression): LogicalPlan =
            Filter(selected.affected, window.copy(child = Filter(required, input)))
          scoped(before, selected.before) -> scoped(after, selected.after)
      }
    }

    private def rangeScope(
        before: LogicalPlan,
        after: LogicalPlan,
        changed: Seq[Long],
        includeNull: Boolean,
        takeRows: (LogicalPlan, Int) => Array[InternalRow]): Option[Scope] = {
      // Spark adds offsets using the key type. An overflow can make frame bounds nonmonotonic.
      val unsafe = domain.interval(domain.min, domain.min - frames.map(_.lower).min - 1).toSeq ++
        domain.interval(domain.max - frames.map(_.upper).max + 1, domain.max)
      if (unsafe.nonEmpty) {
        val condition = domain.predicate(unsafe)
        val extremes = Union(
          Seq(before, after).map(input => Project(Seq(key), Filter(condition, input))))
        if (takeRows(extremes, 1).nonEmpty) return None
      }

      val affected = merge(changed.flatMap {
        value =>
          // An anchor x reads y when x + lower <= y <= x + upper.
          new Range(value, value) +: frames.flatMap(
            frame => domain.interval(BigInt(value) - frame.upper, BigInt(value) - frame.lower))
      })
      val context = merge(affected ++ affected.flatMap {
        range =>
          frames.flatMap(
            frame =>
              domain.interval(BigInt(range.from) + frame.lower, BigInt(range.to) + frame.upper))
      })
      val select = domain.predicate(affected, includeNull)
      val required = domain.predicate(context, includeNull)
      Some(Scope(select, required, required))
    }

    private def rowsScope(
        before: LogicalPlan,
        after: LogicalPlan,
        changed: Seq[Long],
        takeRows: (LogicalPlan, Int) => Array[InternalRow]): Option[Scope] = {
      val preceding = (-frames.map(_.lower).min).max(BigInt(0)).toInt
      val following = frames.map(_.upper).max.max(BigInt(0)).toInt

      def attempt(radius: Long, canWiden: Boolean): Option[Scope] = {
        val bands =
          changed.map(key => key -> domain.interval(BigInt(key) - radius, BigInt(key) + radius).get)
        val condition = domain.predicate(merge(bands.map(_._2)))
        def localKeys(input: LogicalPlan): Option[Array[Long]] = {
          val sample = takeRows(Project(Seq(key), Filter(condition, input)), MaxSampledKeys + 1)
          if (sample.length > MaxSampledKeys) None else Some(sample.map(domain.value).sorted)
        }
        for {
          oldKeys <- localKeys(before)
          newKeys <- localKeys(after)
          result <- {
            val scopes = bands.map {
              case (at, band) =>
                val old = oldKeys.filter(value => band.from <= value && value <= band.to)
                val current = newKeys.filter(value => band.from <= value && value <= band.to)
                val point = new Range(at, at)
                // A changed row can affect anchors before it by the following offset and
                // anchors after it by the preceding offset, including when a frame skips itself.
                val oldAnchors = extend(old, band, point, following, preceding)
                val newAnchors = extend(current, band, point, following, preceding)
                val affected = new Range(
                  math.min(oldAnchors.range.from, newAnchors.range.from),
                  math.max(oldAnchors.range.to, newAnchors.range.to))
                // Both results need the same output key range, with each snapshot's own context.
                val oldContext =
                  extend(old, band, affected, preceding, following).verifyAlso(oldAnchors)
                val newContext =
                  extend(current, band, affected, preceding, following).verifyAlso(newAnchors)
                BandScope(band, affected, oldContext, newContext)
            }
            val previous = merge(scopes.map(_.before.range))
            val current = merge(scopes.map(_.after.range))
            if (hasTies(oldKeys, previous) || hasTies(newKeys, current)) {
              None
            } else {
              val checks = outsideBands(before, scopes.map(s => s.band -> s.before)).toSeq ++
                outsideBands(after, scopes.map(s => s.band -> s.after))
              val more = checks
                .reduceLeftOption[LogicalPlan]((left, right) => Union(Seq(left, right)))
                .exists(check => takeRows(check, 1).nonEmpty)
              if (more) {
                if (canWiden) attempt(radius * ProbeExpansion, canWiden = false) else None
              } else {
                Some(
                  Scope(
                    domain.predicate(merge(scopes.map(_.affected))),
                    domain.predicate(previous),
                    domain.predicate(current)))
              }
            }
          }
        } yield result
      }

      attempt(math.max(MinProbeRadius, 4L * (preceding + following)), canWiden = true)
    }

    private def outsideBands(
        input: LogicalPlan,
        bands: Seq[(Range, Neighbors)]): Option[LogicalPlan] = {
      // A short sample represents a true edge only if that side of the band has no more rows.
      val below = bands.collect { case (band, scope) if scope.lowerOpen => band.from }
      val above = bands.collect { case (band, scope) if scope.upperOpen => band.to }
      val ranges = below
        .reduceOption((left, right) => math.max(left, right))
        .flatMap(bound => domain.interval(domain.min, BigInt(bound) - 1))
        .toSeq ++
        above
          .reduceOption((left, right) => math.min(left, right))
          .flatMap(bound => domain.interval(BigInt(bound) + 1, domain.max))
      val order = window.orderSpec.head
      val nullsBelow = (order.direction == Ascending) == (order.nullOrdering == NullsFirst)
      val includeNull = if (nullsBelow) below.nonEmpty else above.nonEmpty
      if (ranges.isEmpty && !includeNull) None
      else Some(Project(Seq(key), Filter(domain.predicate(ranges, includeNull), input)))
    }
  }

  private def extend(
      keys: Array[Long],
      band: Range,
      selected: Range,
      preceding: Int,
      following: Int): Neighbors = {
    val below = keys.lastIndexWhere(_ < selected.from) + 1
    val above = keys.indexWhere(_ > selected.to)
    val lowerOpen = below < preceding
    val upperOpen = following > 0 && (above < 0 || keys.length - above < following)
    val from =
      if (lowerOpen) band.from
      else if (preceding == 0) selected.from
      else keys(below - preceding)
    val to =
      if (upperOpen) band.to
      else if (following == 0) selected.to
      else keys(above + following - 1)
    Neighbors(new Range(from, to), lowerOpen, upperOpen)
  }

  private def hasTies(keys: Array[Long], context: Seq[Range]): Boolean =
    keys.iterator.zip(keys.iterator.drop(1)).exists {
      case (left, right) =>
        left == right && context.exists(range => range.from <= left && left <= range.to)
    }
}
