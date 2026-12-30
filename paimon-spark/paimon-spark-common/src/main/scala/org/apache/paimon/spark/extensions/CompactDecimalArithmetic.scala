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
import org.apache.paimon.spark.catalyst.Compatibility.unwrapDecimalOperand
import org.apache.paimon.spark.util.OptionUtils

import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, LogicalPlan, Project}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.types.{Decimal, DecimalType, IntegerType, LongType}

/** Use Spark's long arithmetic for exact compact decimal expressions over append columns. */
private[spark] object CompactDecimalArithmetic extends Rule[LogicalPlan] {
  private case class Operand(value: Expression, precision: Int, scale: Int)

  // Peel only lossless widening casts. A narrower integer part can turn an input
  // into null, and reducing the scale can round it before multiplication.
  private def operand(input: Expression): Option[Operand] = unwrapDecimalOperand(input) match {
    case c: Cast if c.dataType.isInstanceOf[DecimalType] =>
      val t = c.dataType.asInstanceOf[DecimalType]
      operand(c.child).filter {
        x => t.scale >= x.scale && t.precision - t.scale >= x.precision - x.scale
      }
    case a: Attribute =>
      a.dataType match {
        case IntegerType => Some(Operand(new Cast(a, LongType, None), 10, 0))
        case d: DecimalType if d.precision <= 18 && d.scale >= 0 =>
          Some(Operand(UnscaledValue(a), d.precision, d.scale))
        case _ => None
      }
    case e => arithmetic(e)
  }

  // Spark 3.2/3.3 carry the result type on CheckOverflow. Newer arithmetic
  // expressions own the same range check. Never strip a narrowing cast.
  private def arithmetic(e: Expression): Option[Operand] = {
    val d = e.dataType match {
      case decimal: DecimalType if decimal.precision <= 18 && decimal.scale >= 0 => decimal
      case _ => return None
    }
    val expr = e match {
      case check: CheckOverflow => check.child
      case _ => e
    }
    def combine(x: Expression, y: Expression)(
        op: (Expression, Expression) => Expression): Option[Expression] =
      for {
        a <- operand(x)
        b <- operand(y)
        if a.scale == d.scale && b.scale == d.scale
        if math.max(a.precision, b.precision) < d.precision
      } yield op(a.value, b.value)

    val raw = expr match {
      case a: Add => combine(a.left, a.right)(new Add(_, _))
      case s: Subtract => combine(s.left, s.right)(new Subtract(_, _))
      case m: Multiply =>
        for {
          a <- operand(m.left)
          b <- operand(m.right)
          if a.precision + b.precision <= d.precision && a.scale + b.scale == d.scale
        } yield new Multiply(a.value, b.value)
      case div: Divide =>
        unwrapDecimalOperand(div.right) match {
          case Literal(c: Decimal, _: DecimalType) if c.scale >= 0 =>
            operand(div.left).flatMap(exactDivision(_, c, d))
          case _ => None
        }
      case _ => None
    }
    raw.map(Operand(_, d.precision, d.scale))
  }

  // An unscaled quotient is a product only when 10^(outScale - inScale) / c
  // is integral and even the largest allowed numerator fits the result type.
  // Use arbitrary precision for this proof at planning time, never per input row.
  private def exactDivision(a: Operand, c: Decimal, d: DecimalType): Option[Expression] = {
    val power = d.scale - a.scale + c.scale
    val divisor = BigInt(c.toJavaBigDecimal.unscaledValue())
    if (power < 0 || divisor == 0) return None
    val (factor, remainder) = BigInt(10).pow(power) /% divisor
    val maximum = (BigInt(10).pow(a.precision) - 1) * factor.abs
    if (remainder != 0 || maximum >= BigInt(10).pow(d.precision)) None
    else Some(new Multiply(a.value, Literal(factor.toLong)))
  }

  override def apply(plan: LogicalPlan): LogicalPlan = {
    val enabled =
      OptionUtils
        .getOptionString(SparkConnectorOptions.COMPACT_DECIMAL_ARITHMETIC_ENABLED)
        .toBoolean
    if (!enabled || plan.isStreaming) return plan

    plan.transformUp {
      case node @ (_: Aggregate | _: Project) =>
        // UNION inherits its first child's attribute IDs. Check every input to the
        // expression, without disqualifying an independent branch of the query.
        lazy val inputs = node.collectLeaves()
        lazy val eligible = inputs.forall {
          case r: DataSourceV2Relation => PaimonAppendRelation.ordinaryAppend(r)
          case _ => false
        }
        lazy val fields = AttributeSet(inputs.flatMap(_.output))
        node.transformExpressionsDown {
          // Exactness for every input also protects ANSI errors. Preserve the
          // original expression whenever overflow or rounding is possible.
          case e @ (_: CheckOverflow | _: Multiply | _: Add | _: Subtract | _: Divide)
              if e.dataType.isInstanceOf[DecimalType] && eligible && e.references.subsetOf(
                fields) =>
            arithmetic(e)
              .map(o => MakeDecimal(o.value, o.precision, o.scale, !conf.ansiEnabled))
              .filter(_.nullable == e.nullable)
              .getOrElse(e)
        }
    }
  }
}
