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

import org.apache.spark.sql.SparkSessionExtensions
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, LogicalPlan, Project}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.types.{Decimal, DecimalType, IntegerType, LongType}

/** Use Spark's long arithmetic for exact compact decimal expressions over append columns. */
class PaimonDecimalProductExtensions extends (SparkSessionExtensions => Unit) {
  override def apply(extensions: SparkSessionExtensions): Unit =
    extensions.injectPreCBORule(_ => CompactDecimalProduct)
}

private[spark] object CompactDecimalProduct extends Rule[LogicalPlan] {
  private case class Operand(value: Expression, precision: Int, scale: Int)

  // Peel only lossless widening casts. A narrower integer part can turn an input
  // into null, and reducing the scale can round it before multiplication.
  private def operand(e: Expression): Option[Operand] = e match {
    case c: Cast if c.dataType.isInstanceOf[DecimalType] =>
      val t = c.dataType.asInstanceOf[DecimalType]
      operand(c.child).filter {
        x => t.scale >= x.scale && t.precision - t.scale >= x.precision - x.scale
      }
    case CheckOverflow(expr, d, true) if d.precision <= 18 && d.scale >= 0 =>
      // Same-scale sums and differences need at most one extra digit.
      def combine(x: Expression, y: Expression)(
          op: (Expression, Expression) => Expression): Option[Expression] =
        for {
          a <- operand(x)
          b <- operand(y)
          if a.scale == d.scale && b.scale == d.scale
          if math.max(a.precision, b.precision) < d.precision
        } yield op(a.value, b.value)
      val raw = expr match {
        case Add(PromotePrecision(x), PromotePrecision(y), false) =>
          combine(x, y)(Add(_, _, false))
        case Subtract(PromotePrecision(x), PromotePrecision(y), false) =>
          combine(x, y)(Subtract(_, _, false))
        case Multiply(PromotePrecision(x), PromotePrecision(y), false) =>
          for {
            a <- operand(x)
            b <- operand(y)
            if a.precision + b.precision <= d.precision && a.scale + b.scale == d.scale
          } yield Multiply(a.value, b.value, false)
        case Divide(PromotePrecision(x), Literal(c: Decimal, _: DecimalType), false)
            if c.scale >= 0 =>
          operand(x).flatMap(exactDivision(_, c, d))
        case _ => None
      }
      raw.map(Operand(_, d.precision, d.scale))
    case a: Attribute =>
      a.dataType match {
        case IntegerType => Some(Operand(Cast(a, LongType), 10, 0))
        case d: DecimalType if d.precision <= 18 && d.scale >= 0 =>
          Some(Operand(UnscaledValue(a), d.precision, d.scale))
        case _ => None
      }
    case _ => None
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
    else Some(Multiply(a.value, Literal(factor.toLong), false))
  }

  override def apply(plan: LogicalPlan): LogicalPlan = {
    if (plan.isStreaming || conf.ansiEnabled) return plan

    lazy val fields = AttributeSet(plan.collect {
      case r: DataSourceV2Relation if PaimonAppendRelation.ordinaryAppend(r) => r.output
    }.flatten)

    plan.transformUp {
      case node @ (_: Aggregate | _: Project) =>
        node.transformExpressionsDown {
          case e @ CheckOverflow(_, d, true)
              if d.precision <= 18 && e.references.subsetOf(fields) =>
            operand(e).map(o => MakeDecimal(o.value, o.precision, o.scale, true)).getOrElse(e)
        }
    }
  }
}
