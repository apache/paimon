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

import org.apache.paimon.data.Timestamp
import org.apache.paimon.predicate.{FieldTransform, NestedFieldTransform, Predicate, PredicateBuilder, Transform}
import org.apache.paimon.spark.catalyst.optimizer.PushDownArrayPredicates
import org.apache.paimon.spark.util.SparkExpressionConverter.{toPaimonArrayLiteral, toPaimonArrayTransform, toPaimonLiteral, toPaimonTransform}
import org.apache.paimon.types.{ArrayType, DataType, DataTypeChecks, DataTypeFamily, MapType, RowType, VariantType}

import org.apache.spark.internal.Logging
import org.apache.spark.sql.connector.expressions.{Expression, Literal, NamedReference}
import org.apache.spark.sql.connector.expressions.filter.{And, Not, Or, Predicate => SparkPredicate}
import org.apache.spark.sql.types.{ArrayType => SparkArrayType}

import scala.collection.JavaConverters._

/** Conversion from [[SparkPredicate]] to [[Predicate]]. */
case class SparkV2FilterConverter(rowType: RowType) extends Logging {

  import org.apache.paimon.spark.SparkV2FilterConverter._

  val builder = new PredicateBuilder(rowType)

  def convert(sparkPredicate: SparkPredicate, ignoreFailure: Boolean = true): Option[Predicate] = {
    try {
      Some(convert(sparkPredicate))
    } catch {
      case _ if ignoreFailure => None
      case e: Throwable => throw e
    }
  }

  private def convert(sparkPredicate: SparkPredicate): Predicate = {
    // VARIANT has no literal representation in Paimon predicates. Spark exposes VARIANT as a
    // string, so keep such comparisons in Spark instead of pushing them down.
    if (comparesVariant(sparkPredicate)) {
      throw new UnsupportedOperationException(s"Convert $sparkPredicate is unsupported.")
    }

    sparkPredicate.name() match {
      case EQUAL_TO =>
        sparkPredicate match {
          case BinaryPredicate(transform, literal) =>
            if (isNaN(literal)) {
              builder.isNaN(transform)
            } else {
              equal(transform, literal)
            }
          case _ =>
            throw new UnsupportedOperationException(s"Convert $sparkPredicate is unsupported.")
        }

      case EQUAL_NULL_SAFE =>
        sparkPredicate match {
          case BinaryPredicate(transform, literal) =>
            if (literal == null) {
              builder.isNull(transform)
            } else if (isNaN(literal)) {
              builder.isNaN(transform)
            } else {
              PredicateBuilder.and(builder.isNotNull(transform), equal(transform, literal))
            }
          case _ =>
            throw new UnsupportedOperationException(s"Convert $sparkPredicate is unsupported.")
        }

      case NOT_EQUAL =>
        sparkPredicate match {
          case BinaryPredicate(transform, literal) =>
            nextMicro(transform, literal) match {
              case Some(next) =>
                PredicateBuilder.or(
                  builder.lessThan(transform, literal),
                  builder.greaterOrEqual(transform, next))
              case None => builder.notEqual(transform, literal)
            }
          case _ =>
            throw new UnsupportedOperationException(s"Convert $sparkPredicate is unsupported.")
        }

      case GREATER_THAN =>
        sparkPredicate match {
          case BinaryPredicate(transform, literal) =>
            nextMicro(transform, literal) match {
              case Some(next) => builder.greaterOrEqual(transform, next)
              case None => builder.greaterThan(transform, literal)
            }
          case _ =>
            throw new UnsupportedOperationException(s"Convert $sparkPredicate is unsupported.")
        }

      case GREATER_THAN_OR_EQUAL =>
        sparkPredicate match {
          case BinaryPredicate((transform, literal)) =>
            nextMicro(transform, literal)
            builder.greaterOrEqual(transform, literal)
          case _ =>
            throw new UnsupportedOperationException(s"Convert $sparkPredicate is unsupported.")
        }

      case LESS_THAN =>
        sparkPredicate match {
          case BinaryPredicate(transform, literal) =>
            nextMicro(transform, literal)
            builder.lessThan(transform, literal)
          case _ =>
            throw new UnsupportedOperationException(s"Convert $sparkPredicate is unsupported.")
        }

      case LESS_THAN_OR_EQUAL =>
        sparkPredicate match {
          case BinaryPredicate(transform, literal) =>
            nextMicro(transform, literal) match {
              case Some(next) => builder.lessThan(transform, next)
              case None => builder.lessOrEqual(transform, literal)
            }
          case _ =>
            throw new UnsupportedOperationException(s"Convert $sparkPredicate is unsupported.")
        }

      case IN =>
        sparkPredicate match {
          case MultiPredicate(transform, literals) =>
            if (exceedsSparkTimestampPrecision(transform)) {
              PredicateBuilder.or(literals.map(literal => equal(transform, literal)).asJava)
            } else {
              builder.in(transform, literals.toList.asJava)
            }
          case _ =>
            throw new UnsupportedOperationException(s"Convert $sparkPredicate is unsupported.")
        }

      case IS_NULL =>
        sparkPredicate match {
          case UnaryPredicate(transform) =>
            builder.isNull(transform)
          case _ =>
            throw new UnsupportedOperationException(s"Convert $sparkPredicate is unsupported.")
        }

      case IS_NOT_NULL =>
        sparkPredicate match {
          case UnaryPredicate(transform) =>
            builder.isNotNull(transform)
          case _ =>
            throw new UnsupportedOperationException(s"Convert $sparkPredicate is unsupported.")
        }

      case AND =>
        val and = sparkPredicate.asInstanceOf[And]
        PredicateBuilder.and(convert(and.left), convert(and.right()))

      case OR =>
        val or = sparkPredicate.asInstanceOf[Or]
        PredicateBuilder.or(convert(or.left), convert(or.right()))

      case NOT =>
        val not = sparkPredicate.asInstanceOf[Not]
        val negate = convert(not.child()).negate()
        if (negate.isPresent) {
          negate.get()
        } else {
          throw new UnsupportedOperationException(s"Convert $sparkPredicate is unsupported.")
        }

      case STRING_START_WITH =>
        sparkPredicate match {
          case BinaryPredicate(transform, literal) =>
            builder.startsWith(transform, literal)
          case _ =>
            throw new UnsupportedOperationException(s"Convert $sparkPredicate is unsupported.")
        }

      case STRING_END_WITH =>
        sparkPredicate match {
          case BinaryPredicate(transform, literal) =>
            builder.endsWith(transform, literal)
          case _ =>
            throw new UnsupportedOperationException(s"Convert $sparkPredicate is unsupported.")
        }

      case ARRAY_MEMBERSHIP =>
        sparkPredicate match {
          case ArrayLiteralPredicate(transform, literals)
              if !exceedsSparkArrayTimestampPrecision(transform) &&
                !literals.exists(isFloatingPointZero) =>
            builder.arraysOverlap(transform, literals.asJava)
          case ArrayElementPredicate(transform, literal)
              if !exceedsSparkArrayTimestampPrecision(transform) &&
                !isFloatingPointZero(literal) =>
            builder.arrayContains(transform, literal)
          case _ =>
            throw new UnsupportedOperationException(s"Convert $sparkPredicate is unsupported.")
        }

      case STRING_CONTAINS =>
        sparkPredicate match {
          case ArrayLiteralPredicate(transform, literals)
              if !exceedsSparkArrayTimestampPrecision(transform) &&
                !literals.exists(isFloatingPointZero) =>
            builder.arraysOverlap(transform, literals.asJava)
          case ArrayElementPredicate(transform, literal)
              if !exceedsSparkArrayTimestampPrecision(transform) &&
                !isFloatingPointZero(literal) =>
            builder.arrayContains(transform, literal)
          case BinaryPredicate(transform, literal)
              if !transform.outputType().isInstanceOf[ArrayType] =>
            builder.contains(transform, literal)
          case _ =>
            throw new UnsupportedOperationException(s"Convert $sparkPredicate is unsupported.")
        }

      case ALWAYS_TRUE =>
        PredicateBuilder.alwaysTrue()

      case ALWAYS_FALSE =>
        PredicateBuilder.alwaysFalse()

      case _ => throw new UnsupportedOperationException(s"Convert $sparkPredicate is unsupported.")
    }
  }

  private def equal(transform: Transform, literal: Object): Predicate = {
    nextMicro(transform, literal) match {
      case Some(next) =>
        PredicateBuilder.and(
          builder.greaterOrEqual(transform, literal),
          builder.lessThan(transform, next))
      case None => builder.equal(transform, literal)
    }
  }

  /**
   * Spark reads a timestamp with sub-microsecond precision truncated to whole microseconds, so a
   * comparison with a microsecond literal L holds for the stored values in [L, L + 1us). For such a
   * column, returns L + 1us so callers can compare the stored values with the microsecond
   * boundaries Spark sees. Only direct field accesses, including nested fields, can use these
   * boundaries. Keep null literals unchanged so that IN and NOT IN retain SQL null semantics.
   */
  private def nextMicro(transform: Transform, literal: Object): Option[Timestamp] = {
    if (!exceedsSparkTimestampPrecision(transform)) {
      None
    } else {
      (transform, literal) match {
        case (_: FieldTransform | _: NestedFieldTransform, null) => None
        case (_: FieldTransform | _: NestedFieldTransform, timestamp: Timestamp) =>
          Some(Timestamp.fromMicros(Math.addExact(timestamp.toMicros, 1L)))
        case _ =>
          throw new UnsupportedOperationException(
            s"Cannot align $transform with Spark's microsecond timestamps.")
      }
    }
  }

  private def comparesVariant(sparkPredicate: SparkPredicate): Boolean = {
    val children = sparkPredicate.children()
    children.exists(_.isInstanceOf[Literal[_]]) && children.exists {
      // Resolve the full path, a variant can also be nested inside a row or an array.
      case ref: NamedReference =>
        toPaimonTransform(ref, rowType).exists(transform => containsVariant(transform.outputType()))
      case _ => false
    }
  }

  private object UnaryPredicate {
    def unapply(sparkPredicate: SparkPredicate): Option[Transform] = {
      sparkPredicate.children() match {
        case Array(e: Expression) => toPaimonTransform(e, rowType)
        case _ => None
      }
    }
  }

  private object BinaryPredicate {
    def unapply(sparkPredicate: SparkPredicate): Option[(Transform, Object)] = {
      sparkPredicate.children() match {
        case Array(e: Expression, r: Literal[_]) =>
          toPaimonTransform(e, rowType) match {
            case Some(transform) => Some(transform, toPaimonLiteral(r))
            case _ => None
          }
        case _ => None
      }
    }
  }

  private object MultiPredicate {
    def unapply(sparkPredicate: SparkPredicate): Option[(Transform, Seq[Object])] = {
      sparkPredicate.children() match {
        case Array(e: Expression, rest @ _*)
            if rest.nonEmpty && rest.forall(_.isInstanceOf[Literal[_]]) =>
          val literals = rest.map(_.asInstanceOf[Literal[_]])
          if (literals.forall(_.dataType() == literals.head.dataType())) {
            toPaimonTransform(e, rowType) match {
              case Some(transform) => Some(transform, literals.map(toPaimonLiteral))
              case _ => None
            }
          } else {
            None
          }
        case _ => None
      }
    }
  }

  private object ArrayLiteralPredicate {
    def unapply(sparkPredicate: SparkPredicate): Option[(Transform, Seq[Object])] = {
      sparkPredicate.children() match {
        case Array(e: Expression, literal: Literal[_])
            if literal.value() != null && literal.dataType().isInstanceOf[SparkArrayType] =>
          toPaimonArrayTransform(e, rowType).collect {
            case transform if transform.outputType().isInstanceOf[ArrayType] =>
              (transform, toPaimonArrayLiteral(literal))
          }
        case _ => None
      }
    }
  }

  private object ArrayElementPredicate {
    def unapply(sparkPredicate: SparkPredicate): Option[(Transform, Object)] = {
      sparkPredicate.children() match {
        case Array(e: Expression, r: Literal[_])
            if r.value() != null && !r.dataType().isInstanceOf[SparkArrayType] =>
          toPaimonArrayTransform(e, rowType).collect {
            case transform if transform.outputType().isInstanceOf[ArrayType] =>
              (transform, toPaimonLiteral(r))
          }
        case _ => None
      }
    }
  }
}

object SparkV2FilterConverter extends Logging {

  private val EQUAL_TO = "="
  private val EQUAL_NULL_SAFE = "<=>"
  private val NOT_EQUAL = "<>"
  private val GREATER_THAN = ">"
  private val GREATER_THAN_OR_EQUAL = ">="
  private val LESS_THAN = "<"
  private val LESS_THAN_OR_EQUAL = "<="
  private val IN = "IN"
  private val IS_NULL = "IS_NULL"
  private val IS_NOT_NULL = "IS_NOT_NULL"
  private val AND = "AND"
  private val OR = "OR"
  private val NOT = "NOT"
  private val STRING_START_WITH = "STARTS_WITH"
  private val STRING_END_WITH = "ENDS_WITH"
  private val STRING_CONTAINS = "CONTAINS"
  private val ARRAY_MEMBERSHIP = PushDownArrayPredicates.ARRAY_MEMBERSHIP_SYMBOL
  private val ALWAYS_TRUE = "ALWAYS_TRUE"
  private val ALWAYS_FALSE = "ALWAYS_FALSE"

  private def exceedsSparkTimestampPrecision(transform: Transform): Boolean = {
    val outputType = transform.outputType()
    outputType != null && outputType.is(DataTypeFamily.TIMESTAMP) &&
    DataTypeChecks.getPrecision(outputType) > SPARK_TIMESTAMP_PRECISION
  }

  private def exceedsSparkArrayTimestampPrecision(transform: Transform): Boolean = {
    transform.outputType() match {
      case arrayType: ArrayType =>
        val elementType = arrayType.getElementType
        elementType != null && elementType.is(DataTypeFamily.TIMESTAMP) &&
        DataTypeChecks.getPrecision(elementType) > SPARK_TIMESTAMP_PRECISION
      case _ => false
    }
  }

  private val SPARK_TIMESTAMP_PRECISION = 6

  private def isNaN(value: Object): Boolean = value match {
    case f: java.lang.Float => f.isNaN
    case d: java.lang.Double => d.isNaN
    case _ => false
  }

  /** Whether a VARIANT is nested anywhere inside the type, including array elements and maps. */
  private def containsVariant(dataType: DataType): Boolean = dataType match {
    case _: VariantType => true
    case array: ArrayType => containsVariant(array.getElementType())
    case map: MapType => containsVariant(map.getKeyType()) || containsVariant(map.getValueType())
    case row: RowType => row.getFields.asScala.exists(field => containsVariant(field.`type`()))
    case _ => false
  }

  private def isFloatingPointZero(value: Object): Boolean = value match {
    case f: java.lang.Float => f == 0.0f
    case d: java.lang.Double => d == 0.0d
    case _ => false
  }

}
