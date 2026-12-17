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

package org.apache.paimon.spark.catalyst.optimizer

import org.apache.paimon.spark.catalyst.analysis.PaimonRelation

import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.analysis.TypeCheckResult
import org.apache.spark.sql.catalyst.expressions.{And, ArrayContains, ArrayExists, ArraysOverlap, ArrayTransform, Attribute, AttributeSet, BinaryComparison, EqualTo, Expression, GetArrayStructFields, GetStructField, In, InSet, LambdaFunction, Literal, NamedLambdaVariable, PredicateHelper}
import org.apache.spark.sql.catalyst.expressions.codegen.{CodegenContext, CodegenFallback, ExprCode}
import org.apache.spark.sql.catalyst.plans.logical.{Filter, LogicalPlan}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.util.{ArrayData, GenericArrayData}
import org.apache.spark.sql.types.{ArrayType => SparkArrayType, DataType, DoubleType, FloatType, MapType, StructField, StructType, UserDefinedType}

import scala.collection.mutable

/** Makes literal array predicates visible to Spark's V2 predicate translator for Paimon scans. */
object PushDownArrayPredicates extends Rule[LogicalPlan] with PredicateHelper {

  /**
   * V2 predicate symbol used by Paimon's array membership wrappers. Spark's
   * [[org.apache.spark.sql.connector.util.V2ExpressionSQLBuilder]] formats `"&"` generically via
   * `visitBinaryArithmetic` without assuming quoted string literals (unlike `"CONTAINS"`, whose
   * `visitContains` strips quotes with `substring(1, length - 1)` and fails on single-character
   * literals such as single-digit integers).
   */
  private[spark] val ARRAY_MEMBERSHIP_SYMBOL: String = "&"

  override def apply(plan: LogicalPlan): LogicalPlan = plan.transformUp {
    case filter @ Filter(condition, child) if PaimonRelation.isPaimonTable(child) =>
      val outputSet = child.outputSet
      val conjuncts = splitConjunctivePredicates(condition)
      val rewritten = mutable.ArrayBuffer.empty[Expression]
      val extraCandidates = mutable.ArrayBuffer.empty[Expression]

      conjuncts.foreach {
        conjunct =>
          val transformed = rewriteExpression(conjunct, outputSet)
          rewritten.append(transformed)
          // For top-level positive exists(arr, x -> A AND B ...), keep the exact ArrayExists
          // filter and add implied membership candidates for global-index pruning.
          extractConjunctiveExistsCandidates(transformed, outputSet).foreach {
            candidate => extraCandidates.append(candidate)
          }
      }

      val finalConjuncts = mutable.ArrayBuffer.empty[Expression]
      finalConjuncts.appendAll(rewritten)
      extraCandidates.foreach {
        candidate =>
          if (!finalConjuncts.exists(_.semanticEquals(candidate))) {
            finalConjuncts.append(candidate)
          }
      }

      val newCondition = finalConjuncts.reduceLeft(And)
      if (newCondition.fastEquals(condition)) {
        filter
      } else {
        filter.copy(condition = newCondition)
      }
  }

  private def rewriteExpression(expr: Expression, outputSet: AttributeSet): Expression = {
    expr.transformDown {
      case ArrayContains(array, literal: Literal)
          if literal.value != null && !containsFloatingPointZero(literal) =>
        extractPushableArray(array, outputSet) match {
          case Some(target) => PaimonArrayContains(target, literal)
          case None => ArrayContains(array, literal)
        }

      case ArraysOverlap(array, literal: Literal)
          if literal.value != null && !containsFloatingPointZero(literal) =>
        extractPushableArray(array, outputSet) match {
          case Some(target) => PaimonArraysOverlap(target, literal)
          case None => ArraysOverlap(array, literal)
        }

      case ArraysOverlap(literal: Literal, array)
          if literal.value != null && !containsFloatingPointZero(literal) =>
        extractPushableArray(array, outputSet) match {
          case Some(target) => PaimonArraysOverlap(target, literal)
          case None => ArraysOverlap(literal, array)
        }

      case ex @ ArrayExists(
            attr: Attribute,
            lf @ LambdaFunction(body, Seq(lv: NamedLambdaVariable), _),
            followThreeValuedLogic)
          if attr.references.subsetOf(outputSet) && lf.references.isEmpty =>
        extractExistsMembershipAtom(attr, lv, body) match {
          case Some((target, literal, _)) =>
            PaimonArrayExists(target, literal, lf, followThreeValuedLogic)
          case None => ex
        }
    }
  }

  private def extractConjunctiveExistsCandidates(
      expr: Expression,
      outputSet: AttributeSet): Seq[Expression] = expr match {
    case ArrayExists(
          attr: Attribute,
          lf @ LambdaFunction(body: And, Seq(lv: NamedLambdaVariable), _),
          _) if attr.references.subsetOf(outputSet) && lf.references.isEmpty =>
      splitConjunctivePredicates(body).flatMap {
        atom =>
          extractExistsMembershipAtom(attr, lv, atom).map {
            case (target, literal, true) =>
              PaimonArraysOverlap(target, literal)
            case (target, literal, false) =>
              PaimonArrayContains(target, literal)
          }
      }
    case _ => Seq.empty
  }

  private def extractPushableArray(expr: Expression, outputSet: AttributeSet): Option[Expression] =
    expr match {
      case GetArrayStructFields(attr: Attribute, field, ordinal, numFields, containsNull)
          if attr.references.subsetOf(outputSet) &&
            attr.dataType.isInstanceOf[SparkArrayType] &&
            attr.dataType.asInstanceOf[SparkArrayType].elementType.isInstanceOf[StructType] &&
            isSupportedScalarType(field.dataType) =>
        Some(PaimonArrayField(attr, Literal(field.name), field, ordinal, numFields, containsNull))

      case ArrayTransform(
            attr: Attribute,
            LambdaFunction(GetStructField(lv: NamedLambdaVariable, ordinal, _), args, _))
          if attr.references.subsetOf(
            outputSet) && args.nonEmpty && lv.exprId == args.head.exprId =>
        buildArrayField(attr, ordinal).filter(af => isSupportedScalarType(af.field.dataType))

      case array
          if !array.isInstanceOf[GetArrayStructFields] &&
            !array.isInstanceOf[ArrayTransform] &&
            array.references.nonEmpty &&
            array.references.subsetOf(outputSet) =>
        Some(array)

      case _ => None
    }

  private def isSupportedScalarType(dataType: DataType): Boolean = dataType match {
    case _: SparkArrayType | _: StructType | _: MapType | _: UserDefinedType[_] => false
    case _ => true
  }

  private def isFloatingPointZero(value: Any): Boolean = value match {
    case f: java.lang.Float => f == 0.0f
    case d: java.lang.Double => d == 0.0d
    case _ => false
  }

  private def containsFloatingPointZero(literal: Literal): Boolean = {
    if (literal.value == null) {
      false
    } else {
      (literal.dataType, literal.value) match {
        case (FloatType, v) => isFloatingPointZero(v)
        case (DoubleType, v) => isFloatingPointZero(v)
        case (SparkArrayType(FloatType, _), arr: ArrayData) =>
          (0 until arr.numElements()).exists(i => !arr.isNullAt(i) && arr.getFloat(i) == 0.0f)
        case (SparkArrayType(DoubleType, _), arr: ArrayData) =>
          (0 until arr.numElements()).exists(i => !arr.isNullAt(i) && arr.getDouble(i) == 0.0d)
        case _ => false
      }
    }
  }

  private def buildArrayField(attr: Attribute, ordinal: Int): Option[PaimonArrayField] = {
    attr.dataType match {
      case SparkArrayType(st: StructType, arrayContainsNull)
          if ordinal >= 0 && ordinal < st.fields.length =>
        val field = st.fields(ordinal)
        Some(
          PaimonArrayField(
            attr,
            Literal(field.name),
            field,
            ordinal,
            st.fields.length,
            arrayContainsNull || field.nullable))
      case _ => None
    }
  }

  private def extractLambdaTarget(
      attr: Attribute,
      lv: NamedLambdaVariable,
      expr: Expression): Option[(Expression, DataType)] = expr match {
    case v: NamedLambdaVariable if v.exprId == lv.exprId =>
      attr.dataType match {
        case SparkArrayType(elemType, _) if isSupportedScalarType(elemType) =>
          Some((attr, elemType))
        case _ => None
      }
    case GetStructField(v: NamedLambdaVariable, ordinal, _) if v.exprId == lv.exprId =>
      buildArrayField(attr, ordinal)
        .filter(af => isSupportedScalarType(af.field.dataType))
        .map(af => (af, af.field.dataType))
    case _ => None
  }

  private def extractExistsMembershipAtom(
      attr: Attribute,
      lv: NamedLambdaVariable,
      atom: Expression): Option[(Expression, Literal, Boolean)] = atom match {
    case EqualTo(left, lit: Literal) if lit.value != null && !isFloatingPointZero(lit.value) =>
      extractLambdaTarget(attr, lv, left).collect {
        case (target, elemType) if lit.dataType == elemType => (target, lit, false)
      }

    case EqualTo(lit: Literal, right) if lit.value != null && !isFloatingPointZero(lit.value) =>
      extractLambdaTarget(attr, lv, right).collect {
        case (target, elemType) if lit.dataType == elemType => (target, lit, false)
      }

    case In(value, list) if list.nonEmpty && list.forall(_.isInstanceOf[Literal]) =>
      extractLambdaTarget(attr, lv, value).flatMap {
        case (target, elemType) =>
          val literals = list.asInstanceOf[Seq[Literal]]
          if (literals.forall(_.dataType == elemType)) {
            val nonNullValues = literals.collect { case l if l.value != null => l.value }
            if (nonNullValues.nonEmpty && !nonNullValues.exists(isFloatingPointZero)) {
              Some(
                (
                  target,
                  Literal(
                    new GenericArrayData(nonNullValues.toArray),
                    SparkArrayType(elemType, containsNull = false)),
                  true))
            } else {
              None
            }
          } else {
            None
          }
      }

    case InSet(value, hset) if hset.nonEmpty =>
      extractLambdaTarget(attr, lv, value).flatMap {
        case (target, elemType) =>
          val nonNullValues = hset.filter(_ != null).toArray
          if (nonNullValues.nonEmpty && !nonNullValues.exists(isFloatingPointZero)) {
            Some(
              (
                target,
                Literal(
                  new GenericArrayData(nonNullValues),
                  SparkArrayType(elemType, containsNull = false)),
                true))
          } else {
            None
          }
      }

    case _ => None
  }

  private[optimizer] def unwrapArrayExpr(expr: Expression): Expression = expr match {
    case af: PaimonArrayField => af.toGetArrayStructFields
    case other => other
  }
}

/**
 * Comparison-shaped V2 bridge for projecting a direct child field from an ARRAY<ROW> column (for
 * example `tags.tag_id` or `transform(tags, x -> x.tag_id)`).
 *
 * Only used as the left child of Paimon array predicate wrappers so Spark's V2 expression builder
 * can carry `(arrayColumn, childFieldName)` into `SparkV2FilterConverter`.
 */
private[spark] case class PaimonArrayField(
    left: Expression,
    right: Expression,
    field: StructField,
    ordinal: Int,
    numFields: Int,
    containsNull: Boolean)
  extends BinaryComparison {

  override def symbol: String = "="

  override def nullable: Boolean = left.nullable

  override def checkInputDataTypes(): TypeCheckResult = TypeCheckResult.TypeCheckSuccess

  def toGetArrayStructFields: GetArrayStructFields =
    GetArrayStructFields(left, field, ordinal, numFields, containsNull)

  override protected def nullSafeEval(leftValue: Any, rightValue: Any): Any =
    throw new UnsupportedOperationException(
      "PaimonArrayField must be evaluated via its enclosing array predicate.")

  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode =
    throw new UnsupportedOperationException(
      "PaimonArrayField must be evaluated via its enclosing array predicate.")

  override protected def withNewChildrenInternal(
      newLeft: Expression,
      newRight: Expression): PaimonArrayField = copy(left = newLeft, right = newRight)
}

/**
 * Spark's V2 expression builder translates [[BinaryComparison]] generically, but does not know
 * [[ArrayContains]]. This comparison-shaped wrapper keeps Spark's original evaluation semantics for
 * the residual filter while exposing an array membership marker to the connector.
 */
private[spark] case class PaimonArrayContains(left: Expression, right: Expression)
  extends BinaryComparison {

  private def original: ArrayContains =
    ArrayContains(PushDownArrayPredicates.unwrapArrayExpr(left), right)

  override def symbol: String = PushDownArrayPredicates.ARRAY_MEMBERSHIP_SYMBOL

  override def nullable: Boolean = original.nullable

  override def checkInputDataTypes(): TypeCheckResult = original.checkInputDataTypes()

  override def eval(input: InternalRow): Any = original.eval(input)

  override protected def nullSafeEval(leftValue: Any, rightValue: Any): Any =
    original.nullSafeEval(leftValue, rightValue)

  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode =
    original.doGenCode(ctx, ev)

  override protected def withNewChildrenInternal(
      newLeft: Expression,
      newRight: Expression): PaimonArrayContains = copy(left = newLeft, right = newRight)
}

/** Comparison-shaped V2 bridge for Spark's [[ArraysOverlap]] expression. */
private[spark] case class PaimonArraysOverlap(left: Expression, right: Expression)
  extends BinaryComparison {

  private def original: ArraysOverlap =
    ArraysOverlap(PushDownArrayPredicates.unwrapArrayExpr(left), right)

  override def symbol: String = PushDownArrayPredicates.ARRAY_MEMBERSHIP_SYMBOL

  override def nullable: Boolean = original.nullable

  override def checkInputDataTypes(): TypeCheckResult = original.checkInputDataTypes()

  override def eval(input: InternalRow): Any = original.eval(input)

  override protected def nullSafeEval(leftValue: Any, rightValue: Any): Any =
    original.nullSafeEval(leftValue, rightValue)

  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode =
    original.doGenCode(ctx, ev)

  override protected def withNewChildrenInternal(
      newLeft: Expression,
      newRight: Expression): PaimonArraysOverlap = copy(left = newLeft, right = newRight)
}

/**
 * Comparison-shaped V2 bridge for Spark's [[ArrayExists]] expression when its lambda tests scalar
 * or direct ARRAY<ROW> child equality / IN membership against literal values.
 */
private[spark] case class PaimonArrayExists(
    left: Expression,
    right: Expression,
    originalFunction: LambdaFunction,
    followThreeValuedLogic: Boolean)
  extends BinaryComparison
  with CodegenFallback {

  private def original: ArrayExists = {
    val arrayExpr = left match {
      case af: PaimonArrayField => af.left
      case other => other
    }
    ArrayExists(arrayExpr, originalFunction, followThreeValuedLogic)
  }

  override def symbol: String = PushDownArrayPredicates.ARRAY_MEMBERSHIP_SYMBOL

  override def nullable: Boolean = original.nullable

  override def checkInputDataTypes(): TypeCheckResult = original.checkInputDataTypes()

  override def eval(input: InternalRow): Any = original.eval(input)

  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode =
    super[CodegenFallback].doGenCode(ctx, ev)

  override protected def nullSafeEval(leftValue: Any, rightValue: Any): Any =
    throw new UnsupportedOperationException(
      "PaimonArrayExists evaluates via eval() and CodegenFallback.")

  override protected def withNewChildrenInternal(
      newLeft: Expression,
      newRight: Expression): PaimonArrayExists = copy(left = newLeft, right = newRight)
}
