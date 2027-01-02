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

package org.apache.paimon.spark.commands

import org.apache.spark.sql.PaimonUtils.createDataset
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.expressions.{Alias, And, Attribute, EqualNullSafe, EqualTo, Exists, Expression, ExprId, IsNotNull, IsNull, Literal, NamedExpression, Or, OuterReference, PredicateHelper}
import org.apache.spark.sql.catalyst.plans.logical.{Filter, LogicalPlan, Project, SubqueryAlias, Union}
import org.apache.spark.sql.execution.columnar.InMemoryRelation
import org.apache.spark.sql.types.{BooleanType, ByteType, DataType, DateType, IntegerType, LongType, ShortType, StringType}

/** Propagates statically bounded partition predicates through DE MERGE sources. */
private[commands] object MergeStaticPartitions extends PredicateHelper {
  private val MaxPredicateNodes = 512
  private val SupportedTypes: Set[DataType] =
    Set(StringType, ByteType, ShortType, IntegerType, LongType, DateType, BooleanType)

  def usesCache(spark: SparkSession, source: LogicalPlan): Boolean = {
    // Rewriting a cached source or one of its children can make Spark read a different view.
    createDataset(spark, source).queryExecution.withCachedData.collectWithSubqueries {
      case _: InMemoryRelation => true
    }.nonEmpty
  }

  def restrict(
      source: LogicalPlan,
      targetKeys: Seq[Attribute],
      condition: Expression): Option[(LogicalPlan, Option[Expression])] = {
    if (targetKeys.isEmpty) {
      return None
    }

    val equalities = splitConjunctivePredicates(condition).flatMap {
      case EqualTo(left: Attribute, right: Attribute) => Seq((left, right), (right, left))
      case EqualNullSafe(left: Attribute, right: Attribute) => Seq((left, right), (right, left))
      case _ => Nil
    }
    val sourceKeys = targetKeys.map {
      key =>
        equalities.collectFirst {
          case (left, right)
              if left.exprId == key.exprId && source.outputSet.contains(right) &&
                key.dataType == right.dataType && SupportedTypes.contains(key.dataType) =>
            right
        }
    }

    if (sourceKeys.exists(_.isEmpty)) {
      return None
    }
    val keys = sourceKeys.flatten
    if (keys.map(_.exprId).distinct.size != keys.size) {
      return None
    }
    val (rewritten, bound) = infer(source, keys, propagateExists = true)
    val target = bound.filter(complete(_, keys)).map(remap(_, keys, targetKeys))
    if (target.isDefined || !rewritten.fastEquals(source)) Some((rewritten, target)) else None
  }

  private def infer(
      plan: LogicalPlan,
      keys: Seq[Attribute],
      propagateExists: Boolean): (LogicalPlan, Option[Expression]) = plan match {
    case alias: SubqueryAlias =>
      val (child, bound) = infer(alias.child, keys, propagateExists)
      (alias.copy(child = child), bound)

    case project: Project =>
      val sourceKeys =
        keys.map(key => project.projectList.find(_.exprId == key.exprId).flatMap(directAttribute))
      if (sourceKeys.exists(_.isEmpty)) {
        (plan, None)
      } else {
        val childKeys = sourceKeys.flatten
        if (childKeys.map(_.exprId).distinct.size != childKeys.size) {
          (plan, None)
        } else {
          val (child, bound) = infer(project.child, childKeys, propagateExists)
          (project.copy(child = child), bound.map(remap(_, childKeys, keys)))
        }
      }

    case filter: Filter =>
      val (child, childBound) = infer(filter.child, keys, propagateExists)
      val terms = splitConjunctivePredicates(filter.condition)
      val own = terms.filter(partitionTerm(_, keys.map(_.exprId).toSet))
      val existence = if (propagateExists) {
        terms.collect { case exists: Exists => exists }.flatMap(existsBound(_, keys))
      } else {
        Nil
      }
      val condition = existence.foldLeft(filter.condition)(And(_, _))
      val bound = (own ++ childBound ++ existence).reduceOption(And)
      (filter.copy(condition = condition, child = child), bounded(bound))

    case union: Union if union.children.size <= 16 =>
      val positions = keys.map(key => union.output.indexWhere(_.exprId == key.exprId))
      if (positions.exists(_ < 0)) {
        (plan, None)
      } else {
        val branches = union.children.map {
          child =>
            val childKeys = positions.map(child.output)
            val (rewritten, bound) = infer(child, childKeys, propagateExists)
            (rewritten, bound.filter(complete(_, childKeys)).map(remap(_, childKeys, keys)))
        }
        val bound = if (branches.forall(_._2.isDefined)) {
          bounded(branches.flatMap(_._2).reduceOption(Or))
        } else None
        (union.copy(children = branches.map(_._1)), bound)
      }

    case _ => (plan, None)
  }

  private def existsBound(exists: Exists, outerKeys: Seq[Attribute]): Option[Expression] = {
    // EXISTS projects its SELECT list away. Correlation in its filter provides a necessary
    // partition constraint on the outer rows without executing any portion of USING.
    def correlationFilter(plan: LogicalPlan): Option[Filter] = plan match {
      case project: Project => correlationFilter(project.child)
      case alias: SubqueryAlias => correlationFilter(alias.child)
      case filter: Filter => Some(filter)
      case _ => None
    }

    correlationFilter(exists.plan).flatMap {
      filter =>
        val pairs = splitConjunctivePredicates(filter.condition).flatMap {
          case EqualTo(OuterReference(outer: Attribute), inner: Attribute) =>
            Seq((outer, inner, false))
          case EqualTo(inner: Attribute, OuterReference(outer: Attribute)) =>
            Seq((outer, inner, false))
          case EqualNullSafe(OuterReference(outer: Attribute), inner: Attribute) =>
            Seq((outer, inner, true))
          case EqualNullSafe(inner: Attribute, OuterReference(outer: Attribute)) =>
            Seq((outer, inner, true))
          case _ => Nil
        }
        val mappings = outerKeys.map {
          key =>
            pairs.collectFirst {
              case (outer, inner, nullSafe)
                  if outer.exprId == key.exprId && filter.child.outputSet.contains(inner) &&
                    outer.dataType == inner.dataType && SupportedTypes.contains(inner.dataType) =>
                (inner, nullSafe)
            }
        }
        if (mappings.exists(_.isEmpty)) {
          None
        } else {
          val innerKeys = mappings.flatten.map(_._1)
          if (innerKeys.map(_.exprId).distinct.size != innerKeys.size) {
            None
          } else {
            val (_, bound) = infer(filter, innerKeys, propagateExists = false)
            bound.filter(complete(_, innerKeys)).map {
              predicate =>
                outerKeys.zip(mappings.flatten).foldLeft(remap(predicate, innerKeys, outerKeys)) {
                  case (result, (outer, (_, false))) => And(result, IsNotNull(outer))
                  case (result, _) => result
                }
            }
          }
        }
    }
  }

  private def directAttribute(expression: NamedExpression): Option[Attribute] = expression match {
    case attribute: Attribute => Some(attribute)
    case Alias(attribute: Attribute, _) => Some(attribute)
    case _ => None
  }

  private def partitionTerm(expression: Expression, keys: Set[ExprId]): Boolean = {
    def key(attribute: Attribute, literal: Literal): Boolean =
      keys.contains(attribute.exprId) && attribute.dataType == literal.dataType

    expression match {
      case EqualTo(attribute: Attribute, literal: Literal) => key(attribute, literal)
      case EqualTo(literal: Literal, attribute: Attribute) => key(attribute, literal)
      case EqualNullSafe(attribute: Attribute, literal: Literal) => key(attribute, literal)
      case EqualNullSafe(literal: Literal, attribute: Attribute) => key(attribute, literal)
      case IsNull(attribute: Attribute) => keys.contains(attribute.exprId)
      case And(left, right) => partitionTerm(left, keys) && partitionTerm(right, keys)
      case Or(left, right) => partitionTerm(left, keys) && partitionTerm(right, keys)
      case _ => false
    }
  }

  private def bounded(expression: Option[Expression]): Option[Expression] =
    expression.filter(_.collect { case _: Expression => 1 }.size <= MaxPredicateNodes)

  private def complete(expression: Expression, keys: Seq[Attribute]): Boolean = {
    def constrainedKeys(term: Expression): Set[ExprId] = term match {
      case And(left, right) => constrainedKeys(left) ++ constrainedKeys(right)
      case Or(left, right) => constrainedKeys(left).intersect(constrainedKeys(right))
      case _: IsNotNull => Set.empty
      case _ => term.references.iterator.map(_.exprId).toSet
    }
    val constrained = constrainedKeys(expression)
    keys.forall(key => constrained.contains(key.exprId))
  }

  private def remap(
      expression: Expression,
      from: Seq[Attribute],
      to: Seq[Attribute]): Expression = {
    val replacements = from.map(_.exprId).zip(to).toMap
    expression.transform {
      case attribute: Attribute if replacements.contains(attribute.exprId) =>
        replacements(attribute.exprId)
    }
  }
}
