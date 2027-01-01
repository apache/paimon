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

import org.apache.paimon.spark.SparkTable
import org.apache.paimon.spark.catalyst.analysis.PaimonV2Relation
import org.apache.paimon.spark.catalyst.analysis.expressions.ExpressionUtils.isPredicatePartitionColumnsOnly
import org.apache.paimon.table.FileStoreTable

import org.apache.spark.sql.catalyst.expressions.{And, AttributeReference, EqualTo, Expression, GetMapValue, Literal, Or, PredicateHelper, StartsWith}
import org.apache.spark.sql.catalyst.expressions.Literal.TrueLiteral
import org.apache.spark.sql.catalyst.plans.logical.{Filter, LogicalPlan}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.types.{MapType, StringType}
import org.apache.spark.unsafe.types.UTF8String

import scala.collection.JavaConverters._
import scala.collection.mutable

/** Adds implied prefix filters for file pruning while retaining the exact disjunction. */
private[spark] object PushDownDisjunctivePredicates extends Rule[LogicalPlan] with PredicateHelper {

  private val MaxPredicateNodes = 512

  override def apply(plan: LogicalPlan): LogicalPlan = {
    // Before Spark 3.4 map lookups can retain ANSI mode from when the query was analyzed.
    if (org.apache.spark.SPARK_VERSION < "3.4") {
      return plan
    }

    plan.transformUp {
      // Search tables apply pushed filters before ranking.
      case filter @ Filter(_, PaimonV2Relation(SparkTable(table: FileStoreTable))) =>
        addPrefixFilters(filter, table)
    }
  }

  private def addPrefixFilters(filter: Filter, table: FileStoreTable): Filter = {
    val condition = filter.condition
    val conjuncts = splitConjunctivePredicates(condition)
    if (
      !conjuncts.exists(_.isInstanceOf[Or]) || exceedsPredicateLimit(condition) ||
      !condition.deterministic ||
      !condition.references.subsetOf(filter.child.outputSet) || !isSafe(condition)
    ) {
      return filter
    }

    val extra = mutable.ArrayBuffer.empty[Expression]
    val rewritten = conjuncts.map {
      case or: Or =>
        extractPrefixes(or) match {
          // A disjunction of prefixes alone is already one of the conjuncts.
          case Some(candidate)
              if !conjuncts.exists(_.semanticEquals(candidate)) &&
                canPushPrefix(candidate, table) =>
            if (!extra.exists(_.semanticEquals(candidate))) {
              extra += candidate
            }
            // Keep the residual intact. Otherwise BooleanSimplification factors out B from
            // ((A AND X) OR B) AND (A OR B), introducing a duplicate A in the scan filter.
            EqualTo(or, TrueLiteral)
          case _ => or
        }
      case other => other
    }
    if (extra.isEmpty) filter else filter.copy(condition = (rewritten ++ extra).reduceLeft(And))
  }

  // Spark also generates code for pushed data filters alongside the original disjunction.
  private def exceedsPredicateLimit(condition: Expression): Boolean = {
    var nodes = 0
    condition.exists {
      _ =>
        nodes += 1
        nodes > MaxPredicateNodes
    }
  }

  // Partition filters are evaluated before the reader applies column masks.
  private def canPushPrefix(candidate: Expression, table: FileStoreTable): Boolean = {
    !table.coreOptions().queryAuthEnabled() ||
    !isPredicatePartitionColumnsOnly(candidate, table.partitionKeys().asScala.toSeq, conf.resolver)
  }

  // Pruning can skip evaluation of the residual. Determinism alone does not rule out
  // exceptions from casts, UDFs or other expressions.
  private def isSafe(expr: Expression): Boolean = expr match {
    case And(left, right) => isSafe(left) && isSafe(right)
    case Or(left, right) => isSafe(left) && isSafe(right)
    case StartsWith(attr: AttributeReference, Literal(value: UTF8String, StringType)) =>
      // SparkExpressionConverter converts the prefix through a Java String.
      attr.dataType == StringType && UTF8String.fromString(value.toString) == value
    case EqualTo(m: GetMapValue, lit: Literal) => isStringLookup(m, lit)
    case EqualTo(lit: Literal, m: GetMapValue) => isStringLookup(m, lit)
    case _ => false
  }

  private def isStringLookup(m: GetMapValue, lit: Literal): Boolean = {
    m.child.dataType match {
      case MapType(StringType, StringType, _) =>
        m.child.isInstanceOf[AttributeReference] && m.key.isInstanceOf[Literal] &&
        lit.dataType == StringType
      case _ => false
    }
  }

  private def extractPrefixes(expr: Expression): Option[Expression] = expr match {
    case prefix: StartsWith => Some(prefix)

    case And(left, right) =>
      (extractPrefixes(left), extractPrefixes(right)) match {
        case (Some(l), Some(r)) => Some(And(l, r))
        case (l, r) => l.orElse(r)
      }

    // (A AND X) OR (B AND Y) implies A OR B only if both branches contribute a condition.
    case Or(left, right) =>
      for {
        l <- extractPrefixes(left)
        r <- extractPrefixes(right)
      } yield Or(l, r)

    case _ => None
  }
}
