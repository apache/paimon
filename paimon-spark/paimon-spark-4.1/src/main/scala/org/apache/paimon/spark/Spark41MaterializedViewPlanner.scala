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

import org.apache.paimon.table.FileStoreTable

import org.apache.spark.sql.{PaimonUtils, SparkSession}
import org.apache.spark.sql.catalyst.analysis.{EliminateSubqueryAliases, UnresolvedFunction, UnresolvedRelation}
import org.apache.spark.sql.catalyst.expressions.SubqueryExpression
import org.apache.spark.sql.catalyst.optimizer.ReplaceExpressions
import org.apache.spark.sql.catalyst.plans.logical.{Filter, LogicalPlan, Project, SubqueryAlias, Union}
import org.apache.spark.sql.connector.catalog.{Identifier, TableCatalog}
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation

import scala.collection.mutable

/** Analyzes Spark 4.1 compound queries and binds their incremental refresh plans. */
final class Spark41MaterializedViewPlanner extends SparkMaterializedViewPlanner {

  private val SelectRequirement =
    "A materialized UNION ALL requires projections or filters over Paimon Data Evolution tables."

  override def analyze(
      spark: SparkSession,
      catalog: String,
      namespace: Seq[String],
      parsed: LogicalPlan): (LogicalPlan, Seq[Seq[String]]) = {
    if (!parsed.exists(_.isInstanceOf[Union])) {
      return SparkMaterializedView.analyzeSimple(spark, catalog, namespace, parsed)
    }
    val session = spark.sessionState
    val names = mutable.ArrayBuffer.empty[Seq[String]]
    val qualified = parsed.transformDown {
      case relation: UnresolvedRelation if !relation.isStreaming && relation.options.isEmpty =>
        val parts = relation.multipartIdentifier
        val name = parts.size match {
          case 1 => Seq(catalog) ++ namespace ++ parts
          case 2 => catalog +: parts
          case _ => parts
        }
        names += name
        relation.copy(multipartIdentifier = name)
    }
    qualified.foreach {
      node =>
        require(
          node match {
            case _: Project | _: Filter | _: Union | _: SubqueryAlias => true
            case relation: UnresolvedRelation => !relation.isStreaming && relation.options.isEmpty
            case _ => false
          },
          SelectRequirement
        )
        require(
          !node.expressions.exists(_.exists {
            case _: SubqueryExpression => true
            case function: UnresolvedFunction =>
              !SparkMaterializedView.isBuiltin(function.nameParts)
            case _ => false
          }),
          "The materialized table definition requires Spark built-in expressions."
        )
    }
    val sources = names.toList
    // A catalog view may analyze to one of the other explicitly named sources.
    sources.distinct.foreach {
      name =>
        val physical = session.catalogManager.catalog(name.head) match {
          case tables: TableCatalog if name.size >= 2 =>
            tables.loadTable(Identifier.of(name.drop(1).dropRight(1).toArray, name.last)) match {
              case SparkTable(_: FileStoreTable) => true
              case _ => false
            }
          case _ => false
        }
        require(physical, SelectRequirement)
    }
    val analyzed = PaimonUtils.createDataset(spark, qualified).queryExecution.analyzed
    val normalized = EliminateSubqueryAliases(ReplaceExpressions(analyzed))
    normalized.foreach {
      case relation: DataSourceV2Relation =>
        require(
          sources.exists(SparkMaterializedView.matchesSource(relation, _, session.conf.resolver)),
          SelectRequirement)
      case node => SparkMaterializedView.validateExpressions(node.expressions)
    }
    (normalized, sources)
  }

  override def bind(spark: SparkSession, plan: LogicalPlan): FileStoreTable => Unit =
    SparkMaterializedQueryRefresh.bind(spark, plan)
}
