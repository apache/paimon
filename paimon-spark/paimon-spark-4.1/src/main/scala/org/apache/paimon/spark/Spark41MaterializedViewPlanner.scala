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
import org.apache.spark.sql.catalyst.analysis.{EliminateSubqueryAliases, FunctionRegistry, UnresolvedFunction, UnresolvedGenerator, UnresolvedHaving, UnresolvedRelation, UnresolvedTableValuedFunction, UnresolvedTVFAliases}
import org.apache.spark.sql.catalyst.expressions.{Alias, AttributeReference, Exists, Generator, LateralSubquery, ListQuery, OuterReference, SubqueryExpression}
import org.apache.spark.sql.catalyst.optimizer.{InlineCTE, PullupCorrelatedPredicates, ReplaceExpressions, RewritePredicateSubquery}
import org.apache.spark.sql.catalyst.planning.PhysicalOperation
import org.apache.spark.sql.catalyst.plans.{Cross, Inner}
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, Distinct, Filter, Generate, Join, LateralJoin, LogicalPlan, OneRowRelation, Pivot, Project, SetOperation, SubqueryAlias, Union, Unpivot, UnresolvedWith, WithCTE, WithWindowDefinition}
import org.apache.spark.sql.connector.catalog.{Identifier, TableCatalog}
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.paimon.shims.SparkShimLoader

import java.util.Locale

import scala.collection.mutable

/** Analyzes Spark 4.1 compound queries and binds their incremental refresh plans. */
final class Spark41MaterializedViewPlanner extends SparkMaterializedViewPlanner {

  private val SelectRequirement =
    "The materialized table definition must be a SELECT over one or more Paimon Data Evolution tables."
  private val LateralGeneratorRequirement =
    "LATERAL refresh requires an INNER or CROSS join with a built-in row generator."
  private val LateralGenerators = Set(
    "explode",
    "explode_outer",
    "inline",
    "inline_outer",
    "json_tuple",
    "posexplode",
    "posexplode_outer",
    "stack",
    "variant_explode",
    "variant_explode_outer")

  override def analyze(
      spark: SparkSession,
      catalog: String,
      namespace: Seq[String],
      parsed: LogicalPlan): (LogicalPlan, Seq[Seq[String]]) = {
    val session = spark.sessionState
    val names = mutable.ArrayBuffer.empty[Seq[String]]
    val qualified = qualifySource(parsed, catalog, namespace, session.conf.resolver, Nil, names)
    foreachPlan(qualified) {
      node =>
        require(
          !node.expressions.exists(_.exists {
            case function: UnresolvedFunction =>
              !SparkMaterializedView.isBuiltin(function.nameParts)
            case generator: UnresolvedGenerator =>
              generator.name.database.nonEmpty || generator.name.catalog.nonEmpty ||
              !FunctionRegistry.builtin.functionExists(generator.name)
            case _ => false
          }),
          "The materialized table definition requires Spark built-in functions."
        )
        require(
          !node.expressions.exists(_.exists {
            case _: Exists | _: ListQuery if node.isInstanceOf[Filter] => false
            case _: LateralSubquery if node.isInstanceOf[LateralJoin] => false
            case _: SubqueryExpression => true
            case _ => false
          }),
          SelectRequirement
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
    val analyzed = lowerLateralGenerators(
      PaimonUtils.createDataset(spark, qualified).queryExecution.analyzed)
    foreachPlan(analyzed) {
      node =>
        SparkMaterializedView.validateExpressions(
          node.expressions,
          {
            case _: Exists | _: ListQuery => node.isInstanceOf[Filter]
            case _ => false
          })
    }
    val inlined = if (analyzed.collectWithSubqueries { case cte: WithCTE => cte }.nonEmpty) {
      InlineCTE(alwaysInline = true).apply(analyzed)
    } else analyzed
    val rewritten = if (inlined.subqueriesAll.nonEmpty) {
      RewritePredicateSubquery(PullupCorrelatedPredicates(inlined))
    } else inlined
    val normalized = EliminateSubqueryAliases(ReplaceExpressions(rewritten))
    normalized.foreach {
      case relation: DataSourceV2Relation =>
        require(
          sources.exists(SparkMaterializedView.matchesSource(relation, _, session.conf.resolver)),
          SelectRequirement)
      case node => SparkMaterializedView.validateExpressions(node.expressions)
    }
    (normalized, sources)
  }

  override def prefer(plan: LogicalPlan): Boolean = plan match {
    case PhysicalOperation(projects, _, _: Join) =>
      projects.forall(project => SparkMaterializedView.supportsFileComparison(project.dataType)) &&
      !projects.exists(_.name.equalsIgnoreCase("_row_kind_"))
    case aggregate: Aggregate if aggregate.groupingExpressions.nonEmpty =>
      SparkGroupedAggregateRefresh.bind(aggregate).isDefined ||
      SparkGroupedAggregateRefresh.bindAppend(aggregate).isDefined ||
      SparkGroupedAggregateRefresh.bindChangedKeys(aggregate).isDefined
    case node: Project => prefer(node.child)
    case node: Filter => prefer(node.child)
    case _ => false
  }

  override def bind(spark: SparkSession, plan: LogicalPlan): FileStoreTable => Unit =
    SparkMaterializedQueryRefresh.bind(spark, plan)

  private def lowerLateralGenerators(plan: LogicalPlan): LogicalPlan =
    plan.transformUpWithSubqueries {
      case lateral: LateralJoin =>
        require(lateral.joinType == Inner || lateral.joinType == Cross, LateralGeneratorRequirement)
        // A table-valued generator initially runs on a synthetic one-row input. Attaching
        // it to the left input gives each changed source row its own expansion.
        def attach(right: LogicalPlan): LogicalPlan = right match {
          case alias: SubqueryAlias => attach(alias.child)
          case project: Project if project.projectList.forall {
                case _: AttributeReference => true
                case alias: Alias => alias.child.isInstanceOf[AttributeReference]
                case _ => false
              } =>
            project.copy(
              projectList = lateral.left.output ++ project.projectList,
              child = attach(project.child))
          case generate: Generate if generate.child.isInstanceOf[OneRowRelation] =>
            val generator = generate.generator
              .transformUp {
                case OuterReference(attribute) if lateral.left.outputSet.contains(attribute) =>
                  attribute
              }
              .asInstanceOf[Generator]
            require(!generator.exists(_.isInstanceOf[OuterReference]), LateralGeneratorRequirement)
            generate.copy(generator = generator, child = lateral.left)
          case _ => throw new IllegalArgumentException(LateralGeneratorRequirement)
        }
        val expanded = attach(lateral.right.plan)
        lateral.condition.map(Filter(_, expanded)).getOrElse(expanded)
    }

  private def foreachPlan(plan: LogicalPlan)(visit: LogicalPlan => Unit): Unit = {
    visit(plan)
    plan.children.foreach(foreachPlan(_)(visit))
    plan.innerChildren.foreach {
      case child: LogicalPlan => foreachPlan(child)(visit)
      case _ =>
    }
  }

  private def qualifySource(
      plan: LogicalPlan,
      catalog: String,
      namespace: Seq[String],
      resolver: (String, String) => Boolean,
      cteNames: Seq[String],
      sources: mutable.ArrayBuffer[Seq[String]]): LogicalPlan = {
    def qualify(child: LogicalPlan): LogicalPlan =
      qualifySource(child, catalog, namespace, resolver, cteNames, sources)

    def qualifyChildren(node: LogicalPlan): LogicalPlan =
      node.withNewChildren(node.children.map(qualify)).mapExpressions {
        expression =>
          expression.transformUp {
            case predicate @ (_: Exists | _: ListQuery) =>
              val subquery = predicate.asInstanceOf[SubqueryExpression]
              subquery.withNewPlan(qualify(subquery.plan))
          }
      }

    plan match {
      case withClause: UnresolvedWith =>
        val shim = SparkShimLoader.shim
        require(!withClause.allowRecursion, "Materialized queries require nonrecursive CTEs.")
        var visible = cteNames
        val qualified = shim.transformUnresolvedWithCteRelations(
          withClause,
          alias => {
            val definition =
              qualifySource(alias, catalog, namespace, resolver, visible, sources)
                .asInstanceOf[SubqueryAlias]
            visible :+= alias.alias
            definition
          }
        )
        qualified.withNewChildren(
          Seq(qualifySource(withClause.child, catalog, namespace, resolver, visible, sources)))
      case _: Project | _: Filter | _: SubqueryAlias | _: Join | _: Aggregate |
          _: UnresolvedHaving | _: Distinct | _: SetOperation | _: Union | _: Pivot | _: Generate |
          _: WithWindowDefinition =>
        qualifyChildren(plan)
      case lateral: LateralJoin =>
        lateral.copy(
          left = qualify(lateral.left),
          right = lateral.right.withNewPlan(qualify(lateral.right.plan)))
      case function: UnresolvedTableValuedFunction =>
        require(
          function.name.size == 1 && LateralGenerators.contains(
            function.name.head.toLowerCase(Locale.ROOT)),
          LateralGeneratorRequirement)
        qualifyChildren(function)
      case reshaped @ (_: Unpivot | _: UnresolvedTVFAliases) =>
        qualifyChildren(reshaped)
      case relation: UnresolvedRelation if !relation.isStreaming && relation.options.isEmpty =>
        val parts = relation.multipartIdentifier
        if (parts.size == 1 && cteNames.exists(resolver(_, parts.head))) {
          return relation
        }
        val qualified = parts.size match {
          case 1 => Seq(catalog) ++ namespace ++ parts
          case 2 => catalog +: parts
          case _ => parts
        }
        sources += qualified
        relation.copy(multipartIdentifier = qualified)
      case _ => throw new IllegalArgumentException(SelectRequirement)
    }
  }

}
