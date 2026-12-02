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
import org.apache.spark.sql.catalyst.analysis.{FunctionRegistry, RelationTimeTravel, Resolver, UnresolvedFunction, UnresolvedGenerator, UnresolvedHaving, UnresolvedRelation, UnresolvedSubqueryColumnAliases, UnresolvedTableValuedFunction, UnresolvedTVFAliases}
import org.apache.spark.sql.catalyst.expressions.{Alias, And, AttributeReference, BaseGroupingSets, Exists, Expression, Generator, InSubquery, LateralSubquery, ListQuery, Not, OuterReference, SubqueryExpression, UnresolvedWindowExpression, WindowExpression}
import org.apache.spark.sql.catalyst.optimizer.{InlineCTE, PullOutGroupingExpressions, ReplaceExpressions}
import org.apache.spark.sql.catalyst.plans.{Cross, Inner}
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, Distinct, Filter, Generate, GlobalLimit, Join, LateralJoin, LocalLimit, LogicalPlan, OneRowRelation, Pivot, Project, SetOperation, Sort, SubqueryAlias, Union, Unpivot, UnresolvedWith, WithCTE, WithWindowDefinition}
import org.apache.spark.sql.connector.catalog.{Identifier, StagingTableCatalog, TableCatalog}
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation

import java.util.Locale

import scala.collection.mutable

/** Analyzes compound queries and binds their incremental refresh plans for Spark 4.1 and later. */
final class Spark4MaterializedViewPlanner extends SparkMaterializedViewPlanner {

  private val SelectRequirement =
    "The materialized table definition must be a SELECT over one or more Paimon Data Evolution tables."
  private val LateralGeneratorRequirement =
    "LATERAL refresh requires an INNER or CROSS join with a built-in row generator."
  private val RowGenerators = Set(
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

  private val useMaterializedBackingTable: PartialFunction[LogicalPlan, LogicalPlan] = {
    // Keep the analyzed output, which contains only the columns exposed by the view.
    case relation: DataSourceV2Relation =>
      relation.table match {
        case view: SparkMaterializedViewTable => relation.copy(table = SparkTable(view.table))
        case _ => relation
      }
  }

  override def analyze(
      spark: SparkSession,
      catalog: String,
      namespace: Seq[String],
      parsed: LogicalPlan): (LogicalPlan, Seq[Seq[String]]) = {
    val compound = parsed.exists {
      case _: RelationTimeTravel | _: Union | _: SetOperation | _: Generate | _: Join |
          _: LateralJoin | _: Unpivot | _: UnresolvedTVFAliases | _: UnresolvedTableValuedFunction |
          _: UnresolvedWith | _: WithWindowDefinition | _: GlobalLimit | _: Pivot =>
        true
      case node if node.expressions.exists(_.exists {
            case _: WindowExpression | _: UnresolvedWindowExpression => true
            case _ => false
          }) =>
        true
      case filter: Filter => filter.condition.exists(_.isInstanceOf[SubqueryExpression])
      case aggregate: Aggregate =>
        aggregate.groupingExpressions.size > 1 ||
        aggregate.groupingExpressions.exists(_.isInstanceOf[BaseGroupingSets]) ||
        aggregate.child.exists(_.isInstanceOf[Aggregate])
      case project: Project =>
        project.child.exists(_.isInstanceOf[Aggregate]) || project.projectList.exists(_.exists {
          case function: UnresolvedFunction =>
            RowGenerators.contains(function.nameParts.last.toLowerCase(Locale.ROOT)) &&
            SparkMaterializedView.isBuiltin(function.nameParts)
          case _ => false
        })
      case _ => false
    }
    if (!compound) {
      val (plan, sources) = SparkMaterializedView.analyzeSimple(spark, catalog, namespace, parsed)
      return (PullOutGroupingExpressions(plan.transformUp(useMaterializedBackingTable)), sources)
    }
    val session = spark.sessionState
    val resolver = session.conf.resolver
    val names = mutable.ArrayBuffer.empty[Seq[String]]
    val qualified = qualifySource(parsed, catalog, namespace, resolver, Nil, names)
    foreachPlan(qualified) {
      node =>
        // QueryPlan.expressions does not traverse the map of named window specifications.
        val expressions = node match {
          case window: WithWindowDefinition => node.expressions ++ window.windowDefinitions.values
          case _ => node.expressions
        }
        require(
          !expressions.exists(_.exists {
            case function: UnresolvedFunction =>
              !SparkMaterializedView.isBuiltin(function.nameParts)
            case generator: UnresolvedGenerator =>
              generator.name.database.nonEmpty || generator.name.catalog.nonEmpty ||
              !FunctionRegistry.builtin.functionExists(generator.name)
            case _ => false
          }),
          "The materialized table definition requires Spark built-in functions."
        )
        val predicates = predicateSubqueries(node)
        require(
          !expressions.exists(_.exists {
            case subquery: SubqueryExpression if predicates.contains(subquery) => false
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
              case SparkTable(_: FileStoreTable) | _: SparkMaterializedViewTable => true
              case _ => false
            }
          case _ => false
        }
        require(physical, SelectRequirement)
    }
    val analyzed = lowerLateralGenerators(
      PaimonUtils.createDataset(spark, qualified).queryExecution.analyzed)
    foreachPlan(analyzed) {
      node => SparkMaterializedView.validateExpressions(node.expressions, predicateSubqueries(node))
    }
    val inlined =
      if (analyzed.collectWithSubqueries { case cte: WithCTE => cte }.nonEmpty) {
        InlineCTE(alwaysInline = true).apply(analyzed)
      } else analyzed
    val normalized =
      ReplaceExpressions(inlined).transformUpWithSubqueries(useMaterializedBackingTable.orElse {
        case alias: SubqueryAlias => alias.child
      })
    val used = mutable.Set.empty[Seq[String]]
    normalized.foreachWithSubqueries {
      case relation: DataSourceV2Relation =>
        val source = sources.find(SparkMaterializedView.matchesSource(relation, _, resolver))
        require(source.isDefined, SelectRequirement)
        used += source.get
      case node =>
        SparkMaterializedView.validateExpressions(node.expressions, predicateSubqueries(node))
    }
    (PullOutGroupingExpressions(normalized), sources.filter(used.contains))
  }

  override def preferIncrementalQuery(plan: LogicalPlan): Boolean =
    SparkMaterializedQueryRefresh.preferIncrementalQuery(plan) ||
      SparkMaterializedIntermediateRefresh.supportsDistinctCount(plan)

  override def withAggregateState(plan: LogicalPlan): LogicalPlan = plan match {
    case aggregate: Aggregate => SparkGroupedAggregateRefresh.withAverageState(aggregate)
    case _ => plan
  }

  override def bind(
      spark: SparkSession,
      plan: LogicalPlan,
      catalog: StagingTableCatalog,
      identifier: Identifier,
      creating: Boolean): FileStoreTable => Unit = {
    if (SparkMaterializedView.hasOrdinaryAppendSource(plan)) {
      SparkMaterializedQueryRefresh.bind(spark, plan)
    } else {
      SparkMaterializedIntermediateRefresh.bind(spark, plan, catalog, identifier, creating)
    }
  }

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

  private def predicateSubqueries(plan: LogicalPlan): Set[SubqueryExpression] = {
    def collect(condition: Expression): Set[SubqueryExpression] = condition match {
      case And(left, right) => collect(left) ++ collect(right)
      case exists: Exists => Set(exists)
      case Not(exists: Exists) => Set(exists)
      case in: InSubquery => Set(in.query)
      case Not(in: InSubquery) => Set(in.query)
      case _ => Set.empty
    }
    plan match {
      case filter: Filter => collect(filter.condition)
      case _ => Set.empty
    }
  }

  private def qualifySource(
      plan: LogicalPlan,
      catalog: String,
      namespace: Seq[String],
      resolver: Resolver,
      cteNames: Seq[String],
      sources: mutable.ArrayBuffer[Seq[String]]): LogicalPlan = {
    def qualify(child: LogicalPlan, visible: Seq[String] = cteNames): LogicalPlan =
      qualifySource(child, catalog, namespace, resolver, visible, sources)

    def qualifyChildren(node: LogicalPlan): LogicalPlan =
      node.withNewChildren(node.children.map(qualify(_)))

    plan match {
      case withClause: UnresolvedWith =>
        require(!withClause.allowRecursion, "Materialized queries require nonrecursive CTEs.")
        var visible = cteNames
        val definitions = withClause.cteRelations.map {
          case (name, alias, options) =>
            val qualified = alias.copy(child = qualify(alias.child, visible))
            visible :+= name
            (name, qualified, options)
        }
        withClause.copy(child = qualify(withClause.child, visible), cteRelations = definitions)
      case filter: Filter =>
        val condition = filter.condition.transformUp {
          case exists: Exists => exists.withNewPlan(qualify(exists.plan))
          case list: ListQuery => list.withNewPlan(qualify(list.plan))
        }
        filter.copy(condition = condition, child = qualify(filter.child))
      case _: Project | _: SubqueryAlias | _: Distinct | _: SetOperation | _: Union | _: Generate |
          _: Join | _: Aggregate | _: UnresolvedHaving | _: UnresolvedSubqueryColumnAliases |
          _: WithWindowDefinition | _: GlobalLimit | _: LocalLimit | _: Sort | _: Pivot =>
        qualifyChildren(plan)
      case lateral: LateralJoin =>
        lateral.copy(
          left = qualify(lateral.left),
          right = lateral.right.withNewPlan(qualify(lateral.right.plan)))
      case function: UnresolvedTableValuedFunction =>
        require(
          function.name.size == 1 && RowGenerators.contains(
            function.name.head.toLowerCase(Locale.ROOT)),
          LateralGeneratorRequirement)
        qualifyChildren(function)
      case reshaped @ (_: Unpivot | _: UnresolvedTVFAliases) =>
        qualifyChildren(reshaped)
      case travel: RelationTimeTravel if travel.version.isDefined && travel.timestamp.isEmpty =>
        travel.copy(relation = qualify(travel.relation))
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
