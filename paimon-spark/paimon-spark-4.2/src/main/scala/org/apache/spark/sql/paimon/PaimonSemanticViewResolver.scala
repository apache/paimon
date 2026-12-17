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

package org.apache.spark.sql.paimon

import org.apache.paimon.catalog.{DelegateCatalog, Identifier => PaimonIdentifier}
import org.apache.paimon.catalog.Catalog.TableNotExistException
import org.apache.paimon.rest.RESTCatalog
import org.apache.paimon.rest.exceptions.NoSuchResourceException
import org.apache.paimon.spark.SparkCatalog
import org.apache.paimon.spark.ossie.OssieModel
import org.apache.paimon.table.FileStoreTable
import org.apache.paimon.view.SemanticViewDefinition

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.analysis.UnresolvedRelation
import org.apache.spark.sql.catalyst.catalog.{CatalogStorageFormat, CatalogTable, CatalogTableType}
import org.apache.spark.sql.catalyst.plans.logical.{CTERelationDef, CTERelationRef, Join, LateralJoin, LogicalPlan, SubqueryAlias}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.connector.catalog.{Identifier, PaimonLookupCatalog}
import org.apache.spark.sql.execution.command.MetricViewHelper
import org.apache.spark.sql.metricview.util.MetricViewPlanner

import scala.collection.JavaConverters._
import scala.collection.mutable

/** Resolve REST semantic definitions through Spark's Metric View engine without persisting a copy. */
class PaimonSemanticViewResolver(spark: SparkSession)
  extends Rule[LogicalPlan]
  with PaimonLookupCatalog {

  protected lazy val catalogManager = spark.sessionState.catalogManager

  override def apply(plan: LogicalPlan): LogicalPlan = {
    val definitions = mutable.Map[(RESTCatalog, PaimonIdentifier), Option[SemanticViewDefinition]]()
    plan.resolveOperatorsDown {
      case u @ UnresolvedRelation(
            parts @ CatalogAndIdentifier(catalog: SparkCatalog, ident),
            _,
            _) =>
        DelegateCatalog.rootCatalog(catalog.paimonCatalog()) match {
          // An ordinary view expanded by the preceding rule may introduce unresolved source
          // tables after Spark's relation resolution has run. Leave those for the next iteration.
          case rest: RESTCatalog if !catalog.tableExists(ident) =>
            val id = catalog.toPaimonIdentifier(ident)
            val definition = definitions.getOrElseUpdate(
              (rest, id),
              try {
                Some(
                  rest
                    .semanticViewManagement()
                    .getSemanticView(id)
                    .getDefinition)
              } catch {
                case _: NoSuchResourceException => None
              })
            definition
              .map {
                definition =>
                  require(!u.isStreaming, "Ossie Semantic Views support batch queries only")
                  require(
                    u.options.get(UnresolvedRelation.REQUIRED_WRITE_PRIVILEGES) == null,
                    "Ossie Semantic Views are read-only")
                  require(
                    !isJoined(plan, u),
                    "Joins against Ossie Semantic Views are not supported yet")
                  val model = OssieModel.parse(definition)
                  // Ossie models belong to one REST catalog. A namespace component must
                  // not become a catalog just because a reader registered a plugin by that name.
                  val input = spark.sessionState.sqlParser.parseMultipartIdentifier(model.source)
                  val source = input match {
                    case Seq(name) => (catalog.name() +: ident.namespace().toSeq) :+ name
                    case _ if input.size >= 3 && input.head == catalog.name() => input
                    case _ => catalog.name() +: input
                  }
                  val sourceId = Identifier.of(source.tail.init.toArray, source.last)
                  val table =
                    try {
                      catalog.paimonCatalog().getTable(catalog.toPaimonIdentifier(sourceId))
                    } catch {
                      case e: TableNotExistException =>
                        throw new IllegalArgumentException(
                          s"Ossie source must be a table in the same Paimon catalog: ${model.source}",
                          e)
                    }
                  require(
                    table.isInstanceOf[FileStoreTable],
                    "Ossie source must be a physical Paimon table")
                  val conversion = OssieToSparkMetricView.convert(
                    spark,
                    model,
                    source,
                    table.rowType().getFieldNames.asScala.toSeq)
                  val yaml = conversion.yaml
                  val (analyzed, _) = MetricViewHelper.analyzeMetricViewText(spark, parts, yaml)
                  OssieToSparkMetricView.validateDateTruncInputs(
                    analyzed,
                    conversion.dateTruncOrigins)
                  val metadata = CatalogTable(
                    identifier =
                      TableIdentifier(ident.name(), Some(id.getDatabaseName), Some(catalog.name())),
                    tableType = CatalogTableType.VIEW,
                    storage = CatalogStorageFormat.empty,
                    schema = analyzed.schema,
                    viewText = Some(yaml)
                  )
                  SubqueryAlias(
                    parts,
                    MetricViewPlanner
                      .planRead(metadata, yaml, spark.sessionState.sqlParser, analyzed.schema))
              }
              .getOrElse(u)
          case _ => u
        }
    }
  }

  private def isJoined(plan: LogicalPlan, relation: UnresolvedRelation): Boolean = {
    val ctes = plan.collectWithSubqueries { case cte: CTERelationDef => cte }
    val semanticCtes = mutable.Set.empty[Long]
    def dependsOnSemantic(node: LogicalPlan): Boolean =
      node.collectFirstWithSubqueries {
        case n if n eq relation => true
        case ref: CTERelationRef if semanticCtes.contains(ref.cteId) => true
      }.isDefined

    // CTE definitions are siblings of their consumers, and can reference other CTEs. Resolve
    // those dependencies before inspecting joins, including joins inside scalar subqueries.
    var changed = true
    while (changed) {
      val previousSize = semanticCtes.size
      ctes.foreach(cte => if (dependsOnSemantic(cte.child)) { semanticCtes += cte.id })
      changed = semanticCtes.size != previousSize
    }
    plan.collectFirstWithSubqueries {
      case join: Join if dependsOnSemantic(join) => true
      case join: LateralJoin if dependsOnSemantic(join) => true
    }.isDefined
  }
}
