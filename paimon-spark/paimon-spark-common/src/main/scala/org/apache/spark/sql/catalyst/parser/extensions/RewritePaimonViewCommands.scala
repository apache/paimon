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

package org.apache.spark.sql.catalyst.parser.extensions

import org.apache.paimon.spark.catalog.SupportView
import org.apache.paimon.spark.catalyst.plans.logical.{CreatePaimonView, DropPaimonView, ResolvedIdentifier, ShowPaimonViews}

import org.apache.spark.sql.{PaimonViewSql, SparkSession}
import org.apache.spark.sql.catalyst.analysis.{ResolveCatalogs, ResolvedNamespace, UnresolvedIdentifier}
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.connector.catalog.{CatalogManager, LookupCatalog}

case class RewritePaimonViewCommands(spark: SparkSession)
  extends Rule[LogicalPlan]
  with LookupCatalog {

  protected lazy val catalogManager: CatalogManager = spark.sessionState.catalogManager

  override def apply(plan: LogicalPlan): LogicalPlan = plan.resolveOperatorsUp {

    // A new member was added to CreatePaimonView since spark4.0,
    // unapply pattern matching is not used here to ensure compatibility across multiple spark versions.
    case c: CreateView =>
      ResolvedIdent
        .unapply(c.child)
        .map {
          resolved =>
            PaimonViewSql.checkCatalogs(spark, c.properties.get(PaimonViewSql.RequiredCatalogs))
            val (text, query) =
              PaimonViewSql.createQuery(spark, resolved.catalog, c.originalText.get, c.query)
            CreatePaimonView(
              child = resolved,
              queryText = text,
              query = PaimonViewSql.restoreGenerators(query, c.properties),
              columnAliases = c.userSpecifiedColumns.map(_._1),
              columnComments = c.userSpecifiedColumns.map(_._2.orElse(None)),
              comment = c.comment,
              properties = c.properties,
              allowExisting = c.allowExisting,
              replace = c.replace
            )
        }
        .getOrElse(c)

    case DropView(ResolvedIdent(resolved), ifExists: Boolean) =>
      DropPaimonView(resolved, ifExists)

    case show: ShowViews =>
      RewriteShowViews(show, catalogManager, new ResolveCatalogs(catalogManager)(show.namespace))
  }

  private def isTempView(nameParts: Seq[String]): Boolean = {
    catalogManager.v1SessionCatalog.isTempView(nameParts)
  }

  private object ResolvedIdent {
    def unapply(unresolved: Any): Option[ResolvedIdentifier] = unresolved match {
      case UnresolvedIdentifier(nameParts, true) if isTempView(nameParts) =>
        None
      case UnresolvedIdentifier(CatalogAndIdentifier(viewCatalog: SupportView, ident), _) =>
        Some(ResolvedIdentifier(viewCatalog, ident))
      case _ =>
        None
    }
  }
}

/** Use the target catalog of SHOW VIEWS IN catalog.db, even when USE selects another one. */
private[extensions] object RewriteShowViews {
  def apply(show: ShowViews, catalogManager: CatalogManager, resolved: LogicalPlan): LogicalPlan =
    resolved match {
      case r: ResolvedNamespace if r.catalog.isInstanceOf[SupportView] =>
        val target = if (r.namespace.nonEmpty) {
          r
        } else if (r.catalog == catalogManager.currentCatalog) {
          r.copy(namespace = catalogManager.currentNamespace)
        } else {
          r.copy(namespace = r.catalog.defaultNamespace().toSeq)
        }
        ShowPaimonViews(target, show.pattern, show.output)
      case _ => show
    }
}
