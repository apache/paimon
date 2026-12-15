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

package org.apache.paimon.spark.catalyst.analysis

import org.apache.paimon.catalog.Catalog.ViewNotExistException
import org.apache.paimon.catalog.DelegateCatalog
import org.apache.paimon.options.CatalogOptions
import org.apache.paimon.rest.{RESTCatalog, RESTCatalogInternalOptions, RESTCatalogOptions}
import org.apache.paimon.spark.catalog.SupportView

import org.apache.spark.sql.PaimonViewSql.Definition
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.connector.catalog.{Identifier, PaimonLookupCatalog}

import java.net.URI
import java.util.Locale

import scala.collection.mutable

/** Checks Paimon view dependencies for cycles and excessive nesting. */
private[spark] class PaimonViewDependencyChecker(spark: SparkSession) extends PaimonLookupCatalog {

  protected lazy val catalogManager = spark.sessionState.catalogManager

  // Reuse only within one resolution traversal, never across queries or metadata changes.
  private val completedDepths = mutable.Map[ViewReference, Int]()
  private val restCatalogNames = mutable.Map[RestWarehouse, String]()
  private val maxNestedViewDepth = spark.sessionState.conf.maxNestedViewDepth

  def validate(
      catalog: SupportView,
      ident: Identifier,
      query: Definition,
      context: Seq[String]): Unit = {
    val active = mutable.ArrayBuffer[ViewReference]()

    def visit(
        currentCatalog: SupportView,
        currentIdent: Identifier,
        definition: => (Definition, Seq[String])): Int = {
      val reference = viewReference(currentCatalog, currentIdent)
      val cycleStart = active.indexOf(reference)
      if (cycleStart >= 0) {
        val cycle = (active.slice(cycleStart, active.size) :+ reference)
          .map(_.displayName)
          .mkString(" -> ")
        throw new IllegalArgumentException(s"Recursive Paimon view reference detected: $cycle")
      }

      def checkDepth(depth: Int): Unit = {
        if (active.size + depth > maxNestedViewDepth) {
          val path = (active.toSeq :+ reference).map(_.displayName).mkString(" -> ")
          throw new IllegalArgumentException(
            s"Paimon view depth exceeds spark.sql.view.maxNestedViewDepth " +
              s"($maxNestedViewDepth): $path")
        }
      }

      completedDepths.get(reference) match {
        case Some(depth) =>
          // A shared dependency may be reached along a deeper path after its first validation.
          checkDepth(depth)
          depth
        case None =>
          // Load first so that a table at the depth limit is not counted as another view.
          val (query, viewContext) = definition
          checkDepth(1)
          active += reference
          try {
            val childDepth = viewDependencies(query, viewContext).foldLeft(0) {
              case (depth, (dependencyCatalog, dependencyIdent)) =>
                val dependencyDepth =
                  try {
                    visit(
                      dependencyCatalog,
                      dependencyIdent, {
                        val view = PaimonViewResolver.definitionOf(
                          dependencyCatalog.loadView(dependencyIdent))
                        (
                          view,
                          PaimonViewResolver.contextOf(view, dependencyCatalog, dependencyIdent))
                      }
                    )
                  } catch {
                    case _: ViewNotExistException => 0
                  }
                math.max(depth, dependencyDepth)
            }
            val depth = childDepth + 1
            completedDepths(reference) = depth
            depth
          } finally {
            active.remove(active.size - 1)
          }
      }
    }

    visit(catalog, ident, (query, context))
  }

  private def viewDependencies(
      query: Definition,
      context: Seq[String]): Seq[(SupportView, Identifier)] = {
    val parsedPlan = query.parse(spark)
    val dependencies = mutable.ArrayBuffer[(SupportView, Identifier)]()
    // Use the same traversal as expansion, including the source of a RelationTimeTravel leaf.
    PaimonViewResolver.qualify(
      spark,
      parsedPlan,
      context,
      {
        case CatalogAndIdentifier(dependencyCatalog: SupportView, dependencyIdent) =>
          dependencies += ((dependencyCatalog, dependencyIdent))
        case _ =>
      }
    )
    dependencies.toSeq
  }

  private def viewReference(catalog: SupportView, ident: Identifier): ViewReference = {
    def normalize(name: String): String = {
      if (catalog.paimonCatalog().caseSensitive()) name else name.toLowerCase(Locale.ROOT)
    }
    ViewReference(
      catalogName(catalog),
      Seq(normalize(catalog.getDatabaseNameFromNamespace(ident.namespace()))),
      normalize(ident.name()))
  }

  // Two Spark aliases can point to the same REST objects. Use the first alias for cycle
  // detection and error messages, keeping endpoint and warehouse details out of the path.
  private def catalogName(catalog: SupportView): String = {
    val name = catalog.paimonCatalogName()
    DelegateCatalog.rootCatalog(catalog.paimonCatalog()) match {
      case rest: RESTCatalog =>
        val options = rest.options()
        // URI equality ignores case in the scheme and host, but preserves the path's case.
        val key = RestWarehouse(
          URI.create(options.get(RESTCatalogOptions.URI.key()).stripSuffix("/")).normalize(),
          options.get(CatalogOptions.WAREHOUSE.key()),
          options.get(RESTCatalogInternalOptions.PREFIX.key())
        )
        restCatalogNames.getOrElseUpdate(key, name)
      case _ => name
    }
  }

  private case class RestWarehouse(uri: URI, warehouse: String, prefix: String)

  private case class ViewReference(catalogName: String, namespace: Seq[String], name: String) {
    def displayName: String = (catalogName +: namespace :+ name).mkString(".")
  }
}
