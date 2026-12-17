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
import org.apache.paimon.spark.{SparkCatalog, SparkTypeUtils}
import org.apache.paimon.spark.catalog.SupportView
import org.apache.paimon.utils.JsonSerdeUtil
import org.apache.paimon.view.{View, ViewChange}

import org.apache.spark.sql.{PaimonViewSql, SparkSession}
import org.apache.spark.sql.PaimonViewSql.Definition
import org.apache.spark.sql.catalyst.analysis.{GetColumnByOrdinal, UnresolvedRelation, UnresolvedTableOrView}
import org.apache.spark.sql.catalyst.expressions.{Alias, Attribute, UpCast}
import org.apache.spark.sql.catalyst.parser.ParseException
import org.apache.spark.sql.catalyst.parser.extensions.{CurrentOrigin, Origin}
import org.apache.spark.sql.catalyst.plans.logical.{AnalysisHelper, LeafNode, LogicalPlan, Project, SubqueryAlias}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.util.CharVarcharUtils
import org.apache.spark.sql.connector.catalog.{Identifier, PaimonLookupCatalog}
import org.apache.spark.sql.paimon.shims.SparkShimLoader

import scala.collection.JavaConverters._

case class PaimonViewResolver(spark: SparkSession)
  extends Rule[LogicalPlan]
  with PaimonLookupCatalog {

  protected lazy val catalogManager = spark.sessionState.catalogManager

  override def apply(plan: LogicalPlan): LogicalPlan = {
    val dependencyChecker = new PaimonViewDependencyChecker(spark)
    plan.resolveOperatorsDown {
      case u @ UnresolvedRelation(
            parts @ CatalogAndIdentifier(catalog: SupportView, ident),
            _,
            _) =>
        try {
          val view = catalog.loadView(ident)
          val definition = PaimonViewResolver.definitionOf(view)
          val context = PaimonViewResolver.contextOf(definition, catalog, ident)
          dependencyChecker.validate(catalog, ident, definition, context)
          createViewRelation(parts, view, definition, context, catalog)
        } catch {
          case _: ViewNotExistException =>
            u
        }

      case u: UnresolvedTableOrView =>
        u.multipartIdentifier match {
          case CatalogAndIdentifier(catalog: SupportView, ident) =>
            try {
              catalog.loadView(ident)
              ResolvedPaimonView(catalog, ident)
            } catch {
              case _: ViewNotExistException => u
            }
          case _ => u
        }
    }
  }

  private def createViewRelation(
      nameParts: Seq[String],
      view: View,
      definition: Definition,
      context: Seq[String],
      catalog: SupportView): LogicalPlan = {
    val parsedPlan = parseViewText(nameParts.mkString("."), definition)

    val qualified = PaimonViewResolver.qualify(spark, parsedPlan, context)
    val rewritten = catalog match {
      case c: SparkCatalog if c.supportsNestedNamespaces() =>
        AnalysisHelper.allowInvokingTransformsInAnalyzer {
          PaimonViewSql.restoreBuiltins(spark, qualified)
        }
      case _ => qualified
    }

    // Spark internally replaces CharType/VarcharType with StringType during V2 table resolution,
    // so the view's schema must also use StringType to avoid UpCast failures
    // (e.g., "Cannot up cast from STRING to VARCHAR(50)").
    val viewSchema = CharVarcharUtils.replaceCharVarcharWithStringInSchema(
      SparkTypeUtils.fromPaimonRowType(view.rowType()))

    val aliases = viewSchema.fields.zipWithIndex.map {
      case (expected, pos) =>
        val attr = GetColumnByOrdinal(pos, expected.dataType)
        Alias(UpCast(attr, expected.dataType), expected.name)(explicitMetadata =
          Some(expected.metadata))
    }

    SubqueryAlias(nameParts, Project(aliases, rewritten))
  }

  private def parseViewText(name: String, definition: Definition): LogicalPlan = {
    val origin = Origin(
      objectType = Some("VIEW"),
      objectName = Some(name)
    )
    try {
      CurrentOrigin.withOrigin(origin) {
        definition.parse(spark)
      }
    } catch {
      case _: ParseException =>
        throw new RuntimeException("Failed to parse view text: " + definition.sql)
    }
  }
}

object PaimonViewResolver {
  private[spark] val ViewContext = "spark.view.catalog-and-namespace"
  private val DialectBindings = "spark.view.dialect-bindings"
  private val BindingKeys =
    Set(ViewContext, DialectBindings, PaimonViewSql.RequiredCatalogs, PaimonViewSql.Generators)

  def currentContext(spark: SparkSession): Seq[String] = {
    val manager = spark.sessionState.catalogManager
    manager.currentCatalog.name() +: manager.currentNamespace.toSeq
  }

  /** Prepare CREATE, REPLACE and Spark dialect changes before modifying the catalog. */
  def prepareDefinition(
      spark: SparkSession,
      catalog: SupportView,
      ident: Identifier,
      query: String,
      validate: Boolean,
      properties: Map[String, String] = Map.empty): Definition = {
    val context = currentContext(spark)
    val definition = catalog match {
      case c: SparkCatalog if c.supportsNestedNamespaces() =>
        PaimonViewSql.bind(spark, context, query, properties = properties)
      case _ => Definition(query)
    }
    if (validate) {
      new PaimonViewDependencyChecker(spark).validate(catalog, ident, definition, context)
    }
    definition.copy(properties = (properties -- BindingKeys) ++ definition.properties +
      (ViewContext -> JsonSerdeUtil.toJson(context.toArray)))
  }

  // ALTER changes only the Spark dialect. Keep the original query's bindings intact for DROP.
  def dialectChanges(
      spark: SparkSession,
      catalog: SupportView,
      ident: Identifier,
      query: String,
      action: String): java.util.List[ViewChange] = {
    val dialect = SupportView.DIALECT
    if (action == "drop") {
      java.util.Arrays
        .asList(ViewChange.dropDialect(dialect), ViewChange.removeOption(DialectBindings))
    } else {
      val definition = prepareDefinition(spark, catalog, ident, query, validate = true)
      val change =
        if (action == "add") ViewChange.addDialect(dialect, definition.sql)
        else ViewChange.updateDialect(dialect, definition.sql)
      java.util.Arrays.asList(
        change,
        ViewChange.setOption(DialectBindings, JsonSerdeUtil.toJson(definition.properties.asJava)))
    }
  }

  private[spark] def definitionOf(view: View): Definition = {
    val properties = view.options().asScala.toMap
    val active = properties.get(DialectBindings) match {
      case Some(json) if view.dialects().containsKey(SupportView.DIALECT) =>
        (properties -- BindingKeys) ++
          JsonSerdeUtil.fromJson(json, classOf[java.util.Map[String, String]]).asScala
      case _ => properties - DialectBindings
    }
    Definition(view.query(SupportView.DIALECT), active)
  }

  // Views written before the creation context was recorded use their own namespace.
  private[analysis] def contextOf(
      definition: Definition,
      catalog: SupportView,
      ident: Identifier): Seq[String] =
    definition.properties
      .get(ViewContext)
      .map(json => JsonSerdeUtil.fromJson(json, classOf[Array[String]]).toSeq)
      .getOrElse(catalog.paimonCatalogName() +: ident.namespace().toSeq)

  private[analysis] def qualify(
      spark: SparkSession,
      parsed: LogicalPlan,
      context: Seq[String],
      onRelation: Seq[String] => Unit = _ => ()): LogicalPlan = {
    // Substitute CTEs before binding table names, including those inside subqueries.
    val rewritten =
      SparkShimLoader.shim.earlyBatchRules().foldLeft(parsed)((plan, rule) => rule.apply(plan))
    AnalysisHelper.allowInvokingTransformsInAnalyzer {
      PaimonViewSql.mapRelations(spark, rewritten) {
        (_, relation) =>
          val parts = PaimonViewSql.qualifyRelation(spark, context, relation.multipartIdentifier)
          onRelation(parts)
          relation.copy(multipartIdentifier = parts)
      }
    }
  }
}

case class ResolvedPaimonView(catalog: SupportView, identifier: Identifier) extends LeafNode {
  override def output: Seq[Attribute] = Nil
}
