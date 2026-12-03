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
import org.apache.paimon.spark.catalog.SupportView
import org.apache.paimon.spark.catalyst.plans.logical.PaimonTableValuedFunctions
import org.apache.paimon.utils.JsonSerdeUtil
import org.apache.paimon.view.View

import org.apache.spark.sql.{PaimonUtils, SparkSession}
import org.apache.spark.sql.catalyst.FunctionIdentifier
import org.apache.spark.sql.catalyst.analysis.{AnalysisContext, NoSuchDatabaseException, NoSuchNamespaceException, NoSuchTableException, UnresolvedRelation, UnresolvedTableValuedFunction}
import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, UnresolvedWith}
import org.apache.spark.sql.connector.catalog.{Identifier, TableCatalog}
import org.apache.spark.sql.execution.datasources.{DataSource, FileFormat}
import org.apache.spark.sql.execution.datasources.v2.FileDataSourceV2
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.paimon.shims.SparkShimLoader

import java.lang.reflect.{InvocationTargetException, Method}

import scala.collection.JavaConverters._
import scala.util.Try
import scala.util.control.NonFatal

/** Binds the relations of a Paimon view body to the view's catalog and namespace. */
object PaimonViewRelations {

  /**
   * View option that makes the body resolve in the view's catalog and namespace. Views without it,
   * such as those created by earlier versions, resolve in the current namespace.
   */
  val RESOLVE_IN_VIEW_NAMESPACE = "spark.view.resolve-in-view-namespace"

  /**
   * View option with the catalogs that the body of a view resolving in its namespace names, as a
   * JSON array written at creation. Reads take the first part of a name as a catalog only if it is
   * listed, so a catalog registered later does not change what the view reads.
   */
  val REFERRED_CATALOGS = "spark.view.referred-catalogs"

  // Without the option, reads take any catalog registered in the reading session, as Spark's own
  // persistent views do.
  private def referredCatalogs(
      viewName: String,
      options: Map[String, String]): Option[Set[String]] =
    options.get(REFERRED_CATALOGS).map {
      value =>
        Try(JsonSerdeUtil.fromJson(value, classOf[java.util.List[_]]))
          .map(_.asScala.map(_.toString).toSet)
          .getOrElse(throw new IllegalArgumentException(
            s"View $viewName has an invalid '$REFERRED_CATALOGS': $value"))
    }

  def viewOptions(view: View): Map[String, String] =
    Option(view.options()).map(_.asScala.toMap).getOrElse(Map.empty)

  // The name is a FunctionIdentifier on Spark 3.2 and 3.3 and a Seq[String] since 3.4.
  private def isPaimonFunction(f: UnresolvedTableValuedFunction): Boolean = {
    val name = f.productElement(0) match {
      case id: FunctionIdentifier => id.funcName
      case parts: Seq[_] => parts.lastOption.map(_.toString).getOrElse("")
      case other => String.valueOf(other)
    }
    PaimonTableValuedFunctions.supportedFnNames.exists(_.equalsIgnoreCase(name))
  }

  // Names that become relations later in analysis.
  private def hasDeferredNames(plan: LogicalPlan): Boolean = {
    plan.collectWithSubqueries {
      case w: UnresolvedWith => w
      // Spark 3.5+; matched by name so that this links on older versions.
      case p if p.nodeName == "PlanWithUnresolvedIdentifier" => p
      case f: UnresolvedTableValuedFunction if isPaimonFunction(f) => f
    }.nonEmpty
  }

  // The sources ResolveSQLOnFile reads files with: file sources other than hive.
  private def isFileSource(name: String, conf: SQLConf): Boolean =
    !name.equalsIgnoreCase("hive") && {
      try {
        val cls = DataSource.lookupDataSource(name, conf)
        classOf[FileFormat].isAssignableFrom(cls) || classOf[FileDataSourceV2].isAssignableFrom(cls)
      } catch {
        case NonFatal(_) => false
      }
    }

  private def isNotFound(e: Throwable): Boolean = e match {
    case _: NoSuchTableException | _: NoSuchNamespaceException | _: NoSuchDatabaseException |
        _: ViewNotExistException =>
      true
    case _ => false
  }

  // `absent` says which lookup errors mean that there is no such relation.
  private def found(lookup: => Any, absent: Throwable => Boolean): Boolean = {
    try {
      lookup
      true
    } catch {
      case NonFatal(e) => !absent(e)
    }
  }

  private def hasTable(
      plugin: AnyRef,
      relation: Identifier,
      absent: Throwable => Boolean): Boolean =
    plugin match {
      case tables: TableCatalog => found(tables.loadTable(relation), absent)
      case _ => false
    }

  private def hasView(plugin: AnyRef, relation: Identifier, absent: Throwable => Boolean): Boolean =
    plugin match {
      case views: SupportView => found(views.loadView(relation), absent)
      case _ => false
    }

  // Spark's ViewCatalog exists since Spark 3.4, so it is loaded by name.
  private lazy val viewCatalogClass: Option[Class[_]] =
    Try(Class.forName("org.apache.spark.sql.connector.catalog.ViewCatalog")).toOption

  private lazy val loadViewMethod: Option[Method] =
    viewCatalogClass.map(_.getMethod("loadView", classOf[Identifier]))

  private lazy val noSuchViewClass: Option[Class[_]] =
    Try(Class.forName("org.apache.spark.sql.catalyst.analysis.NoSuchViewException")).toOption

  private def hasSparkView(plugin: AnyRef, relation: Identifier): Boolean =
    viewCatalogClass.filter(_.isInstance(plugin)).flatMap(_ => loadViewMethod).exists {
      loadView =>
        found(
          try {
            loadView.invoke(plugin, relation)
          } catch {
            case e: InvocationTargetException => throw Option(e.getCause).getOrElse(e)
          },
          e => isNotFound(e) || noSuchViewClass.exists(_.isInstance(e))
        )
    }

  private def hasRelation(
      plugin: AnyRef,
      relation: Identifier,
      absent: Throwable => Boolean): Boolean =
    hasTable(plugin, relation, absent) || hasView(plugin, relation, absent)

  /**
   * When `options` sets [[RESOLVE_IN_VIEW_NAMESPACE]], qualifies the unresolved relations of a view
   * body after CTE substitution: a single name gets the view's catalog and namespace, and a
   * multi-part name that does not start with a catalog gets the view's catalog. As for Spark's
   * persistent views, temporary views are not read. `format.`path`` keeps its name where Spark
   * reads a file.
   *
   * A body with names that become relations later in analysis, a CTE left by the LEGACY CTE policy,
   * an unfolded `IDENTIFIER(...)` or the string table names of Paimon's table-valued functions,
   * fails to read, so that its names do not bind partly here and partly there.
   */
  def qualify(
      spark: SparkSession,
      plan: LogicalPlan,
      catalog: SupportView,
      ident: Identifier,
      options: Map[String, String]): LogicalPlan = {
    if (!resolvesInViewNamespace(options)) {
      return plan
    }
    val viewName = fullName(catalog, ident)
    if (hasDeferredNames(plan)) {
      // A body CREATE VIEW stored `true` for, read with another CTE policy or Spark version.
      throw new UnsupportedOperationException(
        s"View $viewName resolves its tables in its own namespace, but in this session Spark " +
          "resolves some of its names later in analysis, for example under " +
          "spark.sql.legacy.ctePrecedencePolicy = LEGACY. Recreate it with " +
          s"'$RESOLVE_IN_VIEW_NAMESPACE' = 'false' in TBLPROPERTIES or, if the LEGACY policy is " +
          "the cause, read it under another policy.")
    }

    val catalogManager = spark.sessionState.catalogManager
    val conf = spark.sessionState.conf
    val catalogName = catalog.paimonCatalogName()
    val catalogAndNamespace = catalogName +: ident.namespace().toSeq
    val catalogs = referredCatalogs(viewName, options)

    def isCatalog(name: String): Boolean = catalogs match {
      case Some(names) if names.contains(name) =>
        if (!catalogManager.isCatalogRegistered(name)) {
          throw new UnsupportedOperationException(
            s"View $viewName reads catalog $name, which is not registered in this session.")
        }
        true
      case Some(_) => false
      case None => catalogManager.isCatalogRegistered(name)
    }

    // A name left as it is can bind a Paimon view of the current catalog, through
    // PaimonViewResolver, or a table or Spark view (since Spark 4.2, or through extensions) of
    // the catalog Spark looks it up in: that of the Spark view being resolved, if any, and the
    // current catalog otherwise. Otherwise Spark reads a file. So the name is left only if none
    // of these, nor the view's catalog, has a relation so named. In the view's catalog any failed
    // lookup means none, as in SparkCatalog.loadSparkTable for a file source namespace; elsewhere
    // only not found does.
    def isFileTable(nameParts: Seq[String]): Boolean =
      nameParts.length == 2 && conf.runSQLonFile && isFileSource(nameParts.head, conf) && {
        val relation = Identifier.of(Array(nameParts.head), nameParts.last)
        val current = catalogManager.currentCatalog
        val lookupCatalog =
          AnalysisContext.get.catalogAndNamespace.headOption.getOrElse(current.name())
        !hasRelation(catalog, relation, _ => true) &&
        (lookupCatalog == catalogName || !catalogManager.isCatalogRegistered(lookupCatalog) || {
          val lookup = catalogManager.catalog(lookupCatalog)
          !hasTable(lookup, relation, isNotFound) && !hasSparkView(lookup, relation)
        }) &&
        (current.name() == catalogName || !hasView(current, relation, isNotFound))
      }

    plan.transformUpWithSubqueries {
      case u: UnresolvedRelation =>
        val nameParts = u.multipartIdentifier
        if (nameParts.length == 1) {
          u.copy(multipartIdentifier = catalogAndNamespace ++ nameParts)
        } else if (isCatalog(nameParts.head) || isFileTable(nameParts)) {
          u
        } else {
          u.copy(multipartIdentifier = catalogName +: nameParts)
        }
    }
  }

  /**
   * The query and properties `CREATE VIEW` stores. Unless the statement sets
   * [[RESOLVE_IN_VIEW_NAMESPACE]], it is `true`, or `false` for a body with names that become
   * relations later in analysis, which cannot have `true`. A view with `true` cannot read a
   * temporary view, as its reads would not see it; with `allowTempViews`, such a body gets `false`.
   * It records the catalogs its body names in [[REFERRED_CATALOGS]].
   */
  def qualifyNewView(
      spark: SparkSession,
      query: LogicalPlan,
      catalog: SupportView,
      ident: Identifier,
      properties: Map[String, String],
      allowTempViews: Boolean = false): (LogicalPlan, Map[String, String]) = {
    val viewName = fullName(catalog, ident)
    val deferred = hasDeferredNames(query)
    if (resolvesInViewNamespace(properties) && deferred) {
      throw new UnsupportedOperationException(
        s"View $viewName cannot resolve its tables in its own namespace, as Spark resolves some " +
          s"of its names later in analysis. Set '$RESOLVE_IN_VIEW_NAMESPACE' = 'false' in " +
          "TBLPROPERTIES, or leave it unset.")
    }
    val resolveInViewNamespace = properties.get(RESOLVE_IN_VIEW_NAMESPACE) match {
      case Some(value) => "true".equalsIgnoreCase(value)
      case None => !deferred && !(allowTempViews && tempViewOf(spark, query).isDefined)
    }
    val withOption = if (properties.contains(RESOLVE_IN_VIEW_NAMESPACE)) {
      properties
    } else {
      properties + (RESOLVE_IN_VIEW_NAMESPACE -> resolveInViewNamespace.toString)
    }
    val viewProperties = if (resolveInViewNamespace) {
      withOption + (REFERRED_CATALOGS -> collectReferredCatalogs(spark, query, viewName))
    } else {
      withOption
    }
    (qualify(spark, query, catalog, ident, viewProperties), viewProperties)
  }

  /**
   * The [[REFERRED_CATALOGS]] of a view resolving in its namespace whose Spark query becomes
   * `queryText`, for `sys.alter_view_dialect`. As for `CREATE VIEW`, the catalogs are those of the
   * session running it, and a query that cannot resolve in the view's namespace fails.
   */
  def referredCatalogsOf(spark: SparkSession, viewName: String, queryText: String): String = {
    val parsed = PaimonUtils.parseQueryCompat(spark.sessionState.sqlParser, queryText)
    val query = SparkShimLoader.shim.earlyBatchRules().foldLeft(parsed)((p, r) => r.apply(p))
    if (hasDeferredNames(query)) {
      throw new UnsupportedOperationException(
        s"View $viewName resolves its tables in its own namespace, so its query cannot have " +
          "names Spark resolves later in analysis. To use such a query, recreate the view with " +
          s"'$RESOLVE_IN_VIEW_NAMESPACE' = 'false' in TBLPROPERTIES.")
    }
    collectReferredCatalogs(spark, query, viewName)
  }

  def resolvesInViewNamespace(view: View): Boolean = resolvesInViewNamespace(viewOptions(view))

  // A query of a view resolving in its namespace cannot read temporary views, as its reads would
  // not see them. Returns the catalogs the query names, as a JSON array.
  private def collectReferredCatalogs(
      spark: SparkSession,
      query: LogicalPlan,
      viewName: String): String = {
    tempViewOf(spark, query).foreach {
      name =>
        throw new UnsupportedOperationException(
          s"View $viewName cannot read the temporary view ${name.mkString(".")}, as it " +
            "resolves its tables in its own namespace. Create or replace it with " +
            s"'$RESOLVE_IN_VIEW_NAMESPACE' = 'false' in TBLPROPERTIES to resolve them in the " +
            "namespace of each read.")
    }
    val catalogManager = spark.sessionState.catalogManager
    val catalogs = query
      .collectWithSubqueries {
        case u: UnresolvedRelation
            if u.multipartIdentifier.length > 1 &&
              catalogManager.isCatalogRegistered(u.multipartIdentifier.head) =>
          u.multipartIdentifier.head
      }
      .distinct
      .sorted
    JsonSerdeUtil.toFlatJson(catalogs.asJava)
  }

  private def tempViewOf(spark: SparkSession, query: LogicalPlan): Option[Seq[String]] = {
    val sessionCatalog = spark.sessionState.catalogManager.v1SessionCatalog
    query.collectWithSubqueries {
      case u: UnresolvedRelation if sessionCatalog.isTempView(u.multipartIdentifier) =>
        u.multipartIdentifier
    }.headOption
  }

  private def fullName(catalog: SupportView, ident: Identifier): String =
    (catalog.paimonCatalogName() +: ident.namespace() :+ ident.name()).mkString(".")

  private def resolvesInViewNamespace(options: Map[String, String]): Boolean =
    options.get(RESOLVE_IN_VIEW_NAMESPACE).exists("true".equalsIgnoreCase)
}
