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

import org.apache.paimon.catalog.{Catalog, Identifier => PaimonIdentifier}
import org.apache.paimon.spark.catalog.{SupportView, WithPaimonCatalog}
import org.apache.paimon.spark.catalog.functions.PaimonFunctions
import org.apache.paimon.spark.catalyst.plans.logical.PaimonTableValuedFunctions
import org.apache.paimon.spark.utils.CatalogUtils
import org.apache.paimon.table.system.SystemTableLoader
import org.apache.paimon.utils.JsonSerdeUtil
import org.apache.paimon.view.SparkViewOptions
import org.apache.paimon.view.SparkViewOptions.{BINDING_QUERY, DEFAULT_FILE_RELATIONS, DEFAULT_REFERRED_CATALOGS, FILE_RELATIONS, REFERRED_CATALOGS, RESOLVE_IN_VIEW_NAMESPACE}
import org.apache.paimon.view.View

import org.apache.spark.sql.{AnalysisException, PaimonUtils, SparkSession}
import org.apache.spark.sql.catalyst.FunctionIdentifier
import org.apache.spark.sql.catalyst.analysis.{UnresolvedFunction, UnresolvedRelation, UnresolvedTableValuedFunction}
import org.apache.spark.sql.catalyst.expressions.Literal
import org.apache.spark.sql.catalyst.plans.logical.{Command, InsertIntoDir, LocalRelation, LogicalPlan, ParsedStatement, UnresolvedWith}
import org.apache.spark.sql.connector.catalog.{Identifier, TableCatalog}
import org.apache.spark.sql.execution.datasources.{DataSource, FileFormat, HadoopFsRelation, LogicalRelation}
import org.apache.spark.sql.execution.datasources.v2.FileDataSourceV2
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.paimon.shims.SparkShimLoader
import org.apache.spark.unsafe.types.UTF8String

import java.util.Locale

import scala.collection.JavaConverters._
import scala.util.Try
import scala.util.control.NonFatal

/** Binds the relations of a Paimon view body to the view's catalog and namespace. */
object PaimonViewRelations {

  // Without the option, reads take any catalog registered in the reading session, as Spark's own
  // persistent views do.
  private def referredCatalogs(
      viewName: String,
      options: Map[String, String]): Option[Set[String]] =
    options.get(REFERRED_CATALOGS).filter(_ != null).map {
      value =>
        Try(JsonSerdeUtil.fromJson(value, classOf[java.util.List[_]]))
          .map(_.asScala.map(_.toString).toSet)
          .getOrElse(throw new IllegalArgumentException(
            s"View $viewName has an invalid '$REFERRED_CATALOGS': $value"))
    }

  // An empty list records that all names in the query were classified as catalog relations.
  private def fileRelations(
      viewName: String,
      options: Map[String, String]): Option[Set[Seq[String]]] =
    options.get(FILE_RELATIONS).filter(_ != null).map {
      value =>
        Try {
          JsonSerdeUtil
            .fromJson(value, classOf[java.util.List[_]])
            .asScala
            .map {
              case pair: java.util.List[_]
                  if pair.size() == 2 && pair.asScala.forall(_.isInstanceOf[String]) =>
                pair.asScala.map(_.asInstanceOf[String]).toSeq
              case _ => throw new IllegalArgumentException("Expected a provider and path")
            }
            .toSet
        }.getOrElse(throw new IllegalArgumentException(
          s"View $viewName has an invalid '$FILE_RELATIONS': $value"))
    }

  def viewOptions(view: View): Map[String, String] =
    SparkViewOptions.effectiveOptions(view).asScala.toMap

  // The name is a FunctionIdentifier on Spark 3.2 and 3.3 and a Seq[String] since 3.4.
  private def isPaimonFunction(f: UnresolvedTableValuedFunction): Boolean = {
    val name = f.productElement(0) match {
      case id: FunctionIdentifier => id.funcName
      case parts: Seq[_] => parts.lastOption.map(_.toString).getOrElse("")
      case other => String.valueOf(other)
    }
    PaimonTableValuedFunctions.supportedFnNames.exists(_.equalsIgnoreCase(name))
  }

  // Paimon scalar functions whose string table argument is resolved later using the active session.
  private val DEFERRED_SCALAR_FUNCTIONS: Set[String] = Set(
    PaimonFunctions.MAX_PT,
    PaimonFunctions.BLOB_VIEW,
    PaimonFunctions.DESCRIPTOR_TO_PRESIGNED_URL,
    PaimonFunctions.TRY_DESCRIPTOR_TO_PRESIGNED_URL)

  private def isDeferredScalarFunction(nameParts: Seq[String], spark: SparkSession): Boolean =
    nameParts.nonEmpty &&
      DEFERRED_SCALAR_FUNCTIONS.contains(nameParts.last.toLowerCase(Locale.ROOT)) &&
      (nameParts.length match {
        case 1 => true
        case 2 =>
          nameParts.head.equalsIgnoreCase(Catalog.SYSTEM_DATABASE_NAME) ||
          spark.sessionState.catalogManager.isCatalogRegistered(nameParts.head)
        case 3 => nameParts(1).equalsIgnoreCase(Catalog.SYSTEM_DATABASE_NAME)
        case _ => false
      })

  private def hasDeferredScalarFunction(plan: LogicalPlan, spark: SparkSession): Boolean =
    plan.expressions.exists(_.find {
      case f: UnresolvedFunction => isDeferredScalarFunction(f.nameParts, spark)
      // Spark 3.5+: function IDENTIFIER(...) parses to ExpressionWithUnresolvedIdentifier.
      // On Spark 3.5 (productArity == 2, UnaryExpression), function arguments live inside the
      // exprBuilder closure and are not exposed in children, so treat it conservatively as
      // deferred. On Spark 4.0+ (productArity == 3), children = identifierExpr +: otherExprs.
      case e if e.nodeName == "ExpressionWithUnresolvedIdentifier" =>
        if (e.productArity == 3 && e.children.size == 1) {
          false
        } else if (e.productArity == 2) {
          true
        } else {
          e.children.headOption match {
            case Some(Literal(name: UTF8String, _)) if name != null =>
              Try(spark.sessionState.sqlParser.parseMultipartIdentifier(name.toString))
                .map(isDeferredScalarFunction(_, spark))
                .getOrElse(true)
            case _ => true
          }
        }
      case _ => false
    }.isDefined)

  // Names that become relations later in analysis.
  private def hasDeferredNames(plan: LogicalPlan, spark: SparkSession): Boolean = {
    val conf = spark.sessionState.conf
    val globalTempNamespace = conf.getConfString("spark.sql.globalTempDatabase", "global_temp")
    val hasSessionNamespace = org.apache.spark.SPARK_VERSION >= "4.2"

    def usesTemporaryNamespace(parts: Seq[String]): Boolean = parts match {
      case Seq(namespace, _) =>
        namespace.equalsIgnoreCase(globalTempNamespace) ||
        (namespace.equalsIgnoreCase("session") && hasSessionNamespace)
      case Seq(catalog, namespace, _) =>
        catalog.equalsIgnoreCase("system") && namespace.equalsIgnoreCase("session") &&
        hasSessionNamespace
      case _ => false
    }

    plan.collectWithSubqueries {
      case w: UnresolvedWith => w
      // Spark 3.5+; matched by name so that this links on older versions.
      case p if p.nodeName == "PlanWithUnresolvedIdentifier" => p
      // Spark resolves the relation inside time-travel and change queries later in analysis.
      case p if p.nodeName == "RelationTimeTravel" || p.nodeName == "RelationChanges" => p
      // Spark resolves these reserved aliases using the active native view context and config.
      case u: UnresolvedRelation if usesTemporaryNamespace(u.multipartIdentifier) => u
      case f: UnresolvedTableValuedFunction if isPaimonFunction(f) => f
      case p if hasDeferredScalarFunction(p, spark) => p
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

  private def isDirectFile(plan: LogicalPlan): Boolean = plan match {
    case file: LogicalRelation =>
      file.catalogTable.isEmpty && file.relation.isInstanceOf[HadoopFsRelation]
    case _ => false
  }

  // A registered catalog may have the same name as a file source. Spark can successfully
  // resolve a direct file read after finding no table in that catalog.
  private def resolvedFile(spark: SparkSession, relation: UnresolvedRelation): Option[LogicalPlan] =
    Try(spark.sessionState.analyzer.execute(relation)).toOption.filter(isDirectFile)

  // Any failed lookup in the view's catalog means that it has no such relation, as in
  // SparkCatalog.loadSparkTable for a file source namespace.
  private def hasRelation(catalog: WithPaimonCatalog, relation: Identifier): Boolean =
    (catalog match {
      case tables: TableCatalog => Try(tables.loadTable(relation)).isSuccess
      case _ => false
    }) || (catalog match {
      case views: SupportView => Try(views.loadView(relation)).isSuccess
      case _ => false
    })

  // Use the Paimon catalog directly: SparkCatalog also treats failed lookups as
  // missing for file source namespaces, but a temporary failure must not become a stored binding.
  // File paths containing '$' (such as `/tmp/part$2026$01`) can fail Paimon's system-table
  // identifier parsing and are treated as non-table candidates while still checking for a view.
  private def hasPaimonRelation(catalog: WithPaimonCatalog, nameParts: Seq[String]): Boolean = {
    val ident = Identifier.of(Array(nameParts.head), nameParts.last)
    val paimonIdent = CatalogUtils.toIdentifier(ident, catalog.paimonCatalogName())
    val validTableIdent =
      try {
        !paimonIdent.isSystemTable ||
        SystemTableLoader.SYSTEM_TABLE_LOADERS.containsKey(
          paimonIdent.getSystemTableName.toLowerCase(Locale.ROOT))
      } catch {
        case _: IllegalArgumentException => false
      }
    val hasTable = validTableIdent && {
      try {
        catalog.paimonCatalog().getTable(paimonIdent)
        true
      } catch {
        case _: Catalog.TableNotExistException => false
        case _: UnsupportedOperationException
            if paimonIdent.getBranchName != null &&
              !PaimonIdentifier.DEFAULT_MAIN_BRANCH.equals(paimonIdent.getBranchName) =>
          false
      }
    }
    hasTable || {
      try {
        catalog.paimonCatalog().getView(paimonIdent)
        true
      } catch {
        case _: Catalog.ViewNotExistException => false
        case _: IllegalArgumentException if !validTableIdent => false
      }
    }
  }

  private def readFile(spark: SparkSession, u: UnresolvedRelation): LogicalPlan = {
    val nameParts = u.multipartIdentifier
    SparkShimLoader.shim
      .resolveFileRelation(spark, nameParts.head, nameParts.last, u.options.asScala.toMap)
  }

  private def tryReadFile(spark: SparkSession, u: UnresolvedRelation): Option[LogicalPlan] = {
    try {
      Some(readFile(spark, u))
    } catch {
      case e: AnalysisException if e.getMessage.contains("Path does not exist") => None
      case _: ClassNotFoundException => None
    }
  }

  /**
   * When `options` sets [[RESOLVE_IN_VIEW_NAMESPACE]], qualifies the unresolved relations of a view
   * body after CTE substitution: a single name gets the view's catalog and namespace, and a
   * multi-part name that does not start with a catalog gets the view's catalog. As for Spark's
   * persistent views, temporary views are not read. A stored SQL-on-file reference is expanded
   * directly when `readFiles` is set and omitted from catalog dependency discovery otherwise. Older
   * metadata without file bindings uses the previous lookup rule.
   *
   * A body with names that become relations later in analysis, a CTE left by the LEGACY CTE policy,
   * an unfolded `IDENTIFIER(...)`, time travel, a change query, a reserved temporary namespace, a
   * Paimon TVF's string table name, or a late-resolving Paimon scalar function, fails to read, so
   * that its names do not bind partly here and partly there.
   */
  def qualify(
      spark: SparkSession,
      plan: LogicalPlan,
      catalog: WithPaimonCatalog,
      ident: Identifier,
      options: Map[String, String],
      readFiles: Boolean = false,
      resolvedFiles: Map[UnresolvedRelation, LogicalPlan] = Map.empty): LogicalPlan = {
    if (!resolvesInViewNamespace(options)) {
      return plan
    }
    val viewName = fullName(catalog, ident)
    if (hasDeferredNames(plan, spark)) {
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
    // Spark 3's native views capture SQL-on-file; Spark 4's file rule reads the live session.
    val fileConf = if (org.apache.spark.SPARK_VERSION >= "4.0") conf else SQLConf.get
    val catalogName = catalog.paimonCatalogName()
    val catalogAndNamespace = catalogName +: ident.namespace().toSeq
    val catalogs = referredCatalogs(viewName, options)
    val files = fileRelations(viewName, options)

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

    def isLegacyFile(nameParts: Seq[String]): Boolean =
      nameParts.length == 2 && fileConf.runSQLonFile && isFileSource(nameParts.head, fileConf) &&
        !hasRelation(catalog, Identifier.of(Array(nameParts.head), nameParts.last))

    plan.transformUpWithSubqueries {
      case u: UnresolvedRelation =>
        val nameParts = u.multipartIdentifier
        if (nameParts.length == 1) {
          u.copy(multipartIdentifier = catalogAndNamespace ++ nameParts)
        } else if (files.exists(_.contains(nameParts))) {
          if (!readFiles) {
            LocalRelation()
          } else if (!fileConf.runSQLonFile) {
            throw new UnsupportedOperationException(
              s"View $viewName reads a file, but spark.sql.runSQLOnFiles is disabled.")
          } else {
            resolvedFiles.getOrElse(u, readFile(spark, u))
          }
        } else if (isCatalog(nameParts.head)) {
          val checkFileFallback = files.isDefined && nameParts.length == 2 &&
            isFileSource(nameParts.head, fileConf)
          if (readFiles && checkFileFallback) {
            // Spark may consider SQL-on-file after finding that the catalog table is missing.
            val analyzer = spark.sessionState.analyzer
            val resolved = analyzer.execute(u)
            if (isDirectFile(resolved)) {
              throw new UnsupportedOperationException(
                s"View $viewName cannot read catalog relation ${nameParts.mkString(".")}.")
            }
            analyzer.checkAnalysis(resolved)
            resolved
          } else {
            u
          }
        } else if (files.isEmpty && isLegacyFile(nameParts)) {
          if (readFiles) {
            tryReadFile(spark, u).getOrElse(u.copy(multipartIdentifier = catalogName +: nameParts))
          } else {
            LocalRelation()
          }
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
   * It records the catalogs and file relations named in the body.
   */
  def qualifyNewView(
      spark: SparkSession,
      query: LogicalPlan,
      catalog: SupportView,
      ident: Identifier,
      properties: Map[String, String],
      allowTempViews: Boolean = false): (LogicalPlan, Map[String, String]) = {
    val viewName = fullName(catalog, ident)
    val deferred = hasDeferredNames(query, spark)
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
    // Recompute internal bindings from this statement, including when replaying SHOW CREATE VIEW.
    val userProperties =
      properties -- Seq(
        REFERRED_CATALOGS,
        DEFAULT_REFERRED_CATALOGS,
        FILE_RELATIONS,
        DEFAULT_FILE_RELATIONS,
        BINDING_QUERY)
    val withOption = if (properties.contains(RESOLVE_IN_VIEW_NAMESPACE)) {
      userProperties
    } else {
      userProperties + (RESOLVE_IN_VIEW_NAMESPACE -> resolveInViewNamespace.toString)
    }
    val (bindings, resolvedFiles) = if (resolveInViewNamespace) {
      collectBindings(spark, query, catalog, viewName)
    } else {
      (Map.empty[String, String], Map.empty[UnresolvedRelation, LogicalPlan])
    }
    val viewProperties = withOption ++ bindings
    (
      qualify(
        spark,
        query,
        catalog,
        ident,
        viewProperties,
        readFiles = true,
        resolvedFiles = resolvedFiles),
      viewProperties)
  }

  /** Records and validates the bindings of a new Spark dialect query, as for CREATE VIEW. */
  def bindingsOf(
      spark: SparkSession,
      catalog: WithPaimonCatalog,
      ident: Identifier,
      queryText: String): java.util.Map[String, String] = {
    val viewName = fullName(catalog, ident)
    val parsed = PaimonUtils.parseQueryCompat(spark.sessionState.sqlParser, queryText)
    if (
      parsed
        .find(
          p =>
            p.isInstanceOf[Command] || p.isInstanceOf[ParsedStatement] ||
              p.isInstanceOf[InsertIntoDir])
        .isDefined
    ) {
      throw new IllegalArgumentException(s"View $viewName requires a query, but got a command.")
    }
    val query = SparkShimLoader.shim.earlyBatchRules().foldLeft(parsed)((p, r) => r.apply(p))
    if (hasDeferredNames(query, spark)) {
      throw new UnsupportedOperationException(
        s"View $viewName resolves its tables in its own namespace, so its query cannot have " +
          "names Spark resolves later in analysis. To use such a query, recreate the view with " +
          s"'$RESOLVE_IN_VIEW_NAMESPACE' = 'false' in TBLPROPERTIES.")
    }
    val (bindings, resolvedFiles) = collectBindings(spark, query, catalog, viewName)
    val proposedOptions = bindings + (RESOLVE_IN_VIEW_NAMESPACE -> "true")
    catalog match {
      case viewCatalog: SupportView =>
        new PaimonViewDependencyChecker(spark)
          .validate(viewCatalog, ident, queryText, proposedOptions)
      case _ =>
    }
    val qualified = qualify(
      spark,
      query,
      catalog,
      ident,
      proposedOptions,
      readFiles = true,
      resolvedFiles = resolvedFiles)
    val analyzer = spark.sessionState.analyzer
    val resolved = analyzer.execute(qualified)
    if (resolved.find(_.isInstanceOf[Command]).isDefined) {
      throw new IllegalArgumentException(s"View $viewName requires a query, but got a command.")
    }
    analyzer.checkAnalysis(resolved)
    bindings.asJava
  }

  private def collectBindings(
      spark: SparkSession,
      query: LogicalPlan,
      catalog: WithPaimonCatalog,
      viewName: String): (Map[String, String], Map[UnresolvedRelation, LogicalPlan]) = {
    tempViewOf(spark, query).foreach {
      name =>
        throw new UnsupportedOperationException(
          s"View $viewName cannot read the temporary view ${name.mkString(".")}, as it " +
            "resolves its tables in its own namespace. Create or replace it with " +
            s"'$RESOLVE_IN_VIEW_NAMESPACE' = 'false' in TBLPROPERTIES to resolve them in the " +
            "namespace of each read.")
    }
    val catalogManager = spark.sessionState.catalogManager
    val conf = spark.sessionState.conf
    val relations = query.collectWithSubqueries { case u: UnresolvedRelation => u }.distinct
    val files = relations.flatMap {
      u =>
        val parts = u.multipartIdentifier
        if (parts.length != 2 || !conf.runSQLonFile || !isFileSource(parts.head, conf)) {
          None
        } else if (catalogManager.isCatalogRegistered(parts.head)) {
          // A registered catalog takes precedence when Spark finds a table there. A direct
          // file read already resolved by Spark takes precedence over the view's own catalog.
          resolvedFile(spark, u).map(u -> _)
        } else if (hasPaimonRelation(catalog, parts)) {
          None
        } else {
          tryReadFile(spark, u).map(u -> _)
        }
    }.toMap
    val fileNames = files.keys.map(_.multipartIdentifier).toSet
    val catalogs = relations
      .map(_.multipartIdentifier)
      .collect {
        case parts
            if parts.length > 1 && !fileNames.contains(parts) &&
              catalogManager.isCatalogRegistered(parts.head) =>
          parts.head
      }
      .distinct
      .sorted
    val filePairs = fileNames.toSeq.sortBy(parts => (parts.head, parts.last)).map(_.asJava)
    val bindings = Map(
      REFERRED_CATALOGS -> JsonSerdeUtil.toFlatJson(catalogs.asJava),
      FILE_RELATIONS -> JsonSerdeUtil.toFlatJson(filePairs.asJava))
    (bindings, files)
  }

  private def tempViewOf(spark: SparkSession, query: LogicalPlan): Option[Seq[String]] = {
    val sessionCatalog = spark.sessionState.catalogManager.v1SessionCatalog
    query.collectWithSubqueries {
      case u: UnresolvedRelation if sessionCatalog.isTempView(u.multipartIdentifier) =>
        u.multipartIdentifier
    }.headOption
  }

  private def fullName(catalog: WithPaimonCatalog, ident: Identifier): String =
    (catalog.paimonCatalogName() +: ident.namespace() :+ ident.name()).mkString(".")

  private def resolvesInViewNamespace(options: Map[String, String]): Boolean =
    options.get(RESOLVE_IN_VIEW_NAMESPACE).exists("true".equalsIgnoreCase)
}
