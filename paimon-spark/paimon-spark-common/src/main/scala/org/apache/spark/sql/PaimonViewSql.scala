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

package org.apache.spark.sql

import org.apache.paimon.catalog.Catalog.SYSTEM_DATABASE_NAME
import org.apache.paimon.spark.SparkCatalog
import org.apache.paimon.spark.catalog.SparkBaseCatalog
import org.apache.paimon.spark.catalog.functions.PaimonFunctions
import org.apache.paimon.spark.catalyst.plans.logical.PaimonTableValuedFunctions
import org.apache.paimon.spark.util.OptionUtils
import org.apache.paimon.utils.JsonSerdeUtil

import org.antlr.v4.runtime.{CharStreams, CommonTokenStream}
import org.apache.hadoop.fs.Path
import org.apache.spark.SPARK_VERSION
import org.apache.spark.sql.catalyst.FunctionIdentifier
import org.apache.spark.sql.catalyst.analysis.{CTESubstitution, ExpressionWithUnresolvedIdentifier, FunctionRegistry, PlanWithUnresolvedIdentifier, RelationTimeTravel, ResolveIdentifierClause, UnresolvedFunction, UnresolvedGenerator, UnresolvedRelation, UnresolvedTableValuedFunction}
import org.apache.spark.sql.catalyst.expressions.{Alias, Expression, Literal}
import org.apache.spark.sql.catalyst.parser.{ParserInterface, SqlBaseLexer, SqlBaseParser}
import org.apache.spark.sql.catalyst.parser.extensions.{AbstractPaimonSparkSqlExtensionsParser, PaimonFunctionLookup, UnResolvedPaimonV1Function, UnResolvedPaimonV1Generator, UpperCaseCharStream}
import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, OneRowRelation, Project}
import org.apache.spark.sql.catalyst.trees.TreeNode
import org.apache.spark.sql.catalyst.trees.TreePattern.UNRESOLVED_IDENTIFIER
import org.apache.spark.sql.catalyst.util.{quoteIdentifier, quoteIfNeeded}
import org.apache.spark.sql.connector.catalog.{CatalogPlugin, Identifier}
import org.apache.spark.sql.types.StringType

import scala.annotation.tailrec
import scala.collection.mutable

/** Make REST view SQL self-contained before it is stored, exported or refreshed. */
object PaimonViewSql {

  val RequiredCatalogs = "spark.view.required-catalogs"
  val Generators = "spark.view.generators"

  case class Definition(sql: String, properties: Map[String, String] = Map.empty) {
    def parse(spark: SparkSession): LogicalPlan = {
      checkCatalogs(spark, properties.get(RequiredCatalogs))
      spark.sessionState.sqlParser match {
        case p: AbstractPaimonSparkSqlExtensionsParser if properties.contains(Generators) =>
          val plan = CTESubstitution(PaimonUtils.parseQueryCompat(p.delegate, sql))
          p.applyParserRules(restoreGenerators(plan, properties))
        case parser => PaimonUtils.parseQueryCompat(parser, sql)
      }
    }
  }

  // Resolve the original catalogs before Spark can reinterpret a missing catalog as a namespace.
  // Older definitions without recorded dependencies retain their original resolution behavior.
  def checkCatalogs(spark: SparkSession, required: Option[String]): Unit = {
    required.foreach {
      json =>
        JsonSerdeUtil.fromJson(json, classOf[Array[String]]).foreach {
          name => spark.sessionState.catalogManager.catalog(name)
        }
    }
  }

  private def generatorParts(name: FunctionIdentifier): Seq[String] =
    if (SPARK_VERSION >= "3.4") name.nameParts else name.database.toSeq :+ name.funcName

  // Spark's LATERAL VIEW grammar accepts at most database.function. Keep the original SQL and
  // restore the FunctionIdentifier before parser rules can look it up in the reader's namespace.
  private def generatorKey(name: FunctionIdentifier): String =
    generatorParts(name).map(quoteIdentifier).mkString(".")

  private def generatorBindings(json: String): Map[String, (String, String)] = {
    require(SPARK_VERSION >= "3.4", "Paimon catalog generators require Spark 3.4 or later")
    JsonSerdeUtil
      .fromJson(json, classOf[Array[Array[String]]])
      .map {
        case Array(key, catalog, database) => key -> (catalog, database)
        case _ => throw new IllegalArgumentException("Invalid Paimon view generator binding")
      }
      .toMap
  }

  private def resolveGenerator(
      name: FunctionIdentifier,
      bindings: Map[String, (String, String)]): FunctionIdentifier =
    bindings.get(generatorKey(name)) match {
      case Some((catalog, database)) =>
        FunctionIdentifier(name.funcName, Some(database), Some(catalog))
      case None => name
    }

  def restoreGenerators(plan: LogicalPlan, properties: Map[String, String]): LogicalPlan = {
    properties.get(Generators) match {
      case None => plan
      case Some(json) =>
        val bindings = generatorBindings(json)
        plan.transformUpWithSubqueries {
          case node =>
            node.transformExpressions {
              case g @ UnresolvedGenerator(name, _) =>
                g.copy(name = resolveGenerator(name, bindings))
            }
        }
    }
  }

  // SQL-on-files is resolved by Spark after view expansion. A database called parquet
  // with an ordinary table name is still a catalog relation.
  def qualifyRelation(
      spark: SparkSession,
      context: Seq[String],
      parts: Seq[String]): Seq[String] = {
    if (
      parts.size == 2 && spark.sessionState.conf.runSQLonFile &&
      parts.last.contains("/") && new Path(parts.last).isAbsolute &&
      SparkCatalog.isFileFormatNamespace(Identifier.of(Array(parts.head), parts.last))
    ) {
      parts
    } else {
      PaimonUtils.qualifyTableName(spark, context.head, context.tail, parts)
    }
  }

  private def resolveExpression(spark: SparkSession, expr: Expression): Expression = {
    if (expr.resolved) expr
    else {
      val project = Project(Seq(Alias(expr, "table")()), OneRowRelation())
      spark.sessionState.analyzer.execute(project).expressions.head.asInstanceOf[Alias].child
    }
  }

  // Before Spark 4.2 a temporary function can replace a built-in's builder in the session
  // registry without changing isTemporaryFunction. In 4.2 they have separate namespaces.
  private def shadowsBuiltin(spark: SparkSession, parts: Seq[String]): Boolean = parts match {
    case Seq(name) =>
      val id = FunctionIdentifier(name)
      if (SPARK_VERSION >= "4.2") {
        spark.sessionState.catalog.isTemporaryFunction(id) &&
        FunctionRegistry.builtin.functionExists(id)
      } else {
        FunctionRegistry.builtin.lookupFunctionBuilder(id).exists {
          builtin =>
            spark.sessionState.functionRegistry.lookupFunctionBuilder(id).exists(_ ne builtin)
        }
      }
    case _ => false
  }

  // IDENTIFIER may denote a column or a function. Let Spark build the expression so a
  // column sharing its name with a temporary function remains a valid reference.
  private def resolveIdentifier(spark: SparkSession, expr: Expression): Expression = {
    val clause = expr.asInstanceOf[ExpressionWithUnresolvedIdentifier]
    val identifier = resolveExpression(spark, clause.identifierExpr)
    val resolved = clause.mapChildren {
      case child if child eq clause.identifierExpr => identifier
      case child => child
    }
    val project = Project(Seq(Alias(resolved, "identifier")()), OneRowRelation())
    new ResolveIdentifierClause(Nil).apply(project).expressions.head.asInstanceOf[Alias].child
  }

  /** Keep session overrides out of persisted queries without modifying the reader's registry. */
  def restoreBuiltins(spark: SparkSession, plan: LogicalPlan): LogicalPlan = {
    def restore: PartialFunction[Expression, Expression] = {
      case fn: UnresolvedFunction if shadowsBuiltin(spark, fn.nameParts) =>
        val id = FunctionIdentifier(fn.nameParts.head)
        // Spark resolves the arguments first. An unqualified V1 reference here deliberately
        // selects the built-in registry rather than a catalog or the session's temporary UDF.
        require(
          fn.children.size == fn.arguments.size + fn.filter.size,
          s"Cannot resolve ordered built-in $id while a temporary function overrides it")
        UnResolvedPaimonV1Function(id, fn, None)
      case UnresolvedGenerator(id, args) if shadowsBuiltin(spark, generatorParts(id)) =>
        UnResolvedPaimonV1Generator(id, args, None)
      case expr
          if SPARK_VERSION >= "3.5" && expr.isInstanceOf[ExpressionWithUnresolvedIdentifier] =>
        resolveIdentifier(spark, expr).transformUp(restore)
    }
    plan.transformUpWithSubqueries { case node => node.transformExpressionsUp(restore) }
  }

  /** Use the same relations for stored SQL, expansion and recursive dependency checks. */
  def mapRelations(spark: SparkSession, plan: LogicalPlan)(
      rewrite: (LogicalPlan, UnresolvedRelation) => UnresolvedRelation): LogicalPlan = {
    def source(node: LogicalPlan): LogicalPlan = node match {
      case relation: UnresolvedRelation => rewrite(node, relation)
      // Guard the type checks as these nodes do not exist on older Spark releases.
      case _ if SPARK_VERSION >= "3.5" && node.isInstanceOf[PlanWithUnresolvedIdentifier] =>
        val clause = node.asInstanceOf[PlanWithUnresolvedIdentifier]
        val expr = resolveExpression(spark, clause.identifierExpr)
        require(
          expr.foldable && expr.dataType == StringType,
          "IDENTIFIER requires a constant string")
        val value = expr.eval()
        require(value != null, "IDENTIFIER requires a non-null string")
        val parts = spark.sessionState.sqlParser.parseMultipartIdentifier(value.toString)
        clause.planBuilder(parts, clause.children) match {
          case relation: UnresolvedRelation => rewrite(node, relation)
          case _ => node
        }
      case _ => node
    }

    plan.transformUpWithSubqueries {
      // RelationTimeTravel is a leaf. Its source is not part of the normal children traversal.
      case node if SPARK_VERSION >= "3.3" && node.isInstanceOf[RelationTimeTravel] =>
        val travel = node.asInstanceOf[RelationTimeTravel]
        travel.copy(relation = source(travel.relation))
      case node => source(node)
    }
  }

  private def applyEdits(sql: String, edits: mutable.Map[Int, (Int, String)]): String = {
    val result = new StringBuilder
    var cursor = 0
    edits.toSeq.sortBy(_._1).foreach {
      case (start, (end, replacement)) if start >= cursor =>
        result.append(sql.substring(cursor, start)).append(replacement)
        cursor = end
      case _ => // An argument replacement already includes this expression.
    }
    result.append(sql.substring(cursor)).toString()
  }

  private def parserAt(sql: String, start: Int): SqlBaseParser = {
    val input = new UpperCaseCharStream(CharStreams.fromString(sql.substring(start)))
    new SqlBaseParser(new CommonTokenStream(new SqlBaseLexer(input)))
  }

  private def foreachNode(plan: LogicalPlan)(visit: LogicalPlan => Unit): Unit =
    (plan +: plan.subqueriesAll).foreach(_.foreach(visit))

  // Inspect the original nodes before the Paimon parser replaces persistent functions.
  private def queryParser(spark: SparkSession): ParserInterface =
    spark.sessionState.sqlParser match {
      case p: AbstractPaimonSparkSqlExtensionsParser => p.delegate
      case p => p
    }

  private[sql] def createQuery(
      spark: SparkSession,
      catalog: CatalogPlugin,
      text: String,
      query: LogicalPlan): (String, LogicalPlan) = {
    val plan = CTESubstitution(query)
    catalog match {
      case c: SparkCatalog
          if c.supportsNestedNamespaces() && SPARK_VERSION >= "3.5" &&
            plan.containsPattern(UNRESOLVED_IDENTIFIER) =>
        // The CREATE plan's positions refer to the entire statement. Reparse the query text
        // so the schema and stored query see the same functions and CTE references.
        parseQuery(spark, text)
      case _ => (text, plan)
    }
  }

  private def parseQuery(
      spark: SparkSession,
      query: String,
      materialized: Boolean = false): (String, LogicalPlan) = {
    val parser = queryParser(spark)
    // In Spark 3.5 IDENTIFIER('f')(args) hides the arguments in an expression builder.
    // Expand just the function name and reparse, so even nested calls and subqueries in
    // those arguments go through the same binding and dependency checks as static SQL.
    @tailrec
    def parse(sql: String): (String, LogicalPlan) = {
      val plan = CTESubstitution(PaimonUtils.parseQueryCompat(parser, sql))
      val names = mutable.Map.empty[Int, (Int, String)]
      if (!materialized && SPARK_VERSION >= "3.5" && plan.containsPattern(UNRESOLVED_IDENTIFIER)) {
        foreachNode(plan) {
          node =>
            node.expressions.foreach(_.foreach {
              case expr if expr.isInstanceOf[ExpressionWithUnresolvedIdentifier] =>
                resolveIdentifier(spark, expr) match {
                  case fn: UnresolvedFunction =>
                    val start = sql.offsetByCodePoints(0, expr.origin.startIndex.get)
                    val name = parserAt(sql, start).functionName()
                    val end = sql.offsetByCodePoints(start, name.getStop.getStopIndex + 1)
                    names(start) = (end, fn.nameParts.map(quoteIdentifier).mkString("."))
                  case _ =>
                }
              case _ =>
            })
        }
      }
      if (names.isEmpty) (sql, plan) else parse(applyEdits(sql, names))
    }
    parse(query)
  }

  def bind(
      spark: SparkSession,
      context: Seq[String],
      query: String,
      materialized: Boolean = false,
      properties: Map[String, String] = Map.empty): Definition = {
    val (sql, plan) = parseQuery(spark, query, materialized)
    val lookup = PaimonFunctionLookup(spark.sessionState.catalogManager)
    val bindUdfs = !materialized && OptionUtils.v1FunctionEnabled()
    val catalogs = mutable.LinkedHashSet.empty[String]
    val generators = mutable.LinkedHashMap.empty[String, Array[String]]
    val existing = properties.get(Generators).map(generatorBindings).getOrElse(Map.empty)
    val edits = mutable.Map.empty[Int, (Int, String)]
    val lines = 0 +: sql.indices.filter(sql.charAt(_) == '\n').map(_ + 1)

    def position(node: TreeNode[_]): Int = {
      val origin = node.origin
      sql.offsetByCodePoints(lines(origin.line.get - 1), origin.startPosition.get)
    }

    // Add only the missing prefix so comments, aliases and quoted identifiers survive.
    def bindName(node: TreeNode[_], parts: Seq[String], qualified: Seq[String]): Unit = {
      val missing = qualified.dropRight(parts.size)
      if (missing.nonEmpty) {
        val start = position(node)
        edits.getOrElseUpdate(start, (start, missing.map(quoteIdentifier).mkString("", ".", ".")))
      }
    }

    mapRelations(spark, plan) {
      (node, relation) =>
        val parts = relation.multipartIdentifier
        require(
          !spark.sessionState.catalog.isTempView(parts),
          s"A persistent view cannot reference temporary view ${parts.map(quoteIfNeeded).mkString(".")}")
        val qualified = qualifyRelation(spark, context, parts)
        if (qualified.size >= 3) catalogs += qualified.head
        if (node eq relation) {
          bindName(node, parts, qualified)
        } else {
          // Replace the entire IDENTIFIER clause, including constant expressions, so that
          // the stored query also exposes the dependency to older Spark readers.
          val end = sql.offsetByCodePoints(0, node.origin.stopIndex.get + 1)
          edits(position(node)) = (end, qualified.map(quoteIdentifier).mkString("."))
        }
        relation
    }

    // A table function accepts constant expressions as well as string literals. Resolve the
    // table argument just as the function does, then store the qualified name as one literal.
    def bindTableArgument(arg: Expression, catalog: String): Unit = {
      val table = resolveExpression(spark, arg).eval()
      if (table == null) return
      val parts = queryParser(spark).parseMultipartIdentifier(table.toString)
      val qualified = PaimonUtils.qualifyTableName(spark, catalog, context.tail, parts)
      catalogs += qualified.head
      if (qualified != parts || !arg.isInstanceOf[Literal]) {
        val start = position(arg)
        // Spark 3.2 origins only contain the start position. Use the Spark grammar to find
        // the end even for expressions with nested calls, commas or escaped quotes.
        val expression = parserAt(sql, start).expression()
        val end = sql.offsetByCodePoints(start, expression.getStop.getStopIndex + 1)
        edits(start) = (end, Literal(qualified.map(quoteIdentifier).mkString(".")).sql)
      }
    }

    def rejectTemporaryFunction(parts: Seq[String]): Unit = {
      if (
        parts.size == 1 &&
        (lookup.isSparkTmpFunc(FunctionIdentifier(parts.head)) || shadowsBuiltin(spark, parts))
      ) {
        throw new IllegalArgumentException(
          s"A persistent view cannot reference temporary function ${quoteIfNeeded(parts.head)}")
      }
    }

    def bindFunction(fn: UnresolvedFunction): Unit = {
      val parts = fn.nameParts
      rejectTemporaryFunction(parts)
      def bindFunctionName(): Unit = {
        val qualified = PaimonUtils.qualifyTableName(spark, context.head, context.tail, parts)
        catalogs += qualified.head
        bindName(fn, parts, qualified)
      }
      parts match {
        case lookup.CatalogAndIdentifier(catalog: SparkBaseCatalog, id)
            if id.namespace().sameElements(Array(SYSTEM_DATABASE_NAME)) &&
              PaimonFunctions.names.contains(id.name()) =>
          bindFunctionName()
          // Descriptor functions resolve the source in the function's catalog. Other
          // table arguments use the current catalog, even for a qualified function.
          id.name() match {
            case PaimonFunctions.MAX_PT | PaimonFunctions.BLOB_VIEW =>
              fn.arguments.headOption.foreach(bindTableArgument(_, context.head))
            case PaimonFunctions.DESCRIPTOR_TO_PRESIGNED_URL |
                PaimonFunctions.TRY_DESCRIPTOR_TO_PRESIGNED_URL =>
              fn.arguments.headOption.foreach(bindTableArgument(_, catalog.name()))
            case _ =>
          }
        case _ if bindUdfs =>
          lookup.CatalogAndFunctionIdentifier.unapply(parts) match {
            case Some((_, _, false)) => bindFunctionName()
            case _ =>
          }
        case _ =>
      }
    }

    def bindGenerator(name: FunctionIdentifier): Unit = {
      val resolved = resolveGenerator(name, existing)
      rejectTemporaryFunction(generatorParts(resolved))
      if (bindUdfs) {
        val parts = lookup.generatorNameParts(resolved)
        lookup.CatalogAndFunctionIdentifier.unapply(parts) match {
          case Some((catalog, id, false)) =>
            val key = generatorKey(name)
            catalogs += catalog.name()
            generators(key) = Array(key, catalog.name(), id.database.get)
          case _ =>
        }
      }
    }

    foreachNode(plan) {
      node =>
        node match {
          case tvf: UnresolvedTableValuedFunction if !materialized =>
            // Spark 3.2 uses FunctionIdentifier, subsequent versions use name parts.
            val name = tvf.productElement(0) match {
              case id: FunctionIdentifier => id.funcName
              case Seq(part: String) => part
              case _ => ""
            }
            if (PaimonTableValuedFunctions.supportedFnNames.exists(_.equalsIgnoreCase(name))) {
              tvf.functionArgs.headOption.foreach(bindTableArgument(_, context.head))
            }
          case _ =>
        }
        if (!materialized) {
          node.expressions.foreach(_.foreach {
            case fn: UnresolvedFunction => bindFunction(fn)
            case UnresolvedGenerator(name, _) => bindGenerator(name)
            case _ =>
          })
        }
    }
    // The view itself may later be opened through a different alias for the same warehouse.
    // Its original catalog name must still resolve before expanding or refreshing the query.
    val options = Map.newBuilder[String, String]
    if (catalogs.nonEmpty) options += RequiredCatalogs -> JsonSerdeUtil.toJson(catalogs.toArray)
    if (generators.nonEmpty)
      options += Generators -> JsonSerdeUtil.toJson(generators.values.toArray)
    Definition(applyEdits(sql, edits), options.result())
  }
}
