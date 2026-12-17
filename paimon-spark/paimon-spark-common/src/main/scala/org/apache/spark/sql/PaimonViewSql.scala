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

import org.apache.paimon.spark.SparkCatalog
import org.apache.paimon.utils.JsonSerdeUtil

import org.apache.hadoop.fs.Path
import org.apache.spark.SPARK_VERSION
import org.apache.spark.sql.catalyst.analysis.{CTESubstitution, PlanWithUnresolvedIdentifier, RelationTimeTravel, UnresolvedRelation}
import org.apache.spark.sql.catalyst.expressions.{Alias, Expression}
import org.apache.spark.sql.catalyst.parser.ParserInterface
import org.apache.spark.sql.catalyst.parser.extensions.AbstractPaimonSparkSqlExtensionsParser
import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, OneRowRelation, Project}
import org.apache.spark.sql.catalyst.trees.TreeNode
import org.apache.spark.sql.catalyst.util.{quoteIdentifier, quoteIfNeeded}
import org.apache.spark.sql.connector.catalog.Identifier
import org.apache.spark.sql.types.StringType

import scala.collection.mutable

/** Make REST view SQL self-contained before it is stored, exported or refreshed. */
object PaimonViewSql {

  val RequiredCatalogs = "spark.view.required-catalogs"

  case class Definition(sql: String, properties: Map[String, String] = Map.empty) {
    def parse(spark: SparkSession): LogicalPlan = {
      checkCatalogs(spark, properties.get(RequiredCatalogs))
      PaimonUtils.parseQueryCompat(spark.sessionState.sqlParser, sql)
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

  // Inspect the original nodes before the Paimon parser replaces persistent functions.
  private def queryParser(spark: SparkSession): ParserInterface =
    spark.sessionState.sqlParser match {
      case p: AbstractPaimonSparkSqlExtensionsParser => p.delegate
      case p => p
    }

  def bind(spark: SparkSession, context: Seq[String], sql: String): Definition = {
    val plan = CTESubstitution(PaimonUtils.parseQueryCompat(queryParser(spark), sql))
    val catalogs = mutable.LinkedHashSet.empty[String]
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

    // The view itself may later be opened through a different alias for the same warehouse.
    // Its original catalog name must still resolve before expanding or refreshing the query.
    val options = Map.newBuilder[String, String]
    if (catalogs.nonEmpty) options += RequiredCatalogs -> JsonSerdeUtil.toJson(catalogs.toArray)
    Definition(applyEdits(sql, edits), options.result())
  }
}
