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

package org.apache.paimon.spark.procedure

import org.apache.paimon.CoreOptions.MATERIALIZED_TABLE_DEFINITION_QUERY
import org.apache.paimon.data.InternalRow
import org.apache.paimon.spark.{SparkInternalRowWrapper, SparkTable}
import org.apache.paimon.spark.data.SparkInternalRow
import org.apache.paimon.table.FileStoreTable
import org.apache.paimon.table.materialized.DataEvolutionMaterializedTableRefresh
import org.apache.paimon.table.materialized.DataEvolutionMaterializedTableRefresh.{Projection, SOURCE_ROW_ID}
import org.apache.paimon.types.{DataType, DataTypeChecks, DataTypeRoot, RowType}

import org.apache.spark.sql.{PaimonUtils, SparkSession}
import org.apache.spark.sql.catalyst.FunctionIdentifier
import org.apache.spark.sql.catalyst.analysis.{EliminateSubqueryAliases, FunctionRegistry, UnresolvedFunction, UnresolvedGenerator, UnresolvedHaving, UnresolvedRelation, UnresolvedTableValuedFunction, UnresolvedTVFAliases}
import org.apache.spark.sql.catalyst.expressions.{Alias, And, AttributeReference, Exists, Expression, Generator, ListQuery, OuterReference, Predicate, SubqueryExpression, Unevaluable, UnsafeProjection, UserDefinedExpression}
import org.apache.spark.sql.catalyst.optimizer.{InlineCTE, PullupCorrelatedPredicates, ReplaceExpressions, RewritePredicateSubquery}
import org.apache.spark.sql.catalyst.planning.PhysicalOperation
import org.apache.spark.sql.catalyst.plans.{Cross, Inner}
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, Distinct, Filter, Generate, Join, LateralJoin, LogicalPlan, OneRowRelation, Pivot, Project, SetOperation, SubqueryAlias, Union, Unpivot, UnresolvedWith, WithCTE, WithWindowDefinition}
import org.apache.spark.sql.catalyst.trees.TreePattern
import org.apache.spark.sql.catalyst.trees.TreePattern.CURRENT_LIKE
import org.apache.spark.sql.connector.catalog.Identifier
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.paimon.shims.SparkShimLoader
import org.apache.spark.sql.types.{StructField, StructType}

import java.util.Locale

import scala.collection.JavaConverters._

/** Binds a SQL definition to the Paimon snapshot refreshers. */
object SparkMaterializedTableRefresh {

  private val SelectRequirement =
    "The materialized table definition must be a SELECT over Data Evolution tables."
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
  // SQL variables were introduced in Spark 4. Keep this check compatible with Spark 3.
  private val VariableReferencePattern = TreePattern.values.find(_.toString == "VARIABLE_REFERENCE")

  @throws[Exception]
  def refresh(
      spark: SparkSession,
      catalog: String,
      identifier: Identifier,
      target: SparkTable): java.lang.Long = {
    val targetTable = fileStoreTable(target, "target")
    val property = MATERIALIZED_TABLE_DEFINITION_QUERY.key()
    val definition = targetTable.options().get(property)
    require(definition != null && definition.trim.nonEmpty, s"Set the '$property' table property.")
    require(
      !PaimonUtils.usesSqlVariableSubstitution(definition),
      "The materialized table definition cannot use SQL variable substitution.")

    val session = spark.sessionState
    val parsed = qualifySource(
      PaimonUtils.parseQueryCompat(session.sqlParser, definition),
      catalog,
      identifier.namespace().toSeq,
      session.conf.resolver,
      Seq.empty)
    // Some catalog functions read other tables and become literals during analysis.
    foreachPlan(parsed) {
      plan =>
        require(
          !plan.expressions.exists(_.exists {
            case function: UnresolvedFunction => !isBuiltin(function.nameParts)
            case generator: UnresolvedGenerator =>
              generator.name.database.nonEmpty || generator.name.catalog.nonEmpty ||
              !FunctionRegistry.builtin.functionExists(generator.name)
            case _ => false
          }),
          "The materialized table definition requires Spark built-in functions."
        )
    }
    val resolved = PaimonUtils.createDataset(spark, parsed).queryExecution.analyzed
    val analyzed = if (org.apache.spark.SPARK_VERSION.startsWith("4.1.")) {
      lowerLateralGenerators(resolved)
    } else resolved
    foreachPlan(analyzed)(plan => validateExpressions(plan.expressions, allowPredicates = true))
    val inlined = if (analyzed.collectWithSubqueries { case cte: WithCTE => cte }.nonEmpty) {
      InlineCTE(alwaysInline = true).apply(analyzed)
    } else {
      analyzed
    }
    val lowered = if (inlined.subqueriesAll.nonEmpty) {
      RewritePredicateSubquery(PullupCorrelatedPredicates(inlined))
    } else {
      inlined
    }
    foreachPlan(lowered)(plan => validateExpressions(plan.expressions))
    // Use Catalyst's normal lowering before evaluating the projection outside a Spark plan.
    val normalized = EliminateSubqueryAliases(ReplaceExpressions(lowered))
    val useDriverProjection = targetTable.rowType().containsField(SOURCE_ROW_ID) ||
      !org.apache.spark.SPARK_VERSION.startsWith("4.1.")
    val (projects, filters, relation, source) = normalized match {
      case PhysicalOperation(projects, filters, relation: DataSourceV2Relation)
          if useDriverProjection =>
        relation.table match {
          case table: SparkTable => (projects, filters, relation, fileStoreTable(table, "source"))
          case _ => throw new IllegalArgumentException(SelectRequirement)
        }
      case _ => return SparkMaterializedQueryRefresh.refresh(spark, targetTable, normalized)
    }

    val filter = filters.reduceLeftOption(And)
    val expressions = projects ++ filter.toSeq
    validateExpressions(expressions)
    require(
      expressions.forall(!_.exists {
        case _: AttributeReference => false
        case _: Unevaluable => true
        case _ => false
      }),
      "The materialized table definition uses an expression that requires Spark plan execution."
    )
    val references = expressions.flatMap(_.references.iterator.map(_.exprId)).toSet
    val inputs = relation.output.filter(attribute => references.contains(attribute.exprId))
    val columns = inputs.map(_.name).asJava
    require(
      inputs.size == references.size && source.rowType().getFieldNames.containsAll(columns),
      "The materialized table definition can use only physical source columns."
    )

    val output = StructType(projects.map(e => StructField(e.name, e.dataType, e.nullable)))
    val expected = StructType(target.schema.fields.filterNot(_.name == SOURCE_ROW_ID))
    require(
      PaimonUtils.isCompatibleWriteSchema(output, expected),
      s"SELECT output schema ${output.toDDL} must match ${expected.toDDL} in the target table.")

    val inputType = source.rowType().project(columns)
    requireBlobData(source, inputType, "source")
    requireBlobData(targetTable, targetTable.rowType(), "target")
    val inputRow = SparkInternalRow.create(inputType)
    val predicate = filter.map(Predicate.create(_, inputs))
    predicate.foreach(_.initialize(0))
    val projection = UnsafeProjection.create(projects, inputs)
    projection.initialize(0)
    val outputRow = new SparkInternalRowWrapper(output, output.length)

    val boundProjection: Projection = (row: InternalRow) => {
      val input = inputRow.replace(row)
      if (predicate.forall(_.eval(input))) outputRow.replace(projection.apply(input)) else null
    }

    new DataEvolutionMaterializedTableRefresh(source, targetTable, columns, boundProjection)
      .refresh()
  }

  private def isBuiltin(parts: Seq[String]): Boolean = parts match {
    case Seq(name) => FunctionRegistry.builtin.functionExists(FunctionIdentifier(name))
    case Seq(catalog, namespace, name)
        if catalog.equalsIgnoreCase("system") && namespace.equalsIgnoreCase("builtin") =>
      FunctionRegistry.builtin.functionExists(FunctionIdentifier(name))
    case _ => false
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

  private def validateExpressions(
      expressions: Seq[Expression],
      allowPredicates: Boolean = false): Unit = {
    require(
      expressions.forall(
        expression =>
          expression.deterministic && !expression.containsPattern(CURRENT_LIKE) &&
            !VariableReferencePattern.exists(expression.containsPattern(_)) &&
            !expression.exists {
              case _: Exists | _: ListQuery if allowPredicates => false
              case _: SubqueryExpression | _: UserDefinedExpression => true
              // AES encryption can generate a random IV even though Catalyst marks it deterministic.
              case node => node.prettyName == "aes_encrypt"
            }),
      "The materialized table definition requires deterministic built-in expressions over source columns."
    )
  }

  private def foreachPlan(plan: LogicalPlan)(visit: LogicalPlan => Unit): Unit = {
    visit(plan)
    plan.children.foreach(foreachPlan(_)(visit))
    plan.innerChildren.foreach {
      case child: LogicalPlan => foreachPlan(child)(visit)
      case _ =>
    }
  }

  private[procedure] def requireBlobData(
      table: FileStoreTable,
      readType: RowType,
      role: String): Unit = {
    require(
      !(table.coreOptions().blobAsDescriptor() && containsBlob(readType)),
      s"The materialized table $role cannot read BLOB descriptors."
    )
  }

  private def containsBlob(dataType: DataType): Boolean = dataType.getTypeRoot match {
    case DataTypeRoot.BLOB => true
    case DataTypeRoot.ARRAY | DataTypeRoot.MAP | DataTypeRoot.MULTISET | DataTypeRoot.ROW |
        DataTypeRoot.VECTOR =>
      DataTypeChecks.getNestedTypes(dataType).asScala.exists(containsBlob)
    case _ => false
  }

  private def qualifySource(
      plan: LogicalPlan,
      catalog: String,
      namespace: Seq[String],
      resolver: (String, String) => Boolean,
      cteNames: Seq[String]): LogicalPlan = {
    def qualify(child: LogicalPlan): LogicalPlan =
      qualifySource(child, catalog, namespace, resolver, cteNames)

    def qualifyChildren(node: LogicalPlan): LogicalPlan =
      node.withNewChildren(node.children.map(qualify)).mapExpressions {
        expression =>
          expression.transformUp {
            case predicate @ (_: Exists | _: ListQuery) =>
              require(
                org.apache.spark.SPARK_VERSION.startsWith("4.1."),
                "Predicate subqueries require Spark 4.1.")
              val subquery = predicate.asInstanceOf[SubqueryExpression]
              subquery.withNewPlan(qualify(subquery.plan))
          }
      }

    plan match {
      case withClause: UnresolvedWith =>
        require(org.apache.spark.SPARK_VERSION.startsWith("4.1."), "CTEs require Spark 4.1.")
        val shim = SparkShimLoader.shim
        require(!shim.isRecursiveCte(withClause), "Materialized queries require nonrecursive CTEs.")
        var visible = cteNames
        val qualified = shim.transformUnresolvedWithCteRelations(
          withClause,
          alias => {
            val definition =
              qualifySource(alias, catalog, namespace, resolver, visible)
                .asInstanceOf[SubqueryAlias]
            visible :+= alias.alias
            definition
          }
        )
        qualified.withNewChildren(
          Seq(qualifySource(withClause.child, catalog, namespace, resolver, visible)))
      case _: Project | _: Filter | _: SubqueryAlias | _: Join | _: Aggregate |
          _: UnresolvedHaving | _: Distinct | _: SetOperation | _: Union | _: Pivot | _: Generate |
          _: WithWindowDefinition =>
        qualifyChildren(plan)
      case lateral: LateralJoin if org.apache.spark.SPARK_VERSION.startsWith("4.1.") =>
        lateral.copy(
          left = qualify(lateral.left),
          right = lateral.right.withNewPlan(qualify(lateral.right.plan)))
      case function: UnresolvedTableValuedFunction
          if org.apache.spark.SPARK_VERSION.startsWith("4.1.") =>
        require(
          function.name.size == 1 && LateralGenerators.contains(
            function.name.head.toLowerCase(Locale.ROOT)),
          LateralGeneratorRequirement)
        qualifyChildren(function)
      // Older Spark versions can execute the single-table refresh path and lack Unpivot.
      case reshaped
          if org.apache.spark.SPARK_VERSION.startsWith("4.1.") &&
            (reshaped.isInstanceOf[Unpivot] || reshaped.isInstanceOf[UnresolvedTVFAliases]) =>
        qualifyChildren(reshaped)
      case relation: UnresolvedRelation if !relation.isStreaming && relation.options.isEmpty =>
        val parts = relation.multipartIdentifier
        val qualified = parts.size match {
          case 1 if cteNames.exists(resolver(_, parts.head)) => parts
          case 1 => Seq(catalog) ++ namespace ++ parts
          case 2 => catalog +: parts
          case _ => parts
        }
        relation.copy(multipartIdentifier = qualified)
      case _ => throw new IllegalArgumentException(SelectRequirement)
    }
  }

  private[procedure] def fileStoreTable(sparkTable: SparkTable, role: String): FileStoreTable = {
    sparkTable.getTable match {
      case table: FileStoreTable => table
      case _ => throw new IllegalArgumentException(s"Expected a Paimon file store $role table.")
    }
  }
}
