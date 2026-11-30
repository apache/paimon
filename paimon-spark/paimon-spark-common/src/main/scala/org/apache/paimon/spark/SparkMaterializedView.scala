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

import org.apache.paimon.CoreOptions.{BUCKET, DATA_EVOLUTION_ENABLED, DELETION_VECTORS_ENABLED, FILE_FORMAT, MATERIALIZED_TABLE_DEFINITION_QUERY, MATERIALIZED_TABLE_SPARK_VIEW, ROW_TRACKING_ENABLED, TYPE}
import org.apache.paimon.TableType
import org.apache.paimon.catalog.Catalog.ViewNotExistException
import org.apache.paimon.data.InternalRow
import org.apache.paimon.format.row.RowFileFormatFactory
import org.apache.paimon.spark.catalog.SupportView
import org.apache.paimon.spark.data.SparkInternalRow
import org.apache.paimon.table.FileStoreTable
import org.apache.paimon.table.materialized.DataEvolutionMaterializedTableRefresh
import org.apache.paimon.table.materialized.DataEvolutionMaterializedTableRefresh.{Projection, SOURCE_ROW_ID}
import org.apache.paimon.types.{DataType, DataTypeChecks, DataTypeRoot, RowType}

import org.apache.spark.sql.{PaimonUtils, SparkSession}
import org.apache.spark.sql.catalyst.FunctionIdentifier
import org.apache.spark.sql.catalyst.analysis.{EliminateSubqueryAliases, FunctionRegistry, Resolver, TableAlreadyExistsException, UnresolvedFunction, UnresolvedRelation}
import org.apache.spark.sql.catalyst.expressions.{And, AttributeReference, Expression, Predicate, SubqueryExpression, Unevaluable, UnsafeProjection, UserDefinedExpression}
import org.apache.spark.sql.catalyst.optimizer.ReplaceExpressions
import org.apache.spark.sql.catalyst.planning.PhysicalOperation
import org.apache.spark.sql.catalyst.plans.logical.{Filter, LogicalPlan, Project, SubqueryAlias}
import org.apache.spark.sql.catalyst.trees.TreePattern
import org.apache.spark.sql.catalyst.trees.TreePattern.CURRENT_LIKE
import org.apache.spark.sql.connector.catalog.{Identifier, StagingTableCatalog, TableCatalog}
import org.apache.spark.sql.connector.expressions.Transform
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.paimon.shims.SparkShimLoader
import org.apache.spark.sql.types.{LongType, StructField, StructType}

import java.util.{List => JList}

import scala.collection.JavaConverters._

/** Creates and refreshes a ROW materialized view using a row-local SQL definition. */
private[spark] object SparkMaterializedView {

  private val SelectRequirement =
    "The materialized table definition must be a SELECT with an optional WHERE over one Paimon table."
  // SQL variables were introduced in Spark 4. Keep this check compatible with Spark 3.
  private val VariableReferencePattern = TreePattern.values.find(_.toString == "VARIABLE_REFERENCE")

  def create(
      spark: SparkSession,
      catalog: StagingTableCatalog,
      identifier: Identifier,
      definition: String,
      ifNotExists: Boolean): Unit = {
    if (catalog.tableExists(identifier) || viewExists(catalog, identifier)) {
      if (ifNotExists) return
      throw new TableAlreadyExistsException(identifier)
    }

    val query = bind(spark, catalog.name(), identifier, definition)
    require(
      !query.output.fieldNames.exists(_.equalsIgnoreCase(SOURCE_ROW_ID)),
      s"$SOURCE_ROW_ID is reserved for materialized view refreshes."
    )
    val properties = Map(
      TableCatalog.PROP_PROVIDER -> SparkSource.NAME,
      TYPE.key() -> TableType.MATERIALIZED_TABLE.toString,
      BUCKET.key() -> "-1",
      ROW_TRACKING_ENABLED.key() -> "true",
      DATA_EVOLUTION_ENABLED.key() -> "true",
      DELETION_VECTORS_ENABLED.key() -> "true",
      FILE_FORMAT.key() -> RowFileFormatFactory.IDENTIFIER,
      MATERIALIZED_TABLE_DEFINITION_QUERY.key() -> definition,
      MATERIALIZED_TABLE_SPARK_VIEW.key() -> "true"
    )
    val staged =
      try {
        catalog.stageCreate(
          identifier,
          query.output.add(SOURCE_ROW_ID, LongType, nullable = false),
          Array.empty[Transform],
          properties.asJava)
      } catch {
        case _: TableAlreadyExistsException if ifNotExists => return
      }
    PaimonUtils.withFailureCleanup {
      val view = catalog.loadTable(identifier).asInstanceOf[SparkMaterializedViewTable]
      query.refresh(view.table)
      staged.commitStagedChanges()
    }(staged.abortStagedChanges())
  }

  def refresh(
      spark: SparkSession,
      catalog: TableCatalog,
      identifier: Identifier,
      target: SparkMaterializedViewTable): Unit = {
    val targetTable = target.table
    val property = MATERIALIZED_TABLE_DEFINITION_QUERY.key()
    val definition = targetTable.options().get(property)
    require(definition != null && definition.trim.nonEmpty, s"Set the '$property' table property.")

    def refreshCache(): Unit = {
      val relation = DataSourceV2Relation.create(target, Some(catalog), Some(identifier))
      SparkShimLoader.shim.classicApi.recacheByPlan(spark, relation)
    }

    // A post-commit callback can fail after publishing the refreshed snapshot.
    PaimonUtils.withFailureCleanup {
      bind(spark, catalog.name(), identifier, definition).refresh(targetTable)
    }(refreshCache())
    refreshCache()
  }

  private def viewExists(catalog: TableCatalog, identifier: Identifier): Boolean = catalog match {
    case views: SupportView =>
      try {
        views.loadView(identifier)
        true
      } catch {
        case _: ViewNotExistException => false
      }
    case _ => false
  }

  private def bind(
      spark: SparkSession,
      catalog: String,
      identifier: Identifier,
      definition: String): BoundDefinition = {
    require(
      !PaimonUtils.usesSqlVariableSubstitution(definition),
      "The materialized table definition cannot use SQL variable substitution.")

    val session = spark.sessionState
    val (parsed, sourceName) = PaimonUtils.parseQueryCompat(session.sqlParser, definition) match {
      case select: Project =>
        val namespace = identifier.namespace().toSeq
        val (child, name) = qualifySource(select.child, catalog, namespace)
        (select.copy(child = child), name)
      case _ => throw new IllegalArgumentException(SelectRequirement)
    }
    require(
      !parsed.exists(_.expressions.exists(_.exists(_.isInstanceOf[SubqueryExpression]))),
      SelectRequirement)
    // Some catalog functions read other tables and become literals during analysis.
    require(
      !parsed.exists(_.expressions.exists(_.exists {
        case function: UnresolvedFunction => !isBuiltin(function.nameParts)
        case _ => false
      })),
      "The materialized table definition requires Spark built-in functions."
    )
    val analyzed = PaimonUtils.createDataset(spark, parsed).queryExecution.analyzed
    analyzed.foreach(plan => validateExpressions(plan.expressions))
    // Use Catalyst's normal lowering before evaluating the projection outside a Spark plan.
    val (projects, filters, relation, source) = EliminateSubqueryAliases(
      ReplaceExpressions(analyzed)) match {
      case PhysicalOperation(projects, filters, relation: DataSourceV2Relation)
          if matchesSource(relation, sourceName, session.conf.resolver) =>
        relation.table match {
          case SparkTable(table: FileStoreTable) => (projects, filters, relation, table)
          case _ => throw new IllegalArgumentException(SelectRequirement)
        }
      case _ => throw new IllegalArgumentException(SelectRequirement)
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
    val inputType = source.rowType().project(columns)
    requireBlobData(source, inputType, "source")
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

    BoundDefinition(source, output, columns, boundProjection)
  }

  private case class BoundDefinition(
      source: FileStoreTable,
      output: StructType,
      columns: JList[String],
      projection: Projection) {

    def refresh(target: FileStoreTable): Unit = {
      val targetSchema = SparkTypeUtils.fromPaimonRowType(target.rowType())
      val expected = StructType(targetSchema.fields.filterNot(_.name == SOURCE_ROW_ID))
      require(
        PaimonUtils.equalsIgnoreCompatibleNullability(output, expected),
        s"SELECT output schema ${output.toDDL} must match ${expected.toDDL} in the target table."
      )
      requireBlobData(target, target.rowType(), "target")
      new DataEvolutionMaterializedTableRefresh(source, target, columns, projection).refresh()
    }
  }

  private def isBuiltin(parts: Seq[String]): Boolean = parts match {
    case Seq(name) => FunctionRegistry.builtin.functionExists(FunctionIdentifier(name))
    case Seq(catalog, namespace, name)
        if catalog.equalsIgnoreCase("system") && namespace.equalsIgnoreCase("builtin") =>
      FunctionRegistry.builtin.functionExists(FunctionIdentifier(name))
    case _ => false
  }

  private def validateExpressions(expressions: Seq[Expression]): Unit = {
    require(
      expressions.forall(
        expression =>
          expression.deterministic && !expression.containsPattern(CURRENT_LIKE) &&
            !VariableReferencePattern.exists(expression.containsPattern(_)) &&
            !expression.exists {
              case _: SubqueryExpression | _: UserDefinedExpression => true
              // AES encryption can generate a random IV even though Catalyst marks it deterministic.
              case node => node.prettyName == "aes_encrypt"
            }),
      "The materialized table definition requires deterministic built-in expressions over source columns."
    )
  }

  private def requireBlobData(table: FileStoreTable, readType: RowType, role: String): Unit = {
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
      namespace: Seq[String]): (LogicalPlan, Seq[String]) = plan match {
    case filter: Filter =>
      val (child, name) = qualifySource(filter.child, catalog, namespace)
      (filter.copy(child = child), name)
    case alias: SubqueryAlias =>
      val (child, name) = qualifySource(alias.child, catalog, namespace)
      (alias.copy(child = child), name)
    case relation: UnresolvedRelation if !relation.isStreaming && relation.options.isEmpty =>
      val parts = relation.multipartIdentifier
      val qualified = parts.size match {
        case 1 => Seq(catalog) ++ namespace ++ parts
        case 2 => catalog +: parts
        case _ => parts
      }
      (relation.copy(multipartIdentifier = qualified), qualified)
    case _ => throw new IllegalArgumentException(SelectRequirement)
  }

  private def matchesSource(
      relation: DataSourceV2Relation,
      name: Seq[String],
      resolver: Resolver): Boolean = {
    // A catalog view may expand into another table during analysis.
    val resolved = for {
      catalog <- relation.catalog
      ident <- relation.identifier
    } yield Seq(catalog.name()) ++ ident.namespace().toSeq ++ Seq(ident.name())
    resolved.exists(
      parts =>
        parts.size == name.size && parts.zip(name).forall {
          case (actual, expected) => resolver(actual, expected)
        })
  }

}
