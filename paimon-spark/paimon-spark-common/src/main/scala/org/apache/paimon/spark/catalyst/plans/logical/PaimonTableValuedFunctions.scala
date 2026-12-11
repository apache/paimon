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

package org.apache.paimon.spark.catalyst.plans.logical

import org.apache.paimon.CoreOptions
import org.apache.paimon.globalindex.HybridSearchRanker
import org.apache.paimon.predicate.{FullTextSearch, HybridSearch, HybridSearchRoute, Predicate, VectorDistanceRange, VectorSearch}
import org.apache.paimon.spark.{SparkTable, SparkTypeUtils, SparkV2FilterConverter}
import org.apache.paimon.spark.catalyst.analysis.expressions.ExpressionUtils.normalizeVectorSearchFilters
import org.apache.paimon.spark.catalyst.plans.logical.PaimonTableValuedFunctions._
import org.apache.paimon.spark.schema.PaimonMetadataColumn
import org.apache.paimon.table.{DataTable, FileStoreTable, FullTextSearchTable, HybridSearchTable, InnerTable, VectorSearchTable}
import org.apache.paimon.table.source.snapshot.TimeTravelUtil.InconsistentTagBucketException

import org.apache.spark.sql.PaimonUtils.{createDataset, normalizeExprs, toAttributes, translateFilterV2}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.FunctionIdentifier
import org.apache.spark.sql.catalyst.analysis.{FunctionRegistryBase, MultiInstanceRelation}
import org.apache.spark.sql.catalyst.analysis.TableFunctionRegistry.TableFunctionBuilder
import org.apache.spark.sql.catalyst.expressions.{Alias, And, Attribute, AttributeSet, CreateArray, CreateMap, CreateNamedStruct, Expression, ExpressionInfo, ExprId, Literal, OuterReference, Unevaluable}
import org.apache.spark.sql.catalyst.plans.{Inner, JoinType}
import org.apache.spark.sql.catalyst.plans.logical.{Filter, LeafNode, LogicalPlan, Project, Statistics, SubqueryAlias, UnaryNode}
import org.apache.spark.sql.catalyst.util.{ArrayData, MapData}
import org.apache.spark.sql.connector.catalog.{Identifier, Table, TableCatalog}
import org.apache.spark.sql.paimon.shims.SparkShimLoader
import org.apache.spark.sql.types.{ArrayType, ByteType, DataType, Decimal, DecimalType, DoubleType, FloatType, IntegerType, LongType, MapType, ShortType, StringType}
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.apache.spark.unsafe.types.UTF8String

import scala.collection.JavaConverters._
import scala.collection.mutable.ArrayBuffer
import scala.util.control.NonFatal

object PaimonTableValuedFunctions {

  private[spark] def readQueryVector(values: ArrayData, elementType: DataType): Array[Float] = {
    require(
      elementType == FloatType || elementType == DoubleType,
      "Query vectors require FLOAT or DOUBLE coordinates.")
    Array.tabulate(values.numElements()) {
      i =>
        require(!values.isNullAt(i), "Query coordinates cannot be null")
        if (elementType == FloatType) values.getFloat(i) else values.getDouble(i).toFloat
    }
  }

  private case class DynamicVectorSearchExtraction(
      relation: DynamicVectorSearchRelation,
      projectList: Seq[Expression],
      projectOutput: Seq[Attribute],
      searchFilters: Seq[Expression])

  val INCREMENTAL_QUERY = "paimon_incremental_query"
  val INCREMENTAL_BETWEEN_TIMESTAMP = "paimon_incremental_between_timestamp"
  val INCREMENTAL_TO_AUTO_TAG = "paimon_incremental_to_auto_tag"
  val VECTOR_SEARCH = "vector_search"
  val VECTOR_RANGE_SEARCH = "vector_range_search"
  val HYBRID_SEARCH = "hybrid_search"
  val FULL_TEXT_SEARCH = "full_text_search"

  val supportedFnNames: Seq[String] =
    Seq(
      INCREMENTAL_QUERY,
      INCREMENTAL_BETWEEN_TIMESTAMP,
      INCREMENTAL_TO_AUTO_TAG,
      VECTOR_SEARCH,
      VECTOR_RANGE_SEARCH,
      HYBRID_SEARCH,
      FULL_TEXT_SEARCH)

  def parsePositiveLimit(value: Any): Int = {
    val limit = value match {
      case i: Int => i
      case l: Long if l <= Int.MaxValue => l.toInt
      case l: Long =>
        throw new IllegalArgumentException(
          s"Limit must be no greater than ${Int.MaxValue}, but got: $l")
      case other => throw new RuntimeException(s"Invalid limit type: ${other.getClass.getName}")
    }
    if (limit <= 0) {
      throw new IllegalArgumentException(
        s"Limit must be a positive integer, but got: $limit"
      )
    }
    limit
  }

  private type TableFunctionDescription = (FunctionIdentifier, ExpressionInfo, TableFunctionBuilder)

  def getTableValueFunctionInjection(fnName: String): TableFunctionDescription = {
    val (info, builder) = fnName match {
      case INCREMENTAL_QUERY =>
        FunctionRegistryBase.build[IncrementalQuery](fnName, since = None)
      case INCREMENTAL_BETWEEN_TIMESTAMP =>
        FunctionRegistryBase.build[IncrementalBetweenTimestamp](fnName, since = None)
      case INCREMENTAL_TO_AUTO_TAG =>
        FunctionRegistryBase.build[IncrementalToAutoTag](fnName, since = None)
      case VECTOR_SEARCH =>
        FunctionRegistryBase.build[VectorSearchQuery](fnName, since = None)
      case VECTOR_RANGE_SEARCH =>
        FunctionRegistryBase.build[VectorRangeSearchQuery](fnName, since = None)
      case HYBRID_SEARCH =>
        FunctionRegistryBase.build[HybridSearchQuery](fnName, since = None)
      case FULL_TEXT_SEARCH =>
        FunctionRegistryBase.build[FullTextSearchQuery](fnName, since = None)
      case _ =>
        throw new Exception(s"Function $fnName isn't a supported table valued function.")
    }
    val ident = FunctionIdentifier(fnName)
    (ident, info, builder)
  }

  def resolvePaimonTableValuedFunction(
      spark: SparkSession,
      tvf: PaimonTableValueFunction): LogicalPlan = {
    val args = tvf.expressions

    val sessionState = spark.sessionState
    val catalogManager = sessionState.catalogManager

    val identifier = args.head.eval().toString
    val (catalogName, dbName, tableName) = {
      sessionState.sqlParser.parseMultipartIdentifier(identifier) match {
        case Seq(table) =>
          (catalogManager.currentCatalog.name(), catalogManager.currentNamespace.head, table)
        case Seq(db, table) => (catalogManager.currentCatalog.name(), db, table)
        case Seq(catalog, db, table) => (catalog, db, table)
        case _ => throw new RuntimeException(s"Invalid table identifier: $identifier")
      }
    }

    val sparkCatalog = catalogManager.catalog(catalogName).asInstanceOf[TableCatalog]
    val ident: Identifier = Identifier.of(Array(dbName), tableName)
    val sparkTable = sparkCatalog.loadTable(ident)

    // Handle search table-valued functions specially.
    tvf match {
      case vsq: VectorSearchQuery =>
        resolveVectorSearchQuery(sparkTable, sparkCatalog, ident, vsq, args.tail)
      case _: VectorRangeSearchQuery =>
        sparkTable match {
          case SparkTable(innerTable: FileStoreTable) =>
            require(
              innerTable.coreOptions().dataEvolutionEnabled(),
              "vector_range_search requires a Data Evolution table.")
            val parser = VectorSearchQuery(Seq.empty)
            val relation = parser.createDynamicVectorSearch(innerTable, args.tail, range = true)
            if (parser.hasOuterReference(args.tail)) {
              relation
            } else {
              VectorRangeSearch(
                innerTable,
                relation.columnName,
                relation.queryVectorExpr,
                relation.distanceRange.get,
                relation.options,
                relation.output)
            }
          case _ =>
            throw new IllegalArgumentException("vector_range_search requires a Paimon table.")
        }
      case hsq: HybridSearchQuery =>
        resolveHybridSearchQuery(sparkTable, sparkCatalog, ident, hsq, args.tail)
      case ftsq: FullTextSearchQuery =>
        resolveFullTextSearchQuery(sparkTable, sparkCatalog, ident, ftsq, args.tail)
      case _ =>
        val options = tvf.parseArgs(args.tail)
        usingSparkIncrementQuery(tvf, sparkTable, options) match {
          case Some(snapshotIdPair: (Long, Long)) =>
            sparkIncrementQuery(spark, sparkTable, sparkCatalog, ident, options, snapshotIdPair)
          case _ =>
            SparkShimLoader.shim.createDataSourceV2Relation(
              sparkTable,
              Some(sparkCatalog),
              Some(ident),
              new CaseInsensitiveStringMap(options.asJava))
        }
    }
  }

  private def resolveVectorSearchQuery(
      sparkTable: Table,
      sparkCatalog: TableCatalog,
      ident: Identifier,
      vsq: VectorSearchQuery,
      argsWithoutTable: Seq[Expression]): LogicalPlan = {
    sparkTable match {
      case st @ SparkTable(innerTable: InnerTable) =>
        if (vsq.hasOuterReference(argsWithoutTable)) {
          return vsq.createDynamicVectorSearch(innerTable, argsWithoutTable)
        }
        val vectorSearch = vsq.createVectorSearch(innerTable, argsWithoutTable)
        val vectorSearchTable = VectorSearchTable.create(innerTable, vectorSearch)
        SparkShimLoader.shim.createDataSourceV2Relation(
          st.copy(table = vectorSearchTable),
          Some(sparkCatalog),
          Some(ident),
          CaseInsensitiveStringMap.empty())
      case _ =>
        throw new RuntimeException(
          "vector_search only supports Paimon SparkTable backed by InnerTable, " +
            s"but got table implementation: ${sparkTable.getClass.getName}")
    }
  }

  private def resolveHybridSearchQuery(
      sparkTable: Table,
      sparkCatalog: TableCatalog,
      ident: Identifier,
      hsq: HybridSearchQuery,
      argsWithoutTable: Seq[Expression]): LogicalPlan = {
    sparkTable match {
      case st @ SparkTable(innerTable: InnerTable) =>
        val hybridSearch = hsq.createHybridSearch(innerTable, argsWithoutTable)
        val hybridSearchTable = HybridSearchTable.create(innerTable, hybridSearch)
        SparkShimLoader.shim.createDataSourceV2Relation(
          st.copy(table = hybridSearchTable),
          Some(sparkCatalog),
          Some(ident),
          CaseInsensitiveStringMap.empty())
      case _ =>
        throw new RuntimeException(
          "hybrid_search only supports Paimon SparkTable backed by InnerTable, " +
            s"but got table implementation: ${sparkTable.getClass.getName}")
    }
  }

  def resolveLateralVectorSearch(
      left: LogicalPlan,
      right: LogicalPlan,
      joinType: JoinType,
      condition: Option[Expression]): Option[LogicalPlan] = {
    extractDynamicVectorSearch(right) match {
      case None if containsDynamicVectorSearch(right) =>
        throw new UnsupportedOperationException(
          "LATERAL vector_search only supports SELECT <columns> FROM vector_search(...) " +
            "or SELECT <columns> FROM vector_search(...) WHERE <searched-table predicate>.")
      case None =>
        None
      case Some(_) if joinType != Inner =>
        throw new RuntimeException(
          s"LATERAL vector_search only supports INNER join, but got: $joinType.")
      case Some(
            DynamicVectorSearchExtraction(relation, projectList, projectOutput, searchFilters)) =>
        val stripOuterRef: Expression => Expression =
          _.transform { case OuterReference(a) => a.toAttribute }
        if (relation.limit > 0) {
          val vectorSearchOutput =
            vectorSearchOutputForProject(relation, projectList, searchFilters)
          if (
            searchFilters.nonEmpty && convertLateralVectorSearchFilters(
              relation.innerTable,
              vectorSearchOutput,
              projectList,
              projectOutput,
              searchFilters).isEmpty
          ) {
            throw new UnsupportedOperationException(
              "LATERAL vector_search only supports deterministic subquery predicates " +
                "convertible to Paimon predicates on searched-table columns.")
          }
          val lateralVectorSearch =
            LateralVectorSearch(
              left,
              relation.innerTable,
              relation.columnName,
              stripOuterRef(relation.queryVectorExpr),
              relation.limit,
              relation.options,
              vectorSearchOutput,
              projectList.map(stripOuterRef),
              projectOutput,
              searchFilters,
              relation.distanceRange
            )
          Some(condition.map(Filter(_, lateralVectorSearch)).getOrElse(lateralVectorSearch))
        } else {
          val (rangePredicates, residualRaw) =
            partitionRangeFilters(relation.innerTable, relation.output, searchFilters)
          val strippedProjectList = projectList.map(stripOuterRef)
          val residuals = residualRaw.map(stripOuterRef)
          val vectorSearchOutput =
            vectorSearchOutputForProject(relation, strippedProjectList, residuals)
          val (searchProjectList, searchProjectOutput) =
            if (residuals.isEmpty) {
              (strippedProjectList, projectOutput)
            } else {
              (vectorSearchOutput, vectorSearchOutput)
            }
          val lateralVectorSearch =
            LateralVectorSearch(
              left,
              relation.innerTable,
              relation.columnName,
              stripOuterRef(relation.queryVectorExpr),
              relation.limit,
              relation.options,
              vectorSearchOutput,
              searchProjectList,
              searchProjectOutput,
              Nil,
              relation.distanceRange,
              rangePredicates
            )
          val withSubqueryProjection =
            residuals
              .reduceLeftOption(And)
              .map {
                residual =>
                  val qualifiedProjects = strippedProjectList.zip(projectOutput).map {
                    case (attr: Attribute, output) if attr.exprId == output.exprId => output
                    case (expression, output) =>
                      Alias(stripAlias(expression), output.name)(
                        exprId = output.exprId,
                        qualifier = output.qualifier,
                        explicitMetadata = Some(output.metadata))
                  }
                  Project(left.output ++ qualifiedProjects, Filter(residual, lateralVectorSearch))
              }
              .getOrElse(lateralVectorSearch)
          Some(condition.map(Filter(_, withSubqueryProjection)).getOrElse(withSubqueryProjection))
        }
    }
  }

  private[spark] def containsOuterReference(expr: Expression): Boolean = {
    expr.isInstanceOf[OuterReference] || expr.children.exists(containsOuterReference)
  }

  private[spark] def partitionRangeFilters(
      innerTable: InnerTable,
      relationOutput: Seq[Attribute],
      filters: Seq[Expression]): (Seq[Predicate], Seq[Expression]) = {
    val pushed = ArrayBuffer[Predicate]()
    val residual = ArrayBuffer[Expression]()
    val tableOutputSet = AttributeSet(
      relationOutput.filterNot(
        attr => PaimonMetadataColumn.VECTOR_SEARCH_META_COLUMN_NAMES.contains(attr.name)))
    filters.flatMap(splitConjunctivePredicatesForFilter).foreach {
      conjunct =>
        val converted =
          if (
            conjunct.deterministic &&
            conjunct.references.nonEmpty &&
            !containsOuterReference(conjunct) &&
            conjunct.references.subsetOf(tableOutputSet)
          ) {
            convertLateralVectorSearchFilters(
              innerTable,
              relationOutput,
              relationOutput,
              relationOutput,
              Seq(conjunct))
          } else {
            None
          }
        converted match {
          case Some(predicates) => pushed ++= predicates
          case None => residual += conjunct
        }
    }
    (pushed.toSeq, residual.toSeq)
  }

  def convertLateralVectorSearchFilters(
      innerTable: InnerTable,
      vectorSearchOutput: Seq[Attribute],
      projectList: Seq[Expression],
      projectOutput: Seq[Attribute],
      filters: Seq[Expression]): Option[Seq[Predicate]] = {
    val converter = SparkV2FilterConverter(innerTable.rowType())
    val projectionByExprId = projectList
      .zip(projectOutput)
      .map { case (project, outputAttr) => outputAttr.exprId -> stripAlias(project) }
      .toMap
    try {
      val predicates = ArrayBuffer[Predicate]()
      normalizeExprs(filters.map(rewriteSearchFilter(_, projectionByExprId)), vectorSearchOutput)
        .flatMap(splitConjunctivePredicatesForFilter)
        .foreach {
          filter =>
            // Callers apply these predicates instead of Spark, so they must agree with Spark's
            // evaluation. Spark sees sub-microsecond timestamps truncated to microseconds.
            translateFilterV2(filter).flatMap(converter.convert(_)) match {
              case Some(predicate)
                  if !SparkV2FilterConverter.comparesSubMicrosecondTimestamp(predicate) =>
                predicates += predicate
              case _ => return None
            }
        }
      Some(
        normalizeVectorSearchFilters(
          predicates.toSeq,
          CoreOptions.fromMap(innerTable.options()).dataEvolutionEnabled()))
    } catch {
      case NonFatal(_) => None
    }
  }

  private def rewriteSearchFilter(
      filter: Expression,
      projectionByExprId: Map[ExprId, Expression]): Expression = {
    filter.transform { case attr: Attribute => projectionByExprId.getOrElse(attr.exprId, attr) }
  }

  private def stripAlias(expression: Expression): Expression = {
    expression match {
      case Alias(child, _) => child
      case other => other
    }
  }

  private def splitConjunctivePredicatesForFilter(condition: Expression): Seq[Expression] = {
    condition match {
      case And(left, right) =>
        splitConjunctivePredicatesForFilter(left) ++ splitConjunctivePredicatesForFilter(right)
      case other => other :: Nil
    }
  }

  private def vectorSearchOutputForProject(
      relation: DynamicVectorSearchRelation,
      projectList: Seq[Expression],
      searchFilters: Seq[Expression]): Seq[Attribute] = {
    val projectReferences =
      AttributeSet.fromAttributeSets((projectList ++ searchFilters).map(_.references))
    relation.output.filter(projectReferences.contains)
  }

  private def extractDynamicVectorSearch(
      plan: LogicalPlan): Option[DynamicVectorSearchExtraction] = {
    plan match {
      case SubqueryAlias(_, child) =>
        extractDynamicVectorSearch(child).map {
          extraction => extraction.copy(projectOutput = plan.output)
        }
      case Project(projectList, Filter(condition, relation: DynamicVectorSearchRelation))
          if projectList.forall(_.resolved) && condition.resolved =>
        Some(DynamicVectorSearchExtraction(relation, projectList, plan.output, Seq(condition)))
      case Project(projectList, relation: DynamicVectorSearchRelation)
          if projectList.forall(_.resolved) =>
        Some(DynamicVectorSearchExtraction(relation, projectList, plan.output, Nil))
      case Filter(condition, relation: DynamicVectorSearchRelation) if condition.resolved =>
        Some(
          DynamicVectorSearchExtraction(relation, relation.output, relation.output, Seq(condition)))
      case relation: DynamicVectorSearchRelation =>
        Some(DynamicVectorSearchExtraction(relation, relation.output, relation.output, Nil))
      case _ => None
    }
  }

  def containsDynamicVectorSearch(plan: LogicalPlan): Boolean = {
    plan.isInstanceOf[DynamicVectorSearchRelation] || plan.children.exists(
      containsDynamicVectorSearch)
  }

  private def resolveFullTextSearchQuery(
      sparkTable: Table,
      sparkCatalog: TableCatalog,
      ident: Identifier,
      ftsq: FullTextSearchQuery,
      argsWithoutTable: Seq[Expression]): LogicalPlan = {
    sparkTable match {
      case st @ SparkTable(innerTable: InnerTable) =>
        val fullTextSearch = ftsq.createFullTextSearch(innerTable, argsWithoutTable)
        val fullTextSearchTable = FullTextSearchTable.create(innerTable, fullTextSearch)
        SparkShimLoader.shim.createDataSourceV2Relation(
          st.copy(table = fullTextSearchTable),
          Some(sparkCatalog),
          Some(ident),
          CaseInsensitiveStringMap.empty())
      case _ =>
        throw new RuntimeException(
          "full_text_search only supports Paimon SparkTable backed by InnerTable, " +
            s"but got table implementation: ${sparkTable.getClass.getName}")
    }
  }

  private def usingSparkIncrementQuery(
      tvf: PaimonTableValueFunction,
      sparkTable: Table,
      options: Map[String, String]): Option[(Long, Long)] = {
    tvf.fnName match {
      case INCREMENTAL_QUERY | INCREMENTAL_TO_AUTO_TAG =>
        sparkTable match {
          case SparkTable(fileStoreTable: DataTable) =>
            try {
              fileStoreTable.copy(options.asJava).asInstanceOf[DataTable].newScan().plan()
              None
            } catch {
              case e: InconsistentTagBucketException =>
                Some((e.startSnapshotId, e.endSnapshotId))
            }
          case _ => None
        }
      case _ => None
    }
  }

  private def sparkIncrementQuery(
      spark: SparkSession,
      sparkTable: Table,
      sparkCatalog: TableCatalog,
      ident: Identifier,
      options: Map[String, String],
      snapshotIdPair: (Long, Long)): LogicalPlan = {
    val filteredOptions =
      options - CoreOptions.INCREMENTAL_BETWEEN.key - CoreOptions.INCREMENTAL_TO_AUTO_TAG.key

    def datasetOfSnapshot(snapshotId: Long) = {
      val updatedOptions = filteredOptions + (CoreOptions.SCAN_VERSION.key() -> snapshotId.toString)
      createDataset(
        spark,
        SparkShimLoader.shim.createDataSourceV2Relation(
          sparkTable,
          Some(sparkCatalog),
          Some(ident),
          new CaseInsensitiveStringMap(updatedOptions.asJava)
        ))
    }

    datasetOfSnapshot(snapshotIdPair._2)
      .except(datasetOfSnapshot(snapshotIdPair._1))
      .queryExecution
      .logical
  }
}

/**
 * Represents an unresolved Paimon Table Valued Function
 *
 * @param fnName
 *   can be one of [[PaimonTableValuedFunctions.supportedFnNames]].
 */
abstract class PaimonTableValueFunction(val fnName: String) extends LeafNode {

  override def output: Seq[Attribute] = Nil

  override lazy val resolved = false

  val args: Seq[Expression]

  def parseArgs(args: Seq[Expression]): Map[String, String]
}

/** Plan for the [[INCREMENTAL_QUERY]] function */
case class IncrementalQuery(override val args: Seq[Expression])
  extends PaimonTableValueFunction(INCREMENTAL_QUERY) {

  override def parseArgs(args: Seq[Expression]): Map[String, String] = {
    assert(
      args.size == 2,
      s"$INCREMENTAL_QUERY needs two parameters: startSnapshotId, and endSnapshotId.")

    val start = args.head.eval().toString
    val end = args.last.eval().toString
    Map(CoreOptions.INCREMENTAL_BETWEEN.key -> s"$start,$end")
  }
}

/** Plan for the [[INCREMENTAL_BETWEEN_TIMESTAMP]] function */
case class IncrementalBetweenTimestamp(override val args: Seq[Expression])
  extends PaimonTableValueFunction(INCREMENTAL_BETWEEN_TIMESTAMP) {

  override def parseArgs(args: Seq[Expression]): Map[String, String] = {
    assert(
      args.size == 2,
      s"$INCREMENTAL_BETWEEN_TIMESTAMP needs two parameters: startTimestamp, and endTimestamp.")

    val start = args.head.eval().toString
    val end = args.last.eval().toString
    Map(CoreOptions.INCREMENTAL_BETWEEN_TIMESTAMP.key -> s"$start,$end")
  }
}

/** Plan for the [[INCREMENTAL_TO_AUTO_TAG]] function */
case class IncrementalToAutoTag(override val args: Seq[Expression])
  extends PaimonTableValueFunction(INCREMENTAL_TO_AUTO_TAG) {

  override def parseArgs(args: Seq[Expression]): Map[String, String] = {
    assert(args.size == 1, s"$INCREMENTAL_TO_AUTO_TAG needs one parameter: endTagName.")

    val endTagName = args.head.eval().toString
    Map(CoreOptions.INCREMENTAL_TO_AUTO_TAG.key -> endTagName)
  }
}

/**
 * Plan for the [[VECTOR_SEARCH]] table-valued function.
 *
 * Usage: vector_search(table_name, column_name, query_vector, limit[, options])
 *   - table_name: the Paimon table to search
 *   - column_name: the vector column name
 *   - query_vector: a single vector, or a matrix of query vectors for a multivector column
 *   - limit: the number of top results to return
 *   - options: optional options as a map or semicolon-separated key-value string
 *
 * Example: SELECT * FROM vector_search('T', 'v', array(50.0f, 51.0f, 52.0f), 5)
 */
case class VectorSearchQuery(override val args: Seq[Expression])
  extends PaimonTableValueFunction(VECTOR_SEARCH) {

  override def parseArgs(args: Seq[Expression]): Map[String, String] = {
    // This method is not used for VectorSearchQuery as we handle it specially
    Map.empty
  }

  def createVectorSearch(
      innerTable: InnerTable,
      argsWithoutTable: Seq[Expression]): VectorSearch = {
    if (argsWithoutTable.size != 3 && argsWithoutTable.size != 4) {
      throw new RuntimeException(
        s"$VECTOR_SEARCH needs three or four parameters after table_name: " +
          s"column_name, query_vector, limit[, options]. " +
          s"Got ${argsWithoutTable.size} parameters after table_name."
      )
    }
    val columnName = argsWithoutTable.head.eval().toString
    if (!innerTable.rowType().containsField(columnName)) {
      throw new RuntimeException(
        s"Column $columnName does not exist in table ${innerTable.name()}"
      )
    }
    val query = argsWithoutTable(1)
    val limit = parsePositiveLimit(argsWithoutTable(2).eval())
    val rawOptions: Map[String, String] =
      if (argsWithoutTable.size == 4) {
        extractOptions(argsWithoutTable(3))
      } else {
        Map.empty[String, String]
      }
    val (distanceRange, options) = extractOptionalDistanceRange(innerTable, rawOptions)
    query.dataType match {
      case ArrayType(ArrayType(elementType, _), _)
          if elementType == FloatType || elementType == DoubleType =>
        if (distanceRange.isDefined) {
          throw new UnsupportedOperationException(
            "vector_search distance bounds require a single query vector.")
        }
        require(
          query.deterministic && !query.exists(_.isInstanceOf[Unevaluable]),
          "Query matrix must be a deterministic expression that Spark can evaluate during analysis."
        )
        val rows = query.eval().asInstanceOf[ArrayData]
        require(rows != null, "Query matrix cannot be null")
        val vectors = Array.tabulate(rows.numElements()) {
          i =>
            require(!rows.isNullAt(i), "Query vectors cannot be null")
            readQueryVector(rows.getArray(i), elementType)
        }
        VectorSearch.multiVector(vectors, limit, columnName, options.asJava)
      case ArrayType(_: ArrayType, _) =>
        throw new IllegalArgumentException("A query matrix requires FLOAT or DOUBLE coordinates.")
      case _ =>
        new VectorSearch(extractQueryVector(query), limit, columnName, options.asJava)
          .withDistanceRange(distanceRange.orNull)
    }
  }

  def extractQueryVector(expr: Expression): Array[Float] = {
    expr match {
      case Literal(values: ArrayData, ArrayType(elementType, _)) =>
        readQueryVector(values, elementType)
      case CreateArray(elements, _) if elements != null =>
        elements.map {
          case Literal(v: Float, _) => v
          case Literal(v: Double, _) => v.toFloat
          case Literal(v: java.lang.Float, _) if v != null => v.floatValue()
          case Literal(v: java.lang.Double, _) if v != null => v.floatValue()
          case other => throw new RuntimeException(s"Cannot extract float from: $other")
        }.toArray
      case _ =>
        throw new RuntimeException(s"Cannot extract query vector from expression: $expr")
    }
  }

  def extractOptions(expr: Expression): Map[String, String] = {
    expr match {
      case CreateMap(children, _) if children != null =>
        children
          .grouped(2)
          .map {
            case Seq(keyExpr, valueExpr) => (extractString(keyExpr), extractString(valueExpr))
            case other =>
              throw new RuntimeException(s"Invalid options map entries: $other")
          }
          .toMap
      case _ =>
        expr.eval() match {
          case null => Map.empty
          case options: MapData => mapDataToStringMap(options)
          case options: java.util.Map[_, _] =>
            options.asScala.map {
              case (key, value) => (stringValue(key), stringValue(value))
            }.toMap
          case options: String => parseOptionsString(options)
          case options: UTF8String => parseOptionsString(options.toString)
          case other =>
            throw new RuntimeException(
              s"Invalid options type: ${other.getClass.getName}. " +
                "Expected a map or semicolon-separated key-value string.")
        }
    }
  }

  private def mapDataToStringMap(mapData: MapData): Map[String, String] = {
    val keys = mapData.keyArray().array
    val values = mapData.valueArray().array
    keys.indices.map(i => (stringValue(keys(i)), stringValue(values(i)))).toMap
  }

  private def parseOptionsString(options: String): Map[String, String] = {
    if (options == null || options.trim.isEmpty) {
      Map.empty
    } else {
      options
        .split(";")
        .map {
          kvString =>
            val kv = kvString.split("=", 2)
            if (kv.length != 2) {
              throw new IllegalArgumentException(
                s"Invalid option '$kvString'. Please use format 'key=value'.")
            }
            (kv(0).trim, kv(1).trim)
        }
        .toMap
    }
  }

  def extractString(expr: Expression): String = stringValue(expr.eval())

  private def stringValue(value: Any): String = {
    if (value == null) {
      throw new IllegalArgumentException("Option key and value cannot be null.")
    }
    value.toString
  }

  def hasOuterReference(argsWithoutTable: Seq[Expression]): Boolean = {
    (argsWithoutTable.size == 3 || argsWithoutTable.size == 4) && {
      val queryVector = argsWithoutTable(1)
      queryVector.references.nonEmpty || containsOuterReference(queryVector)
    }
  }

  private def extractOptionalDistanceRange(
      innerTable: InnerTable,
      rawOptions: Map[String, String]): (Option[VectorDistanceRange], Map[String, String]) = {
    val minOpt = rawOptions.get("min_distance")
    val maxOpt = rawOptions.get("max_distance")
    if (minOpt.isEmpty && maxOpt.isEmpty) {
      return (None, rawOptions)
    }
    require(
      innerTable.isInstanceOf[FileStoreTable] &&
        CoreOptions.fromMap(innerTable.options()).dataEvolutionEnabled(),
      "vector_search distance bounds require a Data Evolution table."
    )
    def parseBound(key: String, raw: String): Double = {
      val trimmed = raw.trim
      require(
        trimmed.nonEmpty && !trimmed.lastOption.exists(
          c => c == 'd' || c == 'D' || c == 'f' || c == 'F'),
        s"$key must be a finite number, got '$raw'."
      )
      val parsed =
        try {
          java.lang.Double.parseDouble(trimmed)
        } catch {
          case _: NumberFormatException =>
            throw new IllegalArgumentException(s"$key must be a finite number, got '$raw'.")
        }
      require(java.lang.Double.isFinite(parsed), s"$key must be a finite number, got '$raw'.")
      parsed
    }
    val range =
      (minOpt.map(parseBound("min_distance", _)), maxOpt.map(parseBound("max_distance", _))) match {
        case (Some(min), Some(max)) => VectorDistanceRange.closed(min, max)
        case (Some(min), None) => VectorDistanceRange.atLeast(min)
        case (None, Some(max)) => VectorDistanceRange.atMost(max)
        case _ => throw new IllegalStateException("Expected min_distance or max_distance.")
      }
    (Some(range), rawOptions - "min_distance" - "max_distance")
  }

  private def extractDistanceRange(expr: Expression): VectorDistanceRange = {
    require(
      expr.foldable && expr.dataType.isInstanceOf[MapType],
      s"$VECTOR_RANGE_SEARCH requires a constant distance bounds map.")
    val data = expr.eval().asInstanceOf[MapData]
    require(data != null, s"$VECTOR_RANGE_SEARCH distance bounds map cannot be null.")
    require(
      data.numElements() > 0,
      "The distance bounds map must contain min_distance or max_distance.")
    val valueType = expr.dataType match {
      case MapType(StringType, valueType, _) => valueType
      case _ => throw new IllegalArgumentException("Distance bounds must have string keys.")
    }
    valueType match {
      case ByteType | ShortType | IntegerType | LongType | FloatType | DoubleType |
          _: DecimalType =>
      case _ => throw new IllegalArgumentException("Distance bounds must have numeric values.")
    }
    val keys = data.keyArray()
    val values = data.valueArray()
    val bounds = (0 until data.numElements()).map {
      i =>
        val key = keys.getUTF8String(i).toString
        require(
          key == "min_distance" || key == "max_distance",
          s"Unknown distance bound '$key'. Expected min_distance or max_distance.")
        require(!values.isNullAt(i), s"$key must be a finite number.")
        val distance = values.get(i, valueType) match {
          case decimal: Decimal => decimal.toDouble
          case number: java.lang.Number => number.doubleValue()
          case _ => throw new IllegalArgumentException(s"$key must be a finite number.")
        }
        require(java.lang.Double.isFinite(distance), s"$key must be a finite number.")
        key -> distance
    }.toMap
    (bounds.get("min_distance"), bounds.get("max_distance")) match {
      case (Some(min), Some(max)) => VectorDistanceRange.closed(min, max)
      case (Some(min), _) => VectorDistanceRange.atLeast(min)
      case (_, Some(max)) => VectorDistanceRange.atMost(max)
      case _ =>
        throw new IllegalArgumentException(
          "The distance bounds map must contain min_distance or max_distance.")
    }
  }

  def createDynamicVectorSearch(
      innerTable: InnerTable,
      argsWithoutTable: Seq[Expression],
      range: Boolean = false): DynamicVectorSearchRelation = {
    val functionName = if (range) VECTOR_RANGE_SEARCH else VECTOR_SEARCH
    if (range) {
      require(
        argsWithoutTable.size == 3 || argsWithoutTable.size == 4,
        s"$functionName requires table_name, column_name, query_vector, " +
          "distance_bounds[, search_options]."
      )
    } else if (argsWithoutTable.size != 3 && argsWithoutTable.size != 4) {
      throw new RuntimeException(
        s"$functionName needs three or four parameters after table_name: " +
          s"column_name, query_vector, limit[, options]. " +
          s"Got ${argsWithoutTable.size} parameters after table_name.")
    }
    val columnName = argsWithoutTable.head.eval().toString
    if (!innerTable.rowType().containsField(columnName)) {
      throw new RuntimeException(
        s"Column $columnName does not exist in table ${innerTable.name()}"
      )
    }
    val searchArgument = argsWithoutTable(2)
    val limit = if (range) 0 else parsePositiveLimit(searchArgument.eval())
    val rawOptions: Map[String, String] =
      if (argsWithoutTable.size == 4) {
        val optionsExpr = argsWithoutTable(3)
        if (range) {
          require(optionsExpr.foldable, s"$VECTOR_RANGE_SEARCH requires constant search options.")
        }
        val extracted = extractOptions(optionsExpr)
        if (range) {
          require(
            !extracted.keysIterator.exists(Set("min_distance", "max_distance")),
            "Search options accept execution options only. Pass distance bounds in the fourth argument."
          )
        }
        extracted
      } else {
        Map.empty[String, String]
      }
    val (distanceRange, options) =
      if (range) {
        (Some(extractDistanceRange(searchArgument)), rawOptions)
      } else {
        extractOptionalDistanceRange(innerTable, rawOptions)
      }
    val query = argsWithoutTable(1)
    val queryContext = if (range) functionName else s"LATERAL $functionName"
    query.dataType match {
      case ArrayType(FloatType | DoubleType, _) =>
      case ArrayType(_: ArrayType, _) =>
        throw new UnsupportedOperationException(
          s"$queryContext requires a single query vector per outer row.")
      case _ =>
        throw new IllegalArgumentException(s"$queryContext requires an array of FLOAT or DOUBLE.")
    }
    DynamicVectorSearchRelation(
      innerTable,
      columnName,
      query,
      limit,
      options,
      toAttributes(SparkTypeUtils.fromPaimonRowType(innerTable.rowType())),
      distanceRange
    )
  }
}

/** Syntax: vector_range_search(table, column, query_vector, distance_bounds[, search_options]). */
case class VectorRangeSearchQuery(override val args: Seq[Expression])
  extends PaimonTableValueFunction(VECTOR_RANGE_SEARCH) {

  override def parseArgs(args: Seq[Expression]): Map[String, String] = Map.empty
}

/**
 * Plan for the [[HYBRID_SEARCH]] table-valued function.
 *
 * Usage: hybrid_search(table_name, vector_routes, full_text_routes, limit[, ranker])
 *   - table_name: the Paimon table to search
 *   - vector_routes: route config array with field, query_vector, limit, weight, and options fields
 *   - full_text_routes: route config array with column, query, limit, weight, and empty options
 *     fields
 *   - limit: the final number of ranked top results to return
 *   - ranker: optional ranker for combining results from multiple routes: rrf, weighted_score, or
 *     mrr
 */
case class HybridSearchQuery(override val args: Seq[Expression])
  extends PaimonTableValueFunction(HYBRID_SEARCH) {

  override def parseArgs(args: Seq[Expression]): Map[String, String] = {
    Map.empty
  }

  def createHybridSearch(
      innerTable: InnerTable,
      argsWithoutTable: Seq[Expression]): HybridSearch = {
    if (argsWithoutTable.size != 3 && argsWithoutTable.size != 4) {
      throw new RuntimeException(
        s"$HYBRID_SEARCH needs three or four parameters after table_name: " +
          s"vector_routes, full_text_routes, limit[, ranker]. " +
          s"Got ${argsWithoutTable.size} parameters after table_name.")
    }
    val finalLimit = parsePositiveLimit(argsWithoutTable(2).eval())
    val ranker =
      if (argsWithoutTable.size == 4) {
        VectorSearchQuery(Seq.empty).extractString(argsWithoutTable(3))
      } else {
        HybridSearchRanker.RRF_RANKER
      }

    val routes =
      (extractVectorRoutes(argsWithoutTable.head, finalLimit) ++
        extractFullTextRoutes(argsWithoutTable(1), finalLimit)).map {
        route =>
          route.columns().asScala.foreach {
            columnName =>
              if (!innerTable.rowType().containsField(columnName)) {
                throw new RuntimeException(
                  s"Column $columnName does not exist in table ${innerTable.name()}")
              }
          }
          route
      }.toList

    new HybridSearch(routes.asJava, finalLimit, ranker)
  }

  private def extractVectorRoutes(expr: Expression, defaultLimit: Int): Seq[HybridSearchRoute] = {
    expr match {
      case CreateArray(elements, _) if elements != null =>
        elements.map(extractVectorRoute(_, defaultLimit))
      case _ =>
        throw new RuntimeException(s"Cannot extract vector routes from expression: $expr")
    }
  }

  private def extractFullTextRoutes(expr: Expression, defaultLimit: Int): Seq[HybridSearchRoute] = {
    expr match {
      case CreateArray(elements, _) if elements != null =>
        elements.map(extractFullTextRoute(_, defaultLimit))
      case _ =>
        throw new RuntimeException(s"Cannot extract full-text routes from expression: $expr")
    }
  }

  private def extractVectorRoute(expr: Expression, defaultLimit: Int): HybridSearchRoute = {
    expr match {
      case CreateNamedStruct(children) if children != null =>
        extractConfiguredVectorRoute(children, defaultLimit)
      case _ =>
        throw new RuntimeException(s"Cannot extract vector route from expression: $expr")
    }
  }

  private def extractFullTextRoute(expr: Expression, defaultLimit: Int): HybridSearchRoute = {
    expr match {
      case CreateNamedStruct(children) if children != null =>
        extractConfiguredFullTextRoute(children, defaultLimit)
      case _ =>
        throw new RuntimeException(s"Cannot extract full-text route from expression: $expr")
    }
  }

  private def extractConfiguredVectorRoute(
      children: Seq[Expression],
      defaultLimit: Int): HybridSearchRoute = {
    var columnName: Option[String] = None
    var queryVector: Option[Array[Float]] = None
    var limit: Option[Int] = None
    var weight: Option[Float] = None
    var options = Map.empty[String, String]

    children.grouped(2).foreach {
      case Seq(keyExpr, valueExpr) =>
        VectorSearchQuery(Seq.empty).extractString(keyExpr) match {
          case "field" | "vector_column" =>
            columnName = Some(VectorSearchQuery(Seq.empty).extractString(valueExpr))
          case "query_vector" =>
            queryVector = Some(VectorSearchQuery(Seq.empty).extractQueryVector(valueExpr))
          case "limit" =>
            limit = Some(parsePositiveLimit(valueExpr.eval()))
          case "weight" =>
            weight = Some(parsePositiveFloat(valueExpr.eval(), "weight"))
          case "options" =>
            options = VectorSearchQuery(Seq.empty).extractOptions(valueExpr)
          case key =>
            throw new IllegalArgumentException(s"Unsupported vector route field '$key'. " +
              "Supported fields are field, vector_column, query_vector, limit, weight, and options.")
        }
      case other =>
        throw new RuntimeException(s"Invalid route config entries: $other")
    }

    val routeColumn =
      columnName.getOrElse(
        throw new IllegalArgumentException("Vector route must define field or vector_column."))
    HybridSearchRoute.vector(
      routeColumn,
      queryVector.getOrElse(
        throw new IllegalArgumentException(
          s"Vector route for column $routeColumn must define query_vector.")),
      limit.getOrElse(defaultLimit),
      weight.getOrElse(1.0f),
      options.asJava
    )
  }

  private def extractConfiguredFullTextRoute(
      children: Seq[Expression],
      defaultLimit: Int): HybridSearchRoute = {
    var columnName: Option[String] = None
    var query: Option[String] = None
    var limit: Option[Int] = None
    var weight: Option[Float] = None
    var options = Map.empty[String, String]

    children.grouped(2).foreach {
      case Seq(keyExpr, valueExpr) =>
        VectorSearchQuery(Seq.empty).extractString(keyExpr) match {
          case "column" =>
            columnName = Some(VectorSearchQuery(Seq.empty).extractString(valueExpr))
          case "query" =>
            query = Some(VectorSearchQuery(Seq.empty).extractString(valueExpr))
          case "limit" =>
            limit = Some(parsePositiveLimit(valueExpr.eval()))
          case "weight" =>
            weight = Some(parsePositiveFloat(valueExpr.eval(), "weight"))
          case "options" =>
            options = VectorSearchQuery(Seq.empty).extractOptions(valueExpr)
          case key =>
            throw new IllegalArgumentException(
              s"Unsupported full-text route field '$key'. " +
                "Supported fields are column, query, limit, weight, and options.")
        }
      case other =>
        throw new RuntimeException(s"Invalid route config entries: $other")
    }

    val routeColumn =
      columnName.getOrElse(
        throw new IllegalArgumentException("Full-text route must define column."))
    HybridSearchRoute.fullText(
      routeColumn,
      query.getOrElse(throw new IllegalArgumentException("Full-text route must define query.")),
      limit.getOrElse(defaultLimit),
      weight.getOrElse(1.0f),
      options.asJava
    )
  }

  private def parsePositiveFloat(value: Any, name: String): Float = {
    val parsed = value match {
      case f: Float => f
      case d: Double => d.toFloat
      case i: Int => i.toFloat
      case l: Long => l.toFloat
      case s: String => s.toFloat
      case u: UTF8String => u.toString.toFloat
      case other => throw new RuntimeException(s"Invalid $name type: ${other.getClass.getName}")
    }
    if (!java.lang.Float.isFinite(parsed) || parsed <= 0) {
      if (name == "weight") {
        throw new IllegalArgumentException(s"Weight must be finite and positive, got: $parsed")
      }
      throw new IllegalArgumentException(s"$name must be finite and positive, but got: $parsed")
    }
    parsed
  }

}

case class VectorRangeSearch(
    innerTable: InnerTable,
    columnName: String,
    queryVectorExpr: Expression,
    distanceRange: VectorDistanceRange,
    options: Map[String, String],
    output: Seq[Attribute])
  extends LeafNode
  with MultiInstanceRelation {

  override def computeStats(): Statistics =
    Statistics(sizeInBytes = BigInt(conf.defaultSizeInBytes))

  override def newInstance(): LogicalPlan = copy(output = output.map(_.newInstance()))
}

case class DynamicVectorSearchRelation(
    innerTable: InnerTable,
    columnName: String,
    queryVectorExpr: Expression,
    limit: Int,
    options: Map[String, String],
    relationOutput: Seq[Attribute],
    distanceRange: Option[VectorDistanceRange] = None)
  extends LeafNode {

  private lazy val outputWithMetaFields: Seq[Attribute] =
    relationOutput ++
      PaimonMetadataColumn.VECTOR_SEARCH_META_COLUMNS.map(_.toAttribute)

  override def output: Seq[Attribute] = outputWithMetaFields
}

case class LateralVectorSearch(
    left: LogicalPlan,
    innerTable: InnerTable,
    columnName: String,
    queryVectorExpr: Expression,
    limit: Int,
    options: Map[String, String],
    vectorSearchOutput: Seq[Attribute],
    projectList: Seq[Expression],
    projectOutput: Seq[Attribute],
    searchFilters: Seq[Expression] = Nil,
    distanceRange: Option[VectorDistanceRange] = None,
    rangePredicates: Seq[Predicate] = Nil)
  extends UnaryNode {

  override def child: LogicalPlan = left

  override def output: Seq[Attribute] = left.output ++ projectOutput

  lazy val searchFilterOutputSet: AttributeSet = {
    val tableOutputSet = AttributeSet(
      vectorSearchOutput.filterNot(_.name == PaimonMetadataColumn.SEARCH_SCORE_COLUMN))
    AttributeSet(projectList.zip(projectOutput).collect {
      case (expr, attr) if isSearchFilterAttribute(expr, tableOutputSet) =>
        attr
    })
  }

  private def isSearchFilterAttribute(
      expression: Expression,
      tableOutputSet: AttributeSet): Boolean = {
    expression match {
      case Alias(attr: Attribute, _) => tableOutputSet.contains(attr)
      case attr: Attribute => tableOutputSet.contains(attr)
      case _ => false
    }
  }

  override lazy val producedAttributes: AttributeSet = {
    AttributeSet(vectorSearchOutput ++ output.filterNot(attr => inputSet.contains(attr)))
  }

  override lazy val references: AttributeSet = {
    AttributeSet.fromAttributeSets(expressions.map(_.references)) -- producedAttributes
  }

  override protected def withNewChildInternal(newChild: LogicalPlan): LogicalPlan = {
    copy(left = newChild)
  }
}

/**
 * Plan for the [[FULL_TEXT_SEARCH]] table-valued function.
 *
 * Usage: full_text_search(table_name, column, query, limit)
 *   - table_name: the Paimon table to search
 *   - column: the text column to search
 *   - query: the full-text query string
 *   - limit: the number of top results to return
 *
 * Example: SELECT * FROM full_text_search('T', 'content', '{"match":{"query":"hello"}}', 10)
 */
case class FullTextSearchQuery(override val args: Seq[Expression])
  extends PaimonTableValueFunction(FULL_TEXT_SEARCH) {

  override def parseArgs(args: Seq[Expression]): Map[String, String] = {
    // This method is not used for FullTextSearchQuery as we handle it specially
    Map.empty
  }

  def createFullTextSearch(
      innerTable: InnerTable,
      argsWithoutTable: Seq[Expression]): FullTextSearch = {
    if (argsWithoutTable.size != 3) {
      throw new RuntimeException(
        s"$FULL_TEXT_SEARCH needs three parameters after table_name: " +
          s"column, query, limit. " +
          s"Got ${argsWithoutTable.size} parameters after table_name."
      )
    }
    val column = argsWithoutTable.head.eval().toString
    if (!innerTable.rowType().containsField(column)) {
      throw new RuntimeException(
        s"Column $column does not exist in table ${innerTable.name()}"
      )
    }
    val query = argsWithoutTable(1).eval().toString
    val limit = parsePositiveLimit(argsWithoutTable(2).eval())
    new FullTextSearch(column, query, limit)
  }
}
