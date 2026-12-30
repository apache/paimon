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

package org.apache.spark.sql.paimon.shims

import org.apache.paimon.Snapshot
import org.apache.paimon.data.variant.{GenericVariant, Variant}
import org.apache.paimon.predicate.Predicate
import org.apache.paimon.spark.catalyst.analysis.Spark4ResolutionRules
import org.apache.paimon.spark.catalyst.parser.extensions.PaimonSpark4SqlExtensionsParser
import org.apache.paimon.spark.data.{Spark4ArrayData, Spark4InternalRow, Spark4InternalRowWithBlob, SparkArrayData, SparkInternalRow}
import org.apache.paimon.spark.format.FormatTableBatchWrite
import org.apache.paimon.spark.rowops.PaimonCopyOnWriteScan
import org.apache.paimon.spark.write.{PaimonBatchWrite, PaimonDeltaBatchWrite}
import org.apache.paimon.table.{FileStoreTable, FormatTable}
import org.apache.paimon.types.{DataType, RowType}

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.{SparkSession, SparkSessionExtensions}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.analysis.{CTESubstitution, NoSuchTableException}
import org.apache.spark.sql.catalyst.expressions.{And, Attribute, AttributeReference, Expression, GreaterThanOrEqual, InheritAnalysisRules, LessThanOrEqual, Literal, MetadataAttribute, RuntimeReplaceable}
import org.apache.spark.sql.catalyst.expressions.aggregate.AggregateExpression
import org.apache.spark.sql.catalyst.parser.ParserInterface
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, Assignment, ColumnDefinition, CTERelationRef, InsertAction, LogicalPlan, MergeAction, MergeIntoTable, MergeRows, SubqueryAlias, TableSpec, UnresolvedWith, UpdateAction}
import org.apache.spark.sql.catalyst.plans.logical.MergeRows.{Copy, Insert, Keep, Update}
import org.apache.spark.sql.catalyst.plans.physical.{ClusteredDistribution, Distribution}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.util.{ArrayData, GeneratedColumn, IdentityColumn, ResolveDefaultColumns, ResolveTableConstraints, STUtils}
import org.apache.spark.sql.connector.catalog.{CatalogPlugin, CatalogV2Util, Column, Identifier, StagingTableCatalog, Table, TableCatalog}
import org.apache.spark.sql.connector.expressions.{Expression => V2Expression, Transform}
import org.apache.spark.sql.connector.read.Scan
import org.apache.spark.sql.connector.write.BatchWrite
import org.apache.spark.sql.execution.{SparkFormatTable, SparkPlan}
import org.apache.spark.sql.execution.datasources.{PartitioningAwareFileIndex, PartitionSpec}
import org.apache.spark.sql.execution.datasources.v2.{AtomicReplaceTableAsSelectExec, AtomicReplaceTableExec, ReplaceTableAsSelectExec, ReplaceTableExec}
import org.apache.spark.sql.execution.datasources.v2.{DataSourceV2Relation, DataSourceV2ScanRelation}
import org.apache.spark.sql.execution.streaming.runtime.MetadataLogFileIndex
import org.apache.spark.sql.execution.streaming.sinks.FileStreamSink
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{DataTypes, Geography, GeographyType, Geometry, GeometryType, StructType, VariantType}
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.apache.spark.unsafe.types.VariantVal

import java.util.{Map => JMap}

class Spark4Shim extends SparkShim {

  override def injectSpatialFunctions(extensions: SparkSessionExtensions): Unit =
    SpatialIntersects.register(extensions)

  override def spatialCandidate(
      predicate: V2Expression,
      rowType: RowType,
      ranked: Boolean): Option[Predicate] =
    SpatialIntersects.candidate(predicate, rowType, ranked)

  override def classicApi: ClassicApi = new Classic4Api

  override def createSparkParser(delegate: ParserInterface): ParserInterface = {
    new PaimonSpark4SqlExtensionsParser(delegate)
  }

  override def createCustomResolution(spark: SparkSession): Rule[LogicalPlan] = {
    Spark4ResolutionRules(spark)
  }

  override def resolveUpdateMetadata(assignments: Seq[Assignment]): Seq[Assignment] = {
    assignments.map {
      case a @ Assignment(attr: Attribute, _)
          if MetadataAttribute.isValid(attr.metadata) &&
            !MetadataAttribute.isPreservedOnUpdate(attr) =>
        a.copy(value = Literal(null, attr.dataType))
      case a => a
    }
  }

  override def createSparkInternalRow(rowType: RowType): SparkInternalRow = {
    new Spark4InternalRow(rowType)
  }

  override def createSparkInternalRowWithBlob(
      rowType: RowType,
      blobFields: Set[Int],
      blobAsDescriptor: Boolean): SparkInternalRow = {
    new Spark4InternalRowWithBlob(rowType, blobFields, blobAsDescriptor)
  }

  override def createSparkArrayData(elementType: DataType): SparkArrayData = {
    new Spark4ArrayData(elementType)
  }

  override def createTable(
      tableCatalog: TableCatalog,
      ident: Identifier,
      schema: StructType,
      partitions: Array[Transform],
      properties: JMap[String, String]): Table = {
    val columns = CatalogV2Util.structTypeToV2Columns(schema)
    tableCatalog.createTable(ident, columns, partitions, properties)
  }

  override def createReplaceTableAsSelectExec(
      catalog: TableCatalog,
      ident: Identifier,
      partitioning: Seq[Transform],
      query: LogicalPlan,
      tableSpec: TableSpec,
      writeOptions: Map[String, String],
      orCreate: Boolean): SparkPlan = {
    ReplaceTableAsSelectExec(
      catalog,
      ident,
      partitioning,
      query,
      tableSpec,
      writeOptions,
      orCreate = orCreate,
      invalidateCache)
  }

  override def createAtomicReplaceTableAsSelectExec(
      catalog: StagingTableCatalog,
      ident: Identifier,
      partitioning: Seq[Transform],
      query: LogicalPlan,
      tableSpec: TableSpec,
      writeOptions: Map[String, String],
      orCreate: Boolean): SparkPlan = {
    AtomicReplaceTableAsSelectExec(
      catalog,
      ident,
      partitioning,
      query,
      tableSpec,
      writeOptions,
      orCreate = orCreate,
      invalidateCache)
  }

  override def createReplaceTableExec(
      catalog: TableCatalog,
      ident: Identifier,
      columns: Array[Column],
      partitioning: Seq[Transform],
      tableSpec: TableSpec,
      orCreate: Boolean): SparkPlan = {
    ReplaceTableExec(
      catalog,
      ident,
      columns,
      partitioning,
      tableSpec,
      orCreate = orCreate,
      invalidateCache)
  }

  override def createAtomicReplaceTableExec(
      catalog: StagingTableCatalog,
      ident: Identifier,
      columns: Array[Column],
      partitioning: Seq[Transform],
      tableSpec: TableSpec,
      orCreate: Boolean): SparkPlan = {
    AtomicReplaceTableExec(
      catalog,
      ident,
      columns,
      partitioning,
      tableSpec,
      orCreate = orCreate,
      invalidateCache)
  }

  override def toReplaceTableColumns(
      tableSchema: StructType,
      schemaOrColumns: Any,
      catalog: TableCatalog,
      ident: Identifier): Array[Column] = {
    val statementType = "REPLACE TABLE"
    val columns = schemaOrColumns.asInstanceOf[Seq[ColumnDefinition]]
    ResolveDefaultColumns.validateCatalogForDefaultValue(columns, catalog, ident)
    validateGeneratedColumns(tableSchema, columns, catalog, ident, statementType)
    IdentityColumn.validateIdentityColumn(tableSchema, catalog, ident)
    columns.map(_.toV2Column(statementType)).toArray
  }

  override def validateTableConstraints(
      tableSpec: TableSpec,
      catalog: TableCatalog,
      ident: Identifier): Unit = {
    ResolveTableConstraints.validateCatalogForTableConstraint(tableSpec.constraints, catalog, ident)
  }

  override def copyTableSpec(
      tableSpec: TableSpec,
      additionalProperties: Map[String, String],
      location: Option[String]): TableSpec = {
    tableSpec.copy(properties = tableSpec.properties ++ additionalProperties, location = location)
  }

  // Spark 4.3 keeps only the catalog check here and verifies generation expressions in
  // CheckAnalysis.
  private def validateGeneratedColumns(
      tableSchema: StructType,
      columns: Seq[ColumnDefinition],
      catalog: TableCatalog,
      ident: Identifier,
      statementType: String): Unit = {
    val methods = GeneratedColumn.getClass.getMethods
    val (method, args) = methods.find(_.getName == "validateGeneratedColumns") match {
      case Some(m) => (m, Seq(tableSchema, catalog, ident, statementType))
      case None =>
        val m = methods
          .find(_.getName == "validateCatalogForGeneratedColumn")
          .getOrElse(throw new IllegalStateException("No generated column validation in Spark"))
        (m, Seq(columns, catalog, ident))
    }
    try { method.invoke(GeneratedColumn, args: _*) }
    catch { case e: java.lang.reflect.InvocationTargetException => throw e.getCause }
  }

  private def invalidateCache(tableCatalog: TableCatalog, ident: Identifier): Unit = {
    val spark = SparkSession.active
    try {
      val table = tableCatalog.loadTable(ident)
      val v2Relation = DataSourceV2Relation.create(table, Some(tableCatalog), Some(ident))
      classicApi.uncacheQuery(spark, v2Relation, cascade = true)
    } catch {
      case _: NoSuchTableException =>
    }
    tableCatalog.invalidateTable(ident)
  }

  override def createPaimonBatchWrite(
      table: FileStoreTable,
      writeSchema: StructType,
      dataSchema: StructType,
      overwritePartitions: Option[Map[String, String]],
      copyOnWriteScan: Option[PaimonCopyOnWriteScan],
      operationType: Option[Snapshot.Operation]): BatchWrite =
    new PaimonBatchWrite(
      table,
      writeSchema,
      dataSchema,
      overwritePartitions,
      copyOnWriteScan,
      operationType)

  override def createPaimonDeltaBatchWrite(
      table: FileStoreTable,
      rowSchema: StructType,
      rowIdSchema: StructType,
      operationType: Snapshot.Operation,
      readSnapshotId: Option[Long]): BatchWrite =
    new PaimonDeltaBatchWrite(table, rowSchema, rowIdSchema, operationType, readSnapshotId)

  override def createFormatTableBatchWrite(
      table: FormatTable,
      overwritePartitions: Option[Map[String, String]],
      writeSchema: StructType): BatchWrite =
    new FormatTableBatchWrite(table, overwritePartitions, writeSchema)

  override def createCTERelationRef(
      cteId: Long,
      resolved: Boolean,
      output: Seq[Attribute],
      isStreaming: Boolean): CTERelationRef = {
    CTERelationRef(cteId, resolved, output.toSeq, isStreaming)
  }

  override def createClusteredDistribution(
      expressions: Seq[Expression],
      numPartitions: Int): Distribution =
    ClusteredDistribution(
      expressions,
      requireAllClusterKeys = false,
      requiredNumPartitions = Some(numPartitions))

  override def supportsHashAggregate(
      aggregateBufferAttributes: Seq[Attribute],
      groupingExpression: Seq[Expression]): Boolean = {
    Aggregate.supportsHashAggregate(aggregateBufferAttributes.toSeq, groupingExpression.toSeq)
  }

  override def supportsObjectHashAggregate(
      aggregateExpressions: Seq[AggregateExpression],
      groupByExpressions: Seq[Expression]): Boolean =
    Aggregate.supportsObjectHashAggregate(aggregateExpressions.toSeq, groupByExpressions.toSeq)

  override def createMergeIntoTable(
      targetTable: LogicalPlan,
      sourceTable: LogicalPlan,
      mergeCondition: Expression,
      matchedActions: Seq[MergeAction],
      notMatchedActions: Seq[MergeAction],
      notMatchedBySourceActions: Seq[MergeAction],
      withSchemaEvolution: Boolean): MergeIntoTable = {
    MergeIntoTable(
      targetTable,
      sourceTable,
      mergeCondition,
      matchedActions,
      notMatchedActions,
      notMatchedBySourceActions,
      withSchemaEvolution)
  }

  override def notMatchedBySourceActions(merge: MergeIntoTable): Seq[MergeAction] =
    merge.notMatchedBySourceActions

  override def createUpdateAction(
      condition: Option[Expression],
      assignments: Seq[Assignment]): UpdateAction =
    UpdateAction(condition, assignments)

  override def createInsertAction(
      condition: Option[Expression],
      assignments: Seq[Assignment]): InsertAction =
    InsertAction(condition, assignments)

  override def copyDataSourceV2Relation(
      relation: DataSourceV2Relation,
      table: Table,
      output: Seq[AttributeReference]): DataSourceV2Relation = {
    relation.copy(table = table, output = output)
  }

  override def copyDataSourceV2Relation(
      relation: DataSourceV2Relation,
      catalog: CatalogPlugin,
      identifier: Identifier): DataSourceV2Relation = {
    relation.copy(catalog = Some(catalog), identifier = Some(identifier))
  }

  override def createDataSourceV2Relation(
      table: Table,
      catalog: Option[CatalogPlugin],
      identifier: Option[Identifier],
      options: CaseInsensitiveStringMap): DataSourceV2Relation =
    DataSourceV2Relation.create(table, catalog, identifier, options)

  override def createDataSourceV2ScanRelation(
      relation: DataSourceV2ScanRelation,
      scan: Scan,
      output: Seq[AttributeReference]): DataSourceV2ScanRelation = {
    DataSourceV2ScanRelation(relation.relation, scan, output, None, None)
  }

  override def createClusteredDistribution(
      expressions: Seq[Expression],
      requiredNumPartitions: Option[Int]): Distribution = {
    ClusteredDistribution(expressions, requiredNumPartitions = requiredNumPartitions)
  }

  override def expandBetweenForPruning(
      expr: Expression,
      canPrune: (Expression, Expression, Expression) => Boolean): Expression = expr match {
    // Spark 4 keeps BETWEEN until optimization, after this pruning rule has run.
    case between: RuntimeReplaceable with InheritAnalysisRules if between.prettyName == "between" =>
      between.replacement match {
        // With inlining enabled, Spark has already analyzed both comparisons and
        // may have padded their literals. Keep those bounds for pruning.
        case range: And => range
        case _ =>
          between.parameters match {
            case Seq(column, lower, upper) if canPrune(column, lower, upper) =>
              And(GreaterThanOrEqual(column, lower), LessThanOrEqual(column, upper))
            case _ => between
          }
      }
    case other => other
  }

  override def earlyBatchRules(): Seq[Rule[LogicalPlan]] = Seq(CTESubstitution)

  override def mergeRowsKeepCopy(condition: Expression, output: Seq[Expression]): AnyRef =
    Keep(Copy, condition, output)

  override def mergeRowsKeepUpdate(condition: Expression, output: Seq[Expression]): AnyRef =
    Keep(Update, condition, output)

  override def mergeRowsKeepInsert(condition: Expression, output: Seq[Expression]): AnyRef =
    Keep(Insert, condition, output)

  override def transformUnresolvedWithCteRelations(
      u: UnresolvedWith,
      transform: SubqueryAlias => SubqueryAlias): UnresolvedWith = {
    u.copy(cteRelations = u.cteRelations.map {
      case (name, alias, depth) => (name, transform(alias), depth)
    })
  }

  override def hasFileStreamSinkMetadata(
      paths: Seq[String],
      hadoopConf: Configuration,
      sqlConf: SQLConf): Boolean = {
    FileStreamSink.hasMetadata(paths, hadoopConf, sqlConf)
  }

  override def createPartitionedMetadataLogFileIndex(
      sparkSession: SparkSession,
      path: Path,
      parameters: Map[String, String],
      userSpecifiedSchema: Option[StructType],
      partitionSchema: StructType): PartitioningAwareFileIndex = {
    new Spark4Shim.PartitionedMetadataLogFileIndex(
      sparkSession,
      path,
      parameters,
      userSpecifiedSchema,
      partitionSchema)
  }

  override def toPaimonVariant(o: Object): Variant = {
    val v = o.asInstanceOf[VariantVal]
    new GenericVariant(v.getValue, v.getMetadata)
  }

  override def toPaimonVariant(row: InternalRow, pos: Int): Variant = {
    val v = row.getVariant(pos)
    new GenericVariant(v.getValue, v.getMetadata)
  }

  override def toPaimonVariant(array: ArrayData, pos: Int): Variant = {
    val v = array.getVariant(pos)
    new GenericVariant(v.getValue, v.getMetadata)
  }

  override def toSparkVariant(variant: Variant): Object =
    new VariantVal(variant.value(), variant.metadata())

  override def isSparkVariantType(dataType: org.apache.spark.sql.types.DataType): Boolean =
    dataType.isInstanceOf[VariantType]

  override def SparkVariantType(): org.apache.spark.sql.types.DataType = DataTypes.VariantType

  override def toPaimonGeometry(o: Object): Array[Byte] =
    o.asInstanceOf[Geometry].getBytes

  override def toPaimonGeometry(row: InternalRow, pos: Int): Array[Byte] =
    readSpatial(row, pos, geography = false)

  override def toPaimonGeometry(array: ArrayData, pos: Int): Array[Byte] =
    readSpatial(array, pos, geography = false)

  override def toPaimonGeography(o: Object): Array[Byte] =
    o.asInstanceOf[Geography].getBytes

  override def toPaimonGeography(row: InternalRow, pos: Int): Array[Byte] =
    readSpatial(row, pos, geography = true)

  override def toPaimonGeography(array: ArrayData, pos: Int): Array[Byte] =
    readSpatial(array, pos, geography = true)

  private def readSpatial(value: AnyRef, pos: Int, geography: Boolean): Array[Byte] = {
    val modern = org.apache.spark.SPARK_VERSION >= "4.2"
    val getter = if (modern) "getBinaryView" else if (geography) "getGeography" else "getGeometry"
    val raw = value.getClass
      .getMethod(getter, java.lang.Integer.TYPE)
      .invoke(value, java.lang.Integer.valueOf(pos))
    val name = if (!modern) "stAsBinary" else if (geography) "stGeogAsBinary" else "stGeomAsBinary"
    val method = Class
      .forName("org.apache.spark.sql.catalyst.util.STUtils")
      .getMethods
      .find(
        m =>
          m.getName == name && m.getParameterTypes.length == 1 &&
            m.getParameterTypes.head.isInstance(raw))
      .get
    method.invoke(null, raw).asInstanceOf[Array[Byte]]
  }

  override def toSparkGeometry(wkb: Array[Byte], crs: String): Object = {
    val geometryType = sparkGeometryType(crs)
    STUtils.stGeomFromWKB(wkb, geometryType.srid)
  }

  override def toSparkGeography(wkb: Array[Byte], crs: String, algorithm: String): Object = {
    val geographyType = sparkGeographyType(crs, algorithm)
    val name =
      if (org.apache.spark.SPARK_VERSION >= "4.2") "stGeogSetSrid" else "stSetSrid"
    val raw = STUtils.stGeogFromWKB(wkb)
    val method = Class
      .forName("org.apache.spark.sql.catalyst.util.STUtils")
      .getMethods
      .find(
        m =>
          m.getName == name && m.getParameterTypes.length == 2 &&
            m.getParameterTypes.head.isInstance(raw))
      .get
    method.invoke(null, raw, java.lang.Integer.valueOf(geographyType.srid))
  }

  override def isSparkGeometryType(dataType: org.apache.spark.sql.types.DataType): Boolean =
    dataType.isInstanceOf[GeometryType]

  override def isSparkGeographyType(dataType: org.apache.spark.sql.types.DataType): Boolean =
    dataType.isInstanceOf[GeographyType]

  override def SparkGeometryType(crs: String): org.apache.spark.sql.types.DataType =
    sparkGeometryType(crs)

  override def SparkGeographyType(
      crs: String,
      algorithm: String): org.apache.spark.sql.types.DataType = sparkGeographyType(crs, algorithm)

  override def sparkGeometryCrs(dataType: org.apache.spark.sql.types.DataType): String = {
    val geometryType = dataType.asInstanceOf[GeometryType]
    require(!geometryType.isMixedSrid, "Paimon does not support mixed-SRID geometry values")
    geometryType.crs
  }

  override def sparkGeographyCrs(dataType: org.apache.spark.sql.types.DataType): String = {
    val geographyType = dataType.asInstanceOf[GeographyType]
    require(!geographyType.isMixedSrid, "Paimon does not support mixed-SRID geography values")
    geographyType.crs
  }

  override def sparkGeographyAlgorithm(dataType: org.apache.spark.sql.types.DataType): String =
    dataType.asInstanceOf[GeographyType].algorithm.toString

  private def sparkGeometryType(crs: String): GeometryType = {
    val geometryType = GeometryType(crs)
    require(!geometryType.isMixedSrid, "Paimon does not support mixed-SRID geometry values")
    geometryType
  }

  private def sparkGeographyType(crs: String, algorithm: String): GeographyType = {
    val geographyType = GeographyType(crs, algorithm)
    require(!geographyType.isMixedSrid, "Paimon does not support mixed-SRID geography values")
    geographyType
  }

  // SQL UDFs (CREATE FUNCTION ... RETURN ...).
  override def rewritePaimonSQLFunctionCommands(spark: SparkSession): Rule[LogicalPlan] =
    org.apache.spark.sql.catalyst.parser.extensions.RewritePaimonSQLFunctionCommands(spark)

  override def resolvePaimonSQLFunction(
      funcIdent: org.apache.spark.sql.catalyst.FunctionIdentifier,
      function: org.apache.paimon.function.Function,
      arguments: Seq[Expression],
      parser: org.apache.spark.sql.catalyst.parser.ParserInterface): Expression =
    org.apache.paimon.spark.catalog.functions.SQLFunctionConverter
      .toSQLFunctionExpression(funcIdent, function, arguments, parser)
}

object Spark4Shim {

  /** Paimon's partition-aware wrapper over Spark's `MetadataLogFileIndex`. */
  private[shims] class PartitionedMetadataLogFileIndex(
      sparkSession: SparkSession,
      path: Path,
      parameters: Map[String, String],
      userSpecifiedSchema: Option[StructType],
      override val partitionSchema: StructType)
    extends MetadataLogFileIndex(sparkSession, path, parameters, userSpecifiedSchema) {

    override def partitionSpec(): PartitionSpec = {
      SparkFormatTable.alignPartitionSpec(super.partitionSpec(), partitionSchema)
    }
  }
}
