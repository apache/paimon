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
import org.apache.paimon.data.variant.Variant
import org.apache.paimon.function.{Function => PaimonFunction}
import org.apache.paimon.predicate.Predicate
import org.apache.paimon.spark.data.{SparkArrayData, SparkInternalRow}
import org.apache.paimon.spark.rowops.PaimonCopyOnWriteScan
import org.apache.paimon.table.{FileStoreTable, FormatTable}
import org.apache.paimon.types.{DataType, RowType}

import org.apache.spark.sql.{SparkSession, SparkSessionExtensions}
import org.apache.spark.sql.catalyst.FunctionIdentifier
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.analysis.ResolvedNamespace
import org.apache.spark.sql.catalyst.expressions.{Attribute, AttributeReference, Expression}
import org.apache.spark.sql.catalyst.expressions.aggregate.AggregateExpression
import org.apache.spark.sql.catalyst.parser.ParserInterface
import org.apache.spark.sql.catalyst.plans.logical.{Assignment, CreateNamespace, CTERelationRef, InsertAction, LogicalPlan, MergeAction, MergeIntoTable, SubqueryAlias, TableSpec, UnresolvedWith, UpdateAction}
import org.apache.spark.sql.catalyst.plans.physical.Distribution
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.util.ArrayData
import org.apache.spark.sql.connector.catalog.{CatalogPlugin, Column, Identifier, StagingTableCatalog, Table, TableCatalog}
import org.apache.spark.sql.connector.expressions.{Expression => V2Expression, Transform}
import org.apache.spark.sql.connector.read.Scan
import org.apache.spark.sql.connector.write.BatchWrite
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.execution.datasources.v2.{DataSourceV2Relation, DataSourceV2ScanRelation}
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.util.CaseInsensitiveStringMap

import java.util.{Map => JMap}

/**
 * A spark shim trait. It declares methods which have incompatible implementations between Spark 3
 * and Spark 4. The specific SparkShim implementation will be loaded through Service Provider
 * Interface.
 */
trait SparkShim {

  def classicApi: ClassicApi

  def injectSpatialFunctions(extensions: SparkSessionExtensions): Unit = {}

  def spatialCandidate(
      predicate: V2Expression,
      rowType: RowType,
      ranked: Boolean): Option[Predicate] = None

  def createSparkParser(delegate: ParserInterface): ParserInterface

  def createCustomResolution(spark: SparkSession): Rule[LogicalPlan]

  // Spark 3.2 stores (catalog, namespace, ...) directly. Spark 3.3+ stores the
  // resolved namespace as the first argument. Calling CreateNamespace.name
  // would fail to link on 3.2, even for non-Paimon catalogs.
  def createNamespaceTarget(command: CreateNamespace): Option[(CatalogPlugin, Seq[String])] = {
    command.productElement(0) match {
      case ns: ResolvedNamespace => Some((ns.catalog, ns.namespace))
      case catalog: CatalogPlugin =>
        Some((catalog, command.productElement(1).asInstanceOf[Seq[String]]))
      case _ => None
    }
  }

  // Spark 4 can invalidate metadata values when a row is updated. Spark 3 preserves them.
  def resolveUpdateMetadata(assignments: Seq[Assignment]): Seq[Assignment] = assignments

  def createSparkInternalRow(rowType: RowType): SparkInternalRow

  def createSparkInternalRowWithBlob(
      rowType: RowType,
      blobFields: Set[Int],
      blobAsDescriptor: Boolean): SparkInternalRow

  def createSparkArrayData(elementType: DataType): SparkArrayData

  def createTable(
      tableCatalog: TableCatalog,
      ident: Identifier,
      schema: StructType,
      partitions: Array[Transform],
      properties: JMap[String, String]): Table

  def createReplaceTableAsSelectExec(
      catalog: TableCatalog,
      ident: Identifier,
      partitioning: Seq[Transform],
      query: LogicalPlan,
      tableSpec: TableSpec,
      writeOptions: Map[String, String],
      orCreate: Boolean): SparkPlan

  def createAtomicReplaceTableAsSelectExec(
      catalog: StagingTableCatalog,
      ident: Identifier,
      partitioning: Seq[Transform],
      query: LogicalPlan,
      tableSpec: TableSpec,
      writeOptions: Map[String, String],
      orCreate: Boolean): SparkPlan

  def createReplaceTableExec(
      catalog: TableCatalog,
      ident: Identifier,
      columns: Array[Column],
      partitioning: Seq[Transform],
      tableSpec: TableSpec,
      orCreate: Boolean): SparkPlan

  def createAtomicReplaceTableExec(
      catalog: StagingTableCatalog,
      ident: Identifier,
      columns: Array[Column],
      partitioning: Seq[Transform],
      tableSpec: TableSpec,
      orCreate: Boolean): SparkPlan

  def toReplaceTableColumns(
      tableSchema: StructType,
      schemaOrColumns: Any,
      catalog: TableCatalog,
      ident: Identifier): Array[Column]

  // Spark 4.1 added table constraints. Earlier versions have none to validate.
  def validateTableConstraints(
      tableSpec: TableSpec,
      catalog: TableCatalog,
      ident: Identifier): Unit = {}

  def copyTableSpec(
      tableSpec: TableSpec,
      additionalProperties: Map[String, String],
      location: Option[String]): TableSpec

  /**
   * Constructs a `BatchWrite` for Paimon's V2 write path. The implementation lives in each
   * per-version shim module so the `extends BatchWrite` mixin is compiled against the right Spark
   * minor version: Spark 4.1 added a default method `BatchWrite.commit(.., WriteSummary)` whose
   * inherited signature triggers `ClassNotFoundException: WriteSummary` lazy-linking on Spark 4.0
   * runtimes when the class is loaded for task serialization.
   */
  def createPaimonBatchWrite(
      table: FileStoreTable,
      writeSchema: StructType,
      dataSchema: StructType,
      overwritePartitions: Option[Map[String, String]],
      copyOnWriteScan: Option[PaimonCopyOnWriteScan],
      operationType: Option[Snapshot.Operation]): BatchWrite

  /**
   * Same `BatchWrite` mixin problem as [[createPaimonBatchWrite]], but for the delta write of
   * deletion-vector append tables. Declared to return `BatchWrite` instead of `DeltaBatchWrite` so
   * that loading the shim class on Spark runtimes without the delta write API never links against
   * it; the caller (only loaded behind the Spark 3.5+ delta gate) casts to `DeltaBatchWrite`.
   */
  def createPaimonDeltaBatchWrite(
      table: FileStoreTable,
      rowSchema: StructType,
      rowIdSchema: StructType,
      operationType: Snapshot.Operation,
      readSnapshotId: Option[Long]): BatchWrite

  /** Same `BatchWrite` mixin problem as [[createPaimonBatchWrite]], but for `FormatTable` writes. */
  def createFormatTableBatchWrite(
      table: FormatTable,
      overwritePartitions: Option[Map[String, String]],
      writeSchema: StructType): BatchWrite

  def createCTERelationRef(
      cteId: Long,
      resolved: Boolean,
      output: Seq[Attribute],
      isStreaming: Boolean): CTERelationRef

  def createClusteredDistribution(expressions: Seq[Expression], numPartitions: Int): Distribution

  def supportsHashAggregate(
      aggregateBufferAttributes: Seq[Attribute],
      groupingExpression: Seq[Expression]): Boolean

  def supportsObjectHashAggregate(
      aggregateExpressions: Seq[AggregateExpression],
      groupByExpressions: Seq[Expression]): Boolean

  def createMergeIntoTable(
      targetTable: LogicalPlan,
      sourceTable: LogicalPlan,
      mergeCondition: Expression,
      matchedActions: Seq[MergeAction],
      notMatchedActions: Seq[MergeAction],
      notMatchedBySourceActions: Seq[MergeAction],
      withSchemaEvolution: Boolean): MergeIntoTable

  // Spark 3.4 added `notMatchedBySourceActions` to `MergeIntoTable`. On 3.2/3.3 the field doesn't
  // exist on the AST, so this returns `Seq.empty`. Lets `paimon-spark-common` (which compiles
  // against 3.5/4.1) reference NMBS via a single accessor that works on all minor versions.
  def notMatchedBySourceActions(merge: MergeIntoTable): Seq[MergeAction]

  // Per-version shim: Spark 4.1 added a 3rd `fromStar: Boolean = false` field. A 2-arg call site
  // compiled against 4.1 emits an `apply$default$3()` lookup absent on 4.0. Paimon tracks star
  // intent via [[PaimonMergeActionTags]], so `fromStar` stays unused here.
  def createUpdateAction(condition: Option[Expression], assignments: Seq[Assignment]): UpdateAction

  def createInsertAction(condition: Option[Expression], assignments: Seq[Assignment]): InsertAction

  def copyDataSourceV2Relation(
      relation: DataSourceV2Relation,
      table: Table,
      output: Seq[AttributeReference]): DataSourceV2Relation

  def copyDataSourceV2Relation(
      relation: DataSourceV2Relation,
      catalog: CatalogPlugin,
      identifier: Identifier): DataSourceV2Relation

  // Per-version shim: Spark 4.1 added a 5th `timeTravelSpec` parameter with a default. A 4-arg call
  // site compiled against 4.1 emits a `create$default$5()` lookup absent on 4.0.
  def createDataSourceV2Relation(
      table: Table,
      catalog: Option[CatalogPlugin],
      identifier: Option[Identifier],
      options: CaseInsensitiveStringMap): DataSourceV2Relation

  /** Creates an internal scan relation whose constructor changed across Spark minor versions. */
  def createDataSourceV2ScanRelation(
      relation: DataSourceV2ScanRelation,
      scan: Scan,
      output: Seq[AttributeReference]): DataSourceV2ScanRelation

  /** Optimizer rule that propagates V2 column statistics on Spark versions before 3.4. */
  def columnStatsOptimizerRule(): Option[Rule[LogicalPlan]] = None

  /** Creates a clustered distribution whose constructor changed in Spark 3.3. */
  def createClusteredDistribution(
      expressions: Seq[Expression],
      requiredNumPartitions: Option[Int]): Distribution

  /**
   * Returns the list of "early" substitution rules Paimon needs to apply on a parsed view plan.
   * Spark 3.x exposes both `CTESubstitution` and `SubstituteUnresolvedOrdinals`, but 4.1 removed
   * `SubstituteUnresolvedOrdinals` (its work is handled by the new resolver framework), so the
   * concrete shim chooses the appropriate set for the active Spark version.
   */
  def earlyBatchRules(): Seq[Rule[LogicalPlan]]

  // Build a `MergeRows.Keep` instruction for Paimon's merge rewrites. Spark 4.1 added a leading
  // `Context` parameter; Spark < 3.4 does not have `MergeRows` at all. Returning `AnyRef` here
  // keeps the trait signature free of `MergeRows` so Spark3Shim can link on Spark 3.2 / 3.3.
  def mergeRowsKeepCopy(condition: Expression, output: Seq[Expression]): AnyRef

  def mergeRowsKeepUpdate(condition: Expression, output: Seq[Expression]): AnyRef

  def mergeRowsKeepInsert(condition: Expression, output: Seq[Expression]): AnyRef

  /**
   * Returns a new `UnresolvedWith` with each CTE's `SubqueryAlias` rewritten by the given function.
   * Spark 4.1 extended the cteRelations element tuple from `(String, SubqueryAlias)` to
   * `(String, SubqueryAlias, Option[Int])`, so rebuilding the tuple must live behind a shim.
   */
  def transformUnresolvedWithCteRelations(
      u: UnresolvedWith,
      transform: SubqueryAlias => SubqueryAlias): UnresolvedWith

  /**
   * Returns true when the given set of paths points at a file-stream sink metadata location
   * (formerly `FileStreamSink.hasMetadata`). Spark 4.1 relocated `FileStreamSink` from
   * `org.apache.spark.sql.execution.streaming` to `...streaming.sinks`, so the call must be
   * shimmed.
   */
  def hasFileStreamSinkMetadata(
      paths: Seq[String],
      hadoopConf: org.apache.hadoop.conf.Configuration,
      sqlConf: org.apache.spark.sql.internal.SQLConf): Boolean

  /**
   * Creates a `PartitioningAwareFileIndex` backed by a streaming `MetadataLogFileIndex` with an
   * overridden `partitionSchema`. Spark 4.1 relocated `MetadataLogFileIndex` from
   * `...streaming.MetadataLogFileIndex` to `...streaming.runtime.MetadataLogFileIndex`, so the
   * Paimon subclass lives in each version-specific shim module.
   */
  def createPartitionedMetadataLogFileIndex(
      sparkSession: SparkSession,
      path: org.apache.hadoop.fs.Path,
      parameters: Map[String, String],
      userSpecifiedSchema: Option[StructType],
      partitionSchema: StructType)
      : org.apache.spark.sql.execution.datasources.PartitioningAwareFileIndex

  // for variant
  def toPaimonVariant(o: Object): Variant

  def toPaimonVariant(row: InternalRow, pos: Int): Variant

  def toPaimonVariant(array: ArrayData, pos: Int): Variant

  def toSparkVariant(variant: Variant): Object

  def isSparkVariantType(dataType: org.apache.spark.sql.types.DataType): Boolean

  def SparkVariantType(): org.apache.spark.sql.types.DataType

  // Geometry and geography are available in Spark 4.1 and later.
  def toPaimonGeometry(o: Object): Array[Byte]

  def toPaimonGeometry(row: InternalRow, pos: Int): Array[Byte]

  def toPaimonGeometry(array: ArrayData, pos: Int): Array[Byte]

  def toPaimonGeography(o: Object): Array[Byte]

  def toPaimonGeography(row: InternalRow, pos: Int): Array[Byte]

  def toPaimonGeography(array: ArrayData, pos: Int): Array[Byte]

  def toSparkGeometry(wkb: Array[Byte], crs: String): Object

  def toSparkGeography(wkb: Array[Byte], crs: String, algorithm: String): Object

  def isSparkGeometryType(dataType: org.apache.spark.sql.types.DataType): Boolean

  def isSparkGeographyType(dataType: org.apache.spark.sql.types.DataType): Boolean

  def SparkGeometryType(crs: String): org.apache.spark.sql.types.DataType

  def SparkGeographyType(crs: String, algorithm: String): org.apache.spark.sql.types.DataType

  def sparkGeometryCrs(dataType: org.apache.spark.sql.types.DataType): String

  def sparkGeographyCrs(dataType: org.apache.spark.sql.types.DataType): String

  def sparkGeographyAlgorithm(dataType: org.apache.spark.sql.types.DataType): String

  // SQL UDFs (`CREATE FUNCTION ... RETURN ...`) are Spark 4.0+; the spark3 shim no-ops these.

  /** Parser-stage rule rewriting a Paimon-catalog `CreateUserDefinedFunction` into a create command. */
  def rewritePaimonSQLFunctionCommands(spark: SparkSession): Rule[LogicalPlan]

  /**
   * Resolve a Paimon SQL function reference into a Spark `SQLFunctionExpression` (Spark inlines
   * it).
   */
  def resolvePaimonSQLFunction(
      funcIdent: FunctionIdentifier,
      function: PaimonFunction,
      arguments: Seq[Expression],
      parser: ParserInterface): Expression
}
