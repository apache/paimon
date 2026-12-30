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

package org.apache.paimon.spark.commands

import org.apache.paimon.options.Options
import org.apache.paimon.schema.{SchemaMergingUtils, TableSchema}
import org.apache.paimon.spark.{SparkConnectorOptions, SparkTable, SparkTypeUtils}
import org.apache.paimon.spark.catalyst.analysis.PaimonOutputResolver
import org.apache.paimon.spark.schema.SparkSystemColumns
import org.apache.paimon.spark.util.{DefaultValueConverter, OptionUtils}
import org.apache.paimon.spark.write.SparseUpdateSparkWrite
import org.apache.paimon.table.FileStoreTable
import org.apache.paimon.types.{ArrayType => PaimonArrayType, DataType => PaimonDataType, DataTypeChecks, MapType => PaimonMapType, MultisetType => PaimonMultisetType, RowType, VarCharType}

import org.apache.spark.sql.{DataFrame, PaimonUtils, SparkSession}
import org.apache.spark.sql.catalyst.expressions.Attribute
import org.apache.spark.sql.connector.catalog.TableCatalog
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.types.{ArrayType, DataType, MapType, NullType, StructType}

import scala.collection.JavaConverters._

/** Schema evolution flags resolved from write options and session conf. */
private[spark] case class SchemaEvolutionFlags(
    typeWidening: Boolean,
    allowExplicitCast: Boolean,
    caseSensitive: Boolean)

/**
 * Schema evolution entry points for catalog writes. The two `mergeSchema` overloads commit the
 * evolved schema at execution (`WriteIntoPaimonTable.run` for V1, `PaimonV2Write.toBatch` for V2).
 */
private[spark] trait SchemaEvolutionHelper extends WithFileStoreTable {

  val originTable: FileStoreTable

  protected var newTable: Option[FileStoreTable] = None

  override def table: FileStoreTable = newTable.getOrElse(originTable)

  /**
   * V1 catalog write entry (`WriteIntoPaimonTable.run`). The data is already cast to the evolved
   * schema by [[PaimonOutputResolver]] during analysis, so this only commits the schema.
   */
  def mergeSchema(sparkSession: SparkSession, input: DataFrame, options: Options): Unit =
    if (SchemaEvolutionHelper.mergeSchemaEnabled(options))
      commitEvolution(sparkSession, input.schema, options)

  /** V2 catalog write entry (`PaimonV2Write.toBatch`). Commits and returns the write schema. */
  def mergeSchema(dataSchema: StructType, options: Options): StructType = {
    if (!SchemaEvolutionHelper.mergeSchemaEnabled(options)) return dataSchema
    commitEvolution(SparkSession.active, dataSchema, options) match {
      case Some(evolved) => SparkTypeUtils.fromPaimonRowType(evolved.schema().logicalRowType())
      case None => dataSchema
    }
  }

  /** Commit the evolved schema for the incoming data; updates `newTable` and returns it. */
  private def commitEvolution(
      sparkSession: SparkSession,
      dataSchema: StructType,
      options: Options): Option[FileStoreTable] =
    if (SchemaEvolutionHelper.commitSchemaEvolution(table, dataSchema, sparkSession, options)) {
      val evolved = table.copyWithLatestSchema()
      newTable = Some(evolved)
      Some(evolved)
    } else {
      None
    }

  def updateTableWithOptions(options: Map[String, String]): Unit = {
    newTable = Some(table.copy(options.asJava))
  }
}

private[spark] object SchemaEvolutionHelper {

  /**
   * The single side-effect-free merge primitive (drops system columns; `None` when unchanged),
   * shared by [[expectedAttrsForCatalogWrite]] and [[evolvedTableInMemory]];
   * [[commitSchemaEvolution]] is the persisting counterpart.
   */
  private def computeMergedSchema(
      table: FileStoreTable,
      dataSchema: StructType,
      flags: SchemaEvolutionFlags): Option[TableSchema] = {
    val dataRowType = toDataRowType(table, dataSchema, flags.caseSensitive)
    val current = table.schema()
    val merged =
      SchemaMergingUtils.mergeSchemas(
        current,
        dataRowType,
        flags.typeWidening,
        flags.allowExplicitCast,
        flags.caseSensitive)
    if (merged.equals(current)) None else Some(merged)
  }

  /**
   * Filter system columns, resolve flags, and commit the merge of `dataSchema` into the stored
   * schema. Returns whether a schema change was committed. Shared by catalog writes and MERGE INTO;
   * callers that need the evolved table reload it via `copyWithLatestSchema`.
   */
  def commitSchemaEvolution(
      table: FileStoreTable,
      dataSchema: StructType,
      sparkSession: SparkSession,
      options: Options = new Options()): Boolean = {
    val flags = readFlags(sparkSession, options)
    val dataRowType = toDataRowType(table, dataSchema, flags.caseSensitive)
    table
      .store()
      .mergeSchema(dataRowType, flags.typeWidening, flags.allowExplicitCast, flags.caseSensitive)
  }

  private def toDataRowType(
      table: FileStoreTable,
      dataSchema: StructType,
      caseSensitive: Boolean): RowType = {
    val filtered = SparkSystemColumns.filterSparkSystemColumns(dataSchema)
    val stored = table.schema().logicalRowType()
    val target = SparkTypeUtils.fromPaimonRowType(stored)
    val resolved = resolveNullTypes(filtered, Some(target), Nil, caseSensitive)
    val incoming = SparkTypeUtils.toPaimonType(resolved).asInstanceOf[RowType]
    val restored = if (DataTypeChecks.containsDecimal256(stored)) {
      restoreDecimalTypes(incoming, stored, caseSensitive).asInstanceOf[RowType]
    } else {
      incoming
    }
    toPaimonDefaultValues(restored, stored, caseSensitive)
  }

  // Data read from a Paimon table carries the column defaults as SQL, and a column that is added
  // keeps its default. Existing columns keep the stored one.
  private def toPaimonDefaultValues(
      incoming: RowType,
      stored: RowType,
      caseSensitive: Boolean): RowType = {
    def isStored(name: String): Boolean = stored.getFieldNames.asScala.exists(
      n => if (caseSensitive) n == name else n.equalsIgnoreCase(name))
    new RowType(
      incoming.isNullable,
      incoming.getFields.asScala.map {
        field =>
          if (field.defaultValue() == null || isStored(field.name())) field
          else {
            field.newDefaultValue(DefaultValueConverter.toPaimonDefaultValue(field.defaultValue()))
          }
      }.asJava
    )
  }

  // Spark exposes wide decimals as STRING. Recover the stored type for matching fields only,
  // leaving additions and unrelated type changes to the normal schema merge.
  private def restoreDecimalTypes(
      source: PaimonDataType,
      target: PaimonDataType,
      caseSensitive: Boolean): PaimonDataType = (source, target) match {
    case (_: VarCharType, decimal) if DataTypeChecks.isDecimal256(decimal) =>
      decimal.copy(source.isNullable)
    case (s: RowType, t: RowType) =>
      s.copy(s.getFields.asScala.map {
        field =>
          val existing = t.getFields.asScala.find(
            f => if (caseSensitive) f.name == field.name else f.name.equalsIgnoreCase(field.name))
          existing
            .map(f => field.newType(restoreDecimalTypes(field.`type`(), f.`type`(), caseSensitive)))
            .getOrElse(field)
      }.asJava)
    case (s: PaimonArrayType, t: PaimonArrayType) =>
      s.newElementType(restoreDecimalTypes(s.getElementType, t.getElementType, caseSensitive))
    case (s: PaimonMapType, t: PaimonMapType) =>
      s.newKeyValueType(
        restoreDecimalTypes(s.getKeyType, t.getKeyType, caseSensitive),
        restoreDecimalTypes(s.getValueType, t.getValueType, caseSensitive))
    case _ => source
  }

  /**
   * NULL and empty collections have no concrete leaf type. Resolve only those leaves against the
   * target before converting to Paimon types, preserving typed siblings for schema evolution.
   */
  private def resolveNullTypes(
      source: DataType,
      target: Option[DataType],
      path: Seq[String],
      caseSensitive: Boolean): DataType = source match {
    case NullType =>
      target.getOrElse {
        val fieldPath = path.map(name => s"`${name.replace("`", "``")}`").mkString(".")
        throw new UnsupportedOperationException(
          s"Cannot infer the type of field $fieldPath from NULL during schema evolution. " +
            "Use CAST to specify a concrete type for NULL or the empty collection.")
      }
    case struct: StructType =>
      val targetFields = target.collect { case s: StructType => s.fields.toSeq }.getOrElse(Nil)
      StructType(struct.fields.map {
        field =>
          val targetField = targetFields.find(
            f => if (caseSensitive) f.name == field.name else f.name.equalsIgnoreCase(field.name))
          field.copy(dataType = resolveNullTypes(
            field.dataType,
            targetField.map(_.dataType),
            path :+ field.name,
            caseSensitive))
      })
    case array: ArrayType =>
      array.copy(elementType = resolveNullTypes(
        array.elementType,
        target.collect { case a: ArrayType => a.elementType },
        path :+ "element",
        caseSensitive))
    case map: MapType =>
      map.copy(
        keyType = resolveNullTypes(
          map.keyType,
          target.collect { case m: MapType => m.keyType },
          path :+ "key",
          caseSensitive),
        valueType = resolveNullTypes(
          map.valueType,
          target.collect { case m: MapType => m.valueType },
          path :+ "value",
          caseSensitive)
      )
    case other => other
  }

  /**
   * Persist the schema that MERGE INTO evolved in memory (see [[evolvedTableInMemory]]) and refresh
   * the catalog cache. Called from the merge command's `run`, so the commit happens at execution,
   * not during analysis. When `expectedBaseSchema` is given, publication is bound to that base
   * schema and verified against the planned writer schema before returning the published table.
   */
  def commitEvolvedSchemaAtExecution(
      table: FileStoreTable,
      relation: DataSourceV2Relation,
      sparkSession: SparkSession,
      expectedBaseSchema: Option[TableSchema] = None): FileStoreTable = {
    if (!OptionUtils.writeMergeSchemaEnabled()) return table
    expectedBaseSchema match {
      case Some(baseSchema) =>
        commitPlannedSchemaEvolution(table, relation, sparkSession, baseSchema)
      case None =>
        val evolved = SparkTypeUtils.fromPaimonRowType(table.schema().logicalRowType())
        if (commitSchemaEvolution(table, evolved, sparkSession)) {
          invalidateCatalogTable(relation)
        }
        table
    }
  }

  private def commitPlannedSchemaEvolution(
      table: FileStoreTable,
      relation: DataSourceV2Relation,
      sparkSession: SparkSession,
      baseSchema: TableSchema): FileStoreTable = {
    val planned = table.schema()
    val schemaManager = table.schemaManager()
    val latest = schemaManager.latestOrThrow("Missing MERGE target schema.")
    if (matchesPlannedSchema(latest, planned, baseSchema)) {
      invalidateCatalogTable(relation)
      return copyWithMergedOptions(table, latest)
    }
    if (!sameExactSchema(latest, baseSchema)) {
      invalidateCatalogTable(relation)
      throw new IllegalStateException(
        s"Target table schema changed concurrently from schema ${baseSchema.id()} to " +
          s"${latest.id()} before MERGE schema evolution; please retry.")
    }
    val schemaModification = table.catalogEnvironment().schemaModification()
    val publishedByThisCall = if (schemaModification == null) {
      // Persist only the stored table options; transient runtime options (such as branch or
      // session overrides) belong only on the in-memory FileStoreTable.
      schemaManager.commit(planned.copy(latest.options()))
    } else {
      try {
        val caseSensitive = sparkSession.sessionState.conf.caseSensitiveAnalysis
        val changes = SchemaMergingUtils.diffSchemaChanges(baseSchema, planned, caseSensitive)
        if (changes.isEmpty) {
          false
        } else {
          schemaModification.alterSchema(baseSchema, changes)
        }
      } finally {
        schemaModification.close()
      }
    }
    invalidateCatalogTable(relation)
    val published = schemaManager.latestOrThrow("Missing MERGE target schema.")
    if (!matchesPlannedSchema(published, planned, baseSchema)) {
      val message = if (publishedByThisCall) {
        s"Published schema ${published.id()} does not match the planned MERGE writer schema " +
          s"${planned.id()}; please retry."
      } else {
        s"Target table schema changed concurrently from schema ${baseSchema.id()} to " +
          s"${published.id()} before MERGE schema evolution; please retry."
      }
      throw new IllegalStateException(message)
    }
    copyWithMergedOptions(table, published)
  }

  private def copyWithMergedOptions(
      table: FileStoreTable,
      persistedSchema: TableSchema): FileStoreTable = {
    val mergedOptions = new java.util.HashMap[String, String](persistedSchema.options())
    mergedOptions.putAll(table.schema().options())
    table.copy(persistedSchema.copy(mergedOptions))
  }

  private def sameExactSchema(actual: TableSchema, expected: TableSchema): Boolean = {
    actual.id() == expected.id() &&
    actual.highestFieldId() == expected.highestFieldId() &&
    actual.fields().equals(expected.fields()) &&
    actual.primaryKeys().equals(expected.primaryKeys()) &&
    actual.partitionKeys().equals(expected.partitionKeys())
  }

  private def matchesPlannedSchema(
      published: TableSchema,
      planned: TableSchema,
      baseSchema: TableSchema): Boolean = {
    published.id() == planned.id() &&
    published.primaryKeys().equals(planned.primaryKeys()) &&
    published.partitionKeys().equals(planned.partitionKeys()) &&
    sameTypeShape(published.logicalRowType(), planned.logicalRowType()) &&
    preservesBaseFieldIds(published.logicalRowType(), baseSchema.logicalRowType())
  }

  private def preservesBaseFieldIds(published: PaimonDataType, base: PaimonDataType): Boolean =
    (published, base) match {
      case (p: RowType, b: RowType) =>
        val publishedByName = p.getFields.asScala.map(f => f.name() -> f).toMap
        b.getFields.asScala.forall {
          baseField =>
            publishedByName.get(baseField.name()).exists {
              pubField =>
                pubField.id() == baseField.id() &&
                preservesBaseFieldIds(pubField.`type`(), baseField.`type`())
            }
        }
      case (p: PaimonArrayType, b: PaimonArrayType) =>
        preservesBaseFieldIds(p.getElementType, b.getElementType)
      case (p: PaimonMapType, b: PaimonMapType) =>
        preservesBaseFieldIds(p.getKeyType, b.getKeyType) &&
        preservesBaseFieldIds(p.getValueType, b.getValueType)
      case (p: PaimonMultisetType, b: PaimonMultisetType) =>
        preservesBaseFieldIds(p.getElementType, b.getElementType)
      case _ => true
    }

  private def sameTypeShape(actual: PaimonDataType, expected: PaimonDataType): Boolean =
    (actual, expected) match {
      case (a: RowType, e: RowType) =>
        val af = a.getFields
        val ef = e.getFields
        a.isNullable == e.isNullable &&
        af.size() == ef.size() && (0 until af.size()).forall {
          i =>
            af.get(i).name() == ef.get(i).name() &&
            sameTypeShape(af.get(i).`type`(), ef.get(i).`type`())
        }
      case (a: PaimonArrayType, e: PaimonArrayType) =>
        a.isNullable == e.isNullable && sameTypeShape(a.getElementType, e.getElementType)
      case (a: PaimonMapType, e: PaimonMapType) =>
        a.isNullable == e.isNullable &&
        sameTypeShape(a.getKeyType, e.getKeyType) &&
        sameTypeShape(a.getValueType, e.getValueType)
      case (a: PaimonMultisetType, e: PaimonMultisetType) =>
        a.isNullable == e.isNullable && sameTypeShape(a.getElementType, e.getElementType)
      case _ => actual == expected
    }

  private def invalidateCatalogTable(relation: DataSourceV2Relation): Unit = {
    // Refresh the catalog cache so later queries or retries see the latest schema.
    for (catalog <- relation.catalog; ident <- relation.identifier) {
      catalog.asInstanceOf[TableCatalog].invalidateTable(ident)
    }
  }

  /**
   * The in-memory post-evolution table (not persisted), letting MERGE INTO show the new columns in
   * the plan. `mergeSchemas` assigns the next schema id deterministically, so the deferred
   * [[commitSchemaEvolution]] reproduces an identical schema. `None` when unchanged.
   */
  def evolvedTableInMemory(
      table: FileStoreTable,
      dataSchema: StructType,
      sparkSession: SparkSession,
      options: Options = new Options()): Option[FileStoreTable] =
    computeMergedSchema(table, dataSchema, readFlags(sparkSession, options)).map(table.copy)

  /** Whether schema evolution is enabled, from the per-write options or the session conf. */
  def mergeSchemaEnabled(options: Options): Boolean =
    options.get(SparkConnectorOptions.MERGE_SCHEMA) || OptionUtils.writeMergeSchemaEnabled()

  /**
   * Compute the resolver's expected attributes for a catalog write. When type widening is enabled
   * with `byName` resolution, returns the post-evolution attrs so the resolver can cast incoming
   * data to the widened target types. Sparse updates align only the supplied columns.
   */
  def expectedAttrsForCatalogWrite(
      table: DataSourceV2Relation,
      querySchema: StructType,
      options: Options,
      isByName: Boolean,
      sparkSession: SparkSession): Seq[Attribute] = {
    val flags = readFlags(sparkSession, options)
    if (!isByName) return table.output

    val sparkTable = table.table.asInstanceOf[SparkTable]
    val expected = sparkTable.getTable match {
      case fst: FileStoreTable if mergeSchemaEnabled(options) && flags.typeWidening =>
        computeMergedSchema(fst, querySchema, flags)
          .map(s => PaimonUtils.toAttributes(SparkTypeUtils.fromPaimonRowType(s.logicalRowType())))
          .getOrElse(table.output)
      case _ => table.output
    }
    SparseUpdateSparkWrite.expectedOutput(
      sparkTable,
      querySchema,
      expected,
      sparkSession.sessionState.conf.resolver)
  }

  /** Resolve schema evolution flags from write options and session conf. */
  private def readFlags(sparkSession: SparkSession, options: Options): SchemaEvolutionFlags = {
    val typeWidening = options.get(SparkConnectorOptions.TYPE_WIDENING) || OptionUtils
      .writeMergeSchemaTypeWideningEnabled()
    val allowExplicitCast = options.get(SparkConnectorOptions.EXPLICIT_CAST) || OptionUtils
      .writeMergeSchemaExplicitCastEnabled()
    val caseSensitive = sparkSession.sessionState.conf.caseSensitiveAnalysis
    SchemaEvolutionFlags(typeWidening, allowExplicitCast, caseSensitive)
  }
}
