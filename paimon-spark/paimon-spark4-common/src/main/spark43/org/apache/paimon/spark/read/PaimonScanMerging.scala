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

package org.apache.paimon.spark.read

import org.apache.paimon.CoreOptions
import org.apache.paimon.format.csv.CsvOptions
import org.apache.paimon.fs.{FileIO, Path}
import org.apache.paimon.schema.{SchemaManager, TableSchema}
import org.apache.paimon.shade.caffeine2.com.github.benmanes.caffeine.cache.{Cache, Caffeine}
import org.apache.paimon.spark.SparkTable
import org.apache.paimon.spark.util.OptionUtils
import org.apache.paimon.table.{FallbackReadFileStoreTable, FileStoreTable, Table}
import org.apache.paimon.types.{ArrayType, DataField, DataType, DataTypeCasts, DataTypeFamily, DataTypeRoot, DecimalType, MapType, RowType}
import org.apache.paimon.utils.FileUtils

import org.apache.spark.sql.catalyst.plans.logical.{DeleteFromTable, LogicalPlan, MergeIntoTable, UpdateTable}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.connector.catalog.TableCapability
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.util.CaseInsensitiveStringMap

import java.util.{Collections, List => JList, Locale, Map => JMap}

import scala.collection.JavaConverters._
import scala.util.Try
import scala.util.control.NonFatal

/**
 * Spark 4.3 merges scans of a data table in `MergeSubplans`, which replaces Paimon's
 * `MergePaimonScalarSubqueries` there. A merged scan reads the columns of both scans from the files
 * of both, so only tables whose rows do not depend on the columns read opt in. That excludes system
 * and search tables, tables whose options withhold it in `ScanOptionChecks` (with any CSV mode but
 * `permissive`), and tables with another schema whose values may fail to cast to the current types.
 * A merged scan can still fail where both scans succeed, as on a JSON line whose numbers parse only
 * when no DECIMAL column is read; the `SCAN_MERGING` contract allows that.
 */
object PaimonScanMerging extends Rule[LogicalPlan] {

  def capabilities(table: Table): Seq[TableCapability] = table match {
    case t: FileStoreTable
        if appliesStatementOptions && readsSameRowsForAnyColumns(t, Collections.emptyMap()) &&
          otherSchemasCastSafely(t) =>
      Seq(TableCapability.SCAN_MERGING)
    case _ => Seq.empty
  }

  // A catalog table reflects statement-level options only when `apply` runs.
  private def appliesStatementOptions: Boolean = {
    val conf = SQLConf.get
    OptionUtils.paimonExtensionEnabled(conf) &&
    !conf.optimizerExcludedRules.exists(_.split(",").map(_.trim).contains(ruleName))
  }

  // A malformed CSV field drops its row or fails the read only when it is read, and the merged
  // scan can read a field neither scan read.
  private def readsSameRowsForAnyColumns(
      table: FileStoreTable,
      statementOptions: JMap[String, String]): Boolean =
    ScanOptionChecks.readsSameRowsForAnyColumns(
      table,
      statementOptions,
      _ == CsvOptions.Mode.PERMISSIVE)

  private val CastCheckCacheSize = 1000L

  // Do not cache historical schema files whose mtime may still share the current coarse tick.
  private val RacyMtimeWindowMs = 2000L

  /** Id, length and modification time of a schema file. */
  private type SchemaFile = (Long, Long, Long)

  private type CastCheckKey =
    (String, Option[String], Long, Long, JList[DataField], Seq[SchemaFile])

  /**
   * Results of the schema check, keyed by the schema directory, catalog UUID (when present),
   * current schema id and creation time, target fields, and historical schema file statuses. Copies
   * of a table share a result; committing, rewriting or deleting a schema file, or recreating the
   * table, changes the key, and freshly written historical schema files are not cached.
   */
  private val castCheckCache: Cache[CastCheckKey, java.lang.Boolean] =
    Caffeine
      .newBuilder()
      .maximumSize(CastCheckCacheSize)
      .build[CastCheckKey, java.lang.Boolean]()

  /**
   * Whether the values in files of other schemas (and other branches of a fallback/chain table)
   * cast to the current types without failing. A read casts only the columns it reads, so a cast
   * that fails can fail the merged scan alone. A table loaded earlier also reads files of schemas
   * committed since. Schemas that cannot be listed or read withhold the capability, and that is not
   * cached.
   */
  private def otherSchemasCastSafely(table: FileStoreTable): Boolean =
    otherSchemasCastSafely(table, table.schema())

  private def otherSchemasCastSafely(table: FileStoreTable, target: TableSchema): Boolean =
    ((table.schema() eq target) ||
      castCannotFail(table.schema().logicalRowType(), target.logicalRowType())) &&
      ownOtherSchemasCastSafely(table, target) && (table match {
        case f: FallbackReadFileStoreTable => otherSchemasCastSafely(f.other(), target)
        case _ => true
      })

  private def ownOtherSchemasCastSafely(table: FileStoreTable, target: TableSchema): Boolean =
    try {
      val now = System.currentTimeMillis()
      val current = table.schema()
      val manager = table.schemaManager()
      val otherFiles = schemaFiles(table.fileIO(), manager.schemaDirectory())
        .filter(_._1 != current.id())
      if (otherFiles.isEmpty) {
        true
      } else {
        val canCache = otherFiles.forall {
          case (_, _, mtime) => mtime > 0L && now - mtime >= RacyMtimeWindowMs
        }
        if (!canCache) {
          castsCannotFail(target, manager, otherFiles.map(_._1))
        } else {
          val catalogUuid = Option(table.catalogEnvironment()).flatMap(env => Option(env.uuid()))
          val key: CastCheckKey = (
            manager.schemaDirectory().toString,
            catalogUuid,
            current.id(),
            current.timeMillis(),
            target.fields(),
            otherFiles)
          Option(castCheckCache.getIfPresent(key)) match {
            case Some(cached) => cached.booleanValue()
            case None =>
              val result = castsCannotFail(target, manager, otherFiles.map(_._1))
              castCheckCache.put(key, result)
              result
          }
        }
      }
    } catch {
      case NonFatal(_) => false
    }

  // The same listing as `SchemaManager.listAllIds`, keeping each file's status.
  private def schemaFiles(fileIO: FileIO, directory: Path): Seq[SchemaFile] = {
    val prefix = SchemaManager.SCHEMA_PREFIX
    FileUtils
      .listVersionedFileStatus(fileIO, directory, prefix)
      .iterator()
      .asScala
      .flatMap {
        status =>
          Try(status.getPath.getName.substring(prefix.length).toLong).toOption
            .map(id => (id, status.getLen, status.getModificationTime))
      }
      .toVector
      .sortBy(_._1)
  }

  private def castsCannotFail(
      target: TableSchema,
      manager: SchemaManager,
      ids: Seq[Long]): Boolean =
    ids.forall(id => castCannotFail(manager.schema(id).logicalRowType(), target.logicalRowType()))

  // Digits left of the decimal point that a value of each integer type can need.
  private val integerDigits: Map[DataTypeRoot, Int] = Map(
    DataTypeRoot.TINYINT -> 3,
    DataTypeRoot.SMALLINT -> 5,
    DataTypeRoot.INTEGER -> 10,
    DataTypeRoot.BIGINT -> 19)

  /** Whether reading a value of `from` as `to`, as `SchemaEvolutionUtil` does, cannot fail. */
  private def castCannotFail(from: DataType, to: DataType): Boolean = (from, to) match {
    // Old files can hold nulls that the current type does not allow.
    case _ if from.isNullable && !to.isNullable => false
    case _ if from.equalsIgnoreNullable(to) => true
    case (f: RowType, t: RowType) =>
      val fromTypes = f.getFields.asScala.map(field => field.id() -> field.`type`()).toMap
      t.getFields.asScala.forall {
        field =>
          val fieldType = field.`type`()
          fromTypes.get(field.id()) match {
            case Some(fromType) => castCannotFail(fromType, fieldType)
            case None => fieldType.isNullable
          }
      }
    case (f: ArrayType, t: ArrayType) => castCannotFail(f.getElementType, t.getElementType)
    case (f: MapType, t: MapType) =>
      f.getKeyType == t.getKeyType && castCannotFail(f.getValueType, t.getValueType)
    // `DataTypeCasts` compares only the roots of these.
    case _ if from.is(DataTypeFamily.CONSTRUCTED) || to.is(DataTypeFamily.CONSTRUCTED) => false
    // An implicit cast, but `BigDecimal.valueOf` rejects NaN and infinities.
    case _ if from.is(DataTypeFamily.APPROXIMATE_NUMERIC) && to.is(DataTypeRoot.DECIMAL) => false
    // A value that does not fit the DECIMAL is read as null.
    case (_, t: DecimalType) if !t.isNullable && !fitsDecimal(from, t) => false
    case _ => DataTypeCasts.supportsCast(from.copy(true), to.copy(true), false)
  }

  private def fitsDecimal(from: DataType, to: DecimalType): Boolean = from match {
    case f: DecimalType =>
      to.getScale >= f.getScale && to.getPrecision - to.getScale >= f.getPrecision - f.getScale
    case _ => integerDigits.get(from.getTypeRoot).exists(_ <= to.getPrecision - to.getScale)
  }

  // Statement options that switch the scanned branch or snapshot schema in `newScanBuilder`.
  private val schemaOrBranchOptionKeys: Set[String] =
    Seq(
      CoreOptions.BRANCH,
      CoreOptions.SCAN_VERSION,
      CoreOptions.SCAN_SNAPSHOT_ID,
      CoreOptions.SCAN_TAG_NAME,
      CoreOptions.SCAN_TIMESTAMP,
      CoreOptions.SCAN_TIMESTAMP_MILLIS,
      CoreOptions.SCAN_WATERMARK
    ).flatMap(option => option.key() +: option.fallbackKeys().asScala.map(_.getKey).toSeq).toSet

  /**
   * The catalog loads a table without the statement's options, which only reach the scan. When
   * statement options withhold `SCAN_MERGING` (via `ScanOptionChecks` or by switching branch or
   * time-travel schema), wraps each read relation's table so `MergeSubplans` keeps scans separate.
   */
  override def apply(plan: LogicalPlan): LogicalPlan = {
    val writeTargets = plan
      .collect {
        case d: DeleteFromTable => d.table
        case u: UpdateTable => u.table
        case m: MergeIntoTable => m.targetTable
      }
      .flatMap(_.collect { case r: DataSourceV2Relation => r })
    plan.transformWithSubqueries {
      case relation: DataSourceV2Relation if !writeTargets.exists(_ eq relation) =>
        withScanOptions(relation)
    }
  }

  private def withScanOptions(relation: DataSourceV2Relation): DataSourceV2Relation =
    relation.table match {
      case sparkTable @ SparkTable(table: FileStoreTable) if !relation.options.isEmpty =>
        val originalOptions = relation.options.asCaseSensitiveMap()
        val readRelation =
          if (
            !relation.options.isInstanceOf[CaseSensitiveScanOptions] &&
            originalOptions.keySet().asScala.exists(key => key != key.toLowerCase(Locale.ROOT))
          ) {
            relation.copy(options = new CaseSensitiveScanOptions(relation.options))
          } else {
            relation
          }
        if (sparkTable.isInstanceOf[NoScanMergingSparkTable]) {
          readRelation
        } else {
          val switchesSchemaOrBranch =
            originalOptions.keySet().asScala.exists(schemaOrBranchOptionKeys.contains)
          val options =
            originalOptions.asScala.filter {
              case (key, _) => ScanOptionChecks.keys.contains(key)
            }.asJava
          if (
            switchesSchemaOrBranch ||
            (!options.isEmpty && !readsSameRowsForAnyColumns(table, options))
          ) {
            readRelation.copy(table = new NoScanMergingSparkTable(table))
          } else {
            readRelation
          }
        }
      case _ => relation
    }

  final private class NoScanMergingSparkTable(tableArg: Table) extends SparkTable(tableArg) {
    override protected def supportsScanMerging: Boolean = false

    override def equals(other: Any): Boolean = other match {
      case that: NoScanMergingSparkTable => table == that.table
      case _ => false
    }

    override def hashCode(): Int = 31 * table.hashCode() + 1

    override def canEqual(that: Any): Boolean = that.isInstanceOf[NoScanMergingSparkTable]
  }

  // Spark compares relation options when merging scans. Paimon's reader uses the original keys.
  final private class CaseSensitiveScanOptions(source: CaseInsensitiveStringMap)
    extends CaseInsensitiveStringMap(source) {
    private val originalOptions = source.asCaseSensitiveMap()

    override def asCaseSensitiveMap(): JMap[String, String] = originalOptions

    override def equals(other: Any): Boolean = other match {
      case that: CaseSensitiveScanOptions => originalOptions == that.originalOptions
      case _ => false
    }

    override def hashCode(): Int = originalOptions.hashCode()
  }
}
