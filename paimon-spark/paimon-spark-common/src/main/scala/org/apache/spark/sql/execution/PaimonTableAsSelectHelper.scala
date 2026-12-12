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

package org.apache.spark.sql.execution

import org.apache.paimon.{CoreOptions, TableType}
import org.apache.paimon.CoreOptions.TYPE
import org.apache.paimon.catalog.StagedTableReplace
import org.apache.paimon.fs.Path
import org.apache.paimon.iceberg.IcebergOptions
import org.apache.paimon.options.Options
import org.apache.paimon.spark.{PaimonScan, SparkCatalog, SparkGenericCatalog, SparkSource, SparkTable}
import org.apache.paimon.spark.catalog.{SparkBaseCatalog, WithPaimonCatalog}
import org.apache.paimon.table.{FileStoreTable, InnerTable}
import org.apache.paimon.table.source.snapshot.TimeTravelUtil

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.analysis.NoSuchTableException
import org.apache.spark.sql.catalyst.catalog.{CatalogUtils, HiveTableRelation}
import org.apache.spark.sql.catalyst.expressions.{Literal, SubqueryExpression}
import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, OverwriteByExpression, OverwritePartitionsDynamic, TableSpec}
import org.apache.spark.sql.connector.catalog.{CatalogPlugin, Identifier, TableCatalog}
import org.apache.spark.sql.connector.expressions.{IdentityTransform, Transform}
import org.apache.spark.sql.execution.datasources.LogicalRelation
import org.apache.spark.sql.execution.datasources.v2.{DataSourceV2Relation, DataSourceV2ScanRelation}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.internal.SQLConf.PartitionOverwriteMode
import org.apache.spark.sql.internal.StaticSQLConf.WAREHOUSE_PATH
import org.apache.spark.sql.paimon.shims.SparkShimLoader

import java.util.Locale

import scala.collection.JavaConverters._

/** Shared trait for CreateTableAsSelect and ReplaceTableAsSelect strategies. */
trait PaimonTableAsSelectHelper {

  def spark: SparkSession

  protected def makeQualifiedDBObjectPath(location: String): String = {
    PaimonTableAsSelectHelper.makeQualifiedDBObjectPath(spark, location)
  }

  protected def qualifyTableSpec(
      tableSpec: TableSpec,
      tableOptions: Map[String, String]): TableSpec = {
    SparkShimLoader.shim.copyTableSpec(
      tableSpec,
      tableOptions,
      tableSpec.location.map(makeQualifiedDBObjectPath))
  }
}

object PaimonTableAsSelectHelper {

  def makeQualifiedDBObjectPath(spark: SparkSession, location: String): String = {
    CatalogUtils.makeQualifiedDBObjectPath(
      spark.sharedState.conf.get(WAREHOUSE_PATH),
      location,
      spark.sharedState.hadoopConf)
  }

  private val tableOptionKeys: Set[String] =
    (CoreOptions.getOptions.asScala.map(_.key()) ++ IcebergOptions.getOptions.asScala.map(
      _.key())).toSet

  def splitTableAndWriteOptions(
      options: Map[String, String]): (Map[String, String], Map[String, String]) = {
    options.partition { case (key, _) => tableOptionKeys.contains(key) }
  }

  /** Whether the current call originates from V1 DataFrameWriter.saveAsTable(). */
  def isV1SaveAsTableOverwrite: Boolean = {
    Thread.currentThread().getStackTrace.exists {
      e =>
        val cls = e.getClassName
        cls.contains("DataFrameWriter") && !cls.contains("DataFrameWriterV2")
    }
  }

  /**
   * Pin snapshot for self-referencing RTAS queries. When the query reads from the same table being
   * replaced, this rewrites the DataSourceV2Relation to pin it to the pre-truncation snapshot.
   * Relations with user-specified time travel options are left unchanged.
   */
  def pinSnapshotInQuery(
      catalog: TableCatalog,
      ident: Identifier,
      query: LogicalPlan): LogicalPlan = {
    val snapshotId: java.lang.Long =
      try {
        val existing = catalog.loadTable(ident)
        if (!existing.isInstanceOf[SparkTable]) return query
        val paimonTable = existing.asInstanceOf[SparkTable].getTable
        if (!paimonTable.isInstanceOf[FileStoreTable]) return query
        paimonTable.asInstanceOf[FileStoreTable].snapshotManager().latestSnapshotId()
      } catch {
        case _: Exception => return query
      }
    if (snapshotId == null) return query

    val caseSensitive: Option[Boolean] = catalog match {
      case wp: WithPaimonCatalog => Some(wp.paimonCatalog().caseSensitive())
      case _ => None
    }
    pinSnapshotInPlan(query, catalog, ident, caseSensitive, snapshotId.longValue())
  }

  private def pinSnapshotInPlan(
      plan: LogicalPlan,
      catalog: TableCatalog,
      ident: Identifier,
      caseSensitive: Option[Boolean],
      snapshotId: Long): LogicalPlan = {
    val withPinnedSubqueries = plan.transformAllExpressions {
      case sub: SubqueryExpression =>
        sub.withNewPlan(pinSnapshotInPlan(sub.plan, catalog, ident, caseSensitive, snapshotId))
    }
    withPinnedSubqueries.transformDown {
      case r: DataSourceV2Relation
          if r.catalog.contains(catalog) && r.identifier.exists(
            sameIdentifier(caseSensitive, _, ident)) =>
        r.table match {
          case sparkTable: SparkTable
              if !TimeTravelUtil.hasTimeTravelOptions(
                Options.fromMap(sparkTable.getTable.options())) =>
            val pinnedTable = sparkTable.getTable.copy(
              java.util.Collections
                .singletonMap(CoreOptions.SCAN_SNAPSHOT_ID.key(), snapshotId.toString))
            SparkShimLoader.shim.copyDataSourceV2Relation(r, SparkTable.of(pinnedTable), r.output)
          case _ => r
        }
      case s: DataSourceV2ScanRelation
          if s.relation.catalog.contains(catalog) && s.relation.identifier.exists(
            sameIdentifier(caseSensitive, _, ident)) =>
        s.scan match {
          case paimonScan: PaimonScan
              if !TimeTravelUtil.hasTimeTravelOptions(
                Options.fromMap(paimonScan.table.options())) =>
            val pinnedTable = paimonScan.table.copy(
              java.util.Collections
                .singletonMap(CoreOptions.SCAN_SNAPSHOT_ID.key(), snapshotId.toString))
            SparkShimLoader.shim.createDataSourceV2ScanRelation(
              s,
              paimonScan.copy(table = pinnedTable.asInstanceOf[InnerTable]),
              s.output)
          case _ => s
        }
    }
  }

  def checkNonAtomicSelfReference(
      catalog: TableCatalog,
      ident: Identifier,
      query: LogicalPlan): Unit = {
    val caseSensitive = isTargetCatalogCaseSensitive(catalog, ident)
    if (planReferencesTarget(query, catalog, ident, caseSensitive)) {
      throw new UnsupportedOperationException(
        s"Cannot replace table $ident because the replacement query reads from the same table " +
          "and the requested table definition requires a non-atomic drop-and-create. " +
          "Write the query result to a temporary table first, or keep the existing provider, " +
          "table type, and partitioning.")
    }
  }

  private def planReferencesTarget(
      plan: LogicalPlan,
      catalog: TableCatalog,
      ident: Identifier,
      caseSensitive: Option[Boolean]): Boolean = {
    val isGenericCatalog = catalog.isInstanceOf[SparkGenericCatalog]
    plan.find {
      case r: DataSourceV2Relation =>
        r.catalog.contains(catalog) && r.identifier.exists(sameIdentifier(caseSensitive, _, ident))
      case s: DataSourceV2ScanRelation =>
        s.relation.catalog.contains(catalog) && s.relation.identifier.exists(
          sameIdentifier(caseSensitive, _, ident))
      case lr: LogicalRelation if isGenericCatalog =>
        lr.catalogTable.exists(ct => sameV1TableIdentifier(ct.identifier, ident))
      case hr: HiveTableRelation if isGenericCatalog =>
        sameV1TableIdentifier(hr.tableMeta.identifier, ident)
      case other =>
        other.expressions.exists(_.find {
          case sub: SubqueryExpression =>
            planReferencesTarget(sub.plan, catalog, ident, caseSensitive)
          case _ => false
        }.isDefined)
    }.isDefined
  }

  private def isTargetCatalogCaseSensitive(
      catalog: TableCatalog,
      ident: Identifier): Option[Boolean] = {
    catalog match {
      case generic: SparkGenericCatalog =>
        try {
          if (generic.loadTable(ident).isInstanceOf[SparkTable]) {
            Some(generic.paimonCatalog().caseSensitive())
          } else {
            None
          }
        } catch {
          case _: Exception => None
        }
      case wp: WithPaimonCatalog =>
        Some(wp.paimonCatalog().caseSensitive())
      case _ =>
        None
    }
  }

  private def sameIdentifier(
      caseSensitive: Option[Boolean],
      left: Identifier,
      right: Identifier): Boolean = {
    if (left.namespace().length != right.namespace().length) {
      return false
    }
    def samePart(a: String, b: String): Boolean = caseSensitive match {
      case Some(true) => a == b
      case Some(false) => a.toLowerCase(Locale.ROOT) == b.toLowerCase(Locale.ROOT)
      case None => SQLConf.get.resolver(a, b)
    }
    samePart(left.name(), right.name()) &&
    left.namespace().indices.forall(i => samePart(left.namespace()(i), right.namespace()(i)))
  }

  private def sameV1TableIdentifier(v1Ident: TableIdentifier, v2Ident: Identifier): Boolean = {
    val resolver = SQLConf.get.resolver
    v2Ident.namespace().length == 1 &&
    v1Ident.database.exists(db => resolver(db, v2Ident.namespace()(0))) &&
    resolver(v1Ident.table, v2Ident.name())
  }

  /**
   * Rewrite to OverwriteByExpression or OverwritePartitionsDynamic for an existing table,
   * preserving table definition. Returns None if the table does not exist.
   */
  def rewriteToOverwrite(
      spark: SparkSession,
      catalog: TableCatalog,
      ident: Identifier,
      query: LogicalPlan,
      writeOptions: Map[String, String]): Option[LogicalPlan] = {
    try {
      val existing = catalog.loadTable(ident)
      if (!existing.isInstanceOf[SparkTable]) return None
      val relation =
        DataSourceV2Relation.create(existing, Some(catalog), Some(ident))
      val dynamicOverwrite = existing.partitioning().nonEmpty &&
        spark.sessionState.conf.partitionOverwriteMode == PartitionOverwriteMode.DYNAMIC
      if (dynamicOverwrite) {
        Some(OverwritePartitionsDynamic.byName(relation, query, writeOptions))
      } else {
        Some(OverwriteByExpression.byName(relation, query, Literal(true), writeOptions))
      }
    } catch {
      case _: Exception => None
    }
  }

  // Spark 3.2 does not define TableSpec, so keep it out of this shared entry point.
  def supportsCatalog(catalog: SparkBaseCatalog, provider: String): Boolean = catalog match {
    case _: SparkCatalog => true
    case _: SparkGenericCatalog =>
      SparkBaseCatalog.usePaimon(provider)
    case _ => false
  }

  // Keep TableSpec out of this signature so Spark 3.2 shims can call it directly.
  def canStageReplace(
      catalog: SparkBaseCatalog,
      ident: Identifier,
      targetProviderOpt: Option[String],
      targetProps: Map[String, String],
      targetLocationOpt: Option[String],
      parts: Seq[Transform]): Boolean = {
    canStageReplace(
      SparkSession.active,
      catalog,
      ident,
      targetProviderOpt,
      targetProps,
      targetLocationOpt,
      parts,
      Seq.empty)
  }

  def canStageReplace(
      spark: SparkSession,
      catalog: SparkBaseCatalog,
      ident: Identifier,
      targetProviderOpt: Option[String],
      targetProps: Map[String, String],
      targetLocationOpt: Option[String],
      parts: Seq[Transform],
      targetFieldNames: Seq[String] = Seq.empty): Boolean = {
    if (!catalog.paimonCatalog().supportsStagedReplace()) {
      return false
    }
    try {
      val existing = catalog.loadTable(ident)
      if (!existing.isInstanceOf[SparkTable]) return false
      val existingSparkTable = existing.asInstanceOf[SparkTable]
      if (!existingSparkTable.getTable.isInstanceOf[FileStoreTable]) return false
      val existingStoreTable = existingSparkTable.getTable.asInstanceOf[FileStoreTable]
      if (existingStoreTable.coreOptions().branch() != CoreOptions.BRANCH.defaultValue()) {
        return false
      }
      val existingProvider =
        Option(existing.properties().get(TableCatalog.PROP_PROVIDER)).getOrElse(SparkSource.NAME)
      val targetProvider = targetProviderOpt.getOrElse(SparkSource.NAME)
      if (!SparkBaseCatalog.usePaimon(targetProvider)) return false
      if (!existingProvider.equalsIgnoreCase(targetProvider)) return false
      val existingType = Options.fromMap(existing.properties()).get(TYPE)
      val targetType = Options.fromMap(targetProps.asJava).get(TYPE)
      if (existingType != targetType || targetType != TableType.TABLE) return false
      if (catalog.paimonCatalog().supportsCustomTablePath()) {
        // Match SparkCatalog.toInitialSchema precedence: SQL LOCATION / PROP_LOCATION overrides
        // TBLPROPERTIES('path'=...).
        val effectiveLocationOpt = targetLocationOpt
          .orElse(targetProps.get(TableCatalog.PROP_LOCATION))
          .orElse(targetProps.get(CoreOptions.PATH.key()))
        if (
          effectiveLocationOpt.exists {
            loc =>
              val qualifiedLoc =
                if (new org.apache.hadoop.fs.Path(loc).isAbsolute) loc
                else makeQualifiedDBObjectPath(spark, loc)
              !StagedTableReplace.isSameLocation(
                existingStoreTable.location(),
                new Path(qualifiedLoc))
          }
        ) {
          return false
        }
      }
      val resolver = spark.sessionState.conf.resolver
      val existingPartKeys = existingStoreTable.partitionKeys().asScala.toSeq

      def matchesExistingPartitionKeys(rawPartCols: Seq[String]): Boolean = {
        if (targetFieldNames.nonEmpty) {
          val resolved = rawPartCols.map {
            partCol =>
              val matches = targetFieldNames.filter(f => resolver(f, partCol))
              if (matches.size != 1) {
                // Invalid or ambiguous partition column: return true so stageReplace fails fast
                // during schema validation before running the query.
                return true
              }
              matches.head
          }
          existingPartKeys == resolved
        } else {
          existingPartKeys.size == rawPartCols.size &&
          existingPartKeys.zip(rawPartCols).forall { case (a, b) => resolver(a, b) }
        }
      }

      targetProps.get(CoreOptions.PARTITION.key()) match {
        case Some(partProp) if parts.isEmpty =>
          val propParts = partProp.split(",").map(_.trim).filter(_.nonEmpty).toSeq
          matchesExistingPartitionKeys(propParts)
        case Some(_) =>
          // Both PARTITIONED BY and TBLPROPERTIES('partition'=...) were specified; let Schema
          // validation fail deterministically during stageReplace before query execution.
          true
        case None =>
          val identityColsOpt: Option[Seq[String]] =
            if (
              parts.forall {
                case t: IdentityTransform => t.ref.fieldNames().length == 1
                case _ => false
              }
            ) {
              Some(parts.map(_.asInstanceOf[IdentityTransform].ref.fieldNames()(0)))
            } else {
              None
            }
          identityColsOpt match {
            case Some(rawPartCols) => matchesExistingPartitionKeys(rawPartCols)
            case None =>
              // Non-identity partition transform: let SparkCatalog.convertPartitionTransforms fail
              // fast during stageReplace before running the query.
              true
          }
      }
    } catch {
      case _: NoSuchTableException => true
    }
  }

  def canAtomicReplace(
      spark: SparkSession,
      catalog: SparkBaseCatalog,
      ident: Identifier,
      tableSpec: TableSpec,
      parts: Seq[Transform],
      targetFieldNames: Seq[String] = Seq.empty): Boolean = {
    // SQL `OPTIONS (...)` populates `tableSpec.options`, which Spark's
    // `CatalogV2Util.convertTableProperties` merges over `tableSpec.properties` before calling
    // `SparkCatalog.stageReplace`.
    canStageReplace(
      spark,
      catalog,
      ident,
      tableSpec.provider,
      tableSpec.properties ++ tableSpec.options,
      tableSpec.location,
      parts,
      targetFieldNames)
  }
}
