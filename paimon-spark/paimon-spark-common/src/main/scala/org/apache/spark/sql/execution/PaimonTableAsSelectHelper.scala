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

import org.apache.paimon.CoreOptions
import org.apache.paimon.CoreOptions.StartupMode
import org.apache.paimon.CoreOptions.TYPE
import org.apache.paimon.catalog.{Identifier => PaimonIdentifier}
import org.apache.paimon.fs.Path
import org.apache.paimon.iceberg.IcebergOptions
import org.apache.paimon.options.Options
import org.apache.paimon.spark.{SparkCatalog, SparkGenericCatalog, SparkSource, SparkTable}
import org.apache.paimon.spark.catalog.{SparkBaseCatalog, WithPaimonCatalog}
import org.apache.paimon.spark.catalyst.plans.logical.LateralVectorSearch
import org.apache.paimon.spark.execution.LateralVectorSearchExec
import org.apache.paimon.spark.format.PaimonFormatTable
import org.apache.paimon.spark.read.BaseScan
import org.apache.paimon.spark.utils.{CatalogUtils => SparkCatalogUtils}
import org.apache.paimon.table.{DataTable, FallbackReadFileStoreTable, FileStoreTable, FormatTable, Table => PaimonTable}
import org.apache.paimon.table.source.snapshot.TimeTravelUtil
import org.apache.paimon.utils.BranchManager

import org.apache.hadoop.fs.{Path => HadoopPath}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.analysis.NoSuchTableException
import org.apache.spark.sql.catalyst.catalog.CatalogUtils
import org.apache.spark.sql.catalyst.expressions.{AttributeSet, Literal}
import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, OverwriteByExpression, OverwritePartitionsDynamic, SetOperation, TableSpec, Union}
import org.apache.spark.sql.connector.catalog.{Identifier, Table, TableCatalog}
import org.apache.spark.sql.connector.expressions.Transform
import org.apache.spark.sql.connector.read.Scan
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanExec
import org.apache.spark.sql.execution.columnar.{InMemoryRelation, InMemoryTableScanExec}
import org.apache.spark.sql.execution.datasources.v2.{BatchScanExec, DataSourceV2Relation, DataSourceV2ScanRelation, FileScan, FileTable}
import org.apache.spark.sql.internal.SQLConf.PartitionOverwriteMode
import org.apache.spark.sql.internal.StaticSQLConf.WAREHOUSE_PATH
import org.apache.spark.sql.paimon.shims.SparkShimLoader
import org.apache.spark.sql.util.CaseInsensitiveStringMap

import scala.collection.JavaConverters._
import scala.util.Try

/** Shared trait for CreateTableAsSelect and ReplaceTableAsSelect strategies. */
trait PaimonTableAsSelectHelper {

  def spark: SparkSession

  protected def makeQualifiedDBObjectPath(location: String): String = {
    CatalogUtils.makeQualifiedDBObjectPath(
      spark.sharedState.conf.get(WAREHOUSE_PATH),
      location,
      spark.sharedState.hadoopConf)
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

  /** Pins reads of the replaced table to its snapshot before the replace truncates it. */
  class SnapshotPin private[PaimonTableAsSelectHelper] (
      catalog: TableCatalog,
      ident: Identifier,
      target: FileStoreTable,
      snapshotId: Long) {

    private val targetBranch = CoreOptions.branch(target.options())

    /**
     * Whether `relation` reads the latest snapshot of the target's branch. Throws for a read of
     * that branch in a scan mode that reads relative to the latest snapshot, which the replace
     * truncates, such as `latest-delta`.
     */
    def matches(
        relation: DataSourceV2Relation,
        readOptions: java.util.Map[String, String]): Boolean = {
      val readsBranch =
        isRelationOf(catalog, ident, Some(locationId(target.location())), relation) &&
          CoreOptions.branch(readOptions) == targetBranch &&
          !TimeTravelUtil.hasTimeTravelOptions(Options.fromMap(readOptions))
      // The table derives the mode from other scan options too, such as incremental-to-auto-tag.
      val effective = Options.fromMap(readOptions)
      CoreOptions.setDefaultValues(effective)
      val mode = new CoreOptions(effective).startupMode()
      if (!readsBranch || mode == StartupMode.INCREMENTAL) {
        false
      } else if (LatestModes.contains(mode)) {
        true
      } else {
        throw new UnsupportedOperationException(
          s"Cannot replace table $ident because the replacement query reads from the same table " +
            s"in scan mode '$mode', which reads relative to the latest snapshot that the replace " +
            "truncates. Write the query result to a temporary table first.")
      }
    }

    /** `columns` are the names of the target's columns that the query reads through the pin. */
    def pin(table: PaimonTable, columns: Seq[String]): PaimonTable = {
      // The fallback branch is read as of the pinned main snapshot's time, which can be older
      // than the latest snapshot the original query reads, so the pin would drop its newer rows.
      if (table.isInstanceOf[FallbackReadFileStoreTable]) {
        throw new UnsupportedOperationException(
          s"Cannot replace table $ident because the replacement query reads from the same table " +
            "and the table has a fallback branch, whose latest rows cannot be pinned. " +
            "Write the query result to a temporary table first.")
      }
      checkSameColumns(columns)
      val options = new java.util.HashMap[String, String]()
      // An explicit latest mode would reject the snapshot id.
      options.put(CoreOptions.SCAN_MODE.key(), StartupMode.FROM_SNAPSHOT.toString)
      options.put(CoreOptions.SCAN_SNAPSHOT_ID.key(), snapshotId.toString)
      table.copy(options)
    }

    // A read at the snapshot uses the snapshot's columns, see AbstractFileStoreTable.tryTimeTravel,
    // and every scan copies the table again, so a pin cannot keep the columns the query was
    // analyzed with. Reject a read of a column that is not the same one, with the same type, at
    // the snapshot, such as a column added, renamed or retyped after the last commit.
    private def checkSameColumns(columns: Seq[String]): Unit = {
      val snapshotSchemaId = target.snapshotManager().snapshot(snapshotId).schemaId()
      if (snapshotSchemaId != target.schema().id()) {
        val atSnapshot = target.schemaManager().schema(snapshotSchemaId).fields().asScala
        val current = target.schema().fields().asScala
        val changed = columns.distinct.filter {
          name =>
            // Metadata columns such as __paimon_file_path are not in the schema.
            current.find(_.name() == name).exists {
              field =>
                !atSnapshot.exists(
                  old =>
                    old.id() == field.id() && old.name() == name && old.`type`() == field.`type`())
            }
        }
        if (changed.nonEmpty) {
          throw new UnsupportedOperationException(
            s"Cannot replace table $ident because the replacement query reads from the same " +
              s"table columns ${changed.mkString(", ")}, which changed after the last commit, " +
              "so the rows it has to read cannot be pinned. " +
              "Write the query result to a temporary table first.")
        }
      }
    }
  }

  // The modes in which a batch scan reads the latest snapshot.
  private val LatestModes = Set(StartupMode.LATEST_FULL, StartupMode.LATEST)

  /** None when the target is missing, is not a data table, or has no snapshot. */
  def snapshotPin(catalog: TableCatalog, ident: Identifier): Option[SnapshotPin] = {
    val target =
      try {
        Some(catalog.loadTable(ident))
      } catch {
        case _: NoSuchTableException => None
      }
    target.collect { case sparkTable: SparkTable => sparkTable.getTable }.flatMap {
      case fileStoreTable: FileStoreTable =>
        Option(fileStoreTable.snapshotManager().latestSnapshotId())
          .map(id => new SnapshotPin(catalog, ident, fileStoreTable, id))
      case _ => None
    }
  }

  /**
   * Pin snapshot for self-referencing RTAS queries. When the query reads from the same table being
   * replaced, this rewrites the DataSourceV2Relation to pin it to the pre-truncation snapshot,
   * including relations inside subquery expressions. Relations of another branch and relations with
   * user-specified time travel options are left unchanged.
   */
  def pinSnapshotInQuery(
      catalog: TableCatalog,
      ident: Identifier,
      query: LogicalPlan): LogicalPlan = snapshotPin(catalog, ident) match {
    case Some(pin) =>
      val read = readAttributes(query)
      query.transformDownWithSubqueries {
        case r: DataSourceV2Relation =>
          r.table match {
            // The scan applies the relation's read options on top of the table's, see
            // PaimonSparkTableBase.newScanBuilder.
            case sparkTable: SparkTable
                if pin.matches(r, withReadOptions(sparkTable.getTable.options(), r.options)) =>
              val readMode = Option(r.options.get(CoreOptions.SCAN_MODE.key()))
              // `default` with the pinned snapshot id still reads that snapshot.
              if (readMode.exists(!_.equalsIgnoreCase(StartupMode.DEFAULT.toString))) {
                throw new UnsupportedOperationException(
                  s"Cannot replace table $ident because the replacement query reads from the " +
                    s"same table with '${CoreOptions.SCAN_MODE.key()}' in its read options, " +
                    "which would override the snapshot it has to read. " +
                    "Write the query result to a temporary table first.")
              }
              SparkShimLoader.shim.copyDataSourceV2Relation(
                r,
                SparkTable.of(
                  pin.pin(sparkTable.getTable, r.output.filter(read.contains).map(_.name))),
                r.output)
            case _ => r
          }
      }
    case None => query
  }

  /**
   * The attributes the query reads: its output, the references of every node, and the outputs of
   * the children of a set operation, which match their columns by position, not by reference.
   */
  private def readAttributes(query: LogicalPlan): AttributeSet = {
    val read = query.collectWithSubqueries {
      case u: Union => AttributeSet(u.children.flatMap(_.output))
      case s: SetOperation => AttributeSet(s.children.flatMap(_.output))
      case node => node.references
    }
    read.foldLeft(query.outputSet)(_ ++ _)
  }

  private def withReadOptions(
      tableOptions: java.util.Map[String, String],
      readOptions: CaseInsensitiveStringMap): java.util.Map[String, String] = {
    val options = new java.util.HashMap[String, String](tableOptions)
    options.putAll(readOptions.asCaseSensitiveMap())
    options
  }

  /**
   * Whether the query reads the table, including through subquery expressions and cached plans.
   * Besides the target's own name, a branch or system table of it such as `t$branch_b` or `t$files`
   * matches by name, and another name of the same Paimon data or format table matches by location.
   */
  def readsTable(catalog: TableCatalog, ident: Identifier, query: LogicalPlan): Boolean = {
    val target = new TargetReads(catalog, ident)
    // Spark 3.2 and 3.3 plan the replace from the optimized query, where scans are
    // DataSourceV2ScanRelation and cached reads are InMemoryRelation.
    query
      .collectWithSubqueries {
        case r: DataSourceV2Relation => target.reads(r)
        case s: DataSourceV2ScanRelation => target.reads(s.relation)
        case l: LateralVectorSearch => target.isTable(l.innerTable)
        case m: InMemoryRelation => scansTable(m.cachedPlan, target.readsInPlan)
      }
      .contains(true)
  }

  /**
   * Rejects reads of the table that no snapshot pin reaches, because they read it when the query
   * runs, after the in-place replace truncates it: a lateral vector search over it, a system table
   * of it such as `t$snapshots`, and on Spark 3.2 and 3.3 a cached plan that reads it this way or
   * through a scan with a runtime filter, which plans the splits again when the cache is filled.
   */
  def checkInPlaceReads(catalog: TableCatalog, ident: Identifier, query: LogicalPlan): Unit = {
    val target = new TargetReads(catalog, ident)
    // Each read is paired with whether uncaching it is a way out.
    val reads = query.collectWithSubqueries {
      case l: LateralVectorSearch
          if target.isTable(l.innerTable) && target.isMainBranch(l.innerTable) =>
        ("through a lateral vector search", false)
      case r: DataSourceV2Relation if target.isSystemTable(r) =>
        (s"through ${relationName(r)}", false)
      case s: DataSourceV2ScanRelation if target.isSystemTable(s.relation) =>
        (s"through ${relationName(s.relation)}", false)
      case m: InMemoryRelation if scansTable(m.cachedPlan, target.readsInPlanAfterTruncate) =>
        ("through a cached plan", true)
    }
    reads.headOption.foreach {
      case (read, cached) =>
        val hint = if (cached) "Uncache it, or write" else "Write"
        throw new UnsupportedOperationException(
          s"Cannot replace table $ident because the replacement query reads from the same table " +
            s"$read, which is read after the replace truncates the table. " +
            s"$hint the query result to a temporary table first.")
    }
  }

  /** Recognizes relations and scans that read the target table. */
  private class TargetReads(catalog: TableCatalog, ident: Identifier) {

    private val target: Option[Table] =
      try {
        Some(catalog.loadTable(ident))
      } catch {
        case _: NoSuchTableException => None
      }

    private val location: Option[Path] = target.flatMap(tableLocation)

    // Another catalog can reach the same storage under a differently spelled path.
    private val locationKey: Option[String] = location.map(locationId)

    /** The replace truncates the main branch, the catalog rejects a branch target. */
    def isMainBranch(table: PaimonTable): Boolean =
      BranchManager.isMainBranch(CoreOptions.branch(table.options()))

    // An engine format table is a Spark FileTable; compare its location with the qualified roots
    // of a file scan without listing the table.
    private lazy val qualifiedRoot: Option[HadoopPath] = target match {
      case Some(_: FileTable) =>
        val formatTable = catalog match {
          case paimon: WithPaimonCatalog =>
            Try(
              paimon
                .paimonCatalog()
                .getTable(
                  SparkCatalogUtils.toIdentifier(ident, paimon.paimonCatalogName()))).toOption
          case _ => None
        }
        formatTable.collect { case table: FormatTable => table }.flatMap {
          table => qualify(new HadoopPath(table.location()))
        }
      case _ => None
    }

    private def qualify(path: HadoopPath): Option[HadoopPath] =
      Try(
        path
          .getFileSystem(SparkSession.active.sessionState.newHadoopConf())
          .makeQualified(path)).toOption

    def reads(relation: DataSourceV2Relation): Boolean =
      isRelationOf(catalog, ident, locationKey, relation) ||
        isBranchOrSystemTableOf(catalog, ident, locationKey, relation)

    def isTable(table: PaimonTable): Boolean =
      locationKey.isDefined && paimonTableLocation(table).map(locationId) == locationKey

    /** A system table of the main branch, which no pin applies to. */
    def isSystemTable(relation: DataSourceV2Relation): Boolean =
      isBranchOrSystemTableOf(catalog, ident, locationKey, relation) &&
        tableLocation(relation.table).isEmpty &&
        relation.identifier.exists {
          other =>
            Try(new PaimonIdentifier("", other.name)).toOption.exists(
              id => id.isSystemTable && BranchManager.isMainBranch(id.getBranchNameOrDefault))
        }

    /**
     * A system table of the main branch in a physical scan, matched by name. Some, such as
     * `t$snapshots`, are named after the table directory on every branch, and no scan carries its
     * database, so a system table of another branch or of a same-named table can match too.
     */
    private def isSystemTableScan(scan: Scan): Boolean = scan match {
      case paimonScan: BaseScan if paimonTableLocation(paimonScan.table).isEmpty =>
        Try {
          val id = new PaimonIdentifier("", paimonScan.table.name())
          val name = id.getTableName
          id.isSystemTable && BranchManager.isMainBranch(id.getBranchNameOrDefault) &&
          (sameName(catalog, name, ident.name) || location.exists(_.getName == name))
        }.getOrElse(false)
      case _ => false
    }

    private def scansMainBranch(scan: Scan): Boolean = scan match {
      case paimonScan: BaseScan => isTable(paimonScan.table) && isMainBranch(paimonScan.table)
      case other => scans(other)
    }

    /** Whether a node of a cached physical plan reads the target. */
    val readsInPlan: PartialFunction[SparkPlan, Boolean] = {
      case scan: BatchScanExec => scans(scan.scan) || isSystemTableScan(scan.scan)
      case lateral: LateralVectorSearchExec => isTable(lateral.innerTable)
    }

    /** Whether a node of a cached physical plan reads the main branch only when the cache fills. */
    val readsInPlanAfterTruncate: PartialFunction[SparkPlan, Boolean] = {
      case scan: BatchScanExec =>
        (scan.runtimeFilters.nonEmpty && scansMainBranch(scan.scan)) ||
        isSystemTableScan(scan.scan)
      case lateral: LateralVectorSearchExec =>
        isTable(lateral.innerTable) && isMainBranch(lateral.innerTable)
    }

    private def scans(scan: Scan): Boolean = scan match {
      case paimonScan: BaseScan => isTable(paimonScan.table)
      case fileScan: FileScan =>
        // A streaming sink's metadata log index keeps the root as given, so qualify both sides.
        qualifiedRoot.exists(root => fileScan.fileIndex.rootPaths.exists(qualify(_).contains(root)))
      case _ => false
    }
  }

  /**
   * Identifies a location so that spellings Paimon resolves to the same directory compare equal,
   * such as `/w/db.db/t`, `file:/w/db.db/t` and `file:///w/db.db/t`, or a host name in another
   * case. Like `FileIO.get`, a path without a scheme is local; the Hadoop default file system is
   * not consulted, so a local path and a path on another file system never match.
   */
  private def locationId(path: Path): String = {
    val uri = path.toUri
    val scheme = Option(uri.getScheme).getOrElse("file").toLowerCase(java.util.Locale.ROOT)
    val authority = Option(uri.getAuthority).getOrElse("").toLowerCase(java.util.Locale.ROOT)
    s"$scheme://$authority${uri.getPath}"
  }

  /** `location` is the target's [[locationId]]. */
  private def isRelationOf(
      catalog: TableCatalog,
      ident: Identifier,
      location: Option[String],
      relation: DataSourceV2Relation): Boolean = {
    (relation.catalog.contains(catalog) && relation.identifier.contains(ident)) ||
    (location.isDefined && tableLocation(relation.table).map(locationId) == location)
  }

  /**
   * Whether the relation is a branch or system table of the target. Through the target's own
   * catalog this is decided by name. Through another catalog, the base table of the relation is
   * loaded and compared by location, because two catalogs can share the same storage.
   */
  private def isBranchOrSystemTableOf(
      catalog: TableCatalog,
      ident: Identifier,
      location: Option[String],
      relation: DataSourceV2Relation): Boolean = {
    relation.catalog match {
      case Some(other) if other == catalog =>
        relation.identifier.exists {
          id =>
            id.namespace.length == ident.namespace.length &&
            id.namespace.zip(ident.namespace).forall { case (a, b) => sameName(catalog, a, b) } &&
            Try(new PaimonIdentifier("", id.name).getTableName).toOption
              .exists(sameName(catalog, _, ident.name))
        }
      case Some(other: TableCatalog) if location.isDefined =>
        relation.identifier.exists {
          id =>
            id.name.contains("$") && Try {
              val base = Identifier.of(id.namespace, new PaimonIdentifier("", id.name).getTableName)
              tableLocation(other.loadTable(base)).map(locationId)
            }.toOption.flatten == location
        }
      case _ => false
    }
  }

  /** Compares names the way the Paimon catalog behind `catalog` does. */
  private def sameName(catalog: TableCatalog, a: String, b: String): Boolean = {
    val caseSensitive = catalog match {
      case paimon: WithPaimonCatalog => paimon.paimonCatalog().caseSensitive()
      case _ => true
    }
    if (caseSensitive) a == b else a.equalsIgnoreCase(b)
  }

  // Spark 4 qualifies the relation name with the catalog and namespace; keep messages the same.
  private def relationName(relation: DataSourceV2Relation): String =
    relation.identifier.map(_.name).getOrElse(relation.name)

  private def tableLocation(table: Table): Option[Path] = table match {
    case sparkTable: SparkTable => paimonTableLocation(sparkTable.getTable)
    case formatTable: PaimonFormatTable => paimonTableLocation(formatTable.table)
    case _ => None
  }

  private def paimonTableLocation(table: PaimonTable): Option[Path] = table match {
    case dataTable: DataTable => Some(dataTable.location())
    case formatTable: FormatTable => Some(new Path(formatTable.location()))
    case _ => None
  }

  private def scansTable(plan: SparkPlan, isTarget: PartialFunction[SparkPlan, Boolean]): Boolean =
    plan
      .collectWithSubqueries {
        case cached: InMemoryTableScanExec => scansTable(cached.relation.cachedPlan, isTarget)
        case adaptive: AdaptiveSparkPlanExec => scansTable(adaptive.inputPlan, isTarget)
        case node if isTarget.isDefinedAt(node) => isTarget(node)
      }
      .contains(true)

  /**
   * Marks a replace whose query reads the table, so that [[SparkCatalog]] rejects it rather than
   * dropping and re-creating the table when the catalog cannot replace it in place.
   */
  def markReadsTable(properties: Map[String, String]): Map[String, String] =
    properties + (SparkCatalog.REPLACE_READS_TABLE -> "true")

  // Spark 3.2 does not define TableSpec, so this cannot overload markReadsTable. TableSpec also
  // differs across Spark versions, so copy it through the shim.
  def markSpecReadsTable(tableSpec: TableSpec): TableSpec =
    SparkShimLoader.shim.copyTableSpec(
      tableSpec,
      Map(SparkCatalog.REPLACE_READS_TABLE -> "true"),
      tableSpec.location)

  def checkNonAtomicSelfReference(
      catalog: TableCatalog,
      ident: Identifier,
      query: LogicalPlan): Unit = {
    if (readsTable(catalog, ident, query)) {
      throw new UnsupportedOperationException(
        s"Cannot replace table $ident because the replacement query reads from the same table " +
          "and the requested table definition requires a non-atomic drop-and-create. " +
          "Write the query result to a temporary table first, or keep the existing provider, " +
          "table type, and partitioning.")
    }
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

  def canAtomicReplace(
      catalog: SparkBaseCatalog,
      ident: Identifier,
      tableSpec: TableSpec,
      parts: Seq[Transform]): Boolean =
    canAtomicReplace(catalog, ident, tableSpec.provider, tableSpec.properties, parts)

  // Spark 3.2 does not define TableSpec.
  def canAtomicReplace(
      catalog: SparkBaseCatalog,
      ident: Identifier,
      provider: Option[String],
      properties: Map[String, String],
      parts: Seq[Transform]): Boolean = {
    try {
      val existing = catalog.loadTable(ident)
      if (!existing.isInstanceOf[SparkTable]) return false
      val existingProvider =
        Option(existing.properties().get(TableCatalog.PROP_PROVIDER)).getOrElse(SparkSource.NAME)
      val targetProvider = provider.getOrElse(SparkSource.NAME)
      if (!existingProvider.equalsIgnoreCase(targetProvider)) return false
      val existingType = Options.fromMap(existing.properties()).get(TYPE)
      val targetType = Options.fromMap(properties.asJava).get(TYPE)
      if (existingType != targetType) return false
      val existingParts = existing.partitioning().toSeq
      existingParts.size == parts.size &&
      existingParts.zip(parts).forall { case (a, b) => a.toString == b.toString }
    } catch {
      case _: NoSuchTableException => true
    }
  }
}
