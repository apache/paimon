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
import org.apache.paimon.Snapshot
import org.apache.paimon.catalog.{Identifier => PaimonIdentifier}
import org.apache.paimon.fs.{FileIO, HadoopOptionsProvider, Path, ResolvingFileIO}
import org.apache.paimon.fs.cache.CachingFileIO
import org.apache.paimon.iceberg.IcebergOptions
import org.apache.paimon.options.Options
import org.apache.paimon.spark.{SparkCatalog, SparkGenericCatalog, SparkMaterializedViewTable, SparkObjectTable, SparkSource, SparkTable}
import org.apache.paimon.spark.catalog.{SparkBaseCatalog, WithPaimonCatalog}
import org.apache.paimon.spark.catalyst.plans.logical.LateralVectorSearch
import org.apache.paimon.spark.execution.LateralVectorSearchExec
import org.apache.paimon.spark.format.PaimonFormatTable
import org.apache.paimon.spark.read.{BaseScan, PaimonTableScan}
import org.apache.paimon.spark.utils.{CatalogUtils => SparkCatalogUtils}
import org.apache.paimon.table.`object`.ObjectTable
import org.apache.paimon.table.{DataTable, FallbackReadFileStoreTable, FileStoreTable, FormatTable, FullTextSearchTable, HybridSearchTable, Table => PaimonTable, VectorSearchTable}
import org.apache.paimon.table.source.snapshot.TimeTravelUtil
import org.apache.paimon.table.system.{AuditLogTable, BucketsTable, CompactBucketsTable, FileIndexesTable, FileKeyRangesTable, FileMonitorTable, FilesTable, ManifestsTable, OptionsTable, PartitionsTable, ReadOptimizedTable, RowRangesTable, RowTrackingTable, SchemasTable, SnapshotsTable, StatisticTable, TableIndexesTable}
import org.apache.paimon.utils.BranchManager

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FileSystem, Path => HadoopPath}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.analysis.NoSuchTableException
import org.apache.spark.sql.catalyst.catalog.CatalogUtils
import org.apache.spark.sql.catalyst.expressions.{AttributeSet, Exists, ListQuery, Literal, ScalarSubquery => LogicalScalarSubquery, SubqueryExpression}
import org.apache.spark.sql.catalyst.optimizer.{ColumnPruning, PushdownPredicatesAndPruneColumnsForCTEDef}
import org.apache.spark.sql.catalyst.plans.logical.{CTERelationDef, CTERelationRef, LogicalPlan, OverwriteByExpression, OverwritePartitionsDynamic, Project, SetOperation, TableSpec, Union}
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

import java.net.URI
import java.nio.file.Paths
import java.util.{Collections, Locale}

import scala.annotation.tailrec
import scala.collection.JavaConverters._
import scala.util.Try
import scala.util.control.NonFatal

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
      snapshotId: Option[Long]) {

    private val targetBranch = target.snapshotManager().branch()
    private val targetLocation = paimonTableLocation(target).map(_.key)

    private def snapshotBeforeReplace: Option[Snapshot] =
      snapshotId.map(id => target.snapshotManager().snapshot(id))

    /**
     * Selects the snapshot to pin for reads of the target's branch. A selector that can move after
     * truncation must be resolved first, or the replace must be rejected.
     */
    def snapshotForRead(
        relation: DataSourceV2Relation,
        table: DataTable,
        readOptions: java.util.Map[String, String],
        preflightIncremental: => Unit): Option[Snapshot] = {
      if (
        !isRelationOf(catalog, ident, targetLocation, relation) ||
        BranchManager.normalizeBranch(CoreOptions.branch(readOptions)) != targetBranch
      ) {
        return None
      }
      // The table derives the mode from other scan options too, such as incremental-to-auto-tag.
      val effective = Options.fromMap(readOptions)
      CoreOptions.setDefaultValues(effective)
      // The batch scan checks this override before its ordinary startup mode.
      effective.get(CoreOptions.STREAM_SCAN_MODE) match {
        case CoreOptions.StreamScanMode.FILE_MONITOR if !table.isInstanceOf[FileMonitorTable] =>
          return snapshotBeforeReplace
        case CoreOptions.StreamScanMode.NONE =>
        case mode =>
          throw new UnsupportedOperationException(
            s"Cannot replace table $ident because the replacement query reads from the same " +
              s"table in stream scan mode '$mode', which cannot be pinned for a batch read.")
      }
      val options = new CoreOptions(effective)
      val mode = options.startupMode()
      mode match {
        case StartupMode.LATEST_FULL | StartupMode.LATEST =>
          snapshotBeforeReplace
        case StartupMode.FROM_TIMESTAMP =>
          // The batch scanner accepts the legacy alias for the millisecond timestamp.
          Option(options.scanTimestampMills()).foreach {
            millis => effective.set(CoreOptions.SCAN_TIMESTAMP_MILLIS, millis)
          }
          Some(resolveSnapshot(effective))
        case StartupMode.FROM_SNAPSHOT if usesWatermark(options) =>
          Some(resolveSnapshot(effective))
        case StartupMode.FROM_SNAPSHOT | StartupMode.FROM_SNAPSHOT_FULL =>
          // A missing explicit snapshot could be created by the truncate itself.
          resolveSnapshot(effective)
          None
        case StartupMode.INCREMENTAL
            if effective.contains(CoreOptions.INCREMENTAL_BETWEEN) ||
              (effective.contains(CoreOptions.INCREMENTAL_TO_AUTO_TAG) &&
                !effective.contains(CoreOptions.INCREMENTAL_BETWEEN_TIMESTAMP)) =>
          // Match the batch scanner's precedence. Truncation does not maintain auto tags.
          checkIncrementalBounds(effective, preflightIncremental)
          None
        case _ =>
          throw new UnsupportedOperationException(
            s"Cannot replace table $ident because the replacement query reads from the same table " +
              s"in scan mode '$mode', which reads relative to the latest snapshot that the " +
              "replace truncates. Write the query result to a temporary table first.")
      }
    }

    private def resolveSnapshot(options: Options): Snapshot = {
      try {
        TimeTravelUtil
          .tryTravelToSnapshot(options, target.snapshotManager(), target.tagManager())
          .orElseThrow(() => new IllegalArgumentException("Missing snapshot selector."))
      } catch {
        case NonFatal(e) =>
          throw new UnsupportedOperationException(
            s"Cannot replace table $ident because the replacement query reads from the same " +
              "table and cannot resolve its snapshot before truncation.",
            e)
      }
    }

    private def checkIncrementalBounds(options: Options, preflight: => Unit): Unit =
      validateIncrementalRead {
        if (snapshotId.isEmpty && options.contains(CoreOptions.INCREMENTAL_BETWEEN)) {
          // Numeric bounds are normally validated only after the batch scanner finds a snapshot.
          val bounds = new CoreOptions(options).incrementalBetween()
          val sameSnapshot = Try(bounds.getLeft.toLong == bounds.getRight.toLong).getOrElse(false)
          require(
            sameSnapshot || (target.tagManager().tagExists(bounds.getLeft) &&
              target.tagManager().tagExists(bounds.getRight)),
            "The table has no snapshots for its incremental bounds."
          )
        }
        preflight
      }

    def validateIncrementalRead(preflight: => Unit): Unit = {
      try {
        preflight
      } catch {
        case NonFatal(e) =>
          throw new UnsupportedOperationException(
            s"Cannot replace table $ident because the replacement query reads from the same " +
              "table and its incremental bounds cannot be resolved before truncation.",
            e
          )
      }
    }

    def preflightIncrementalScan(input: Scan): Unit = input match {
      case scan: BaseScan
          if scan.coreOptions.startupMode() == StartupMode.INCREMENTAL &&
            targetLocation.isDefined && paimonTableLocation(scan.table).map(
              _.key) == targetLocation &&
            BranchManager.normalizeBranch(
              CoreOptions.branch(scan.table.options())) == targetBranch =>
        scan.planIncrementalPreflight()
      case _ =>
    }

    private def usesWatermark(options: CoreOptions): Boolean =
      options.scanSnapshotId() == null && options.scanTagName() == null &&
        (options.scanWatermark() != null ||
          Option(options.scanVersion()).exists(
            version => version.startsWith("watermark-") && !target.tagManager().tagExists(version)))

    /** `columns` are the names of the target's columns that the query reads through the pin. */
    def pin(table: DataTable, snapshot: Snapshot, columns: Seq[String]): DataTable = {
      // The fallback branch is read as of the pinned main snapshot's time, which can be older
      // than the latest snapshot the original query reads, so the pin would drop its newer rows.
      if (
        target.isInstanceOf[FallbackReadFileStoreTable] ||
        otherReadBranches(table).nonEmpty
      ) {
        throw new UnsupportedOperationException(
          s"Cannot replace table $ident because the replacement query reads from the same table " +
            "and the table has a fallback branch, whose latest rows cannot be pinned. " +
            "Write the query result to a temporary table first.")
      }
      val options = new java.util.HashMap[String, String]()
      options.put(CoreOptions.SCAN_TIMESTAMP.key(), null)
      options.put(CoreOptions.SCAN_TIMESTAMP_MILLIS.key(), null)
      CoreOptions.SCAN_TIMESTAMP_MILLIS.fallbackKeys().asScala.foreach {
        key => options.put(key.getKey, null)
      }
      options.put(CoreOptions.SCAN_VERSION.key(), null)
      options.put(CoreOptions.SCAN_TAG_NAME.key(), null)
      options.put(CoreOptions.SCAN_WATERMARK.key(), null)
      options.put(CoreOptions.STREAM_SCAN_MODE.key(), null)
      // An explicit latest mode would reject the snapshot id.
      options.put(CoreOptions.SCAN_MODE.key(), StartupMode.FROM_SNAPSHOT.toString)
      options.put(CoreOptions.SCAN_SNAPSHOT_ID.key(), snapshot.id().toString)
      // A relation can override the branch of its underlying table at scan time.
      val onBranch =
        if (table.snapshotManager().branch() == targetBranch) table
        else table.copy(Collections.singletonMap(CoreOptions.BRANCH.key(), targetBranch))
      val pinned = onBranch.copy(options).asInstanceOf[DataTable]
      checkSameColumns(table, pinned, columns)
      pinned
    }

    // Copying a table at an explicit snapshot also restores that snapshot's schema. Preserve the
    // type and ID of the columns Spark has already resolved, including for system tables.
    private def checkSameColumns(
        table: DataTable,
        pinned: DataTable,
        columns: Seq[String]): Unit = {
      if (table.rowType() != pinned.rowType()) {
        val current = table.rowType().getFields.asScala
        val atSnapshot = pinned.rowType().getFields.asScala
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

  /** Even a target without a snapshot needs to validate reads with explicit snapshot selectors. */
  def snapshotPin(catalog: TableCatalog, ident: Identifier): Option[SnapshotPin] = {
    val target =
      try {
        Some(catalog.loadTable(ident))
      } catch {
        case _: NoSuchTableException => None
      }
    target.collect { case sparkTable: SparkTable => sparkTable.getTable }.flatMap {
      case fileStoreTable: FileStoreTable =>
        val latest = Option(fileStoreTable.snapshotManager().latestSnapshotId()).map(_.longValue())
        Some(new SnapshotPin(catalog, ident, fileStoreTable, latest))
      case _ => None
    }
  }

  /**
   * Pin snapshot for self-referencing RTAS queries. When the query reads from the same table being
   * replaced, this rewrites the DataSourceV2Relation to pin it to the pre-truncation snapshot,
   * including relations inside subquery expressions. Reads confined to other branches and reads of
   * a fixed snapshot or tag already have stable bindings.
   */
  def pinSnapshotInQuery(
      spark: SparkSession,
      catalog: TableCatalog,
      ident: Identifier,
      query: LogicalPlan): LogicalPlan = snapshotPin(catalog, ident) match {
    case Some(pin) =>
      val pruned = pruneCteReadColumns(query, spark.sessionState.conf.optimizerMaxIterations)
      val read = readAttributes(pruned)
      var needsIncrementalPreflight = false
      val pinnedQuery = query.transformDownWithSubqueries {
        case r: DataSourceV2Relation =>
          r.table match {
            // The scan applies the relation's read options on top of the table's, see
            // PaimonSparkTableBase.newScanBuilder.
            case SparkTable(table: DataTable) =>
              val columns = r.output.filter(read.contains).map(_.name)
              pin
                .snapshotForRead(
                  r,
                  table,
                  withReadOptions(table.options(), r.options), {
                    needsIncrementalPreflight = true
                  })
                .map {
                  snapshot =>
                    val readOptions = Options.fromMap(r.options.asCaseSensitiveMap())
                    val readMode = readOptions.get(CoreOptions.SCAN_MODE)
                    val streamMode = readOptions.get(CoreOptions.STREAM_SCAN_MODE)
                    // An option on the relation is applied again after the table is pinned.
                    if (
                      readMode != StartupMode.DEFAULT ||
                      streamMode != CoreOptions.StreamScanMode.NONE ||
                      readOptions.contains(CoreOptions.SCAN_TIMESTAMP_MILLIS) ||
                      TimeTravelUtil.hasTimeTravelOptions(readOptions)
                    ) {
                      throw new UnsupportedOperationException(
                        s"Cannot replace table $ident because the replacement query reads from the same " +
                          "table with settings in its read options that would override its pinned snapshot. " +
                          "Write the query result to a temporary table first.")
                    }
                    SparkShimLoader.shim.copyDataSourceV2Relation(
                      r,
                      SparkTable.of(pin.pin(table, snapshot, columns)),
                      r.output)
                }
                .getOrElse(r)
            case _ => r
          }
      }
      if (needsIncrementalPreflight) {
        pin.validateIncrementalRead {
          // Pinning can change cache matches. Check the source plan that the writer will receive.
          spark.sessionState
            .executePlan(pinnedQuery)
            .optimizedPlan
            .collectWithSubqueries {
              case scan: DataSourceV2ScanRelation => Seq(scan.scan)
              case cached: InMemoryRelation =>
                collectCachedPlanNodes(
                  cached.cachedPlan,
                  {
                    case scan: BatchScanExec if scan.runtimeFilters.nonEmpty => scan.scan
                  })
            }
            .flatten
            .foreach(pin.preflightIncrementalScan)
        }
      }
      pinnedQuery
    case None => query
  }

  // CTEs can refer to earlier definitions; repeat pruning as their required columns narrow.
  @tailrec
  private def pruneCteReadColumns(query: LogicalPlan, iterations: Int): LogicalPlan = {
    val pruned = pruneReadColumns(PushdownPredicatesAndPruneColumnsForCTEDef(query))
    if (iterations <= 1 || pruned.fastEquals(query)) pruned
    else pruneCteReadColumns(pruned, iterations - 1)
  }

  private def pruneReadColumns(query: LogicalPlan): LogicalPlan =
    ColumnPruning(query).transformAllExpressions {
      case exists: Exists if exists.plan.output.nonEmpty =>
        exists.withNewPlan(pruneReadColumns(Project(Nil, exists.plan)))
      case subquery: SubqueryExpression =>
        subquery.withNewPlan(pruneReadColumns(subquery.plan))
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
    val subqueryOutputs = query.collectWithSubqueries {
      case node =>
        node.expressions
          .flatMap(_.collect {
            case subquery: LogicalScalarSubquery => subquery.plan.output
            case subquery: ListQuery => subquery.plan.output
          })
          .flatten
    }.flatten
    val referenced = read.foldLeft(query.outputSet ++ AttributeSet(subqueryOutputs))(_ ++ _)
    val cteOutputs = query.collectWithSubqueries {
      case definition: CTERelationDef => definition.id -> definition.output
    }.toMap
    val cteAttributes = query.collectWithSubqueries {
      case ref: CTERelationRef => ref.output.zip(cteOutputs.getOrElse(ref.cteId, Nil))
    }.flatten

    // Spark can give each use of a CTE distinct attribute IDs during deduplication.
    @tailrec
    def includeDefinitions(attributes: AttributeSet): AttributeSet = {
      val expanded = attributes ++ AttributeSet(cteAttributes.collect {
        case (reference, definition) if attributes.contains(reference) => definition
      })
      if (expanded.size == attributes.size) expanded else includeDefinitions(expanded)
    }

    includeDefinitions(referenced)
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
      case l: LateralVectorSearch if target.readsMainBranch(l.innerTable) =>
        ("through a lateral vector search", false)
      case r: DataSourceV2Relation if target.isRankedSearch(r) =>
        ("through a ranked search", false)
      case s: DataSourceV2ScanRelation if target.isRankedSearch(s.relation) =>
        ("through a ranked search", false)
      case r: DataSourceV2Relation if target.readsMainThroughOtherBranch(r) =>
        ("through another branch that also reads it", false)
      case s: DataSourceV2ScanRelation if target.scanReadsMainThroughOtherBranch(s.scan) =>
        ("through another branch that also reads it", false)
      case r: DataSourceV2Relation if target.isSystemTable(r) =>
        (s"through ${relationName(r)}", false)
      case s: DataSourceV2ScanRelation if target.isSystemTable(s.relation, Some(s.scan)) =>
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

    // A missing session-selected branch can hide main or load a Spark V1 fallback table.
    private val location: Option[TableLocation] =
      target.flatMap(tableLocation).orElse(rawCatalogLocation(catalog, ident))

    // Another catalog can reach the same storage under a differently spelled path.
    private val locationKey: Option[LocationKey] = location.map(_.key)

    /** The catalog only replaces the main branch. */
    private def isMainBranch(branch: String): Boolean =
      BranchManager.isMainBranch(BranchManager.normalizeBranch(branch))

    private def readsMainAsSecondary(table: PaimonTable): Boolean =
      otherReadBranches(table).exists(isMainBranch)

    def readsMainBranch(table: PaimonTable): Boolean =
      isTable(table) && (isMainBranch(CoreOptions.branch(table.options())) ||
        readsMainAsSecondary(table))

    private def readsMainThroughOtherBranch(table: PaimonTable, branch: String): Boolean =
      isTable(table) && !isMainBranch(branch) && readsMainAsSecondary(table)

    def readsMainThroughOtherBranch(relation: DataSourceV2Relation): Boolean =
      relation.table match {
        case SparkTable(table: DataTable) =>
          readsMainThroughOtherBranch(
            table,
            CoreOptions.branch(withReadOptions(table.options(), relation.options)))
        case _ => false
      }

    def scanReadsMainThroughOtherBranch(scan: Scan): Boolean = scan match {
      case paimonScan: BaseScan =>
        readsMainThroughOtherBranch(
          paimonScan.table,
          CoreOptions.branch(paimonScan.table.options()))
      case _ => false
    }

    def isRankedSearch(relation: DataSourceV2Relation): Boolean = relation.table match {
      case SparkTable(table) => searchOrigin(table).exists(readsMainBranch)
      case _ => false
    }

    private lazy val formatRoot: Option[LocationKey] = target match {
      case Some(_: FileTable) | Some(_: PaimonFormatTable) => location.map(_.key)
      case _ => None
    }

    def reads(relation: DataSourceV2Relation): Boolean =
      isRelationOf(catalog, ident, locationKey, relation) ||
        isBranchOrSystemTableOf(catalog, ident, locationKey, relation)

    def isTable(table: PaimonTable): Boolean =
      locationKey.isDefined && paimonTableLocation(table).map(_.key) == locationKey

    /** A system table that reads the main branch after the truncate. */
    def isSystemTable(relation: DataSourceV2Relation, scan: Option[Scan] = None): Boolean =
      relation.table match {
        case SparkTable(table) if systemTableBase(table).isDefined =>
          val readTable = scan.collect { case paimonScan: BaseScan => paimonScan.table }.getOrElse {
            if (relation.options.containsKey(CoreOptions.BRANCH.key())) {
              table.copy(relation.options.asCaseSensitiveMap())
            } else {
              table
            }
          }
          systemTableReadsMain(readTable)
        case _ =>
          isBranchOrSystemTableOf(catalog, ident, locationKey, relation) &&
          tableLocation(relation.table).isEmpty &&
          relation.identifier.exists {
            other =>
              Try(new PaimonIdentifier("", other.name)).toOption.exists(
                id =>
                  id.isSystemTable &&
                    (isMainBranch(id.getBranchNameOrDefault) ||
                      Option(relation.options.get(CoreOptions.BRANCH.key())).exists(isMainBranch)))
          }
      }

    private def systemTableReadsMain(table: PaimonTable): Boolean =
      systemTableBase(table).exists {
        base =>
          table match {
            // These tables use the primary side's snapshot manager or snapshot reader directly.
            case _: BucketsTable | _: ManifestsTable | _: OptionsTable | _: RowRangesTable |
                _: SchemasTable | _: SnapshotsTable | _: StatisticTable | _: TableIndexesTable =>
              isTable(base) && isMainBranch(base.snapshotManager().branch())
            case _ => readsMainBranch(base)
          }
      }

    /**
     * A system table of the main branch in a physical scan. System tables without backing locations
     * can only be matched by name, so same-named tables may match as well.
     */
    private def isSystemTableScan(scan: Scan): Boolean = scan match {
      case paimonScan: BaseScan =>
        val table = paimonScan.table
        if (systemTableBase(table).isDefined) {
          systemTableReadsMain(table)
        } else if (paimonTableLocation(table).isEmpty) {
          Try {
            val id = new PaimonIdentifier("", table.name())
            val name = id.getTableName
            id.isSystemTable && isMainBranch(id.getBranchNameOrDefault) &&
            (sameName(catalog, name, ident.name) || location.exists(_.path.getName == name))
          }.getOrElse(false)
        } else {
          false
        }
      case _ => false
    }

    private def scansMainBranch(scan: Scan): Boolean = scan match {
      case paimonScan: BaseScan => readsMainBranch(paimonScan.table)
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
      case lateral: LateralVectorSearchExec => readsMainBranch(lateral.innerTable)
    }

    private def scans(scan: Scan): Boolean = scan match {
      case paimonScan: PaimonTableScan => isTable(paimonScan.table)
      case fileScan: FileScan =>
        // A streaming sink's metadata log index keeps the root as given, so qualify both sides.
        formatRoot.exists {
          root =>
            val conf = SparkFormatTable.scanHadoopConf(fileScan)
            fileScan.fileIndex.rootPaths.exists(path => engineLocation(path, conf).key == root)
        }
      case _ => false
    }
  }

  private case class LocationKey(uri: String, s3Endpoint: Option[String])

  private[execution] case class S3Address(resource: String, endpoint: Option[String])

  private case class TableLocation(
      path: Path,
      fileIO: Option[FileIO],
      engineConf: Option[Configuration] = None) {

    /**
     * Use the same identity for local paths and symlinks, and for Paimon's S3 scheme aliases. The
     * same S3 bucket and path can exist independently on different endpoints.
     */
    lazy val key: LocationKey = {
      val uri = path.toUri
      val scheme = Option(uri.getScheme).getOrElse("file").toLowerCase(Locale.ROOT) match {
        case "s3a" => "s3"
        case other => other
      }
      val authority =
        if (scheme == "hdfs") {
          effectiveHdfsAuthority(
            uri,
            engineConf.map(FileSystem.getDefaultUri).orElse {
              fileIO.flatMap(hadoopOptions(_, path)).flatMap {
                options =>
                  Option(options.get(FileSystem.FS_DEFAULT_NAME_KEY))
                    .orElse(Option(options.get("fs.default.name")))
                    .flatMap(value => Try(new URI(value.trim)).toOption)
              }
            }
          )
        } else {
          Option(uri.getAuthority).getOrElse("").toLowerCase(Locale.ROOT)
        }
      val pathString = uri.getPath
      val resolvedPath = if (scheme == "file" && authority.isEmpty) {
        Try(Paths.get(pathString).toRealPath().toString).getOrElse(pathString)
      } else {
        pathString
      }
      if (scheme == "s3") {
        val address = engineConf
          .map(effectiveS3Address(_, authority))
          .getOrElse(
            effectiveS3Address(
              fileIO.flatMap(hadoopOptions(_, path)).getOrElse(new Options()),
              authority))
        LocationKey(s"$scheme://${address.resource}$resolvedPath", address.endpoint)
      } else {
        LocationKey(s"$scheme://$authority$resolvedPath", None)
      }
    }
  }

  private[execution] def effectiveHdfsAuthority(uri: URI, defaultUri: => Option[URI]): String = {
    Option(uri.getAuthority)
      .orElse {
        defaultUri
          .filter(default => "hdfs".equalsIgnoreCase(default.getScheme))
          .flatMap(default => Option(default.getAuthority))
      }
      .getOrElse("")
      .toLowerCase(Locale.ROOT)
  }

  private val awsRegionalS3Host =
    """s3[.-](?:dualstack\.)?([a-z]{2}(?:-[a-z0-9]+)+-[0-9]+)\.(?:amazonaws\.com(?:\.cn)?|c2s\.ic\.gov|sc2s\.sgov\.gov|cloud\.adc-e\.uk|csp\.hci\.ic\.gov)""".r

  private def awsS3Namespace(region: String): String = region match {
    case r if r.startsWith("cn-") => "aws-cn"
    case r if r.startsWith("us-gov-") => "aws-us-gov"
    case r if r.startsWith("us-iso-") => "aws-iso"
    case r if r.startsWith("us-isob-") => "aws-iso-b"
    case r if r.startsWith("eu-isoe-") => "aws-iso-e"
    case r if r.startsWith("us-isof-") => "aws-iso-f"
    case _ => "aws"
  }

  private[execution] def effectiveS3Address(options: Options, bucket: String): S3Address = {
    val conf = new Configuration()
    // S3FileIO maps these aliases to Hadoop keys in the catalog options' iteration order.
    val prefixes = Seq("s3.", "s3a.", "fs.s3a.")
    options.keySet().asScala.foreach {
      key =>
        prefixes.find(key.startsWith).foreach {
          prefix => conf.set("fs.s3a." + key.stripPrefix(prefix), options.get(key))
        }
    }
    effectiveS3Address(conf, bucket)
  }

  private[execution] def effectiveS3Address(conf: Configuration, bucket: String): S3Address = {
    val bucketPrefix = s"fs.s3a.bucket.$bucket."
    def value(key: String): Option[String] =
      Option(conf.getTrimmed(bucketPrefix + key)).orElse(Option(conf.getTrimmed("fs.s3a." + key)))

    // S3A derives the bucket, region and endpoint from the access point when configured.
    Option(conf.getTrimmed(bucketPrefix + "accesspoint.arn"))
      .filter(_.nonEmpty)
      .map(arn => S3Address(arn, None))
      .getOrElse {
        val region = value("endpoint.region").getOrElse("")
        val ssl = conf.getBoolean(
          bucketPrefix + "connection.ssl.enabled",
          conf.getBoolean("fs.s3a.connection.ssl.enabled", true))
        val endpoint = value("endpoint")
          // S3A leaves the SDK endpoint unset for the central AWS endpoint.
          .filter(endpoint => endpoint.nonEmpty && !endpoint.endsWith("s3.amazonaws.com"))
          .map(normalizeS3Endpoint(_, ssl))
          .getOrElse(awsS3Namespace(region))
        S3Address(bucket, Some(endpoint))
      }
  }

  private def normalizeS3Endpoint(endpoint: String, ssl: Boolean): String = {
    val qualified =
      if (endpoint.contains("://")) endpoint
      else if (ssl) s"https://$endpoint"
      else s"http://$endpoint"
    Try {
      val uri = new URI(qualified)
      val scheme = uri.getScheme.toLowerCase(Locale.ROOT)
      val host = uri.getHost.toLowerCase(Locale.ROOT)
      val port = (scheme, uri.getPort) match {
        case ("http", 80) | ("https", 443) => -1
        case (_, port) => port
      }
      val path = if (uri.getPath == "/") "" else uri.getPath
      val root = port == -1 && path.isEmpty &&
        uri.getUserInfo == null && uri.getQuery == null && uri.getFragment == null
      host match {
        // AWS bucket names are scoped to an AWS partition, even with a regional endpoint.
        case awsRegionalS3Host(region) if root => awsS3Namespace(region)
        case "s3.amazonaws.com" if root => awsS3Namespace("")
        case _ =>
          new URI(scheme, uri.getUserInfo, host, port, path, uri.getQuery, uri.getFragment).toString
      }
    }.getOrElse(qualified)
  }

  private def hadoopOptions(fileIO: FileIO, path: Path): Option[Options] = fileIO match {
    case caching: CachingFileIO => hadoopOptions(caching.delegate(), path)
    case resolving: ResolvingFileIO => hadoopOptions(resolving.fileIO(path), path)
    case options: HadoopOptionsProvider => Option(options.hadoopOptions(path, "meta"))
    case _ => None
  }

  private def isRelationOf(
      catalog: TableCatalog,
      ident: Identifier,
      location: Option[LocationKey],
      relation: DataSourceV2Relation): Boolean = {
    (relation.catalog.contains(catalog) && relation.identifier.contains(ident)) ||
    (location.isDefined && tableLocation(relation.table).map(_.key) == location)
  }

  /**
   * Whether the relation is a branch or system table of the target. Through the target's own
   * catalog this is decided by name. Through another catalog, the base table of the relation is
   * loaded and compared by location, because two catalogs can share the same storage.
   */
  private def isBranchOrSystemTableOf(
      catalog: TableCatalog,
      ident: Identifier,
      location: Option[LocationKey],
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
              rawCatalogLocation(other, base)
                .orElse(tableLocation(other.loadTable(base)))
                .map(_.key)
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

  private def rawCatalogLocation(catalog: TableCatalog, ident: Identifier): Option[TableLocation] =
    catalog match {
      case paimon: WithPaimonCatalog =>
        try {
          val table = paimon
            .paimonCatalog()
            .getTable(SparkCatalogUtils.toIdentifier(ident, paimon.paimonCatalogName()))
          paimonTableLocation(table)
        } catch {
          case _: org.apache.paimon.catalog.Catalog.TableNotExistException => None
        }
      case _ => None
    }

  private def tableLocation(table: Table): Option[TableLocation] = table match {
    case sparkTable: SparkTable => paimonTableLocation(sparkTable.getTable)
    case view: SparkMaterializedViewTable => paimonTableLocation(view.table)
    case objects: SparkObjectTable => paimonTableLocation(objects.table)
    case formatTable: PaimonFormatTable => paimonTableLocation(formatTable.table)
    case formatTable: PartitionedFormatTable =>
      formatTable.paths.headOption.map {
        path => engineLocation(new HadoopPath(path), SparkFormatTable.tableHadoopConf(formatTable))
      }
    case _ => None
  }

  private def engineLocation(path: HadoopPath, conf: Configuration): TableLocation = {
    val qualified =
      if (path.toUri.getScheme != null) path
      else path.getFileSystem(conf).makeQualified(path)
    TableLocation(new Path(qualified.toUri), None, Some(conf))
  }

  private def paimonTableLocation(table: PaimonTable): Option[TableLocation] = table match {
    case dataTable: DataTable => Some(TableLocation(dataTable.location(), Some(dataTable.fileIO())))
    case formatTable: FormatTable =>
      Some(TableLocation(new Path(formatTable.location()), Some(formatTable.fileIO())))
    case objects: ObjectTable =>
      Some(TableLocation(new Path(objects.location()), Some(objects.fileIO())))
    case other => systemTableBase(other).orElse(searchOrigin(other)).flatMap(paimonTableLocation)
  }

  private def systemTableBase(table: PaimonTable): Option[FileStoreTable] = table match {
    case files: FilesTable => Some(files.table())
    case indexes: FileIndexesTable => Some(indexes.table())
    case ranges: FileKeyRangesTable => Some(ranges.table())
    case partitions: PartitionsTable => Some(partitions.table())
    case snapshots: SnapshotsTable => Some(snapshots.table())
    case schemas: SchemasTable => Some(schemas.table())
    case options: OptionsTable => Some(options.table())
    case buckets: BucketsTable => Some(buckets.table())
    case manifests: ManifestsTable => Some(manifests.table())
    case ranges: RowRangesTable => Some(ranges.table())
    case stats: StatisticTable => Some(stats.table())
    case indexes: TableIndexesTable => Some(indexes.table())
    case _ => None
  }

  private def searchOrigin(table: PaimonTable): Option[PaimonTable] = table match {
    case search: VectorSearchTable => Some(search.origin())
    case search: HybridSearchTable => Some(search.origin())
    case search: FullTextSearchTable => Some(search.origin())
    case _ => None
  }

  private def otherReadBranches(table: PaimonTable): Set[String] = table match {
    case fallback: FallbackReadFileStoreTable =>
      otherReadBranches(fallback.other()) + fallback.other().snapshotManager().branch()
    case wrapped: AuditLogTable => otherReadBranches(wrapped.table())
    case wrapped: CompactBucketsTable => otherReadBranches(wrapped.table())
    case wrapped: FileMonitorTable => otherReadBranches(wrapped.table())
    case wrapped: ReadOptimizedTable => otherReadBranches(wrapped.table())
    case wrapped: RowTrackingTable => otherReadBranches(wrapped.table())
    case _ => Set.empty
  }

  private def scansTable(plan: SparkPlan, isTarget: PartialFunction[SparkPlan, Boolean]): Boolean =
    collectCachedPlanNodes(plan, isTarget).contains(true)

  private def collectCachedPlanNodes[T](
      plan: SparkPlan,
      collect: PartialFunction[SparkPlan, T]): Seq[T] =
    plan.collectWithSubqueries {
      case cached: InMemoryTableScanExec =>
        collectCachedPlanNodes(cached.relation.cachedPlan, collect)
      case adaptive: AdaptiveSparkPlanExec => collectCachedPlanNodes(adaptive.inputPlan, collect)
      case node if collect.isDefinedAt(node) => Seq(collect(node))
    }.flatten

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
