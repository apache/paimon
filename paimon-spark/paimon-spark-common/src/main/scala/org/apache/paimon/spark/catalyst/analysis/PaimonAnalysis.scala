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

package org.apache.paimon.spark.catalyst.analysis

import org.apache.paimon.CoreOptions
import org.apache.paimon.CoreOptions.{IncrementalBetweenScanMode, StartupMode}
import org.apache.paimon.options.Options
import org.apache.paimon.spark.{PaimonSparkTableBase, SparkSource, SparkTable}
import org.apache.paimon.spark.catalyst.Compatibility
import org.apache.paimon.spark.catalyst.analysis.PaimonRelation.isPaimonTable
import org.apache.paimon.spark.catalyst.plans.logical.{PaimonDropPartitions, PaimonHiveDynamicPartitionQuery}
import org.apache.paimon.spark.commands.{PaimonAnalyzeFormatTablePartitionsCommand, PaimonAnalyzeTableColumnCommand, PaimonDynamicPartitionOverwriteCommand, PaimonShowColumnsCommand, SchemaEvolutionHelper}
import org.apache.paimon.spark.format.PaimonFormatTable
import org.apache.paimon.spark.util.OptionUtils
import org.apache.paimon.spark.write.PaimonWriteRequirement
import org.apache.paimon.table.{DataTable, FileStoreTable, SpecialFields}
import org.apache.paimon.utils.{GeneratedColumn, TagManager}

import org.apache.spark.sql.{PaimonUtils, SparkSession}
import org.apache.spark.sql.catalyst.analysis.{ResolvedTable, UpdateAttributeNullability}
import org.apache.spark.sql.catalyst.expressions.{Alias, Attribute, SubqueryExpression}
import org.apache.spark.sql.catalyst.plans.logical.{AnalysisHelper, _}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.streaming.StreamingRelationV2
import org.apache.spark.sql.catalyst.trees.TreeNodeTag
import org.apache.spark.sql.catalyst.util.CharVarcharUtils
import org.apache.spark.sql.connector.catalog.TableCapability
import org.apache.spark.sql.connector.read.ScanBuilder
import org.apache.spark.sql.connector.read.SupportsPushDownRequiredColumns
import org.apache.spark.sql.execution.datasources.v2.{DataSourceV2Implicits, DataSourceV2Relation}
import org.apache.spark.sql.paimon.shims.SparkShimLoader
import org.apache.spark.sql.types.{StructField, StructType}
import org.apache.spark.sql.util.CaseInsensitiveStringMap

import scala.collection.JavaConverters._
import scala.util.Try

class PaimonAnalysis(session: SparkSession) extends Rule[LogicalPlan] {
  import DataSourceV2Implicits._
  import PaimonAnalysis._

  override def apply(plan: LogicalPlan): LogicalPlan = {
    val withPaimonWrites = AnalysisHelper.allowInvokingTransformsInAnalyzer {
      plan.transformDown { case command: V2WriteCommand => resolveWrite(bindWriteOptions(command)) }
    }

    resolveDeltaReadNullability(withPaimonWrites).resolveOperatorsDown {
      case merge: MergeIntoTable
          if !merge.resolved && isPaimonTable(merge.targetTable) && merge.childrenResolved =>
        PaimonMergeIntoResolver(merge, session)

      case s @ ShowColumns(PaimonRelation(table), _, _) if s.resolved =>
        PaimonShowColumnsCommand(table)

      case d @ PaimonDropPartitions(ResolvedTable(_, _, table: SparkTable, _), parts, _, _)
          if d.resolved =>
        PaimonDropPartitions.validate(table, parts.asResolvedPartitionSpecs)
        d

      case SetTableLocation(ResolvedTable(_, _, _: SparkTable, _), _, _) =>
        throw new UnsupportedOperationException(
          "ALTER TABLE ... SET LOCATION is not supported for Paimon tables.")

      // Only the table-level form. Spark's own analyzer already rejects the partition form with a
      // structured AnalysisException, and replacing it here would be a worse error.
      case SetTableLocation(ResolvedTable(_, _, _: PaimonFormatTable, _), None, _) =>
        throw new UnsupportedOperationException(
          "ALTER TABLE ... SET LOCATION is not supported for Paimon tables.")

      case r: ReplaceColumns if r.resolved && isPaimonTable(r.table) =>
        // Spark rewrites REPLACE COLUMNS into a batch that drops every existing column and re-adds
        // the new set. Re-adding columns assigns brand-new field ids while existing data files keep
        // the old ids, so same-named columns are read back as null, silently corrupting data. Reject
        // it here, before the change batch reaches the catalog where it is indistinguishable from an
        // ordinary drop+add.
        throw new UnsupportedOperationException(
          "ALTER TABLE ... REPLACE COLUMNS is not supported for Paimon tables. " +
            "Please use RENAME COLUMN, ALTER COLUMN TYPE, DROP COLUMN, and ADD COLUMN instead.")
    }
  }

  // Delta rows can omit data fields declared NOT NULL. Update relation output during resolution
  // so Catalyst retains null checks when optimizing expressions over delta rows.
  private def resolveDeltaReadNullability(plan: LogicalPlan): LogicalPlan = {
    val rewritten = AnalysisHelper.allowInvokingTransformsInAnalyzer {
      plan.transformUpWithSubqueries {
        case relation: DataSourceV2Relation if relation.table.isInstanceOf[SparkTable] =>
          withDeltaReadNullability(relation)
        case relation: StreamingRelationV2 =>
          relation.table match {
            case sparkTable @ SparkTable(table: DataTable)
                if sparkTable.coreOptions.dataEvolutionEnabled() =>
              val fields = nullableDeltaFields(table)
              val output = relation.output.map {
                attr => if (fields.contains(attr.name)) attr.withNullability(true) else attr
              }
              if (output == relation.output) {
                relation
              } else {
                // Older Spark micro-batch readers call build without first pruning columns.
                // Seed the scan with the analyzed schema so its read type still allows NULLs.
                val streamReadSchema = StructType(output.map {
                  attr => StructField(attr.name, attr.dataType, attr.nullable, attr.metadata)
                })
                val streamTable = new SparkTable(table) {
                  override def newScanBuilder(options: CaseInsensitiveStringMap): ScanBuilder = {
                    val scan = sparkTable.newScanBuilder(options)
                    scan match {
                      case projection: SupportsPushDownRequiredColumns =>
                        projection.pruneColumns(streamReadSchema)
                      case _ =>
                    }
                    scan
                  }
                }
                relation.copy(table = streamTable, output = output)
              }
            case _ => relation
          }
      }
    }
    if (rewritten eq plan) plan
    else {
      AnalysisHelper.allowInvokingTransformsInAnalyzer {
        UpdateAttributeNullability(rebindDeltaCteReferences(rewritten, Map.empty))
      }
    }
  }

  private def rebindDeltaCteReferences(
      plan: LogicalPlan,
      cteNullability: Map[Long, Seq[Boolean]]): LogicalPlan = plan match {
    case withCte: WithCTE =>
      var definitions = cteNullability
      val ctes = withCte.cteDefs.map {
        definition =>
          // A CTE can depend on earlier definitions. Rebind those references before saving its
          // output nullability for later definitions and the main query.
          val updated =
            UpdateAttributeNullability(rebindDeltaCteReferences(definition, definitions))
              .asInstanceOf[CTERelationDef]
          if (updated.resolved) {
            definitions += updated.id -> updated.output.map(_.nullable)
          }
          updated
      }
      withCte.withNewChildren(ctes :+ rebindDeltaCteReferences(withCte.plan, definitions))
    case reference: CTERelationRef =>
      val nullableIds = cteNullability
        .get(reference.cteId)
        .toSeq
        .flatMap {
          nullability =>
            reference.output.zip(nullability).collect {
              case (attr, true) if !attr.nullable => attr.exprId
            }
        }
        .toSet
      // A Spark version may carry extra metadata on CTE references. Rewrite just the attributes.
      reference.transformExpressions {
        case attr: Attribute if nullableIds.contains(attr.exprId) => attr.withNullability(true)
      }
    case other =>
      other
        .mapChildren(child => rebindDeltaCteReferences(child, cteNullability))
        .transformExpressionsUp {
          case subquery: SubqueryExpression =>
            subquery.withNewPlan(
              UpdateAttributeNullability(rebindDeltaCteReferences(subquery.plan, cteNullability)))
        }
  }

  private def resolveWrite(command: V2WriteCommand): LogicalPlan = command match {
    case a @ PaimonV2WriteCommand(relation)
        if relation.catalog.isEmpty && relation.options.containsKey(SparkSource.CATALOG) =>
      // The target table is not a child of V2WriteCommand. Bind it explicitly rather than
      // relying on relation traversal. TableProvider.getTable does not pass its catalog to
      // DataFrameWriter, but V2 distribution planning needs it to resolve the bucket function.
      val catalog = session.sessionState.catalogManager
        .catalog(relation.options.get(SparkSource.CATALOG))
      a.withNewTable(
        SparkShimLoader.shim.copyDataSourceV2Relation(
          relation,
          catalog,
          SparkSource.tableIdentifier(relation.options.asCaseSensitiveMap())))

    // Keep fallback conversion before the generic V2 rewrite; otherwise an already-resolved
    // query can remain as OverwritePartitionsDynamic until Spark's capability check rejects it.
    case o @ PaimonDynamicPartitionOverwrite(r, d) if o.resolved =>
      PaimonDynamicPartitionOverwriteCommand(r, d, o.query, o.writeOptions, o.isByName)

    case a: V2WriteCommand if PaimonFormatOutputResolver.isLegacyFormatWrite(a) =>
      PaimonFormatOutputResolver.resolve(a)

    case a @ PaimonV2WriteCommand(table) if a.query.getTagValue(PAIMON_WRITE_RESOLVED).isEmpty =>
      val options = Options.fromMap(writeOptions(a).asJava)
      val mergeSchemaEnabled = SchemaEvolutionHelper.mergeSchemaEnabled(options)
      val resolvedQuery = resolvePaimonWrite(a, table, options, mergeSchemaEnabled)
      val sparkTable = table.table.asInstanceOf[SparkTable]
      val newQuery = if (sparkTable.useV2Write) {
        PaimonWriteRequirement.prepareQuery(
          sparkTable.getTable.asInstanceOf[FileStoreTable],
          resolvedQuery)
      } else {
        resolvedQuery
      }
      if (newQuery ne a.query) {
        // Tag to short-circuit the next Analyzer pass; otherwise inline-kept extras would loop.
        newQuery.setTagValue(PAIMON_WRITE_RESOLVED, ())
        Compatibility.withNewQuery(a, newQuery)
      } else {
        a
      }
    case _ => command
  }

  private def bindWriteOptions(command: V2WriteCommand): V2WriteCommand = {
    command.table match {
      case relation: DataSourceV2Relation
          if relation.catalog.nonEmpty || relation.options.containsKey(SparkSource.CATALOG) =>
        val table =
          PaimonSparkTableBase.withWriteOptions(relation.table, writeOptions(command).asJava)
        if (table eq relation.table) {
          command
        } else {
          command.withNewTable(
            SparkShimLoader.shim.copyDataSourceV2Relation(relation, table, relation.output))
        }
      case _ => command
    }
  }

  private def writeOptions(v2WriteCommand: V2WriteCommand): Map[String, String] = {
    v2WriteCommand match {
      case a: AppendData => a.writeOptions
      case o: OverwriteByExpression => o.writeOptions
      case op: OverwritePartitionsDynamic => op.writeOptions
      case _ => Map.empty[String, String]
    }
  }

  private def resolvePaimonWrite(
      v2WriteCommand: V2WriteCommand,
      table: DataSourceV2Relation,
      options: Options,
      mergeSchemaEnabled: Boolean): LogicalPlan = {
    val input = stripHiveDynamicPartitionMarker(v2WriteCommand.query)
    val query = generateColumns(input, table, v2WriteCommand.isByName, mergeSchemaEnabled)
    val hiveStyleDynamicPartitionEnabled = OptionUtils.hiveStyleDynamicPartitionEnabled()
    hiveDynamicPartitionColumns(v2WriteCommand.query) match {
      case Some(dynamicPartitionColumns)
          if hiveStyleDynamicPartitionEnabled && !v2WriteCommand.isByName =>
        resolveDynamicPartitionWrite(
          query,
          table,
          hiveStyleDynamicPartitionOutput(table, dynamicPartitionColumns),
          options,
          mergeSchemaEnabled)
      case _ =>
        v2WriteCommand match {
          case o: OverwritePartitionsDynamic if hiveStyleDynamicPartitionEnabled && !o.isByName =>
            resolveDynamicPartitionWrite(
              query,
              table,
              hiveStyleDynamicPartitionOutput(query, table),
              options,
              mergeSchemaEnabled)
          case _ =>
            val expected =
              expectedAttrsForWrite(query, table, options, v2WriteCommand.isByName)
            resolveWriteOutput(
              query,
              table.name,
              expected,
              v2WriteCommand.isByName,
              mergeSchemaEnabled)
        }
    }
  }

  private def generateColumns(
      query: LogicalPlan,
      table: DataSourceV2Relation,
      byName: Boolean,
      mergeSchemaEnabled: Boolean): LogicalPlan = {
    val rowType = table.table.asInstanceOf[SparkTable].getTable.rowType()
    val generated = rowType.getFields.asScala.filter(_.generationExpression() != null)
    if (generated.isEmpty) {
      return query
    }
    val omitted = if (byName) {
      generated.filterNot(f => query.output.exists(a => conf.resolver(a.name, f.name())))
    } else if (query.output.size == table.output.size - generated.size) {
      generated
    } else {
      Seq.empty
    }
    if (omitted.isEmpty) {
      query
    } else {
      omitted.foreach(PaimonGeneratedColumn.validateResultType)
      val names = omitted.map(_.name()).toSet
      val aligned = resolveWriteOutput(
        query,
        table.name,
        table.output.filterNot(a => names.contains(a.name)),
        byName,
        mergeSchemaEnabled)
      val projected = table.output.map {
        attr =>
          omitted.find(f => conf.resolver(f.name(), attr.name)) match {
            case Some(field) =>
              val sources = GeneratedColumn
                .create(rowType, field)
                .sourceNames()
                .asScala
                .map(rowType.getField)
              val inputs = sources.map {
                source => aligned.output.find(a => conf.resolver(a.name, source.name())).get
              }
              val expression = PaimonGeneratedColumn(inputs.toSeq, sources.toSeq, field)
              Alias(expression, attr.name)(explicitMetadata = Some(attr.metadata))
            case None => aligned.output.find(a => conf.resolver(a.name, attr.name)).get
          }
      }
      val extras =
        aligned.output.filterNot(a => table.output.exists(t => conf.resolver(t.name, a.name)))
      Project(projected ++ extras, aligned)
    }
  }

  private def hiveDynamicPartitionColumns(query: LogicalPlan): Option[Seq[String]] = {
    query.collectFirst {
      case PaimonHiveDynamicPartitionQuery(dynamicPartitionColumns, _) =>
        dynamicPartitionColumns
    }
  }

  private def stripHiveDynamicPartitionMarker(query: LogicalPlan): LogicalPlan = {
    query.transformDown { case PaimonHiveDynamicPartitionQuery(_, child) => child }
  }

  private def resolveDynamicPartitionWrite(
      query: LogicalPlan,
      table: DataSourceV2Relation,
      hiveStyleOutput: Option[Seq[Attribute]],
      options: Options,
      mergeSchemaEnabled: Boolean): LogicalPlan = {
    hiveStyleOutput match {
      case Some(hiveStyleOutput)
          if !sameOutputNames(query.output, table.output) &&
            !sameOutputNames(hiveStyleOutput, table.output) =>
        val hiveStyleQuery =
          resolveWriteOutput(query, table.name, hiveStyleOutput, byName = false, mergeSchemaEnabled)
        resolveWriteOutput(
          hiveStyleQuery,
          table.name,
          expectedAttrsForWrite(hiveStyleQuery, table, options, byName = true),
          byName = true,
          mergeSchemaEnabled)
      case _ =>
        resolveWriteOutput(
          query,
          table.name,
          expectedAttrsForWrite(query, table, options, byName = false),
          byName = false,
          mergeSchemaEnabled)
    }
  }

  private def expectedAttrsForWrite(
      query: LogicalPlan,
      table: DataSourceV2Relation,
      options: Options,
      byName: Boolean): Seq[Attribute] = {
    SchemaEvolutionHelper.expectedAttrsForCatalogWrite(
      table,
      query.schema,
      options,
      byName,
      session)
  }

  private def resolveWriteOutput(
      query: LogicalPlan,
      tableName: String,
      expectedOutput: Seq[Attribute],
      byName: Boolean,
      mergeSchemaEnabled: Boolean): LogicalPlan = {
    if (paimonWriteResolved(query, expectedOutput)) {
      query
    } else {
      PaimonOutputResolver.resolveOutputColumns(
        tableName,
        expectedOutput,
        query,
        byName,
        mergeSchemaEnabled)
    }
  }

  private def hiveStyleDynamicPartitionOutput(
      query: LogicalPlan,
      table: DataSourceV2Relation): Option[Seq[Attribute]] = {
    val dynamicPartitionColumns =
      table.table.asInstanceOf[SparkTable].getTable.partitionKeys().asScala.toSeq
    hiveStyleDynamicPartitionOutput(table, dynamicPartitionColumns).filter {
      hiveStyleOutput => sameOutputNames(query.output, hiveStyleOutput)
    }
  }

  private def hiveStyleDynamicPartitionOutput(
      table: DataSourceV2Relation,
      dynamicPartitionColumns: Seq[String]): Option[Seq[Attribute]] = {
    val partitionKeys = table.table.asInstanceOf[SparkTable].getTable.partitionKeys().asScala.toSeq
    if (partitionKeys.isEmpty || dynamicPartitionColumns.isEmpty) {
      None
    } else {
      val dynamicPartitionAttrs = partitionKeys
        .filter {
          partition => dynamicPartitionColumns.exists(dynamic => conf.resolver(dynamic, partition))
        }
        .flatMap {
          dynamicPartition => table.output.find(attr => conf.resolver(attr.name, dynamicPartition))
        }
      val dataAttrs = table.output.filterNot {
        attr => dynamicPartitionColumns.exists(partition => conf.resolver(attr.name, partition))
      }
      val hiveStyleOutput = dataAttrs ++ dynamicPartitionAttrs
      if (dynamicPartitionAttrs.size == dynamicPartitionColumns.size) {
        Some(hiveStyleOutput)
      } else {
        None
      }
    }
  }

  private def sameOutputNames(left: Seq[Attribute], right: Seq[Attribute]): Boolean = {
    left.length == right.length &&
    left.zip(right).forall { case (l, r) => conf.resolver(l.name, r.name) }
  }

  // Mirrors Spark's V2WriteCommand `outputResolved` strictness: query and table outputs must match
  // by name, position, type (ignoring nullable compatibility), and nullability. Any nested
  // structural differences also have to be reconciled before we declare the write resolved.
  private def paimonWriteResolved(query: LogicalPlan, expectedOutput: Seq[Attribute]): Boolean = {
    query.output.size == expectedOutput.size &&
    query.output.zip(expectedOutput).forall {
      case (inAttr, outAttr) =>
        val inType = CharVarcharUtils.getRawType(inAttr.metadata).getOrElse(inAttr.dataType)
        val outType = CharVarcharUtils.getRawType(outAttr.metadata).getOrElse(outAttr.dataType)
        inAttr.name == outAttr.name &&
        PaimonUtils.equalsIgnoreCompatibleNullability(inType, outType) &&
        (outAttr.nullable || !inAttr.nullable)
    }
  }

}

object PaimonAnalysis {
  val PAIMON_WRITE_RESOLVED: TreeNodeTag[Unit] = TreeNodeTag[Unit]("paimon.write.resolved")

  private def withDeltaReadNullability(relation: DataSourceV2Relation): DataSourceV2Relation =
    relation.table match {
      case sparkTable @ SparkTable(table: DataTable)
          if sparkTable.coreOptions.dataEvolutionEnabled() =>
        val fields = nullableDeltaFields(table)
        val output = relation.output.map {
          attr => if (fields.contains(attr.name)) attr.withNullability(true) else attr
        }
        if (output == relation.output || !canReadBoundedDelta(table, relation.options)) relation
        else SparkShimLoader.shim.copyDataSourceV2Relation(relation, relation.table, output)
      case _ => relation
    }

  private def nullableDeltaFields(table: DataTable): Set[String] = {
    val partitionKeys = table.partitionKeys()
    table
      .rowType()
      .getFields
      .asScala
      .iterator
      .filter {
        field =>
          !field.`type`().isNullable && !SpecialFields.isSystemField(field.id()) &&
          !partitionKeys.contains(field.name())
      }
      .map(_.name())
      .toSet
  }

  private def canReadBoundedDelta(
      table: DataTable,
      readOptions: CaseInsensitiveStringMap): Boolean = {
    val options = Options.fromMap(table.options())
    readOptions.asCaseSensitiveMap().asScala.foreach {
      case (key, value) => options.set(key, value)
    }
    val coreOptions = new CoreOptions(options)
    val mode = coreOptions.startupMode()
    if (mode == StartupMode.LATEST_DELTA) {
      true
    } else if (
      mode != StartupMode.INCREMENTAL ||
      coreOptions.incrementalBetweenScanMode() == IncrementalBetweenScanMode.DIFF
    ) {
      false
    } else if (!options.contains(CoreOptions.INCREMENTAL_BETWEEN)) {
      options.contains(CoreOptions.INCREMENTAL_BETWEEN_TIMESTAMP)
    } else if (coreOptions.incrementalBetweenTagToSnapshot()) {
      true
    } else {
      // A pair of tags defaults to DIFF. Numeric tag names take precedence over snapshot IDs.
      val bounds = coreOptions.incrementalBetween()
      def isSnapshotId(value: String): Boolean = Try(java.lang.Long.parseLong(value)).isSuccess
      isSnapshotId(bounds.getLeft) && isSnapshotId(bounds.getRight) && {
        val tags = new TagManager(table.fileIO(), table.location(), coreOptions.branch())
        !tags.tagExists(bounds.getLeft) || !tags.tagExists(bounds.getRight)
      }
    }
  }
}

case class PaimonPostHocResolutionRules(session: SparkSession) extends Rule[LogicalPlan] {

  override def apply(plan: LogicalPlan): LogicalPlan = {
    val withoutHiveDynamicPartitionMarkers = AnalysisHelper.allowInvokingTransformsInAnalyzer {
      plan.transformDown { case PaimonHiveDynamicPartitionQuery(_, child) => child }
    }

    withoutHiveDynamicPartitionMarkers match {
      // Spark rejects ANALYZE TABLE for every v2 table, so intercept before it does. Unlike a
      // Paimon table, a Format Table has no snapshot to carry statistics and no column statistics
      // to compute: analyzing it measures its partitions, for which PARTITION(...) and NOSCAN both
      // mean something. Tables using filesystem partition discovery have no catalog to write to
      // and fall through to the upstream rejection.
      case a @ AnalyzeTable(ResolvedTable(_, _, table: PaimonFormatTable, _), partitionSpec, noScan)
          if a.resolved && table.hasCatalogManagedPartitions =>
        PaimonAnalyzeFormatTablePartitionsCommand(table, partitionSpec, noScan)

      case a @ AnalyzeTable(
            ResolvedTable(catalog, identifier, table: SparkTable, _),
            partitionSpec,
            noScan) if a.resolved =>
        if (partitionSpec.nonEmpty) {
          throw new UnsupportedOperationException("Analyze table partition is not supported")
        } else if (noScan) {
          throw new IllegalArgumentException("NOSCAN is ineffective with paimon")
        } else {
          PaimonAnalyzeTableColumnCommand(
            catalog,
            identifier,
            table,
            Option.apply(Seq()),
            allColumns = false)
        }

      case a @ AnalyzeColumn(
            ResolvedTable(catalog, identifier, table: SparkTable, _),
            columnNames,
            allColumns) if a.resolved =>
        PaimonAnalyzeTableColumnCommand(catalog, identifier, table, columnNames, allColumns)

      case _ => withoutHiveDynamicPartitionMarkers
    }
  }

}

object PaimonV2WriteCommand {
  def unapply(o: V2WriteCommand): Option[DataSourceV2Relation] = {
    if (o.query.resolved) {
      o.table match {
        case r: DataSourceV2Relation if r.table.isInstanceOf[SparkTable] => Some(r)
        case _ => None
      }
    } else {
      None
    }
  }
}

object PaimonDynamicPartitionOverwrite {
  def unapply(o: OverwritePartitionsDynamic): Option[(DataSourceV2Relation, FileStoreTable)] = {
    if (o.query.resolved) {
      // when overwrite dynamic is not supported, fallback to use v1 write
      o.table match {
        case r: DataSourceV2Relation
            if r.table.isInstanceOf[SparkTable] && !r.table
              .capabilities()
              .contains(TableCapability.OVERWRITE_DYNAMIC) =>
          Some((r, r.table.asInstanceOf[SparkTable].getTable.asInstanceOf[FileStoreTable]))
        case _ => None
      }
    } else {
      None
    }
  }
}
