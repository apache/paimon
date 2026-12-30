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

import org.apache.paimon.CoreOptions
import org.apache.paimon.CoreOptions.BucketFunctionType
import org.apache.paimon.options.CatalogOptions.TABLE_TYPE
import org.apache.paimon.options.Options
import org.apache.paimon.spark.catalog.functions.BucketFunction
import org.apache.paimon.spark.read.{PaimonScanMerging, PaimonSplitScanBuilder}
import org.apache.paimon.spark.schema.PaimonMetadataColumn
import org.apache.paimon.spark.util.OptionUtils
import org.apache.paimon.spark.write.{PaimonV2WriteBuilder, PaimonWriteBuilder}
import org.apache.paimon.table.{CatalogTableType, Table, _}
import org.apache.paimon.table.BucketMode.{BUCKET_UNAWARE, HASH_FIXED, POSTPONE_MODE}

import org.apache.spark.sql.catalyst.util.CharVarcharUtils
import org.apache.spark.sql.connector.catalog.{Table => SparkCatalogTable, _}
import org.apache.spark.sql.connector.read.ScanBuilder
import org.apache.spark.sql.connector.write.{LogicalWriteInfo, WriteBuilder}
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.util.CaseInsensitiveStringMap

import java.util.{Collections, EnumSet => JEnumSet, HashMap => JHashMap, Map => JMap, Set => JSet}

import scala.collection.mutable.ArrayBuffer

abstract class PaimonSparkTableBase(val table: Table)
  extends BaseTable
  with SupportsRead
  with SupportsWrite
  with TruncatableTable
  with SupportsMetadataColumns {

  lazy val coreOptions = new CoreOptions(table.options())

  lazy val useV2Write: Boolean = useV2WriteWithOptions(Collections.emptyMap())

  private def useV2WriteWithOptions(writeOptions: JMap[String, String]): Boolean = {
    val key = SparkConnectorOptions.USE_V2_WRITE.key()
    val options = Option(new CaseInsensitiveStringMap(writeOptions).get(key))
      .map(value => Collections.singletonMap(key, value))
      .getOrElse(table.options())
    OptionUtils.useV2Write(options) && supportsV2Write
  }

  protected def supportsV2Write: Boolean = {
    !coreOptions.bucketFunctionProvider().isPresent &&
    coreOptions.bucketFunctionType() == BucketFunctionType.DEFAULT && {
      table match {
        case storeTable: FileStoreTable =>
          storeTable.bucketMode() match {
            case HASH_FIXED => BucketFunction.supportsTable(storeTable)
            case BUCKET_UNAWARE => true
            case POSTPONE_MODE if !coreOptions.postponeBatchWriteFixedBucket() => true
            case _ => false
          }

        case _ => false
      }
    } && coreOptions.clusteringColumns().isEmpty
  }

  def getTable: Table = table

  override def properties: JMap[String, String] = {
    table match {
      case dataTable: DataTable =>
        val properties = new JHashMap[String, String](dataTable.coreOptions.toMap)
        if (!table.primaryKeys.isEmpty) {
          properties.put(CoreOptions.PRIMARY_KEY.key, String.join(",", table.primaryKeys))
        }
        properties.put(TableCatalog.PROP_PROVIDER, SparkSource.NAME)
        if (table.comment.isPresent) {
          properties.put(TableCatalog.PROP_COMMENT, table.comment.get)
        }
        if (properties.containsKey(CoreOptions.PATH.key())) {
          properties.put(TableCatalog.PROP_LOCATION, properties.get(CoreOptions.PATH.key()))
        }
        if (
          CatalogTableType.EXTERNAL.toString.equalsIgnoreCase(
            dataTable.options().get(TABLE_TYPE.key()))
        ) {
          properties.put(TableCatalog.PROP_EXTERNAL, "true")
        }
        properties
      case _ => Collections.emptyMap()
    }
  }

  override def capabilities: JSet[TableCapability] = {
    val capabilities = JEnumSet.of(
      TableCapability.BATCH_READ,
      TableCapability.MICRO_BATCH_READ
    )

    if (useV2Write) {
      capabilities.add(TableCapability.ACCEPT_ANY_SCHEMA)
      capabilities.add(TableCapability.BATCH_WRITE)
      capabilities.add(TableCapability.OVERWRITE_BY_FILTER)
      capabilities.add(TableCapability.OVERWRITE_DYNAMIC)
    } else {
      capabilities.add(TableCapability.ACCEPT_ANY_SCHEMA)
      capabilities.add(TableCapability.V1_BATCH_WRITE)
      capabilities.add(TableCapability.OVERWRITE_BY_FILTER)
    }
    if (supportsScanMerging) {
      PaimonScanMerging.capabilities(table).foreach(capabilities.add)
    }

    capabilities
  }

  protected def supportsScanMerging: Boolean = true

  // Masks can return NULL even for partition keys declared NOT NULL. Expose this on the
  // relation as well as the metadata struct so Spark retains null checks and IS NULL filters.
  override lazy val schema: StructType = {
    val tableType = SparkTypeUtils.fromPaimonRowType(table.rowType())
    if (coreOptions.queryAuthEnabled()) {
      StructType(tableType.fields.map {
        field =>
          if (table.partitionKeys().contains(field.name)) field.copy(nullable = true) else field
      })
    } else {
      tableType
    }
  }

  override def metadataColumns: Array[MetadataColumn] = {
    // Spark resolves the partition metadata struct as an output column, which cannot expose
    // raw CHAR/VARCHAR types even when a command only requests a different metadata column.
    val partitionSchema = CharVarcharUtils.replaceCharVarcharWithStringInSchema(
      SparkTypeUtils.toSparkPartitionType(table))
    val partitionType =
      if (coreOptions.queryAuthEnabled()) {
        StructType(partitionSchema.fields.map(_.copy(nullable = true)))
      } else {
        partitionSchema
      }

    val _metadataColumns = ArrayBuffer[MetadataColumn]()

    if (coreOptions.rowTrackingEnabled()) {
      _metadataColumns.append(PaimonMetadataColumn.ROW_ID)
      _metadataColumns.append(PaimonMetadataColumn.SEQUENCE_NUMBER)
    } else {
      table match {
        case search: VectorSearchTable
            if !search.primaryKeys().isEmpty && search.vectorSearch().distanceRange() != null =>
          // Match the file-local position exposed by streaming and lateral searches.
          _metadataColumns.append(PaimonMetadataColumn.ROW_ID)
        case _ =>
      }
    }
    if (
      table.isInstanceOf[VectorSearchTable] ||
      table.isInstanceOf[HybridSearchTable] ||
      table.isInstanceOf[FullTextSearchTable]
    ) {
      _metadataColumns.append(PaimonMetadataColumn.SEARCH_SCORE)
    }

    // For tables on the delta-based row-level path these two columns form the delta row ID, and
    // Spark rejects nullable row ID columns. Keep them nullable everywhere else: V1 commands
    // project them through outer joins where the target side can be null (e.g. the not-matched
    // rows of MERGE INTO).
    val (filePathColumn, rowIndexColumn) =
      if (
        this.isInstanceOf[SparkTable] &&
        SparkTable.supportsV2DeltaOps(this.asInstanceOf[SparkTable])
      ) {
        (
          PaimonMetadataColumn.FILE_PATH.copy(nullable = false),
          PaimonMetadataColumn.ROW_INDEX.copy(nullable = false))
      } else {
        (PaimonMetadataColumn.FILE_PATH, PaimonMetadataColumn.ROW_INDEX)
      }
    _metadataColumns.appendAll(
      Seq(
        filePathColumn,
        rowIndexColumn,
        PaimonMetadataColumn.PARTITION(partitionType),
        PaimonMetadataColumn.BUCKET
      ))
    val underlyingTable = table match {
      case known: KnownSplitsTable => known.origin()
      case other => other
    }
    underlyingTable match {
      case storeTable: FileStoreTable
          if !PostponeMergeOnRead.usesCustomSource(storeTable) &&
            PaimonMetadataColumn.charPrimaryKeysForWriteback(storeTable).nonEmpty =>
        _metadataColumns.append(PaimonMetadataColumn.charKeyBucketColumn(storeTable))
      case _ =>
    }

    _metadataColumns.toArray
  }

  override def newScanBuilder(options: CaseInsensitiveStringMap): ScanBuilder = {
    table match {
      case t: KnownSplitsTable =>
        new PaimonSplitScanBuilder(t)
      case _: InnerTable =>
        new PaimonScanBuilder(table.copy(options.asCaseSensitiveMap).asInstanceOf[InnerTable])
      case _ =>
        throw new RuntimeException("Only InnerTable can be scanned.")
    }
  }

  override def newWriteBuilder(info: LogicalWriteInfo): WriteBuilder = {
    table match {
      case fileStoreTable: FileStoreTable =>
        val options = Options.fromMap(info.options)
        if (useV2WriteWithOptions(info.options().asCaseSensitiveMap())) {
          new PaimonV2WriteBuilder(fileStoreTable, info.schema(), options)
        } else {
          new PaimonWriteBuilder(fileStoreTable, options)
        }
      case _ =>
        throw new RuntimeException("Only FileStoreTable can be written.")
    }
  }

  def truncateTable: Boolean = {
    val commit = table.newBatchWriteBuilder().newCommit()
    try {
      commit.truncateTable()
    } finally {
      commit.close()
    }
    true
  }
}

object PaimonSparkTableBase {

  /** Bind the operation's write options before Spark plans the write. */
  def withWriteOptions(
      table: SparkCatalogTable,
      options: JMap[String, String]): SparkCatalogTable = {
    if (options.isEmpty) return table

    table match {
      case target: SparkTable =>
        val writeOptions = new CaseInsensitiveStringMap(options)
        val overrides = new JHashMap[String, String]()
        val keys =
          Seq(
            SparkConnectorOptions.USE_V2_WRITE.key(),
            SparkConnectorOptions.SINK_PARALLELISM.key())
        for (key <- keys) {
          val value = writeOptions.get(key)
          if (value != null && value != target.getTable.options().get(key)) {
            overrides.put(key, value)
          }
        }
        if (overrides.isEmpty) target else SparkTable.of(target.getTable.copy(overrides))
      case staged: RollbackStagedTable =>
        val updated = withWriteOptions(staged.wrappedTable(), options)
        if (updated ne staged.wrappedTable()) {
          staged.replaceWrappedTable(updated)
        }
        staged
      case _ => table
    }
  }
}
