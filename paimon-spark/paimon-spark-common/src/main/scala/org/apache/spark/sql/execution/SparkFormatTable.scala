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

import org.apache.paimon.utils.StringUtils

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{AttributeReference, EqualTo, Literal}
import org.apache.spark.sql.connector.catalog.SupportsPartitionManagement
import org.apache.spark.sql.connector.catalog.TableCapability
import org.apache.spark.sql.connector.catalog.TableCapability._
import org.apache.spark.sql.connector.expressions.{Expressions, Transform}
import org.apache.spark.sql.connector.expressions.filter.Predicate
import org.apache.spark.sql.connector.write.{LogicalWriteInfo, SupportsOverwriteV2, Write, WriteBuilder}
import org.apache.spark.sql.execution.datasources._
import org.apache.spark.sql.execution.datasources.v2.FileScan
import org.apache.spark.sql.execution.datasources.v2.csv.{CSVScan, CSVScanBuilder, CSVTable}
import org.apache.spark.sql.execution.datasources.v2.json.{JsonScan, JsonTable}
import org.apache.spark.sql.execution.datasources.v2.orc.{OrcScan, OrcTable}
import org.apache.spark.sql.execution.datasources.v2.parquet.{ParquetScan, ParquetTable}
import org.apache.spark.sql.execution.datasources.v2.text.{TextScan, TextScanBuilder, TextTable}
import org.apache.spark.sql.paimon.shims.SparkShimLoader
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.util.CaseInsensitiveStringMap

import java.util

import scala.collection.JavaConverters._

/** Format Table implementation with spark. */
object SparkFormatTable {

  private[execution] def tableHadoopConf(table: PartitionedFormatTable): Configuration =
    hadoopConf(table.sparkSession, table.options)

  private[execution] def scanHadoopConf(scan: FileScan): Configuration = scan match {
    case parquet: ParquetScan => parquet.hadoopConf
    case orc: OrcScan => orc.hadoopConf
    case csv: CSVScan => hadoopConf(csv.sparkSession, csv.options)
    case json: JsonScan => hadoopConf(json.sparkSession, json.options)
    case text: TextScan => hadoopConf(text.sparkSession, text.options)
    case other => other.sparkSession.sessionState.newHadoopConf()
  }

  private def hadoopConf(
      sparkSession: SparkSession,
      options: CaseInsensitiveStringMap): Configuration =
    sparkSession.sessionState.newHadoopConfWithOptions(options.asCaseSensitiveMap().asScala.toMap)

  // Copy from spark and override FileIndex's partitionSchema
  def createFileIndex(
      options: CaseInsensitiveStringMap,
      sparkSession: SparkSession,
      paths: Seq[String],
      userSpecifiedSchema: Option[StructType],
      partitionSchema: StructType): PartitioningAwareFileIndex = {

    def globPaths: Boolean = {
      val entry = options.get(DataSource.GLOB_PATHS_KEY)
      Option(entry).forall(_ == "true")
    }

    val caseSensitiveMap = options.asCaseSensitiveMap.asScala.toMap
    // Hadoop Configurations are case-sensitive.
    val hadoopConf = SparkFormatTable.hadoopConf(sparkSession, options)
    if (
      SparkShimLoader.shim.hasFileStreamSinkMetadata(
        paths,
        hadoopConf,
        sparkSession.sessionState.conf)
    ) {
      // We are reading from the results of a streaming query. We will load files from
      // the metadata log instead of listing them using HDFS APIs.
      SparkShimLoader.shim.createPartitionedMetadataLogFileIndex(
        sparkSession,
        new Path(paths.head),
        options.asScala.toMap,
        userSpecifiedSchema,
        partitionSchema = partitionSchema)
    } else {
      // This is a non-streaming file based datasource.
      val rootPathsSpecified = DataSource.checkAndGlobPathIfNecessary(
        paths,
        hadoopConf,
        checkEmptyGlobPath = true,
        checkFilesExist = true,
        enableGlobbing = globPaths)
      val fileStatusCache = FileStatusCache.getOrCreate(sparkSession)

      new PartitionedInMemoryFileIndex(
        sparkSession,
        rootPathsSpecified,
        caseSensitiveMap,
        userSpecifiedSchema,
        fileStatusCache,
        partitionSchema = partitionSchema)
    }
  }

  // Visible to shim-local PartitionedMetadataLogFileIndex subclasses.
  private[sql] def alignPartitionSpec(
      inferred: PartitionSpec,
      partitionSchema: StructType): PartitionSpec = {
    if (inferred.partitionColumns.isEmpty && partitionSchema.nonEmpty) {
      PartitionSpec(partitionSchema, inferred.partitions)
    } else {
      inferred
    }
  }

  // Extend from InMemoryFileIndex to override partitionSchema
  private class PartitionedInMemoryFileIndex(
      sparkSession: SparkSession,
      rootPathsSpecified: Seq[Path],
      parameters: Map[String, String],
      userSpecifiedSchema: Option[StructType],
      fileStatusCache: FileStatusCache = NoopCache,
      userSpecifiedPartitionSpec: Option[PartitionSpec] = None,
      metadataOpsTimeNs: Option[Long] = None,
      override val partitionSchema: StructType)
    extends InMemoryFileIndex(
      sparkSession,
      rootPathsSpecified,
      parameters,
      userSpecifiedSchema,
      fileStatusCache,
      userSpecifiedPartitionSpec,
      metadataOpsTimeNs) {

    override def partitionSpec(): PartitionSpec = {
      alignPartitionSpec(super.partitionSpec(), partitionSchema)
    }
  }
}

trait PartitionedFormatTable extends SupportsPartitionManagement {

  def sparkSession: SparkSession

  def paths: Seq[String]

  def options: CaseInsensitiveStringMap

  val partitionSchema_ : StructType

  val fileIndex: PartitioningAwareFileIndex

  override def capabilities(): util.Set[TableCapability] = {
    util.EnumSet.of(BATCH_READ, BATCH_WRITE, OVERWRITE_DYNAMIC, OVERWRITE_BY_FILTER)
  }

  protected def wrapWriteBuilderWithOverwrite(original: WriteBuilder): WriteBuilder = {
    if (partitionSchema().nonEmpty) {
      // Spark's V2 file write does not write partition directories, so the rows would land in the
      // table root, where the partitioned file index never reads them. SQL INSERT, except
      // INSERT ... REPLACE WHERE, is rewritten to Spark's V1 write by FallBackFileSourceV2 and
      // never gets here.
      throw new UnsupportedOperationException(
        "Only SQL INSERT INTO and INSERT OVERWRITE can write a partitioned engine format table. " +
          "Set 'format-table.implementation' to 'paimon' to write it in other ways.")
    }
    new WriteBuilder with SupportsOverwriteV2 {
      override def build(): Write = original.build()
      override def canOverwrite(predicates: Array[Predicate]): Boolean = true
      override def overwrite(predicates: Array[Predicate]): WriteBuilder = this
    }
  }

  override def partitionSchema(): StructType = partitionSchema_

  override def partitioning(): Array[Transform] = {
    partitionSchema().fields.map(f => Expressions.identity(StringUtils.quote(f.name))).toArray
  }

  override def listPartitionIdentifiers(
      names: Array[String],
      ident: InternalRow): Array[InternalRow] = {
    val partitionFilters = names.zipWithIndex.map {
      case (name, index) =>
        val f = partitionSchema().apply(name)
        EqualTo(
          AttributeReference(f.name, f.dataType, f.nullable)(),
          Literal(ident.get(index, f.dataType), f.dataType))
    }.toSeq
    fileIndex.listFiles(partitionFilters, Seq.empty).map(_.values).toArray
  }

  override def createPartition(ident: InternalRow, properties: util.Map[String, String]): Unit = {
    throw new UnsupportedOperationException()
  }

  override def dropPartition(ident: InternalRow): Boolean = {
    throw new UnsupportedOperationException()
  }

  override def replacePartitionMetadata(
      ident: InternalRow,
      properties: util.Map[String, String]): Unit = {
    throw new UnsupportedOperationException()
  }

  override def loadPartitionMetadata(ident: InternalRow): util.Map[String, String] = {
    Map.empty[String, String].asJava
  }
}

class PartitionedCSVTable(
    name: String,
    sparkSession: SparkSession,
    options: CaseInsensitiveStringMap,
    paths: Seq[String],
    userSpecifiedSchema: Option[StructType],
    fallbackFileFormat: Class[_ <: FileFormat],
    override val partitionSchema_ : StructType)
  extends CSVTable(name, sparkSession, options, paths, userSpecifiedSchema, fallbackFileFormat)
  with PartitionedFormatTable {

  override def newWriteBuilder(info: LogicalWriteInfo): WriteBuilder = {
    wrapWriteBuilderWithOverwrite(super.newWriteBuilder(info))
  }

  override def newScanBuilder(options: CaseInsensitiveStringMap): CSVScanBuilder = {
    val mergedOptions =
      this.options.asCaseSensitiveMap().asScala ++ options.asCaseSensitiveMap().asScala
    CSVScanBuilder(
      sparkSession,
      fileIndex,
      schema,
      dataSchema,
      new CaseInsensitiveStringMap(mergedOptions.asJava))
  }

  override lazy val fileIndex: PartitioningAwareFileIndex = {
    SparkFormatTable.createFileIndex(
      options,
      sparkSession,
      paths,
      userSpecifiedSchema,
      partitionSchema())
  }
}

class PartitionedTextTable(
    name: String,
    sparkSession: SparkSession,
    options: CaseInsensitiveStringMap,
    paths: Seq[String],
    userSpecifiedSchema: Option[StructType],
    fallbackFileFormat: Class[_ <: FileFormat],
    override val partitionSchema_ : StructType)
  extends TextTable(name, sparkSession, options, paths, userSpecifiedSchema, fallbackFileFormat)
  with PartitionedFormatTable {

  override def newWriteBuilder(info: LogicalWriteInfo): WriteBuilder = {
    wrapWriteBuilderWithOverwrite(super.newWriteBuilder(info))
  }

  override def newScanBuilder(options: CaseInsensitiveStringMap): TextScanBuilder = {
    val mergedOptions =
      this.options.asCaseSensitiveMap().asScala ++ options.asCaseSensitiveMap().asScala
    TextScanBuilder(
      sparkSession,
      fileIndex,
      schema,
      dataSchema,
      new CaseInsensitiveStringMap(mergedOptions.asJava))
  }

  override lazy val fileIndex: PartitioningAwareFileIndex = {
    SparkFormatTable.createFileIndex(
      options,
      sparkSession,
      paths,
      userSpecifiedSchema,
      partitionSchema())
  }
}

class PartitionedOrcTable(
    name: String,
    sparkSession: SparkSession,
    options: CaseInsensitiveStringMap,
    paths: Seq[String],
    userSpecifiedSchema: Option[StructType],
    fallbackFileFormat: Class[_ <: FileFormat],
    override val partitionSchema_ : StructType
) extends OrcTable(name, sparkSession, options, paths, userSpecifiedSchema, fallbackFileFormat)
  with PartitionedFormatTable {

  override def newWriteBuilder(info: LogicalWriteInfo): WriteBuilder = {
    wrapWriteBuilderWithOverwrite(super.newWriteBuilder(info))
  }

  override lazy val fileIndex: PartitioningAwareFileIndex = {
    SparkFormatTable.createFileIndex(
      options,
      sparkSession,
      paths,
      userSpecifiedSchema,
      partitionSchema())
  }
}

class PartitionedParquetTable(
    name: String,
    sparkSession: SparkSession,
    options: CaseInsensitiveStringMap,
    paths: Seq[String],
    userSpecifiedSchema: Option[StructType],
    fallbackFileFormat: Class[_ <: FileFormat],
    override val partitionSchema_ : StructType
) extends ParquetTable(name, sparkSession, options, paths, userSpecifiedSchema, fallbackFileFormat)
  with PartitionedFormatTable {

  override def newWriteBuilder(info: LogicalWriteInfo): WriteBuilder = {
    wrapWriteBuilderWithOverwrite(super.newWriteBuilder(info))
  }

  override lazy val fileIndex: PartitioningAwareFileIndex = {
    SparkFormatTable.createFileIndex(
      options,
      sparkSession,
      paths,
      userSpecifiedSchema,
      partitionSchema())
  }
}

class PartitionedJsonTable(
    name: String,
    sparkSession: SparkSession,
    options: CaseInsensitiveStringMap,
    paths: Seq[String],
    userSpecifiedSchema: Option[StructType],
    fallbackFileFormat: Class[_ <: FileFormat],
    override val partitionSchema_ : StructType)
  extends JsonTable(name, sparkSession, options, paths, userSpecifiedSchema, fallbackFileFormat)
  with PartitionedFormatTable {

  override def newWriteBuilder(info: LogicalWriteInfo): WriteBuilder = {
    wrapWriteBuilderWithOverwrite(super.newWriteBuilder(info))
  }

  override lazy val fileIndex: PartitioningAwareFileIndex = {
    SparkFormatTable.createFileIndex(
      options,
      sparkSession,
      paths,
      userSpecifiedSchema,
      partitionSchema())
  }
}
