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

package org.apache.paimon.spark.util

import org.apache.paimon.CoreOptions
import org.apache.paimon.catalog.{CatalogUtils, Identifier}
import org.apache.paimon.options.ConfigOption
import org.apache.paimon.spark.{SparkCatalogOptions, SparkConnectorOptions}
import org.apache.paimon.table.Table

import org.apache.spark.internal.Logging
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.SQLConfHelper
import org.apache.spark.sql.internal.StaticSQLConf

import java.util.{Collections, HashMap => JHashMap, Map => JMap}
import java.util.regex.Pattern

import scala.collection.JavaConverters._

object OptionUtils extends SQLConfHelper with Logging {

  private val PAIMON_OPTION_PREFIX = "spark.paimon."
  private val SPARK_CATALOG_PREFIX = "spark.sql.catalog."
  private val PAIMON_SPARK_SESSION_EXTENSIONS =
    "org.apache.paimon.spark.extensions.PaimonSparkSessionExtensions"

  def paimonExtensionEnabled(sparkSession: SparkSession): Boolean = {
    sparkSession.sessionState.conf
      .getConf(StaticSQLConf.SPARK_SESSION_EXTENSIONS)
      .getOrElse(Seq.empty)
      .contains(PAIMON_SPARK_SESSION_EXTENSIONS)
  }

  def getOptionString(option: ConfigOption[_]): String = {
    conf.getConfString(s"$PAIMON_OPTION_PREFIX${option.key()}", option.defaultValue().toString)
  }

  private def requiredSparkConfsCheckEnabled(sparkSession: SparkSession): Boolean = {
    sparkSession.sessionState.conf
      .getConfString(
        s"$PAIMON_OPTION_PREFIX${SparkConnectorOptions.REQUIRED_SPARK_CONFS_CHECK_ENABLED.key()}",
        SparkConnectorOptions.REQUIRED_SPARK_CONFS_CHECK_ENABLED.defaultValue().toString
      )
      .toBoolean
  }

  def checkRequiredConfigurations(sparkSession: SparkSession): Unit = {
    if (requiredSparkConfsCheckEnabled(sparkSession) && !paimonExtensionEnabled(sparkSession)) {
      throw new RuntimeException(
        """
          |When using Paimon, it is necessary to configure `spark.sql.extensions` and ensure that it includes `org.apache.paimon.spark.extensions.PaimonSparkSessionExtensions`.
          |You can disable this check by configuring `spark.paimon.requiredSparkConfsCheck.enabled` to `false`, but it is strongly discouraged to do so.
          |""".stripMargin)
    }
  }

  def useV2Write(options: JMap[String, String] = Collections.emptyMap()): Boolean = {
    // Catalog and source loading already merge session and operation options into table options.
    // Reading the session flag again as a veto would discard more specific overrides.
    Option(options.get(SparkConnectorOptions.USE_V2_WRITE.key()))
      .getOrElse(getOptionString(SparkConnectorOptions.USE_V2_WRITE))
      .toBoolean
  }

  def writeParallelism(options: CoreOptions): Option[Int] = {
    Option(options.toConfiguration.get(SparkConnectorOptions.SINK_PARALLELISM))
      .map(_.intValue())
      .filter(_ > 0)
  }

  def writeMergeSchemaEnabled(): Boolean = {
    getOptionString(SparkConnectorOptions.MERGE_SCHEMA).toBoolean
  }

  def hiveStyleDynamicPartitionEnabled(): Boolean = {
    getOptionString(SparkConnectorOptions.HIVE_STYLE_DYNAMIC_PARTITION_ENABLED).toBoolean
  }

  def writeMergeSchemaExplicitCastEnabled(): Boolean = {
    getOptionString(SparkConnectorOptions.EXPLICIT_CAST).toBoolean
  }

  def writeMergeSchemaTypeWideningEnabled(): Boolean = {
    getOptionString(SparkConnectorOptions.TYPE_WIDENING).toBoolean
  }

  def dataEvolutionUpdateConflictRetryMaxAttempts(): Int = {
    getOptionString(SparkConnectorOptions.DATA_EVOLUTION_UPDATE_CONFLICT_RETRY_MAX_ATTEMPTS).toInt
  }

  def dataEvolutionUpdateConflictRetryWaitMs(): Long = {
    getOptionString(SparkConnectorOptions.DATA_EVOLUTION_UPDATE_CONFLICT_RETRY_WAIT_MS).toLong
  }

  def legacyTimestampMappingEnabled(): Boolean = {
    getOptionString(SparkConnectorOptions.LEGACY_TIMESTAMP_MAPPING).toBoolean
  }

  def v1FunctionEnabled(): Boolean = {
    // Aligned with the Spark version gate in SparkCatalog#initialize.
    getOptionString(SparkCatalogOptions.V1FUNCTION_ENABLED).toBoolean &&
    org.apache.spark.SPARK_VERSION >= "3.4"
  }

  def readAllowFullScan(): Boolean = {
    getOptionString(SparkConnectorOptions.READ_ALLOW_FULL_SCAN).toBoolean
  }

  def sourceSplitTargetSizeWithColumnPruning(): Boolean = {
    getOptionString(SparkConnectorOptions.SOURCE_SPLIT_TARGET_SIZE_WITH_COLUMN_PRUNING).toBoolean
  }

  def formatTableRepairCollectStatistics(): Boolean = {
    getOptionString(SparkConnectorOptions.FORMAT_TABLE_REPAIR_COLLECT_STATISTICS).toBoolean
  }

  def formatTableStatisticsParallelism(): Int = {
    getOptionString(SparkConnectorOptions.FORMAT_TABLE_STATISTICS_PARALLELISM).toInt
  }

  private def mergeSQLConf(extraOptions: JMap[String, String]): JMap[String, String] = {
    val mergedOptions = new JHashMap[String, String](
      conf.getAllConfs
        .filterKeys(_.startsWith(PAIMON_OPTION_PREFIX))
        .map {
          case (key, value) =>
            key.stripPrefix(PAIMON_OPTION_PREFIX) -> value
        }
        .toMap
        .asJava)
    mergedOptions.putAll(extraOptions)
    mergedOptions
  }

  private lazy val tableOptionKeys = CoreOptions.getOptions.asScala.flatMap {
    option => option.key() +: option.fallbackKeys().asScala.map(_.getKey).toSeq
  }.toSet

  // Prefer a complete option key when a legacy unquoted name is ambiguous.
  // For example, *.orders.scan.bucket sets scan.bucket on orders. Setting bucket
  // on orders.scan requires *.`orders.scan`.bucket.
  private def unquotedTablePattern(name: String): String = {
    val conflicts = name.indices.filter(name(_) == '.').flatMap {
      i =>
        val prefix = name.substring(i + 1) + "."
        tableOptionKeys.collect {
          case key if key.startsWith(prefix) => Pattern.quote(key.substring(prefix.length))
        }
    }
    val bare = Pattern.quote(name)
    if (conflicts.isEmpty) bare else s"$bare(?!\\.(?:${conflicts.mkString("|")})$$)"
  }

  private def mergeSQLConfWithIdentifier(
      extraOptions: JMap[String, String],
      catalogName: String,
      ident: Identifier,
      nestedNamespaces: Boolean): JMap[String, String] = {
    def component(name: String, database: Boolean, requireQuotes: Boolean = false): String = {
      if (!nestedNamespaces) {
        Pattern.quote(name)
      } else {
        val quoted = Pattern.quote("`" + name.replace("`", "``") + "`")
        if (name.contains("`") || requireQuotes) quoted
        else if (database) s"${Pattern.quote(name)}|$quoted"
        else s"${unquotedTablePattern(name)}|$quoted"
      }
    }

    // sales.cn.orders targets orders in sales.cn. Only dots in the table name
    // need quoting, not those in a branch suffix such as $branch_release.v1.
    val database = component(ident.getDatabaseName, database = true)
    val dottedTable = nestedNamespaces && ident.getTableName.contains(".")
    val table = component(ident.getObjectName, database = false, requireQuotes = dottedTable)
    // In *.cn.orders the wildcard already consumes the entire database.
    val anyDatabaseTable =
      if (dottedTable) component(ident.getObjectName, database = false) else table
    val prefix = Pattern.quote(PAIMON_OPTION_PREFIX)
    val catalog = Pattern.quote(catalogName)
    val tableOptionsPattern = Pattern.compile(
      s"^$prefix(?:$catalog|\\*)\\." +
        s"(?:(?:$database)\\.(?:$table|\\*)|\\*\\.(?:$anyDatabaseTable|\\*))\\.(.+)")
    val mergedOptions = org.apache.paimon.options.OptionsUtils
      .convertToDynamicTableProperties(
        conf.getAllConfs.asJava,
        PAIMON_OPTION_PREFIX,
        tableOptionsPattern,
        1)
    if (
      extraOptions.containsKey(CoreOptions.SCAN_VERSION.key()) ||
      extraOptions.containsKey(CoreOptions.SCAN_TIMESTAMP_MILLIS.key())
    ) {
      // VERSION AS OF and TIMESTAMP AS OF replace the session's time travel selection.
      Seq(
        CoreOptions.SCAN_MODE,
        CoreOptions.SCAN_VERSION,
        CoreOptions.SCAN_SNAPSHOT_ID,
        CoreOptions.SCAN_TAG_NAME,
        CoreOptions.SCAN_WATERMARK,
        CoreOptions.SCAN_TIMESTAMP,
        CoreOptions.SCAN_TIMESTAMP_MILLIS
      ).foreach {
        option =>
          mergedOptions.remove(option.key())
          option.fallbackKeys().asScala.foreach(key => mergedOptions.remove(key.getKey))
      }
    }
    mergedOptions.putAll(extraOptions)
    mergedOptions
  }

  def copyWithSQLConf[T <: Table](
      table: T,
      catalogName: String = null,
      ident: Identifier = null,
      extraOptions: JMap[String, String] = new JHashMap[String, String]()): T = {
    val mergedOptions = getMergedOptions(catalogName, ident, extraOptions)
    if (mergedOptions.isEmpty) {
      table
    } else {
      table.copy(mergedOptions).asInstanceOf[T]
    }
  }

  def getMergedOptions(
      catalogName: String = null,
      ident: Identifier = null,
      extraOptions: JMap[String, String] = new JHashMap[String, String]()): JMap[String, String] = {
    getMergedOptions(catalogName, ident, extraOptions, nestedNamespaces = false)
  }

  def getMergedOptions(
      catalogName: String,
      ident: Identifier,
      extraOptions: JMap[String, String],
      nestedNamespaces: Boolean): JMap[String, String] = {
    if (catalogName != null && ident != null) {
      mergeSQLConfWithIdentifier(extraOptions, catalogName, ident, nestedNamespaces)
    } else {
      mergeSQLConf(extraOptions)
    }
  }

  def usePaimonFormatTableImplementation(
      catalogName: String,
      ident: Identifier,
      catalogOptions: JMap[String, String],
      tableOptions: JMap[String, String]): Boolean = {
    usePaimonFormatTableImplementation(
      catalogName,
      ident,
      catalogOptions,
      tableOptions,
      nestedNamespaces = false)
  }

  def usePaimonFormatTableImplementation(
      catalogName: String,
      ident: Identifier,
      catalogOptions: JMap[String, String],
      tableOptions: JMap[String, String],
      nestedNamespaces: Boolean): Boolean = {
    val mergedOptions =
      new JHashMap[String, String](CatalogUtils.tableDefaultOptions(catalogOptions))
    mergedOptions.putAll(tableOptions)
    mergedOptions.putAll(
      getMergedOptions(catalogName, ident, Collections.emptyMap(), nestedNamespaces))
    new CoreOptions(mergedOptions).formatTableImplementationIsPaimon
  }

  def withBranchFromOptions(
      catalogName: String = null,
      identifier: Identifier = null,
      extraOptions: JMap[String, String] = new JHashMap[String, String]()
  ): Identifier = {
    if (identifier != null) {
      val branch =
        getMergedOptions(catalogName, identifier, extraOptions).get(CoreOptions.BRANCH.key)
      withBranch(identifier, branch)
    } else {
      identifier
    }
  }

  def withBranch(identifier: Identifier, branch: String): Identifier = {
    if (
      branch != null && branch != Identifier.DEFAULT_MAIN_BRANCH && identifier.getBranchName == null
    ) {
      val resolved = new Identifier(
        identifier.getDatabaseName,
        identifier.getTableName,
        branch,
        identifier.getSystemTableName)
      logWarning(
        s"Using deprecated 'spark.paimon.branch=$branch' to access table '${identifier.getObjectName}'. " +
          s"Please migrate to '${resolved.getObjectName}' syntax, as 'spark.paimon.branch' " +
          s"will be removed in a future version.")
      resolved
    } else {
      identifier
    }
  }
}
