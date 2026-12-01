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
import org.apache.paimon.format.json.JsonOptions
import org.apache.paimon.options.ConfigOption
import org.apache.paimon.spark.SparkTable
import org.apache.paimon.spark.util.OptionUtils
import org.apache.paimon.table.{FallbackReadFileStoreTable, FileStoreTable, Table}

import org.apache.spark.sql.catalyst.plans.logical.{DeleteFromTable, LogicalPlan, MergeIntoTable, UpdateTable}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.connector.catalog.TableCapability
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.internal.SQLConf

import java.util.{Collections, HashMap => JHashMap, Map => JMap}

import scala.collection.JavaConverters._
import scala.util.Try

/**
 * Spark 4.3 merges scans of a data table in `MergeSubplans`, which replaces Paimon's
 * `MergePaimonScalarSubqueries` there. A merged scan reads the columns of both scans, so only
 * tables whose rows do not depend on the columns read opt in. That excludes system and search
 * tables, and tables whose options, or those of a fallback branch, enable query auth (the catalog
 * returns row filters for the columns a scan reads), set the CSV mode to `dropmalformed` (a
 * malformed field drops its row only when it is read), ignore JSON parse errors (whether a line
 * parses can depend on the types read), or ignore corrupt or lost files (a read of more columns can
 * fail where a narrower one does not, and a data-evolution table keeps columns in separate files).
 */
object PaimonScanMerging extends Rule[LogicalPlan] {

  def capabilities(table: Table): Seq[TableCapability] = table match {
    case t: FileStoreTable
        if appliesStatementOptions && readsSameRowsForAnyColumns(t, Collections.emptyMap()) =>
      Seq(TableCapability.SCAN_MERGING)
    case _ => Seq.empty
  }

  // A catalog table sees the statement's options only after `apply` copies them.
  private def appliesStatementOptions: Boolean = {
    val conf = SQLConf.get
    OptionUtils.paimonExtensionEnabled(conf) &&
    !conf.optimizerExcludedRules.exists(_.split(",").map(_.trim).contains(ruleName))
  }

  // The statement's options override the table's, as in `newScanBuilder`. A boolean that does not
  // parse withholds the capability. A CSV mode that does not parse fails every CSV read whatever
  // columns it reads, so it does not.
  private def readsSameRowsForAnyColumns(
      table: FileStoreTable,
      statementOptions: JMap[String, String]): Boolean = {
    val ownOptions = Try {
      val merged = new JHashMap[String, String](table.options())
      merged.putAll(statementOptions)
      val options = CoreOptions.fromMap(merged)
      !options.queryAuthEnabled() &&
      !Try(options.toConfiguration.get(CsvOptions.MODE)).toOption
        .contains(CsvOptions.Mode.DROPMALFORMED) &&
      !options.scanIgnoreCorruptFile() &&
      !options.scanIgnoreLostFile() &&
      !options.toConfiguration.get(JsonOptions.JSON_IGNORE_PARSE_ERRORS)
    }.getOrElse(false)
    ownOptions && (table match {
      case f: FallbackReadFileStoreTable => readsSameRowsForAnyColumns(f.other(), statementOptions)
      case _ => true
    })
  }

  private val scanOptionKeys: Set[String] =
    Seq[ConfigOption[_]](
      CoreOptions.QUERY_AUTH_ENABLED,
      CsvOptions.MODE,
      CoreOptions.SCAN_IGNORE_CORRUPT_FILE,
      CoreOptions.SCAN_IGNORE_LOST_FILE,
      JsonOptions.JSON_IGNORE_PARSE_ERRORS
    )
      .flatMap(option => option.key() +: option.fallbackKeys().asScala.map(_.getKey).toSeq)
      .toSet

  /**
   * The catalog loads a table without the statement's options, which only reach the scan. When they
   * withhold `SCAN_MERGING`, copies those of `scanOptionKeys` to the table of each relation read.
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
        withScanOptions(relation).getOrElse(relation)
    }
  }

  private def withScanOptions(relation: DataSourceV2Relation): Option[DataSourceV2Relation] = {
    val options = relation.options
      .asCaseSensitiveMap()
      .asScala
      .filter { case (key, _) => scanOptionKeys.contains(key) }
      .asJava
    relation.table match {
      case sparkTable: SparkTable if !options.isEmpty =>
        sparkTable.table match {
          case table: FileStoreTable
              if capabilities(table).nonEmpty && !readsSameRowsForAnyColumns(table, options) =>
            // These keys do not change which class `SparkTable.of` returns.
            Some(relation.copy(table = SparkTable.of(table.copyWithoutTimeTravel(options))))
          case _ => None
        }
      case _ => None
    }
  }
}
