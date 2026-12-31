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
import org.apache.paimon.options.{ConfigOption, Options}
import org.apache.paimon.table.{FallbackReadFileStoreTable, Table}

import java.util.{HashMap => JHashMap, Map => JMap}

import scala.collection.JavaConverters._
import scala.util.Try

/**
 * The table and statement options that can make the rows of a scan depend on the columns it reads,
 * for the rules that merge two scans of one table.
 */
object ScanOptionChecks {

  // Each of these, when on, can make the rows depend on the columns read.
  private val booleanOptions: Seq[ConfigOption[java.lang.Boolean]] = Seq(
    CoreOptions.QUERY_AUTH_ENABLED,
    CoreOptions.SCAN_IGNORE_CORRUPT_FILE,
    CoreOptions.SCAN_IGNORE_LOST_FILE,
    JsonOptions.JSON_IGNORE_PARSE_ERRORS
  )

  /** The keys of the options checked here, with their fallback keys. */
  val keys: Set[String] = (booleanOptions.flatMap(keysOf) ++ keysOf(CsvOptions.MODE)).toSet

  private def keysOf(option: ConfigOption[_]): Seq[String] =
    option.key() +: option.fallbackKeys().asScala.map(_.getKey).toSeq

  /**
   * Whether a scan of `table` returns the same rows whatever columns it reads. The statement's
   * options override those of the table, as in `newScanBuilder`. The other branch of a
   * `FallbackReadFileStoreTable` is checked the same way (a chain table nests its delta branch one
   * level deeper). A boolean that does not parse withholds it. By default an unrecognized CSV mode
   * is allowed, since a Parquet table can use the fallback key `mode` for another purpose.
   *
   * @param csvModeAllowed
   *   the CSV modes under which the rows do not depend on the columns read
   */
  def readsSameRowsForAnyColumns(
      table: Table,
      statementOptions: JMap[String, String],
      csvModeAllowed: CsvOptions.Mode => Boolean,
      allowInvalidCsvMode: Boolean = true): Boolean = {
    val ownOptions = Try {
      val merged = new JHashMap[String, String](table.options())
      merged.putAll(statementOptions)
      val options = Options.fromMap(merged)
      !booleanOptions.exists(option => options.get(option)) &&
      Try(options.get(CsvOptions.MODE)).toOption.fold(allowInvalidCsvMode)(csvModeAllowed)
    }.getOrElse(false)
    ownOptions && (table match {
      case f: FallbackReadFileStoreTable =>
        readsSameRowsForAnyColumns(f.other(), statementOptions, csvModeAllowed, allowInvalidCsvMode)
      case _ => true
    })
  }
}
