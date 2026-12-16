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

package org.apache.paimon.spark.procedure

import org.apache.paimon.spark.PaimonHiveTestBase
import org.apache.paimon.spark.PaimonHiveTestBase.hiveUri

import org.apache.spark.sql.DataFrame

import java.io.File
import java.net.URI
import java.nio.file.{Files, Paths}

/** The helpers of the tests of the clone procedure. */
abstract class CloneProcedureTestBase extends PaimonHiveTestBase {

  private lazy val sourceConfig =
    s"metastore=hive;uri=$hiveUri;warehouse=${tempHiveDBDir.getCanonicalPath}"
  private lazy val targetConfig =
    s"metastore=filesystem;warehouse=${tempDBDir.getCanonicalPath}"

  protected def clone(
      source: String,
      target: String,
      options: String,
      targetDatabase: String = dbName0): DataFrame = {
    sql(s"""
           |CALL paimon.sys.clone(
           |  database => '$hiveDbName',
           |  `table` => '$source',
           |  catalog_conf => '$sourceConfig',
           |  target_database => '$targetDatabase',
           |  target_table => '$target',
           |  target_catalog_conf => '$targetConfig',
           |  $options
           |)
           |""".stripMargin.trim)
  }

  protected def partitionDir(table: String, partition: String): File = {
    val location = sql(s"DESCRIBE TABLE EXTENDED $table")
      .where("col_name = 'Location'")
      .head()
      .getString(1)
    Paths.get(new URI(location)).resolve(partition).toFile
  }

  protected def tableDir(table: String): File =
    Paths.get(tempDBDir.getCanonicalPath, s"$dbName0.db", table).toFile

  protected def dataFiles(dirs: File*): Long = {
    dirs.map {
      dir =>
        val files = Files.walk(dir.toPath)
        try {
          files
            .filter(
              path => Files.isRegularFile(path) && path.getFileName.toString.startsWith("data-"))
            .count()
        } finally {
          files.close()
        }
    }.sum
  }
}
