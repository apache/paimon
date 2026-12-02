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

import org.apache.spark.sql.{DataFrame, Row}

import java.io.File
import java.net.URI
import java.nio.file.{Files, Paths}

class CloneProcedureTest extends PaimonHiveTestBase {

  private lazy val sourceConfig =
    s"metastore=hive;uri=$hiveUri;warehouse=${tempHiveDBDir.getCanonicalPath}"
  private lazy val targetConfig =
    s"metastore=filesystem;warehouse=${tempDBDir.getCanonicalPath}"

  private def clone(source: String, target: String, options: String): DataFrame = {
    sql(s"""
           |CALL paimon.sys.clone(
           |  database => '$hiveDbName',
           |  `table` => '$source',
           |  catalog_conf => '$sourceConfig',
           |  target_database => '$dbName0',
           |  target_table => '$target',
           |  target_catalog_conf => '$targetConfig',
           |  $options
           |)
           |""".stripMargin.trim)
  }

  private def partitionDir(table: String, partition: String): File = {
    val location = sql(s"DESCRIBE TABLE EXTENDED $table")
      .where("col_name = 'Location'")
      .head()
      .getString(1)
    Paths.get(new URI(location)).resolve(partition).toFile
  }

  private def targetDataFiles(table: String): Long = {
    val files = Files.walk(Paths.get(tempDBDir.getCanonicalPath, s"$dbName0.db", table))
    try {
      files
        .filter(path => Files.isRegularFile(path) && path.getFileName.toString.startsWith("data-"))
        .count()
    } finally {
      files.close()
    }
  }

  test("Clone procedure: only the selected partition of an existing target is replaced") {
    val source = s"$sparkCatalogName.$hiveDbName.clone_src_existing"
    val target = s"paimon.$dbName0.clone_dst_existing"
    withTable(source, target) {
      sql(s"CREATE TABLE $source (id INT, dt STRING) USING parquet PARTITIONED BY (dt)")
      sql(s"INSERT INTO $source VALUES (1, 'p1'), (2, 'p2')")
      sql(s"INSERT INTO $source VALUES (3, 'p1')")
      // The target has a column the source does not have, and overwrites the whole table
      // unless the partitions to replace are given.
      sql(s"""
             |CREATE TABLE $target (extra STRING, id INT, dt STRING)
             |PARTITIONED BY (dt)
             |TBLPROPERTIES (
             |  'bucket' = '-1',
             |  'file.format' = 'parquet',
             |  'dynamic-partition-overwrite' = 'false')
             |""".stripMargin)
      sql(s"INSERT INTO $target VALUES ('replace', 10, 'p1'), ('keep', 20, 'p2')")

      checkAnswer(
        clone(
          "clone_src_existing",
          "clone_dst_existing",
          "copy_files => true, parallelism => 2, where => \"dt = 'p1'\""),
        Row(true) :: Nil)

      checkAnswer(
        sql(s"SELECT extra, id, dt FROM $target"),
        Row(null, 1, "p1") :: Row(null, 3, "p1") :: Row("keep", 20, "p2") :: Nil)
      checkAnswer(
        sql(s"SELECT id, dt FROM $source"),
        Row(1, "p1") :: Row(2, "p2") :: Row(3, "p1") :: Nil)
    }
  }

  test("Clone procedure: create the target, clone the null partition and recursive_listing") {
    val source = s"$sparkCatalogName.$hiveDbName.clone_src_new"
    val target = s"paimon.$dbName0.clone_dst_new"
    withTable(source, target) {
      sql(s"CREATE TABLE $source (id INT, dt STRING) USING parquet PARTITIONED BY (dt)")
      sql(s"INSERT INTO $source VALUES (1, 'p1'), (2, 'p1'), (3, null)")
      // The files of dt=p1 are in a sub directory, which is listed only with recursive_listing.
      val dir = partitionDir(source, "dt=p1")
      val subDir = Files.createDirectory(new File(dir, "sub").toPath)
      dir.listFiles().filter(_.getName.startsWith("part-")).foreach {
        file => Files.move(file.toPath, subDir.resolve(file.getName))
      }

      checkAnswer(clone("clone_src_new", "clone_dst_new", "copy_files => true"), Row(true) :: Nil)
      checkAnswer(sql(s"SELECT id, dt FROM $target"), Row(3, null) :: Nil)

      checkAnswer(
        clone("clone_src_new", "clone_dst_new", "copy_files => true, recursive_listing => true"),
        Row(true) :: Nil)
      checkAnswer(
        sql(s"SELECT id, dt FROM $target"),
        Row(1, "p1") :: Row(2, "p1") :: Row(3, null) :: Nil)
    }
  }

  test("Clone procedure: a failed task removes the files it copied") {
    val source = s"$sparkCatalogName.$hiveDbName.clone_src_bad"
    val target = s"paimon.$dbName0.clone_dst_bad"
    withTable(source, target) {
      sql(s"CREATE TABLE $source (id INT, dt STRING) USING parquet PARTITIONED BY (dt)")
      sql(s"INSERT INTO $source VALUES (1, 'p1')")
      // The files are copied in the order of their paths. The first one is a Parquet file. The
      // second one is listed as a Parquet file, but its statistics can not be read after the copy.
      Files.write(new File(partitionDir(source, "dt=p1"), "zz-bad").toPath, "bad".getBytes)

      intercept[Exception](
        clone("clone_src_bad", "clone_dst_bad", "copy_files => true, parallelism => 1"))

      assert(targetDataFiles("clone_dst_bad") == 0)
    }
  }

  test("Clone procedure: a failed job removes the files of the finished tasks") {
    val source = s"$sparkCatalogName.$hiveDbName.clone_src_job"
    val target = s"paimon.$dbName0.clone_dst_job"
    withTable(source, target) {
      sql(s"CREATE TABLE $source (id INT, dt STRING) USING parquet PARTITIONED BY (dt)")
      sql(s"INSERT INTO $source VALUES (1, 'p1'), (2, 'p2')")
      // The task of dt=p1 finishes first. The file of dt=p2 is larger and can not be read, so its
      // task fails after the copy.
      partitionDir(source, "dt=p2")
        .listFiles()
        .filter(_.getName.startsWith("part-"))
        .foreach(file => Files.write(file.toPath, new Array[Byte](16 * 1024 * 1024)))

      intercept[Exception](
        clone("clone_src_job", "clone_dst_job", "copy_files => true, parallelism => 2"))

      assert(targetDataFiles("clone_dst_job") == 0)
    }
  }

  test("Clone procedure: invalid arguments are rejected") {
    Seq(
      "copy_files => false" -> "copy_files",
      "parallelism => 1" -> "copy_files",
      "copy_files => true, parallelism => 0" -> "parallelism"
    ).foreach {
      case (options, message) =>
        val e = intercept[Exception](clone("any_source", "any_target", options))
        assert(e.getMessage.contains(message))
    }
  }
}
