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

import org.apache.spark.sql.Row

import java.io.File
import java.nio.file.Files

class CloneProcedureTest extends CloneProcedureTestBase {

  /**
   * Replaces the data file of a table by a file with one row written by Spark, so that the file has
   * other column names than the table.
   */
  private def replaceDataFile(table: String, format: String, selectExprs: String*): Unit = {
    val dir = partitionDir(table, "")
    Files.createDirectories(dir.toPath)
    withTempDir {
      tmp =>
        val written = new File(tmp, "written")
        spark
          .range(1)
          .selectExpr(selectExprs: _*)
          .coalesce(1)
          .write
          .format(format)
          .save(written.getPath)
        dir.listFiles().filter(_.getName.startsWith("part-")).foreach(f => Files.delete(f.toPath))
        val file = written.listFiles().filter(_.getName.startsWith("part-")).head
        Files.copy(file.toPath, new File(dir, file.getName).toPath)
    }
    sql(s"REFRESH TABLE $table")
  }

  test("Clone procedure: only the selected partition of an existing target is replaced") {
    val source = s"$sparkCatalogName.$hiveDbName.clone_src_existing"
    val target = s"paimon.$dbName0.clone_dst_existing"
    withTempDir {
      externalDir =>
        withTable(source, target) {
          sql(s"CREATE TABLE $source (id INT, dt STRING) USING parquet PARTITIONED BY (dt)")
          sql(s"INSERT INTO $source VALUES (1, 'p1'), (2, 'p2')")
          sql(s"INSERT INTO $source VALUES (3, 'p1')")
          // The target has a column the source does not have, overwrites the whole table unless
          // the partitions to replace are given, and keeps its data files in an external path.
          sql(s"""
                 |CREATE TABLE $target (extra STRING, id INT, dt STRING)
                 |PARTITIONED BY (dt)
                 |TBLPROPERTIES (
                 |  'bucket' = '-1',
                 |  'file.format' = 'parquet',
                 |  'dynamic-partition-overwrite' = 'false',
                 |  'data-file.external-paths' = 'file://${externalDir.getCanonicalPath}',
                 |  'data-file.external-paths.strategy' = 'round-robin')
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

      assert(dataFiles(tableDir("clone_dst_bad")) == 0)
    }
  }

  test("Clone procedure: a failed job removes the files of the finished tasks") {
    val source = s"$sparkCatalogName.$hiveDbName.clone_src_job"
    val target = s"paimon.$dbName0.clone_dst_job"
    withTempDir {
      externalDir =>
        withTable(source, target) {
          sql(s"CREATE TABLE $source (id INT, dt STRING) USING parquet PARTITIONED BY (dt)")
          sql(s"INSERT INTO $source VALUES (1, 'p1'), (2, 'p2')")
          sql(s"""
                 |CREATE TABLE $target (id INT, dt STRING)
                 |PARTITIONED BY (dt)
                 |TBLPROPERTIES (
                 |  'bucket' = '-1',
                 |  'file.format' = 'parquet',
                 |  'data-file.external-paths' = 'file://${externalDir.getCanonicalPath}',
                 |  'data-file.external-paths.strategy' = 'round-robin')
                 |""".stripMargin)
          // The task of dt=p1 finishes first. The file of dt=p2 is larger and can not be read, so
          // its task fails after the copy.
          partitionDir(source, "dt=p2")
            .listFiles()
            .filter(_.getName.startsWith("part-"))
            .foreach(file => Files.write(file.toPath, new Array[Byte](16 * 1024 * 1024)))

          intercept[Exception](
            clone("clone_src_job", "clone_dst_job", "copy_files => true, parallelism => 2"))

          assert(dataFiles(tableDir("clone_dst_job"), externalDir) == 0)
        }
    }
  }

  test("Clone procedure: a file without rows is not copied to a data evolution target") {
    val source = s"$sparkCatalogName.$hiveDbName.clone_src_zero"
    val target = s"paimon.$dbName0.clone_dst_zero"
    withTable(source, target) {
      sql(s"CREATE TABLE $source (id INT, dt STRING) USING parquet PARTITIONED BY (dt)")
      sql(s"INSERT INTO $source VALUES (1, 'p1'), (2, 'p1')")
      // A valid Parquet file with the schema of the source and no row, written by Spark
      val dir = partitionDir(source, "dt=p1")
      val written = new File(tempHiveDBDir, "clone_zero_rows")
      spark
        .range(0)
        .selectExpr("CAST(id AS INT) AS id")
        .coalesce(1)
        .write
        .mode("overwrite")
        .parquet(written.getCanonicalPath)
      val empty = written.listFiles().filter(_.getName.endsWith(".parquet")).head
      Files.copy(empty.toPath, new File(dir, "empty.parquet").toPath)
      val nonEmptyFiles = dir.listFiles().count(_.getName.startsWith("part-"))
      sql(s"""
             |CREATE TABLE $target (id INT, dt STRING)
             |PARTITIONED BY (dt)
             |TBLPROPERTIES (
             |  'bucket' = '-1',
             |  'file.format' = 'parquet',
             |  'row-tracking.enabled' = 'true',
             |  'data-evolution.enabled' = 'true')
             |""".stripMargin)

      checkAnswer(clone("clone_src_zero", "clone_dst_zero", "copy_files => true"), Row(true) :: Nil)

      checkAnswer(sql(s"SELECT id, dt FROM $target"), Row(1, "p1") :: Row(2, "p1") :: Nil)
      assert(dataFiles(tableDir("clone_dst_zero")) == nonEmptyFiles)
    }
  }

  test("Clone procedure: invalid arguments are rejected and create nothing") {
    val source = s"$sparkCatalogName.$hiveDbName.clone_src_invalid"
    withTable(source) {
      sql(s"CREATE TABLE $source (id INT, dt STRING) USING parquet PARTITIONED BY (dt)")
      sql(s"INSERT INTO $source VALUES (1, 'p1')")
      Seq(
        "copy_files => false" -> "copy_files",
        "parallelism => 1" -> "copy_files",
        "copy_files => true, parallelism => 0" -> "parallelism",
        // id is not a partition column
        "copy_files => true, where => \"id = 1\"" -> "id"
      ).foreach {
        case (options, message) =>
          val e = intercept[Exception](
            clone("clone_src_invalid", "clone_dst_invalid", options, "clone_invalid_db"))
          assert(e.getMessage.contains(message))
      }

      assert(
        !sql("SHOW NAMESPACES IN paimon")
          .collect()
          .map(_.getString(0))
          .contains("clone_invalid_db"))
    }
  }

  /**
   * A file which Spark and Hive read as the columns of the table, by position or ignoring the case,
   * but which Paimon would read as null because it reads the columns by name.
   *
   * @param what
   *   the unreadable column
   * @param columns
   *   the columns of the table
   * @param written
   *   the expressions of the columns of the file
   * @param targetRow
   *   the row of the target, which must survive the failed clone
   * @param name
   *   the name of the column in the message
   */
  private case class UnreadableFile(
      format: String,
      what: String,
      columns: String,
      written: Seq[String],
      targetRow: String,
      name: String)

  private val unreadableFiles: Seq[UnreadableFile] =
    Seq(
      UnreadableFile(
        "orc",
        "positional column",
        "id INT",
        Seq("CAST(42 AS INT) AS `_col0`"),
        "99",
        "_col0"),
      UnreadableFile(
        "parquet",
        "column which differs by case",
        "id INT",
        Seq("CAST(42 AS INT) AS `ID`"),
        "99",
        "ID")
    ) ++ Seq("orc", "parquet").flatMap {
      format =>
        Seq(
          UnreadableFile(
            format,
            "struct field which differs by case",
            "id INT, s STRUCT<a: INT>",
            Seq("CAST(42 AS INT) AS id", "named_struct('A', CAST(7 AS INT)) AS s"),
            "99, NULL",
            "s.A"
          ),
          UnreadableFile(
            format,
            "struct field in an array which differs by case",
            "id INT, s ARRAY<STRUCT<a: INT>>",
            Seq("CAST(42 AS INT) AS id", "array(named_struct('A', CAST(7 AS INT))) AS s"),
            "99, NULL",
            "s.element.A"
          ),
          UnreadableFile(
            format,
            "struct field in a map which differs by case",
            "id INT, s MAP<STRING, STRUCT<a: INT>>",
            Seq("CAST(42 AS INT) AS id", "map('k', named_struct('A', CAST(7 AS INT))) AS s"),
            "99, NULL",
            "s.value.A"
          )
        )
    }

  unreadableFiles.zipWithIndex.foreach {
    case (file, i) =>
      test(s"Clone procedure: a file with a ${file.what} is rejected (${file.format})") {
        val name = s"clone_unreadable_$i"
        val source = s"$sparkCatalogName.$hiveDbName.${name}_src"
        val target = s"paimon.$dbName0.${name}_dst"
        withTable(source, target) {
          sql(s"CREATE TABLE $source (${file.columns}) USING ${file.format}")
          replaceDataFile(source, file.format, file.written: _*)
          checkAnswer(sql(s"SELECT id FROM $source"), Row(42) :: Nil)
          sql(s"""
                 |CREATE TABLE $target (${file.columns})
                 |TBLPROPERTIES ('bucket' = '-1', 'file.format' = '${file.format}')
                 |""".stripMargin)
          sql(s"INSERT INTO $target SELECT ${file.targetRow}")
          val filesBefore = dataFiles(tableDir(s"${name}_dst"))

          val e = intercept[Exception](clone(s"${name}_src", s"${name}_dst", "copy_files => true"))

          assert(e.getMessage.contains(file.name))
          // the data of the target is not overwritten and no copied file is left
          checkAnswer(sql(s"SELECT id FROM $target"), Row(99) :: Nil)
          assert(dataFiles(tableDir(s"${name}_dst")) == filesBefore)
        }
      }
  }

  Seq("orc", "parquet").foreach {
    format =>
      test(
        s"Clone procedure: a column or a field which a file does not have is read as null ($format)") {
        val source = s"$sparkCatalogName.$hiveDbName.clone_src_absent_$format"
        val target = s"paimon.$dbName0.clone_dst_absent_$format"
        withTable(source, target) {
          sql(
            s"CREATE TABLE $source (id INT, extra STRING, s STRUCT<a: INT, b: INT>) USING $format")
          // A file which was written before the column extra and the field b were added, and which
          // has a field zz that the table does not have
          replaceDataFile(
            source,
            format,
            "CAST(42 AS INT) AS id",
            "named_struct('a', CAST(7 AS INT), 'zz', CAST(9 AS INT)) AS s")
          val expected = Row(42, null, 7, null) :: Nil
          checkAnswer(sql(s"SELECT id, extra, s.a, s.b FROM $source"), expected)

          checkAnswer(
            clone(s"clone_src_absent_$format", s"clone_dst_absent_$format", "copy_files => true"),
            Row(true) :: Nil)

          checkAnswer(sql(s"SELECT id, extra, s.a, s.b FROM $target"), expected)
        }
      }
  }
}
