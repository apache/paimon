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

import org.apache.paimon.data.BinaryRow
import org.apache.paimon.fs.Path
import org.apache.paimon.spark.PaimonSparkTestBase
import org.apache.paimon.table.{ExpireSnapshotsImpl, FileStoreTable}

import org.apache.spark.sql.Row

import java.io.File

class TableStorageSizeProcedureTest extends PaimonSparkTestBase {

  test("Paimon procedure: empty table has no bytes or files") {
    withTable("empty_size") {
      spark.sql("CREATE TABLE empty_size (id INT) USING paimon")
      val result = spark.sql("CALL sys.table_storage_size('empty_size')")
      assert(result.schema.fieldNames.toSeq == Seq("storage_size_in_bytes", "file_count"))
      checkAnswer(result, Row(0L, 0L))
    }
  }

  test("Paimon procedure: explicit parallelism matches the default result") {
    withTable("parallelism_size") {
      spark.sql("CREATE TABLE parallelism_size (id INT) USING paimon")
      spark.sql("INSERT INTO parallelism_size VALUES (1)")
      val table = loadTable("parallelism_size")
      val bucket = table.store().pathFactory().bucketPath(BinaryRow.EMPTY_ROW, 0)
      val (size, count) = physical(table, bucket)
      assert(size > 0 && count > 0)
      checkAnswer(
        spark.sql("CALL sys.table_storage_size(table => 'parallelism_size', parallelism => 1)"),
        Row(size, count))

      val error = intercept[Exception] {
        spark
          .sql("CALL sys.table_storage_size(table => 'parallelism_size', parallelism => 0)")
          .collect()
      }
      var cause: Throwable = error
      var messages = ""
      while (cause != null) {
        messages += String.valueOf(cause.getMessage) + " "
        cause = cause.getCause
      }
      assert(messages.contains("Parallelism must be positive"))
    }
  }

  test("Paimon procedure: counts every regular file under the bucket directory except temp files") {
    withTable("physical_size") {
      spark.sql("CREATE TABLE physical_size (id INT) USING paimon")
      spark.sql("INSERT INTO physical_size VALUES (1)")
      val table = loadTable("physical_size")
      val bucket = table.store().pathFactory().bucketPath(BinaryRow.EMPTY_ROW, 0)
      val (baseSize, baseCount) = physical(table, bucket)
      assert(baseSize > 0 && baseCount > 0)

      val dataName = "data-00000000-0000-0000-0000-000000000001-0.parquet"
      // Whatever the name, a regular file occupies storage: sidecars, hidden files, files in
      // hidden directories and unrecognized names all count.
      val counted = Seq(
        dataName -> 13,
        "changelog-00000000-0000-0000-0000-000000000002-0.parquet" -> 17,
        (dataName + ".index") -> 19,
        (dataName + ".blobref") -> 19,
        (dataName + ".row") -> 19,
        (dataName + ".crc") -> 19,
        "index-00000000-0000-0000-0000-000000000003-0" -> 19,
        "_SUCCESS" -> 19,
        ".hidden-orphan-file" -> 19,
        "unrecognized-orphan-file" -> 11,
        "archive.tmp" -> 7,
        s"1001/0010/1010/11110000/$dataName" -> 13,
        "1001/0010/1010/11110000/changelog-orphan.parquet" -> 19,
        s".staging/$dataName" -> 37
      )
      counted.foreach { case (name, length) => writeBytes(table, new Path(bucket, name), length) }
      // A writer's in-flight files are not storage yet.
      writeBytes(table, new Path(bucket, dataName).createTempPath(), 23)
      writeBytes(
        table,
        new Path(bucket, "tmp-compacted-changelog-00000000-0000-0000-0000-000000000015"),
        37)

      checkAnswer(
        spark.sql("CALL sys.table_storage_size('physical_size')"),
        Row(baseSize + counted.map(_._2).sum, baseCount + counted.length))
    }
  }

  test("Paimon procedure: compaction files count until physical expiration") {
    withTable("compaction_size") {
      spark.sql("""
                  |CREATE TABLE compaction_size (id INT) USING paimon TBLPROPERTIES (
                  |  'bucket' = '-1',
                  |  'write-only' = 'true',
                  |  'compaction.min.file-num' = '2',
                  |  'snapshot.num-retained.min' = '1',
                  |  'snapshot.num-retained.max' = '10')
                  |""".stripMargin)
      spark.sql("INSERT INTO compaction_size VALUES (1)")
      spark.sql("INSERT INTO compaction_size VALUES (2)")
      val table = loadTable("compaction_size")
      val bucket = table.store().pathFactory().bucketPath(BinaryRow.EMPTY_ROW, 0)
      val oldFiles = table.fileIO().listFiles(bucket, false)
      assert(oldFiles.nonEmpty)
      spark.sql("CALL sys.compact(table => 'compaction_size')")
      val compactedSnapshot = table.snapshotManager().latestSnapshot().id()
      assert(oldFiles.forall(file => table.fileIO().exists(file.getPath)))
      val (beforeExpiration, beforeCount) = physical(table, bucket)
      checkAnswer(
        spark.sql("CALL sys.table_storage_size('compaction_size')"),
        Row(beforeExpiration, beforeCount))

      val expire = table
        .newExpireSnapshots()
        .config(table.coreOptions().expireConfig())
        .asInstanceOf[ExpireSnapshotsImpl]
      assert(
        expire.expireUntil(table.snapshotManager().earliestSnapshotId(), compactedSnapshot) > 0)
      assert(oldFiles.forall(file => !table.fileIO().exists(file.getPath)))
      val (afterExpiration, afterCount) = physical(table, bucket)
      assert(afterExpiration < beforeExpiration && afterCount < beforeCount)
      checkAnswer(
        spark.sql("CALL sys.table_storage_size('compaction_size')"),
        Row(afterExpiration, afterCount))
    }
  }

  test("Paimon procedure: branch identifiers report shared whole table storage") {
    withTable("branch_size") {
      spark.sql("CREATE TABLE branch_size (id INT) USING paimon")
      spark.sql("INSERT INTO branch_size VALUES (1)")
      val table = loadTable("branch_size")
      table.createTag("base", table.snapshotManager().latestSnapshot().id())
      spark.sql(
        "CALL sys.create_branch(table => 'branch_size', branch => 'feature', tag => 'base')")
      val mainQuery = "CALL sys.table_storage_size('branch_size')"
      val branchQuery = s"CALL sys.table_storage_size('$dbName0.`branch_size$$branch_feature`')"
      val base = spark.sql(mainQuery).head()
      assert(base.getLong(0) > 0 && base.getLong(1) > 0)
      checkAnswer(spark.sql(branchQuery), base)
      spark.sql("INSERT INTO branch_size VALUES (2)")
      val afterMainWrite = spark.sql(mainQuery).head()
      assert(afterMainWrite.getLong(0) > base.getLong(0))
      checkAnswer(spark.sql(branchQuery), afterMainWrite)
      spark.sql("INSERT INTO `branch_size$branch_feature` VALUES (3)")
      val afterBranchWrite = spark.sql(branchQuery).head()
      assert(afterBranchWrite.getLong(0) > afterMainWrite.getLong(0))
      checkAnswer(spark.sql(mainQuery), afterBranchWrite)
    }
  }

  test("Paimon procedure: the default layout stays in scope under a path directory") {
    withTable("default_dir_size") {
      spark.sql("""
                  |CREATE TABLE default_dir_size (id INT) USING paimon TBLPROPERTIES (
                  |  'data-file.path-directory' = 'payload')
                  |""".stripMargin)
      spark.sql("INSERT INTO default_dir_size VALUES (1)")
      val table = loadTable("default_dir_size")
      val (customSize, customCount) =
        physical(table, new Path(table.location(), "payload/bucket-0"))
      assert(customCount > 0)
      // Files in the default layout are still below the table location, so they count.
      writeBytes(table, new Path(table.location(), "bucket-0/data-orphan.parquet"), 17)
      // Only bucket directories are scanned, so a file outside them is out of scope.
      writeBytes(table, new Path(table.location(), "payload/residue.parquet"), 7)
      checkAnswer(
        spark.sql("CALL sys.table_storage_size('default_dir_size')"),
        Row(customSize + 17, customCount + 1))
    }
  }

  test("Paimon procedure: only directories named like a bucket are scanned") {
    withTable("bucket_name_size") {
      spark.sql("""
                  |CREATE TABLE bucket_name_size (id INT) USING paimon TBLPROPERTIES (
                  |  'data-file.path-directory' = 'bucket-data')
                  |""".stripMargin)
      spark.sql("INSERT INTO bucket_name_size VALUES (1)")
      val table = loadTable("bucket_name_size")
      val (size, count) = physical(table, new Path(table.location(), "bucket-data/bucket-0"))
      assert(count > 0)
      // The path directory itself is not a bucket, and neither is a look-alike directory.
      writeBytes(table, new Path(table.location(), "bucket-data/residue.parquet"), 7)
      writeBytes(table, new Path(table.location(), "bucket-0.bak/data.parquet"), 7)
      // A postpone bucket is a real bucket directory.
      writeBytes(table, new Path(table.location(), "bucket-postpone/data.parquet"), 7)
      checkAnswer(
        spark.sql("CALL sys.table_storage_size('bucket_name_size')"),
        Row(size + 7, count + 1))
    }
  }

  test("Paimon procedure: written partitions are summed regardless of parallelism") {
    withTable("partition_size") {
      spark.sql("""
                  |CREATE TABLE partition_size (id INT, a STRING, b INT) USING paimon
                  |PARTITIONED BY (a, b)
                  |""".stripMargin)
      spark.sql("INSERT INTO partition_size VALUES (1, 'foo', 1), (2, 'foo', 2), (3, 'bar', 1)")
      val table = loadTable("partition_size")
      val partitions = Seq("a=foo/b=1", "a=foo/b=2", "a=bar/b=1")
      var expectedSize = 0L
      var expectedCount = 0L
      partitions.foreach {
        partition =>
          val (size, count) = physical(table, new Path(table.location(), s"$partition/bucket-0"))
          assert(size > 0 && count > 0, s"no files written under $partition")
          expectedSize += size
          expectedCount += count
      }
      val expected = Row(expectedSize, expectedCount)
      checkAnswer(spark.sql("CALL sys.table_storage_size('partition_size')"), expected)
      Seq(1, 4).foreach {
        parallelism =>
          checkAnswer(
            spark.sql(
              s"CALL sys.table_storage_size(table => 'partition_size', parallelism => $parallelism)"),
            expected)
      }
    }
  }

  test("Paimon procedure: only directories of the declared partition keys are scanned") {
    withTable("partition_name_size") {
      spark.sql("""
                  |CREATE TABLE partition_name_size (id INT, pt STRING) USING paimon
                  |PARTITIONED BY (pt)
                  |""".stripMargin)
      val table = loadTable("partition_name_size")
      writeBytes(table, new Path(table.location(), "pt=foo/bucket-0/file"), 7)
      // Same depth and shape, but not a partition of this table.
      writeBytes(table, new Path(table.location(), "backup=foo/bucket-0/unrelated"), 7)
      checkAnswer(spark.sql("CALL sys.table_storage_size('partition_name_size')"), Row(7L, 1L))
    }
  }

  test("Paimon procedure: a data file path directory outside the table directory is rejected") {
    withTable("absolute_size", "parent_size") {
      spark.sql("""
                  |CREATE TABLE absolute_size (id INT) USING paimon TBLPROPERTIES (
                  |  'data-file.path-directory' = '/tmp/paimon-storage-size-escape')
                  |""".stripMargin)
      spark.sql("""
                  |CREATE TABLE parent_size (id INT) USING paimon TBLPROPERTIES (
                  |  'data-file.path-directory' = '../paimon-storage-size-escape')
                  |""".stripMargin)
      Seq("absolute_size", "parent_size").foreach {
        name =>
          val error = intercept[Exception] {
            spark.sql(s"CALL sys.table_storage_size('$name')").collect()
          }
          var cause: Throwable = error
          var messages = ""
          while (cause != null) {
            messages += String.valueOf(cause.getMessage) + " "
            cause = cause.getCause
          }
          assert(messages.contains("outside the table directory"))
      }
    }
  }

  test("Paimon procedure: external paths are outside the scope") {
    withTempDir {
      externalDir =>
        withTable("external_size") {
          val externalRoot = s"file://${externalDir.getCanonicalPath}"
          spark.sql(s"""
                       |CREATE TABLE external_size (id INT) USING paimon TBLPROPERTIES (
                       |  'data-file.external-paths' = '$externalRoot',
                       |  'data-file.external-paths.strategy' = 'round-robin')
                       |""".stripMargin)
          spark.sql("INSERT INTO external_size VALUES (1)")
          val table = loadTable("external_size")
          assert(table.fileIO().listFiles(new Path(externalRoot), true).nonEmpty)
          checkAnswer(spark.sql("CALL sys.table_storage_size('external_size')"), Row(0L, 0L))
        }
    }
  }

  test("Paimon procedure: entropy templates are outside the scope") {
    withTempDir {
      externalDir =>
        withTable("template_size") {
          val externalRoot = s"file://${externalDir.getCanonicalPath}"
          val template = s"$externalRoot/{hash}-{hash}/database.db/template_size"
          spark.sql(s"""
                       |CREATE TABLE template_size (id INT) USING paimon TBLPROPERTIES (
                       |  'data-file.external-paths' = '$template',
                       |  'data-file.external-paths.strategy' = 'entropy-inject-template')
                       |""".stripMargin)
          spark.sql("INSERT INTO template_size VALUES (1)")
          val table = loadTable("template_size")
          assert(table.fileIO().listFiles(new Path(externalRoot), true).nonEmpty)
          checkAnswer(spark.sql("CALL sys.table_storage_size('template_size')"), Row(0L, 0L))
        }
    }
  }

  test("Paimon procedure: imported files count only when they live in the table directory") {
    withTempDir {
      dir =>
        withTable("import_size") {
          spark.sql("CREATE TABLE import_size (id INT) TBLPROPERTIES ('file.format'='parquet')")
          val table = loadTable("import_size")
          val bucket = table.store().pathFactory().bucketPath(BinaryRow.EMPTY_ROW, 0)
          val external = new File(dir, "external").getCanonicalPath
          spark.sql("SELECT 1 AS id").write.parquet(external)
          spark.sql(s"CALL sys.import_files('import_size', '$external')")
          assert(table.fileIO().listFiles(new Path(external), true).nonEmpty)
          checkAnswer(spark.sql("CALL sys.table_storage_size('import_size')"), Row(0L, 0L))

          spark.sql("SELECT 2 AS id").write.parquet(bucket.toString)
          spark.sql(s"CALL sys.import_files('import_size', '$bucket')")
          val (size, count) = physical(table, bucket)
          assert(count > 0)
          checkAnswer(spark.sql("CALL sys.table_storage_size('import_size')"), Row(size, count))
        }
    }
  }

  test("Paimon procedure: data evolution column files and payloads count") {
    withTable("evolution_size") {
      spark.sql("""
                  |CREATE TABLE evolution_size (id INT, b INT, c INT) USING paimon TBLPROPERTIES (
                  |  'bucket' = '-1',
                  |  'row-tracking.enabled' = 'true',
                  |  'data-evolution.enabled' = 'true',
                  |  'write-only' = 'true')
                  |""".stripMargin)
      spark.sql("INSERT INTO evolution_size VALUES (1, 10, 20), (2, 30, 40)")
      spark.sql("""
                  |MERGE INTO evolution_size t
                  |USING (SELECT 1 AS id, 100 AS new_b) s ON t.id = s.id
                  |WHEN MATCHED THEN UPDATE SET t.b = s.new_b
                  |""".stripMargin)
      checkAnswer(spark.sql("SELECT * FROM evolution_size"), Seq(Row(1, 100, 20), Row(2, 30, 40)))
      val table = loadTable("evolution_size")
      val bucket = table.store().pathFactory().bucketPath(BinaryRow.EMPTY_ROW, 0)
      val (baseSize, baseCount) = physical(table, bucket)
      writeBytes(table, new Path(bucket, "data-00000000-0000-0000-0000-000000000004-0.blob"), 7)
      writeBytes(
        table,
        new Path(bucket, "data-00000000-0000-0000-0000-000000000005-0.vector.parquet"),
        11)
      writeBytes(
        table,
        new Path(bucket, "data-00000000-0000-0000-0000-000000000006-0.managed.blob"),
        13)
      checkAnswer(
        spark.sql("CALL sys.table_storage_size('evolution_size')"),
        Row(baseSize + 31, baseCount + 3))
    }
  }

  test("Paimon procedure: compacted changelog temp prefix does not hide real data files") {
    withTable("temp_prefix_size") {
      spark.sql("""
                  |CREATE TABLE temp_prefix_size (id INT) USING paimon TBLPROPERTIES (
                  |  'data-file.prefix' = 'tmp-compacted-changelog-')
                  |""".stripMargin)
      spark.sql("INSERT INTO temp_prefix_size VALUES (1)")
      val table = loadTable("temp_prefix_size")
      val bucket = table.store().pathFactory().bucketPath(BinaryRow.EMPTY_ROW, 0)
      val (size, count) = physical(table, bucket)
      assert(size > 0)
      writeBytes(
        table,
        new Path(bucket, "tmp-compacted-changelog-00000000-0000-0000-0000-000000000016"),
        37)
      checkAnswer(spark.sql("CALL sys.table_storage_size('temp_prefix_size')"), Row(size, count))
    }
  }

  test("Paimon procedure: table storage size rejects query-auth tables") {
    withTable("protected_size") {
      spark.sql("""
                  |CREATE TABLE protected_size (id INT) USING paimon
                  |TBLPROPERTIES ('query-auth.enabled' = 'true')
                  |""".stripMargin)
      val error = intercept[UnsupportedOperationException] {
        spark.sql("CALL sys.table_storage_size('protected_size')").collect()
      }
      assert(error.getMessage.contains("not supported on a query-auth table"))
    }
  }

  test("Paimon procedure: a replaced path directory keeps counting its files") {
    assume(gteqSpark3_4)
    withTable("replace_size") {
      spark.sql("""
                  |CREATE TABLE replace_size (id INT) USING paimon TBLPROPERTIES (
                  |  'data-file.path-directory' = 'payload_v1')
                  |""".stripMargin)
      spark.sql("INSERT INTO replace_size VALUES (1)")
      val table = loadTable("replace_size")
      val (oldSize, oldCount) = physical(table, new Path(table.location(), "payload_v1"))
      assert(oldSize > 0 && oldCount > 0)
      checkAnswer(spark.sql("CALL sys.table_storage_size('replace_size')"), Row(oldSize, oldCount))

      // REPLACE TABLE commits a new schema, so the path directory changes while the files written
      // under the previous value stay on storage until they are physically removed.
      spark.sql("""
                  |REPLACE TABLE replace_size (id INT) USING paimon TBLPROPERTIES (
                  |  'data-file.path-directory' = 'payload_v2')
                  |""".stripMargin)
      val replaced = loadTable("replace_size")
      val (replacedOldSize, replacedOldCount) =
        physical(replaced, new Path(replaced.location(), "payload_v1"))
      assert(replacedOldSize == oldSize && replacedOldCount == oldCount)
      checkAnswer(
        spark.sql("CALL sys.table_storage_size('replace_size')"),
        Row(replacedOldSize, replacedOldCount))

      spark.sql("INSERT INTO replace_size VALUES (2)")
      val afterWrite = loadTable("replace_size")
      val (oldAfterSize, oldAfterCount) =
        physical(afterWrite, new Path(afterWrite.location(), "payload_v1"))
      val (newSize, newCount) = physical(afterWrite, new Path(afterWrite.location(), "payload_v2"))
      assert(newSize > 0 && newCount > 0)
      checkAnswer(
        spark.sql("CALL sys.table_storage_size('replace_size')"),
        Row(oldAfterSize + newSize, oldAfterCount + newCount))
    }
  }

  test("Paimon procedure: a branch keeps its own path directory after main replaces it") {
    assume(gteqSpark3_4)
    withTable("branch_dir_size") {
      spark.sql("""
                  |CREATE TABLE branch_dir_size (id INT) USING paimon TBLPROPERTIES (
                  |  'data-file.path-directory' = 'payload_v1')
                  |""".stripMargin)
      spark.sql("INSERT INTO branch_dir_size VALUES (1)")
      val table = loadTable("branch_dir_size")
      table.createTag("base", table.snapshotManager().latestSnapshot().id())
      spark.sql(
        "CALL sys.create_branch(table => 'branch_dir_size', branch => 'feature', tag => 'base')")

      spark.sql("""
                  |REPLACE TABLE branch_dir_size (id INT) USING paimon TBLPROPERTIES (
                  |  'data-file.path-directory' = 'payload_v2')
                  |""".stripMargin)
      spark.sql("INSERT INTO branch_dir_size VALUES (2)")
      spark.sql("INSERT INTO `branch_dir_size$branch_feature` VALUES (3)")

      val after = loadTable("branch_dir_size")
      val (branchSize, branchCount) = physical(after, new Path(after.location(), "payload_v1"))
      val (mainSize, mainCount) = physical(after, new Path(after.location(), "payload_v2"))
      assert(branchCount > 0 && mainCount > 0)
      checkAnswer(
        spark.sql("CALL sys.table_storage_size('branch_dir_size')"),
        Row(branchSize + mainSize, branchCount + mainCount))
    }
  }

  test("Paimon procedure: a branch directory without a schema does not fail the scan") {
    withTable("branch_schema_size") {
      spark.sql("CREATE TABLE branch_schema_size (id INT) USING paimon")
      spark.sql("INSERT INTO branch_schema_size VALUES (1)")
      val table = loadTable("branch_schema_size")
      table.createTag("base", table.snapshotManager().latestSnapshot().id())
      spark.sql(
        "CALL sys.create_branch(table => 'branch_schema_size', branch => 'feature', tag => 'base')")
      val before = spark.sql("CALL sys.table_storage_size('branch_schema_size')").head()
      assert(before.getLong(0) > 0 && before.getLong(1) > 0)

      // A branch that is mid-creation or mid-drop: its directory is listed, its schema is gone.
      table.fileIO().delete(new Path(table.location(), "branch/branch-feature/schema"), true)
      checkAnswer(spark.sql("CALL sys.table_storage_size('branch_schema_size')"), before)
    }
  }

  /** The bytes and file count of everything under a directory, as storage reports it. */
  private def physical(table: FileStoreTable, directory: Path): (Long, Long) = {
    val files = table.fileIO().listFiles(directory, true)
    (files.map(_.getLen).sum, files.length.toLong)
  }

  private def writeBytes(table: FileStoreTable, path: Path, length: Int): Unit = {
    table.fileIO().mkdirs(path.getParent)
    val stream = table.fileIO().newOutputStream(path, false)
    try stream.write(new Array[Byte](length))
    finally stream.close()
  }
}
