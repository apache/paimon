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

import org.apache.paimon.data.{BinaryRow, GenericRow}
import org.apache.paimon.fs.Path
import org.apache.paimon.spark.PaimonSparkTestBase
import org.apache.paimon.table.{ExpireSnapshotsImpl, FileStoreTable}

import org.apache.spark.sql.Row

class TableStorageSizeProcedureTest extends PaimonSparkTestBase {

  test("Paimon procedure: empty table has no data or changelog bytes") {
    withTable("empty_size") {
      spark.sql("CREATE TABLE empty_size (id INT) USING paimon")
      val result = spark.sql("CALL sys.table_storage_size('empty_size')")
      assert(result.schema.fieldNames.toSeq == Seq("data_size", "changelog_size"))
      checkAnswer(result, Row(0L, 0L))
    }
  }

  test("Paimon procedure: explicit parallelism matches the default result") {
    withTable("parallelism_size") {
      spark.sql("CREATE TABLE parallelism_size (id INT) USING paimon")
      spark.sql("INSERT INTO parallelism_size VALUES (1)")
      val table = loadTable("parallelism_size")
      val bucket = table.store().pathFactory().bucketPath(BinaryRow.EMPTY_ROW, 0)
      val dataBytes = bytesWithPrefix(table, bucket, "data-")
      assert(dataBytes > 0)
      checkAnswer(
        spark.sql("CALL sys.table_storage_size(table => 'parallelism_size', parallelism => 1)"),
        Row(dataBytes, 0L))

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

  test(
    "Paimon procedure: physical storage includes new orphan files and row sidecars, excludes auxiliary files") {
    withTable("physical_size") {
      spark.sql("CREATE TABLE physical_size (id INT) USING paimon")
      spark.sql("INSERT INTO physical_size VALUES (1)")
      val table = loadTable("physical_size")
      val bucket = table.store().pathFactory().bucketPath(BinaryRow.EMPTY_ROW, 0)
      val dataBytes = bytesWithPrefix(table, bucket, "data-")
      assert(dataBytes > 0)
      val dataName = "data-00000000-0000-0000-0000-000000000001-0.parquet"
      writeBytes(table, new Path(bucket, dataName), 13)
      writeBytes(
        table,
        new Path(bucket, "changelog-00000000-0000-0000-0000-000000000002-0.parquet"),
        17)
      Seq(
        dataName + ".index",
        dataName + ".blobref",
        dataName + ".tmp",
        "index-00000000-0000-0000-0000-000000000003-0",
        "_SUCCESS").foreach(name => writeBytes(table, new Path(bucket, name), 19))
      // Row-store sidecars hold a full copy of the rows, so they count as data.
      writeBytes(table, new Path(bucket, dataName + ".row"), 19)
      writeBytes(table, new Path(bucket, dataName).createTempPath(), 23)
      writeBytes(table, new Path(table.store().pathFactory().manifestPath(), "orphan-manifest"), 29)
      writeBytes(table, new Path(table.store().pathFactory().indexPath(), "orphan-index"), 31)
      val rowName = "data-00000000-0000-0000-0000-000000000012-0.row"
      writeBytes(table, new Path(bucket, rowName), 7)
      writeBytes(table, new Path(bucket, rowName + ".row"), 23)
      val compressedRowName = "data-00000000-0000-0000-0000-000000000013-0.zstd.row"
      writeBytes(table, new Path(bucket, compressedRowName), 29)
      writeBytes(table, new Path(bucket, compressedRowName + ".row"), 31)
      writeBytes(table, new Path(bucket, "unrecognized-orphan-file"), 11)
      writeBytes(table, new Path(bucket, s"1001/0010/1010/11110000/$dataName"), 13)
      writeBytes(table, new Path(bucket, "1001/0010/1010/11110000/changelog-orphan.parquet"), 19)
      writeBytes(table, new Path(bucket, s".staging/$dataName"), 37)

      checkAnswer(
        spark.sql("CALL sys.table_storage_size('physical_size')"),
        Row(dataBytes + 146, 36L))
      assert(table.fileIO().exists(new Path(bucket, dataName)))
    }
  }

  test("Paimon procedure: primary key data and independently retained changelog are separate") {
    withTable("changelog_size") {
      spark.sql("""
                  |CREATE TABLE changelog_size (id INT) USING paimon TBLPROPERTIES (
                  |  'primary-key' = 'id',
                  |  'bucket' = '1',
                  |  'write-only' = 'true',
                  |  'changelog-producer' = 'input',
                  |  'snapshot.num-retained.min' = '1',
                  |  'snapshot.num-retained.max' = '1',
                  |  'changelog.num-retained.max' = '2')
                  |""".stripMargin)
      val table = loadTable("changelog_size")
      val builder = table.newStreamWriteBuilder().withCommitUser("storage-size-test")
      val writer = builder.newWrite()
      val commit = builder.newCommit()
      try {
        (1 to 2).foreach {
          id =>
            writer.write(GenericRow.of(Int.box(id)))
            commit.commit(id.toLong, writer.prepareCommit(true, id.toLong))
        }
      } finally {
        writer.close()
        commit.close()
      }
      val bucket = table.store().pathFactory().bucketPath(BinaryRow.EMPTY_ROW, 0)
      val dataBytes = bytesWithPrefix(table, bucket, "data-")
      val changelogBytes = bytesWithPrefix(table, bucket, "changelog-")
      assert(dataBytes > 0 && changelogBytes > 0)
      checkAnswer(
        spark.sql("CALL sys.table_storage_size('changelog_size')"),
        Row(dataBytes, changelogBytes))

      table.newExpireSnapshots().config(table.coreOptions().expireConfig()).expire()
      assert(!table.snapshotManager().snapshotExists(1L))
      assert(table.changelogManager().longLivedChangelogExists(1L))
      checkAnswer(
        spark.sql("CALL sys.table_storage_size('changelog_size')"),
        Row(bytesWithPrefix(table, bucket, "data-"), changelogBytes))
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
      val beforeExpiration = bytesWithPrefix(table, bucket, "data-")
      checkAnswer(
        spark.sql("CALL sys.table_storage_size('compaction_size')"),
        Row(beforeExpiration, 0L))

      val expire = table
        .newExpireSnapshots()
        .config(table.coreOptions().expireConfig())
        .asInstanceOf[ExpireSnapshotsImpl]
      assert(
        expire.expireUntil(table.snapshotManager().earliestSnapshotId(), compactedSnapshot) > 0)
      assert(oldFiles.forall(file => !table.fileIO().exists(file.getPath)))
      val afterExpiration = bytesWithPrefix(table, bucket, "data-")
      assert(afterExpiration < beforeExpiration)
      checkAnswer(
        spark.sql("CALL sys.table_storage_size('compaction_size')"),
        Row(afterExpiration, 0L))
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
      val baseSize = spark.sql(mainQuery).head().getLong(0)
      assert(baseSize > 0)
      checkAnswer(spark.sql(branchQuery), Row(baseSize, 0L))
      spark.sql("INSERT INTO branch_size VALUES (2)")
      val afterMainWrite = spark.sql(mainQuery).head().getLong(0)
      assert(afterMainWrite > baseSize)
      checkAnswer(spark.sql(branchQuery), Row(afterMainWrite, 0L))
      spark.sql("INSERT INTO `branch_size$branch_feature` VALUES (3)")
      val afterBranchWrite = spark.sql(branchQuery).head().getLong(0)
      assert(afterBranchWrite > afterMainWrite)
      checkAnswer(spark.sql(mainQuery), Row(afterBranchWrite, 0L))
    }
  }

  test("Paimon procedure: data evolution column files and dedicated payloads count as data") {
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
      val dataBytes = bytesWithPrefix(table, bucket, "data-")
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
        Row(dataBytes + 31, 0L))
    }
  }

  test("Paimon procedure: external partition data uses full paths and deduplicates roots") {
    withTempDir {
      externalDir =>
        withTable("external_size") {
          val externalRoot = s"file://${externalDir.getCanonicalPath}"
          spark.sql(s"""
                       |CREATE TABLE external_size (id INT, pt STRING) USING paimon
                       |PARTITIONED BY (pt) TBLPROPERTIES (
                       |  'data-file.path-directory' = 'payload',
                       |  'data-file.external-paths' = '$externalRoot,$externalRoot',
                       |  'data-file.external-paths.strategy' = 'round-robin')
                       |""".stripMargin)
          spark.sql("INSERT INTO external_size VALUES (1, 'a'), (2, 'b')")
          val table = loadTable("external_size")
          val externalPath = new Path(externalRoot)
          val existingBytes = table.fileIO().listFiles(externalPath, true).map(_.getLen).sum
          assert(existingBytes > 0)
          val name = "data-00000000-0000-0000-0000-000000000007-0.parquet"
          writeBytes(table, new Path(table.location(), s"payload/pt=a/bucket-0/$name"), 17)
          writeBytes(table, new Path(externalPath, s"payload/pt=a/bucket-0/$name"), 19)
          checkAnswer(
            spark.sql("CALL sys.table_storage_size('external_size')"),
            Row(existingBytes + 36, 0L))
        }
    }
  }

  test("Paimon procedure: changelog classification preserves historical schema prefixes") {
    withTable("prefix_size") {
      spark.sql("""
                  |CREATE TABLE prefix_size (id INT) USING paimon TBLPROPERTIES (
                  |  'primary-key' = 'id', 'bucket' = '1',
                  |  'data-file.prefix' = 'records-', 'changelog-file.prefix' = 'changes-')
                  |""".stripMargin)
      val table = loadTable("prefix_size")
      val bucket = table.store().pathFactory().bucketPath(BinaryRow.EMPTY_ROW, 0)
      writeBytes(
        table,
        new Path(bucket, "records-00000000-0000-0000-0000-000000000008-0.parquet"),
        7)
      writeBytes(
        table,
        new Path(bucket, "changes-00000000-0000-0000-0000-000000000009-0.parquet"),
        11)
      spark.sql("""
                  |ALTER TABLE prefix_size SET TBLPROPERTIES (
                  |  'data-file.prefix' = 'index-', 'changelog-file.prefix' = 'snapshot-')
                  |""".stripMargin)
      writeBytes(
        table,
        new Path(bucket, "index-00000000-0000-0000-0000-000000000010-0.parquet"),
        13)
      writeBytes(
        table,
        new Path(bucket, "snapshot-00000000-0000-0000-0000-000000000011-0.parquet"),
        17)
      writeBytes(table, new Path(bucket, "index-00000000-0000-0000-0000-000000000014-0"), 19)
      checkAnswer(spark.sql("CALL sys.table_storage_size('prefix_size')"), Row(20L, 28L))
    }
  }

  test("Paimon procedure: dot-prefixed data files count while hidden files stay excluded") {
    withTable("dot_prefix_size") {
      spark.sql("""
                  |CREATE TABLE dot_prefix_size (id INT) USING paimon TBLPROPERTIES (
                  |  'data-file.prefix' = '.data-')
                  |""".stripMargin)
      spark.sql("INSERT INTO dot_prefix_size VALUES (1)")
      val table = loadTable("dot_prefix_size")
      val bucket = table.store().pathFactory().bucketPath(BinaryRow.EMPTY_ROW, 0)
      val dataBytes = bytesWithPrefix(table, bucket, ".data-")
      assert(dataBytes > 0)
      val dataName = ".data-00000000-0000-0000-0000-000000000001-0.parquet"
      writeBytes(table, new Path(bucket, dataName), 13)
      writeBytes(table, new Path(bucket, dataName).createTempPath(), 23)
      writeBytes(table, new Path(bucket, dataName + ".crc"), 29)
      writeBytes(table, new Path(bucket, ".hidden-orphan-file"), 31)
      checkAnswer(
        spark.sql("CALL sys.table_storage_size('dot_prefix_size')"),
        Row(dataBytes + 13, 0L))
    }
  }

  test("Paimon procedure: entropy templates restrict scanning to the configured table suffix") {
    withTempDir {
      externalDir =>
        withTable("template_size") {
          val externalRoot = s"file://${externalDir.getCanonicalPath}"
          val template = s"$externalRoot/{hash}/database.db/template_size"
          spark.sql(s"""
                       |CREATE TABLE template_size (id INT) USING paimon TBLPROPERTIES (
                       |  'data-file.external-paths' = '$template',
                       |  'data-file.external-paths.strategy' = 'entropy-inject-template')
                       |""".stripMargin)
          val table = loadTable("template_size")
          val hashRoot = new Path(externalRoot, "1001/0010/1010/11110000/database.db")
          writeBytes(table, new Path(hashRoot, "template_size/bucket-0/data-orphan.parquet"), 7)
          writeBytes(
            table,
            new Path(hashRoot, "template_size/bucket-0/changelog-orphan.parquet"),
            11)
          writeBytes(table, new Path(hashRoot, "unrelated_table/bucket-0/data-orphan.parquet"), 101)
          checkAnswer(spark.sql("CALL sys.table_storage_size('template_size')"), Row(7L, 11L))
        }
    }
  }

  test(
    "Paimon procedure: entropy template with two placeholders in one directory name is rejected") {
    withTempDir {
      externalDir =>
        withTable("two_hash_size") {
          val externalRoot = s"file://${externalDir.getCanonicalPath}"
          val template = s"$externalRoot/{hash}-{hash}/database.db/two_hash_size"
          spark.sql(s"""
                       |CREATE TABLE two_hash_size (id INT) USING paimon TBLPROPERTIES (
                       |  'data-file.external-paths' = '$template',
                       |  'data-file.external-paths.strategy' = 'entropy-inject-template')
                       |""".stripMargin)
          val error = intercept[Exception] {
            spark.sql("CALL sys.table_storage_size('two_hash_size')").collect()
          }
          var cause: Throwable = error
          var messages = ""
          while (cause != null) {
            messages += String.valueOf(cause.getMessage) + " "
            cause = cause.getCause
          }
          assert(messages.contains("cannot enumerate"))
        }
    }
  }

  test("Paimon procedure: compacted changelog counts the actual physical object") {
    withTable("compacted_changelog_size") {
      spark.sql("CREATE TABLE compacted_changelog_size (id INT) USING paimon")
      val table = loadTable("compacted_changelog_size")
      val bucket = table.store().pathFactory().bucketPath(BinaryRow.EMPTY_ROW, 0)
      writeBytes(table, new Path(bucket, "compacted-changelog-test$0-4.cc-parquet"), 16)
      writeBytes(
        table,
        new Path(bucket, "tmp-compacted-changelog-00000000-0000-0000-0000-000000000015"),
        37)
      checkAnswer(
        spark.sql("CALL sys.table_storage_size('compacted_changelog_size')"),
        Row(0L, 16L))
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
      val dataBytes = bytesWithPrefix(table, bucket, "tmp-compacted-changelog-")
      assert(dataBytes > 0)
      writeBytes(
        table,
        new Path(bucket, "tmp-compacted-changelog-00000000-0000-0000-0000-000000000016"),
        37)
      checkAnswer(spark.sql("CALL sys.table_storage_size('temp_prefix_size')"), Row(dataBytes, 0L))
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

  private def bytesWithPrefix(table: FileStoreTable, directory: Path, prefix: String): Long = {
    table
      .fileIO()
      .listFiles(directory, false)
      .filter(_.getPath.getName.startsWith(prefix))
      .map(_.getLen)
      .sum
  }

  private def writeBytes(table: FileStoreTable, path: Path, length: Int): Unit = {
    table.fileIO().mkdirs(path.getParent)
    val stream = table.fileIO().newOutputStream(path, false)
    try stream.write(new Array[Byte](length))
    finally stream.close()
  }
}
