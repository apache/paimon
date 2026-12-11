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

import org.apache.paimon.catalog.Identifier
import org.apache.paimon.data.{GenericRow, Timestamp}
import org.apache.paimon.fs.Path
import org.apache.paimon.schema.Schema
import org.apache.paimon.spark.{PaimonSparkTestBase, SparkTypeUtils}
import org.apache.paimon.types.{DataTypeChecks, DataTypeRoot, DataTypes}
import org.apache.paimon.utils.{DateTimeUtils, InternalRowPartitionComputer, PartitionPathUtils}

import org.apache.spark.sql.Row

import java.util.concurrent.TimeUnit

import scala.util.Try

class RemoveOrphanFilesProcedureTest extends PaimonSparkTestBase {

  private val ORPHAN_FILE_1 = "bucket-0/orphan_file1"
  private val ORPHAN_FILE_2 = "bucket-0/orphan_file2"

  test("Paimon procedure: remove orphan files") {
    spark.sql(s"""
                 |CREATE TABLE T (id STRING, name STRING)
                 |USING PAIMON
                 |TBLPROPERTIES ('primary-key'='id')
                 |""".stripMargin)

    spark.sql(s"INSERT INTO T VALUES ('1', 'a'), ('2', 'b')")

    val table = loadTable("T")
    val fileIO = table.fileIO()
    val tablePath = table.location()

    val orphanFile1 = new Path(tablePath, ORPHAN_FILE_1)
    val orphanFile2 = new Path(tablePath, ORPHAN_FILE_2)

    fileIO.tryToWriteAtomic(orphanFile1, "a")
    Thread.sleep(2000)
    fileIO.tryToWriteAtomic(orphanFile2, "b")

    // by default, no file deleted
    checkAnswer(spark.sql(s"CALL sys.remove_orphan_files(table => 'T')"), Row(0, 0) :: Nil)

    val orphanFile2ModTime = fileIO.getFileStatus(orphanFile2).getModificationTime
    val older_than1 = DateTimeUtils.formatLocalDateTime(
      DateTimeUtils.toLocalDateTime(
        orphanFile2ModTime -
          TimeUnit.SECONDS.toMillis(1)),
      3)

    checkAnswer(
      spark.sql(s"CALL sys.remove_orphan_files(table => 'T', older_than => '$older_than1')"),
      Row(1, 1) :: Nil)

    val older_than2 = DateTimeUtils.formatLocalDateTime(
      DateTimeUtils.toLocalDateTime(System.currentTimeMillis()),
      3)

    checkAnswer(
      spark.sql(s"CALL sys.remove_orphan_files(table => 'T', older_than => '$older_than2')"),
      Row(1, 1) :: Nil)

    checkAnswer(spark.sql(s"CALL sys.remove_orphan_files(table => 'T')"), Row(0, 0) :: Nil)
  }

  test("Paimon procedure: dry run remove orphan files") {
    spark.sql(s"""
                 |CREATE TABLE T (id STRING, name STRING)
                 |USING PAIMON
                 |TBLPROPERTIES ('primary-key'='id')
                 |""".stripMargin)

    spark.sql(s"INSERT INTO T VALUES ('1', 'a'), ('2', 'b')")

    val table = loadTable("T")
    val fileIO = table.fileIO()
    val tablePath = table.location()

    val orphanFile1 = new Path(tablePath, ORPHAN_FILE_1)
    val orphanFile2 = new Path(tablePath, ORPHAN_FILE_2)

    fileIO.writeFile(orphanFile1, "a", true)
    Thread.sleep(2000)
    fileIO.writeFile(orphanFile2, "b", true)

    // by default, no file deleted
    checkAnswer(spark.sql(s"CALL sys.remove_orphan_files(table => 'T')"), Row(0, 0) :: Nil)

    val older_than = DateTimeUtils.formatLocalDateTime(
      DateTimeUtils.toLocalDateTime(System.currentTimeMillis()),
      3)

    checkAnswer(
      spark.sql(
        s"CALL sys.remove_orphan_files(table => 'T', older_than => '$older_than', dry_run => true)"),
      Row(2, 2) :: Nil
    )

    checkAnswer(spark.sql(s"CALL sys.remove_orphan_files(table => 'T')"), Row(0, 0) :: Nil)
  }

  test("Paimon procedure: remove database orphan files") {
    spark.sql(s"""
                 |CREATE TABLE T1 (id STRING, name STRING)
                 |USING PAIMON
                 |TBLPROPERTIES ('primary-key'='id')
                 |""".stripMargin)
    spark.sql(s"INSERT INTO T1 VALUES ('1', 'a'), ('2', 'b')")

    spark.sql(s"""
                 |CREATE TABLE T2 (id STRING, name STRING)
                 |USING PAIMON
                 |TBLPROPERTIES ('primary-key'='id')
                 |""".stripMargin)
    spark.sql(s"INSERT INTO T2 VALUES ('1', 'a'), ('2', 'b')")

    val table1 = loadTable("T1")
    val table2 = loadTable("T2")
    val fileIO1 = table1.fileIO()
    val fileIO2 = table2.fileIO()
    val tablePath1 = table1.location()
    val tablePath2 = table2.location()

    val orphanFile11 = new Path(tablePath1, ORPHAN_FILE_1)
    val orphanFile12 = new Path(tablePath1, ORPHAN_FILE_2)
    val orphanFile21 = new Path(tablePath2, ORPHAN_FILE_1)
    val orphanFile22 = new Path(tablePath2, ORPHAN_FILE_2)

    fileIO1.tryToWriteAtomic(orphanFile11, "a")
    fileIO2.tryToWriteAtomic(orphanFile21, "a")
    Thread.sleep(2000)
    fileIO1.tryToWriteAtomic(orphanFile12, "b")
    fileIO2.tryToWriteAtomic(orphanFile22, "b")

    // by default, no file deleted
    checkAnswer(spark.sql(s"CALL sys.remove_orphan_files(table => 'test.*')"), Row(0, 0) :: Nil)

    val orphanFile12ModTime = fileIO1.getFileStatus(orphanFile12).getModificationTime
    val older_than1 = DateTimeUtils.formatLocalDateTime(
      DateTimeUtils.toLocalDateTime(
        orphanFile12ModTime -
          TimeUnit.SECONDS.toMillis(1)),
      3)

    checkAnswer(
      spark.sql(s"CALL sys.remove_orphan_files(table => 'test.*', older_than => '$older_than1')"),
      Row(2, 2) :: Nil
    )

    val older_than2 = DateTimeUtils.formatLocalDateTime(
      DateTimeUtils.toLocalDateTime(System.currentTimeMillis()),
      3)

    checkAnswer(
      spark.sql(s"CALL sys.remove_orphan_files(table => 'test.*', older_than => '$older_than2')"),
      Row(2, 2) :: Nil
    )

    checkAnswer(spark.sql(s"CALL sys.remove_orphan_files(table => 'test.*')"), Row(0, 0) :: Nil)
  }

  test("Paimon procedure: remove orphan files with mode") {
    spark.sql(s"""
                 |CREATE TABLE T (id STRING, name STRING)
                 |USING PAIMON
                 |TBLPROPERTIES ('primary-key'='id')
                 |""".stripMargin)

    spark.sql(s"INSERT INTO T VALUES ('1', 'a'), ('2', 'b')")

    val table = loadTable("T")
    val fileIO = table.fileIO()
    val tablePath = table.location()

    val orphanFile1 = new Path(tablePath, ORPHAN_FILE_1)
    val orphanFile2 = new Path(tablePath, ORPHAN_FILE_2)

    fileIO.tryToWriteAtomic(orphanFile1, "a")
    Thread.sleep(2000)
    fileIO.tryToWriteAtomic(orphanFile2, "b")

    // by default, no file deleted
    checkAnswer(spark.sql(s"CALL sys.remove_orphan_files(table => 'T')"), Row(0, 0) :: Nil)

    val orphanFile2ModTime = fileIO.getFileStatus(orphanFile2).getModificationTime
    val older_than1 = DateTimeUtils.formatLocalDateTime(
      DateTimeUtils.toLocalDateTime(
        orphanFile2ModTime -
          TimeUnit.SECONDS.toMillis(1)),
      3)

    checkAnswer(
      spark.sql(
        s"CALL sys.remove_orphan_files(table => 'T', older_than => '$older_than1', mode => 'distributed')"),
      Row(1, 1) :: Nil)

    val older_than2 = DateTimeUtils.formatLocalDateTime(
      DateTimeUtils.toLocalDateTime(System.currentTimeMillis()),
      3)

    checkAnswer(
      spark.sql(
        s"CALL sys.remove_orphan_files(table => 'T', older_than => '$older_than2', mode => 'local')"),
      Row(1, 1) :: Nil)

    checkAnswer(spark.sql(s"CALL sys.remove_orphan_files(table => 'T')"), Row(0, 0) :: Nil)
  }

  test("Paimon procedure: remove orphan files with data file path directory") {
    sql(s"""
           |CREATE TABLE T (id STRING, name STRING)
           |USING PAIMON
           |TBLPROPERTIES ('primary-key'='id', 'data-file.path-directory'='data')
           |""".stripMargin)

    sql(s"INSERT INTO T VALUES ('1', 'a'), ('2', 'b')")

    val table = loadTable("T")
    val orphanFile = new Path(table.store().pathFactory().dataFilePath(), ORPHAN_FILE_1)
    table.fileIO().tryToWriteAtomic(orphanFile, "b")

    Thread.sleep(1000)
    val older_than = DateTimeUtils.formatLocalDateTime(
      DateTimeUtils.toLocalDateTime(System.currentTimeMillis()),
      3)
    checkAnswer(
      sql(s"CALL sys.remove_orphan_files(table => 'T', older_than => '$older_than')"),
      Row(1, 1) :: Nil)
  }

  test("Paimon procedure: clean empty directory after removing orphan files") {
    spark.sql("""
                |CREATE TABLE T (k STRING, pt STRING)
                |using paimon TBLPROPERTIES ('primary-key'='k,pt', 'bucket'='1',
                |'snapshot.clean-empty-directories'='false') PARTITIONED BY (pt);
                |""".stripMargin)

    spark.sql("""
                |insert into T values
                |("a", "2024-06-02"),("b", "2024-06-02"),("d", "2024-06-03"),
                |("c", "2024-06-01"),("Never-expire", "9999-09-09");
                |
                |""".stripMargin)

    // by default, no file deleted
    checkAnswer(spark.sql(s"CALL sys.remove_orphan_files(table => 'T')"), Row(0, 0) :: Nil)

    spark.sql(
      "CALL sys.expire_partitions(table => 'T' , " +
        "expiration_time => '1 d', timestamp_formatter => 'yyyy-MM-dd', max_expires => 3);")

    // insert a new snapshot to clean expired partitioned files
    spark.sql("insert into T values ('Never-expire-2', '9999-09-09')")

    val table = loadTable("T")
    val fileIO = table.fileIO()
    val tablePath = table.location()

    val partitionValue = "pt=2024-06-01"
    val partitionPath = tablePath + "/" + partitionValue
    val orphanFile1 = new Path(partitionPath, ORPHAN_FILE_1)
    val orphanFile2 = new Path(partitionPath, ORPHAN_FILE_2)
    fileIO.writeFile(orphanFile1, "a", true)
    Thread.sleep(2000)
    fileIO.writeFile(orphanFile2, "b", true)

    checkAnswer(
      spark.sql("CALL paimon.sys.expire_snapshots(table => 'T', retain_max => 1, retain_min => 1)"),
      Row(2) :: Nil)

    val older_than1 = new java.sql.Timestamp(
      fileIO.getFileStatus(orphanFile2).getModificationTime - TimeUnit.SECONDS.toMillis(1))

    // partition 'pt=2024-06-01' has one orphan file left
    assertResult(true)(
      fileIO
        .listDirectories(tablePath)
        .map(status => status.getPath.getName)
        .contains(partitionValue))

    checkAnswer(
      spark.sql(
        s"CALL sys.remove_orphan_files(table => 'T', older_than => '$older_than1', mode => 'distributed')"),
      Row(1, 1) :: Nil)

    val older_than2 = new java.sql.Timestamp(System.currentTimeMillis())

    checkAnswer(
      spark.sql(
        s"CALL sys.remove_orphan_files(table => 'T', older_than => '$older_than2', mode => 'local')"),
      Row(1, 1) :: Nil)

    // partition 'pt=2024-06-01' has no orphan files, clean empty directory
    assertResult(false)(
      fileIO
        .listDirectories(tablePath)
        .map(status => status.getPath.getName)
        .contains(partitionValue))
  }

  Seq("local", "distributed").foreach {
    mode =>
      test(s"Paimon procedure: partition filtered orphan cleanup in $mode mode") {
        sql("""CREATE TABLE T (id INT, pt INT, value STRING) USING PAIMON
              |PARTITIONED BY (pt)
              |TBLPROPERTIES ('primary-key'='id,pt', 'bucket'='1')""".stripMargin)
        sql("INSERT INTO T VALUES (1, 1, 'tagged'), (2, 2, 'current')")
        val table = loadTable("T")
        table.createTag("keep", table.snapshotManager().latestSnapshotId())
        sql("DELETE FROM T WHERE pt = 1")
        sql("CALL sys.expire_snapshots(table => 'T', retain_max => 1, retain_min => 1)")
        table.createTag("branch_base", table.snapshotManager().latestSnapshotId())
        table.createBranch("keep_branch", "branch_base")
        sql("INSERT INTO `T$branch_keep_branch` VALUES (3, 0, 'branched')")

        val fileIO = table.fileIO()
        val orphanFiles = Seq(-1, 0, 1, 2).map {
          pt =>
            val path = new Path(table.location(), s"pt=$pt/bucket-0/orphan-$pt")
            fileIO.writeFile(path, "a", true)
            path
        }
        val metadata = new Path(table.location(), "manifest/orphan-manifest")
        val snapshot = new Path(table.location(), "snapshot/uncommitted")
        fileIO.writeFile(metadata, "a", true)
        fileIO.writeFile(snapshot, "a", true)
        Thread.sleep(20)
        val olderThan = new java.sql.Timestamp(System.currentTimeMillis())
        val arguments = s"table => 'T', older_than => '$olderThan', mode => '$mode'"

        checkAnswer(
          sql(
            s"CALL sys.remove_orphan_files($arguments, where => 'pt <= 1 OR pt = 99', dry_run => true)"),
          Row(3, 3) :: Nil)
        assert((orphanFiles ++ Seq(metadata, snapshot)).forall(fileIO.exists))
        checkAnswer(
          sql(s"CALL sys.remove_orphan_files($arguments, where => 'pt <= 1 OR pt = 99')"),
          Row(3, 3) :: Nil)
        assert(orphanFiles.take(3).forall(path => !fileIO.exists(path)))
        assert(fileIO.exists(orphanFiles.last))
        assert(fileIO.exists(metadata))
        assert(fileIO.exists(snapshot))

        checkAnswer(sql("SELECT * FROM T"), Row(2, 2, "current") :: Nil)
        checkAnswer(
          sql("SELECT * FROM T VERSION AS OF 'keep'"),
          Row(1, 1, "tagged") :: Row(2, 2, "current") :: Nil)
        checkAnswer(
          sql("SELECT * FROM `T$branch_keep_branch`"),
          Row(2, 2, "current") :: Row(3, 0, "branched") :: Nil)
        checkAnswer(
          sql(s"CALL sys.remove_orphan_files($arguments, where => 'pt = 99')"),
          Row(0, 0) :: Nil)
      }

      test(s"Paimon procedure: string and null partition predicates in $mode mode") {
        sql("""CREATE TABLE T (id INT, dt STRING, p INT) USING PAIMON
              |PARTITIONED BY (dt, p)
              |TBLPROPERTIES ('bucket'='1', 'bucket-key'='id')""".stripMargin)
        sql("INSERT INTO T VALUES (1, '20261201', 0)")
        val table = loadTable("T")
        val fileIO = table.fileIO()
        val selected = new Path(table.location(), "dt=20261101/p=1/bucket-0/orphan")
        val unselected = new Path(table.location(), "dt=20261202/p=1/bucket-0/orphan")
        val nullPartition = new Path(
          table.location(),
          s"dt=${table.coreOptions().partitionDefaultName()}/p=1/bucket-0/orphan")
        Seq(selected, unselected, nullPartition).foreach(fileIO.writeFile(_, "a", true))
        Thread.sleep(20)
        val olderThan = new java.sql.Timestamp(System.currentTimeMillis())
        val arguments = s"table => 'T', older_than => '$olderThan', mode => '$mode'"
        Seq("dt = ''", "dt = ' '", "dt IN ('20261101', '')", "dt = '20261101' OR dt = ''")
          .foreach {
            predicate =>
              val error = intercept[Exception] {
                sql(s"""CALL sys.remove_orphan_files($arguments, where => "$predicate")""")
              }
              assert(error.getMessage.contains("Blank string partition literals"))
              assert(Seq(selected, unselected, nullPartition).forall(fileIO.exists))
          }
        checkAnswer(
          sql(
            s"""CALL sys.remove_orphan_files($arguments, where => "dt < '20261201' AND p = 1")"""),
          Row(1, 1) :: Nil)
        assert(!fileIO.exists(selected))
        assert(fileIO.exists(unselected))
        assert(fileIO.exists(nullPartition))
        checkAnswer(
          sql(s"CALL sys.remove_orphan_files($arguments, where => 'dt IS NULL AND p = 1')"),
          Row(1, 1) :: Nil)
        assert(!fileIO.exists(nullPartition))
        assert(fileIO.exists(unselected))
        checkAnswer(sql("SELECT * FROM T"), Row(1, "20261201", 0) :: Nil)
      }

      test(s"Paimon procedure: legacy timestamp partition predicates in $mode mode") {
        withTimeZone("Asia/Shanghai") {
          withSparkSQLConf(
            "spark.sql.session.timeZone" -> "Asia/Shanghai",
            "spark.paimon.legacy-timestamp-mapping.enabled" -> "false") {
            sql("""CREATE TABLE T (id INT, ts TIMESTAMP) USING PAIMON
                  |PARTITIONED BY (ts)
                  |TBLPROPERTIES ('bucket'='-1', 'partition.legacy-name'='true')""".stripMargin)
            sql("INSERT INTO T VALUES (1, TIMESTAMP '2026-12-10 08:00:00.123456')")
            val table = loadTable("T")
            val partitionType = table.schema().logicalPartitionType()
            assert(
              partitionType.getTypeAt(0).getTypeRoot == DataTypeRoot.TIMESTAMP_WITH_LOCAL_TIME_ZONE)
            val computer = new InternalRowPartitionComputer(
              table.coreOptions().partitionDefaultName(),
              partitionType,
              Array("ts"),
              true)
            val timestamp =
              Timestamp.fromInstant(java.time.Instant.parse("2026-12-10T00:00:00.123456Z"))
            val files = Seq(-3600000L, 0L, 3600000L).map {
              offset =>
                val value = Timestamp.fromEpochMillis(
                  timestamp.getMillisecond + offset,
                  timestamp.getNanoOfMillisecond)
                val partition = PartitionPathUtils.generatePartitionPath(
                  computer.generatePartValues(GenericRow.of(value)))
                val file =
                  new Path(new Path(table.location(), partition), s"bucket-0/orphan-$offset")
                table.fileIO().writeFile(file, "a", true)
                file
            }
            Thread.sleep(20)
            val olderThan = new java.sql.Timestamp(System.currentTimeMillis())
            val arguments = s"table => 'T', older_than => '$olderThan', mode => '$mode'"
            val equal = "ts = TIMESTAMP '2026-12-10 08:00:00.123456'"
            checkAnswer(
              sql(
                s"""CALL sys.remove_orphan_files($arguments, where => "$equal", dry_run => true)"""),
              Row(1, 1) :: Nil)
            assert(files.forall(table.fileIO().exists))
            checkAnswer(
              sql(s"""CALL sys.remove_orphan_files($arguments, where => "$equal")"""),
              Row(1, 1) :: Nil)
            assert(!table.fileIO().exists(files(1)))
            assert(table.fileIO().exists(files.head))
            assert(table.fileIO().exists(files.last))
            checkAnswer(
              sql(s"""CALL sys.remove_orphan_files($arguments,
                     |where => "ts <= TIMESTAMP '2026-12-10 08:00:00.123456'")""".stripMargin),
              Row(1, 1) :: Nil
            )
            assert(!table.fileIO().exists(files.head))
            assert(table.fileIO().exists(files.last))
            checkAnswer(sql("SELECT id FROM T"), Row(1) :: Nil)
          }
        }
      }

      Seq(
        DataTypes.TIMESTAMP(7),
        DataTypes.TIMESTAMP(8),
        DataTypes.TIMESTAMP(9),
        DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(9)).foreach {
        timestampType =>
          test(
            s"Paimon procedure: reject ${timestampType.asSQLString()} value predicates in $mode mode") {
            withTimeZone("UTC") {
              withSparkSQLConf("spark.paimon.legacy-timestamp-mapping.enabled" -> "false") {
                paimonCatalog.createTable(
                  Identifier.create(dbName0, "T"),
                  Schema
                    .newBuilder()
                    .column("id", DataTypes.INT())
                    .column("p", DataTypes.INT())
                    .column("ts", timestampType)
                    .partitionKeys("p", "ts")
                    .option("bucket", "-1")
                    .build(),
                  false
                )
                val table = loadTable("T")
                val subMicros = DataTypeChecks.getPrecision(timestampType).intValue() match {
                  case 7 => 700
                  case 8 => 780
                  case _ => 789
                }
                val timestamp = Timestamp.fromEpochMillis(123L, 456000 + subMicros)
                val rows = Seq(
                  (1, 1, timestamp),
                  (2, 1, Timestamp.fromEpochMillis(123L, 456000)),
                  (3, 1, null),
                  (4, 2, timestamp))
                val builder = table.newBatchWriteBuilder()
                val writer = builder.newWrite()
                val commit = builder.newCommit()
                try {
                  rows.foreach {
                    case (id, p, ts) => writer.write(GenericRow.of(Int.box(id), Int.box(p), ts))
                  }
                  commit.commit(writer.prepareCommit())
                } finally {
                  writer.close()
                  commit.close()
                }

                val computer = new InternalRowPartitionComputer(
                  table.coreOptions().partitionDefaultName(),
                  table.schema().logicalPartitionType(),
                  Array("p", "ts"),
                  table.coreOptions().legacyPartitionName())
                val files = rows.map {
                  case (id, p, ts) =>
                    val partition = PartitionPathUtils.generatePartitionPath(
                      computer.generatePartValues(GenericRow.of(Int.box(p), ts)))
                    val file =
                      new Path(new Path(table.location(), partition), s"bucket-0/orphan-$id")
                    table.fileIO().writeFile(file, "a", true)
                    file
                }
                Thread.sleep(20)
                val olderThan = new java.sql.Timestamp(System.currentTimeMillis())
                val arguments = s"table => 'T', older_than => '$olderThan', mode => '$mode'"
                val sparkType = SparkTypeUtils.fromPaimonType(timestampType).sql
                val literal = s"CAST('1970-01-01 00:00:00.123456' AS $sparkType)"

                // Spark exposes both physical fractions as the same microsecond value.
                checkAnswer(
                  sql("SELECT id, CAST(ts AS STRING) FROM T WHERE id IN (1, 2)"),
                  Seq(Row(1, "1970-01-01 00:00:00.123456"), Row(2, "1970-01-01 00:00:00.123456")))
                // Evaluate the reference condition in Spark without connector partition pushdown.
                val scanned = sql("SELECT id, p, ts FROM T")
                val visible = spark.createDataFrame(
                  spark.sparkContext.parallelize(scanned.collect().toSeq),
                  scanned.schema)
                checkAnswer(visible.where(s"p = 1 AND ts > $literal").select("id"), Nil)
                val predicates = Seq(s"p = 1 AND ts > $literal") ++
                  Seq("=", "<>", "<", "<=", ">=", "<=>").map(op => s"ts $op $literal") ++
                  Seq(
                    s"ts IN ($literal)",
                    s"ts NOT IN ($literal)",
                    s"ts IS NULL OR ts > $literal",
                    s"NOT (ts <= $literal)")
                predicates.foreach {
                  predicate =>
                    Seq(true, false).foreach {
                      dryRun =>
                        val result = Try(
                          sql(s"""CALL sys.remove_orphan_files($arguments,
                                 |where => "$predicate", dry_run => $dryRun)""".stripMargin)
                            .collect()
                            .toSeq)
                        assert(
                          result.isFailure,
                          s"Spark predicate $predicate unexpectedly selected ${result.toOption}")
                        assert(result.failed.get.getMessage
                          .contains("timestamp partition values with precision greater than 6"))
                        assert(files.forall(table.fileIO().exists))
                    }
                }

                Seq("ts IS NULL", "NOT (ts IS NOT NULL)", "ts <=> NULL").foreach {
                  predicate =>
                    checkAnswer(
                      sql(
                        s"""CALL sys.remove_orphan_files($arguments, where => "$predicate", dry_run => true)"""),
                      Row(1, 1) :: Nil)
                }
                checkAnswer(
                  sql(
                    s"CALL sys.remove_orphan_files($arguments, where => 'ts IS NOT NULL', dry_run => true)"),
                  Row(3, 3) :: Nil)
                checkAnswer(
                  sql(s"CALL sys.remove_orphan_files($arguments, where => 'p = 2')"),
                  Row(1, 1) :: Nil)
                assert(files.take(3).forall(table.fileIO().exists))
                assert(!table.fileIO().exists(files.last))
                checkAnswer(
                  sql(s"CALL sys.remove_orphan_files($arguments, where => 'ts IS NULL')"),
                  Row(1, 1) :: Nil)
                assert(files.take(2).forall(table.fileIO().exists))
                assert(!table.fileIO().exists(files(2)))
                checkAnswer(sql("SELECT id FROM T"), rows.map(row => Row(row._1)))
              }
            }
          }
      }
  }

  test("Paimon procedure: reject invalid orphan cleanup predicates") {
    sql("CREATE TABLE T (id INT, pt INT) USING PAIMON PARTITIONED BY (pt)")
    Seq("id = 1", "true", "pt + rand() > 0", "pt IN (SELECT pt FROM T)").foreach {
      where =>
        val error = intercept[Exception] {
          sql(s"CALL sys.remove_orphan_files(table => 'T', where => '$where', dry_run => true)")
        }
        assert(error.getMessage.contains("Only deterministic partition predicates"))
    }
    val blank = intercept[Exception] {
      sql("CALL sys.remove_orphan_files(table => 'T', where => '', dry_run => true)")
    }
    assert(blank.getMessage.contains("where must not be empty"))
    val database = intercept[Exception] {
      sql("CALL sys.remove_orphan_files(table => 'test.*', where => 'pt = 1', dry_run => true)")
    }
    assert(database.getMessage.contains("where only supports a single table"))
    val table = loadTable("T")
    val orphan = new Path(table.location(), "pt=1/bucket-0/orphan")
    table.fileIO().writeFile(orphan, "a", true)
    Thread.sleep(20)
    val olderThan = new java.sql.Timestamp(System.currentTimeMillis())
    intercept[Exception] {
      sql(s"""CALL sys.remove_orphan_files(table => 'T', older_than => '$olderThan',
             |where => 'pt = 1 AND abs(pt) > 0')""".stripMargin)
    }
    assert(table.fileIO().exists(orphan))
    sql("CREATE TABLE U (id INT) USING PAIMON")
    val unpartitioned = intercept[Exception] {
      sql("CALL sys.remove_orphan_files(table => 'U', where => 'id = 1', dry_run => true)")
    }
    assert(unpartitioned.getMessage.contains("where requires a partitioned FileStoreTable"))
  }

}
