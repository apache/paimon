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

package org.apache.paimon.spark.sql

import org.apache.paimon.catalog.Identifier
import org.apache.paimon.data.{GenericRow, Timestamp}
import org.apache.paimon.partition.PartitionStatistics
import org.apache.paimon.schema.Schema
import org.apache.paimon.spark.PaimonSparkTestBase
import org.apache.paimon.types.DataTypes

import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.catalyst.analysis.NoSuchPartitionException
import org.junit.jupiter.api.Assertions

import java.time.LocalDateTime
import java.util.Objects

abstract class DescribeTableTestBase extends PaimonSparkTestBase {

  test("Paimon show: show table extended") {
    val testDB = "test_show"
    withTable(s"$dbName0.s1") {
      spark.sql("CREATE TABLE s1 (id INT)")
      withDatabase(testDB) {
        spark.sql(s"CREATE DATABASE $testDB")
        spark.sql(s"USE $testDB")
        withTable("s2", "s3") {
          spark.sql("CREATE TABLE s2 (id INT, pt STRING) PARTITIONED BY (pt)")
          spark.sql("CREATE TABLE s3 (id INT, pt1 STRING, pt2 STRING) PARTITIONED BY (pt1, pt2)")

          spark.sql("INSERT INTO s2 VALUES (1, '2024'), (2, '2024'), (3, '2025'), (4, '2026')")
          spark.sql("""
                      |INSERT INTO s3
                      |VALUES
                      |(1, '2024', '11'), (2, '2024', '12'), (3, '2025', '11'), (4, '2025', '12')
                      |""".stripMargin)

          // SHOW TABLE EXTENDED will give four columns: namespace, tableName, isTemporary, information.
          checkAnswer(
            sql(s"SHOW TABLE EXTENDED IN $dbName0 LIKE '*'")
              .select("namespace", "tableName", "isTemporary"),
            Row("test", "s1", false))
          checkAnswer(
            sql(s"SHOW TABLE EXTENDED IN $testDB LIKE '*'")
              .select("namespace", "tableName", "isTemporary"),
            Row(testDB, "s2", false) :: Row(testDB, "s3", false) :: Nil
          )

          // check table s1
          val res1 = spark.sql(s"SHOW TABLE EXTENDED IN $testDB LIKE 's2'").select("information")
          Assertions.assertEquals(1, res1.count())
          val information1 = res1
            .collect()
            .head
            .getString(0)
            .split("\n")
            .map {
              line =>
                val kv = line.split(": ", 2)
                kv(0) -> kv(1)
            }
            .toMap
          Assertions.assertEquals(information1("Catalog"), "paimon")
          Assertions.assertEquals(information1("Namespace"), testDB)
          Assertions.assertEquals(information1("Table"), "s2")
          Assertions.assertEquals(information1("Provider"), "paimon")
          Assertions.assertEquals(
            information1("Location"),
            loadTable(testDB, "s2").location().toString)

          // check table s2 partition info
          val error1 = intercept[Exception] {
            spark.sql(s"SHOW TABLE EXTENDED IN $testDB LIKE 's2' PARTITION(pt='2022')")
          }.getMessage
          assert(error1.contains("PARTITIONS_NOT_FOUND"))

          val error2 = intercept[Exception] {
            spark.sql(s"SHOW TABLE EXTENDED IN $testDB LIKE 's3' PARTITION(pt1='2024')")
          }.getMessage
          assert(error2.contains("Partition spec is invalid"))

          val res2 =
            spark.sql(s"SHOW TABLE EXTENDED IN $testDB LIKE 's3' PARTITION(pt1 = '2024', pt2 = 11)")
          checkAnswer(
            res2.select("namespace", "tableName", "isTemporary"),
            Row(testDB, "s3", false)
          )
          Assertions.assertTrue(
            res2.select("information").collect().head.getString(0).contains("Partition Values"))

          val info2 = res2.select("information").collect().head.getString(0)
          Assertions.assertTrue(info2.contains("Partition Parameters"))
          Assertions.assertTrue(info2.contains(PartitionStatistics.FIELD_RECORD_COUNT))
          Assertions.assertTrue(info2.contains(PartitionStatistics.FIELD_FILE_SIZE_IN_BYTES))
          Assertions.assertTrue(info2.contains(PartitionStatistics.FIELD_FILE_COUNT))
          Assertions.assertTrue(info2.contains(PartitionStatistics.FIELD_LAST_FILE_CREATION_TIME))
          Assertions.assertTrue(info2.contains("Partition Statistics"))
          Assertions.assertTrue(info2.contains("recordCount=1"))
          Assertions.assertTrue(info2.contains("1 rows"))

          val res3 =
            spark.sql(s"SHOW TABLE EXTENDED IN $testDB LIKE 's2' PARTITION(pt = '2024')")
          val info3 = res3.select("information").collect().head.getString(0)
          Assertions.assertTrue(info3.contains("recordCount=2"))
          Assertions.assertTrue(info3.contains("2 rows"))
        }
      }
    }
  }

  test(s"Paimon describe: describe table comment") {
    var comment = "test comment"
    spark.sql(s"""
                 |CREATE TABLE T (
                 |  id INT COMMENT 'id comment',
                 |  name STRING,
                 |  dt STRING)
                 |COMMENT '$comment'
                 |""".stripMargin)
    checkTableCommentEqual("T", comment)

    comment = "new comment"
    spark.sql(s"ALTER TABLE T SET TBLPROPERTIES ('comment' = '$comment')")
    checkTableCommentEqual("T", comment)

    comment = "  "
    spark.sql(s"ALTER TABLE T SET TBLPROPERTIES ('comment' = '$comment')")
    checkTableCommentEqual("T", comment)

    comment = ""
    spark.sql(s"ALTER TABLE T SET TBLPROPERTIES ('comment' = '$comment')")
    checkTableCommentEqual("T", comment)

    spark.sql(s"ALTER TABLE T UNSET TBLPROPERTIES ('comment')")
    checkTableCommentEqual("T", null)

    comment = "new comment"
    spark.sql(s"ALTER TABLE T SET TBLPROPERTIES ('comment' = '$comment')")
    checkTableCommentEqual("T", comment)
  }

  test(s"Paimon describe: describe table with no comment") {
    spark.sql(s"""
                 |CREATE TABLE T (
                 |  id INT COMMENT 'id comment',
                 |  name STRING,
                 |  dt STRING)
                 |""".stripMargin)
    checkTableCommentEqual("T", null)
  }

  def checkTableCommentEqual(tableName: String, comment: String): Unit = {
    // check describe table
    checkAnswer(
      spark
        .sql(s"DESCRIBE TABLE EXTENDED $tableName")
        .filter("col_name = 'Comment'")
        .select("col_name", "data_type"),
      if (comment == null) Nil else Row("Comment", comment) :: Nil
    )

    // check comment in schema
    Assertions.assertTrue(Objects.equals(comment, loadTable(tableName).schema().comment()))
  }

  protected def describeTablePartitionCreateTable(): Unit = {
    spark.sql("""
                |CREATE TABLE T (
                |  id INT NOT NULL,
                |  name STRING DEFAULT 'Bob',
                |  age INT COMMENT 'Age')
                |  PARTITIONED BY (year INT COMMENT 'Year', month INT, day INT)
                |""".stripMargin)
  }

  protected def describeTablePartitionCheckDefaultValue(res: DataFrame): Unit = {
    checkAnswer(
      res
        .filter("col_name = 'name' AND comment != ''")
        .select("col_name", "data_type", "comment"),
      Row("name", "string", "'Bob'") :: Nil
    )
  }

  test("Paimon describe: describe table partition") {
    describeTablePartitionCreateTable()
    spark.sql("""
                |INSERT INTO T VALUES (1, 'a', 16, 2025, 9, 20),
                |                     (2, 'b', 17, 2025, 9, 21),
                |                     (3, 'c', 18, 2025, 9, 21)
                |""".stripMargin)
    val res = spark
      .sql("""
             |DESCRIBE FORMATTED T PARTITION (year=2025, month=9, day=21)
             |""".stripMargin)
    checkAnswer(
      res
        .filter("col_name = 'Partition Values'")
        .select("col_name", "data_type"),
      Row("Partition Values", "[year=2025, month=9, day=21]") :: Nil
    )
    // Check comment.
    checkAnswer(
      res
        .filter("col_name = 'age' AND comment != ''")
        .select("col_name", "data_type", "comment"),
      Row("age", "int", "Age") :: Nil
    )
    // Check default value.
    describeTablePartitionCheckDefaultValue(res)

    // Check column not null.
    checkAnswer(
      res
        .filter("col_name = 'id' AND comment != ''")
        .select("col_name", "data_type", "comment"),
      Row("id", "int", "NOT NULL") :: Nil
    )
    // Check partition parameters.
    val parameters = res
      .filter("col_name = 'Partition Parameters'")
      .select("data_type")
      .collect()
      .map(_.getString(0))
    Assertions.assertEquals(parameters.length, 1)
    Assertions.assertTrue(parameters.head.contains(PartitionStatistics.FIELD_FILE_COUNT))
    Assertions.assertTrue(parameters.head.contains(PartitionStatistics.FIELD_FILE_SIZE_IN_BYTES))
    Assertions.assertTrue(
      parameters.head.contains(PartitionStatistics.FIELD_LAST_FILE_CREATION_TIME))
    Assertions.assertTrue(parameters.head.contains(PartitionStatistics.FIELD_RECORD_COUNT))
  }

  test("Paimon describe: describe a partition by its values") {
    withTable("dp_string") {
      sql("CREATE TABLE dp_string (id INT, p STRING) PARTITIONED BY (p)")
      // A blank value and NULL are both stored under the default partition name.
      sql("INSERT INTO dp_string VALUES (1, 'a'), (2, ' '), (3, NULL), (4, NULL)")

      val blank = partitionDetailsOf("DESCRIBE FORMATTED dp_string PARTITION (p = ' ')")
      assert(blank("Partition Values") == "[p= ]", blank)
      assert(recordCountOf(blank) == 1, blank)
      val nullValue = partitionDetailsOf("DESCRIBE FORMATTED dp_string PARTITION (p = NULL)")
      assert(nullValue("Partition Values") == "[p=null]", nullValue)
      assert(recordCountOf(nullValue) == 2, nullValue)
      // Partition column names resolve like column names.
      val upperCase = partitionDetailsOf("DESCRIBE FORMATTED dp_string PARTITION (P = 'a')")
      assert(recordCountOf(upperCase) == 1, upperCase)

      // The default partition name is a value of its own, not a way to name NULL.
      intercept[NoSuchPartitionException] {
        sql("DESCRIBE FORMATTED dp_string PARTITION (p = '__DEFAULT_PARTITION__')")
      }
      intercept[NoSuchPartitionException](sql("DESCRIBE dp_string PARTITION (p = 'missing')"))
      assert(sql("DESCRIBE dp_string PARTITION (p = 'a')").collect().nonEmpty)
    }
  }

  test("Paimon describe: describe a partition of non-string columns by its values") {
    withTable("dp_typed", "dp_binary") {
      sql("CREATE TABLE dp_typed (id INT, m INT, d DATE, ts TIMESTAMP) PARTITIONED BY (m, d, ts)")
      sql("INSERT INTO dp_typed VALUES (1, 9, DATE'2025-01-01', TIMESTAMP'2025-01-01 10:00:00')")
      val details = partitionDetailsOf(
        "DESCRIBE FORMATTED dp_typed " +
          "PARTITION (m = '09', d = '2025-01-01', ts = '2025-01-01 10:00:00')")
      assert(details("Partition Values") == "[m=9, d=2025-01-01, ts=2025-01-01 10:00:00]", details)
      assert(recordCountOf(details) == 1, details)

      sql("CREATE TABLE dp_binary (id INT, p BINARY) PARTITIONED BY (p)")
      sql(
        "INSERT INTO dp_binary VALUES (1, CAST('2021' AS BINARY)), (2, CAST(' ' AS BINARY)), " +
          "(3, NULL), (4, NULL)")
      val blank = partitionDetailsOf("DESCRIBE FORMATTED dp_binary PARTITION (p = ' ')")
      assert(recordCountOf(blank) == 1, blank)
      val nullValue = partitionDetailsOf("DESCRIBE FORMATTED dp_binary PARTITION (p = NULL)")
      assert(recordCountOf(nullValue) == 2, nullValue)
    }
  }

  test("Paimon describe: a timestamp partition matches only its stored value") {
    withTable("dp_millis") {
      paimonCatalog.createTable(
        Identifier.create(dbName0, "dp_millis"),
        Schema
          .newBuilder()
          .column("id", DataTypes.INT())
          .column("ts", DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(3))
          .partitionKeys("ts")
          .build(),
        false
      )
      sql("INSERT INTO dp_millis VALUES (1, TIMESTAMP'2026-01-01 10:00:00.123')")

      val details =
        partitionDetailsOf(
          "DESCRIBE FORMATTED dp_millis PARTITION (ts = '2026-01-01 10:00:00.123')")
      assert(details("Partition Values") == "[ts=2026-01-01 10:00:00.123]", details)
      assert(recordCountOf(details) == 1, details)
      // The column cannot hold this value, though it truncates to the stored one.
      intercept[NoSuchPartitionException] {
        sql("DESCRIBE FORMATTED dp_millis PARTITION (ts = '2026-01-01 10:00:00.123999')")
      }
    }
  }

  // The second value is Long.MaxValue in Spark's microsecond representation.
  Seq("2026-01-01T10:00:00.123456", "+294247-01-10T04:00:54.775807").foreach {
    timestamp =>
      test(s"Paimon describe: combine partition statistics at Spark timestamp $timestamp") {
        withTimeZone("UTC") {
          withTable("dp_nanos") {
            paimonCatalog.createTable(
              Identifier.create(dbName0, "dp_nanos"),
              Schema
                .newBuilder()
                .column("id", DataTypes.INT())
                .column("ts", DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(9))
                .partitionKeys("ts")
                .option("partition.legacy-name", "false")
                .build(),
              false
            )
            val builder = loadTable("dp_nanos").newBatchWriteBuilder()
            val write = builder.newWrite()
            val commit = builder.newCommit()
            try {
              val first = Timestamp.fromLocalDateTime(LocalDateTime.parse(s"${timestamp}100"))
              val second = Timestamp.fromLocalDateTime(LocalDateTime.parse(s"${timestamp}900"))
              write.write(GenericRow.of(Integer.valueOf(1), first))
              write.write(GenericRow.of(Integer.valueOf(2), second))
              write.write(GenericRow.of(Integer.valueOf(3), second))
              commit.commit(write.prepareCommit())
            } finally {
              write.close()
              commit.close()
            }

            val spec = s"PARTITION (ts = '${timestamp.replace('T', ' ')}')"
            val details = partitionDetailsOf(s"DESCRIBE FORMATTED dp_nanos $spec")
            assert(recordCountOf(details) == 3, details)
            val information =
              sql(s"SHOW TABLE EXTENDED IN $dbName0 LIKE 'dp_nanos' $spec")
                .select("information")
                .collect()
                .head
                .getString(0)
            assert(information.contains("Partition Statistics: 3 rows,"), information)
          }
        }
      }
  }

  test("Paimon describe: describe a timestamp partition finer than its column's precision") {
    // A write keeps a value finer than the column's precision: the milliseconds of a compact
    // column, the microseconds of one with precision 4 or 5.
    Seq(0 -> "2026-01-01 10:00:00.123", 5 -> "2026-01-01 10:00:00.123456").foreach {
      case (precision, value) =>
        val name = s"dp_finer_$precision"
        withTable(name) {
          paimonCatalog.createTable(
            Identifier.create(dbName0, name),
            Schema
              .newBuilder()
              .column("id", DataTypes.INT())
              .column("ts", DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(precision))
              .partitionKeys("ts")
              .build(),
            false
          )
          sql(s"INSERT INTO $name VALUES (1, TIMESTAMP'$value')")

          val details = partitionDetailsOf(s"DESCRIBE FORMATTED $name PARTITION (ts = '$value')")
          assert(details("Partition Values") == s"[ts=$value]", details)
          assert(recordCountOf(details) == 1, details)
        }
    }
  }

  test("Paimon describe: describe a partition held only by the fallback branch") {
    withTable("dp_fallback") {
      sql("CREATE TABLE dp_fallback (id INT, dt STRING) PARTITIONED BY (dt)")
      sql(s"CALL sys.create_branch('$dbName0.dp_fallback', 'fb')")
      sql("ALTER TABLE dp_fallback SET TBLPROPERTIES ('scan.fallback-branch' = 'fb')")
      sql("INSERT INTO `dp_fallback$branch_fb` VALUES (1, 'only_fb'), (2, 'both'), (3, 'both')")
      sql("INSERT INTO dp_fallback VALUES (4, 'both')")

      val fallbackOnly =
        partitionDetailsOf("DESCRIBE FORMATTED dp_fallback PARTITION (dt = 'only_fb')")
      assert(recordCountOf(fallbackOnly) == 1, fallbackOnly)
      // A partition the main branch holds is read from the main branch only.
      val both = partitionDetailsOf("DESCRIBE FORMATTED dp_fallback PARTITION (dt = 'both')")
      assert(recordCountOf(both) == 1, both)
      val information =
        sql(s"SHOW TABLE EXTENDED IN $dbName0 LIKE 'dp_fallback' PARTITION (dt = 'only_fb')")
          .select("information")
          .collect()
          .head
          .getString(0)
      assert(information.contains(s"${PartitionStatistics.FIELD_RECORD_COUNT}=1"), information)
    }
  }

  test("Paimon describe: describe a partition of the snapshot the session travels to") {
    withTable("dp_travel") {
      sql("CREATE TABLE dp_travel (id INT, p STRING) PARTITIONED BY (p)")
      sql("INSERT INTO dp_travel VALUES (1, 'a'), (2, 'a')")
      sql(s"CALL sys.create_tag(table => '$dbName0.dp_travel', tag => 'two_rows')")
      sql("INSERT INTO dp_travel VALUES (3, 'a')")
      sql("ALTER TABLE dp_travel DROP PARTITION (p = 'a')")

      intercept[NoSuchPartitionException](sql("DESCRIBE dp_travel PARTITION (p = 'a')"))
      withSparkSQLConf("spark.paimon.scan.tag-name" -> "two_rows") {
        val details = partitionDetailsOf("DESCRIBE FORMATTED dp_travel PARTITION (p = 'a')")
        assert(recordCountOf(details) == 2, details)
      }
    }
  }

  test("Paimon describe: describe a partition whose files are all at level 0") {
    withTable("dp_level0") {
      // Batch scans of this table skip level-0 files.
      sql("""
            |CREATE TABLE dp_level0 (id INT, p STRING) PARTITIONED BY (p) TBLPROPERTIES (
            |  'primary-key' = 'id, p', 'bucket' = '1',
            |  'deletion-vectors.enabled' = 'true', 'write-only' = 'true')
            |""".stripMargin)
      sql("INSERT INTO dp_level0 VALUES (1, 'a'), (2, 'a')")
      val details = partitionDetailsOf("DESCRIBE FORMATTED dp_level0 PARTITION (p = 'a')")
      assert(recordCountOf(details) == 2, details)
    }
  }

  test("Paimon describe: describe level-0 partitions on a table with a fallback branch") {
    withTable("dp_level0_fb") {
      sql("""
            |CREATE TABLE dp_level0_fb (id INT, p STRING) PARTITIONED BY (p) TBLPROPERTIES (
            |  'primary-key' = 'id, p', 'bucket' = '1',
            |  'deletion-vectors.enabled' = 'true', 'write-only' = 'true')
            |""".stripMargin)
      sql(s"CALL sys.create_branch('$dbName0.dp_level0_fb', 'fb')")
      sql("ALTER TABLE dp_level0_fb SET TBLPROPERTIES ('scan.fallback-branch' = 'fb')")
      sql("INSERT INTO `dp_level0_fb$branch_fb` VALUES (1, 'only_fb'), (2, 'both'), (3, 'both')")
      sql("INSERT INTO dp_level0_fb VALUES (4, 'only_main'), (5, 'only_main'), (6, 'both')")

      val mainOnly =
        partitionDetailsOf("DESCRIBE FORMATTED dp_level0_fb PARTITION (p = 'only_main')")
      assert(recordCountOf(mainOnly) == 2, mainOnly)
      val fallbackOnly =
        partitionDetailsOf("DESCRIBE FORMATTED dp_level0_fb PARTITION (p = 'only_fb')")
      assert(recordCountOf(fallbackOnly) == 1, fallbackOnly)
      // Main branch level-0 files still take precedence over the fallback branch.
      val both = partitionDetailsOf("DESCRIBE FORMATTED dp_level0_fb PARTITION (p = 'both')")
      assert(recordCountOf(both) == 1, both)
    }
  }

  test("Paimon describe: describe a partition of a system table") {
    withTable("dp_sys") {
      sql("CREATE TABLE dp_sys (id INT, p STRING) PARTITIONED BY (p)")
      sql("INSERT INTO dp_sys VALUES (1, 'a')")
      // An audit log table has the partition keys of its table but reports no statistics.
      val details = partitionDetailsOf("DESCRIBE FORMATTED `dp_sys$audit_log` PARTITION (p = 'a')")
      // Only Paimon's exec writes a Database row; Spark 4.2's own exec does not.
      assert(details.contains("Database"), details)
      assert(details("Partition Values") == "[p=a]", details)
      intercept[NoSuchPartitionException] {
        sql("DESCRIBE `dp_sys$audit_log` PARTITION (p = 'missing')")
      }
    }
  }

  /** The "# Detailed Partition Information" rows of a DESCRIBE statement, by row name. */
  private def partitionDetailsOf(statement: String): Map[String, String] = {
    val rows = sql(statement).collect().map(row => (row.getString(0), row.getString(1))).toSeq
    val header = rows.indexWhere(_._1 == "# Detailed Partition Information")
    assert(header >= 0, rows.mkString("\n"))
    rows.drop(header + 1).takeWhile(_._1.nonEmpty).toMap
  }

  private def recordCountOf(details: Map[String, String]): Long = {
    val recordCount = s"${PartitionStatistics.FIELD_RECORD_COUNT}=(\\d+)".r
    recordCount
      .findFirstMatchIn(details.getOrElse("Partition Parameters", ""))
      .map(_.group(1).toLong)
      .getOrElse(fail(s"No record count in $details"))
  }
}
