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

import org.apache.paimon.CoreOptions
import org.apache.paimon.catalog.Identifier
import org.apache.paimon.data.{GenericRow, Timestamp}
import org.apache.paimon.partition.PartitionStatistics
import org.apache.paimon.schema.Schema
import org.apache.paimon.spark.{PaimonSparkTestBase, SparkTable}
import org.apache.paimon.table.{CatalogEnvironment, FileStoreTableFactory, PartitionModification}
import org.apache.paimon.types.DataTypes

import org.apache.spark.sql.{AnalysisException, Row}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.analysis.NoSuchPartitionsException
import org.apache.spark.unsafe.types.UTF8String

import java.time.LocalDateTime
import java.util.{ArrayList => JArrayList, List => JList, Map => JMap}

import scala.collection.JavaConverters._

class PaimonPartitionManagementTest extends PaimonSparkTestBase {

  withPk.foreach {
    hasPk =>
      bucketModes.foreach {
        bucket =>
          test(s"Partition for non-partitioned table: hasPk: $hasPk, bucket: $bucket") {
            val prop = if (hasPk) {
              s"'primary-key'='a,b', 'bucket' = '$bucket' "
            } else if (bucket != -1) {
              s"'bucket-key'='a,b', 'bucket' = '$bucket' "
            } else {
              "'write-only'='true'"
            }

            spark.sql(
              s"""
                 |CREATE TABLE T (a VARCHAR(10), b CHAR(10),c BIGINT,dt VARCHAR(8),hh VARCHAR(4))
                 |TBLPROPERTIES ($prop)
                 |""".stripMargin)
            spark.sql("INSERT INTO T VALUES('a','b',1,'20230816','1132')")
            spark.sql("INSERT INTO T VALUES('a','b',1,'20230816','1133')")
            spark.sql("INSERT INTO T VALUES('a','b',1,'20230816','1134')")
            spark.sql("INSERT INTO T VALUES('a','b',2,'20230817','1132')")
            spark.sql("INSERT INTO T VALUES('a','b',2,'20230817','1133')")
            spark.sql("INSERT INTO T VALUES('a','b',2,'20230817','1134')")

            assertThrows[AnalysisException] {
              spark.sql("alter table T drop partition (dt='20230816', hh='1134')")
            }

            assertThrows[AnalysisException] {
              spark.sql("alter table T drop partition (dt='20230816')")
            }

            assertThrows[AnalysisException] {
              spark.sql("alter table T drop partition (hh='1134')")
            }

            assertThrows[AnalysisException] {
              spark.sql("alter table T drop partition (dt='20230816'), partition (dt='20230817')")
            }

            assertThrows[AnalysisException] {
              spark.sql("show partitions T partition (dt='20230816', hh='1134')")
            }

            assertThrows[AnalysisException] {
              spark.sql("show partitions T partition (dt='20230816')")
            }

            assertThrows[AnalysisException] {
              spark.sql("show partitions T partition (hh='1134')")
            }
          }
      }
  }

  withPk.foreach {
    hasPk =>
      bucketModes.foreach {
        bucket =>
          test(s"Partition for partitioned table: hasPk: $hasPk, bucket: $bucket") {
            val prop = if (hasPk) {
              s"'primary-key'='a,b,dt,hh', 'bucket' = '$bucket' "
            } else if (bucket != -1) {
              s"'bucket-key'='a,b', 'bucket' = '$bucket' "
            } else {
              "'write-only'='true'"
            }

            spark.sql(s"""
                         |CREATE TABLE T (a VARCHAR(10), b CHAR(10),c BIGINT,dt LONG,hh VARCHAR(4))
                         |PARTITIONED BY (dt, hh)
                         |TBLPROPERTIES ($prop)
                         |""".stripMargin)

            spark.sql("INSERT INTO T VALUES('a','b',1,20230816,'1132')")
            spark.sql("INSERT INTO T VALUES('a','b',1,20230816,'1133')")
            spark.sql("INSERT INTO T VALUES('a','b',1,20230816,'1134')")
            spark.sql("INSERT INTO T VALUES('a','b',2,20230817,'1132')")
            spark.sql("INSERT INTO T VALUES('a','b',2,20230817,'1133')")
            spark.sql("INSERT INTO T VALUES('a','b',2,20230817,'1134')")
            spark.sql("INSERT INTO T VALUES('a','b',2,20240101,'00')")
            spark.sql("INSERT INTO T VALUES('a','b',2,20240102,'00')")

            checkAnswer(
              spark.sql("show partitions T "),
              Row("dt=20230816/hh=1132") :: Row("dt=20230816/hh=1133")
                :: Row("dt=20230816/hh=1134") :: Row("dt=20230817/hh=1132") :: Row(
                  "dt=20230817/hh=1133") :: Row("dt=20230817/hh=1134") :: Row(
                  "dt=20240101/hh=00") :: Row("dt=20240102/hh=00") :: Nil
            )

            checkAnswer(
              spark.sql("show partitions T PARTITION (dt=20230817, hh='1132')"),
              Row("dt=20230817/hh=1132") :: Nil)

            checkAnswer(
              spark.sql("show partitions T PARTITION (hh='1132')"),
              Row("dt=20230816/hh=1132") :: Row("dt=20230817/hh=1132") :: Nil)

            checkAnswer(
              spark.sql("show partitions T PARTITION (dt=20230816)"),
              Row("dt=20230816/hh=1132") :: Row("dt=20230816/hh=1133") :: Row(
                "dt=20230816/hh=1134") :: Nil)

            checkAnswer(spark.sql("show partitions T PARTITION (hh='1135')"), Nil)

            checkAnswer(spark.sql("show partitions T PARTITION (dt=20230818)"), Nil)

            spark.sql("alter table T drop partition (dt=20230816, hh='1134')")

            spark.sql("alter table T drop partition (dt=20230817, hh='1133')")

            assertThrows[AnalysisException] {
              spark.sql(
                "alter table T drop partition (dt=20240101, hh='00'), partition(dt=999999, hh='00')")
            }
            checkAnswer(
              spark.sql("show partitions T PARTITION (dt=20240101)"),
              Row("dt=20240101/hh=00") :: Nil)

            spark.sql(
              "alter table T drop partition (dt=20240101, hh='00'), partition (dt=20240102, hh='00')")

            assertThrows[AnalysisException] {
              spark.sql("alter table T drop partition (hh='1134')")
            }

            checkAnswer(
              spark.sql("show partitions T "),
              Row("dt=20230816/hh=1132") :: Row("dt=20230816/hh=1133")
                :: Row("dt=20230817/hh=1132") :: Row("dt=20230817/hh=1134") :: Nil)

            checkAnswer(
              spark.sql("show partitions T PARTITION (dt=20230817, hh='1132')"),
              Row("dt=20230817/hh=1132") :: Nil)

            checkAnswer(
              spark.sql("show partitions T PARTITION (hh='1132')"),
              Row("dt=20230817/hh=1132") :: Row("dt=20230816/hh=1132") :: Nil)

            checkAnswer(
              spark.sql("show partitions T PARTITION (hh='1134')"),
              Row("dt=20230817/hh=1134") :: Nil)

            checkAnswer(
              spark.sql("show partitions T PARTITION (dt=20230817)"),
              Row("dt=20230817/hh=1132") :: Row("dt=20230817/hh=1134") :: Nil)

            checkAnswer(
              spark.sql("select * from T"),
              Row("a", "b         ", 1L, 20230816L, "1132") :: Row(
                "a",
                "b         ",
                1L,
                20230816L,
                "1133") :: Row("a", "b         ", 2L, 20230817L, "1132") :: Row(
                "a",
                "b         ",
                2L,
                20230817L,
                "1134") :: Nil
            )
          }
      }
  }

  test("Paimon Partition Management: drop null partition with specified default partition name") {
    spark.sql(s"""
                 |CREATE TABLE T (a INT, dt STRING)
                 |PARTITIONED BY (dt)
                 |TBLPROPERTIES ('partition.default-name'='__TEST_DEFAULT_PARTITION__')
                 |""".stripMargin)

    spark.sql("INSERT INTO T VALUES (1, '20240601'), (2, null)")
    checkAnswer(
      spark.sql("SHOW PARTITIONS T"),
      Row("dt=20240601") :: Row("dt=null") :: Nil
    )

    spark.sql("ALTER TABLE T DROP PARTITION (dt=null)")
    checkAnswer(
      spark.sql("SHOW PARTITIONS T"),
      Row("dt=20240601") :: Nil
    )
  }

  test("Paimon Partition Management: show, add and drop a binary partition") {
    withTable("T") {
      spark.sql("CREATE TABLE T (a INT, p BINARY) PARTITIONED BY (p)")
      spark.sql("INSERT INTO T VALUES (1, CAST('2021' AS BINARY)), (2, CAST('2022' AS BINARY))")
      checkAnswer(spark.sql("SHOW PARTITIONS T PARTITION (p = '2021')"), Row("p=2021") :: Nil)

      val e = intercept[AnalysisException] {
        spark.sql("ALTER TABLE T ADD PARTITION (p = '2021')")
      }
      assert(e.getMessage.contains("already exist"))

      spark.sql("ALTER TABLE T DROP PARTITION (p = '2021')")
      checkAnswer(spark.sql("SHOW PARTITIONS T"), Row("p=2022") :: Nil)
    }
  }

  test("Paimon Partition Management: truncate with a partial binary partition spec") {
    withTable("T") {
      spark.sql("CREATE TABLE T (a INT, p1 BINARY, p2 STRING) PARTITIONED BY (p1, p2)")
      spark.sql(
        "INSERT INTO T VALUES (1, CAST('x' AS BINARY), 'a'), (2, CAST('x' AS BINARY), 'b'), " +
          "(3, CAST('y' AS BINARY), 'a')")
      spark.sql("TRUNCATE TABLE T PARTITION (p1 = 'x')")
      checkAnswer(spark.sql("SELECT a FROM T"), Row(3) :: Nil)
      // A partial spec that matches no partition truncates nothing.
      spark.sql("TRUNCATE TABLE T PARTITION (p1 = 'z')")
      checkAnswer(spark.sql("SELECT a FROM T"), Row(3) :: Nil)
    }
  }

  Seq("BINARY", "STRING").foreach {
    partitionType =>
      test(s"Paimon Partition Management: drop a blank $partitionType partition") {
        withTable("T") {
          spark.sql(s"CREATE TABLE T (a INT, p $partitionType) PARTITIONED BY (p)")
          spark.sql(
            s"INSERT INTO T VALUES (1, CAST(' ' AS $partitionType)), (2, NULL), " +
              s"(3, CAST('a' AS $partitionType))")
          // A blank value's partition name is the null partition's.
          spark.sql("ALTER TABLE T DROP PARTITION (p = ' ')")
          checkAnswer(spark.sql("SELECT a FROM T"), Row(2) :: Row(3) :: Nil)
        }
      }
  }

  test("Paimon Partition Management: truncate binary partitions whose names do not parse back") {
    withTable("T") {
      spark.sql("CREATE TABLE T (a INT, p1 BINARY, p2 STRING) PARTITIONED BY (p1, p2)")
      spark.sql(
        "INSERT INTO T VALUES (1, CAST(' ' AS BINARY), 'a'), (2, NULL, 'a'), " +
          "(3, X'FF', 'b'), (4, CAST('x' AS BINARY), 'b')")
      spark.sql("TRUNCATE TABLE T PARTITION (p1 = ' ')")
      checkAnswer(spark.sql("SELECT a FROM T"), Row(2) :: Row(3) :: Row(4) :: Nil)
      // X'FF' is not valid UTF-8, so its partition name holds other bytes.
      spark.sql("TRUNCATE TABLE T PARTITION (p2 = 'b')")
      checkAnswer(spark.sql("SELECT a FROM T"), Row(2) :: Nil)
    }
  }

  test("Paimon Partition Management: truncate a partition that a batch read does not see") {
    withTable("T") {
      spark.sql(
        "CREATE TABLE T (k INT, p STRING) PARTITIONED BY (p) TBLPROPERTIES ('primary-key' = " +
          "'k,p', 'bucket' = '1', 'deletion-vectors.enabled' = 'true', 'write-only' = 'true')")
      spark.sql("INSERT INTO T VALUES (1, 'a'), (2, 'b')")
      // A batch read skips level 0 of a deletion-vector table, which holds every file here.
      assert(loadTable("T").newReadBuilder().newScan().listPartitions().isEmpty)
      def partitions: Seq[String] =
        loadTable("T").newSnapshotReader().partitions().asScala.map(_.getString(0).toString).toSeq
      assert(partitions.sorted == Seq("a", "b"))
      spark.sql("TRUNCATE TABLE T PARTITION (p = 'a')")
      assert(partitions == Seq("b"))
    }
  }

  test("Paimon Partition Management: drop and truncate leave expired partitions alone") {
    withTable("T") {
      spark.sql("CREATE TABLE T (a INT, dt STRING) PARTITIONED BY (dt)")
      spark.sql("INSERT INTO T VALUES (1, '2020-01-01'), (2, '2099-01-01'), (3, '2099-01-02')")
      spark.sql(
        "ALTER TABLE T SET TBLPROPERTIES ('partition.expiration-time' = '7 d', " +
          "'partition.expiration-check-interval' = '0 s', " +
          "'partition.timestamp-pattern' = '$dt', 'partition.timestamp-formatter' = 'yyyy-MM-dd')")
      spark.sql("TRUNCATE TABLE T PARTITION (dt = '2099-01-01')")
      checkAnswer(spark.sql("SELECT a FROM T"), Row(1) :: Row(3) :: Nil)
      spark.sql("ALTER TABLE T DROP PARTITION (dt = '2099-01-02')")
      checkAnswer(spark.sql("SELECT a FROM T"), Row(1) :: Nil)
    }
  }

  test("Paimon Partition Management: drop partitions through the catalog's partition handler") {
    withTable("T") {
      spark.sql("CREATE TABLE T (a INT, p STRING) PARTITIONED BY (p)")
      spark.sql("INSERT INTO T VALUES (1, 'a'), (2, 'b')")
      val dropped = new JArrayList[JMap[String, String]]()
      val handler = new PartitionModification {
        override def createPartitions(partitions: JList[JMap[String, String]]): Unit = {}
        override def dropPartitions(partitions: JList[JMap[String, String]]): Unit =
          dropped.addAll(partitions)
        override def alterPartitions(partitions: JList[PartitionStatistics]): Unit = {}
        override def close(): Unit = {}
      }
      // A catalog with a partition handler and none of the Hive options.
      val environment = new CatalogEnvironment(null, null, null, null, null, null, false, true) {
        override def partitionModification(): PartitionModification = handler
      }
      val table = loadTable("T")
      val sparkTable = SparkTable(
        FileStoreTableFactory.create(table.fileIO(), table.location(), table.schema(), environment))
      sparkTable.dropPartitions(Array(InternalRow(UTF8String.fromString("a"))))
      assert(dropped.asScala.map(_.asScala.toMap) == Seq(Map("p" -> "a")))
      // The handler drops nothing, so the rows are still there.
      checkAnswer(spark.sql("SELECT a FROM T"), Row(1) :: Row(2) :: Nil)
      intercept[IllegalArgumentException] {
        sparkTable.dropPartitions(Array(InternalRow(UTF8String.fromString(" "))))
      }
      assert(dropped.size == 1)
    }
  }

  test("Paimon Partition Management: drop a timestamp partition at its stored precision") {
    withTimeZone("UTC") {
      withTable("T") {
        val schema = Schema
          .newBuilder()
          .column("a", DataTypes.INT())
          .column("p", DataTypes.TIMESTAMP(9))
          .partitionKeys("p")
          .option("partition.legacy-name", "false")
          .build()
        paimonCatalog.createTable(Identifier.create(dbName0, "T"), schema, false)
        val builder = loadTable("T").newBatchWriteBuilder()
        val write = builder.newWrite()
        Seq(1 -> "2024-06-01T00:00:00.123456", 2 -> "2024-06-01T00:00:00.123456789").foreach {
          case (a, p) =>
            write.write(
              GenericRow
                .of(Integer.valueOf(a), Timestamp.fromLocalDateTime(LocalDateTime.parse(p))))
        }
        val commit = builder.newCommit()
        try {
          commit.commit(write.prepareCommit())
        } finally {
          write.close()
          commit.close()
        }
        // Spark holds microseconds, which both partitions share. Reject the more precise
        // literal before Spark can make it address the first partition.
        intercept[IllegalArgumentException] {
          spark.sql("ALTER TABLE T DROP PARTITION (p = '2024-06-01 00:00:00.123456789')")
        }
        intercept[IllegalArgumentException] {
          spark.sql("TRUNCATE TABLE T PARTITION (p = '2024-06-01 00:00:00.123456789')")
        }
        checkAnswer(spark.sql("SELECT a FROM T"), Row(1) :: Row(2) :: Nil)
        spark.sql("ALTER TABLE T DROP PARTITION (p = '2024-06-01 00:00:00.123456000')")
        checkAnswer(spark.sql("SELECT a FROM T"), Row(2) :: Nil)
      }
    }
  }

  test("Paimon Partition Management: drop a timestamp partition whose legacy name is shifted") {
    withTimeZone("America/Los_Angeles") {
      withTable("T") {
        spark.sql("CREATE TABLE T (a INT, p TIMESTAMP) PARTITIONED BY (p)")
        // The legacy name of 10:30:01 is its UTC wall clock, which parses back as 17:30:01 here.
        spark.sql(
          "INSERT INTO T VALUES (1, CAST('2024-06-01 10:30:01' AS TIMESTAMP)), " +
            "(2, CAST('2024-06-01 17:30:01' AS TIMESTAMP))")
        spark.sql("ALTER TABLE T DROP PARTITION (p = '2024-06-01 10:30:01')")
        checkAnswer(spark.sql("SELECT a FROM T"), Row(2) :: Nil)
      }
    }
  }

  Seq(
    ("TIMESTAMP(3)", DataTypes.TIMESTAMP(3), "UTC"),
    ("TIMESTAMP_LTZ(3)", DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(3), "America/Los_Angeles"))
    .foreach {
      case (label, tsType, zone) =>
        test(
          s"Paimon Partition Management: extra timestamp digits do not match a $label partition") {
          withTimeZone(zone) {
            withTable("T") {
              val schema = Schema
                .newBuilder()
                .column("id", DataTypes.INT())
                .column("ts", tsType)
                .partitionKeys("ts")
                .build()
              paimonCatalog.createTable(Identifier.create(dbName0, "T"), schema, false)
              spark.sql(
                "INSERT INTO T VALUES (1, TIMESTAMP'2026-01-01 10:00:00.123'), " +
                  "(2, TIMESTAMP'2026-01-02 00:00:00')")
              // A millisecond timestamp column cannot store .123999, so the spec names no partition.
              spark.sql("TRUNCATE TABLE T PARTITION (ts = '2026-01-01 10:00:00.123999')")
              val error = intercept[IllegalArgumentException] {
                spark.sql("TRUNCATE TABLE T PARTITION (TS = '2026-01-01 10:00:00.123000001')")
              }
              assert(error.getMessage.contains("microsecond"))
              checkAnswer(spark.sql("SELECT id FROM T ORDER BY id"), Row(1) :: Row(2) :: Nil)
              spark.sql("TRUNCATE TABLE T PARTITION (ts = '2026-01-01 10:00:00.123000000')")
              checkAnswer(spark.sql("SELECT id FROM T"), Row(2) :: Nil)
            }
          }
        }
    }

  test("Paimon Partition Management: extra timestamp digits do not match a partial DROP PARTITION") {
    withTimeZone("UTC") {
      withTable("T") {
        val schema = Schema
          .newBuilder()
          .column("id", DataTypes.INT())
          .column("ts", DataTypes.TIMESTAMP(3))
          .column("p", DataTypes.STRING())
          .partitionKeys("ts", "p")
          .build()
        paimonCatalog.createTable(Identifier.create(dbName0, "T"), schema, false)
        spark.sql(
          "INSERT INTO T VALUES (1, TIMESTAMP'2026-01-01 10:00:00.123', 'a'), " +
            "(2, TIMESTAMP'2026-01-01 10:00:00.123', 'b'), " +
            "(3, TIMESTAMP'2026-01-02 00:00:00', 'x.123000001')")
        spark.sql("ALTER TABLE T DROP PARTITION (ts = '2026-01-01 10:00:00.123999')")
        checkAnswer(spark.sql("SELECT id FROM T ORDER BY id"), Row(1) :: Row(2) :: Row(3) :: Nil)
        intercept[NoSuchPartitionsException] {
          spark.sql("ALTER TABLE T DROP PARTITION (ts = '2026-01-01 10:00:00.123999', p = 'a')")
        }
        checkAnswer(spark.sql("SELECT id FROM T ORDER BY id"), Row(1) :: Row(2) :: Row(3) :: Nil)
        intercept[IllegalArgumentException] {
          spark.sql("ALTER TABLE T DROP PARTITION (ts = '2026-01-01 10:00:00.123000001')")
        }
        // Only the valid spec matches. The digits in the string column are significant.
        spark.sql(
          "ALTER TABLE T DROP PARTITION (ts = '2026-01-01 10:00:00.123999'), " +
            "PARTITION (ts = '2026-01-02 00:00:00', p = 'x.123000001')")
        checkAnswer(spark.sql("SELECT id FROM T"), Row(1) :: Row(2) :: Nil)
        spark.sql("ALTER TABLE T DROP PARTITION (ts = '2026-01-01 10:00:00.123')")
        checkAnswer(spark.sql("SELECT id FROM T"), Nil)
      }
    }
  }

  Seq(None, Some("__CUSTOM_NULL_PARTITION__")).foreach {
    configuredDefaultName =>
      test(
        s"Paimon Partition Management: address the null partition by NULL " +
          s"(${configuredDefaultName.getOrElse("default")})") {
        withTable("T") {
          val properties = configuredDefaultName
            .map(value => s"TBLPROPERTIES ('partition.default-name' = '$value')")
            .getOrElse("")
          spark.sql(
            s"CREATE TABLE T (a INT, p1 STRING, p2 STRING) PARTITIONED BY (p1, p2) $properties")
          spark.sql("INSERT INTO T VALUES (1, NULL, 'x'), (2, 'b', 'x')")
          val defaultPartitionName =
            CoreOptions.fromMap(loadTable("T").options()).partitionDefaultName()
          val truncate = intercept[IllegalArgumentException] {
            spark.sql(s"TRUNCATE TABLE T PARTITION (p1 = '$defaultPartitionName', p2 = 'x')")
          }
          assert(truncate.getMessage.contains("use p1 = NULL"))
          val drop = intercept[IllegalArgumentException] {
            spark.sql(s"ALTER TABLE T DROP PARTITION (p1 = '$defaultPartitionName')")
          }
          assert(drop.getMessage.contains("use p1 = NULL"))
          checkAnswer(spark.sql("SELECT a FROM T"), Row(1) :: Row(2) :: Nil)

          spark.sql("ALTER TABLE T DROP PARTITION (p1 = NULL)")
          checkAnswer(spark.sql("SELECT a FROM T"), Row(2) :: Nil)
        }
      }
  }

  Seq("BINARY", "STRING").foreach {
    partitionType =>
      test(s"Paimon Partition Management: show the statistics of a blank $partitionType partition") {
        withTable("T") {
          spark.sql(s"CREATE TABLE T (a INT, p $partitionType) PARTITIONED BY (p)")
          spark.sql(s"INSERT INTO T VALUES (1, CAST(' ' AS $partitionType)), (2, NULL), (3, NULL)")
          def information(spec: String): String =
            spark
              .sql(s"SHOW TABLE EXTENDED IN $dbName0 LIKE 'T' PARTITION ($spec)")
              .select("information")
              .collect()
              .head
              .getString(0)
          assert(information("p = ' '").contains("Partition Statistics: 1 rows"))
          assert(information("p = NULL").contains("Partition Statistics: 2 rows"))
        }
      }
  }

  test("Paimon Partition Management: timestamp partition column") {
    spark.sql(s"""
                 |CREATE TABLE T (a INT, dt TIMESTAMP)
                 |PARTITIONED BY (dt)
                 |""".stripMargin)

    spark.sql("INSERT INTO T VALUES (1, CAST('2024-06-01 10:30:01' AS TIMESTAMP))")
    spark.sql("INSERT INTO T VALUES (2, CAST('2024-06-02 15:45:30' AS TIMESTAMP))")

    checkAnswer(
      spark.sql("SHOW PARTITIONS T"),
      Seq(
        Row("dt=2024-06-01 10%3A30%3A01"),
        Row("dt=2024-06-02 15%3A45%3A30")
      )
    )

    checkAnswer(
      spark.sql("SELECT * FROM T ORDER BY dt"),
      spark.sql(
        "SELECT 1 AS a, CAST('2024-06-01 10:30:01' AS TIMESTAMP) AS dt UNION ALL SELECT 2, CAST('2024-06-02 15:45:30' AS TIMESTAMP) ORDER BY dt")
    )
  }

  test("Paimon Partition Management: batch drop partitions") {
    withTable("T_Batch") {
      spark.sql(s"""
                   |CREATE TABLE T_Batch (a INT, dt INT, hh STRING, mm STRING)
                   |using paimon
                   |TBLPROPERTIES ('file.format' = 'avro')
                   |PARTITIONED BY (dt, hh, mm)
                   |""".stripMargin)

      spark.sql(
        "INSERT INTO T_Batch VALUES " +
          "(1, 20240101, '00', '00'), " +
          "(2, 20240101, '00', '01'), " +
          "(3, 20240101, '01', '00'), " +
          "(4, 20240102, '00', '00'), " +
          "(5, 20240102, '00', '01')")
      checkAnswer(
        spark.sql("SHOW PARTITIONS T_Batch"),
        Row("dt=20240101/hh=00/mm=00") ::
          Row("dt=20240101/hh=00/mm=01") ::
          Row("dt=20240101/hh=01/mm=00") ::
          Row("dt=20240102/hh=00/mm=00") ::
          Row("dt=20240102/hh=00/mm=01") :: Nil
      )

      // First, drop all sub-partitions for dt=20240101 by specifying only the first-level partition column dt
      spark.sql("ALTER TABLE T_Batch DROP PARTITION (dt=20240101)")
      checkAnswer(
        spark.sql("SHOW PARTITIONS T_Batch"),
        Row("dt=20240102/hh=00/mm=00") ::
          Row("dt=20240102/hh=00/mm=01") :: Nil
      )

      // Then, drop all sub-partitions under dt=20240102 and hh='00' by specifying the first two partition columns dt and hh
      spark.sql("ALTER TABLE T_Batch DROP PARTITION (dt=20240102, hh='00')")
      checkAnswer(
        spark.sql("SHOW PARTITIONS T_Batch"),
        Nil
      )
    }
  }

  test("Paimon Partition Management: batch drop partitions with mixed full and partial specs") {
    withTable("T_Mixed_Batch") {
      spark.sql(s"""
                   |CREATE TABLE T_Mixed_Batch (a INT, dt INT, hh STRING, mm STRING)
                   |using paimon
                   |TBLPROPERTIES ('file.format' = 'avro')
                   |PARTITIONED BY (dt, hh, mm)
                   |""".stripMargin)

      spark.sql(
        "INSERT INTO T_Mixed_Batch VALUES " +
          "(1, 20240101, '00', '00'), " +
          "(2, 20240101, '00', '01'), " +
          "(3, 20240101, '01', '00'), " +
          "(4, 20240102, '00', '00'), " +
          "(5, 20240102, '00', '01')")

      spark.sql(
        "ALTER TABLE T_Mixed_Batch DROP PARTITION (dt=20240101, hh='00', mm='00'), " +
          "PARTITION (dt=20240102)")

      checkAnswer(
        spark.sql("SELECT COUNT(*) FROM `T_Mixed_Batch$snapshots` WHERE commit_kind = 'OVERWRITE'"),
        Row(1L) :: Nil
      )

      checkAnswer(
        spark.sql("SHOW PARTITIONS T_Mixed_Batch"),
        Row("dt=20240101/hh=00/mm=01") ::
          Row("dt=20240101/hh=01/mm=00") :: Nil
      )
    }
  }
}
