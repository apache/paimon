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
import org.apache.paimon.schema.Schema
import org.apache.paimon.spark.PaimonSparkTestBase
import org.apache.paimon.types.{DataTypes, VectorType}
import org.apache.paimon.utils.ExceptionUtils

import org.apache.spark.sql.{AnalysisException, Row}
import org.apache.spark.sql.catalyst.analysis.NoSuchPartitionsException
import org.apache.spark.sql.types.TimestampType
import org.junit.jupiter.api.Assertions

import java.sql.{Date, Timestamp}
import java.time.LocalDateTime

import scala.collection.JavaConverters._

abstract class DDLTestBase extends PaimonSparkTestBase {

  import testImplicits._

  test("Paimon DDL: create append table with not null") {
    withTable("T") {
      sql("CREATE TABLE T (id INT NOT NULL, name STRING)")

      val e1 = intercept[Exception] {
        sql("""INSERT INTO T VALUES (1, "a"), (2, "b"), (null, "c")""")
      }
      assert(
        ExceptionUtils
          .findThrowableWithMessage(e1, "value appeared in non-nullable field")
          .isPresent,
        ExceptionUtils.stringifyException(e1))

      sql("""INSERT INTO T VALUES (1, "a"), (2, "b"), (3, null)""")
      checkAnswer(
        sql("SELECT * FROM T ORDER BY id"),
        Seq((1, "a"), (2, "b"), (3, null)).toDF()
      )

      val schema = spark.table("T").schema
      Assertions.assertEquals(schema.size, 2)
      Assertions.assertFalse(schema("id").nullable)
      Assertions.assertTrue(schema("name").nullable)
    }
  }
  test("Paimon DDL: create primary-key table with not null") {
    withTable("T") {
      sql("""
            |CREATE TABLE T (id INT, name STRING, pt STRING)
            |TBLPROPERTIES ('primary-key' = 'id,pt')
            |""".stripMargin)

      val e1 = intercept[Exception] {
        sql("""INSERT INTO T VALUES (1, "a", "pt1"), (2, "b", null)""")
      }
      Assertions.assertTrue(e1.getMessage().contains("value appeared in non-nullable field"))

      val e2 = intercept[Exception] {
        sql("""INSERT INTO T VALUES (1, "a", "pt1"), (null, "b", "pt2")""")
      }
      Assertions.assertTrue(e2.getMessage().contains("value appeared in non-nullable field"))

      sql("""INSERT INTO T VALUES (1, "a", "pt1"), (2, "b", "pt1"), (3, null, "pt2")""")
      checkAnswer(
        sql("SELECT * FROM T ORDER BY id"),
        Seq((1, "a", "pt1"), (2, "b", "pt1"), (3, null, "pt2")).toDF()
      )

      val schema = spark.table("T").schema
      Assertions.assertEquals(schema.size, 3)
      Assertions.assertFalse(schema("id").nullable)
      Assertions.assertTrue(schema("name").nullable)
      Assertions.assertFalse(schema("pt").nullable)
    }
  }

  test("Paimon DDL: write nullable expression to non-null column") {
    withTable("T") {
      sql("""
            |CREATE TABLE T (id INT NOT NULL, ts TIMESTAMP NOT NULL)
            |""".stripMargin)

      sql("INSERT INTO T SELECT 1, TO_TIMESTAMP('2024-07-01 16:00:00')")

      checkAnswer(
        sql("SELECT * FROM T ORDER BY id"),
        Row(1, Timestamp.valueOf("2024-07-01 16:00:00")) :: Nil
      )
    }
  }

  test("Paimon DDL: create database with location with filesystem catalog") {
    withTempDir {
      dBLocation =>
        withDatabase("paimon_db") {
          val error = intercept[Exception] {
            spark.sql(s"CREATE DATABASE paimon_db LOCATION '${dBLocation.getCanonicalPath}'")
          }.getMessage
          assert(
            error.contains("Cannot specify location for a database when using fileSystem catalog."))
        }
    }
  }

  test("Paimon DDL: create other table with paimon SparkCatalog") {
    withTable("paimon_tbl1", "paimon_tbl2", "parquet_tbl") {
      spark.sql(s"CREATE TABLE paimon_tbl1 (id int) USING paimon")
      spark.sql(s"CREATE TABLE paimon_tbl2 (id int)")
      val error = intercept[Exception] {
        spark.sql(s"CREATE TABLE parquet_tbl (id int) USING parquet")
      }.getMessage
      assert(error.contains("does not support format table"))
    }
  }

  test("Paimon DDL: create table without using paimon") {
    withTable("paimon_tbl") {
      sql("CREATE TABLE paimon_tbl (id int)")
      assert(!loadTable("paimon_tbl").options().containsKey("provider"))
    }
  }

  test("Paimon DDL: alter table set location is not supported") {
    withTempDir {
      newLocation =>
        withTable("paimon_tbl") {
          sql("CREATE TABLE paimon_tbl (id int)")

          val error = intercept[Exception] {
            sql(s"ALTER TABLE paimon_tbl SET LOCATION '${newLocation.getCanonicalPath}'")
          }.getMessage

          assert(error.contains("ALTER TABLE ... SET LOCATION is not supported for Paimon tables."))
        }
    }
  }

  test("Paimon DDL: create table like with paimon SparkCatalog") {
    assume(gteqSpark3_4)
    withTable("source_tbl", "target_tbl") {
      sql("""
            |CREATE TABLE source_tbl (
            |  id INT,
            |  name STRING COMMENT 'name column',
            |  pt STRING
            |) COMMENT 'source comment'
            |PARTITIONED BY (pt)
            |TBLPROPERTIES (
            |  'primary-key' = 'id,pt',
            |  'bucket' = '5',
            |  'target-file-size' = '128MB'
            |)
            |""".stripMargin)

      sql("""
            |CREATE TABLE target_tbl
            |LIKE source_tbl
            |TBLPROPERTIES ('bucket' = '8')
            |""".stripMargin)

      val source = loadTable("source_tbl")
      val target = loadTable("target_tbl")

      Assertions.assertEquals(spark.table("source_tbl").schema, spark.table("target_tbl").schema)
      Assertions.assertEquals("source comment", target.comment().get())
      Assertions.assertEquals(List("pt"), target.partitionKeys().asScala.toList)
      Assertions.assertEquals(List("id", "pt"), target.primaryKeys().asScala.toList)
      Assertions.assertEquals("8", target.options().get("bucket"))
      Assertions.assertEquals("128MB", target.options().get("target-file-size"))
      Assertions.assertNotEquals(source.location().toString, target.location().toString)
    }
  }

  test("Paimon DDL: create table like from branch with paimon SparkCatalog") {
    assume(gteqSpark3_4)
    withTable("source_tbl", "target_tbl") {
      sql("""
            |CREATE TABLE source_tbl (
            |  id INT,
            |  name STRING COMMENT 'name column',
            |  pt STRING
            |) COMMENT 'source comment'
            |PARTITIONED BY (pt)
            |TBLPROPERTIES (
            |  'primary-key' = 'id,pt',
            |  'bucket' = '5'
            |)
            |""".stripMargin)
      sql("INSERT INTO source_tbl VALUES (1, 'a', 'p1')")

      checkAnswer(
        sql("CALL paimon.sys.create_branch(table => 'test.source_tbl', branch => 'test_branch')"),
        Row(true) :: Nil)
      sql("ALTER TABLE `source_tbl$branch_test_branch` ADD COLUMNS(extra STRING)")

      sql("""
            |CREATE TABLE target_tbl
            |LIKE `source_tbl$branch_test_branch`
            |""".stripMargin)

      val target = loadTable("target_tbl")

      Assertions.assertFalse(spark.table("source_tbl").schema.fieldNames.contains("extra"))
      Assertions.assertTrue(spark.table("target_tbl").schema.fieldNames.contains("extra"))
      Assertions.assertEquals(
        sql("SELECT * FROM `source_tbl$branch_test_branch`").schema,
        spark.table("target_tbl").schema)
      Assertions.assertEquals("source comment", target.comment().get())
      Assertions.assertEquals(List("pt"), target.partitionKeys().asScala.toList)
      Assertions.assertEquals(List("id", "pt"), target.primaryKeys().asScala.toList)
      Assertions.assertEquals("5", target.options().get("bucket"))
    }
  }

  test("Paimon DDL: create table like if not exists with paimon SparkCatalog") {
    assume(gteqSpark3_4)
    withTable("source_tbl", "target_tbl") {
      sql("""
            |CREATE TABLE source_tbl (
            |  id INT,
            |  name STRING,
            |  pt STRING
            |)
            |PARTITIONED BY (pt)
            |TBLPROPERTIES (
            |  'primary-key' = 'id,pt',
            |  'bucket' = '5'
            |)
            |""".stripMargin)

      sql("""
            |CREATE TABLE target_tbl (
            |  id BIGINT,
            |  pt STRING
            |) COMMENT 'target comment'
            |PARTITIONED BY (pt)
            |TBLPROPERTIES (
            |  'primary-key' = 'id,pt',
            |  'bucket' = '3'
            |)
            |""".stripMargin)

      val targetSchema = spark.table("target_tbl").schema
      val targetLocation = loadTable("target_tbl").location().toString

      sql("""
            |CREATE TABLE IF NOT EXISTS target_tbl
            |LIKE source_tbl
            |""".stripMargin)

      val target = loadTable("target_tbl")

      Assertions.assertEquals(targetSchema, spark.table("target_tbl").schema)
      Assertions.assertFalse(spark.table("target_tbl").schema.fieldNames.contains("name"))
      Assertions.assertEquals("target comment", target.comment().get())
      Assertions.assertEquals("3", target.options().get("bucket"))
      Assertions.assertEquals(targetLocation, target.location().toString)
    }
  }

  test("Paimon DDL: create table like stored as is unsupported with paimon SparkCatalog") {
    assume(gteqSpark3_4)
    withTable("source_tbl", "target_tbl") {
      sql("CREATE TABLE source_tbl (id INT)")

      val error = intercept[Exception] {
        sql("""
              |CREATE TABLE target_tbl
              |LIKE source_tbl
              |STORED AS PARQUET
              |""".stripMargin)
      }.getMessage

      Assertions.assertTrue(
        error.contains("CREATE TABLE LIKE ... STORED AS is not supported for SparkCatalog."))
    }
  }

  test("Paimon DDL: REPLACE TABLE replaces in-place and preserves old snapshots") {
    assume(gteqSpark3_4)
    withTable("t") {
      sql("""
            |CREATE TABLE t (id BIGINT, data STRING)
            |USING paimon
            |TBLPROPERTIES ('primary-key' = 'id', 'bucket' = '2')
            |""".stripMargin)
      sql("INSERT INTO t VALUES (1, 'old')")
      val oldLocation = loadTable("t").location().toString
      val oldSnapshotId = loadTable("t").snapshotManager().latestSnapshotId()

      sql("""
            |REPLACE TABLE t (id BIGINT, name STRING)
            |USING paimon
            |TBLPROPERTIES ('primary-key' = 'id', 'bucket' = '4')
            |""".stripMargin)

      val replaced = loadTable("t")
      Assertions.assertEquals(oldLocation, replaced.location().toString)
      Assertions.assertEquals("4", replaced.options().get("bucket"))
      Assertions.assertEquals(Seq("id", "name"), spark.table("t").schema.fieldNames.toSeq)
      checkAnswer(sql("SELECT * FROM t"), Seq.empty[Row])

      checkAnswer(
        sql(s"SELECT id, data FROM t VERSION AS OF $oldSnapshotId"),
        Seq((1L, "old")).toDF())
    }
  }

  test("Paimon DDL: REPLACE TABLE without SELECT fails if table is missing") {
    assume(gteqSpark3_4)
    withTable("missing") {
      val error = intercept[AnalysisException] {
        sql("""
              |REPLACE TABLE missing (id BIGINT, data STRING)
              |USING paimon
              |TBLPROPERTIES ('primary-key' = 'id', 'bucket' = '2')
              |""".stripMargin)
      }.getMessage

      Assertions.assertTrue(
        error.contains("TABLE_OR_VIEW_NOT_FOUND") ||
          error.contains("cannot be found") ||
          error.contains("not found"))
    }
  }

  test("Paimon DDL: REPLACE TABLE rejects table constraints and keeps the old table") {
    assume(gteqSpark4_1)
    withTable("t") {
      sql("CREATE TABLE t (id INT) USING paimon")
      sql("INSERT INTO t VALUES (7)")
      val error = intercept[AnalysisException] {
        sql("CREATE OR REPLACE TABLE t (id INT, CONSTRAINT positive CHECK (id > 0)) USING paimon")
      }
      Assertions.assertEquals("UNSUPPORTED_FEATURE.TABLE_OPERATION", error.getErrorClass)
      checkAnswer(sql("SELECT * FROM t"), Seq(Row(7)))
    }
  }

  test("Paimon DDL: REPLACE TABLE rejects deprecated spark.paimon.branch") {
    withTable("t") {
      sql("CREATE TABLE t (id INT) USING paimon")
      sql("INSERT INTO t VALUES (1), (2)")
      sql("CALL sys.create_branch(table => 'test.t', branch => 'b')")
      sql("INSERT INTO `t$branch_b` VALUES (10)")

      withSQLConf("spark.paimon.branch" -> "b") {
        val error1 = intercept[IllegalArgumentException] {
          sql("REPLACE TABLE t AS SELECT * FROM `t$branch_main`")
        }
        Assertions.assertTrue(error1.getMessage.contains("Cannot 'replaceTable' for branch table"))

        val error2 = intercept[IllegalArgumentException] {
          sql("REPLACE TABLE t USING paimon TBLPROPERTIES ('branch' = 'main') AS SELECT 3 AS id")
        }
        Assertions.assertTrue(error2.getMessage.contains("Cannot 'replaceTable' for branch table"))
      }

      val error3 = intercept[IllegalArgumentException] {
        sql("REPLACE TABLE t USING paimon TBLPROPERTIES ('branch' = 'b') AS SELECT 3 AS id")
      }
      Assertions.assertTrue(error3.getMessage.contains("Cannot 'replaceTable' for branch table"))

      checkAnswer(sql("SELECT * FROM `t$branch_main` ORDER BY id"), Seq(Row(1), Row(2)))
      checkAnswer(sql("SELECT * FROM `t$branch_b` ORDER BY id"), Seq(Row(10)))
    }
  }

  test("Paimon DDL: REPLACE TABLE with invalid schema preserves existing table and snapshots") {
    withTable("src", "t") {
      sql("CREATE TABLE src (id INT) USING paimon")
      sql("INSERT INTO src VALUES (1), (2)")
      sql("CREATE TABLE t (id INT) USING paimon")
      sql("INSERT INTO t VALUES (7), (8)")
      val oldSnapshotId = loadTable("t").snapshotManager().latestSnapshotId()

      val error = intercept[UnsupportedOperationException] {
        sql("REPLACE TABLE t TBLPROPERTIES ('changelog-producer' = 'input') AS SELECT * FROM src")
      }
      Assertions.assertTrue(error.getMessage.contains("changelog-producer"))
      if (gteqSpark3_4) {
        Assertions.assertTrue(spark.catalog.tableExists("t"))
      }
      checkAnswer(sql("SELECT * FROM t ORDER BY id"), Seq(Row(7), Row(8)))
      Assertions.assertEquals(oldSnapshotId, loadTable("t").snapshotManager().latestSnapshotId())

      if (gteqSpark3_4) {
        val collectError = intercept[IllegalArgumentException] {
          sql("""
                |REPLACE TABLE t (id INT, v INT)
                |TBLPROPERTIES (
                |  'primary-key' = 'id',
                |  'bucket' = '1',
                |  'merge-engine' = 'aggregation',
                |  'fields.v.aggregate-function' = 'collect'
                |)
                |""".stripMargin)
        }
        Assertions.assertTrue(
          collectError.getMessage.contains(
            "Data type for collect column must be 'Array' but was 'INT'"))
        Assertions.assertTrue(spark.catalog.tableExists("t"))
        checkAnswer(sql("SELECT * FROM t ORDER BY id"), Seq(Row(7), Row(8)))
        Assertions.assertEquals(oldSnapshotId, loadTable("t").snapshotManager().latestSnapshotId())

        val dropCreateCollectError = intercept[IllegalArgumentException] {
          sql("""
                |REPLACE TABLE t (id INT, v INT, pt STRING)
                |PARTITIONED BY (pt)
                |TBLPROPERTIES (
                |  'primary-key' = 'id,pt',
                |  'bucket' = '1',
                |  'merge-engine' = 'aggregation',
                |  'fields.v.aggregate-function' = 'collect'
                |)
                |""".stripMargin)
        }
        Assertions.assertTrue(
          dropCreateCollectError.getMessage.contains(
            "Data type for collect column must be 'Array' but was 'INT'"))
        Assertions.assertTrue(spark.catalog.tableExists("t"))
        checkAnswer(sql("SELECT * FROM t ORDER BY id"), Seq(Row(7), Row(8)))
        Assertions.assertEquals(oldSnapshotId, loadTable("t").snapshotManager().latestSnapshotId())

        val fallbackBranchError = intercept[IllegalArgumentException] {
          sql("""
                |REPLACE TABLE t (id INT, pt STRING)
                |PARTITIONED BY (pt)
                |TBLPROPERTIES (
                |  'scan.fallback-branch' = 'non_existent_branch'
                |)
                |""".stripMargin)
        }
        Assertions.assertTrue(fallbackBranchError.getMessage.contains(
          "Cannot set 'scan.fallback-branch' = 'non_existent_branch' because the branch 'non_existent_branch' does not exist."))
        Assertions.assertTrue(spark.catalog.tableExists("t"))
        checkAnswer(sql("SELECT * FROM t ORDER BY id"), Seq(Row(7), Row(8)))
        Assertions.assertEquals(oldSnapshotId, loadTable("t").snapshotManager().latestSnapshotId())

        def assertOriginalTableIntact(): Unit = {
          Assertions.assertTrue(spark.catalog.tableExists("t"))
          checkAnswer(sql("SELECT * FROM t ORDER BY id"), Seq(Row(7), Row(8)))
          Assertions.assertEquals(
            oldSnapshotId,
            loadTable("t").snapshotManager().latestSnapshotId())
        }

        val formatTableError = intercept[UnsupportedOperationException] {
          sql("REPLACE TABLE t (id INT) TBLPROPERTIES ('type' = 'format-table')")
        }
        Assertions.assertTrue(formatTableError.getMessage.contains("does not support format table"))
        assertOriginalTableIntact()

        val parquetProviderError = intercept[UnsupportedOperationException] {
          sql("REPLACE TABLE t (id INT) USING parquet")
        }
        Assertions.assertTrue(
          parquetProviderError.getMessage.contains("does not support format table"))
        assertOriginalTableIntact()

        val objectTableError = intercept[UnsupportedOperationException] {
          sql("REPLACE TABLE t (id INT) TBLPROPERTIES ('type' = 'object-table')")
        }
        Assertions.assertTrue(objectTableError.getMessage.contains("does not support object table"))
        assertOriginalTableIntact()

        val lanceTableError = intercept[UnsupportedOperationException] {
          sql("REPLACE TABLE t (id INT) TBLPROPERTIES ('type' = 'lance-table')")
        }
        Assertions.assertTrue(lanceTableError.getMessage.contains("lance-table"))
        assertOriginalTableIntact()

        val materializedError = intercept[UnsupportedOperationException] {
          sql(
            "REPLACE TABLE t (id INT) TBLPROPERTIES ('type' = 'materialized-table', 'changelog-producer' = 'input')")
        }
        Assertions.assertTrue(materializedError.getMessage.contains("changelog-producer"))
        assertOriginalTableIntact()

        if (gteqSpark3_5) {
          val generatedColError = intercept[IllegalArgumentException] {
            sql("""
                  |REPLACE TABLE t (
                  |  id INT,
                  |  event_time TIMESTAMP_NTZ,
                  |  dt DATE GENERATED ALWAYS AS (CAST(event_time AS DATE))
                  |)
                  |PARTITIONED BY (dt)
                  |TBLPROPERTIES ('type' = 'materialized-table')
                  |""".stripMargin)
          }
          Assertions.assertTrue(
            generatedColError.getMessage.contains(
              "Generated columns are only supported for native Paimon tables."))
          assertOriginalTableIntact()
        }

        val partialUpdateStoreError = intercept[IllegalStateException] {
          sql("""
                |REPLACE TABLE t (id INT, v INT, pt STRING)
                |PARTITIONED BY (pt)
                |TBLPROPERTIES (
                |  'primary-key' = 'id,pt',
                |  'bucket' = '1',
                |  'merge-engine' = 'partial-update',
                |  'ignore-delete' = 'true',
                |  'partial-update.remove-record-on-delete' = 'true'
                |)
                |""".stripMargin)
        }
        Assertions.assertTrue(partialUpdateStoreError.getMessage.contains("conflicting behavior"))
        assertOriginalTableIntact()

        // Also cover direct stageReplace fallback (used when catalog.replaceTable throws
        // UnsupportedOperationException).
        val stagingCatalog = spark.sessionState.catalogManager
          .catalog("paimon")
          .asInstanceOf[org.apache.spark.sql.connector.catalog.StagingTableCatalog]
        val stageFormatError = intercept[UnsupportedOperationException] {
          stagingCatalog.stageReplace(
            org.apache.spark.sql.connector.catalog.Identifier.of(Array("test"), "t"),
            new org.apache.spark.sql.types.StructType()
              .add("id", org.apache.spark.sql.types.IntegerType),
            Array.empty[org.apache.spark.sql.connector.expressions.Transform],
            java.util.Collections.singletonMap("type", "format-table")
          )
        }
        Assertions.assertTrue(stageFormatError.getMessage.contains("does not support format table"))
        assertOriginalTableIntact()

        withTable("non_existent_t") {
          val missingError = intercept[AnalysisException] {
            sql("""
                  |REPLACE TABLE non_existent_t (id INT, v INT, pt STRING)
                  |PARTITIONED BY (pt)
                  |TBLPROPERTIES (
                  |  'primary-key' = 'id,pt',
                  |  'bucket' = '1',
                  |  'merge-engine' = 'aggregation',
                  |  'fields.v.aggregate-function' = 'collect'
                  |)
                  |""".stripMargin)
          }.getMessage
          Assertions.assertTrue(
            missingError.contains("TABLE_OR_VIEW_NOT_FOUND") ||
              missingError.contains("cannot be found") ||
              missingError.contains("not found"))
        }
      }
    }
  }

  test("Paimon DDL: REPLACE TABLE uncaches replaced table from CacheManager") {
    withTable("s") {
      sql("CREATE TABLE s (id INT) USING paimon")
      sql("INSERT INTO s VALUES (1)")
      try {
        sql("CACHE TABLE s")
        Assertions.assertFalse(spark.sharedState.cacheManager.isEmpty)

        sql("REPLACE TABLE s AS SELECT 3 AS id")

        checkAnswer(sql("SELECT * FROM s"), Seq(Row(3)))
        Assertions.assertFalse(spark.catalog.isCached("s"))
        Assertions.assertTrue(spark.sharedState.cacheManager.isEmpty)
      } finally {
        sql("UNCACHE TABLE IF EXISTS s")
      }
    }
  }

  test("Paimon DDL: CREATE TABLE fails when table exists") {
    withTable("t") {
      sql("CREATE TABLE t (id BIGINT, data STRING) USING paimon")

      val error = intercept[AnalysisException] {
        sql("CREATE TABLE t (id BIGINT, name STRING) USING paimon")
      }.getMessage

      Assertions.assertTrue(
        error.contains("TABLE_OR_VIEW_ALREADY_EXISTS") || error.contains("already exists"))
    }
  }

  test("Paimon DDL: CREATE OR REPLACE TABLE AS SELECT on partitioned table") {
    assume(gteqSpark3_4)
    withTable("t") {
      withTempView("source") {
        sql("""
              |CREATE TABLE t (id BIGINT, data STRING, pt STRING)
              |USING paimon
              |PARTITIONED BY (pt)
              |TBLPROPERTIES ('primary-key' = 'id,pt', 'bucket' = '2')
              |""".stripMargin)
        sql("INSERT INTO t VALUES (1, 'old', 'p0')")
        val oldLocation = loadTable("t").location().toString
        Seq((2L, "x2", "p1"), (3L, "x3", "p2"))
          .toDF("id", "data", "pt")
          .createOrReplaceTempView("source")

        sql("""
              |CREATE OR REPLACE TABLE t
              |USING paimon
              |PARTITIONED BY (pt)
              |TBLPROPERTIES ('primary-key' = 'id,pt', 'bucket' = '3')
              |AS SELECT * FROM source
              |""".stripMargin)

        val replaced = loadTable("t")
        Assertions.assertEquals(oldLocation, replaced.location().toString)
        Assertions.assertEquals("3", replaced.options().get("bucket"))
        checkAnswer(
          sql("SELECT * FROM t ORDER BY id"),
          Seq((2L, "x2", "p1"), (3L, "x3", "p2")).toDF())
      }
    }
  }

  test("Paimon DDL: self-referencing RTAS on a partitioned table keeps the table") {
    assume(gteqSpark3_4)
    withTable("q") {
      sql("CREATE TABLE q (id INT, dt STRING) USING paimon PARTITIONED BY (dt)")
      sql("INSERT INTO q VALUES (1, 'a'), (2, 'b'), (3, 'c')")

      val location = loadTable("q").location()
      val fileIO = loadTable("q").fileIO()

      val e = intercept[RuntimeException] {
        sql("REPLACE TABLE q AS SELECT * FROM q WHERE dt = 'a'")
      }
      val messages = Iterator
        .iterate(e: Throwable)(_.getCause)
        .takeWhile(_ != null)
        .map(t => String.valueOf(t.getMessage))
        .mkString(" | ")
      Assertions.assertTrue(messages.contains("Cannot replace table"), messages)

      Assertions.assertTrue(sql("SHOW TABLES").collect().exists(_.getString(1) == "q"))
      Assertions.assertTrue(fileIO.exists(location))
      checkAnswer(
        sql("SELECT * FROM q ORDER BY id"),
        Row(1, "a") :: Row(2, "b") :: Row(3, "c") :: Nil)
    }
  }

  test("Paimon DDL: self-referencing RTAS restating partitioning replaces in place") {
    assume(gteqSpark3_4)
    withTable("q") {
      sql("CREATE TABLE q (id INT, dt STRING) USING paimon PARTITIONED BY (dt)")
      sql("INSERT INTO q VALUES (1, 'a'), (2, 'b'), (3, 'c')")

      sql("REPLACE TABLE q PARTITIONED BY (dt) AS SELECT * FROM q WHERE dt = 'a'")

      checkAnswer(sql("SELECT * FROM q"), Row(1, "a") :: Nil)
    }
  }

  test("Paimon DDL: self-referencing RTAS on an unpartitioned table replaces in place") {
    assume(gteqSpark3_4)
    withTable("q2") {
      sql("CREATE TABLE q2 (id INT, dt STRING) USING paimon")
      sql("INSERT INTO q2 VALUES (1, 'a'), (2, 'b'), (3, 'c')")

      sql("REPLACE TABLE q2 AS SELECT * FROM q2 WHERE dt = 'a'")

      checkAnswer(sql("SELECT * FROM q2"), Row(1, "a") :: Nil)
    }
  }

  test("Paimon DDL: CREATE OR REPLACE TABLE AS SELECT supports incompatible schema") {
    assume(gteqSpark3_4)
    withTable("t") {
      withTempView("source") {
        sql("""
              |CREATE TABLE t (id BIGINT, data STRING)
              |USING paimon
              |TBLPROPERTIES ('primary-key' = 'id', 'bucket' = '2')
              |""".stripMargin)
        sql("INSERT INTO t VALUES (1, 'old')")
        val oldLocation = loadTable("t").location().toString
        val oldSnapshotId = loadTable("t").snapshotManager().latestSnapshotId()
        Seq(("2", 20), ("3", 30)).toDF("id", "amount").createOrReplaceTempView("source")

        sql("""
              |CREATE OR REPLACE TABLE t
              |USING paimon
              |TBLPROPERTIES ('bucket' = '-1')
              |AS SELECT * FROM source
              |""".stripMargin)

        val replaced = loadTable("t")
        Assertions.assertEquals(oldLocation, replaced.location().toString)
        Assertions.assertEquals("-1", replaced.options().get("bucket"))
        Assertions.assertEquals(Seq("id", "amount"), spark.table("t").schema.fieldNames.toSeq)
        Assertions.assertEquals("string", spark.table("t").schema("id").dataType.typeName)
        Assertions.assertEquals("integer", spark.table("t").schema("amount").dataType.typeName)
        checkAnswer(sql("SELECT * FROM t ORDER BY id"), Seq(("2", 20), ("3", 30)).toDF())
        checkAnswer(
          sql(s"SELECT id, data FROM t VERSION AS OF $oldSnapshotId"),
          Seq((1L, "old")).toDF())
      }
    }
  }

  test(
    "Paimon DDL: CREATE OR REPLACE TABLE AS SELECT reads latest rows after incompatible nested type replace") {
    assume(gteqSpark3_4)
    withTable("src", "t") {
      sql("""
            |CREATE TABLE src (
            |  id BIGINT,
            |  payload DOUBLE,
            |  name_a STRING,
            |  name_b STRING
            |)
            |USING paimon
            |TBLPROPERTIES ('bucket' = '-1')
            |""".stripMargin)
      sql("""
            |INSERT INTO src VALUES
            |  (1, 1.1D, 'a', 'x'),
            |  (2, 2.2D, 'b', 'y')
            |""".stripMargin)

      sql("""
            |CREATE TABLE t
            |USING paimon
            |TBLPROPERTIES ('bucket' = '-1')
            |AS SELECT * FROM src
            |""".stripMargin)

      sql("""
            |CREATE OR REPLACE TABLE t
            |USING paimon
            |TBLPROPERTIES ('bucket' = '-1')
            |AS
            |SELECT
            |  id,
            |  named_struct(
            |    'items_before', array(name_a),
            |    'items_after', array(name_b)
            |  ) AS payload,
            |  name_a,
            |  name_b
            |FROM src
            |""".stripMargin)

      Assertions.assertEquals("struct", spark.table("t").schema("payload").dataType.typeName)

      checkAnswer(
        sql("""
              |SELECT id, payload.items_before, payload.items_after, name_a, name_b
              |FROM t
              |WHERE name_a = 'a'
              |LIMIT 1
              |""".stripMargin),
        Row(1L, Seq("a"), Seq("x"), "a", "x") :: Nil
      )
    }
  }

  test("Paimon DDL: REPLACE TABLE supports incompatible schema and preserves old snapshots") {
    assume(gteqSpark3_4)
    withTable("t") {
      sql("""
            |CREATE TABLE t (id BIGINT, data STRING)
            |USING paimon
            |TBLPROPERTIES ('primary-key' = 'id', 'bucket' = '2')
            |""".stripMargin)
      sql("INSERT INTO t VALUES (1, 'old')")
      val oldLocation = loadTable("t").location().toString
      val oldSnapshotId = loadTable("t").snapshotManager().latestSnapshotId()

      sql("""
            |REPLACE TABLE t (id STRING, amount INT)
            |USING paimon
            |TBLPROPERTIES ('bucket' = '-1')
            |""".stripMargin)

      val replaced = loadTable("t")
      Assertions.assertEquals(oldLocation, replaced.location().toString)
      Assertions.assertEquals("-1", replaced.options().get("bucket"))
      Assertions.assertEquals(Seq("id", "amount"), spark.table("t").schema.fieldNames.toSeq)
      Assertions.assertEquals("string", spark.table("t").schema("id").dataType.typeName)
      Assertions.assertEquals("integer", spark.table("t").schema("amount").dataType.typeName)
      checkAnswer(sql("SELECT * FROM t"), Seq.empty[Row])
      checkAnswer(
        sql(s"SELECT id, data FROM t VERSION AS OF $oldSnapshotId"),
        Seq((1L, "old")).toDF())
    }
  }

  test("Paimon DDL: REPLACE TABLE AS SELECT from same table preserves data") {
    assume(gteqSpark3_4)
    withTable("t") {
      sql("""
            |CREATE TABLE t (id INT, data STRING)
            |USING paimon
            |TBLPROPERTIES ('bucket' = '-1')
            |""".stripMargin)
      sql("INSERT INTO t VALUES (1, 'a'), (2, 'b')")

      // Self-referencing RTAS: should read old data, not the truncated data
      sql("CREATE OR REPLACE TABLE t TBLPROPERTIES ('bucket' = '-1') AS SELECT * FROM t")
      checkAnswer(sql("SELECT * FROM t ORDER BY id"), Row(1, "a") :: Row(2, "b") :: Nil)
    }
  }

  test("Paimon DDL: REPLACE TABLE AS SELECT with time travel reads specified snapshot") {
    assume(gteqSpark3_4)
    withTable("t") {
      sql("""
            |CREATE TABLE t (id INT, data STRING)
            |USING paimon
            |TBLPROPERTIES ('bucket' = '-1')
            |""".stripMargin)
      sql("INSERT INTO t VALUES (1, 'v1')")
      val snapshotId1 = loadTable("t").snapshotManager().latestSnapshotId()
      sql("INSERT INTO t VALUES (2, 'v2')")

      // RTAS with VERSION AS OF should read the specified snapshot, not the latest
      sql(
        s"CREATE OR REPLACE TABLE t TBLPROPERTIES ('bucket' = '-1') AS SELECT * FROM t VERSION AS OF $snapshotId1")
      checkAnswer(sql("SELECT * FROM t ORDER BY id"), Row(1, "v1") :: Nil)
    }
  }

  fileFormats.foreach {
    format =>
      test(s"Paimon DDL: create table with char/varchar/string, file.format: $format") {
        withTable("paimon_tbl") {
          spark.sql(
            s"""
               |CREATE TABLE paimon_tbl (id int, col_s1 char(9), col_s2 varchar(10), col_s3 string)
               |USING PAIMON
               |TBLPROPERTIES ('file.format' = '$format')
               |""".stripMargin)

          spark.sql(s"""
                       |insert into paimon_tbl values
                       |(1, 'Wednesday', 'Wednesday', 'Wednesday'),
                       |(2, 'Friday', 'Friday', 'Friday')
                       |""".stripMargin)

          // check description
          checkAnswer(
            spark
              .sql(s"DESC paimon_tbl")
              .select("col_name", "data_type")
              .where("col_name LIKE 'col_%'")
              .orderBy("col_name"),
            Row("col_s1", "char(9)") :: Row("col_s2", "varchar(10)") :: Row(
              "col_s3",
              "string") :: Nil
          )

          // check select
          if (format == "orc" && !gteqSpark3_4) {
            // Orc reader will right trim the char type, e.g. "Friday   " => "Friday" (see orc's `CharTreeReader`)
            // and Spark has a conf `spark.sql.readSideCharPadding` to auto padding char only since 3.4 (default true)
            // So when using orc with Spark3.4-, here will return "Friday"
            checkAnswer(
              spark.sql(s"select col_s1 from paimon_tbl where id = 2"),
              Row("Friday") :: Nil
            )
            // Spark will auto create the filter like Filter(isnotnull(col_s1#124) AND (col_s1#124 = Friday   ))
            // for char type, so here will not return any rows
            checkAnswer(
              spark.sql(s"select col_s1 from paimon_tbl where col_s1 = 'Friday'"),
              Nil
            )
          } else {
            checkAnswer(
              spark.sql(s"select col_s1 from paimon_tbl where id = 2"),
              Row("Friday   ") :: Nil
            )
            checkAnswer(
              spark.sql(s"select col_s1 from paimon_tbl where col_s1 = 'Friday'"),
              Row("Friday   ") :: Nil
            )
          }
          checkAnswer(
            spark.sql(s"select col_s2 from paimon_tbl where col_s2 = 'Friday'"),
            Row("Friday") :: Nil
          )
          checkAnswer(
            spark.sql(s"select col_s3 from paimon_tbl where col_s3 = 'Friday'"),
            Row("Friday") :: Nil
          )
        }
      }
  }

  test("Paimon DDL: write with char") {
    withTable("paimon_tbl") {
      spark.sql(s"""
                   |CREATE TABLE paimon_tbl (id int, c char(6))
                   |USING PAIMON
                   |""".stripMargin)

      withSparkSQLConf("spark.sql.legacy.charVarcharAsString" -> "true") {
        sql("INSERT INTO paimon_tbl VALUES (1, 'ab')")
      }

      withSparkSQLConf("spark.sql.legacy.charVarcharAsString" -> "false") {
        sql("INSERT INTO paimon_tbl VALUES (2, 'ab')")
      }

      if (gteqSpark3_4) {
        withSparkSQLConf("spark.sql.readSideCharPadding" -> "true") {
          checkAnswer(
            spark.sql("SELECT c FROM paimon_tbl ORDER BY id"),
            Row("ab    ") :: Row("ab    ") :: Nil)
        }
        withSparkSQLConf("spark.sql.readSideCharPadding" -> "false") {
          checkAnswer(
            spark.sql("SELECT c FROM paimon_tbl ORDER BY id"),
            Row("ab") :: Row("ab    ") :: Nil)
        }
      } else {
        checkAnswer(
          spark.sql("SELECT c FROM paimon_tbl ORDER BY id"),
          Row("ab") :: Row("ab    ") :: Nil)
      }
    }
  }

  test("Paimon DDL: create table with timestamp/timestamp_ntz") {
    Seq("orc", "parquet", "avro").foreach {
      format =>
        Seq(true, false).foreach {
          datetimeJava8APIEnabled =>
            withSparkSQLConf(
              "spark.sql.datetime.java8API.enabled" -> datetimeJava8APIEnabled.toString) {
              withTimeZone("Asia/Shanghai") {
                withTable("paimon_tbl") {
                  // Spark support create table with timestamp_ntz since 3.4
                  if (gteqSpark3_4) {
                    sql(s"""
                           |CREATE TABLE paimon_tbl (id int, binary BINARY, ts timestamp, ts_ntz timestamp_ntz)
                           |USING paimon
                           |TBLPROPERTIES ('file.format'='$format')
                           |""".stripMargin)

                    sql(s"INSERT INTO paimon_tbl VALUES (1, binary('b'), timestamp'2024-01-01 00:00:00', timestamp_ntz'2024-01-01 00:00:00')")
                    checkAnswer(
                      sql(s"SELECT ts, ts_ntz FROM paimon_tbl"),
                      Row(
                        if (datetimeJava8APIEnabled)
                          Timestamp.valueOf("2024-01-01 00:00:00").toInstant
                        else Timestamp.valueOf("2024-01-01 00:00:00"),
                        LocalDateTime.parse("2024-01-01T00:00:00")
                      )
                    )

                    // change time zone to UTC
                    withTimeZone("UTC") {
                      // todo: fix with orc
                      if (format != "orc")
                        checkAnswer(
                          sql(s"SELECT ts, ts_ntz FROM paimon_tbl"),
                          Row(
                            if (datetimeJava8APIEnabled)
                              Timestamp.valueOf("2023-12-31 16:00:00").toInstant
                            else Timestamp.valueOf("2023-12-31 16:00:00"),
                            LocalDateTime.parse("2024-01-01T00:00:00")
                          )
                        )
                    }
                  } else {
                    sql(s"""
                           |CREATE TABLE paimon_tbl (id int, binary BINARY, ts timestamp)
                           |USING paimon
                           |TBLPROPERTIES ('file.format'='$format')
                           |""".stripMargin)

                    sql(s"INSERT INTO paimon_tbl VALUES (1, binary('b'), timestamp'2024-01-01 00:00:00')")
                    checkAnswer(
                      sql(s"SELECT ts FROM paimon_tbl"),
                      Row(
                        if (datetimeJava8APIEnabled)
                          Timestamp.valueOf("2024-01-01 00:00:00").toInstant
                        else Timestamp.valueOf("2024-01-01 00:00:00"))
                    )

                    // For Spark 3.3 and below, time zone conversion is not supported,
                    // see TypeUtils.treatPaimonTimestampTypeAsSparkTimestampType
                    withTimeZone("UTC") {
                      // todo: fix with orc
                      if (format != "orc") {
                        checkAnswer(
                          sql(s"SELECT ts FROM paimon_tbl"),
                          Row(
                            if (datetimeJava8APIEnabled)
                              Timestamp.valueOf("2024-01-01 00:00:00").toInstant
                            else Timestamp.valueOf("2024-01-01 00:00:00"))
                        )
                      }
                    }
                  }
                }
              }
            }
        }
    }
  }

  test("Paimon DDL: legacy timestamp mapping") {
    assume(gteqSpark3_4)

    Seq("orc", "parquet").foreach {
      format =>
        withSparkSQLConf("spark.paimon.legacy-timestamp-mapping.enabled" -> "true") {
          withTimeZone("Asia/Shanghai") {
            withTable("paimon_tbl") {
              sql(s"""
                     |CREATE TABLE paimon_tbl (reported_time timestamp)
                     |USING paimon
                     |TBLPROPERTIES ('file.format'='$format')
                     |""".stripMargin)

              sql("INSERT INTO paimon_tbl VALUES (timestamp'2026-06-30 23:47:51')")

              Assertions.assertEquals(
                TimestampType,
                spark.table("paimon_tbl").schema("reported_time").dataType)
              checkAnswer(
                sql("""
                      |SELECT from_unixtime(
                      |  unix_timestamp(reported_time) + 24 * 3600,
                      |  'yyyy-MM-dd HH:mm:ss'
                      |) FROM paimon_tbl
                      |""".stripMargin),
                Row("2026-07-01 23:47:51") :: Nil
              )
            }
          }
        }
    }
  }

  test("Paimon DDL: create table with timestamp/timestamp_ntz using table API") {
    val identifier = Identifier.create("test", "paimon_tbl")
    try {
      withTimeZone("Asia/Shanghai") {
        val schema = Schema.newBuilder
          .column("ts", DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE())
          .column("ts_ntz", DataTypes.TIMESTAMP())
          .build
        paimonCatalog.createTable(identifier, schema, false)
        sql(
          s"INSERT INTO paimon_tbl VALUES (timestamp'2024-01-01 00:00:00', timestamp_ntz'2024-01-01 00:00:00')")

        // read by spark
        checkAnswer(
          sql(s"SELECT ts, ts_ntz FROM paimon_tbl"),
          Row(
            Timestamp.valueOf("2024-01-01 00:00:00"),
            if (gteqSpark3_4) LocalDateTime.parse("2024-01-01T00:00:00")
            else Timestamp.valueOf("2024-01-01 00:00:00")
          )
        )

        // read by table api
        // Due to previous design, read timestamp ltz type with spark 3.3 and below will cause problems,
        // skip testing it
        if (gteqSpark3_4) {
          val table = paimonCatalog.getTable(identifier)
          val builder = table.newReadBuilder.withProjection(Array[Int](0, 1))
          val splits = builder.newScan().plan().splits()
          builder.newRead
            .createReader(splits)
            .forEachRemaining(
              r => {
                Assertions.assertEquals(
                  Timestamp.valueOf("2023-12-31 16:00:00"),
                  r.getTimestamp(0, 6).toSQLTimestamp)
                Assertions.assertEquals(
                  Timestamp.valueOf("2024-01-01 00:00:00").toLocalDateTime,
                  r.getTimestamp(1, 6).toLocalDateTime)
              })
        }

        // change time zone to UTC
        withTimeZone("UTC") {
          // read by spark
          checkAnswer(
            sql(s"SELECT ts, ts_ntz FROM paimon_tbl"),
            Row(
              // For Spark 3.3 and below, time zone conversion is not supported,
              // see TypeUtils.treatPaimonTimestampTypeAsSparkTimestampType
              if (gteqSpark3_4) Timestamp.valueOf("2023-12-31 16:00:00")
              else Timestamp.valueOf("2024-01-01 00:00:00"),
              if (gteqSpark3_4) LocalDateTime.parse("2024-01-01T00:00:00")
              else Timestamp.valueOf("2024-01-01 00:00:00")
            )
          )

          // read by table api
          // Due to previous design, read timestamp ltz type with spark 3.3 and below will cause problems,
          // skip testing it
          if (gteqSpark3_4) {
            val table = paimonCatalog.getTable(identifier)
            val builder = table.newReadBuilder.withProjection(Array[Int](0, 1))
            val splits = builder.newScan().plan().splits()
            builder.newRead
              .createReader(splits)
              .forEachRemaining(
                r => {
                  Assertions.assertEquals(
                    Timestamp.valueOf("2023-12-31 16:00:00"),
                    r.getTimestamp(0, 6).toSQLTimestamp)
                  Assertions.assertEquals(
                    Timestamp.valueOf("2024-01-01 00:00:00").toLocalDateTime,
                    r.getTimestamp(1, 6).toLocalDateTime)
                })
          }
        }
      }
    } finally {
      paimonCatalog.dropTable(identifier, true)
    }
  }

  test("Paimon DDL: write a timestamp from before the zone left local mean time") {
    // Spark hands out a java.sql.Timestamp built through the hybrid calendar and the legacy
    // time zone rules. Recovering the instant with java.time rules instead shifts any value
    // the two disagree on: Asia/Shanghai ran on +08:05:43 until 1901 and Europe/Paris on
    // +00:09:21 until 1911, so such a timestamp used to be stored minutes away from the value
    // that was written, and then neither matched an equality filter nor stayed out of the
    // rows a greater-than filter returns.
    // Only the java.sql.Timestamp hand-off is affected, so pin the flag that selects it rather
    // than relying on its default. The spark-sql CLI turns it on at startup (SPARK-31893), which
    // is why the shift never shows up there.
    withSparkSQLConf("spark.sql.datetime.java8API.enabled" -> "false") {
      Seq("Asia/Shanghai", "Europe/Paris", "UTC").foreach {
        zone =>
          withTimeZone(zone) {
            withTable("paimon_tbl") {
              sql("CREATE TABLE paimon_tbl (id INT, ts TIMESTAMP) USING paimon")
              sql("INSERT INTO paimon_tbl VALUES (1, timestamp'1900-01-01 00:00:00')")
              sql("INSERT INTO paimon_tbl VALUES (2, timestamp'1970-01-01 00:00:00')")

              checkAnswer(
                sql("SELECT id, cast(ts as string) FROM paimon_tbl ORDER BY id"),
                Row(1, "1900-01-01 00:00:00") :: Row(2, "1970-01-01 00:00:00") :: Nil)

              checkAnswer(
                sql("SELECT id FROM paimon_tbl WHERE ts = timestamp'1900-01-01 00:00:00'"),
                Row(1) :: Nil)

              checkAnswer(
                sql("SELECT id FROM paimon_tbl WHERE ts > timestamp'1900-01-01 00:00:00'"),
                Row(2) :: Nil)
            }
          }
      }
    }
  }

  test("Paimon DDL: write a date from before the Gregorian cutover") {
    Seq(true, false).foreach {
      datetimeJava8APIEnabled =>
        withSparkSQLConf("spark.sql.datetime.java8API.enabled" -> datetimeJava8APIEnabled.toString) {
          withTable("paimon_tbl") {
            sql("CREATE TABLE paimon_tbl (id INT, dt DATE) USING paimon")
            sql("INSERT INTO paimon_tbl VALUES (1, date'1000-01-01')")
            sql("INSERT INTO paimon_tbl VALUES (2, date'1582-10-04')")
            sql("INSERT INTO paimon_tbl VALUES (3, date'1582-10-15')")
            sql("INSERT INTO paimon_tbl VALUES (4, date'1970-01-01')")

            checkAnswer(
              sql("SELECT id, cast(dt as string) FROM paimon_tbl ORDER BY id"),
              Row(1, "1000-01-01") :: Row(2, "1582-10-04") :: Row(3, "1582-10-15") ::
                Row(4, "1970-01-01") :: Nil
            )

            checkAnswer(sql("SELECT id FROM paimon_tbl WHERE dt = date'1582-10-04'"), Row(2) :: Nil)

            checkAnswer(
              sql("SELECT id FROM paimon_tbl WHERE dt < date'1582-10-15' ORDER BY id"),
              Row(1) :: Row(2) :: Nil)
          }
        }
    }
  }

  test("Paimon DDL: select table with timestamp and timestamp_ntz with filter") {
    Seq(true, false).foreach {
      datetimeJava8APIEnabled =>
        withSparkSQLConf("spark.sql.datetime.java8API.enabled" -> datetimeJava8APIEnabled.toString) {
          withTable("paimon_tbl") {
            // Spark support create table with timestamp_ntz since 3.4
            if (gteqSpark3_4) {
              sql(s"""
                     |CREATE TABLE paimon_tbl (ts timestamp, ts_ntz timestamp_ntz)
                     |USING paimon
                     |""".stripMargin)
              sql(
                s"INSERT INTO paimon_tbl VALUES (timestamp'2024-01-01 00:00:00', timestamp_ntz'2024-01-01 00:00:00')")
              sql(
                s"INSERT INTO paimon_tbl VALUES (timestamp'2024-01-02 00:00:00', timestamp_ntz'2024-01-02 00:00:00')")
              sql(
                s"INSERT INTO paimon_tbl VALUES (timestamp'2024-01-03 00:00:00', timestamp_ntz'2024-01-03 00:00:00')")

              checkAnswer(
                sql(s"SELECT * FROM paimon_tbl where ts_ntz = timestamp_ntz'2024-01-01 00:00:00'"),
                Row(
                  if (datetimeJava8APIEnabled)
                    Timestamp.valueOf("2024-01-01 00:00:00").toInstant
                  else Timestamp.valueOf("2024-01-01 00:00:00"),
                  LocalDateTime.parse("2024-01-01T00:00:00")
                )
              )

              checkAnswer(
                sql(s"SELECT * FROM paimon_tbl where ts > timestamp'2024-01-02 00:00:00'"),
                Row(
                  if (datetimeJava8APIEnabled)
                    Timestamp.valueOf("2024-01-03 00:00:00").toInstant
                  else Timestamp.valueOf("2024-01-03 00:00:00"),
                  LocalDateTime.parse("2024-01-03T00:00:00")
                )
              )
            } else {
              sql(s"""
                     |CREATE TABLE paimon_tbl (ts timestamp)
                     |USING paimon
                     |""".stripMargin)
              sql(s"INSERT INTO paimon_tbl VALUES (timestamp'2024-01-01 00:00:00')")
              sql(s"INSERT INTO paimon_tbl VALUES (timestamp'2024-01-02 00:00:00')")
              sql(s"INSERT INTO paimon_tbl VALUES (timestamp'2024-01-03 00:00:00')")

              checkAnswer(
                sql(s"SELECT * FROM paimon_tbl where ts = timestamp'2024-01-01 00:00:00'"),
                Row(
                  if (datetimeJava8APIEnabled)
                    Timestamp.valueOf("2024-01-01 00:00:00").toInstant
                  else Timestamp.valueOf("2024-01-01 00:00:00"))
              )
            }
          }
        }
    }
  }

  test("Paimon DDL: create table with unsupported partitioned by") {
    val error = intercept[RuntimeException] {
      sql(s"""
             |CREATE TABLE T (id STRING, name STRING, pt STRING)
             |PARTITIONED BY (substr(pt, 1, 2))
             |""".stripMargin)
    }.getMessage
    assert(error.contains("Unsupported partition transform"))
  }

  test("Paimon DDL: create table with vector-field") {
    withTable("T") {
      sql("""
            |CREATE TABLE T (id BIGINT, embed ARRAY<FLOAT> NOT NULL)
            |TBLPROPERTIES (
            |  'vector-field' = 'embed',
            |  'field.embed.vector-dim' = '3',
            |  'row-tracking.enabled' = 'true',
            |  'data-evolution.enabled' = 'true')
            |""".stripMargin)

      val rowType = loadTable("T").rowType()
      val embedType = rowType.getTypeAt(rowType.getFieldIndex("embed"))
      assert(embedType.isInstanceOf[VectorType])
      val vectorType = embedType.asInstanceOf[VectorType]
      assert(vectorType.getLength == 3)
      assert(vectorType.getElementType == DataTypes.FLOAT())
      // NOT NULL declared on the Spark column must survive the conversion.
      assert(!vectorType.isNullable)
    }
  }

  test("Paimon DDL: create table with invalid vector-field") {
    def createVectorTable(column: String, options: String): Unit = {
      sql(s"""
             |CREATE TABLE T (id BIGINT, $column)
             |TBLPROPERTIES (
             |  'vector-field' = 'embed',
             |  'row-tracking.enabled' = 'true',
             |  'data-evolution.enabled' = 'true'
             |  $options)
             |""".stripMargin)
    }

    // A vector column must be declared as an array.
    withTable("T") {
      val error = intercept[Exception] {
        createVectorTable("embed FLOAT", ", 'field.embed.vector-dim' = '3'")
      }
      assert(
        error.getMessage.contains("The type of vector field 'embed' must be array, but is float"))
    }

    // The dimension option is required, and the message must name the real option key.
    withTable("T") {
      val error = intercept[Exception] {
        createVectorTable("embed ARRAY<FLOAT>", "")
      }
      assert(
        error.getMessage.contains(
          "When setting 'vector-field', you must also set 'field.embed.vector-dim'."))
    }

    // An empty or non-integer dimension must fail with a readable message.
    withTable("T") {
      val error = intercept[Exception] {
        createVectorTable("embed ARRAY<FLOAT>", ", 'field.embed.vector-dim' = '  '")
      }
      assert(
        error.getMessage.contains(
          "Expected an integer for 'field.embed.vector-dim', but got empty value."))
    }
    withTable("T") {
      val error = intercept[Exception] {
        createVectorTable("embed ARRAY<FLOAT>", ", 'field.embed.vector-dim' = 'abc'")
      }
      assert(
        error.getMessage.contains(
          "Expected an integer for 'field.embed.vector-dim', but got: abc."))
    }
  }

  test("Fix partition column generate wrong partition spec") {
    Seq(true, false).foreach {
      legacyPartName =>
        withTable("p_t") {
          spark.sql(s"""
                       |CREATE TABLE p_t (
                       |    id BIGINT,
                       |    c1 STRING
                       |) using paimon
                       |PARTITIONED BY (day binary)
                       |tblproperties('partition.legacy-name'='$legacyPartName');
                       |""".stripMargin)

          spark.sql("insert into table p_t values(1, 'a', cast('2021' as binary))")
          checkAnswer(spark.sql("SELECT * FROM p_t"), Row(1, "a", "2021".getBytes))
          val path = spark.sql("SELECT __paimon_file_path FROM p_t").collect()
          assert(path.length == 1)
          assert(path.head.getString(0).contains("/day=2021/"))
        }

        withTable("p_t") {
          spark.sql(s"""
                       |CREATE TABLE p_t (
                       |    id BIGINT,
                       |    c1 STRING
                       |) using paimon
                       |PARTITIONED BY (day date)
                       |tblproperties('partition.legacy-name'='$legacyPartName');
                       |""".stripMargin)

          spark.sql("insert into table p_t values(1, 'a', cast('2021-01-01' as date))")
          checkAnswer(spark.sql("SELECT * FROM p_t"), Row(1, "a", Date.valueOf("2021-01-01")))

          val path = spark.sql("SELECT __paimon_file_path FROM p_t").collect()
          assert(path.length == 1)
          if (legacyPartName) {
            assert(path.head.getString(0).contains("/day=18628/"))
          } else {
            assert(path.head.getString(0).contains("/day=2021-01-01/"))
          }
        }
    }
  }

  test("Paimon DDL: create and drop external / managed table") {
    withTempDir {
      tbLocation =>
        withTable("external_tbl", "managed_tbl") {
          // create external table
          val error = intercept[UnsupportedOperationException] {
            sql(
              s"CREATE TABLE external_tbl (id INT) USING paimon LOCATION '${tbLocation.getCanonicalPath}'")
          }.getMessage
          assert(error.contains("not support"))

          // create managed table
          sql("CREATE TABLE managed_tbl (id INT) USING paimon")
          val table = loadTable("managed_tbl")
          val fileIO = table.fileIO()
          val tableLocation = table.location()

          // drop managed table
          sql("DROP TABLE managed_tbl")
          assert(!fileIO.exists(tableLocation))
        }
    }
  }

  test("Paimon DDL: rename table with catalog name") {
    sql("USE default")
    withTable("t1", "t2") {
      sql("CREATE TABLE t1 (id INT) USING paimon")
      sql("INSERT INTO t1 VALUES 1")
      sql("ALTER TABLE paimon.default.t1 RENAME TO paimon.default.t2")
      checkAnswer(sql("SELECT * FROM t2"), Row(1))

      assert(intercept[Exception] {
        sql("ALTER TABLE paimon.default.t2 RENAME TO spark_catalog.default.t2")
      }.getMessage.contains("Only supports operations within the same catalog"))
    }
  }

  test("Paimon DDL: create unsupported table") {
    assert(intercept[Exception] {
      sql("CREATE TABLE t (id INT) USING paimon1")
    }.getMessage.contains("Provider 'paimon1' is not supported"))
  }

  test("Paimon DDL: Drop Partition by partial spec") {
    withTable("tbl") {
      spark.sql(
        s"CREATE TABLE tbl (id int, data string) USING paimon " +
          s"PARTITIONED BY (dt string, hour string, event string) ")
      spark.sql(s"INSERT INTO tbl VALUES (1, 'a', '2023-01-01', '00', 'event1')")
      spark.sql(s"INSERT INTO tbl VALUES (1, 'a', '2023-01-02', '00', 'event1')")
      spark.sql(s"INSERT INTO tbl VALUES (1, 'a', '2023-01-02', '00', 'event2')")
      spark.sql(s"INSERT INTO tbl VALUES (1, 'a', '2023-01-02', '00', 'event3')")
      spark.sql(s"INSERT INTO tbl VALUES (1, 'a', '2023-01-02', '02', 'event1')")
      spark.sql(s"INSERT INTO tbl VALUES (1, 'a', '2023-01-02', '02', 'event2')")
      spark.sql(s"INSERT INTO tbl VALUES (1, 'a', '2023-01-02', '03', 'event1')")
      spark.sql(s"INSERT INTO tbl VALUES (1, 'a', '2023-01-03', '00', 'event1')")
      val query = () => spark.sql("SELECT * FROM tbl")
      assert(query().count() == 8)
      // drop full parts level
      spark.sql("ALTER TABLE tbl DROP PARTITION (dt='2023-01-01', hour='00', event='event1')")
      assert(query().count() == 7)
      // drop first + second level
      spark.sql("ALTER TABLE tbl DROP PARTITION (dt='2023-01-02', hour='00')")
      assert(query().count() == 4)
      // drop first level
      spark.sql("ALTER TABLE tbl DROP PARTITION (dt='2023-01-02')")
      assert(query().count() == 1)
      // no effected drop
      spark.sql("ALTER TABLE tbl DROP PARTITION (dt='2023-01-01')")
      assert(query().count() == 1)
      assertThrows[AnalysisException] {
        spark.sql("ALTER TABLE tbl DROP PARTITION (hour='00', event='event1')")
      }
      assertThrows[NoSuchPartitionsException] {
        spark.sql("ALTER TABLE tbl DROP PARTITION (dt='2023-01-01', hour='00', event='event1')")
      }
    }
  }
}
