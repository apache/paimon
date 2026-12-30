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
import org.apache.paimon.spark.{PaimonSparkTestBase, SparkCatalog}
import org.apache.paimon.types.{DataTypes, VectorType}
import org.apache.paimon.utils.ExceptionUtils

import org.apache.spark.sql.{AnalysisException, Row}
import org.apache.spark.sql.catalyst.analysis.NoSuchPartitionsException
import org.apache.spark.sql.catalyst.plans.logical.{CTERelationDef, CTERelationRef}
import org.apache.spark.sql.types.TimestampType
import org.junit.jupiter.api.Assertions

import java.nio.file.Files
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
    withTable("q") {
      sql("CREATE TABLE q (id INT, dt STRING) USING paimon PARTITIONED BY (dt)")
      sql("INSERT INTO q VALUES (1, 'a'), (2, 'b'), (3, 'c')")

      val location = loadTable("q").location()
      val fileIO = loadTable("q").fileIO()

      assertCannotReplace("REPLACE TABLE q AS SELECT * FROM q WHERE dt = 'a'", nonAtomicReplace)

      Assertions.assertTrue(sql("SHOW TABLES").collect().exists(_.getString(1) == "q"))
      Assertions.assertTrue(fileIO.exists(location))
      checkAnswer(
        sql("SELECT * FROM q ORDER BY id"),
        Row(1, "a") :: Row(2, "b") :: Row(3, "c") :: Nil)
    }
  }

  test("Paimon DDL: RTAS reading the table in a subquery reads the old rows") {
    withTable("t", "src") {
      sql("CREATE TABLE src (id INT, dt STRING) USING paimon")
      sql("INSERT INTO src VALUES (1, 'a'), (2, 'b'), (3, 'c')")
      sql("CREATE TABLE t (id INT, dt STRING) USING paimon")
      sql("INSERT INTO t VALUES (1, 'x'), (2, 'y')")

      sql(
        "CREATE OR REPLACE TABLE t TBLPROPERTIES ('k' = 'v') " +
          "AS SELECT * FROM src WHERE id IN (SELECT id FROM t)")

      checkAnswer(sql("SELECT * FROM t ORDER BY id"), Row(1, "a") :: Row(2, "b") :: Nil)
      val options = loadTable("t").options()
      Assertions.assertEquals("v", options.get("k"))
      Assertions.assertTrue(options.asScala.keys.forall(!_.contains(marker)), options.toString)

      sql("CREATE OR REPLACE TABLE t AS SELECT * FROM src WHERE id <= (SELECT max(id) FROM t)")

      checkAnswer(sql("SELECT * FROM t ORDER BY id"), Row(1, "a") :: Row(2, "b") :: Nil)
    }
  }

  test("Paimon DDL: non-atomic RTAS reading the table in a subquery keeps the table") {
    withTable("q", "src") {
      sql("CREATE TABLE src (id INT, dt STRING) USING paimon")
      sql("INSERT INTO src VALUES (1, 'a'), (2, 'b'), (3, 'c')")
      sql("CREATE TABLE q (id INT, dt STRING) USING paimon PARTITIONED BY (dt)")
      sql("INSERT INTO q VALUES (1, 'x'), (2, 'y')")

      assertCannotReplace(
        "REPLACE TABLE q AS SELECT * FROM src WHERE id IN (SELECT id FROM q)",
        nonAtomicReplace)
      // Spark 3.2 and 3.3 rewrite IN into a join, but keep a scalar subquery.
      assertCannotReplace(
        "REPLACE TABLE q AS SELECT * FROM src WHERE id > (SELECT max(id) FROM q)",
        nonAtomicReplace)

      checkAnswer(sql("SELECT * FROM q ORDER BY id"), Row(1, "x") :: Row(2, "y") :: Nil)
    }
  }

  // The catalog rejects switching to this strategy in place and falls back to drop-and-create.
  private def entropyTemplateProperties(dir: java.io.File): String =
    s"""TBLPROPERTIES (
       |  'data-file.external-paths.strategy' = 'entropy-inject-template',
       |  'data-file.external-paths' = 'file://${dir.getCanonicalPath}/{hash}/t')""".stripMargin

  Seq("REPLACE", "CREATE OR REPLACE").foreach {
    verb =>
      test(s"Paimon DDL: self-referencing $verb the catalog cannot do in place keeps the table") {
        withTempDir {
          dir =>
            withTable("t") {
              sql("CREATE TABLE t (id INT) USING paimon")
              sql("INSERT INTO t VALUES (7), (8)")

              assertCannotReplace(
                s"$verb TABLE t USING paimon ${entropyTemplateProperties(dir)} AS SELECT * FROM t",
                catalogRejected,
                "Switching to or from entropy-inject-template")

              checkAnswer(sql("SELECT * FROM t ORDER BY id"), Row(7) :: Row(8) :: Nil)
            }
        }
      }
  }

  test("Paimon DDL: a reads-table marker in OPTIONS does not turn the rejection off") {
    withTempDir {
      dir =>
        withTable("t") {
          sql("CREATE TABLE t (id INT) USING paimon")
          sql("INSERT INTO t VALUES (7), (8)")

          // Spark merges OPTIONS over TBLPROPERTIES when it builds the staged properties.
          assertCannotReplace(
            s"REPLACE TABLE t USING paimon OPTIONS ('$marker' = 'false') " +
              s"${entropyTemplateProperties(dir)} AS SELECT * FROM t",
            catalogRejected,
            "Switching to or from entropy-inject-template"
          )

          checkAnswer(sql("SELECT * FROM t ORDER BY id"), Row(7) :: Row(8) :: Nil)
        }
        // Spark also copies OPTIONS as `option.<key>`; neither form is stored.
        withTable("x") {
          sql(s"CREATE TABLE x (id INT) USING paimon OPTIONS ('$marker' = 'true')")

          val options = loadTable("x").options().asScala
          Assertions.assertTrue(options.keys.forall(!_.contains(marker)), options.toString)
        }
    }
  }

  test("Paimon DDL: self-referencing RTAS into a system table is rejected by the catalog") {
    withTable("t") {
      sql("CREATE TABLE t (id INT) USING paimon")
      sql("INSERT INTO t VALUES (7), (8)")

      val e = intercept[Exception](sql("REPLACE TABLE `t$ro` AS SELECT * FROM t"))
      assert(
        ExceptionUtils.findThrowableWithMessage(e, "for system table").isPresent,
        ExceptionUtils.stringifyException(e))

      checkAnswer(sql("SELECT * FROM t ORDER BY id"), Row(7) :: Row(8) :: Nil)
    }
  }

  test("Paimon DDL: RTAS the catalog cannot replace in place drops and re-creates the table") {
    withTempDir {
      dir =>
        withTable("t", "src") {
          sql("CREATE TABLE src (id INT) USING paimon")
          sql("INSERT INTO src VALUES (1)")
          sql("CREATE TABLE t (id INT) USING paimon")
          sql("INSERT INTO t VALUES (7), (8)")

          sql(
            s"REPLACE TABLE t USING paimon ${entropyTemplateProperties(dir)} AS SELECT * FROM src")

          checkAnswer(sql("SELECT * FROM t"), Row(1) :: Nil)
          // A new table starts its schema chain again, an in-place replace appends to it.
          Assertions.assertEquals(0L, loadTable("t").schema().id())
          Assertions.assertEquals(
            "entropy-inject-template",
            loadTable("t").options().get("data-file.external-paths.strategy"))
        }
    }
  }

  test("Paimon DDL: self-referencing RTAS on a materialized table keeps the table") {
    withTable("m") {
      sql("CREATE TABLE m (id INT) USING paimon TBLPROPERTIES ('type' = 'materialized-table')")
      sql("INSERT INTO m VALUES (7), (8)")

      assertCannotReplace(
        "REPLACE TABLE m USING paimon TBLPROPERTIES ('type' = 'materialized-table') " +
          "AS SELECT * FROM m",
        catalogRejected,
        "Replacing it with a table of type 'materialized-table' drops"
      )

      checkAnswer(sql("SELECT * FROM m ORDER BY id"), Row(7) :: Row(8) :: Nil)
    }
  }

  test("Paimon DDL: self-referencing RTAS the table defaults make another type keeps the table") {
    withTempDir {
      dir =>
        val conf = "spark.sql.catalog.paimon_td"
        spark.conf.set(conf, classOf[SparkCatalog].getName)
        spark.conf.set(s"$conf.warehouse", dir.getCanonicalPath)
        spark.conf.set(s"$conf.table-default.type", "materialized-table")
        try {
          sql("CREATE DATABASE paimon_td.db")
          withTable("paimon_td.db.t") {
            sql(
              "CREATE TABLE paimon_td.db.t (id INT) USING paimon TBLPROPERTIES ('type' = 'table')")
            sql("INSERT INTO paimon_td.db.t VALUES (7), (8)")

            assertCannotReplace(
              "REPLACE TABLE paimon_td.db.t AS SELECT * FROM paimon_td.db.t",
              catalogRejected,
              "Replacing it with a table of type 'materialized-table' drops")

            checkAnswer(sql("SELECT * FROM paimon_td.db.t ORDER BY id"), Row(7) :: Row(8) :: Nil)

            // A lake-stream table keeps the catalog's own error.
            withTable("paimon_td.db.ls") {
              sql(
                "CREATE TABLE paimon_td.db.ls (id INT) USING paimon " +
                  "TBLPROPERTIES ('type' = 'table', 'lakestream.enabled' = 'true')")
              val e = intercept[Exception] {
                sql("REPLACE TABLE paimon_td.db.ls AS SELECT * FROM paimon_td.db.ls")
              }
              assert(
                ExceptionUtils.findThrowableWithMessage(e, "for lake-stream table").isPresent,
                ExceptionUtils.stringifyException(e))
            }

            // The catalog itself rejects a branch target.
            sql("CALL paimon_td.sys.create_tag(table => 'db.t', tag => 'tg')")
            sql("CALL paimon_td.sys.create_branch(table => 'db.t', branch => 'b', tag => 'tg')")
            val e = intercept[Exception] {
              sql("REPLACE TABLE paimon_td.db.`t$branch_b` AS SELECT * FROM paimon_td.db.t")
            }
            assert(
              ExceptionUtils.findThrowableWithMessage(e, "for branch table").isPresent,
              ExceptionUtils.stringifyException(e))

            // An explicit type wins over the table default, so this replaces in place.
            sql(
              "REPLACE TABLE paimon_td.db.t TBLPROPERTIES ('type' = 'table') " +
                "AS SELECT * FROM paimon_td.db.t")
            checkAnswer(sql("SELECT * FROM paimon_td.db.t ORDER BY id"), Row(7) :: Row(8) :: Nil)
            checkAnswer(sql("SELECT max(schema_id) FROM paimon_td.db.`t$schemas`"), Row(1L) :: Nil)
          }
        } finally {
          Seq(conf, s"$conf.warehouse", s"$conf.table-default.type").foreach(spark.conf.unset)
        }
    }
  }

  test("Paimon DDL: non-atomic RTAS reading a branch or system table of the table keeps it") {
    withTable("q", "src") {
      sql("CREATE TABLE src (id INT, dt STRING) USING paimon")
      sql("INSERT INTO src VALUES (1, 'a'), (2, 'b'), (3, 'c')")
      sql("CREATE TABLE q (id INT, dt STRING) USING paimon PARTITIONED BY (dt)")
      // Unlike the rows any replace from src would write.
      sql("INSERT INTO q VALUES (7, 'a'), (8, 'b')")
      sql("CALL paimon.sys.create_tag(table => 'test.q', tag => 'tg')")
      sql("CALL paimon.sys.create_branch(table => 'test.q', branch => 'b', tag => 'tg')")

      assertCannotReplace("REPLACE TABLE q AS SELECT * FROM `q$branch_b`", nonAtomicReplace)
      assertCannotReplace(
        "REPLACE TABLE q AS SELECT * FROM src WHERE id <= (SELECT count(*) FROM `q$snapshots`)",
        nonAtomicReplace)
      // In place, a system table is read after the truncate, so it cannot be pinned either.
      assertCannotReplace(
        "REPLACE TABLE q PARTITIONED BY (dt) AS SELECT * FROM src " +
          "WHERE id <= (SELECT count(*) FROM `q$snapshots`)",
        "q$snapshots, which is read after the replace"
      )
      assertCannotReplace(
        "REPLACE TABLE q PARTITIONED BY (dt) AS SELECT * FROM src " +
          "WHERE id <= (SELECT count(*) FROM `q$branch_main$snapshots`)",
        "q$branch_main$snapshots, which is read after the replace"
      )
      assertCannotReplace(
        "REPLACE TABLE q PARTITIONED BY (dt) AS SELECT * FROM src " +
          "WHERE id <= (SELECT count(*) FROM `q$branch_$snapshots`)",
        "q$branch_$snapshots, which is read after the replace"
      )
      withTempView("s") {
        // A view of a cached DataFrame keeps its plan, so Spark 3.2 and 3.3 substitute the cache.
        val cached = spark.table("`q$snapshots`").select("snapshot_id").cache()
        cached.createOrReplaceTempView("s")
        try {
          assertCannotReplace(
            "REPLACE TABLE q AS SELECT * FROM src WHERE id <= (SELECT count(*) FROM s)",
            nonAtomicReplace)
          // On Spark 3.2 and 3.3 the cached plan reads the system table when it fills.
          assertCannotReplace(
            "REPLACE TABLE q PARTITIONED BY (dt) AS SELECT * FROM src " +
              "WHERE id <= (SELECT count(*) FROM s)",
            if (gteqSpark3_4) "through q$snapshots, which is read after"
            else "through a cached plan, which is read after"
          )
        } finally {
          cached.unpersist()
        }
      }

      val rows = Row(7, "a") :: Row(8, "b") :: Nil
      checkAnswer(sql("SELECT * FROM q ORDER BY id"), rows)
      checkAnswer(sql("SELECT * FROM `q$branch_b` ORDER BY id"), rows)

      // Only the main branch is truncated, so a system table of branch b is read as it is:
      // one snapshot, against at least two on main.
      sql("INSERT INTO q VALUES (9, 'c')")
      withTempView("s") {
        spark.read
          .option("branch", "main")
          .table("`q$branch_b$snapshots`")
          .createOrReplaceTempView("s")
        checkAnswer(sql("SELECT count(*) FROM s"), Row(2L) :: Nil)
        assertCannotReplace(
          "REPLACE TABLE q PARTITIONED BY (dt) AS SELECT * FROM src " +
            "WHERE id <= (SELECT count(*) FROM s)",
          "q$branch_b$snapshots, which is read after the replace"
        )
      }
      sql(
        "REPLACE TABLE q PARTITIONED BY (dt) AS SELECT * FROM src " +
          "WHERE id <= (SELECT count(*) FROM `q$branch_b$snapshots`)")
      checkAnswer(sql("SELECT * FROM q ORDER BY id"), Row(1, "a") :: Nil)
      Seq("snapshots" -> "snapshot_id", "schemas" -> "schema_id").foreach {
        case (systemTable, column) =>
          withTempView("s") {
            val cached = spark.table(s"`q$$branch_b$$$systemTable`").select(column).cache()
            cached.createOrReplaceTempView("s")
            try {
              sql(
                "REPLACE TABLE q PARTITIONED BY (dt) AS SELECT * FROM src " +
                  "WHERE id = (SELECT count(*) FROM s) + 1")
              checkAnswer(sql("SELECT * FROM q"), Row(2, "b") :: Nil)
            } finally {
              cached.unpersist()
            }
          }
      }
    }
  }

  test("Paimon DDL: RTAS reading a system table of the table reads the old rows") {
    withTable("t") {
      sql("CREATE TABLE t (id INT, dt STRING) USING paimon")
      sql("INSERT INTO t VALUES (1, 'a'), (2, 'b')")

      sql("REPLACE TABLE t AS SELECT * FROM `t$ro`")

      checkAnswer(sql("SELECT * FROM t ORDER BY id"), Row(1, "a") :: Row(2, "b") :: Nil)
    }
    withTable("t", "src") {
      sql("CREATE TABLE src (id INT, dt STRING) USING paimon")
      sql("INSERT INTO src VALUES (1, 'a'), (2, 'b'), (3, 'c')")
      sql("CREATE TABLE t (id INT, dt STRING) USING paimon PARTITIONED BY (dt)")
      sql("INSERT INTO t VALUES (7, 'a'), (8, 'b')")

      // A global system table computes its rows when it is loaded, before the replace.
      sql(
        "REPLACE TABLE t PARTITIONED BY (dt) AS SELECT * FROM src WHERE id <= (" +
          "SELECT sum(record_count) FROM paimon.sys.`partitions` " +
          "WHERE database_name = 'test' AND table_name = 't')")

      checkAnswer(sql("SELECT * FROM t ORDER BY id"), Row(1, "a") :: Row(2, "b") :: Nil)
      // Replaced in place, so the schema history is kept.
      checkAnswer(sql("SELECT max(schema_id) FROM `t$schemas`"), Row(1L) :: Nil)
    }
  }

  test("Paimon DDL: non-atomic RTAS rejects a lazy cache using postpone-bucket merge-on-read") {
    withTable("q") {
      withTempView("v") {
        sql("CREATE TABLE q (id INT, p INT) USING paimon PARTITIONED BY (p) TBLPROPERTIES " +
          "('primary-key' = 'id,p', 'bucket' = '-2', 'postpone.batch-write-fixed-bucket' = 'true', " +
          "'postpone.default-bucket-num' = '1')")
        sql("INSERT INTO q VALUES (1, 0), (2, 1)")
        val rows = Seq(Row(1, 0), Row(2, 1))
        checkAnswer(sql("SELECT * FROM q"), rows)
        val before = loadTable("q").snapshotManager().latestSnapshotId()

        sql("ALTER TABLE q SET TBLPROPERTIES ('postpone.merge-on-read' = 'true')")
        sql("CACHE LAZY TABLE v AS SELECT * FROM q")
        try {
          val plan = sql("EXPLAIN SELECT * FROM v").head().getString(0)
          assert(plan.contains("InMemory") && plan.contains("PaimonPostponeMergeScan"), plan)
          assertCannotReplace("REPLACE TABLE q AS SELECT * FROM v", nonAtomicReplace)
        } finally {
          sql("UNCACHE TABLE IF EXISTS v")
          sql("ALTER TABLE q SET TBLPROPERTIES ('postpone.merge-on-read' = 'false')")
        }

        checkAnswer(sql("SELECT * FROM q"), rows)
        assert(loadTable("q").snapshotManager().latestSnapshotId() == before)
      }
    }
  }

  test("Paimon DDL: non-atomic RTAS reading the cached table keeps the table") {
    withTable("q") {
      sql("CREATE TABLE q (id INT, dt STRING) USING paimon PARTITIONED BY (dt)")
      sql("INSERT INTO q VALUES (1, 'a'), (2, 'b')")
      sql("CACHE TABLE q")
      try {
        assertCannotReplace("REPLACE TABLE q AS SELECT * FROM q", nonAtomicReplace)
      } finally {
        sql("UNCACHE TABLE IF EXISTS q")
      }

      checkAnswer(sql("SELECT * FROM q ORDER BY id"), Row(1, "a") :: Row(2, "b") :: Nil)
    }
  }

  test("Paimon DDL: RTAS reading a tag of the table through read options reads the tag") {
    withTable("t") {
      sql("CREATE TABLE t (id INT) USING paimon")
      sql("INSERT INTO t VALUES (1)")
      sql("CALL paimon.sys.create_tag(table => 'test.t', tag => 'tg')")
      sql("INSERT INTO t VALUES (2)")

      spark.read.option("scan.tag-name", "tg").table("t").writeTo("t").replace()

      checkAnswer(sql("SELECT * FROM t"), Row(1) :: Nil)
    }
  }

  test("Paimon DDL: RTAS reading a branch of the table through read options reads the branch") {
    withTable("t") {
      sql("CREATE TABLE t (id INT) USING paimon")
      sql("INSERT INTO t VALUES (1)")
      sql("CALL paimon.sys.create_tag(table => 'test.t', tag => 'tg')")
      sql("CALL paimon.sys.create_branch(table => 'test.t', branch => 'b', tag => 'tg')")
      sql("INSERT INTO t VALUES (2)")

      spark.read.option("branch", "b").table("t").writeTo("t").replace()

      checkAnswer(sql("SELECT * FROM t"), Row(1) :: Nil)
    }
  }

  test("Paimon DDL: RTAS reading a blank branch option reads the main branch") {
    withTable("t") {
      sql("CREATE TABLE t (id INT) USING paimon")
      sql("INSERT INTO t VALUES (1), (2)")

      spark.read.option("branch", "").table("t").writeTo("t").replace()

      checkAnswer(sql("SELECT * FROM t ORDER BY id"), Row(1) :: Row(2) :: Nil)
    }
  }

  test("Paimon DDL: self-referencing RTAS on a table with a fallback branch is rejected") {
    withTable("q") {
      sql("CREATE TABLE q (id INT, p INT) USING paimon PARTITIONED BY (p)")
      sql("INSERT INTO q VALUES (1, 0)")
      sql("CALL paimon.sys.create_branch(table => 'test.q', branch => 'fb')")
      sql("INSERT INTO q VALUES (2, 0)")
      // Newer than the last commit of the main branch, so a pinned read would miss it.
      sql("INSERT INTO `q$branch_fb` VALUES (4, 1)")
      sql("ALTER TABLE q SET TBLPROPERTIES ('scan.fallback-branch' = 'fb')")
      val rows = sql("SELECT * FROM q ORDER BY id").collect().toSeq
      assert(rows.size == 3, rows.mkString(","))

      assertCannotReplace(
        "REPLACE TABLE q PARTITIONED BY (p) AS SELECT * FROM q",
        "has a fallback branch")

      checkAnswer(sql("SELECT * FROM q ORDER BY id"), rows)
    }
  }

  Seq("scan.fallback-branch", "scan.primary-branch").foreach {
    branchOption =>
      test(
        s"Paimon DDL: self-referencing RTAS through $branchOption on another branch is rejected") {
        withTable("q") {
          sql("CREATE TABLE q (id INT, p INT) USING paimon PARTITIONED BY (p)")
          sql("INSERT INTO q VALUES (1, 0)")
          sql("CALL paimon.sys.create_branch(table => 'test.q', branch => 'fb')")
          sql("INSERT INTO q VALUES (2, 1)")
          sql("INSERT INTO `q$branch_fb` VALUES (4, 2)")
          sql(s"ALTER TABLE `q$$branch_fb` SET TBLPROPERTIES ('$branchOption' = 'main')")
          val source = "SELECT * FROM `q$branch_fb` WHERE p = 1"
          val snapshot = sql("SELECT max(snapshot_id) FROM `q$snapshots`").collect().toSeq

          Seq(source, "SELECT * FROM `q$branch_fb$ro` WHERE p = 1").foreach {
            query =>
              checkAnswer(sql(query), Row(2, 1) :: Nil)
              assertCannotReplace(
                s"REPLACE TABLE q PARTITIONED BY (p) AS $query",
                "through another branch that also reads it")
              checkAnswer(sql("SELECT * FROM q"), Row(1, 0) :: Row(2, 1) :: Nil)
              checkAnswer(sql("SELECT max(snapshot_id) FROM `q$snapshots`"), snapshot)
          }
          withSparkSQLConf(s"spark.paimon.paimon.test.q$$branch_fb$$ro.$branchOption" -> "fb") {
            val optimizedRead = "SELECT * FROM `q$branch_fb$ro` WHERE p = 1"
            checkAnswer(sql(optimizedRead), Row(2, 1) :: Nil)
            assertCannotReplace(
              s"REPLACE TABLE q PARTITIONED BY (p) AS $optimizedRead",
              "through another branch that also reads it")
            checkAnswer(sql("SELECT * FROM q"), Row(1, 0) :: Row(2, 1) :: Nil)
            checkAnswer(sql("SELECT max(snapshot_id) FROM `q$snapshots`"), snapshot)
          }
          val count = "SELECT sum(record_count) FROM `q$branch_fb$partitions`"
          checkAnswer(sql(count), Row(3L) :: Nil)
          assertCannotReplace(
            "REPLACE TABLE q PARTITIONED BY (p) AS " +
              s"SELECT 9 AS id, 9 AS p WHERE ($count) = 3",
            "through q$branch_fb$partitions")
          checkAnswer(sql("SELECT * FROM q"), Row(1, 0) :: Row(2, 1) :: Nil)
          checkAnswer(sql("SELECT max(snapshot_id) FROM `q$snapshots`"), snapshot)
        }
      }
  }

  test("Paimon DDL: self-referencing RTAS through file metadata on another branch is rejected") {
    withTable("q") {
      sql("CREATE TABLE q (id INT, p INT) USING paimon PARTITIONED BY (p)")
      sql("INSERT INTO q VALUES (1, 0)")
      sql("CALL paimon.sys.create_branch(table => 'test.q', branch => 'fb')")
      sql("INSERT INTO q VALUES (2, 0)")
      sql("INSERT INTO `q$branch_fb` VALUES (4, 0)")
      sql("ALTER TABLE `q$branch_fb` SET TBLPROPERTIES ('scan.primary-branch' = 'main')")
      val snapshot = sql("SELECT max(snapshot_id) FROM `q$snapshots`").collect().toSeq

      Seq("files", "file_key_ranges", "file_indexes").foreach {
        suffix =>
          val table = s"q$$branch_fb$$$suffix"
          val count = if (suffix == "file_indexes") {
            s"SELECT count(*) FROM `$table`"
          } else {
            val query = s"SELECT sum(record_count) FROM `$table`"
            checkAnswer(sql(query), Row(2L) :: Nil)
            query
          }
          assertCannotReplace(
            "REPLACE TABLE q PARTITIONED BY (p) AS " +
              s"SELECT 9 AS id, 9 AS p WHERE ($count) >= 0",
            s"through $table")
          checkAnswer(sql("SELECT * FROM q"), Row(1, 0) :: Row(2, 0) :: Nil)
          checkAnswer(sql("SELECT max(snapshot_id) FROM `q$snapshots`"), snapshot)
      }
    }
  }

  test("Paimon DDL: RTAS can read row ranges confined to an independent branch") {
    withTable("q") {
      val properties =
        "TBLPROPERTIES ('bucket' = '-1', 'row-tracking.enabled' = 'true', " +
          "'data-evolution.enabled' = 'true')"
      sql(s"CREATE TABLE q (id INT) USING paimon $properties")
      sql("INSERT INTO q VALUES (1)")
      sql("CALL paimon.sys.create_branch(table => 'test.q', branch => 'b')")
      sql("INSERT INTO `q$branch_b` VALUES (2)")
      sql("ALTER TABLE `q$branch_b` SET TBLPROPERTIES ('scan.fallback-branch' = 'main')")
      val rowRanges = "SELECT count(*) FROM `q$branch_b$row_ranges`"
      checkAnswer(sql(rowRanges), Row(1L))

      sql(s"REPLACE TABLE q USING paimon $properties AS SELECT 7 AS id WHERE ($rowRanges) = 1")
      checkAnswer(sql("SELECT * FROM q"), Row(7))
      checkAnswer(sql(rowRanges), Row(1L))
    }
  }

  test("Paimon DDL: self-referencing RTAS rejects a session branch on the target") {
    withTable("q") {
      val alias = "paimon_main_alias"
      val conf = s"spark.sql.catalog.$alias"
      withSparkSQLConf(
        conf -> classOf[SparkCatalog].getName,
        s"$conf.warehouse" -> tempDBDir.getCanonicalPath) {
        sql("CREATE TABLE q (id INT) USING paimon")
        sql("INSERT INTO q VALUES (1)")
        sql("CALL paimon.sys.create_branch(table => 'test.q', branch => 'dev')")
        sql("INSERT INTO q VALUES (2)")
        sql("INSERT INTO `q$branch_dev` VALUES (3)")
        val snapshot = sql("SELECT max(snapshot_id) FROM `q$snapshots`").collect().toSeq

        Seq("dev" -> "REPLACE", "missing" -> "CREATE OR REPLACE").foreach {
          case (branch, verb) =>
            withSparkSQLConf("spark.paimon.paimon.test.q.branch" -> branch) {
              assertCannotReplace(
                s"$verb TABLE q USING paimon AS SELECT * FROM $alias.test.q",
                s"The session branch option selects '$branch' for the target")
            }
        }

        checkAnswer(sql("SELECT * FROM q"), Row(1) :: Row(2) :: Nil)
        checkAnswer(sql("SELECT * FROM `q$branch_dev`"), Row(3) :: Nil)
        assertCannotReplace(
          "REPLACE TABLE q USING paimon TBLPROPERTIES ('branch' = 'dev') AS SELECT * FROM q",
          "The replacement table options select branch 'dev'")
        checkAnswer(sql("SELECT * FROM q"), Row(1) :: Row(2) :: Nil)
        checkAnswer(sql("SELECT * FROM `q$branch_dev`"), Row(3) :: Nil)
        checkAnswer(sql("SELECT max(snapshot_id) FROM `q$snapshots`"), snapshot)
        val devSnapshot = "SELECT max(snapshot_id) FROM `q$branch_dev$snapshots`"
        checkAnswer(sql(devSnapshot), Row(1L) :: Nil)
        sql("ALTER TABLE q SET TBLPROPERTIES ('branch' = 'dev')")
        try {
          checkAnswer(sql("SELECT * FROM q"), Row(3) :: Nil)
          assertCannotReplace(
            "REPLACE TABLE q USING paimon AS " +
              s"SELECT 42 AS id WHERE ($devSnapshot) = 1",
            "The existing table options select branch 'dev'")
          checkAnswer(sql("SELECT * FROM `q$branch_dev`"), Row(3) :: Nil)
          checkAnswer(sql(devSnapshot), Row(1L) :: Nil)
        } finally {
          sql("ALTER TABLE q UNSET TBLPROPERTIES ('branch')")
        }
        checkAnswer(sql("SELECT * FROM q"), Row(1) :: Row(2) :: Nil)
        checkAnswer(sql("SELECT max(snapshot_id) FROM `q$snapshots`"), snapshot)
      }
    }
  }

  test("Paimon DDL: self-referencing RTAS through another catalog of the same warehouse") {
    withTable("q", "src") {
      val alias = "paimon_alias"
      val conf = s"spark.sql.catalog.$alias"
      spark.conf.set(conf, classOf[SparkCatalog].getName)
      // The same directory as the paimon catalog, spelled as a URI instead of an absolute path.
      spark.conf.set(s"$conf.warehouse", "file://" + tempDBDir.getCanonicalPath)
      try {
        sql("CREATE TABLE src (id INT, dt STRING) USING paimon")
        sql("INSERT INTO src VALUES (1, 'a'), (2, 'b'), (3, 'c')")
        sql("CREATE TABLE q (id INT, dt STRING) USING paimon PARTITIONED BY (dt)")
        sql("INSERT INTO q VALUES (7, 'a'), (8, 'b')")
        val rows = Row(7, "a") :: Row(8, "b") :: Nil
        checkAnswer(sql(s"SELECT * FROM $alias.test.q ORDER BY id"), rows)

        // In place, the read through the alias is pinned to the rows before the truncate.
        sql(s"REPLACE TABLE q PARTITIONED BY (dt) AS SELECT * FROM $alias.test.q")
        checkAnswer(sql("SELECT * FROM q ORDER BY id"), rows)

        assertCannotReplace(s"REPLACE TABLE q AS SELECT * FROM $alias.test.q", nonAtomicReplace)

        // A system table, read after the truncate, is recognized through the alias too.
        val systemTable = s"$alias.test.`q$$snapshots`"
        assertCannotReplace(
          s"REPLACE TABLE q PARTITIONED BY (dt) AS SELECT * FROM src " +
            s"WHERE id <= (SELECT count(*) FROM $systemTable)",
          "which is read after the replace"
        )
        assertCannotReplace(
          s"REPLACE TABLE q AS SELECT * FROM src WHERE id <= (SELECT count(*) FROM $systemTable)",
          nonAtomicReplace)

        withSparkSQLConf(s"spark.paimon.$alias.test.q.branch" -> "missing") {
          val manifests = s"$alias.test.`q$$manifests`"
          val before = loadTable("q").snapshotManager().latestSnapshotId()
          assert(sql(s"SELECT count(*) FROM $manifests").head().getLong(0) > 0L)
          assertCannotReplace(
            s"REPLACE TABLE q PARTITIONED BY (dt) AS SELECT * FROM src " +
              s"WHERE id <= (SELECT count(*) FROM $manifests)",
            "which is read after the replace")
          assert(loadTable("q").snapshotManager().latestSnapshotId() == before)
        }
        checkAnswer(sql("SELECT * FROM q ORDER BY id"), rows)
      } finally {
        Seq(conf, s"$conf.warehouse").foreach(spark.conf.unset)
      }
    }
  }

  test("Paimon DDL: self-referencing RTAS recognizes a symlinked warehouse") {
    withTable("q") {
      withTempDir {
        dir =>
          val link = Files.createSymbolicLink(dir.toPath.resolve("warehouse"), tempDBDir.toPath)
          val conf = "spark.sql.catalog.paimon_symlink"
          spark.conf.set(conf, classOf[SparkCatalog].getName)
          spark.conf.set(s"$conf.warehouse", link.toString)
          try {
            sql("CREATE TABLE q (id INT, dt STRING) USING paimon PARTITIONED BY (dt)")
            sql("INSERT INTO q VALUES (7, 'a'), (8, 'b')")
            val rows = Seq(Row(7, "a"), Row(8, "b"))
            checkAnswer(sql("SELECT * FROM paimon_symlink.test.q"), rows)

            assertCannotReplace(
              "REPLACE TABLE q USING paimon AS SELECT * FROM paimon_symlink.test.q",
              nonAtomicReplace)
            checkAnswer(sql("SELECT * FROM q"), rows)
          } finally {
            Seq(conf, s"$conf.warehouse").foreach(spark.conf.unset)
            Files.deleteIfExists(link)
          }
      }
    }
  }

  test("Paimon DDL: self-referencing RTAS pins a future timestamp before truncating") {
    assume(gteqSpark3_3)
    withTable("q") {
      sql("CREATE TABLE q (id INT, dt STRING) USING paimon PARTITIONED BY (dt)")
      sql("INSERT INTO q VALUES (7, 'a'), (8, 'b')")
      val oldRows = "SELECT * FROM q TIMESTAMP AS OF '2099-01-01 00:00:00'"
      val rows = Seq(Row(7, "a"), Row(8, "b"))
      checkAnswer(sql(oldRows), rows)

      sql(s"REPLACE TABLE q PARTITIONED BY (dt) AS $oldRows")
      checkAnswer(sql("SELECT * FROM q"), rows)
    }
  }

  test("Paimon DDL: self-referencing RTAS pins a timestamp using the legacy option") {
    withTable("q") {
      sql("CREATE TABLE q (id INT) USING paimon")
      sql("INSERT INTO q VALUES (7), (8)")
      sql(
        "ALTER TABLE q SET TBLPROPERTIES " +
          "('log.scan' = 'from-timestamp', 'log.scan.timestamp-millis' = '4102444800000')")
      val rows = Row(7) :: Row(8) :: Nil
      checkAnswer(sql("SELECT * FROM q"), rows)

      sql("REPLACE TABLE q AS SELECT * FROM q")
      checkAnswer(sql("SELECT * FROM q"), rows)
    }
  }

  test("Paimon DDL: self-referencing RTAS pins the batch file-monitor scan") {
    withTable("q") {
      sql(
        "CREATE TABLE q (id INT, dt STRING) USING paimon PARTITIONED BY (dt) " +
          "TBLPROPERTIES ('stream-scan-mode' = 'file-monitor')")
      sql("INSERT INTO q VALUES (7, 'a'), (8, 'b')")
      val rows = Seq(Row(7, "a"), Row(8, "b"))
      checkAnswer(sql("SELECT * FROM q"), rows)

      sql("REPLACE TABLE q PARTITIONED BY (dt) AS SELECT * FROM q")
      checkAnswer(sql("SELECT * FROM q"), rows)
    }
  }

  test("Paimon DDL: self-referencing RTAS rejects a snapshot that does not yet exist") {
    assume(gteqSpark3_3)
    withTable("q") {
      sql("CREATE TABLE q (id INT, dt STRING) USING paimon PARTITIONED BY (dt)")
      sql("INSERT INTO q VALUES (7, 'a'), (8, 'b')")
      val before = loadTable("q").snapshotManager().latestSnapshotId()
      assertCannotReplace(
        s"REPLACE TABLE q PARTITIONED BY (dt) AS SELECT * FROM q VERSION AS OF ${before + 1}",
        "cannot resolve its snapshot before truncation")
      assert(loadTable("q").snapshotManager().latestSnapshotId() == before)
      checkAnswer(sql("SELECT * FROM q"), Seq(Row(7, "a"), Row(8, "b")))
    }
  }

  test("Paimon DDL: self-referencing RTAS validates a snapshot on a new table") {
    assume(gteqSpark3_3)
    withTable("q") {
      sql("CREATE TABLE q (id INT) USING paimon")
      assertCannotReplace(
        "REPLACE TABLE q AS SELECT * FROM q VERSION AS OF 1",
        "cannot resolve its snapshot before truncation")
      assert(loadTable("q").snapshotManager().latestSnapshotId() == null)

      sql("REPLACE TABLE q AS SELECT * FROM q")
      checkAnswer(sql("SELECT * FROM q"), Nil)
    }
  }

  test("Paimon DDL: self-referencing RTAS validates incremental bounds on a new table") {
    assume(gteqSpark3_4)
    withTable("q") {
      sql("CREATE TABLE q (id INT) USING paimon")
      sql("ALTER TABLE q SET TBLPROPERTIES ('incremental-between' = '0,2')")
      checkAnswer(sql("SELECT * FROM q"), Nil)
      assertCannotReplace("REPLACE TABLE q AS SELECT * FROM q", "incremental bounds")
      assert(loadTable("q").snapshotManager().latestSnapshotId() == null)
    }
  }

  test("Paimon DDL: self-referencing RTAS accepts stable empty incremental reads") {
    assume(gteqSpark3_4)
    Seq("incremental-between" -> "1,1", "incremental-to-auto-tag" -> "2024-12-01").foreach {
      case (option, value) =>
        withTable("q") {
          sql(
            s"CREATE TABLE q (id INT) USING paimon TBLPROPERTIES " +
              s"('scan.mode' = 'incremental', '$option' = '$value')")
          checkAnswer(sql("SELECT * FROM q"), Nil)

          sql("REPLACE TABLE q AS SELECT * FROM q")
          checkAnswer(sql("SELECT * FROM q"), Nil)
        }
    }
  }

  test("Paimon DDL: self-referencing RTAS rejects moving or unavailable incremental bounds") {
    withTable("q") {
      sql("CREATE TABLE q (id INT, dt STRING) USING paimon PARTITIONED BY (dt)")
      sql("INSERT INTO q VALUES (7, 'a'), (8, 'b')")
      val before = loadTable("q").snapshotManager().latestSnapshotId()
      val replace = "REPLACE TABLE q PARTITIONED BY (dt) AS SELECT * FROM q"
      Seq(
        ("incremental-between-timestamp", "0,4102444800000", "diff", "scan mode 'incremental'"),
        ("incremental-between", s"$before,${before + 1}", "delta", "incremental bounds"),
        ("incremental-between", s"0,$before", "diff", "incremental bounds")
      ).foreach {
        case (key, bounds, mode, error) =>
          sql(
            s"ALTER TABLE q SET TBLPROPERTIES ('$key' = '$bounds', " +
              s"'incremental-between-scan-mode' = '$mode')")
          try {
            assertCannotReplace(replace, error)
          } finally {
            sql(s"ALTER TABLE q UNSET TBLPROPERTIES ('$key', 'incremental-between-scan-mode')")
          }
          assert(loadTable("q").snapshotManager().latestSnapshotId() == before)
          checkAnswer(sql("SELECT * FROM q"), Seq(Row(7, "a"), Row(8, "b")))
      }
    }
  }

  test("Paimon DDL: self-referencing RTAS reading a column changed after the last commit") {
    // The columns change after the last commit, so the pinned snapshot has other columns.
    Seq(
      "ALTER TABLE t ADD COLUMNS (c INT)" -> "SELECT a, b, c FROM t",
      "ALTER TABLE t RENAME COLUMN b TO b2" -> "SELECT a, b2 FROM t",
      "ALTER TABLE t ALTER COLUMN b TYPE BIGINT" -> "SELECT a, b FROM t"
    ).foreach {
      case (alter, select) =>
        withTable("t") {
          sql("CREATE TABLE t (a INT, b INT) USING paimon")
          sql("INSERT INTO t VALUES (1, 2)")
          sql(alter)
          val rows = sql("SELECT * FROM t").collect().toSeq

          assertCannotReplace(s"REPLACE TABLE t AS $select", "changed after the last commit")

          checkAnswer(sql("SELECT * FROM t"), rows)
        }
    }
    // Columns the query does not read, comments and options can change, so these replace in
    // place and read the old rows.
    Seq(
      "ALTER TABLE t ADD COLUMNS (c INT)" -> "SELECT a, b FROM t",
      "ALTER TABLE t ALTER COLUMN b COMMENT 'x'" -> "SELECT a, b FROM t",
      "ALTER TABLE t SET TBLPROPERTIES ('k' = 'v')" -> "SELECT * FROM t"
    ).foreach {
      case (alter, select) =>
        withTable("t") {
          sql("CREATE TABLE t (a INT, b INT) USING paimon")
          sql("INSERT INTO t VALUES (1, 2)")
          sql(alter)

          sql(s"REPLACE TABLE t AS $select")

          checkAnswer(sql("SELECT a, b FROM t"), Row(1, 2) :: Nil)
          checkAnswer(sql("SELECT max(schema_id) FROM `t$schemas`"), Row(2L) :: Nil)
        }
    }
  }

  test("Paimon DDL: RTAS checks the output column of a direct scalar subquery") {
    assume(gteqSpark3_4)
    withTable("q") {
      sql("CREATE TABLE q (a INT) USING paimon")
      sql("INSERT INTO q VALUES (7)")
      val before = loadTable("q").snapshotManager().latestSnapshotId()
      sql("ALTER TABLE q RENAME COLUMN a TO b")
      val source = "SELECT (TABLE q) AS b"
      checkAnswer(sql(source), Row(7))

      assertCannotReplace(s"REPLACE TABLE q AS $source", "changed after the last commit")
      checkAnswer(sql("SELECT b FROM q"), Row(7))
      assert(loadTable("q").snapshotManager().latestSnapshotId() == before)
    }
  }

  test("Paimon DDL: RTAS keeps a projected UNION ALL of unchanged columns") {
    assume(gteqSpark3_4)
    val union = "SELECT a FROM (TABLE q UNION ALL TABLE q)"
    Seq(
      union -> Seq(Row(7), Row(7)),
      s"SELECT ($union LIMIT 1) AS a" -> Seq(Row(7)),
      "SELECT a FROM q WHERE EXISTS (SELECT b FROM q)" -> Seq(Row(7))).foreach {
      case (source, rows) =>
        withTable("q") {
          sql("CREATE TABLE q (a INT) USING paimon")
          sql("INSERT INTO q VALUES (7)")
          sql("ALTER TABLE q ADD COLUMNS (b INT)")
          checkAnswer(sql(source), rows)

          sql(s"REPLACE TABLE q AS $source")
          checkAnswer(sql("SELECT * FROM q"), rows)
        }
    }
  }

  test("Paimon DDL: RTAS checks columns from each reference to a CTE") {
    assume(gteqSpark3_4)
    withTable("q") {
      sql("CREATE TABLE q (a INT) USING paimon")
      sql("INSERT INTO q VALUES (7)")
      val before = loadTable("q").snapshotManager().latestSnapshotId()
      sql("ALTER TABLE q ADD COLUMNS (b INT)")
      val join = "FROM shared lhs JOIN shared rhs ON lhs.a = rhs.a"
      val changed = sql(s"WITH shared AS (TABLE q) SELECT lhs.a, rhs.b $join").selectExpr("*")
      val plan = changed.queryExecution.logical
      val definitions = plan.collect { case definition: CTERelationDef => definition }
      val references = plan.collect { case ref: CTERelationRef => ref }
      assert(definitions.size == 1 && references.size == 2)
      assert(references.map(_.output.map(_.exprId)).distinct.size == 2)
      checkAnswer(changed, Row(7, null))
      assertCannotReplace(() => changed.writeTo("q").replace(), "changed after the last commit")
      assert(loadTable("q").snapshotManager().latestSnapshotId() == before)
      checkAnswer(sql("SELECT * FROM q"), Row(7, null))

      val unchanged =
        sql(s"WITH shared AS (SELECT a, b FROM q) SELECT lhs.a, rhs.a AS b $join").selectExpr("*")
      unchanged.writeTo("q").replace()
      checkAnswer(sql("SELECT * FROM q"), Row(7, 7))
    }
  }

  private val nonAtomicReplace = "requires a non-atomic drop-and-create"
  private val marker = SparkCatalog.REPLACE_READS_TABLE
  private val catalogRejected = "the catalog cannot replace it in place."

  private def assertCannotReplace(statement: String, reasons: String*): Unit =
    assertCannotReplace(() => sql(statement), reasons: _*)

  private def assertCannotReplace(replace: () => Unit, reasons: String*): Unit = {
    val e = intercept[Exception](replace())
    val rejected = Iterator
      .iterate[Throwable](e)(_.getCause)
      .takeWhile(_ != null)
      .exists {
        t =>
          val message = String.valueOf(t.getMessage)
          message.contains("Cannot replace table") && reasons.forall(message.contains)
      }
    assert(rejected, ExceptionUtils.stringifyException(e))
  }

  test(
    "Paimon DDL: self-referencing RTAS with a dynamic partition pruning join reads the old rows") {
    // The runtime filter plans the splits again when the query runs, after the truncate.
    withSparkSQLConf(
      "spark.sql.optimizer.dynamicPartitionPruning.enabled" -> "true",
      "spark.sql.optimizer.dynamicPartitionPruning.reuseBroadcastOnly" -> "false",
      "spark.sql.optimizer.dynamicPartitionPruning.useStats" -> "false",
      "spark.sql.optimizer.dynamicPartitionPruning.fallbackFilterRatio" -> "1.0"
    ) {
      withTable("q", "d") {
        sql("CREATE TABLE q (id INT, dt STRING) USING paimon PARTITIONED BY (dt)")
        sql("INSERT INTO q VALUES (1, 'a'), (2, 'b'), (3, 'c')")
        // A comparison, unlike a bare boolean column, counts as a selective filter for DPP.
        sql("CREATE TABLE d (dt STRING, keep INT) USING paimon")
        sql("INSERT INTO d VALUES ('a', 1), ('b', 0)")

        val select = "SELECT q.id, q.dt FROM q JOIN d ON q.dt = d.dt WHERE d.keep = 1"
        val plan = sql(s"EXPLAIN $select").head().getString(0)
        assert(plan.contains("dynamicpruning#"), plan)

        sql(s"REPLACE TABLE q PARTITIONED BY (dt) AS $select")

        checkAnswer(sql("SELECT * FROM q"), Row(1, "a") :: Nil)
      }
    }
  }

  test("Paimon DDL: self-referencing RTAS reading a lazily cached pruning join keeps the table") {
    withSparkSQLConf(
      "spark.sql.optimizer.dynamicPartitionPruning.enabled" -> "true",
      "spark.sql.optimizer.dynamicPartitionPruning.reuseBroadcastOnly" -> "false",
      "spark.sql.optimizer.dynamicPartitionPruning.useStats" -> "false",
      "spark.sql.optimizer.dynamicPartitionPruning.fallbackFilterRatio" -> "1.0"
    ) {
      withTempView("v") {
        withTable("q", "d") {
          sql("CREATE TABLE q (id INT, dt STRING) USING paimon PARTITIONED BY (dt)")
          sql("INSERT INTO q VALUES (1, 'a'), (2, 'b'), (3, 'c')")
          sql("CREATE TABLE d (dt STRING, keep INT) USING paimon")
          sql("INSERT INTO d VALUES ('a', 1), ('b', 0)")
          sql(
            "CACHE LAZY TABLE v AS SELECT q.id, q.dt FROM q JOIN d ON q.dt = d.dt WHERE d.keep = 1")
          try {
            val replace = "REPLACE TABLE q PARTITIONED BY (dt) AS SELECT * FROM v"
            if (gteqSpark3_4) {
              sql(replace)
              checkAnswer(sql("SELECT * FROM q ORDER BY id"), Row(1, "a") :: Nil)
            } else {
              // Spark 3.2 and 3.3 build the cached plan before the replace, so it cannot be pinned.
              assertCannotReplace(replace, "through a cached plan, which is read after")
              checkAnswer(
                sql("SELECT * FROM q ORDER BY id"),
                Row(1, "a") :: Row(2, "b") :: Row(3, "c") :: Nil)
            }
          } finally {
            sql("UNCACHE TABLE IF EXISTS v")
          }
        }
      }
    }
  }

  test(
    "Paimon DDL: self-referencing RTAS on a table with an explicit scan mode reads the old rows") {
    withTable("t") {
      sql("CREATE TABLE t (id INT) USING paimon TBLPROPERTIES ('scan.mode' = 'latest-full')")
      sql("INSERT INTO t VALUES (1), (2)")

      sql("REPLACE TABLE t AS SELECT * FROM t")

      checkAnswer(sql("SELECT * FROM t ORDER BY id"), Row(1) :: Row(2) :: Nil)

      // A delta of the latest snapshot would be the truncate.
      sql("ALTER TABLE t SET TBLPROPERTIES ('scan.mode' = 'latest-delta')")
      assertCannotReplace("REPLACE TABLE t AS SELECT * FROM t", "in scan mode 'latest-delta'")
      sql("ALTER TABLE t SET TBLPROPERTIES ('scan.mode' = 'latest-full')")
      checkAnswer(sql("SELECT * FROM t ORDER BY id"), Row(1) :: Row(2) :: Nil)

      if (gteqSpark3_4) {
        // The read option is applied over the pinned table, so it cannot be pinned.
        assertCannotReplace(
          () => spark.read.option("scan.mode", "latest-full").table("t").writeTo("t").replace(),
          "in its read options")
        checkAnswer(sql("SELECT * FROM t ORDER BY id"), Row(1) :: Row(2) :: Nil)

        spark.read.option("scan.mode", "default").table("t").writeTo("t").replace()
        checkAnswer(sql("SELECT * FROM t ORDER BY id"), Row(1) :: Row(2) :: Nil)
      } else {
        // Spark 3.2 and 3.3 accept the read option.
        spark.read.option("scan.mode", "latest-full").table("t").writeTo("t").replace()
        checkAnswer(sql("SELECT * FROM t ORDER BY id"), Row(1) :: Row(2) :: Nil)
      }
    }
    withTable("f") {
      sql(
        "CREATE TABLE f (id INT) USING paimon " +
          "TBLPROPERTIES ('scan.file-creation-time-millis' = '0')")
      sql("INSERT INTO f VALUES (1), (2)")

      assertCannotReplace(
        "REPLACE TABLE f AS SELECT * FROM f",
        "in scan mode 'from-file-creation-time'")

      checkAnswer(sql("SELECT * FROM f ORDER BY id"), Row(1) :: Row(2) :: Nil)
    }
  }

  test("Paimon DDL: self-referencing RTAS reading the lazily cached table replaces in place") {
    withTable("t") {
      sql("CREATE TABLE t (id INT) USING paimon")
      sql("INSERT INTO t VALUES (1), (2)")
      sql("CACHE LAZY TABLE t")
      try {
        sql("REPLACE TABLE t AS SELECT * FROM t")
      } finally {
        sql("UNCACHE TABLE IF EXISTS t")
      }

      checkAnswer(sql("SELECT * FROM t ORDER BY id"), Row(1) :: Row(2) :: Nil)
      checkAnswer(sql("SELECT max(schema_id) FROM `t$schemas`"), Row(1L) :: Nil)
    }
  }

  test("Paimon DDL: self-referencing RTAS restating partitioning replaces in place") {
    withTable("q") {
      sql("CREATE TABLE q (id INT, dt STRING) USING paimon PARTITIONED BY (dt)")
      sql("INSERT INTO q VALUES (1, 'a'), (2, 'b'), (3, 'c')")

      sql("REPLACE TABLE q PARTITIONED BY (dt) AS SELECT * FROM q WHERE dt = 'a'")

      checkAnswer(sql("SELECT * FROM q"), Row(1, "a") :: Nil)
    }
  }

  test("Paimon DDL: self-referencing RTAS on an unpartitioned table replaces in place") {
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
    // VERSION AS OF needs Spark 3.3.
    assume(gteqSpark3_3)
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
