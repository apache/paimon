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

import org.apache.paimon.spark.PaimonSparkTestWithRestCatalogBase

import org.apache.spark.sql.Row
import org.junit.jupiter.api.Assertions

class ReplaceTableWithRestCatalogTest extends PaimonSparkTestWithRestCatalogBase {

  import testImplicits._

  test("Replace table with REST catalog: REPLACE TABLE preserves snapshots") {
    assume(gteqSpark3_4)
    withTable("t") {
      sql("""
            |CREATE TABLE t (id BIGINT, data STRING)
            |TBLPROPERTIES ('primary-key' = 'id', 'bucket' = '2')
            |""".stripMargin)
      sql("INSERT INTO t VALUES (1, 'old')")
      val oldLocation = loadTable("t").location().toString
      val oldSnapshotId = loadTable("t").snapshotManager().latestSnapshotId()

      sql("""
            |REPLACE TABLE t (id BIGINT, name STRING)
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

  test("Replace table with REST catalog: CREATE OR REPLACE TABLE AS SELECT") {
    assume(gteqSpark3_4)
    withTable("t") {
      sql("""
            |CREATE TABLE t (id BIGINT, data STRING)
            |TBLPROPERTIES ('primary-key' = 'id', 'bucket' = '2')
            |""".stripMargin)
      sql("INSERT INTO t VALUES (1, 'old')")
      val oldLocation = loadTable("t").location().toString
      Seq((2L, "x2"), (3L, "x3")).toDF("id", "data").createOrReplaceTempView("source")

      sql("""
            |CREATE OR REPLACE TABLE t
            |TBLPROPERTIES ('primary-key' = 'id', 'bucket' = '3')
            |AS SELECT * FROM source
            |""".stripMargin)

      val replaced = loadTable("t")
      Assertions.assertEquals(oldLocation, replaced.location().toString)
      Assertions.assertEquals("3", replaced.options().get("bucket"))
      checkAnswer(sql("SELECT * FROM t ORDER BY id"), Seq((2L, "x2"), (3L, "x3")).toDF())
    }
  }

  test(
    "Replace table with REST catalog: failed RTAS preserves existing table and cleans staged files") {
    assume(gteqSpark3_4)
    withTable("t") {
      sql("""
            |CREATE TABLE t (id BIGINT, data STRING)
            |TBLPROPERTIES ('primary-key' = 'id', 'bucket' = '2')
            |""".stripMargin)
      sql("INSERT INTO t VALUES (1, 'old')")
      val before = loadTable("t")
      val oldSnapshotId = before.snapshotManager().latestSnapshotId()
      val tableRoot =
        org.apache.paimon.fs.local.LocalFileIO.create().toFile(before.location()).toPath

      spark.udf.register(
        "rest_rtas_fail",
        (v: Long) => {
          if (v > 12L) {
            throw new RuntimeException("rest rtas task failure")
          }
          s"v_$v"
        }
      )

      intercept[Exception] {
        sql("""
              |REPLACE TABLE t
              |TBLPROPERTIES ('primary-key' = 'id', 'bucket' = '4')
              |AS SELECT id, rest_rtas_fail(id) AS data FROM RANGE(10, 16, 1, 2)
              |""".stripMargin)
      }

      val after = loadTable("t")
      Assertions.assertEquals(0L, after.schema().id())
      Assertions.assertEquals(oldSnapshotId, after.snapshotManager().latestSnapshotId())
      Assertions.assertEquals("2", after.options().get("bucket"))
      checkAnswer(sql("SELECT * FROM t"), Seq((1L, "old")).toDF())

      val stream = java.nio.file.Files.walk(tableRoot)
      try {
        import scala.collection.JavaConverters._
        val leaked =
          stream.iterator().asScala.filter(_.getFileName.toString.contains("rtas-")).toSeq
        Assertions.assertTrue(leaked.isEmpty, s"Leaked staged files: $leaked")
      } finally {
        stream.close()
      }
    }

    // Empty-table and location routing on REST catalog
    withTable("empty_rest") {
      sql("CREATE TABLE empty_rest (id BIGINT, data STRING) TBLPROPERTIES ('bucket' = '-1')")
      val existingLoc = loadTable("empty_rest").location().toString
      val restSparkCatalog =
        spark.sessionState.catalogManager.currentCatalog
          .asInstanceOf[org.apache.paimon.spark.catalog.SparkBaseCatalog]
      val ident = org.apache.spark.sql.connector.catalog.Identifier
        .of(spark.sessionState.catalogManager.currentNamespace, "empty_rest")
      Assertions.assertTrue(
        org.apache.spark.sql.execution.PaimonTableAsSelectHelper
          .canStageReplace(restSparkCatalog, ident, None, Map.empty, Some(existingLoc), Seq.empty))
      Assertions.assertFalse(
        org.apache.spark.sql.execution.PaimonTableAsSelectHelper
          .canStageReplace(
            restSparkCatalog,
            ident,
            None,
            Map("path" -> "/different/external/path"),
            None,
            Seq.empty))

      sql(s"""
             |REPLACE TABLE empty_rest
             |LOCATION '$existingLoc'
             |TBLPROPERTIES ('bucket' = '-1')
             |AS SELECT 42L AS id, 'rest_empty_ok' AS data
             |""".stripMargin)
      Assertions.assertEquals(1L, loadTable("empty_rest").schema().id())
      checkAnswer(sql("SELECT * FROM empty_rest"), Seq((42L, "rest_empty_ok")).toDF())
    }
  }

  test(
    "Replace table with REST catalog: concurrent write during RTAS fails with conflict and preserves data") {
    assume(gteqSpark3_4)
    withTable("t") {
      sql("""
            |CREATE TABLE t (id BIGINT, data STRING)
            |TBLPROPERTIES ('primary-key' = 'id', 'bucket' = '2')
            |""".stripMargin)
      sql("INSERT INTO t VALUES (1, 'old')")

      StagedReplaceTestHooks.resetSideEffect(
        () => {
          val live = loadTable("t")
          val wb = live.newBatchWriteBuilder()
          val write = wb.newWrite()
          val commit = wb.newCommit()
          try {
            write.write(
              org.apache.paimon.data.GenericRow.of(
                java.lang.Long.valueOf(77L),
                org.apache.paimon.data.BinaryString.fromString("concurrent_rest")))
            commit.commit(write.prepareCommit())
          } finally {
            write.close()
            commit.close()
          }
        })

      spark.udf.register(
        "rest_trigger_concurrent_write",
        (v: Long) => {
          if (StagedReplaceTestHooks.sideEffectTriggered.compareAndSet(false, true)) {
            StagedReplaceTestHooks.sideEffectAction()
          }
          s"new_$v"
        }
      )

      val ex = intercept[Exception] {
        sql("""
              |REPLACE TABLE t
              |TBLPROPERTIES ('primary-key' = 'id', 'bucket' = '4')
              |AS SELECT 10L AS id, rest_trigger_concurrent_write(10L) AS data
              |""".stripMargin)
      }
      var cur: Throwable = ex
      var foundConflict = false
      while (cur != null) {
        if (cur.isInstanceOf[java.util.ConcurrentModificationException]) {
          foundConflict = true
        }
        cur = cur.getCause
      }
      Assertions.assertTrue(foundConflict, s"Expected ConcurrentModificationException, got: $ex")

      Assertions.assertEquals("2", loadTable("t").options().get("bucket"))
      checkAnswer(
        sql("SELECT * FROM t ORDER BY id"),
        Seq((1L, "old"), (77L, "concurrent_rest")).toDF())
    }
  }

  test(
    "Replace table with REST catalog: server without staged-replace capability falls back to non-atomic RTAS") {
    assume(gteqSpark3_4)
    restCatalogServer.setStagedReplaceSupported(false)
    try {
      withSparkSQLConf(
        "spark.sql.catalog.legacy_rest" -> classOf[org.apache.paimon.spark.SparkCatalog].getName,
        "spark.sql.catalog.legacy_rest.metastore" -> org.apache.paimon.rest.RESTCatalogFactory.IDENTIFIER,
        "spark.sql.catalog.legacy_rest.uri" -> spark.conf.get("spark.sql.catalog.paimon.uri"),
        "spark.sql.catalog.legacy_rest.token" -> spark.conf.get("spark.sql.catalog.paimon.token"),
        "spark.sql.catalog.legacy_rest.warehouse" -> warehouse,
        "spark.sql.catalog.legacy_rest.token.provider" -> spark.conf.get(
          "spark.sql.catalog.paimon.token.provider")
      ) {
        sql("CREATE DATABASE IF NOT EXISTS legacy_rest.legacy_db")
        try {
          sql("""
                |CREATE TABLE legacy_rest.legacy_db.t (id BIGINT, data STRING)
                |TBLPROPERTIES ('primary-key' = 'id', 'bucket' = '2')
                |""".stripMargin)
          sql("INSERT INTO legacy_rest.legacy_db.t VALUES (1, 'old')")

          val legacySparkCatalog = spark.sessionState.catalogManager
            .catalog("legacy_rest")
            .asInstanceOf[org.apache.paimon.spark.catalog.SparkBaseCatalog]
          Assertions.assertFalse(legacySparkCatalog.paimonCatalog().supportsStagedReplace())
          val ident = org.apache.spark.sql.connector.catalog.Identifier.of(Array("legacy_db"), "t")
          Assertions.assertFalse(
            org.apache.spark.sql.execution.PaimonTableAsSelectHelper
              .canStageReplace(legacySparkCatalog, ident, None, Map.empty, None, Seq.empty))

          sql("""
                |REPLACE TABLE legacy_rest.legacy_db.t
                |TBLPROPERTIES ('primary-key' = 'id', 'bucket' = '3')
                |AS SELECT 10L AS id, 'fallback_ok' AS data
                |""".stripMargin)
          checkAnswer(
            sql("SELECT * FROM legacy_rest.legacy_db.t"),
            Seq((10L, "fallback_ok")).toDF())
        } finally {
          sql("DROP TABLE IF EXISTS legacy_rest.legacy_db.t")
          sql("DROP DATABASE IF EXISTS legacy_rest.legacy_db")
        }
      }
    } finally {
      restCatalogServer.setStagedReplaceSupported(true)
    }
  }

  test("Replace table with REST catalog: data publish failure rolls back server replace") {
    assume(gteqSpark3_4)
    withTable("t") {
      sql("""
            |CREATE TABLE t (id BIGINT, data STRING)
            |TBLPROPERTIES ('primary-key' = 'id', 'bucket' = '2')
            |""".stripMargin)
      sql("INSERT INTO t VALUES (1, 'old')")
      val oldSnapshotId = loadTable("t").snapshotManager().latestSnapshotId()

      val restSparkCatalog = spark.sessionState.catalogManager.currentCatalog
        .asInstanceOf[org.apache.paimon.spark.catalog.SparkBaseCatalog]
      val paimonIdent = org.apache.paimon.catalog.Identifier
        .create(spark.sessionState.catalogManager.currentNamespace.head, "t")
      val newSchema = org.apache.paimon.schema.Schema
        .newBuilder()
        .column("id", org.apache.paimon.types.DataTypes.BIGINT())
        .column("extra", org.apache.paimon.types.DataTypes.STRING())
        .primaryKey("id")
        .option("bucket", "4")
        .build()
      val staged =
        restSparkCatalog.paimonCatalog().prepareStagedReplace(paimonIdent, newSchema).get()

      val ex = intercept[RuntimeException] {
        restSparkCatalog
          .paimonCatalog()
          .commitStagedReplace(
            paimonIdent,
            staged,
            (_, _) => throw new RuntimeException("simulated rest data publish failure"))
      }
      Assertions.assertTrue(ex.getMessage.contains("simulated rest data publish failure"))

      val after = loadTable("t")
      Assertions.assertEquals(0L, after.schema().id())
      Assertions.assertEquals("2", after.options().get("bucket"))
      Assertions.assertEquals(oldSnapshotId, after.snapshotManager().latestSnapshotId())
      checkAnswer(sql("SELECT * FROM t"), Seq((1L, "old")).toDF())

      // Also verify that a transient 500 returned after server-side /staged-replace succeeds
      // triggers /staged-replace-rollback and restores schema + snapshot cleanly.
      val stagedForServer500 =
        restSparkCatalog.paimonCatalog().prepareStagedReplace(paimonIdent, newSchema).get()
      org.apache.paimon.rest.RESTCatalogServerReplaceUtil.stagedReplaceSuccessThrowException = true
      try {
        val server500Ex = intercept[RuntimeException] {
          restSparkCatalog
            .paimonCatalog()
            .commitStagedReplace(
              paimonIdent,
              stagedForServer500,
              (_, _) => Assertions.fail("dataPublisher must not run when metadata RPC throws"))
        }
        Assertions.assertTrue(server500Ex.getMessage.contains("Service Failure"))
      } finally {
        org.apache.paimon.rest.RESTCatalogServerReplaceUtil.stagedReplaceSuccessThrowException =
          false
      }

      val afterServer500 = loadTable("t")
      Assertions.assertEquals(0L, afterServer500.schema().id())
      Assertions.assertEquals("2", afterServer500.options().get("bucket"))
      Assertions.assertEquals(oldSnapshotId, afterServer500.snapshotManager().latestSnapshotId())
      checkAnswer(sql("SELECT * FROM t"), Seq((1L, "old")).toDF())
    }
  }
}
