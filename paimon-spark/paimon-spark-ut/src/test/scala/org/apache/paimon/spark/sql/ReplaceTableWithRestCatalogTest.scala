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
}
