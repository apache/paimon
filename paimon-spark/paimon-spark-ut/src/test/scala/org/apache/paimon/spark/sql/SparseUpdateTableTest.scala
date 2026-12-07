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

import org.apache.paimon.spark.PaimonSparkTestBase

import org.apache.spark.sql.Row

class SparseUpdateTableTest extends PaimonSparkTestBase {

  for (useV2 <- Seq(false, true)) {
    test(s"sparse SQL inserts preserve omitted and explicitly supplied columns (V2: $useV2)") {
      assume(gteqSpark3_4)
      withSparkSQLConf("spark.paimon.write.use-v2-write" -> useV2.toString) {
        withTable("t") {
          sql(
            """
              |CREATE TABLE t (id INT, amount INT DEFAULT 7, label STRING DEFAULT 'new', dt STRING)
              |PARTITIONED BY (dt)
              |TBLPROPERTIES ('primary-key' = 'id,dt', 'merge-engine' = 'sparse-update',
              |               'bucket' = '2')
              |""".stripMargin)
          sql("INSERT INTO t VALUES (1, 41, 'old', 'p')")
          sql("INSERT INTO t PARTITION (dt = 'p') (label, id) VALUES ('updated', 1), ('added', 2)")
          checkAnswer(
            sql("SELECT id, amount, label, dt FROM t ORDER BY id"),
            Seq(Row(1, 41, "updated", "p"), Row(2, 7, "added", "p")))

          sql("INSERT INTO t PARTITION (dt = 'p') (id, amount) VALUES (1, NULL), (3, NULL)")
          checkAnswer(
            sql("SELECT id, amount, label, dt FROM t ORDER BY id"),
            Seq(Row(1, null, "updated", "p"), Row(2, 7, "added", "p"), Row(3, null, "new", "p")))

          sql("INSERT INTO t PARTITION (dt = 'p') (id, amount) VALUES (1, DEFAULT)")
          checkAnswer(sql("SELECT amount FROM t WHERE id = 1"), Row(7))
        }
      }
    }

    test(s"sparse DataFrame appends by name preserve omitted values (V2: $useV2)") {
      withSparkSQLConf("spark.paimon.write.use-v2-write" -> useV2.toString) {
        withTable("t") {
          sql("""
                |CREATE TABLE t (id INT, a INT, b STRING)
                |TBLPROPERTIES ('primary-key' = 'id', 'merge-engine' = 'sparse-update',
                |               'bucket' = '2')
                |""".stripMargin)
          sql("INSERT INTO t VALUES (1, 41, 'old')")
          sql("SELECT 'updated' AS b, 1 AS id").writeTo("t").append()
          checkAnswer(sql("SELECT * FROM t"), Row(1, 41, "updated"))
          sql("SELECT cast(NULL AS INT) AS a, 1 AS id").writeTo("t").append()
          checkAnswer(sql("SELECT * FROM t"), Row(1, null, "updated"))
        }
      }
    }
  }

  test("sparse V2 writes preserve table columns named like Spark V1 internal columns") {
    withSparkSQLConf("spark.paimon.write.use-v2-write" -> "true") {
      withTable("t") {
        sql("""
              |CREATE TABLE t (id INT, _row_kind_ STRING, _bucket_ STRING)
              |TBLPROPERTIES ('primary-key' = 'id', 'merge-engine' = 'sparse-update',
              |               'bucket' = '2')
              |""".stripMargin)
        sql("INSERT INTO t VALUES (1, 'kind', 'bucket')")
        checkAnswer(sql("SELECT * FROM t"), Row(1, "kind", "bucket"))
      }
    }
  }

  test("sparse path appends resolve column names and nested fields by name") {
    withSparkSQLConf("spark.sql.caseSensitive" -> "false") {
      withTable("t") {
        sql("""
              |CREATE TABLE t (`key.id` INT, amount INT, payload STRUCT<x: INT, y: INT>)
              |TBLPROPERTIES ('primary-key' = 'key.id', 'merge-engine' = 'sparse-update',
              |               'bucket' = '2')
              |""".stripMargin)
        sql("INSERT INTO t VALUES (1, 41, named_struct('x', 1, 'y', 2))")
        val path = loadTable("t").location().toString
        sql("SELECT named_struct('y', 20, 'x', 10) AS PAYLOAD, 1 AS `KEY.ID`").write
          .format("paimon")
          .mode("append")
          .save(path)
        checkAnswer(sql("SELECT * FROM t"), Row(1, 41, Row(10, 20)))

        sql(
          "SELECT 1 AS `key.id`, 99 AS _bucket_, 50 AS amount, named_struct('x', 3, 'y', 4) AS payload").write
          .format("paimon")
          .mode("append")
          .save(path)
        checkAnswer(sql("SELECT * FROM t"), Row(1, 50, Row(3, 4)))
      }
    }
  }

  test("sparse V1 writes reject collisions with internal column names") {
    withSparkSQLConf(
      "spark.paimon.write.use-v2-write" -> "false",
      "spark.sql.caseSensitive" -> "false") {
      withTable("t") {
        sql("""
              |CREATE TABLE t (id INT, _row_kind_ STRING, _BUCKET_ STRING)
              |TBLPROPERTIES ('primary-key' = 'id', 'merge-engine' = 'sparse-update',
              |               'bucket' = '2')
              |""".stripMargin)
        val error = intercept[Exception] {
          sql("INSERT INTO t VALUES (1, 'kind', 'bucket')")
        }
        val cause = Iterator.iterate[Throwable](error)(_.getCause).takeWhile(_ != null).toList.last
        assert(cause.isInstanceOf[IllegalArgumentException])
        assert(cause.getMessage.contains("Spark V1 sparse updates reserve internal column names"))
        assert(cause.getMessage.contains("_row_kind_"))
        assert(cause.getMessage.contains("_BUCKET_"))
      }
    }
  }
}
