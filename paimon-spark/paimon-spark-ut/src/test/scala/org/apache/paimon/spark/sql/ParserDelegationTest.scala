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
import org.junit.jupiter.api.Assertions

/** SQL with bound arguments and table names with a time travel suffix, with Paimon's parser. */
class ParserDelegationTest extends PaimonSparkTestBase {

  test("Parser delegation: spark.sql binds named arguments") {
    assume(gteqSpark3_4)
    withTable("t") {
      sql("CREATE TABLE t (id INT, name STRING)")
      spark.sql("INSERT INTO t SELECT :id, :name", Map("id" -> 1, "name" -> "a"))
      sql("INSERT INTO t VALUES (2, 'b')")

      checkAnswer(spark.sql("SELECT name FROM t WHERE id = :id", Map("id" -> 2)), Row("b"))
      checkAnswer(spark.table("t"), Seq(Row(1, "a"), Row(2, "b")))
    }
  }

  test("Parser delegation: spark.sql binds positional arguments") {
    assume(gteqSpark3_5)
    withTable("t") {
      sql("CREATE TABLE t (id INT, name STRING)")
      sql("INSERT INTO t VALUES (1, 'a'), (2, 'b')")

      checkAnswer(
        spark.sql("SELECT name FROM t WHERE id = ? AND name = ?", Array(2, "b")),
        Row("b"))
    }
  }

  test("Parser delegation: Paimon parser rules apply to a plan parsed with arguments") {
    assume(gteqSpark4_1)
    withTable("src", "target_tbl") {
      sql("CREATE TABLE src (id INT, name STRING)")

      spark.sql("CREATE TABLE IDENTIFIER(:t) LIKE src", Map("t" -> "target_tbl"))

      Assertions.assertEquals(
        Seq("id", "name"),
        spark.table(s"paimon.$dbName0.target_tbl").schema.fieldNames.toSeq)
    }
  }

  test("Parser delegation: catalog-qualified CREATE TABLE LIKE binds its arguments") {
    assume(gteqSpark4_1)
    withTable("src", "named_tbl", "positional_tbl") {
      sql("CREATE TABLE src (id INT, name STRING)")

      spark.sql(
        s"CREATE TABLE paimon.$dbName0.named_tbl LIKE src " +
          "TBLPROPERTIES ('target-file-size' = :file, 'manifest.target-file-size' = :manifest)",
        Map("file" -> "256MB", "manifest" -> "16MB")
      )
      spark.sql(
        s"CREATE TABLE paimon.$dbName0.positional_tbl LIKE src " +
          "TBLPROPERTIES ('target-file-size' = ?, 'manifest.target-file-size' = ?)",
        Array("256MB", "16MB")
      )

      Seq("named_tbl", "positional_tbl").foreach {
        name =>
          val options = loadTable(name).options()
          Assertions.assertEquals("256MB", options.get("target-file-size"), name)
          Assertions.assertEquals("16MB", options.get("manifest.target-file-size"), name)
      }
    }
  }

  test("Parser delegation: EXECUTE IMMEDIATE binds its arguments") {
    assume(gteqSpark4_0)
    withTable("t") {
      sql("CREATE TABLE t (id INT, name STRING)")
      sql("INSERT INTO t VALUES (1, 'a'), (2, 'b')")

      checkAnswer(
        sql("EXECUTE IMMEDIATE 'SELECT name FROM t WHERE id = ? AND name = ?' USING 2, 'b'"),
        Row("b"))
      checkAnswer(
        sql("EXECUTE IMMEDIATE 'SELECT name FROM t WHERE id = :id' USING 1 AS id"),
        Row("a"))
    }
  }

  test("Parser delegation: table names keep the time travel suffix") {
    assume(gteqSpark4_3)
    withTable("t") {
      sql("CREATE TABLE t (id INT)")
      sql("INSERT INTO t VALUES (1)")
      sql("INSERT INTO t VALUES (2)")

      checkAnswer(spark.read.table("t@v1"), Row(1))
      checkAnswer(spark.table("t@v1"), Row(1))
    }
  }
}
