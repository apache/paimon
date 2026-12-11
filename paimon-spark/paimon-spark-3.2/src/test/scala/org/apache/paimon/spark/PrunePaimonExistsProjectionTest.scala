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

package org.apache.paimon.spark

import org.apache.spark.sql.Row
import org.apache.spark.sql.execution.datasources.v2.BatchScanExec

class PrunePaimonExistsProjectionTest extends PaimonSparkTestBase {

  test("EXISTS and NOT EXISTS prune the scan to correlation, join and filter columns") {
    withSQLConf("spark.sql.adaptive.enabled" -> "false") {
      withTable("facts", "dim") {
        sql("CREATE TABLE facts (k INT, dim_id INT, payload STRING) USING paimon")
        sql("CREATE TABLE dim (id INT, flag INT, payload STRING) USING paimon")
        sql("INSERT INTO facts VALUES (1, 10, 'a'), (1, 10, 'b'), (2, 20, 'c'), (NULL, 10, 'd')")
        sql("INSERT INTO dim VALUES (10, 1, 'a'), (20, 0, 'b')")

        for (negated <- Seq(false, true)) {
          val predicate = if (negated) "NOT EXISTS" else "EXISTS"
          val result = spark.sql(s"""
                                    |SELECT k FROM VALUES (1), (1), (2), (NULL) AS o(k)
                                    |WHERE $predicate (
                                    |  SELECT * FROM facts f JOIN dim d ON f.dim_id = d.id
                                    |  WHERE f.k = o.k AND d.flag = 1)
                                    |""".stripMargin)
          val expected = if (negated) Seq(Row(2), Row(null)) else Seq(Row(1), Row(1))
          checkAnswer(result, expected)

          val schemas = result.queryExecution.executedPlan.collect {
            case batch: BatchScanExec if batch.scan.isInstanceOf[PaimonScan] =>
              val scan = batch.scan.asInstanceOf[PaimonScan]
              scan.table.name() -> scan.readSchema().fieldNames.toSeq
          }.toMap
          assert(schemas("facts") == Seq("k", "dim_id"))
          assert(schemas("dim") == Seq("id", "flag"))
        }
      }
    }
  }

  test("EXISTS preserves aggregates on empty input and set operations that compare row values") {
    withTable("records") {
      sql("CREATE TABLE records (k INT, payload STRING) USING paimon")
      sql("INSERT INTO records VALUES (1, 'a'), (1, 'b')")
      checkAnswer(
        spark.sql("SELECT 1 WHERE EXISTS (SELECT count(*) FROM records WHERE k = 2)"),
        Seq(Row(1)))
      checkAnswer(
        spark.sql(
          """
            |SELECT 1 WHERE EXISTS (
            |  SELECT * FROM (SELECT * FROM records EXCEPT SELECT * FROM records WHERE payload = 'a'))
            |""".stripMargin),
        Seq(Row(1))
      )
      checkAnswer(
        spark.sql("""
                    |SELECT 1 WHERE EXISTS (
                    |  SELECT * FROM (SELECT * FROM records WHERE payload = 'a'
                    |                 INTERSECT SELECT * FROM records WHERE payload = 'b'))
                    |""".stripMargin),
        Seq.empty
      )
    }
  }
}
