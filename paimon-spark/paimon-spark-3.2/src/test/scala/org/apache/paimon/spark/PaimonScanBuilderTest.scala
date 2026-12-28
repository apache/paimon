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

import org.apache.paimon.spark.catalyst.plans.logical.LateralVectorSearch

/** Tests for [[PaimonScanBuilder]] in spark-3.2 module. */
class PaimonScanBuilderTest extends PaimonSparkTestBase {

  test("PaimonScanBuilder: read vector table normally on spark-3.2") {
    withTable("T") {
      spark.sql("""
                  |CREATE TABLE T (id BIGINT, embs ARRAY<FLOAT>)
                  |TBLPROPERTIES (
                  |  'vector.file.format' = 'lance',
                  |  'vector-field' = 'embs',
                  |  'field.embs.vector-dim' = '3',
                  |  'row-tracking.enabled' = 'true',
                  |  'data-evolution.enabled' = 'true'
                  |)
                  |""".stripMargin)

      var rows = spark.sql("SELECT id, embs FROM T ORDER BY id")
      assert(rows.isEmpty)
      rows =
        spark.sql("select id, embs from vector_search('T', 'embs', array(1.0f, 2.0f, 3.0f), 5)")
      assert(rows.isEmpty)
      rows = spark.sql(
        "select id, embs from vector_search(" +
          "'T', 'embs', array(1.0f, 2.0f, 3.0f), 5, map('ivf.nprobe', '16'))")
      assert(rows.isEmpty)
    }
  }

  test("lateral vector_search converts search filters on Spark 3.2") {
    withTable("T") {
      spark.sql("CREATE TABLE T (id INT, embs ARRAY<FLOAT>, category INT) USING paimon")
      val plan = spark
        .sql("""
               |SELECT q.id, r.result_id
               |FROM T AS q,
               |LATERAL (
               |  SELECT id AS result_id
               |  FROM vector_search('T', 'embs', q.embs, 5)
               |  WHERE category = 1
               |) AS r
               |WHERE r.result_id > 0
               |""".stripMargin)
        .queryExecution
        .optimizedPlan

      val search = plan.collectFirst { case lvs: LateralVectorSearch => lvs }.get
      val columns = search.searchFilters.flatMap(_.references.map(_.name)).toSet
      assert(columns == Set("category", "result_id"), plan.toString)
    }
  }
}
