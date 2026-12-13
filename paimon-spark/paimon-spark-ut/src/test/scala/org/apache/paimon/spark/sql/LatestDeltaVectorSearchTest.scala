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

class LatestDeltaVectorSearchTest extends PaimonSparkTestBase {

  test("Data Evolution vector search rejects latest-delta before ranking") {
    withTable("items") {
      sql("""CREATE TABLE items (id INT, v ARRAY<FLOAT>) TBLPROPERTIES (
            |'bucket'='-1', 'row-tracking.enabled'='true',
            |'data-evolution.enabled'='true', 'write-only'='true')""".stripMargin)
      sql("INSERT INTO items VALUES (10, array(1f, 0f))")
      sql("CALL sys.create_global_index(table => 'test.items', index_column => 'v', " +
        "index_type => 'ivf-flat', options => 'ivf-flat.dimension=2,ivf-flat.nlist=1,ivf-flat.metric=cosine')")
      sql("INSERT INTO items VALUES (20, array(0f, 1f))")

      val vectorSearch = "vector_search('items', 'v', array(1f, 0f), 1)"
      val score = "__paimon_search_score"
      val projections = Seq(s"id, $score" -> Row(10, 1.0f), score -> Row(1.0f))
      val queries = projections.flatMap {
        case (projection, row) =>
          val lateral =
            s"""SELECT r.* FROM VALUES (array(1f, 0f)) AS q(v), LATERAL (
               |  SELECT $projection FROM vector_search('items', 'v', q.v, 1)) AS r""".stripMargin
          Seq(s"SELECT $projection FROM $vectorSearch" -> row, lateral -> row)
      }

      queries.foreach { case (query, row) => checkAnswer(sql(query), row :: Nil) }
      sql("ALTER TABLE items SET TBLPROPERTIES ('scan.mode'='latest-delta')")
      checkAnswer(sql("SELECT id FROM items"), Row(20) :: Nil)

      val outcomes = queries.map {
        case (query, _) =>
          scala.util.Try(sql(query).collect().toList)
      }
      assert(
        outcomes.forall(_.failed.toOption.exists(_.toString.contains("latest-delta"))),
        s"Expected latest-delta rejection for each query, got $outcomes")
    }
  }
}
