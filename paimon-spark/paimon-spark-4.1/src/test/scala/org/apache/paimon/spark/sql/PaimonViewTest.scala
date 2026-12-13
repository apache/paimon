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

import org.apache.spark.sql.Row

class PaimonViewTest extends PaimonViewTestBase {

  test("reject a catalog view as the materialization source") {
    sql(s"USE $paimonHiveCatalogName")
    withDatabase("refresh_view_db") {
      sql("CREATE DATABASE refresh_view_db")
      sql("USE refresh_view_db")
      withTable("events", "pose_mv") {
        withView("event_view") {
          val options = """
                          |'bucket' = '-1', 'row-tracking.enabled' = 'true',
                          |'data-evolution.enabled' = 'true', 'deletion-vectors.enabled' = 'true'
                          |""".stripMargin
          sql(s"CREATE TABLE events (id INT) USING paimon TBLPROPERTIES ($options)")
          sql("INSERT INTO events VALUES (1)")
          sql("CREATE VIEW event_view AS SELECT id FROM events")
          checkAnswer(sql("SELECT id FROM event_view"), Row(1))
          val failure = intercept[Exception] {
            sql("CREATE MATERIALIZED VIEW pose_mv AS SELECT id FROM event_view")
              .collect()
          }
          assert(Iterator
            .iterate[Throwable](failure)(_.getCause)
            .takeWhile(_ != null)
            .exists(error => Option(error.getMessage).exists(_.contains("over one Paimon table"))))
          assert(!spark.catalog.tableExists("pose_mv"))
        }
      }
    }
  }
}
