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
import org.apache.paimon.table.FileStoreTable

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
          sql(s"""
                 |CREATE TABLE pose_mv (source_row_id BIGINT, id INT) USING paimon
                 |TBLPROPERTIES (
                 |  $options, 'file.format' = 'row',
                 |  'materialized-table.definition-query' = 'SELECT id FROM event_view')
                 |""".stripMargin)

          val failure = intercept[Exception] {
            sql(s"CALL $paimonHiveCatalogName.sys.refresh_materialized_table('refresh_view_db.pose_mv')")
              .collect()
          }
          assert(Iterator
            .iterate[Throwable](failure)(_.getCause)
            .takeWhile(_ != null)
            .exists(error => Option(error.getMessage).exists(_.contains("over one Paimon table"))))
          val target = paimonCatalog
            .getTable(Identifier.create("refresh_view_db", "pose_mv"))
            .asInstanceOf[FileStoreTable]
          assert(target.snapshotManager().latestSnapshot() == null)
        }
      }
    }
  }
}
