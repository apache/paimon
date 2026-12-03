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

import org.apache.spark.SparkConf
import org.apache.spark.sql.Row

class DataEvolutionMaterializedQueryFailureTest extends DataEvolutionMaterializedQueryTestBase {

  override protected def sparkConf: SparkConf =
    super.sparkConf.setMaster("local[1]").set("spark.task.maxFailures", "1")

  test("abort files staged by successful tasks when a later partition fails") {
    withSQLConf("spark.sql.ansi.enabled" -> "true") {
      withTable("events", "annotations", "pose_mv") {
        sql(s"CREATE TABLE events (id INT) TBLPROPERTIES ($dataEvolutionOptions)")
        sql(s"CREATE TABLE annotations (value STRING) TBLPROPERTIES ($dataEvolutionOptions)")
        insertEvents("(1)")
        sql("INSERT INTO annotations VALUES ('2')")
        val definition =
          "SELECT CAST(id AS BIGINT) AS id FROM events UNION ALL " +
            "SELECT cast(value AS BIGINT) AS id FROM annotations"
        createView(definition)

        val initial = targetSnapshot
        val target = table("pose_mv")
        def dataFiles = target
          .fileIO()
          .listFiles(target.location(), true)
          .map(_.getPath.getName)
          .filter(_.endsWith(".parquet"))
          .toSet
        val committed = dataFiles
        insertEvents("(0)")
        // A snapshot committed under a new schema forces a full write of both branches.
        sql("ALTER TABLE annotations ADD COLUMNS (extra INT)")
        sql("INSERT INTO annotations VALUES ('invalid', NULL)")

        (1 to 2).foreach {
          _ =>
            val failed = intercept[Exception](sql("REFRESH MATERIALIZED VIEW pose_mv"))
            assert(failed.getMessage.contains("CAST_INVALID_INPUT"))
            assert(targetSnapshot.id() == initial.id())
            assert(targetSnapshot.refreshState() == initial.refreshState())
            assert(dataFiles == committed)
        }
        checkAnswer(sql("SELECT id FROM pose_mv"), Seq(Row(1L), Row(2L)))

        sql("DELETE FROM annotations WHERE value = 'invalid'")
        val retried = checkQueryRefresh("*", definition, Seq("events", "annotations"))
        assert(retried.id() == initial.id() + 1L)
      }
    }
  }
}
