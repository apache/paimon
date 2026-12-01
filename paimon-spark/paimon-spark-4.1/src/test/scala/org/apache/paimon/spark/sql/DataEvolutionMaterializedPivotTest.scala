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

class DataEvolutionMaterializedPivotTest extends DataEvolutionMaterializedQueryTestBase {

  test("refresh only the affected groups after pivot cell moves and DV deletes") {
    withTable("events", "pose_mv") {
      sql(s"""CREATE TABLE events (id INT, g INT, kind INT, v INT)
             |TBLPROPERTIES ($dataEvolutionOptions)""".stripMargin)
      insertEvents("(1, 99, 1, 4)")
      val source = table("events")
      val cold = deltaFiles(source, source.snapshotManager().latestSnapshot()).head.fileName()
      insertEvents("(2, 7, 1, 5), (3, 7, 2, 8), (4, 7, 3, 10), (5, 8, 3, 20)")
      val definition =
        """SELECT g, p, q FROM (SELECT g, kind, v FROM events)
          |PIVOT (SUM(v) FOR kind IN (1 AS p, 2 AS q))""".stripMargin
      createView(definition)
      val initial = targetSnapshot
      val stable = targetSql("SELECT g, _ROW_ID FROM pose_mv WHERE g <> 7").collect().toSeq
      checkAnswer(sql("SELECT * FROM pose_mv WHERE g = 8"), Row(8, null, null))

      sql("UPDATE events SET kind = 2 WHERE id = 2")
      val moved = checkQueryRefreshWithoutFile("events", cold, definition)
      assert(moved.nextRowId() == initial.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT * FROM pose_mv WHERE g = 7"), Row(7, null, 13L))

      deleteWithDv(3)
      val deleted = checkQueryRefreshWithoutFile("events", cold, definition)
      assert(deleted.nextRowId() == moved.nextRowId().longValue() + 1L)
      checkAnswer(sql("SELECT * FROM pose_mv WHERE g = 7"), Row(7, null, 5L))

      deleteWithDv(2)
      checkQueryRefreshWithoutFile("events", cold, definition)
      checkAnswer(sql("SELECT * FROM pose_mv WHERE g = 7"), Row(7, null, null))
      deleteWithDv(4)
      checkQueryRefreshWithoutFile("events", cold, definition)
      checkAnswer(sql("SELECT * FROM pose_mv WHERE g = 7"), Seq.empty[Row])
      checkAnswer(targetSql("SELECT g, _ROW_ID FROM pose_mv WHERE g <> 7"), stable)
    }
  }

  test("refresh a pivot with no grouping columns through the pinned query") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, kind INT, v INT) TBLPROPERTIES ($dataEvolutionOptions)")
      val definition =
        """SELECT p, q FROM (SELECT kind, v FROM events)
          |PIVOT (SUM(v) FOR kind IN (1 AS p, 2 AS q))""".stripMargin
      createView(definition)
      val initial = targetSnapshot
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(null, null)))

      insertEvents("(1, 1, 5), (2, 2, 10)")
      val seeded = checkQueryRefresh("*", definition, Seq("events"))
      assert(seeded.id() == initial.id() + 1L)
      checkAnswer(sql("SELECT * FROM pose_mv"), Row(5L, 10L))

      deleteWithDv(1)
      checkQueryRefresh("*", definition, Seq("events"))
      checkAnswer(sql("SELECT * FROM pose_mv"), Row(null, 10L))
    }
  }
}
