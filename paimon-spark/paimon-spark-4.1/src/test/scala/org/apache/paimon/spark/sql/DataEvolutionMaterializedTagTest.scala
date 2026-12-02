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

class DataEvolutionMaterializedTagTest extends DataEvolutionMaterializedQueryTestBase {

  test("refresh a tag projection without following the branch head") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, v INT) TBLPROPERTIES ($dataEvolutionOptions)")
      insertEvents("(1, 10)")
      val source = table("events")
      val first = source.snapshotManager().latestSnapshot().id()
      source.createTag("published", first)
      insertEvents("(2, 20)")
      val second = source.snapshotManager().latestSnapshot().id()
      createView("SELECT id, array(v) AS pose FROM events VERSION AS OF 'published'")
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(1, Seq(10))))
      assert(targetSnapshot.refreshState().sourceSnapshots().get(source.name()) == first)
      val created = targetSnapshot.id()
      sql("REFRESH MATERIALIZED VIEW pose_mv")
      assert(targetSnapshot.id() == created)
      source.replaceTag("published", second, null)
      sql("REFRESH MATERIALIZED VIEW pose_mv")
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(1, Seq(10)), Row(2, Seq(20))))
      source.replaceTag("published", first, null)
      sql("REFRESH MATERIALIZED VIEW pose_mv")
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(1, Seq(10))))
      assert(targetSnapshot.refreshState().sourceSnapshots().get(source.name()) == first)
    }
  }

  test("read retained tag metadata and historical schema after snapshot expiry") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, payload VARIANT) TBLPROPERTIES ($dataEvolutionOptions)")
      sql("""INSERT INTO events VALUES (1, parse_json('{"x":1.25}'))""")
      val source = table("events")
      val first = source.snapshotManager().latestSnapshot().id()
      source.createTag("published", first)
      sql("ALTER TABLE events ADD COLUMN later STRING")
      sql("""INSERT INTO events VALUES (2, parse_json('{"x":2.5}'), 'new')""")
      source.fileIO().delete(source.snapshotManager().snapshotPath(first), false)
      createView("""SELECT id, array(variant_get(payload, '$.x', 'float'),
        variant_get(payload, '$.missing', 'float')) AS pose
        FROM events VERSION AS OF 'published'""")
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(1, Seq(1.25f, null))))
      val created = targetSnapshot.id()
      sql("REFRESH MATERIALIZED VIEW pose_mv")
      assert(targetSnapshot.id() == created)
      source.deleteTag("published")
      intercept[Exception](sql("REFRESH MATERIALIZED VIEW pose_mv"))
      assert(targetSnapshot.id() == created)
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(1, Seq(1.25f, null))))
    }
  }

  test("refresh a tag aggregate after a deletion and then backwards") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT, v INT) TBLPROPERTIES ($dataEvolutionOptions)")
      insertEvents("(1, 10), (2, 20)")
      val source = table("events")
      val first = source.snapshotManager().latestSnapshot().id()
      source.createTag("published", first)
      createView("SELECT sum(v) AS total FROM events VERSION AS OF 'published'")
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(30L)))
      deleteWithDv(1)
      source.replaceTag("published", source.snapshotManager().latestSnapshot().id(), null)
      sql("REFRESH MATERIALIZED VIEW pose_mv")
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(20L)))
      source.replaceTag("published", first, null)
      sql("REFRESH MATERIALIZED VIEW pose_mv")
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(30L)))
    }
  }

  test("reject snapshot IDs and preserve the result on incompatible tag schema") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT) TBLPROPERTIES ($dataEvolutionOptions)")
      insertEvents("(1)")
      val source = table("events")
      source.createTag("published")
      intercept[IllegalArgumentException] {
        createView("SELECT * FROM events VERSION AS OF 1")
      }
      createView("SELECT * FROM events VERSION AS OF 'published'")
      val created = targetSnapshot.id()
      sql("ALTER TABLE events ADD COLUMN v INT")
      sql("INSERT INTO events VALUES (2, 20)")
      source.replaceTag("published", source.snapshotManager().latestSnapshot().id(), null)
      intercept[Exception](sql("REFRESH MATERIALIZED VIEW pose_mv"))
      assert(targetSnapshot.id() == created)
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(1)))
    }
  }

  test("share a pinned tag across repeated inputs") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT) TBLPROPERTIES ($dataEvolutionOptions)")
      insertEvents("(1)")
      val source = table("events")
      source.createTag("published")
      insertEvents("(2)")
      createView(
        "SELECT id FROM events VERSION AS OF 'published' UNION ALL " +
          "SELECT id FROM events VERSION AS OF 'published'")
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(1), Row(1)))
      source.replaceTag("published", source.snapshotManager().latestSnapshot().id(), null)
      sql("REFRESH MATERIALIZED VIEW pose_mv")
      checkAnswer(sql("SELECT * FROM pose_mv"), Seq(Row(1), Row(1), Row(2), Row(2)))
    }
  }

  test("reject mixed selectors for repeated inputs") {
    withTable("events", "pose_mv") {
      sql(s"CREATE TABLE events (id INT) TBLPROPERTIES ($dataEvolutionOptions)")
      insertEvents("(1)")
      table("events").createTag("published")
      intercept[IllegalArgumentException] {
        createView(
          "SELECT id FROM events UNION ALL SELECT id FROM events VERSION AS OF 'published'")
      }
    }
  }
}
