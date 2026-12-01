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
import org.apache.paimon.fs.Path
import org.apache.paimon.schema.{FileSystemSchemaManager, Schema}
import org.apache.paimon.spark.PaimonSparkTestWithRestCatalogBase
import org.apache.paimon.types.DataTypes

import org.apache.spark.sql.Row

class DataEvolutionMaterializedSourceBindingTest extends PaimonSparkTestWithRestCatalogBase {

  test("rebuild when external tables exchange names without changing snapshots") {
    withTable("a", "b", "swap_tmp", "mv") {
      for ((name, value) <- Seq("a" -> 1, "b" -> 2)) {
        val path = new Path(tempDBDir.toURI.toString, s"external-$name")
        val schema = Schema
          .newBuilder()
          .column("id", DataTypes.INT())
          .option("path", path.toString)
          .option("row-tracking.enabled", "true")
          .option("data-evolution.enabled", "true")
          .option("write-only", "true")
          .build()
        new FileSystemSchemaManager(fileIO, path).createTable(schema, true)
        paimonCatalog.createTable(Identifier.create(dbName0, name), schema, false)
        sql(s"INSERT INTO $name VALUES ($value)")
      }
      sql("""CREATE MATERIALIZED VIEW mv AS
            |SELECT id + 100 AS id FROM a UNION ALL SELECT id FROM b
            |UNION ALL SELECT id + 1000 AS id FROM a""".stripMargin)
      val previous = loadTable("mv").snapshotManager().latestSnapshot()
      checkAnswer(sql("SELECT id FROM mv"), Seq(Row(2), Row(101), Row(1001)))

      sql("ALTER TABLE a RENAME TO swap_tmp")
      sql("ALTER TABLE b RENAME TO a")
      sql("ALTER TABLE swap_tmp RENAME TO b")
      sql("REFRESH MATERIALIZED VIEW mv")
      checkAnswer(sql("SELECT id FROM mv"), Seq(Row(1), Row(102), Row(1002)))
      val refreshed = loadTable("mv").snapshotManager().latestSnapshot()
      assert(refreshed.id() == previous.id() + 1)
      assert(
        refreshed.refreshState().sourceSnapshots() == previous.refreshState().sourceSnapshots())
      assert(
        refreshed.refreshState().sourceSnapshotUuids() ==
          previous.refreshState().sourceSnapshotUuids())
      val a = loadTable("a").uuid() + "@main"
      val b = loadTable("b").uuid() + "@main"
      assert(refreshed.refreshState().sourceBindings().toArray.toSeq == Seq(a, b, a))
    }
  }
}
