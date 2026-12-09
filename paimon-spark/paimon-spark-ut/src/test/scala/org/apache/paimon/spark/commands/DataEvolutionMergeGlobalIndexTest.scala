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

package org.apache.paimon.spark.commands

import org.apache.paimon.spark.PaimonSparkTestBase

import org.apache.spark.sql.Row

class DataEvolutionMergeGlobalIndexTest extends PaimonSparkTestBase {

  test("Data Evolution MERGE INTO succeeds on unrelated column after dropping indexed column") {
    withTable("T", "S") {
      sql("""
            |CREATE TABLE T (id INT, name STRING, tag STRING, pt STRING)
            |TBLPROPERTIES (
            |  'bucket' = '-1',
            |  'row-tracking.enabled' = 'true',
            |  'data-evolution.enabled' = 'true',
            |  'global-index.column-update-action' = 'THROW_ERROR')
            |PARTITIONED BY (pt)
            |""".stripMargin)
      sql("INSERT INTO T VALUES (1, 'a', 't1', 'p0'), (2, 'b', 't2', 'p1')")

      sql(
        "CALL sys.create_global_index(table => 'test.T', index_column => 'tag', " +
          "index_type => 'btree')")
      sql("ALTER TABLE T DROP COLUMN tag")

      sql("CREATE TABLE S (id INT, name STRING)")
      sql("INSERT INTO S VALUES (1, 'a_updated')")

      sql("""
            |MERGE INTO T
            |USING S
            |ON T.id = S.id
            |WHEN MATCHED THEN UPDATE SET name = S.name
            |""".stripMargin)

      checkAnswer(
        sql("SELECT id, name, pt FROM T ORDER BY id"),
        Seq(Row(1, "a_updated", "p0"), Row(2, "b", "p1")))
    }
  }

  test("Data Evolution MERGE INTO detects indexed column update case-insensitively") {
    withTable("T", "S") {
      sql("""
            |CREATE TABLE T (id INT, name STRING, pt STRING)
            |TBLPROPERTIES (
            |  'bucket' = '-1',
            |  'row-tracking.enabled' = 'true',
            |  'data-evolution.enabled' = 'true',
            |  'global-index.column-update-action' = 'THROW_ERROR')
            |PARTITIONED BY (pt)
            |""".stripMargin)
      sql("INSERT INTO T VALUES (1, 'a', 'p0'), (2, 'b', 'p1')")

      sql(
        "CALL sys.create_global_index(table => 'test.T', index_column => 'name', " +
          "index_type => 'btree')")

      sql("CREATE TABLE S (id INT, name STRING)")
      sql("INSERT INTO S VALUES (1, 'a_updated')")

      val err = intercept[RuntimeException] {
        sql("""
              |MERGE INTO T
              |USING S
              |ON T.id = S.id
              |WHEN MATCHED THEN UPDATE SET NAME = S.name
              |""".stripMargin)
      }
      assert(
        err.getMessage.contains(
          "MergeInto: update columns contain globally indexed columns, not supported now."))

      sql(
        "ALTER TABLE T SET TBLPROPERTIES ('global-index.column-update-action' = 'DROP_PARTITION_INDEX')")
      sql("""
            |MERGE INTO T
            |USING S
            |ON T.id = S.id
            |WHEN MATCHED THEN UPDATE SET NAME = S.name
            |""".stripMargin)

      val remaining = loadTable("T").store().newIndexFileHandler().scan("btree")
      assert(remaining.size() == 1)
      assert(remaining.get(0).partition().getString(0).toString == "p1")
      checkAnswer(
        sql("SELECT id, name, pt FROM T ORDER BY id"),
        Seq(Row(1, "a_updated", "p0"), Row(2, "b", "p1")))
    }
  }

  test("Data Evolution MERGE INTO handles composite index with dropped extra column") {
    withTable("T", "S", "S_TAG") {
      sql("""
            |CREATE TABLE T (id INT, name STRING, tag STRING, pt STRING)
            |TBLPROPERTIES (
            |  'bucket' = '-1',
            |  'row-tracking.enabled' = 'true',
            |  'data-evolution.enabled' = 'true',
            |  'global-index.column-update-action' = 'THROW_ERROR')
            |PARTITIONED BY (pt)
            |""".stripMargin)
      sql("INSERT INTO T VALUES (1, 'a', 't1', 'p0'), (2, 'b', 't2', 'p1')")

      sql(
        "CALL sys.create_global_index(table => 'test.T', index_column => 'name,tag', " +
          "index_type => 'btree')")
      sql("ALTER TABLE T DROP COLUMN tag")

      sql("CREATE TABLE S (id INT, name STRING)")
      sql("INSERT INTO S VALUES (1, 'a_updated')")

      val err = intercept[RuntimeException] {
        sql("""
              |MERGE INTO T
              |USING S
              |ON T.id = S.id
              |WHEN MATCHED THEN UPDATE SET name = S.name
              |""".stripMargin)
      }
      assert(
        err.getMessage.contains(
          "MergeInto: update columns contain globally indexed columns, not supported now."))
      assert(err.getMessage.contains("Conflicted columns: [name]"))

      // Re-adding a column with the same name allocates a fresh field ID that does not match
      // the dropped field ID stored in the historical composite index.
      sql("ALTER TABLE T ADD COLUMN tag STRING")
      sql("CREATE TABLE S_TAG (id INT, tag STRING)")
      sql("INSERT INTO S_TAG VALUES (1, 't_new')")
      sql("""
            |MERGE INTO T
            |USING S_TAG
            |ON T.id = S_TAG.id
            |WHEN MATCHED THEN UPDATE SET tag = S_TAG.tag
            |""".stripMargin)

      // DROP_PARTITION_INDEX should also cleanly drop only the affected partition index without
      // choking on the dropped extra column ID.
      sql(
        "ALTER TABLE T SET TBLPROPERTIES ('global-index.column-update-action' = 'DROP_PARTITION_INDEX')")
      sql("""
            |MERGE INTO T
            |USING S
            |ON T.id = S.id
            |WHEN MATCHED THEN UPDATE SET name = S.name
            |""".stripMargin)

      val remaining = loadTable("T").store().newIndexFileHandler().scan("btree")
      assert(remaining.size() == 1)
      assert(remaining.get(0).partition().getString(0).toString == "p1")
      checkAnswer(
        sql("SELECT id, name, tag, pt FROM T ORDER BY id"),
        Seq(Row(1, "a_updated", "t_new", "p0"), Row(2, "b", null, "p1")))
    }
  }
}
