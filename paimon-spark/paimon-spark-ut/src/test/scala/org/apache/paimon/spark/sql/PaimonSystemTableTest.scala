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

class PaimonSystemTableTest extends PaimonSparkTestBase {

  test("system table: sort tags table") {
    spark.sql(s"""
                 |CREATE TABLE T (id STRING, name STRING)
                 |USING PAIMON
                 |""".stripMargin)

    spark.sql(s"INSERT INTO T VALUES(1, 'a')")

    spark.sql("CALL paimon.sys.create_tag(table => 'test.T', tag => '2024-10-02')")
    spark.sql("CALL paimon.sys.create_tag(table => 'test.T', tag => '2024-10-01')")
    spark.sql("CALL paimon.sys.create_tag(table => 'test.T', tag => '2024-10-04')")
    spark.sql("CALL paimon.sys.create_tag(table => 'test.T', tag => '2024-10-03')")

    checkAnswer(
      spark.sql("select tag_name from `T$tags`"),
      Row("2024-10-01") :: Row("2024-10-02") :: Row("2024-10-03") :: Row("2024-10-04") :: Nil)
  }

  test("system table: sort partitions table") {
    spark.sql(s"""
                 |CREATE TABLE T (a INT, b STRING,dt STRING,hh STRING)
                 |PARTITIONED BY (dt, hh)
                 |TBLPROPERTIES ('primary-key'='a,dt,hh', 'bucket' = '3')
                 |""".stripMargin)

    spark.sql("INSERT INTO T VALUES(1, 'a', '2024-10-10', '01')")
    spark.sql("INSERT INTO T VALUES(3, 'c', '2024-10-10', '23')")
    spark.sql("INSERT INTO T VALUES(2, 'b', '2024-10-10', '12')")
    spark.sql("INSERT INTO T VALUES(5, 'f', '2024-10-09', '02')")
    spark.sql("INSERT INTO T VALUES(4, 'd', '2024-10-09', '01')")

    checkAnswer(spark.sql("select count(*) from `T$partitions`"), Row(5) :: Nil)
    checkAnswer(
      spark.sql("select partition from `T$partitions`"),
      Row("dt=2024-10-09/hh=01") :: Row("dt=2024-10-09/hh=02") :: Row("dt=2024-10-10/hh=01") :: Row(
        "dt=2024-10-10/hh=12") :: Row("dt=2024-10-10/hh=23") :: Nil
    )
  }

  test("system table: sort buckets table") {
    spark.sql(s"""
                 |CREATE TABLE T (a INT, b STRING,dt STRING,hh STRING)
                 |PARTITIONED BY (dt, hh)
                 |TBLPROPERTIES ('primary-key'='a,dt,hh', 'bucket' = '3')
                 |""".stripMargin)

    spark.sql("INSERT INTO T VALUES(1, 'a', '2024-10-10', '01')")
    spark.sql("INSERT INTO T VALUES(2, 'b', '2024-10-10', '01')")
    spark.sql("INSERT INTO T VALUES(3, 'c', '2024-10-10', '01')")
    spark.sql("INSERT INTO T VALUES(4, 'd', '2024-10-10', '01')")
    spark.sql("INSERT INTO T VALUES(5, 'f', '2024-10-10', '01')")

    checkAnswer(spark.sql("select count(*) from `T$partitions`"), Row(1) :: Nil)
    checkAnswer(
      spark.sql("select partition,bucket from `T$buckets`"),
      Row("{2024-10-10, 01}", 0) :: Row("{2024-10-10, 01}", 1) :: Row("{2024-10-10, 01}", 2) :: Nil)
  }

  test("system table: compare partition ranges as strings") {
    sql("CREATE TABLE T (a INT, pt INT) PARTITIONED BY (pt)")
    sql("INSERT INTO T VALUES (1, 1), (2, 2), (3, 20), (4, 4)")

    checkAnswer(
      sql("SELECT `partition` FROM `T$files` WHERE `partition` BETWEEN '{1}' AND '{3}'"),
      Seq(Row("{1}"), Row("{2}"), Row("{20}")))
  }

  test("system table: date partition table") {
    sql(s"""
           |CREATE TABLE T (a INT, p1 DATE, p2 INT)
           |PARTITIONED BY (p1, p2)
           |""".stripMargin)

    sql("INSERT INTO T VALUES(1, cast('2024-10-10' as date), 1)")
    sql("INSERT INTO T VALUES(2, null, 1)")

    checkAnswer(
      sql("SELECT partition FROM `T$partitions`"),
      Seq(Row("p1=2024-10-10/p2=1"), Row("p1=__DEFAULT_PARTITION__/p2=1")))

    checkAnswer(
      sql("SELECT partition, bucket FROM `T$buckets`"),
      Seq(Row("{2024-10-10, 1}", 0), Row("{null, 1}", 0)))
  }

  test("system table: binlog table") {
    sql("""
          |CREATE TABLE T (a INT, b INT)
          |TBLPROPERTIES ('primary-key'='a', 'changelog-producer' = 'lookup', 'bucket' = '2')
          |""".stripMargin)

    sql("INSERT INTO T VALUES (1, 2)")
    sql("INSERT INTO T VALUES (1, 3)")
    sql("INSERT INTO T VALUES (2, 2)")

    checkAnswer(
      sql("SELECT * FROM `T$binlog`"),
      Seq(Row("+I", Array(1), Array(3)), Row("+I", Array(2), Array(2)))
    )

    checkAnswer(
      sql("SELECT b FROM `T$binlog`"),
      Seq(Row(Array(3)), Row(Array(2)))
    )

    checkAnswer(
      sql("SELECT rowkind, b FROM `T$binlog`"),
      Seq(Row("+I", Array(3)), Row("+I", Array(2)))
    )
  }

  test("system table: snapshots and schemas tables with out-of-range id filter") {
    sql("CREATE TABLE T (a INT, b STRING)")
    sql("INSERT INTO T VALUES (1, 'a')")
    sql("INSERT INTO T VALUES (2, 'b')")

    checkAnswer(sql("SELECT snapshot_id FROM `T$snapshots` WHERE snapshot_id > 2"), Nil)
    checkAnswer(sql("SELECT schema_id FROM `T$schemas` WHERE schema_id > 0"), Nil)

    sql("CALL paimon.sys.expire_snapshots(table => 'test.T', retain_max => 1, retain_min => 1)")
    checkAnswer(sql("SELECT snapshot_id FROM `T$snapshots` WHERE snapshot_id < 2"), Nil)
  }

  test("system table: physical files size table") {
    sql("CREATE TABLE T (id INT)")

    val empty = sql("SELECT * FROM `T$physical_files_size`")
    assert(
      empty.schema.fieldNames.toSeq == Seq(
        "manifest_file_count",
        "manifest_file_size",
        "data_file_count",
        "data_file_size",
        "index_file_count",
        "index_file_size"))
    checkAnswer(empty, Seq(Row(0L, 0L, 0L, 0L, 0L, 0L)))

    sql("INSERT INTO T VALUES (1)")
    val written = sql("SELECT * FROM `T$physical_files_size`").head()
    assert(written.getLong(0) > 0 && written.getLong(2) > 0)

    sql("CALL paimon.sys.create_tag(table => 'test.T', tag => 'base')")
    sql("CALL paimon.sys.create_branch(table => 'test.T', branch => 'feature', tag => 'base')")
    checkAnswer(sql("SELECT * FROM `T$branch_feature$physical_files_size`"), Seq(written))
  }
}
