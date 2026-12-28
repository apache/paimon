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

package org.apache.paimon.spark.procedure

import org.apache.paimon.spark.PaimonSparkTestBase

import org.apache.spark.sql.Row

class ReplaceByKeysProcedureSpark32Test extends PaimonSparkTestBase {

  test("replace_by_keys runs in Spark 3.2 without ListQuery binary linkage error") {
    withTable("target", "source") {
      sql("""
            |CREATE TABLE target (id INT, value STRING)
            |TBLPROPERTIES ('data-evolution.enabled'='true', 'row-tracking.enabled'='true',
            | 'deletion-vectors.enabled'='true', 'write-only'='true')
            |""".stripMargin)
      sql("INSERT INTO target VALUES (1, 'old-1'), (2, 'keep-2')")
      sql("CREATE TABLE source (id INT, value STRING)")
      sql("INSERT INTO source VALUES (1, 'new-1'), (3, 'new-3')")

      sql("""
            |CALL sys.replace_by_keys(
            | table => 'target',
            | source_query => 'SELECT id, value FROM source',
            | key_columns => array('id'))
            |""".stripMargin)

      checkAnswer(
        sql("SELECT id, value FROM target ORDER BY id"),
        Seq(Row(1, "new-1"), Row(2, "keep-2"), Row(3, "new-3")))
    }
  }
}
