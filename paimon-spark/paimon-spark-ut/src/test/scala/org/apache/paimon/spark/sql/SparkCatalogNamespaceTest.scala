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

import org.apache.paimon.spark.{PaimonSparkTestWithRestCatalogBase, SparkCatalog}

import org.apache.spark.SparkConf
import org.apache.spark.sql.Row

/** Check how procedures and table functions resolve database names. */
class SparkCatalogNamespaceTest extends PaimonSparkTestWithRestCatalogBase {

  override protected def sparkConf: SparkConf = {
    super.sparkConf
      .set("spark.sql.catalog.fs", classOf[SparkCatalog].getName)
      .set("spark.sql.catalog.fs.warehouse", tempDBDir.getCanonicalPath + "/fs")
  }

  test("presigned URL source accepts the owning catalog with different case") {
    checkAnswer(
      sql(
        "SELECT sys.try_descriptor_to_presigned_url('PAIMON.sales.orders', CAST(NULL AS BINARY), INTERVAL '1' SECOND)"),
      Row(null))
  }

  test("orphan cleanup accepts a literal database name containing a hyphen") {
    sql("CREATE NAMESPACE fs.`sales-cn`")
    sql("CREATE TABLE fs.`sales-cn`.orders (id INT) USING paimon")
    Seq("remove_orphan_files", "remove_orphan_blobs").foreach {
      procedure =>
        checkAnswer(
          sql(s"CALL fs.sys.$procedure(table => 'sales-cn.*', dry_run => true, mode => 'local')"),
          Row(0L, 0L))
    }
  }

  test("two-part procedure and function arguments always include a database") {
    sql("CREATE NAMESPACE fs.paimon")
    sql("CREATE TABLE fs.paimon.orders (id INT) USING paimon TBLPROPERTIES ('bucket'='-1')")
    sql("INSERT INTO fs.paimon.orders VALUES (23)")
    sql("USE fs.paimon")
    try {
      checkAnswer(sql("SELECT * FROM paimon_incremental_query('paimon.orders', '0', '1')"), Row(23))
      checkAnswer(
        sql(
          "SELECT sys.try_descriptor_to_presigned_url('paimon.orders', CAST(NULL AS BINARY), INTERVAL '1' SECOND)"),
        Row(null))
      sql("CALL sys.remove_orphan_files(table => 'paimon.*', dry_run => true, mode => 'local')")
        .collect()
      sql(
        "CALL sys.remove_orphan_files(table => 'paimon.orders', dry_run => true, mode => 'local')")
        .collect()
    } finally {
      sql("USE paimon.default")
    }
  }
}
