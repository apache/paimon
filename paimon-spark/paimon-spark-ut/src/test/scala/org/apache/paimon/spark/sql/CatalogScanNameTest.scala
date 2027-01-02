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

import org.apache.paimon.predicate.VectorSearch
import org.apache.paimon.spark.{PaimonSparkTestBase, SparkCatalog, SparkTable}
import org.apache.paimon.table.VectorSearchTable

import org.apache.spark.sql.Row
import org.apache.spark.sql.execution.datasources.v2.BatchScanExec
import org.apache.spark.sql.util.CaseInsensitiveStringMap

class CatalogScanNameTest extends PaimonSparkTestBase {

  test("scan nodes and descriptions distinguish registrations of the same warehouse") {
    withSparkSQLConf(
      "spark.sql.catalog.other" -> classOf[SparkCatalog].getName,
      "spark.sql.catalog.other.warehouse" -> tempDBDir.getCanonicalPath,
      "spark.sql.adaptive.enabled" -> "false"
    ) {
      withTable("orders") {
        sql("CREATE TABLE orders (id INT) USING paimon")
        sql("INSERT INTO orders VALUES (1)")
        val query = sql("""
                          |SELECT * FROM paimon.test.orders WHERE id > 0
                          |UNION ALL
                          |SELECT * FROM other.test.orders WHERE id > 0
                          |""".stripMargin)
        val scans = query.queryExecution.executedPlan.collect { case s: BatchScanExec => s }
        assert(
          scans.map(_.nodeName).toSet ==
            Set("BatchScan paimon.test.orders", "BatchScan other.test.orders"))
        scans.foreach {
          scan =>
            val name = scan.nodeName.stripPrefix("BatchScan ")
            assert(scan.scan.description().startsWith(s"PaimonScan: [$name]"))
            assert(scan.simpleString(100).contains("DataFilters"))
        }
        checkAnswer(query, Seq(Row(1), Row(1)))
        assert(loadTable("orders").fullName() == "test.orders")
      }
    }
  }

  test("path scans use the table full name without the current catalog") {
    withTable("orders") {
      sql("CREATE TABLE orders (id INT) USING paimon")
      val df = spark.read.format("paimon").load(loadTable("orders").location().toString)
      val scan = df.queryExecution.executedPlan.collectFirst { case s: BatchScanExec => s }.get
      assert(scan.nodeName == "BatchScan test.orders")
      assert(scan.scan.description().startsWith("PaimonScan: [test.orders]"))
    }
  }

  test("local scans, time travel and branch scans preserve the registered name") {
    withTable("orders") {
      sql("CREATE TABLE orders (id INT) USING paimon")
      sql("INSERT INTO orders VALUES (1)")
      assert(
        getScan("SELECT count(*) FROM orders").description() ==
          "PaimonLocalScan: [paimon.test.orders]")
      assert(
        getScan("SELECT * FROM orders VERSION AS OF 1")
          .description()
          .startsWith("PaimonScan: [paimon.test.orders]"))
      loadTable("orders").createBranch("dev")
      assert(
        getScan("SELECT * FROM `orders$branch_dev`")
          .description()
          .startsWith("PaimonScan: [paimon.test.orders$branch_dev]"))
    }
  }

  test("search table wrappers use the same name as the underlying scan") {
    withTable("embeddings") {
      sql("CREATE TABLE embeddings (id INT, v ARRAY<FLOAT>) USING paimon")
      val search = new VectorSearch(Array(0.0f, 1.0f), 2, "v")
      val table = SparkTable(VectorSearchTable.create(loadTable("embeddings"), search))
      val scan = table.newScanBuilder(CaseInsensitiveStringMap.empty()).build()
      assert(table.name == "paimon.test.embeddings")
      assert(scan.description().startsWith(s"PaimonScan: [${table.name}]"))
    }
  }
}
