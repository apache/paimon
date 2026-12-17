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

/** Spark 3.2 stores the catalog and namespace directly in CreateNamespace. */
class CreateNamespaceCompatibilityTest extends PaimonSparkTestWithRestCatalogBase {

  override protected def sparkConf: SparkConf = {
    super.sparkConf
      .set("spark.sql.catalog.fs", classOf[SparkCatalog].getName)
      .set("spark.sql.catalog.fs.warehouse", tempDBDir.getCanonicalPath + "/fs")
  }

  test("resolve an aggregate in a stored REST view on Spark 3.2") {
    sql("CREATE NAMESPACE paimon.stats.cn")
    sql("CREATE TABLE paimon.stats.cn.t (id INT) USING paimon")
    sql("USE paimon.stats.cn")
    sql("CREATE VIEW totals AS SELECT count(*) AS n FROM t")
    sql("USE paimon.default")
    checkAnswer(sql("SELECT * FROM paimon.stats.cn.totals"), Row(0L))
  }

  test("create a database using Spark 3.2's namespace command") {
    sql("CREATE NAMESPACE fs.ordinary")
    checkAnswer(sql("SHOW NAMESPACES IN fs LIKE 'ordinary'"), Row("ordinary"))
    sql("CREATE NAMESPACE paimon.region.cn")
    sql("USE spark_catalog.default")
    assert(sql("SHOW VIEWS IN paimon.region").collect().isEmpty)
    sql("USE paimon.region")
    assert(sql("SHOW VIEWS").collect().isEmpty)
    sql("USE paimon.default")
    sql("CREATE NAMESPACE IF NOT EXISTS paimon.region")
    assert(paimonCatalog.listDatabases().contains("region"))
    checkAnswer(sql("SHOW NAMESPACES IN paimon.region"), Row("region.cn"))
  }
}
