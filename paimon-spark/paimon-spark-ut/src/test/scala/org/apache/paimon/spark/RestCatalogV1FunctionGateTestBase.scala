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

package org.apache.paimon.spark

import org.apache.paimon.spark.catalog.SupportV1Function

import org.apache.spark.SparkConf
import org.apache.spark.sql.Row

/**
 * v1 functions require Spark 3.4+, so the REST catalog must still initialize and serve tables on
 * older Spark with v1 functions force-disabled, even when the option is explicitly on.
 */
abstract class RestCatalogV1FunctionGateTestBase extends PaimonSparkTestWithRestCatalogBase {

  override protected def sparkConf: SparkConf = {
    super.sparkConf.set("spark.sql.catalog.paimon.v1Function.enabled", "true")
  }

  test("REST catalog initializes with v1 function disabled") {
    val catalog =
      spark.sessionState.catalogManager.catalog("paimon").asInstanceOf[SupportV1Function]
    assert(!catalog.v1FunctionEnabled())

    withTable("paimon.sales.smoke") {
      sql("CREATE TABLE paimon.sales.smoke (id INT, v STRING)")
      sql("INSERT INTO paimon.sales.smoke VALUES (1, 'a'), (2, 'b')")
      checkAnswer(
        sql("SELECT id, v FROM paimon.sales.smoke ORDER BY id"),
        Seq(Row(1, "a"), Row(2, "b")))
    }
  }
}
