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

import org.apache.paimon.spark.PaimonSparkTestWithRestCatalogBase
import org.apache.paimon.spark.catalog.SupportView

import org.apache.spark.sql.Row
import org.assertj.core.api.Assertions

class AlterViewDialectProcedureTest extends PaimonSparkTestWithRestCatalogBase {

  test(s"test alter view dialect procedure") {
    val viewName = "view_test"
    spark.sql(s"""
                 |CREATE TABLE T (id INT, name STRING)
                 |""".stripMargin)

    val query = "SELECT * FROM T WHERE `id` > 1";
    spark.sql(s"""
                 |CREATE VIEW $viewName as $query
                 |""".stripMargin)
    val checkViewQuery = (view: String, query: String) =>
      Assertions
        .assertThat(
          spark
            .sql(s"desc extended $view")
            .filter("col_name = 'View Text'")
            .select("data_type")
            .collect()(0)(0))
        .isEqualTo(query)

    checkViewQuery(viewName, query)

    checkAnswer(
      spark.sql(s"CALL sys.alter_view_dialect('$viewName', 'drop', '${SupportView.DIALECT}')"),
      Row(true))

    checkAnswer(
      spark.sql(
        s"CALL sys.alter_view_dialect('$viewName', 'add', '${SupportView.DIALECT}', '$query')"),
      Row(true))

    checkViewQuery(viewName, query)

    val newQuery = "SELECT * FROM T WHERE `id` > 2";

    checkAnswer(
      spark.sql(
        s"CALL sys.alter_view_dialect('$viewName', 'update', '${SupportView.DIALECT}', '$newQuery')"),
      Row(true))

    checkViewQuery(viewName, newQuery)

    checkAnswer(
      spark.sql(s"CALL sys.alter_view_dialect(`view` => '$viewName', `action` => 'drop')"),
      Row(true))

    checkAnswer(
      spark.sql(
        s"CALL sys.alter_view_dialect(`view` => '$viewName', `action` => 'add', `query` => '$query')"),
      Row(true))
    checkViewQuery(viewName, query)

    checkAnswer(
      spark.sql(
        s"CALL sys.alter_view_dialect(`view` => '$viewName', `action` => 'update', `query` => '$newQuery')"),
      Row(true))
    checkViewQuery(viewName, newQuery)
  }

  test("alter the Spark query of a view resolving in its namespace") {
    withTable("T") {
      withView("v") {
        spark.sql("CREATE TABLE T (id INT)")
        spark.sql("INSERT INTO T VALUES (1)")
        spark.sql("CREATE VIEW v AS SELECT * FROM T")
        def referredCatalogs: String =
          spark
            .sql("DESC EXTENDED v")
            .collect()
            .map(_.toString)
            .find(_.contains("View Properties"))
            .get
        assert(referredCatalogs.contains("spark.view.referred-catalogs=[]"))

        // The new query names the catalog paimon, which the view must record to read it.
        val query = "SELECT * FROM paimon.test.T"
        checkAnswer(
          spark.sql(s"CALL sys.alter_view_dialect('v', 'update', 'spark', '$query')"),
          Row(true))
        assert(referredCatalogs.contains("""spark.view.referred-catalogs=["paimon"]"""))
        checkAnswer(spark.sql("SELECT * FROM v"), Row(1))

        // Dropping the Spark query brings back the default one.
        checkAnswer(spark.sql("CALL sys.alter_view_dialect('v', 'drop', 'spark')"), Row(true))
        assert(referredCatalogs.contains("spark.view.referred-catalogs=[]"))
        checkAnswer(spark.sql("SELECT * FROM v"), Row(1))

        // As in CREATE VIEW, such a view cannot read a temporary view.
        withTempView("tmp") {
          spark.sql("SELECT 2 AS id").createOrReplaceTempView("tmp")
          val error = intercept[Exception] {
            spark.sql("CALL sys.alter_view_dialect('v', 'update', 'spark', 'SELECT * FROM tmp')")
          }
          assert(error.getMessage.contains("cannot read the temporary view tmp"), error.getMessage)
        }
      }
    }
  }
}
