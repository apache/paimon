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
import org.apache.paimon.spark.{PaimonSparkTestWithRestCatalogBase, SparkCatalog}

import org.apache.spark.sql.Row

/** REST view behavior shared by all supported Spark versions, including Spark 3.2 and 3.3. */
abstract class RestViewCompatibilityTestBase extends PaimonSparkTestWithRestCatalogBase {

  test("equivalent REST host names cannot hide recursive replacements") {
    sql("CREATE NAMESPACE paimon.uri_alias.cn")
    sql("USE paimon.uri_alias.cn")
    sql("CREATE VIEW saved AS SELECT 11 AS id")
    val alias = spark.sparkContext.getConf.getAllWithPrefix("spark.sql.catalog.paimon.").map {
      case (key, value) =>
        val option = if (key == "uri") value.replace("localhost", "LOCALHOST") else value
        s"spark.sql.catalog.same_rest.$key" -> option
    }
    withSparkSQLConf(
      (alias :+ ("spark.sql.catalog.same_rest" -> classOf[SparkCatalog].getName)): _*) {
      val query = "SELECT * FROM same_rest.uri_alias.cn.saved"
      checkAnswer(sql(query), Row(11))
      Seq(
        s"CREATE OR REPLACE VIEW saved AS $query",
        s"CALL sys.alter_view_dialect('saved', 'update', 'spark', '$query')"
      ).foreach {
        statement =>
          assert(intercept[IllegalArgumentException] {
            sql(statement).collect()
          }.getMessage.contains("Recursive Paimon view"))
          checkAnswer(sql("SELECT * FROM saved"), Row(11))
      }
    }
    sql("USE paimon.default")
  }

  test("ANSI reserved namespace and column names survive view expansion and replay") {
    withSparkSQLConf(
      "spark.sql.ansi.enabled" -> "true",
      "spark.sql.ansi.enforceReservedKeywords" -> "true") {
      sql("CREATE NAMESPACE paimon.ansi_db.`order`")
      sql("USE paimon.ansi_db.`order`")
      sql("CREATE TABLE t (id INT) USING paimon")
      sql("INSERT INTO t VALUES (11)")
      sql("CREATE VIEW saved (`from`) AS SELECT * FROM t")
      sql("CREATE VIEW changes AS SELECT * FROM paimon_incremental_query('t', '0', '1')")
      sql("USE paimon.default")
      Seq("saved", "changes").foreach {
        view =>
          val name = "paimon.ansi_db.`order`." + view
          checkAnswer(sql(s"SELECT * FROM $name"), Row(11))
          val ddl = sql(s"SHOW CREATE TABLE $name").head().getString(0)
          sql(s"DROP VIEW $name")
          sql(ddl)
          checkAnswer(sql(s"SELECT * FROM $name"), Row(11))
      }
    }
  }

  test("SHOW CREATE round trips escaped view and column comments") {
    sql("CREATE NAMESPACE paimon.comments.cn")
    val name = "paimon.comments.cn.saved"
    sql("""CREATE VIEW paimon.comments.cn.saved (num COMMENT 'owner\'s id')
          |COMMENT 'owner\'s orders' AS SELECT 11 AS id""".stripMargin)
    val ddl = sql(s"SHOW CREATE TABLE $name").head().getString(0)
    sql(s"DROP VIEW $name")
    sql(ddl)
    val view = paimonCatalog.getView(Identifier.create("comments.cn", "saved"))
    assert(view.comment().get() == "owner's orders")
    assert(view.rowType().getFields.get(0).description() == "owner's id")
    checkAnswer(sql(s"SELECT * FROM $name"), Row(11))
  }

  if (org.apache.spark.SPARK_VERSION < "3.4") {
    test("reject a catalog generator binding that requires a newer Spark version") {
      sql("CREATE NAMESPACE paimon.generators_compat.cn")
      val ddl =
        """CREATE VIEW paimon.generators_compat.cn.saved
          |TBLPROPERTIES ('spark.view.generators'='[["`explode`","paimon","sales.cn"]]')
          |AS SELECT x FROM (SELECT 11 AS id) LATERAL VIEW explode(array(id)) e AS x""".stripMargin
      assert(intercept[IllegalArgumentException](sql(ddl)).getMessage.contains("Spark 3.4"))
    }
  }
}
