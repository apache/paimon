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
}
