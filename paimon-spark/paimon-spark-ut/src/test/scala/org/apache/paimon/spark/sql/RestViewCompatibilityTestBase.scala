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

import org.apache.spark.sql.{Row, SparkSession}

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

  protected def preferSessionFunctions(reader: SparkSession, namespace: String): Unit = {
    reader.sql(s"USE $namespace")
    // Spark 4.2 searches system.builtin first by default. Exercise a real session override.
    if (org.apache.spark.SPARK_VERSION >= "4.2") {
      reader.conf.set("spark.sql.path.enabled", "true")
      reader.sql(s"SET PATH = system.session, system.builtin, $namespace")
    }
  }

  test("higher-order builtins keep their lambda bindings under temporary overrides") {
    sql("CREATE NAMESPACE paimon.lambdas.cn")
    sql("USE paimon.lambdas.cn")
    sql("CREATE TABLE t (id INT) USING paimon")
    sql("INSERT INTO t VALUES (11)")
    sql(
      """CREATE VIEW saved AS
        |SELECT transform(filter(array(id, -1), x -> x > 0), x -> x + 1) AS v FROM t""".stripMargin)
    val reader = spark.newSession()
    preferSessionFunctions(reader, "paimon.lambdas.cn")
    reader.udf.register("transform", (i: Int) => i + 100)
    reader.udf.register("filter", (i: Int) => i + 100)
    checkAnswer(reader.sql("SELECT transform(11), filter(11)"), Row(111, 111))
    checkAnswer(reader.sql("SELECT * FROM paimon.lambdas.cn.saved"), Row(Seq(12)))
    sql("USE paimon.default")
  }

  test("temporary overrides of builtins cannot change persistent views") {
    sql("CREATE NAMESPACE paimon.builtins.cn")
    sql("USE paimon.builtins.cn")
    sql("CREATE TABLE t (id INT) USING paimon")
    sql("INSERT INTO t VALUES (11)")
    sql("CREATE VIEW saved AS SELECT abs(id) AS v FROM t")
    sql("CREATE VIEW totals AS SELECT sum(DISTINCT id) FILTER (WHERE id > 0) AS v FROM t")
    sql("CREATE VIEW expanded AS SELECT x FROM t LATERAL VIEW explode(array(id)) e AS x")
    val reader = spark.newSession()
    preferSessionFunctions(reader, "paimon.builtins.cn")
    reader.udf.register("abs", (i: Int) => i + 100)
    reader.udf.register("sum", (i: Int) => i + 100)
    reader.udf.register("explode", (i: Int) => i + 100)
    checkAnswer(reader.sql("SELECT abs(id) FROM t"), Row(111))
    checkAnswer(reader.sql("SELECT * FROM saved"), Row(11))
    checkAnswer(reader.sql("SELECT * FROM totals"), Row(11L))
    checkAnswer(reader.sql("SELECT * FROM expanded"), Row(11))
    Seq(
      "CREATE VIEW bad AS SELECT abs(id) AS v FROM t",
      "CREATE OR REPLACE VIEW saved AS SELECT ABS(id) AS v FROM t",
      "CALL sys.alter_view_dialect('saved', 'update', 'spark', 'SELECT abs(id) AS v FROM t')"
    ).foreach {
      statement =>
        assert(intercept[IllegalArgumentException] {
          reader.sql(statement).collect()
        }.getMessage.contains("temporary function"))
    }
    checkAnswer(reader.sql("SELECT abs(id) FROM t"), Row(111))
    checkAnswer(sql("SELECT * FROM saved"), Row(11))
    sql("USE paimon.default")
  }

  if (org.apache.spark.SPARK_VERSION >= "3.4") {
    test("a persisted any_value keeps IGNORE NULLS under a temporary override") {
      sql("CREATE NAMESPACE paimon.any_values.cn")
      sql("USE paimon.any_values.cn")
      // The unquoted keyword is parsed directly into an aggregate, bypassing function lookup.
      sql("""CREATE VIEW saved AS SELECT `any_value`(id) IGNORE NULLS AS v
            |FROM VALUES (NULL), (11) AS t(id)""".stripMargin)
      val reader = spark.newSession()
      preferSessionFunctions(reader, "paimon.any_values.cn")
      reader.udf.register("any_value", (i: Int) => i + 100)
      checkAnswer(reader.sql("SELECT `any_value`(11)"), Row(111))
      checkAnswer(reader.sql("SELECT * FROM saved"), Row(11))
      sql("USE paimon.default")
    }
  } else {
    test("reject a catalog generator binding that requires a newer Spark version") {
      sql("CREATE NAMESPACE paimon.generators_compat.cn")
      val ddl =
        """CREATE VIEW paimon.generators_compat.cn.saved
          |TBLPROPERTIES ('spark.view.generators'='[["`explode`","paimon","sales.cn"]]')
          |AS SELECT x FROM (SELECT 11 AS id) LATERAL VIEW explode(array(id)) e AS x""".stripMargin
      assert(intercept[IllegalArgumentException](sql(ddl)).getMessage.contains("Spark 3.4"))
    }
  }

  test("missing catalog cannot redirect a view, TVF or materialized refresh to a local table") {
    sql("CREATE NAMESPACE paimon.regional.sales")
    sql("CREATE NAMESPACE paimon.reports.cn")
    sql("USE paimon.reports.cn")
    val options =
      "TBLPROPERTIES ('row-tracking.enabled'='true','data-evolution.enabled'='true','bucket'='-1')"
    sql(s"CREATE TABLE paimon.regional.sales.orders (id INT) USING paimon $options")
    sql("INSERT INTO paimon.regional.sales.orders VALUES (91), (92)")
    withSparkSQLConf(
      "spark.sql.catalog.regional" -> classOf[SparkCatalog].getName,
      "spark.sql.catalog.regional.warehouse" -> (tempDBDir.getCanonicalPath + "/regional")) {
      sql("CREATE NAMESPACE regional.sales")
      sql(s"CREATE TABLE regional.sales.orders (id INT) USING paimon $options")
      sql("INSERT INTO regional.sales.orders VALUES (31)")
      sql("CREATE VIEW regular AS SELECT * FROM regional.sales.orders")
      sql(
        "CREATE VIEW changes AS SELECT * FROM " +
          "paimon_incremental_query('regional.sales.orders', '0', '1')")
      sql("CREATE VIEW amended AS SELECT 0 AS id")
      sql(
        "CALL sys.alter_view_dialect('amended', 'update', 'spark', " +
          "'SELECT * FROM regional.sales.orders')")
      sql("CREATE MATERIALIZED VIEW stored AS SELECT id FROM regional.sales.orders")
      Seq("regular", "changes", "amended", "stored").foreach {
        name => checkAnswer(sql(s"SELECT * FROM $name"), Row(31))
      }
    }
    val reader = spark.newSession()
    reader.sql("USE paimon.reports.cn")
    reader.sql("INSERT INTO paimon.regional.sales.orders VALUES (93)")
    Seq(
      "SELECT * FROM regular",
      "SELECT * FROM changes",
      "SELECT * FROM amended",
      "REFRESH MATERIALIZED VIEW stored").foreach {
      statement =>
        assert(intercept[Exception] {
          reader.sql(statement).collect()
        }.getMessage.contains("regional"))
    }
    checkAnswer(reader.sql("SELECT * FROM stored"), Row(31))
    val ddl = reader.sql("SHOW CREATE TABLE regular").head().getString(0)
    reader.sql("DROP VIEW regular")
    assert(intercept[Exception](reader.sql(ddl)).getMessage.contains("regional"))
    reader.sql("CALL sys.alter_view_dialect('amended', 'update', 'spark', 'SELECT 7 AS id')")
    checkAnswer(reader.sql("SELECT * FROM amended"), Row(7))
    reader.sql("CALL sys.alter_view_dialect('amended', 'drop', 'spark')")
    checkAnswer(reader.sql("SELECT * FROM amended"), Row(0))
    sql("USE paimon.default")
  }
}
