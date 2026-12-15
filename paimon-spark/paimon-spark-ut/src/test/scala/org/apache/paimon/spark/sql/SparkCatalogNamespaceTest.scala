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
import org.apache.paimon.data.BlobViewStruct
import org.apache.paimon.fs.Path
import org.apache.paimon.spark.{PaimonSparkTestWithRestCatalogBase, SparkCatalog}
import org.apache.paimon.table.FileStoreTable

import org.apache.spark.SparkConf
import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.analysis.{NamespaceAlreadyExistsException, NoSuchNamespaceException}

/** REST catalogs expose dotted database names as nested Spark namespaces. */
class SparkCatalogNamespaceTest extends RestViewCompatibilityTestBase {

  override protected def sparkConf: SparkConf = {
    val conf = super.sparkConf
    conf.getAllWithPrefix("spark.sql.catalog.paimon.").foreach {
      case (key, value) => conf.set(s"spark.sql.catalog.nested.$key", value)
    }
    conf
      .set("spark.sql.catalog.nested", classOf[CountingNamespaceCatalog].getName)
      .set("spark.sql.catalog.nested.defaultDatabase", "org.team")
      .set("spark.sql.catalog.fs", classOf[SparkCatalog].getName)
      .set("spark.sql.catalog.fs.warehouse", tempDBDir.getCanonicalPath + "/fs")
  }

  test("REST resolves nested and quoted database names without additional configuration") {
    sql("CREATE NAMESPACE nested.sales.cn")
    sql("CREATE TABLE nested.sales.cn.orders (id INT) USING paimon")
    sql("INSERT INTO nested.sales.cn.orders VALUES (7)")
    checkAnswer(sql("SELECT * FROM paimon.sales.cn.orders"), Row(7))
    checkAnswer(sql("SELECT * FROM paimon.`sales.cn`.orders"), Row(7))
    val id = Identifier.create("sales.cn", "orders")
    val table = paimonCatalog.getTable(id)
    assert(table.identifier() == id)
    assert(paimonCatalog.getTableById(table.uuid()).identifier() == id)
    assert(paimonCatalog.listTables("sales.cn").contains("orders"))
    checkAnswer(
      sql(
        "SELECT table_name, record_count FROM nested.sys.tables WHERE database_name = 'sales.cn'"),
      Row("orders", 1L))
    sql("USE nested.sales.cn")
    checkAnswer(sql("SELECT * FROM orders"), Row(7))
    checkAnswer(sql("SHOW TABLES"), Row("sales.cn", "orders", false))
    sql("ALTER TABLE orders ADD COLUMN label STRING")
    checkAnswer(sql("SELECT * FROM nested.sales.cn.orders"), Row(7, null))
    sql("USE paimon.default")
    sql("DROP TABLE nested.sales.cn.orders")
    sql("DROP NAMESPACE nested.sales.cn")
  }

  test("filesystem catalogs still require a single database name") {
    assert(intercept[IllegalArgumentException] {
      sql("CREATE NAMESPACE fs.sales.cn")
    }.getMessage.contains("only support single namespace"))
  }

  test("use the UUID location returned by REST independently of the database name") {
    sql("CREATE NAMESPACE nested.storage.cn")
    sql("CREATE TABLE nested.storage.cn.orders (id INT) USING paimon")
    sql("USE nested.storage.cn")
    val id = Identifier.create("storage.cn", "orders")
    val table = paimonCatalog.getTable(id).asInstanceOf[FileStoreTable]
    val location = new Path(tempDBDir.getCanonicalPath, table.uuid())
    assert(fileIO.rename(table.location(), location))
    val options = new java.util.HashMap[String, String](table.schema().options())
    options.put("path", location.toString)
    restCatalogServer.setTableSchema(id, table.schema().copy(options))
    paimonCatalog.invalidateTable(id)
    assert(paimonCatalog.getTable(id).asInstanceOf[FileStoreTable].location() == location)

    sql("INSERT INTO nested.storage.cn.orders VALUES (11)")
    checkAnswer(sql("SELECT * FROM nested.storage.cn.orders"), Row(11))
    sql("USE paimon.default")
  }

  test("list distinct immediate children including implicit parents and physical databases") {
    def roots = sql("SHOW NAMESPACES IN nested").collect().map(_.getString(0)).toList.sorted
    val previous = roots
    sql("CREATE NAMESPACE paimon.`region.asia.east`")
    sql("CREATE NAMESPACE nested.region.asia.west")
    sql("CREATE NAMESPACE nested.region.europe")
    sql("CREATE NAMESPACE nested.region2.asia")
    assert(roots == (previous ++ List("region", "region2")).sorted)
    checkAnswer(
      sql("SHOW NAMESPACES IN nested.region"),
      Seq(Row("region.asia"), Row("region.europe")))
    sql("USE nested.region.asia")
    assert(sql("SHOW TABLES").collect().isEmpty)
    checkAnswer(
      sql("SHOW NAMESPACES IN nested.region.asia"),
      Seq(Row("region.asia.east"), Row("region.asia.west")))
    assert(sql("SHOW NAMESPACES IN nested.region.europe").collect().isEmpty)
    intercept[NoSuchNamespaceException] {
      sql("SHOW NAMESPACES IN nested.region.missing").collect()
    }
    sql("USE paimon.default")
    sql("DROP NAMESPACE nested.region.asia.east")
    sql("DROP NAMESPACE nested.region.asia.west")
    checkAnswer(sql("SHOW NAMESPACES IN nested.region"), Row("region.europe"))
  }

  test("rename resolves unqualified and catalog-qualified targets and rejects other catalogs") {
    sql("CREATE NAMESPACE nested.dept.team")
    sql("CREATE NAMESPACE nested.dept.archive")
    sql("CREATE TABLE nested.dept.team.t (id INT) USING paimon")
    sql("INSERT INTO nested.dept.team.t VALUES (1)")
    sql("USE nested.dept.team")
    sql("ALTER TABLE t RENAME TO t2")
    sql("ALTER TABLE nested.dept.team.t2 RENAME TO dept.archive.t3")
    checkAnswer(sql("SELECT * FROM paimon.`dept.archive`.t3"), Row(1))
    sql("ALTER TABLE dept.archive.t3 RENAME TO nested.dept.team.t4")
    assert(intercept[IllegalArgumentException] {
      sql("ALTER TABLE t4 RENAME TO paimon.default.t5")
    }.getMessage.contains("Only supports operations within the same catalog"))
    assert(intercept[IllegalArgumentException] {
      sql("ALTER TABLE t4 RENAME TO dept.missing.t5")
    }.getMessage.contains("Target namespace does not exist"))
    checkAnswer(sql("SELECT * FROM paimon.`dept.team`.t4"), Row(1))
    checkAnswer(sql("SHOW TABLES IN nested.dept.team"), Row("dept.team", "t4", false))
  }

  test("an implicit parent can become a database without losing its children") {
    sql("CREATE NAMESPACE nested.retail.asia.cn")
    sql("USE spark_catalog.default")
    assert(sql("SHOW VIEWS IN nested.retail.asia").collect().isEmpty)
    assert(
      sql("SHOW USER FUNCTIONS IN nested.retail.asia LIKE 'missing_function'").collect().isEmpty)
    sql("USE nested.retail.asia")
    assert(sql("SHOW TABLES").collect().isEmpty)
    assert(sql("SHOW VIEWS").collect().isEmpty)
    assert(sql("SHOW USER FUNCTIONS LIKE 'missing_function'").collect().isEmpty)
    sql("CREATE NAMESPACE nested.retail.asia WITH DBPROPERTIES ('region'='east')")
    assert(paimonCatalog.getDatabase("retail.asia").options().get("region") == "east")
    sql("CREATE TABLE orders (id INT) USING paimon")
    val catalog =
      spark.sessionState.catalogManager.catalog("nested").asInstanceOf[CountingNamespaceCatalog]
    val before = catalog.createCalls
    sql("CREATE NAMESPACE IF NOT EXISTS nested.retail")
    assert(catalog.createCalls == before + 1)
    sql("CREATE NAMESPACE IF NOT EXISTS nested.retail")
    assert(catalog.createCalls == before + 1)
    intercept[NamespaceAlreadyExistsException] {
      sql("CREATE NAMESPACE nested.retail")
    }
    sql("CREATE TABLE nested.retail.summary (id INT) USING paimon")
    checkAnswer(sql("SHOW NAMESPACES IN nested.retail.asia"), Row("retail.asia.cn"))
    checkAnswer(sql("SHOW TABLES IN nested.retail"), Row("retail", "summary", false))
    sql("USE paimon.default")
  }

  test("distinguish qualified rename targets from an identical source namespace") {
    sql("CREATE NAMESPACE nested.nested.archive")
    sql("CREATE NAMESPACE nested.archive")
    sql("CREATE TABLE nested.nested.archive.t (id INT) USING paimon")
    sql("ALTER TABLE nested.nested.archive.t RENAME TO t2")
    sql("ALTER TABLE nested.nested.archive.t2 RENAME TO nested.archive.t3")
    checkAnswer(sql("SHOW TABLES IN nested.archive"), Row("archive", "t3", false))
    sql("CREATE NAMESPACE nested.paimon.default")
    sql("CREATE TABLE nested.paimon.default.t (id INT) USING paimon")
    intercept[IllegalArgumentException] {
      sql("ALTER TABLE nested.paimon.default.t RENAME TO paimon.default.t2")
    }
    sql("ALTER TABLE nested.paimon.default.t RENAME TO t2")
    checkAnswer(sql("SHOW TABLES IN nested.paimon.default"), Row("paimon.default", "t2", false))
  }

  test("V1 functions keep the entire namespace on create and drop") {
    sql("CREATE NAMESPACE paimon.east")
    sql("CREATE NAMESPACE paimon.market.east")
    sql("USE paimon.market.east")
    val udf = "org.apache.hadoop.hive.ql.udf.generic.GenericUDFAbs"
    sql(s"CREATE FUNCTION paimon.east.same_name AS '$udf'")
    sql(s"CREATE FUNCTION same_name AS '$udf'")
    assert(paimonCatalog.listFunctions("market.east").contains("same_name"))
    sql("DROP FUNCTION paimon.market.east.same_name")
    assert(paimonCatalog.listFunctions("market.east").isEmpty)
    sql("DROP FUNCTION IF EXISTS same_name")
    assert(paimonCatalog.listFunctions("east").contains("same_name"))
    sql("USE paimon.default")
  }

  test("table functions and views resolve the same nested table across USE") {
    sql("CREATE NAMESPACE paimon.metrics")
    sql("CREATE NAMESPACE paimon.metrics.eu")
    Seq(("metrics", 77), ("metrics.eu", 11)).foreach {
      case (db, id) =>
        sql(s"CREATE TABLE paimon.$db.t (id INT) USING paimon TBLPROPERTIES ('bucket'='-1')")
        sql(s"INSERT INTO paimon.$db.t VALUES ($id)")
    }
    sql("USE paimon.metrics.eu")
    Seq("t", "metrics.eu.t", "paimon.metrics.eu.t").foreach {
      name =>
        checkAnswer(sql(s"SELECT * FROM paimon_incremental_query('$name', '0', '1')"), Row(11))
    }
    Seq("metrics.eu.t", "paimon.metrics.eu.t").foreach {
      name =>
        checkAnswer(
          sql(
            s"SELECT sys.try_descriptor_to_presigned_url('$name', CAST(NULL AS BINARY), INTERVAL '1' SECOND)"),
          Row(null))
    }
    sql("CREATE VIEW daily AS SELECT * FROM t WHERE id IN (SELECT id FROM t)")
    sql(
      "CREATE VIEW changes AS SELECT * FROM paimon_incremental_query(concat('metrics.', 'eu.t'), '0', '1')")
    sql(
      "CREATE VIEW source_url AS SELECT sys.try_descriptor_to_presigned_url(" +
        "'metrics.eu.t', CAST(NULL AS BINARY), INTERVAL '1' SECOND) AS url")
    sql("CREATE VIEW paimon.metrics.saved AS SELECT * FROM daily")
    sql("USE paimon.metrics")
    checkAnswer(sql("SELECT * FROM paimon.metrics.eu.daily"), Row(11))
    checkAnswer(sql("SELECT * FROM saved"), Row(11))
    sql("USE spark_catalog.default")
    checkAnswer(sql("SELECT * FROM paimon.metrics.saved"), Row(11))
    checkAnswer(sql("SELECT * FROM paimon.metrics.eu.changes"), Row(11))
    checkAnswer(sql("SELECT * FROM paimon.metrics.eu.source_url"), Row(null))
    sql("USE paimon.default")
  }

  test("a failed catalog load cannot redirect a table function or cleanup to a local database") {
    sql("CREATE NAMESPACE paimon.unavailable.sales")
    sql("CREATE TABLE paimon.unavailable.sales.t (id INT) USING paimon")
    sql("USE paimon.default")
    withSparkSQLConf("spark.sql.catalog.unavailable" -> "missing.FailedCatalog") {
      Seq(
        "SELECT * FROM paimon_incremental_query('unavailable.sales.t', '0', '1')",
        "CALL sys.remove_orphan_files(table => 'unavailable.sales.*', dry_run => true)",
        "CALL sys.remove_orphan_blobs(table => 'unavailable.sales.*', dry_run => true)"
      ).foreach {
        statement =>
          restCatalogServer.clearReceivedHeaders()
          val failure = intercept[Exception](sql(statement).collect())
          assert(failure.getMessage.contains("missing.FailedCatalog"))
          val path = "/v1/paimon/databases/unavailable.sales/tables"
          assert(restCatalogServer.getReceivedHeaders(path).isEmpty)
          assert(restCatalogServer.getReceivedHeaders(path + "/t").isEmpty)
      }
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
    } finally {
      sql("USE paimon.default")
    }
  }

  test("stored view SQL binds table functions and UDFs and round-trips dotted view names") {
    sql("CREATE NAMESPACE paimon.streams")
    sql("CREATE NAMESPACE paimon.streams.eu")
    Seq(("streams", 77), ("streams.eu", 11)).foreach {
      case (db, id) =>
        sql(s"CREATE TABLE paimon.$db.events (id INT) USING paimon TBLPROPERTIES ('bucket'='-1')")
        sql(s"INSERT INTO paimon.$db.events VALUES ($id)")
    }
    val udf = "org.apache.hadoop.hive.ql.udf.generic.GenericUDF"
    sql(s"CREATE FUNCTION paimon.streams.calc AS '${udf}OPNegative'")
    sql(s"CREATE FUNCTION paimon.streams.eu.calc AS '${udf}Abs'")
    sql("USE paimon.streams.eu")
    val name = "paimon.streams.`eu.summary`"
    sql(s"""CREATE VIEW $name AS
           |WITH changed AS (
           | SELECT * FROM paimon_incremental_query('events', '0', '1')
           |)
           |SELECT calc(id) AS value, 'FROM events' AS label FROM changed
           |WHERE id IN (SELECT id FROM events)""".stripMargin)
    sql("USE paimon.streams")
    checkAnswer(sql(s"SELECT * FROM $name"), Row(11, "FROM events"))
    val ddl = sql(s"SHOW CREATE TABLE $name").head().getString(0)
    sql(s"DROP VIEW $name")
    sql("USE spark_catalog.default")
    sql(ddl)
    checkAnswer(sql(s"SELECT * FROM $name"), Row(11, "FROM events"))
    checkAnswer(sql("SHOW VIEWS IN paimon.streams"), Row("streams", "eu.summary", false))
    assert(sql("SHOW VIEWS IN paimon.streams.eu").collect().isEmpty)
    sql("USE paimon.default")
  }

  test("a persistent view cannot depend on temporary functions") {
    sql("CREATE NAMESPACE paimon.temporary.cn")
    sql("USE paimon.temporary.cn")
    val udf = "org.apache.hadoop.hive.ql.udf.generic.GenericUDFAbs"
    sql(s"CREATE FUNCTION my_calc AS '$udf'")
    sql("CREATE VIEW saved AS SELECT 11 AS id")
    spark.udf.register("my_calc", (i: Int) => i + 100)
    try {
      checkAnswer(sql("SELECT my_calc(11)"), Row(111))
      val query = "SELECT my_calc(11) AS id"
      Seq(
        s"CREATE VIEW tmp_ref AS $query",
        "CREATE VIEW dynamic_ref AS SELECT IDENTIFIER(concat('my_', 'calc'))(11) AS id",
        s"CREATE OR REPLACE VIEW saved AS $query",
        s"CALL sys.alter_view_dialect('saved', 'update', 'spark', '$query')"
      ).foreach {
        statement =>
          assert(intercept[IllegalArgumentException] {
            sql(statement).collect()
          }.getMessage.contains("temporary function"))
      }
      sql("CREATE VIEW permanent AS SELECT paimon.temporary.cn.my_calc(-11) AS id")
      sql("CREATE VIEW named_column AS SELECT IDENTIFIER('my_calc') FROM (SELECT 7 AS my_calc)")
    } finally {
      sql("DROP TEMPORARY FUNCTION my_calc")
      sql("USE paimon.default")
    }
    checkAnswer(sql("SELECT * FROM paimon.temporary.cn.saved"), Row(11))
    checkAnswer(sql("SELECT * FROM paimon.temporary.cn.permanent"), Row(11))
    checkAnswer(sql("SELECT * FROM paimon.temporary.cn.named_column"), Row(7))
  }

  test("dynamic system functions keep the source table across USE and DDL replay") {
    sql("CREATE NAMESPACE paimon.dynamicdb")
    sql("CREATE NAMESPACE paimon.dynamicdb.cn")
    Seq("dynamicdb" -> 77, "dynamicdb.cn" -> 11).foreach {
      case (db, pt) =>
        sql(s"CREATE TABLE paimon.$db.t (id INT, pt INT) USING paimon PARTITIONED BY (pt)")
        sql(s"INSERT INTO paimon.$db.t VALUES (1, $pt)")
    }
    sql("USE paimon.dynamicdb.cn")
    val name = "paimon.dynamicdb.cn.saved"
    sql("CREATE VIEW saved AS SELECT IDENTIFIER(concat('sys.', 'max_pt'))('t') AS p")
    sql("""CREATE VIEW wrapped AS
          |SELECT IDENTIFIER('abs')(CAST(IDENTIFIER('sys.max_pt')('t') AS INT)) AS p,
          |       IDENTIFIER('abs')((SELECT max(pt) FROM t)) AS q""".stripMargin)
    sql("CREATE VIEW updated AS SELECT '9' AS p")
    sql("""CALL sys.alter_view_dialect('updated','update','spark',
          |'SELECT IDENTIFIER(\'paimon.sys.max_pt\')(\'t\') AS p')""".stripMargin)
    checkAnswer(sql("SELECT * FROM saved"), Row("11"))
    sql("USE paimon.dynamicdb")
    checkAnswer(sql("SELECT sys.max_pt('t')"), Row("77"))
    checkAnswer(sql(s"SELECT * FROM $name"), Row("11"))
    checkAnswer(sql("SELECT * FROM paimon.dynamicdb.cn.updated"), Row("11"))
    checkAnswer(sql("SELECT * FROM paimon.dynamicdb.cn.wrapped"), Row(11, 11))
    val ddl = sql(s"SHOW CREATE TABLE $name").head().getString(0)
    sql(s"DROP VIEW $name")
    sql(ddl)
    checkAnswer(sql(s"SELECT * FROM $name"), Row("11"))
    sql("USE paimon.default")
  }

  test("dynamic functions resolve a CTE before analyzing and persisting the view") {
    sql("CREATE NAMESPACE paimon.scopes.cn")
    sql("USE paimon.scopes.cn")
    sql("CREATE TABLE a (id STRING) USING paimon")
    sql("INSERT INTO a VALUES ('99')")
    sql("""CREATE VIEW saved AS WITH a AS (SELECT 11 AS id)
          |SELECT IDENTIFIER('abs')((SELECT max(id) FROM a)) AS v""".stripMargin)
    sql("USE paimon.default")
    val result = sql("SELECT * FROM paimon.scopes.cn.saved")
    assert(result.schema.head.dataType == org.apache.spark.sql.types.IntegerType)
    checkAnswer(result, Row(11))
  }

  test("dynamic builtins keep their original definition under temporary overrides") {
    sql("CREATE NAMESPACE paimon.dynamic_builtins.cn")
    sql("USE paimon.dynamic_builtins.cn")
    sql("CREATE VIEW saved AS SELECT IDENTIFIER('abs')(-11) AS v")
    val reader = spark.newSession()
    preferSessionFunctions(reader, "paimon.dynamic_builtins.cn")
    reader.udf.register("abs", (i: Int) => i + 100)
    checkAnswer(reader.sql("SELECT abs(-11)"), Row(89))
    checkAnswer(reader.sql("SELECT * FROM saved"), Row(11))
    assert(intercept[IllegalArgumentException] {
      reader.sql("CREATE VIEW dyn AS SELECT IDENTIFIER('abs')(-11) AS v").collect()
    }.getMessage.contains("temporary function"))
    sql("USE paimon.default")
  }

  test("lateral view generators keep their catalog and namespace after USE and DDL replay") {
    sql("CREATE NAMESPACE paimon.generators")
    sql("CREATE NAMESPACE paimon.generators.cn")
    sql("USE paimon.generators.cn")
    val udf = "org.apache.hadoop.hive.ql.udf.generic.GenericUDTFPosExplode"
    sql(s"CREATE FUNCTION udtf_pos AS '$udf'")
    val view = "paimon.generators.cn.expanded"
    sql(s"""CREATE VIEW $view AS
           |WITH inputs AS (SELECT 11 AS id)
           |SELECT pos, item FROM inputs
           |LATERAL VIEW OUTER udtf_pos(array(id)) e AS pos, item
           |LATERAL VIEW explode(array(item)) f AS other""".stripMargin)
    sql("USE paimon.generators")
    checkAnswer(sql(s"SELECT * FROM $view"), Row(0, 11))
    val ddl = sql(s"SHOW CREATE TABLE $view").head().getString(0)
    sql(s"DROP VIEW $view")
    sql("USE spark_catalog.default")
    sql(ddl)
    checkAnswer(sql(s"SELECT * FROM $view"), Row(0, 11))
    sql("USE paimon.generators")
    sql("""CALL sys.alter_view_dialect('generators.cn.expanded', 'update', 'spark',
          |'SELECT pos, item FROM (SELECT 19 AS id)
          | LATERAL VIEW `generators.cn`.udtf_pos(array(id)) e AS pos, item')""".stripMargin)
    sql("USE spark_catalog.default")
    checkAnswer(sql(s"SELECT * FROM $view"), Row(0, 19))
    sql("USE paimon.generators")
    sql("CALL sys.alter_view_dialect('generators.cn.expanded', 'drop', 'spark')")
    checkAnswer(sql(s"SELECT * FROM $view"), Row(0, 11))
    sql("USE paimon.default")
  }

  test("SHOW CREATE preserves escaped generator bindings") {
    sql("CREATE NAMESPACE paimon.quoted")
    sql("""CREATE NAMESPACE paimon.quoted.`e"u`""")
    sql("""USE paimon.quoted.`e"u`""")
    sql("CREATE FUNCTION pos AS 'org.apache.hadoop.hive.ql.udf.generic.GenericUDTFPosExplode'")
    val view = "paimon.quoted.bound"
    sql(s"""CREATE VIEW $view AS SELECT x FROM (SELECT 7 AS id) t
           |LATERAL VIEW pos(array(id)) e AS p, x""".stripMargin)
    sql("USE spark_catalog.default")
    checkAnswer(sql(s"SELECT * FROM $view"), Row(7))
    val ddl = sql(s"SHOW CREATE TABLE $view").head().getString(0)
    sql(s"DROP VIEW $view")
    sql(ddl)
    checkAnswer(sql(s"SELECT * FROM $view"), Row(7))
    sql("USE paimon.default")
  }

  test("view time travel and IDENTIFIER keep the original table after USE and DDL replay") {
    sql("CREATE NAMESPACE paimon.history")
    sql("CREATE NAMESPACE paimon.history.cn")
    Seq(("history", 77), ("history.cn", 11)).foreach {
      case (db, id) =>
        sql(s"CREATE TABLE paimon.$db.orders (id INT) USING paimon TBLPROPERTIES ('bucket'='-1')")
        sql(s"INSERT INTO paimon.$db.orders VALUES ($id)")
    }
    val sources = Seq(
      "orders VERSION AS OF 1",
      "orders TIMESTAMP AS OF '2100-01-01 00:00:00'",
      "IDENTIFIER('orders')",
      "IDENTIFIER(concat('ord', 'ers'))")
    sources.zipWithIndex.foreach {
      case (source, index) =>
        val name = s"paimon.history.cn.v$index"
        sql("USE paimon.history.cn")
        sql(s"CREATE VIEW $name AS SELECT * FROM $source")
        sql("USE paimon.history")
        checkAnswer(sql(s"SELECT * FROM $name"), Row(11))
        val ddl = sql(s"SHOW CREATE TABLE $name").head().getString(0)
        sql(s"DROP VIEW $name")
        sql("USE spark_catalog.default")
        sql(ddl)
        checkAnswer(sql(s"SELECT * FROM $name"), Row(11))
    }
    sql("USE paimon.default")
  }

  test("recursive IDENTIFIER and temporary references leave the existing view untouched") {
    sql("CREATE NAMESPACE paimon.guard.cn")
    sql("USE paimon.guard.cn")
    sql("CREATE TABLE orders (id INT) USING paimon")
    sql("INSERT INTO orders VALUES (11)")
    sql("CREATE VIEW saved AS SELECT * FROM orders")
    Seq("IDENTIFIER('saved')", "IDENTIFIER(concat('paimon.guard.cn.', 'saved'))").foreach {
      source =>
        assert(intercept[IllegalArgumentException] {
          sql(s"CREATE OR REPLACE VIEW saved AS SELECT * FROM $source")
        }.getMessage.contains("Recursive Paimon view"))
    }
    sql("CREATE TEMP VIEW orders AS SELECT 55 AS id")
    sql("CREATE GLOBAL TEMP VIEW global_orders AS SELECT 66 AS id")
    try {
      checkAnswer(sql("SELECT * FROM orders"), Row(55))
      Seq("orders", "global_temp.global_orders", "IDENTIFIER('orders')").foreach {
        source =>
          assert(intercept[IllegalArgumentException] {
            sql(s"CREATE OR REPLACE VIEW saved AS SELECT * FROM $source")
          }.getMessage.contains("temporary view"))
      }
      checkAnswer(sql("SELECT * FROM saved"), Row(11))
      sql("CREATE VIEW cte_view AS WITH orders AS (SELECT 99 AS id) SELECT * FROM orders")
      checkAnswer(sql("SELECT * FROM cte_view"), Row(99))
    } finally {
      spark.catalog.dropTempView("orders")
      spark.catalog.dropGlobalTempView("global_orders")
      sql("USE paimon.default")
    }
  }

  test("stored views distinguish SQL-on-files from a database named parquet") {
    sql("CREATE NAMESPACE paimon.parquet")
    sql("CREATE TABLE paimon.parquet.t (id INT) USING paimon")
    sql("INSERT INTO paimon.parquet.t VALUES (12)")
    sql("CREATE NAMESPACE paimon.paths.cn")
    sql("USE paimon.paths.cn")
    val path = tempDBDir.getCanonicalPath + "/input.parquet"
    spark.range(16, 17).write.parquet(path)
    val source = s"parquet.`$path`"
    sql(s"CREATE VIEW files AS SELECT * FROM $source")
    sql("CREATE VIEW normal AS SELECT * FROM parquet.t")
    sql("USE spark_catalog.default")
    checkAnswer(sql("SELECT * FROM paimon.paths.cn.files"), Row(16L))
    checkAnswer(sql("SELECT * FROM paimon.paths.cn.normal"), Row(12))
    sql("USE paimon.default")
  }

  test("altering a Spark dialect binds table arguments and validates the replacement") {
    sql("CREATE NAMESPACE paimon.dialects.cn")
    sql("USE paimon.dialects.cn")
    sql("CREATE TABLE events (id INT) USING paimon TBLPROPERTIES ('bucket'='-1')")
    sql("INSERT INTO events VALUES (11)")
    sql("CREATE VIEW changed AS SELECT 0 AS id")
    sql("""CALL sys.alter_view_dialect('dialects.cn.changed', 'update', 'spark',
          |'SELECT * FROM paimon_incremental_query(\'events\', \'0\', \'1\')')""".stripMargin)
    Seq("changed", "changed VERSION AS OF 1", """IDENTIFIER(\'changed\') VERSION AS OF 1""")
      .foreach {
        source =>
          assert(intercept[IllegalArgumentException] {
            sql(
              "CALL sys.alter_view_dialect('dialects.cn.changed', 'update', 'spark', " +
                s"'SELECT * FROM $source')")
          }.getMessage.contains("Recursive Paimon view"))
      }
    sql("USE spark_catalog.default")
    checkAnswer(sql("SELECT * FROM paimon.dialects.cn.changed"), Row(11))
    sql("USE paimon.default")
  }

  test("a newly registered catalog cannot redirect a view or materialized view source") {
    sql("CREATE NAMESPACE paimon.dept.eu")
    sql(
      "CREATE TABLE paimon.dept.eu.orders (id INT) USING paimon TBLPROPERTIES (" +
        "'row-tracking.enabled'='true','data-evolution.enabled'='true','bucket'='-1')")
    sql("INSERT INTO paimon.dept.eu.orders VALUES (11)")
    sql("USE paimon.dept.eu")
    sql("CREATE VIEW regular AS SELECT * FROM dept.eu.orders")
    sql("CREATE MATERIALIZED VIEW stored AS SELECT * FROM dept.eu.orders")
    sql("CREATE VIEW amended AS SELECT 0 AS id")
    sql("CALL sys.alter_view_dialect('amended', 'update', 'spark', 'SELECT * FROM dept.eu.orders')")
    withSparkSQLConf(
      "spark.sql.catalog.dept" -> classOf[SparkCatalog].getName,
      "spark.sql.catalog.dept.warehouse" -> (tempDBDir.getCanonicalPath + "/dept")) {
      sql("CREATE NAMESPACE dept.eu")
      sql("CREATE TABLE dept.eu.orders (id INT) USING paimon")
      sql("INSERT INTO dept.eu.orders VALUES (42)")
      checkAnswer(sql("SELECT * FROM dept.eu.orders"), Row(42))
      checkAnswer(sql("SELECT * FROM regular"), Row(11))
      checkAnswer(sql("SELECT * FROM amended"), Row(11))
      sql("INSERT INTO paimon.dept.eu.orders VALUES (12)")
      sql("REFRESH MATERIALIZED VIEW stored")
      checkAnswer(sql("SELECT * FROM stored"), Seq(Row(11), Row(12)))
    }
    sql("USE paimon.default")
  }

  test("an absent catalog alias cannot redirect local views or materialized refreshes") {
    sql("CREATE NAMESPACE paimon.aliases.cn")
    sql("CREATE NAMESPACE paimon.source_alias.aliases.cn")
    val options =
      "TBLPROPERTIES ('row-tracking.enabled'='true','data-evolution.enabled'='true','bucket'='-1')"
    sql(s"CREATE TABLE paimon.aliases.cn.orders (id INT) USING paimon $options")
    sql(s"CREATE TABLE paimon.source_alias.aliases.cn.orders (id INT) USING paimon $options")
    sql("INSERT INTO paimon.aliases.cn.orders VALUES (31)")
    sql("INSERT INTO paimon.source_alias.aliases.cn.orders VALUES (91), (92)")
    val alias = spark.sparkContext.getConf.getAllWithPrefix("spark.sql.catalog.paimon.").map {
      case (key, value) => s"spark.sql.catalog.source_alias.$key" -> value
    }
    withSparkSQLConf(
      (alias :+ ("spark.sql.catalog.source_alias" -> classOf[SparkCatalog].getName)): _*) {
      sql("USE source_alias.aliases.cn")
      sql("CREATE VIEW local_view AS SELECT * FROM orders")
      sql("CREATE VIEW changes AS SELECT * FROM paimon_incremental_query('orders', '0', '1')")
      sql("CREATE MATERIALIZED VIEW stored AS SELECT id FROM orders")
      sql("USE paimon.aliases.cn")
      Seq("local_view", "changes", "stored").foreach {
        name => checkAnswer(sql(s"SELECT * FROM $name"), Row(31))
      }
    }
    val reader = spark.newSession()
    reader.sql("USE paimon.aliases.cn")
    reader.sql("INSERT INTO paimon.source_alias.aliases.cn.orders VALUES (93)")
    Seq("SELECT * FROM local_view", "SELECT * FROM changes", "REFRESH MATERIALIZED VIEW stored")
      .foreach {
        statement =>
          assert(intercept[Exception] {
            reader.sql(statement).collect()
          }.getMessage.contains("source_alias"))
      }
    checkAnswer(reader.sql("SELECT * FROM stored"), Row(31))
    sql("USE paimon.default")
  }

  test("recursive references through REST catalog aliases cannot replace an existing view") {
    sql("CREATE NAMESPACE paimon.recursive_alias.cn")
    sql("USE paimon.recursive_alias.cn")
    sql("CREATE VIEW saved AS SELECT 11 AS id")
    checkAnswer(sql("SELECT * FROM nested.recursive_alias.cn.saved"), Row(11))
    val recursive = "SELECT * FROM nested.recursive_alias.cn.saved"
    Seq(
      s"CREATE OR REPLACE VIEW saved AS $recursive",
      s"CALL sys.alter_view_dialect('saved', 'update', 'spark', '$recursive')"
    ).foreach {
      statement =>
        assert(intercept[IllegalArgumentException] {
          sql(statement).collect()
        }.getMessage.contains("Recursive Paimon view"))
        checkAnswer(sql("SELECT * FROM saved"), Row(11))
    }
    sql("USE paimon.default")
  }

  test("materialized views accept a nested source without the catalog prefix") {
    sql("CREATE NAMESPACE paimon.mv.eu")
    sql(
      "CREATE TABLE paimon.mv.eu.orders (id INT) USING paimon TBLPROPERTIES (" +
        "'row-tracking.enabled'='true','data-evolution.enabled'='true','bucket'='-1')")
    sql("INSERT INTO paimon.mv.eu.orders VALUES (11)")
    sql("USE paimon.mv.eu")
    sql("CREATE MATERIALIZED VIEW recent AS SELECT id FROM mv.eu.orders")
    checkAnswer(sql("SELECT * FROM recent"), Row(11))
    sql("USE paimon.default")
  }

  test("orphan cleanup resolves database wildcards like single tables even with no branches") {
    sql("CREATE DATABASE paimon.archive.eu")
    sql("CREATE DATABASE paimon.paimon.archive.eu")
    sql("CREATE TABLE paimon.archive.eu.orders (id INT) USING paimon")
    sql("CREATE TABLE paimon.paimon.archive.eu.other (id INT) USING paimon")
    sql("INSERT INTO paimon.archive.eu.orders VALUES (11)")
    sql("USE paimon.default")
    for {
      proc <- Seq("remove_orphan_files", "remove_orphan_blobs")
      mode <- Seq("local", "distributed")
    } {
      restCatalogServer.clearReceivedHeaders()
      sql(s"CALL sys.$proc(table => 'paimon.archive.eu.*', dry_run => true, mode => '$mode')")
        .collect()
      assert(
        !restCatalogServer.getReceivedHeaders("/v1/paimon/databases/archive.eu/tables").isEmpty)
      assert(
        restCatalogServer
          .getReceivedHeaders("/v1/paimon/databases/paimon.archive.eu/tables")
          .isEmpty)
    }
    intercept[IllegalArgumentException] {
      sql("CALL sys.remove_orphan_files(table => 'nested.archive.eu.*', dry_run => true)").collect()
    }
  }

  test("describe a partition in a nested database") {
    sql("CREATE NAMESPACE nested.facts.daily")
    sql("CREATE TABLE nested.facts.daily.t (id INT, dt INT) USING paimon PARTITIONED BY (dt)")
    sql("INSERT INTO nested.facts.daily.t VALUES (1, 2)")
    restCatalogServer.clearReceivedHeaders()
    val rows = sql("DESCRIBE FORMATTED paimon.facts.daily.t PARTITION (dt=2)").collect()
    assert(
      !restCatalogServer.getReceivedHeaders("/v1/paimon/databases/facts.daily/tables/t").isEmpty)
    if (gteqSpark4_2) {
      // Spark's DescribePartition command reports partition values without a Database row.
      assert(
        rows.exists(row => row.getString(0) == "Partition Values" && row.getString(1) == "[dt=2]"))
    } else {
      assert(
        rows.exists(row => row.getString(0) == "Database" && row.getString(1) == "facts.daily"))
    }
  }

  test("session options distinguish dotted table names from nested databases") {
    sql("CREATE NAMESPACE nested.opts")
    sql("CREATE NAMESPACE nested.opts.cn")
    val nested = "nested.opts.cn.orders"
    val dotted = "nested.opts.`cn.orders`"
    Seq(nested, dotted).foreach {
      name =>
        sql(s"CREATE TABLE $name (id INT) USING paimon TBLPROPERTIES ('bucket'='-1')")
        sql(s"INSERT INTO $name VALUES (1)")
        sql(s"INSERT INTO $name VALUES (2)")
    }

    withSparkSQLConf("spark.paimon.nested.opts.cn.orders.scan.snapshot-id" -> "1") {
      checkAnswer(sql(s"SELECT * FROM $nested"), Row(1))
      checkAnswer(sql(s"SELECT * FROM $dotted"), Seq(Row(1), Row(2)))
    }
    withSparkSQLConf("spark.paimon.nested.opts.`cn.orders`.scan.snapshot-id" -> "1") {
      checkAnswer(sql(s"SELECT * FROM $dotted"), Row(1))
      checkAnswer(sql(s"SELECT * FROM $nested"), Seq(Row(1), Row(2)))
    }
    withSparkSQLConf("spark.paimon.*.opts.*.scan.snapshot-id" -> "1") {
      checkAnswer(sql(s"SELECT * FROM $dotted"), Row(1))
      checkAnswer(sql(s"SELECT * FROM $nested"), Seq(Row(1), Row(2)))
    }
  }

  test("dotted objects and nested databases keep independent snapshots and views") {
    sql("USE paimon.default")
    sql("CREATE NAMESPACE paimon.mix")
    sql("CREATE NAMESPACE paimon.mix.cn")
    sql("CREATE TABLE paimon.mix.cn.orders (id INT) USING paimon")
    sql("CREATE TABLE paimon.mix.`cn.orders` (id INT) USING paimon")
    sql("INSERT INTO paimon.mix.cn.orders VALUES (1)")
    sql("INSERT INTO paimon.mix.`cn.orders` VALUES (2), (3)")
    checkAnswer(sql("SELECT * FROM paimon.mix.cn.orders"), Row(1))
    checkAnswer(sql("SELECT * FROM paimon.mix.`cn.orders`"), Seq(Row(2), Row(3)))
    sql("CREATE VIEW paimon.mix.cn.daily AS SELECT * FROM paimon.mix.cn.orders")
    checkAnswer(sql("SHOW VIEWS IN paimon.mix.cn"), Row("mix.cn", "daily", false))
    assert(sql("SHOW VIEWS IN paimon.mix").collect().isEmpty)
    sql("DROP TABLE paimon.mix.`cn.orders`")
    checkAnswer(sql("SELECT * FROM paimon.mix.cn.orders"), Row(1))
  }

  test("blob_view retains the resolved nested table identifier") {
    sql("USE paimon.default")
    sql("CREATE NAMESPACE paimon.media.cn")
    sql(
      "CREATE TABLE paimon.media.cn.images (id INT, picture BINARY) USING paimon " +
        "TBLPROPERTIES ('row-tracking.enabled'='true', 'data-evolution.enabled'='true', " +
        "'blob-field'='picture', 'bucket'='-1')")
    val result = sql("SELECT sys.blob_view('media.cn.images', 'picture', 42L)").collect()
    val ref = BlobViewStruct.deserialize(result.head.getAs[Array[Byte]](0))
    assert(ref.identifier() == Identifier.create("media.cn", "images"))
    assert(ref.rowId() == 42L)
    sql("USE paimon.media.cn")
    sql("CREATE VIEW image_ref AS SELECT sys.blob_view('images', 'picture', 42L) AS ref")
    sql("USE spark_catalog.default")
    val stored = sql("SELECT ref FROM paimon.media.cn.image_ref").head().getAs[Array[Byte]](0)
    assert(BlobViewStruct.deserialize(stored).identifier() == ref.identifier())
    sql("USE paimon.default")
    sql("INSERT INTO paimon.media.cn.images VALUES (1, X'48656C6C6F')")
    sql(
      "CREATE TABLE paimon.media.cn.refs (id INT, ref BINARY) USING paimon " +
        "TBLPROPERTIES ('row-tracking.enabled'='true', 'data-evolution.enabled'='true', " +
        "'blob-field'='ref', 'blob-view-field'='ref', 'bucket'='-1')")
    sql(
      "INSERT INTO paimon.media.cn.refs " +
        "SELECT id, sys.blob_view('media.cn.images', 'picture', _ROW_ID) " +
        "FROM paimon.media.cn.`images$row_tracking`")
    checkAnswer(sql("SELECT id, hex(ref) FROM paimon.media.cn.refs"), Row(1, "48656C6C6F"))
  }

  test("blob-descriptor.source-table uses the REST database boundary") {
    sql("CREATE NAMESPACE paimon.archive.cn")
    val options = "'data-evolution.enabled'='true', 'row-tracking.enabled'='true', " +
      "'bucket'='-1', 'blob-field'='picture'"
    sql(
      "CREATE TABLE paimon.archive.cn.images (id INT, picture BINARY) USING paimon " +
        s"TBLPROPERTIES ($options)")
    sql("INSERT INTO paimon.archive.cn.images VALUES (1, X'4869')")
    sql("ALTER TABLE paimon.archive.cn.images SET TBLPROPERTIES ('blob-as-descriptor'='true')")
    sql(
      "CREATE TABLE paimon.archive.cn.backup (id INT, picture BINARY) USING paimon " +
        s"TBLPROPERTIES ($options, 'blob-descriptor.source-table'='archive.cn.images')")
    sql("INSERT INTO paimon.archive.cn.backup SELECT * FROM paimon.archive.cn.images")
    sql("DROP TABLE paimon.archive.cn.images")
    checkAnswer(sql("SELECT hex(picture) FROM paimon.archive.cn.backup"), Row("4869"))
  }

  test("a physical parent and its child can coexist without dropping the child") {
    sql("CREATE NAMESPACE nested.product")
    sql("CREATE NAMESPACE nested.product.data")
    checkAnswer(sql("SHOW NAMESPACES IN nested.product"), Row("product.data"))
    intercept[UnsupportedOperationException] {
      sql("DROP NAMESPACE nested.product")
    }
    intercept[UnsupportedOperationException] {
      sql("DROP NAMESPACE nested.product CASCADE")
    }
    sql("DROP NAMESPACE nested.product.data")
    assert(sql("SHOW NAMESPACES IN nested.product").collect().isEmpty)
    sql("DROP NAMESPACE nested.product")
  }

  test("dotted default database and literal underscores") {
    sql("USE nested")
    sql("CREATE TABLE t (id INT) USING paimon")
    checkAnswer(sql("SHOW NAMESPACES IN nested.org"), Row("org.team"))
    checkAnswer(sql("SHOW TABLES IN nested.org.team"), Row("org.team", "t", false))
    assert(paimonCatalog.listTables("org.team").contains("t"))
    sql("USE paimon.default")
    sql("CREATE NAMESPACE nested.a__b")
    checkAnswer(sql("SHOW NAMESPACES IN nested LIKE 'a__b'"), Row("a__b"))
  }
}

/** Count calls at Spark's catalog boundary, including requests for existing databases. */
private[sql] class CountingNamespaceCatalog extends SparkCatalog {
  var createCalls: Int = 0

  override def createNamespace(
      namespace: Array[String],
      metadata: java.util.Map[String, String]): Unit = {
    createCalls += 1
    super.createNamespace(namespace, metadata)
  }
}

class SparkCatalogWithoutExtensionsTest extends PaimonSparkTestWithRestCatalogBase {
  override protected def sparkConf: SparkConf = {
    super.sparkConf
      .remove("spark.sql.extensions")
      .set("spark.paimon.requiredSparkConfsCheck.enabled", "false")
  }

  test("reject ambiguous REST rename targets without the analyzer extension") {
    sql("CREATE NAMESPACE paimon.src.cn")
    sql("CREATE NAMESPACE paimon.dest")
    sql("CREATE NAMESPACE paimon.paimon.dest")
    sql("CREATE TABLE paimon.src.cn.orders (id INT) USING paimon")
    val error = intercept[IllegalArgumentException] {
      sql("ALTER TABLE paimon.src.cn.orders RENAME TO paimon.dest.moved")
    }
    assert(error.getMessage.contains("Ambiguous RENAME target"))
    assert(sql("SHOW TABLES IN paimon.paimon.dest").collect().isEmpty)
    sql("ALTER TABLE paimon.src.cn.orders RENAME TO dest.moved")
    checkAnswer(sql("SHOW TABLES IN paimon.dest"), Row("dest", "moved", false))
  }
}
