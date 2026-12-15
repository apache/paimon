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
import org.apache.paimon.fs.Path
import org.apache.paimon.spark.{PaimonSparkTestWithRestCatalogBase, SparkCatalog}
import org.apache.paimon.table.FileStoreTable

import org.apache.spark.SparkConf
import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.analysis.{NamespaceAlreadyExistsException, NoSuchNamespaceException}

/** REST catalogs expose dotted database names as nested Spark namespaces. */
class SparkCatalogNamespaceTest extends PaimonSparkTestWithRestCatalogBase {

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
