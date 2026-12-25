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

package org.apache.paimon.spark.util

import org.apache.paimon.CoreOptions.{FORMAT_TABLE_IMPLEMENTATION, METASTORE_PARTITIONED_TABLE}
import org.apache.paimon.catalog.Identifier
import org.apache.paimon.fs.local.LocalFileIO
import org.apache.paimon.table.FormatTable
import org.apache.paimon.table.FormatTable.Format
import org.apache.paimon.table.format.FormatTablePartitionManager
import org.apache.paimon.types.{DataTypes, RowType}

import org.apache.spark.sql.internal.SQLConf
import org.scalatest.funsuite.AnyFunSuite

import java.util.Collections

import scala.collection.JavaConverters._

/** Tests for [[OptionUtils]]. */
class OptionUtilsTest extends AnyFunSuite {

  test("match table-scoped branch options with literal identifiers") {
    val catalog = "cat+log"
    val ident = Identifier.create("db[1]", "sales(v2)")
    val sqlConf = new SQLConf
    sqlConf.setConfString("spark.paimon.cat+log.db[1].sales(v2).branch", "dev")

    SQLConf.withExistingConf(sqlConf) {
      assert(OptionUtils.withBranchFromOptions(catalog, ident).getBranchNameOrDefault == "dev")
    }
  }

  test("REST table options preserve the database boundary and literal backticks") {
    val sqlConf = new SQLConf
    sqlConf.setConfString("spark.paimon.cat.sales.cn.orders.branch", "nested")
    sqlConf.setConfString("spark.paimon.cat.sales.`cn.orders`.branch", "flat")
    sqlConf.setConfString("spark.paimon.cat.`sales.cn`.`we``ird.v1`.branch", "quoted")

    def branch(db: String, name: String): String = {
      OptionUtils
        .getMergedOptions("cat", Identifier.create(db, name), Collections.emptyMap(), true)
        .get("branch")
    }

    SQLConf.withExistingConf(sqlConf) {
      assert(branch("sales.cn", "orders") == "nested")
      assert(branch("sales", "cn.orders") == "flat")
      assert(branch("sales.cn", "we`ird.v1") == "quoted")
      // Non-REST catalogs keep the original unquoted dotted table key.
      val old = Identifier.create("sales", "cn.orders")
      assert(OptionUtils.withBranchFromOptions("cat", old).getBranchNameOrDefault == "nested")
    }
  }

  test("a dotted REST table or branch cannot consume part of an option key") {
    val sqlConf = new SQLConf
    sqlConf.setConfString("spark.paimon.cat.*.orders.scan.bucket", "1")
    sqlConf.setConfString("spark.paimon.cat.db.orders$branch_release.scan.bucket", "2")
    sqlConf.setConfString("spark.paimon.cat.*.`orders.scan`.branch", "dev")

    def options(name: String) = {
      OptionUtils.getMergedOptions(
        "cat",
        Identifier.create("db", name),
        Collections.emptyMap(),
        true)
    }

    SQLConf.withExistingConf(sqlConf) {
      assert(options("orders").get("scan.bucket") == "1")
      assert(!options("orders.scan").containsKey("bucket"))
      assert(options("orders.scan").get("branch") == "dev")
      assert(options("orders$branch_release").get("scan.bucket") == "2")
      assert(!options("orders$branch_release.scan").containsKey("bucket"))
    }
  }

  test("keep the default branch identifier when a table overrides the session branch with main") {
    val ident = Identifier.create("db", "t")
    val sqlConf = new SQLConf
    sqlConf.setConfString("spark.paimon.branch", "dev")
    sqlConf.setConfString("spark.paimon.cat.db.t.branch", "main")

    SQLConf.withExistingConf(sqlConf) {
      assert(OptionUtils.withBranchFromOptions("cat", ident).getBranchName == null)
    }
  }

  test("reject engine implementation from SQL conf for catalog-managed partitions") {
    val exception = intercept[IllegalArgumentException] {
      SQLConf.withExistingConf(engineSQLConf) {
        OptionUtils.copyWithSQLConf(formatTable(withCatalogManagedPartitions = true))
      }
    }

    assert(exception.getMessage.contains(METASTORE_PARTITIONED_TABLE.key()))
    assert(exception.getMessage.contains(FORMAT_TABLE_IMPLEMENTATION.key()))
  }

  test("allow engine implementation from SQL conf for filesystem-discovered partitions") {
    val copied = SQLConf.withExistingConf(engineSQLConf) {
      OptionUtils.copyWithSQLConf(formatTable(withCatalogManagedPartitions = false))
    }

    assert(copied.options().get(FORMAT_TABLE_IMPLEMENTATION.key()) == "engine")
  }

  test("reject invalid partition-mode option from SQL conf with option context") {
    val sqlConf = new SQLConf
    sqlConf.setConfString(s"spark.paimon.${METASTORE_PARTITIONED_TABLE.key()}", "yes")

    val exception = intercept[IllegalArgumentException] {
      SQLConf.withExistingConf(sqlConf) {
        OptionUtils.copyWithSQLConf(formatTable(withCatalogManagedPartitions = false))
      }
    }

    assert(exception.getMessage.contains("yes"))
    assert(exception.getMessage.contains(METASTORE_PARTITIONED_TABLE.key()))
  }

  test(
    "conflicting metastore.partitioned-table from SQL conf fails a catalog-managed format table") {
    val sqlConf = new SQLConf
    sqlConf.setConfString(s"spark.paimon.${METASTORE_PARTITIONED_TABLE.key()}", "false")

    // Whether a format table's partitions are catalog-managed is a persisted property, not a
    // dynamic option: a conflicting session value fails the load rather than being silently
    // dropped. Clear the conflicting Spark config to recover.
    val exception = intercept[IllegalArgumentException] {
      SQLConf.withExistingConf(sqlConf) {
        OptionUtils.copyWithSQLConf(formatTable(withCatalogManagedPartitions = true))
      }
    }

    assert(exception.getMessage.contains(METASTORE_PARTITIONED_TABLE.key()))
  }

  test("conflicting metastore.partitioned-table from SQL conf fails a filesystem format table") {
    val sqlConf = new SQLConf
    sqlConf.setConfString(s"spark.paimon.${METASTORE_PARTITIONED_TABLE.key()}", "true")

    val exception = intercept[IllegalArgumentException] {
      SQLConf.withExistingConf(sqlConf) {
        OptionUtils.copyWithSQLConf(formatTable(withCatalogManagedPartitions = false))
      }
    }

    assert(exception.getMessage.contains(METASTORE_PARTITIONED_TABLE.key()))
  }

  test("resolve format table implementation option precedence") {
    val ident = Identifier.create("test_db", "format_table")
    val catalogOptions =
      Map(s"table-default.${FORMAT_TABLE_IMPLEMENTATION.key()}" -> "engine").asJava

    assert(
      !OptionUtils.usePaimonFormatTableImplementation(
        "test_catalog",
        ident,
        catalogOptions,
        Collections.emptyMap()))
    assert(
      OptionUtils.usePaimonFormatTableImplementation(
        "test_catalog",
        ident,
        catalogOptions,
        Map(FORMAT_TABLE_IMPLEMENTATION.key() -> "paimon").asJava))

    SQLConf.withExistingConf(engineSQLConf) {
      assert(
        !OptionUtils.usePaimonFormatTableImplementation(
          "test_catalog",
          ident,
          Collections.emptyMap(),
          Map(FORMAT_TABLE_IMPLEMENTATION.key() -> "paimon").asJava))
    }
  }

  private def engineSQLConf: SQLConf = {
    val sqlConf = new SQLConf
    sqlConf.setConfString(
      s"spark.paimon.${FORMAT_TABLE_IMPLEMENTATION.key()}",
      "engine"
    )
    sqlConf
  }

  private def formatTable(withCatalogManagedPartitions: Boolean): FormatTable = {
    FormatTable
      .builder()
      .fileIO(new LocalFileIO)
      .identifier(Identifier.create("test_db", "format_table"))
      .rowType(RowType.of(DataTypes.INT(), DataTypes.STRING()))
      .partitionKeys(Collections.singletonList("dt"))
      .location("file:///tmp/test_db.db/format_table")
      .format(Format.PARQUET)
      .options(Map(
        METASTORE_PARTITIONED_TABLE.key() -> withCatalogManagedPartitions.toString,
        FORMAT_TABLE_IMPLEMENTATION.key() -> "paimon").asJava)
      // A table has catalog-managed partitions when it carries a partition manager, so a fixture
      // claiming them must supply one.
      .partitionManager(if (withCatalogManagedPartitions) {
        FormatTablePartitionManager.create(
          Identifier.create("test_db", "format_table"),
          Collections.singletonList("dt"),
          () => null)
      } else {
        null
      })
      .build()
  }
}
