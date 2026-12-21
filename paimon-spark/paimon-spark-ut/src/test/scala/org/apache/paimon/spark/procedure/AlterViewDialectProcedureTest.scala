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

import org.apache.paimon.catalog.Identifier
import org.apache.paimon.spark.{PaimonSparkTestWithRestCatalogBase, SparkCatalog}
import org.apache.paimon.spark.catalog.SupportView
import org.apache.paimon.view.ViewChange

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
    val duplicate = intercept[Exception] {
      spark.sql(s"CALL sys.alter_view_dialect('$viewName', 'add', 'spark', 'SELECT')")
    }
    assert(duplicate.getMessage.contains("already exists"), duplicate.getMessage)

    checkAnswer(
      spark.sql(s"CALL sys.alter_view_dialect('$viewName', 'drop', '${SupportView.DIALECT}')"),
      Row(true))
    val missing = intercept[Exception] {
      spark.sql(s"CALL sys.alter_view_dialect('$viewName', 'update', 'spark', 'SELECT')")
    }
    assert(missing.getMessage.contains("doesn't exist"), missing.getMessage)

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
            spark.sql("CALL sys.alter_view_dialect('v', 'add', 'spark', 'SELECT * FROM tmp')")
          }
          assert(error.getMessage.contains("cannot read the temporary view tmp"), error.getMessage)
        }
      }
    }
  }

  test("changing or dropping the Spark query preserves the catalogs of the default query") {
    withView("v") {
      withTempDir {
        dir =>
          // The catalog extra exists only in the session that creates the view.
          val creator = spark.newSession()
          creator.conf.set("spark.sql.catalog.extra", classOf[SparkCatalog].getName)
          creator.conf.set("spark.sql.catalog.extra.warehouse", dir.getCanonicalPath)
          creator.sql("CREATE TABLE extra.default.orders (id INT)")
          creator.sql("INSERT INTO extra.default.orders VALUES (7)")
          creator.sql("USE paimon.test")
          val defaultQuery = "SELECT * FROM extra.default.orders"
          creator.sql(s"CREATE VIEW v AS $defaultQuery")
          checkAnswer(creator.sql("SELECT * FROM v"), Row(7))

          // An identical update from a session without extra still reads the original catalog.
          checkAnswer(
            spark.sql(s"CALL sys.alter_view_dialect('v', 'update', 'spark', '$defaultQuery')"),
            Row(true))
          checkAnswer(creator.sql("SELECT * FROM v"), Row(7))

          // Returning to the default SQL also brings its catalog binding back.
          val overrideQuery =
            "CALL sys.alter_view_dialect('v', 'update', 'spark', 'SELECT 42 AS id')"
          checkAnswer(spark.sql(overrideQuery), Row(true))
          checkAnswer(spark.sql("SELECT * FROM v"), Row(42))
          checkAnswer(
            spark.sql(s"CALL sys.alter_view_dialect('v', 'update', 'spark', '$defaultQuery')"),
            Row(true))
          checkAnswer(creator.sql("SELECT * FROM v"), Row(7))

          // Dropping an override from that session also brings the original binding back.
          checkAnswer(spark.sql(overrideQuery), Row(true))
          checkAnswer(spark.sql("SELECT * FROM v"), Row(42))
          checkAnswer(creator.sql("SELECT * FROM v"), Row(42))
          checkAnswer(spark.sql("CALL sys.alter_view_dialect('v', 'drop', 'spark')"), Row(true))

          // The default query reads extra again, which only the creator has.
          checkAnswer(creator.sql("SELECT * FROM v"), Row(7))
          val error =
            intercept[UnsupportedOperationException](spark.sql("SELECT * FROM v").collect())
          assert(error.getMessage.contains("reads catalog extra"), error.getMessage)
      }
    }
  }

  test("Spark dialect changes save and restore file bindings") {
    withView("v") {
      withTempDir {
        dir =>
          val defaultPath = s"${dir.getCanonicalPath}/default"
          val overridePath = s"${dir.getCanonicalPath}/override"
          spark.sql("SELECT 17 AS id").write.parquet(defaultPath)
          spark.sql("SELECT 23 AS id").write.parquet(overridePath)
          val defaultQuery = s"SELECT id FROM parquet.`$defaultPath`"
          val overrideQuery = s"SELECT id FROM parquet.`$overridePath`"
          spark.sql(s"CREATE VIEW v AS $defaultQuery")
          val ident = Identifier.create(dbName0, "v")
          val fileOption = "spark.view.file-relations"
          def options = paimonCatalog.getView(ident).options()
          val defaultBinding = options.get(fileOption)
          assert(defaultBinding.contains(defaultPath), defaultBinding)

          spark.sql(s"CALL sys.alter_view_dialect('v', 'update', 'spark', '$overrideQuery')")
          assert(options.get(fileOption).contains(overridePath), options)
          assert(options.get("spark.view.default-file-relations") == defaultBinding, options)
          checkAnswer(spark.sql("SELECT * FROM v"), Row(23))

          spark.sql(s"CALL sys.alter_view_dialect('v', 'update', 'spark', '$defaultQuery')")
          assert(options.get(fileOption) == defaultBinding, options)
          assert(!options.containsKey("spark.view.default-file-relations"), options)
          spark.sql(s"CALL sys.alter_view_dialect('v', 'update', 'spark', '$overrideQuery')")
          spark.sql("CALL sys.alter_view_dialect('v', 'drop', 'spark')")
          assert(options.get(fileOption) == defaultBinding, options)
          checkAnswer(spark.sql("SELECT * FROM v"), Row(17))
      }
    }
  }

  test("direct catalog dialect changes keep bindings associated with their SQL") {
    withView("v") {
      withTempDir {
        dir =>
          val creator = spark.newSession()
          creator.conf.set("spark.sql.catalog.extra", classOf[SparkCatalog].getName)
          creator.conf.set("spark.sql.catalog.extra.warehouse", dir.getCanonicalPath)
          creator.sql("CREATE TABLE extra.default.orders (id INT)")
          creator.sql("INSERT INTO extra.default.orders VALUES (23)")
          creator.sql("USE paimon.test")
          spark.sql("CREATE VIEW v AS SELECT 17 AS id")
          val ident = Identifier.create(dbName0, "v")
          val overrideQuery = "SELECT id FROM extra.default.orders"
          paimonCatalog.alterView(
            ident,
            java.util.Collections.singletonList(ViewChange.updateDialect("spark", overrideQuery)),
            false)
          checkAnswer(creator.sql("SELECT * FROM v"), Row(23))
          spark.sql(s"CALL sys.alter_view_dialect('v', 'update', 'spark', '$overrideQuery')")
          checkAnswer(creator.sql("SELECT * FROM v"), Row(23))
          spark.sql("CALL sys.alter_view_dialect('v', 'drop', 'spark')")
          checkAnswer(spark.sql("SELECT * FROM v"), Row(17))
          assert(paimonCatalog.getView(ident).options().get("spark.view.referred-catalogs") == "[]")

          creator.sql(s"CALL sys.alter_view_dialect('v', 'add', 'spark', '$overrideQuery')")
          paimonCatalog.alterView(
            ident,
            java.util.Collections.singletonList(ViewChange.dropDialect("spark")),
            false)
          checkAnswer(spark.sql("SELECT * FROM v"), Row(17))
      }
    }
  }

  test("Spark dialect procedures can repair a stored null override") {
    withView("v") {
      spark.sql("CREATE VIEW v AS SELECT 17 AS id")
      val ident = Identifier.create(dbName0, "v")
      paimonCatalog.alterView(
        ident,
        java.util.Collections.singletonList(
          ViewChange.setOption("spark.view.file-relations", null)),
        false)
      checkAnswer(spark.sql("SELECT * FROM v"), Row(17))

      def clearQuery(): Unit = {
        paimonCatalog.alterView(
          ident,
          java.util.Collections.singletonList(ViewChange.updateDialect("spark", null)),
          false)
      }
      clearQuery()
      checkAnswer(
        spark.sql("CALL sys.alter_view_dialect('v', 'update', 'spark', 'SELECT 23 AS id')"),
        Row(true))
      checkAnswer(spark.sql("SELECT * FROM v"), Row(23))
      clearQuery()
      checkAnswer(spark.sql("CALL sys.alter_view_dialect('v', 'drop', 'spark')"), Row(true))
      checkAnswer(spark.sql("SELECT * FROM v"), Row(17))
    }
  }

  test("dropping the Spark query without a record of the default query removes the record") {
    withTable("T") {
      withView("v") {
        spark.sql("CREATE TABLE T (id INT)")
        spark.sql("INSERT INTO T VALUES (1)")
        spark.sql("CREATE VIEW v AS SELECT * FROM T")
        val ident = Identifier.create(dbName0, "v")
        // As after Flink changed the Spark query, which removes the record.
        paimonCatalog.alterView(
          ident,
          java.util.Arrays.asList(
            ViewChange.updateDialect(SupportView.DIALECT, "SELECT 2 AS id"),
            ViewChange.removeOption("spark.view.referred-catalogs")),
          false
        )
        spark.sql(
          "CALL sys.alter_view_dialect('v', 'update', 'spark', 'SELECT * FROM paimon.test.T')")
        assert(
          paimonCatalog
            .getView(ident)
            .options()
            .get("spark.view.referred-catalogs") == """["paimon"]""")
        // The default query has no record, so the drop does not make one up from this session.
        spark.sql("CALL sys.alter_view_dialect('v', 'drop', 'spark')")
        val options = paimonCatalog.getView(ident).options()
        assert(!options.containsKey("spark.view.referred-catalogs"), options)
        assert(!options.containsKey("spark.view.default-referred-catalogs"), options)
        checkAnswer(spark.sql("SELECT * FROM v"), Row(1))
      }
    }
  }

  test("CREATE VIEW does not take the catalog records from TBLPROPERTIES") {
    withTable("T") {
      withView("v") {
        spark.sql("CREATE TABLE T (id INT)")
        // As when replaying the output of SHOW CREATE VIEW for another view.
        spark.sql("""
                    |CREATE VIEW v TBLPROPERTIES (
                    |  'spark.view.referred-catalogs' = '["x"]',
                    |  'spark.view.default-referred-catalogs' = '["y"]')
                    |AS SELECT * FROM T""".stripMargin)
        val options = paimonCatalog.getView(Identifier.create(dbName0, "v")).options()
        assert(options.get("spark.view.referred-catalogs") == "[]", options)
        assert(!options.containsKey("spark.view.default-referred-catalogs"), options)
      }
    }
  }

  test("Spark dialect update validates bindings and cycles before committing") {
    withView("v_ext", "v_file") {
      withTempDir {
        dir =>
          val creator = spark.newSession()
          creator.conf.set("spark.sql.catalog.extra", classOf[SparkCatalog].getName)
          creator.conf.set("spark.sql.catalog.extra.warehouse", dir.getCanonicalPath)
          creator.sql("CREATE TABLE extra.default.orders (id INT)")
          creator.sql("INSERT INTO extra.default.orders VALUES (7)")
          creator.sql("USE paimon.test")

          val extDefault = "SELECT * FROM extra.default.orders"
          val extFiltered = "SELECT * FROM extra.default.orders WHERE id > 0"
          creator.sql(s"CREATE VIEW v_ext AS $extDefault")
          val extIdent = Identifier.create(dbName0, "v_ext")

          // A session without catalog `extra` cannot commit broken bindings.
          intercept[Exception] {
            spark.sql(s"CALL sys.alter_view_dialect('v_ext', 'update', 'spark', '$extFiltered')")
          }
          assert(paimonCatalog.getView(extIdent).query("spark") == extDefault)
          assert(
            paimonCatalog
              .getView(extIdent)
              .options()
              .get("spark.view.referred-catalogs") == """["extra"]""")
          checkAnswer(creator.sql("SELECT * FROM v_ext"), Row(7))

          // The session with `extra` registered can commit and preserve the catalog binding.
          checkAnswer(
            creator.sql(s"CALL sys.alter_view_dialect('v_ext', 'update', 'spark', '$extFiltered')"),
            Row(true))
          checkAnswer(creator.sql("SELECT * FROM v_ext"), Row(7))

          // A session with SQL-on-file disabled cannot overwrite a file view's bindings.
          val filePath = s"${dir.getCanonicalPath}/payload"
          spark.sql("SELECT 17 AS id").write.parquet(filePath)
          val fileDefault = s"SELECT id FROM parquet.`$filePath`"
          val fileFiltered = s"SELECT id FROM parquet.`$filePath` WHERE id > 0"
          spark.sql(s"CREATE VIEW v_file AS $fileDefault")
          val fileIdent = Identifier.create(dbName0, "v_file")
          val savedFileBinding =
            paimonCatalog.getView(fileIdent).options().get("spark.view.file-relations")

          withSparkSQLConf("spark.sql.runSQLOnFiles" -> "false") {
            intercept[Exception] {
              spark.sql(
                s"CALL sys.alter_view_dialect('v_file', 'update', 'spark', '$fileFiltered')")
            }
          }
          assert(paimonCatalog.getView(fileIdent).query("spark") == fileDefault)
          assert(
            paimonCatalog
              .getView(fileIdent)
              .options()
              .get("spark.view.file-relations") == savedFileBinding)
          checkAnswer(spark.sql("SELECT * FROM v_file"), Row(17))

          // Self-referencing dialect updates and non-query commands are rejected before commit.
          val cycleError = intercept[RuntimeException] {
            spark.sql(
              "CALL sys.alter_view_dialect('v_file', 'update', 'spark', 'SELECT * FROM v_file')")
          }
          assert(cycleError.getCause.isInstanceOf[IllegalArgumentException])
          assert(
            cycleError.getCause.getMessage.contains("Recursive Paimon view reference detected"))
          val cmdError = intercept[RuntimeException] {
            spark.sql("CALL sys.alter_view_dialect('v_file', 'update', 'spark', 'DROP TABLE t')")
          }
          assert(cmdError.getCause.isInstanceOf[IllegalArgumentException])
          assert(cmdError.getCause.getMessage.contains("requires a query, but got a command"))
          // Multi-insert and CTE-wrapped DML statements are also rejected before commit.
          withTable("dml_target") {
            spark.sql("CREATE TABLE dml_target (id INT) USING paimon")
            val multiInsertError = intercept[RuntimeException] {
              spark.sql("CALL sys.alter_view_dialect('v_file', 'update', 'spark', " +
                "'FROM dml_target INSERT INTO dml_target SELECT id INSERT INTO dml_target SELECT id')")
            }
            assert(multiInsertError.getCause.isInstanceOf[IllegalArgumentException])
            assert(
              multiInsertError.getCause.getMessage.contains("requires a query, but got a command"))
            val cteInsertError = intercept[RuntimeException] {
              spark.sql("CALL sys.alter_view_dialect('v_file', 'update', 'spark', " +
                "'WITH c AS (SELECT 1 AS id) INSERT INTO dml_target SELECT id FROM c')")
            }
            assert(cteInsertError.getCause.isInstanceOf[IllegalArgumentException])
            assert(
              cteInsertError.getCause.getMessage.contains("requires a query, but got a command"))
          }
          assert(paimonCatalog.getView(fileIdent).query("spark") == fileDefault)
      }
    }
  }
}
