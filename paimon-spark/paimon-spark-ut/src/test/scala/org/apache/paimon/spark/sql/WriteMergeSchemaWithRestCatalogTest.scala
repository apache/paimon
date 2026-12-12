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

import org.apache.paimon.FileStore
import org.apache.paimon.catalog.Identifier
import org.apache.paimon.schema.{SchemaChange, TableSchema}
import org.apache.paimon.spark.PaimonSparkTestWithRestCatalogBase
import org.apache.paimon.spark.catalyst.analysis.{PaimonMergeActionTags, PaimonRelation}
import org.apache.paimon.spark.commands.SchemaEvolutionHelper
import org.apache.paimon.table.{DelegatedFileStoreTable, FileStoreTable, SchemaModification}
import org.apache.paimon.types.{DataTypes, RowType}

import org.apache.spark.sql.Row
import org.apache.spark.sql.types.{IntegerType, StructField, StructType}

class WriteMergeSchemaWithRestCatalogTest extends PaimonSparkTestWithRestCatalogBase {

  import testImplicits._

  test("Write merge schema with REST catalog: dataframe write") {
    withTable("t") {
      sql("CREATE TABLE t (a INT, b STRING)")
      Seq((1, "1"), (2, "2"))
        .toDF("a", "b")
        .write
        .format("paimon")
        .mode("append")
        .saveAsTable("t")

      // new columns
      Seq((3, "3", 3))
        .toDF("a", "b", "c")
        .write
        .format("paimon")
        .mode("append")
        .option("write.merge-schema", "true")
        .saveAsTable("t")
      checkAnswer(
        sql("SELECT * FROM t ORDER BY a"),
        Seq(Row(1, "1", null), Row(2, "2", null), Row(3, "3", 3))
      )
    }
  }

  test("Write merge schema with REST catalog: sql write") {
    withTable("t") {
      withSparkSQLConf("spark.paimon.write.merge-schema" -> "true") {
        sql("CREATE TABLE t (a INT, b STRING)")
        sql("INSERT INTO t VALUES (1, '1'), (2, '2')")

        // new columns
        sql("INSERT INTO t BY NAME SELECT 3 AS a, '3' AS b, 3 AS c")
        checkAnswer(
          sql("SELECT * FROM t ORDER BY a"),
          Seq(Row(1, "1", null), Row(2, "2", null), Row(3, "3", 3))
        )
      }
    }
  }

  test("Write merge schema with REST catalog: MERGE INTO and concurrent schema conflict") {
    withTable("t") {
      sql("CREATE TABLE t (a INT, b STRING)")
      sql("INSERT INTO t VALUES (1, '1'), (2, '2')")

      withSparkSQLConf("spark.paimon.write.merge-schema" -> "true") {
        sql("""MERGE INTO t
              |USING (
              |  SELECT 1 AS a, 'updated' AS b, named_struct('x', 10) AS payload
              |  UNION ALL
              |  SELECT 3 AS a, '3' AS b, named_struct('x', 30) AS payload
              |) s
              |ON t.a = s.a
              |WHEN MATCHED THEN UPDATE SET *
              |WHEN NOT MATCHED THEN INSERT *""".stripMargin)
      }
      checkAnswer(
        sql("SELECT a, b, payload.x FROM t ORDER BY a"),
        Seq(Row(1, "updated", 10), Row(2, "2", null), Row(3, "3", 30))
      )

      val baseTable = loadTable("t")
      val baseSchemaId = baseTable.schema().id()
      val relation = PaimonRelation.getPaimonRelation(spark.table("t").queryExecution.analyzed)
      val evolvedTable = SchemaEvolutionHelper
        .evolvedTableInMemory(
          baseTable,
          StructType(Seq(StructField("c", IntegerType, nullable = true))),
          spark)
        .get
      val evolvedRelation =
        PaimonMergeActionTags.markPendingSchemaEvolution(relation, baseSchemaId)

      var injectedConflict = false
      val racingTable = new DelegatedFileStoreTable(evolvedTable) {
        override def store(): FileStore[_] = {
          val realStore = super.store()
          java.lang.reflect.Proxy
            .newProxyInstance(
              classOf[FileStore[_]].getClassLoader,
              Array(classOf[FileStore[_]]),
              new java.lang.reflect.InvocationHandler {
                override def invoke(
                    proxy: AnyRef,
                    method: java.lang.reflect.Method,
                    args: Array[AnyRef]): AnyRef = {
                  if (method.getName == "mergeSchema" && args != null && args.length == 5) {
                    val realMod = evolvedTable.catalogEnvironment().schemaModification()
                    val racingMod = new SchemaModification {
                      override def alterSchema(changes: java.util.List[SchemaChange]): Unit =
                        realMod.alterSchema(changes)

                      override def alterSchema(
                          changes: java.util.List[SchemaChange],
                          expectedBaseSchemaId: java.lang.Long): Unit = {
                        // Inject the competing REST alterTable AFTER FileSystemSchemaManager's
                        // initial latest() pre-check so the conflict hits RESTCatalogServer (409).
                        if (!injectedConflict) {
                          injectedConflict = true
                          paimonCatalog.alterTable(
                            Identifier.create(dbName0, "t"),
                            java.util.Collections.singletonList(
                              SchemaChange.addColumn("other", DataTypes.STRING())),
                            false)
                        }
                        realMod.alterSchema(changes, expectedBaseSchemaId)
                      }

                      override def close(): Unit = realMod.close()
                    }
                    try {
                      java.lang.Boolean.valueOf(
                        evolvedTable
                          .schemaManager()
                          .mergeSchema(
                            args(0).asInstanceOf[RowType],
                            args(1).asInstanceOf[java.lang.Boolean].booleanValue(),
                            args(2).asInstanceOf[java.lang.Boolean].booleanValue(),
                            args(3).asInstanceOf[java.lang.Boolean].booleanValue(),
                            racingMod,
                            args(4).asInstanceOf[java.lang.Long]
                          ))
                    } finally {
                      racingMod.close()
                    }
                  } else {
                    try {
                      if (args == null) method.invoke(realStore)
                      else method.invoke(realStore, args: _*)
                    } catch {
                      case e: java.lang.reflect.InvocationTargetException =>
                        throw e.getTargetException
                    }
                  }
                }
              }
            )
            .asInstanceOf[FileStore[_]]
        }

        override def copy(newOptions: java.util.Map[String, String]): FileStoreTable =
          wrapped.copy(newOptions)

        override def copy(newTableSchema: TableSchema): FileStoreTable =
          wrapped.copy(newTableSchema)

        override def copyWithoutTimeTravel(
            newOptions: java.util.Map[String, String]): FileStoreTable =
          wrapped.copyWithoutTimeTravel(newOptions)

        override def copyWithLatestSchema(): FileStoreTable = wrapped.copyWithLatestSchema()

        override def copyWithoutQueryAuth(): FileStoreTable = wrapped.copyWithoutQueryAuth()

        override def switchToBranch(branchName: String): FileStoreTable =
          wrapped.switchToBranch(branchName)
      }

      withSparkSQLConf("spark.paimon.write.merge-schema" -> "true") {
        val ex = intercept[IllegalStateException] {
          SchemaEvolutionHelper.commitEvolvedSchemaAtExecution(racingTable, evolvedRelation, spark)
        }
        assert(ex.getMessage.contains("changed concurrently"))

        // Cache was invalidated on conflict, so retrying MERGE INTO succeeds without manual REFRESH.
        sql("""MERGE INTO t
              |USING (
              |  SELECT 1 AS a, 'retried' AS b, named_struct('x', 11) AS payload,
              |         'ok' AS other, 99 AS c
              |) s
              |ON t.a = s.a
              |WHEN MATCHED THEN UPDATE SET *""".stripMargin)
      }
      assert(injectedConflict)
      val latestSchema = paimonCatalog.getTable(Identifier.create(dbName0, "t")).rowType()
      assert(
        scala.collection.JavaConverters.asScalaBuffer(latestSchema.getFieldNames).toSeq ==
          Seq("a", "b", "payload", "other", "c"))
      checkAnswer(
        sql("SELECT a, b, payload.x, other, c FROM t ORDER BY a"),
        Seq(
          Row(1, "retried", 11, "ok", 99),
          Row(2, "2", null, null, null),
          Row(3, "3", 30, null, null))
      )
    }
  }
}
