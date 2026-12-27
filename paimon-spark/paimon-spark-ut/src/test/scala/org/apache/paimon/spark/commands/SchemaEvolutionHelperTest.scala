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

package org.apache.paimon.spark.commands

import org.apache.paimon.schema.{SchemaChange, TableSchema}
import org.apache.paimon.spark.{PaimonSparkTestBase, SparkTable, SparkTypeUtils}
import org.apache.paimon.table.{CatalogEnvironment, DelegatedFileStoreTable, FileStoreTable, SchemaModification}
import org.apache.paimon.types.{DataField, DataTypes}

import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.types.{IntegerType, LongType, StructField, StructType}
import org.assertj.core.api.Assertions.{assertThat, assertThatThrownBy}

import java.util.{Arrays, Collections, List => JList}
import java.util.concurrent.atomic.AtomicBoolean

import scala.collection.JavaConverters._

class SchemaEvolutionHelperTest extends PaimonSparkTestBase {

  private val char3Type = SparkTypeUtils.fromPaimonType(DataTypes.CHAR(3))

  private def withWrappedSchemaModification(
      table: FileStoreTable,
      wrap: SchemaModification => SchemaModification): FileStoreTable = {
    new DelegatedFileStoreTable(table) {
      override def catalogEnvironment(): CatalogEnvironment = {
        val env = wrapped.catalogEnvironment()
        new CatalogEnvironment(
          env.identifier(),
          env.uuid(),
          env.catalogLoader(),
          env.lockFactory(),
          env.lockContext(),
          env.catalogContext(),
          env.supportsVersionManagement(),
          false) {
          override def schemaModification(): SchemaModification = {
            wrap(env.schemaModification())
          }
        }
      }

      override def copy(newTableSchema: TableSchema): FileStoreTable =
        wrapped.copy(newTableSchema)

      override def copy(dynamicOptions: java.util.Map[String, String]): FileStoreTable =
        wrapped.copy(dynamicOptions)

      override def copyWithLatestSchema(): FileStoreTable =
        wrapped.copyWithLatestSchema()

      override def copyWithoutQueryAuth(): FileStoreTable =
        wrapped.copyWithoutQueryAuth()

      override def copyWithoutTimeTravel(
          dynamicOptions: java.util.Map[String, String]): FileStoreTable =
        wrapped.copyWithoutTimeTravel(dynamicOptions)

      override def switchToBranch(branchName: String): FileStoreTable =
        wrapped.switchToBranch(branchName)
    }
  }

  test(
    "MERGE schema evolution rejects concurrent rename after last read without widening wrong column") {
    withTable("char_pk_rename") {
      withSparkSQLConf(
        "spark.paimon.write.merge-schema" -> "true",
        "spark.paimon.write.merge-schema.type-widening" -> "true") {
        sql("""
              |CREATE TABLE char_pk_rename (k CHAR(3), v INT, other INT)
              |TBLPROPERTIES ('primary-key'='k', 'bucket'='4', 'file.format'='parquet')
              |""".stripMargin)

        val baseTable = loadTable("char_pk_rename")
        val baseSchema = baseTable.schema()
        val widenedDataSchema = StructType(
          Seq(
            StructField("k", char3Type),
            StructField("v", LongType),
            StructField("other", IntegerType)))
        val plannedTable =
          SchemaEvolutionHelper.evolvedTableInMemory(baseTable, widenedDataSchema, spark).get
        assertThat(plannedTable.schema().id()).isEqualTo(1L)
        assertThat(plannedTable.schema().fields().get(1).`type`()).isEqualTo(DataTypes.BIGINT())

        val injected = new AtomicBoolean(false)
        val wrappedTable = withWrappedSchemaModification(
          plannedTable,
          delegate =>
            new SchemaModification {
              override def alterSchema(changes: JList[SchemaChange]): Unit = {
                delegate.alterSchema(changes)
              }

              override def alterSchema(
                  expectedBaseSchema: TableSchema,
                  changes: JList[SchemaChange]): Boolean = {
                if (injected.compareAndSet(false, true)) {
                  // Inject atomic rename v -> old_v, other -> v after the latest-schema read.
                  paimonCatalog.alterTable(
                    baseTable.catalogEnvironment().identifier(),
                    Arrays.asList(
                      SchemaChange.renameColumn("v", "old_v"),
                      SchemaChange.renameColumn("other", "v")),
                    false)
                }
                delegate.alterSchema(expectedBaseSchema, changes)
              }

              override def close(): Unit = delegate.close()
            }
        )
        val relation = DataSourceV2Relation.create(SparkTable(wrappedTable), None, None)

        assertThatThrownBy(
          () =>
            SchemaEvolutionHelper.commitEvolvedSchemaAtExecution(
              wrappedTable,
              relation,
              spark,
              Some(baseSchema)))
          .isInstanceOf(classOf[IllegalStateException])
          .hasMessageContaining("changed concurrently")
        assertThat(injected.get()).isTrue()

        val reopened = loadTable("char_pk_rename")
        assert(reopened.schemaManager().listAllIds().asScala == Seq(0L, 1L))
        assertThat(reopened.schema().id()).isEqualTo(1L)
        assert(
          reopened.schema().fields().asScala == Seq(
            new DataField(0, "k", DataTypes.CHAR(3).notNull()),
            new DataField(1, "old_v", DataTypes.INT()),
            new DataField(2, "v", DataTypes.INT())))
      }
    }
  }

  test("MERGE schema evolution reuses concurrent identical schema published after last read") {
    withTable("char_pk_identical") {
      withSparkSQLConf(
        "spark.paimon.write.merge-schema" -> "true",
        "spark.paimon.write.merge-schema.type-widening" -> "true") {
        sql("""
              |CREATE TABLE char_pk_identical (k CHAR(3), v INT, other INT)
              |TBLPROPERTIES ('primary-key'='k', 'bucket'='4', 'file.format'='parquet')
              |""".stripMargin)

        val baseTable = loadTable("char_pk_identical")
        val baseSchema = baseTable.schema()
        val widenedDataSchema = StructType(
          Seq(
            StructField("k", char3Type),
            StructField("v", LongType),
            StructField("other", IntegerType)))
        val plannedTable =
          SchemaEvolutionHelper.evolvedTableInMemory(baseTable, widenedDataSchema, spark).get

        val injected = new AtomicBoolean(false)
        val wrappedTable = withWrappedSchemaModification(
          plannedTable,
          delegate =>
            new SchemaModification {
              override def alterSchema(changes: JList[SchemaChange]): Unit = {
                throw new AssertionError("Unconditional alterSchema should not be called.")
              }

              override def alterSchema(
                  expectedBaseSchema: TableSchema,
                  changes: JList[SchemaChange]): Boolean = {
                if (injected.compareAndSet(false, true)) {
                  paimonCatalog.alterTable(
                    baseTable.catalogEnvironment().identifier(),
                    Collections.singletonList(
                      SchemaChange.updateColumnType("v", DataTypes.BIGINT())),
                    false)
                }
                delegate.alterSchema(expectedBaseSchema, changes)
              }

              override def close(): Unit = delegate.close()
            }
        )
        val relation = DataSourceV2Relation.create(SparkTable(wrappedTable), None, None)

        val published = SchemaEvolutionHelper.commitEvolvedSchemaAtExecution(
          wrappedTable,
          relation,
          spark,
          Some(baseSchema))
        assertThat(injected.get()).isTrue()
        assertThat(published.schema().id()).isEqualTo(1L)
        val reopened = loadTable("char_pk_identical")
        assert(reopened.schemaManager().listAllIds().asScala == Seq(0L, 1L))
        assertThat(reopened.schema().fields().get(1).`type`()).isEqualTo(DataTypes.BIGINT())
      }
    }
  }

  test("MERGE schema evolution rejects concurrent schema with stricter NOT NULL nested field") {
    withTable("char_pk_not_null") {
      withSparkSQLConf("spark.paimon.write.merge-schema" -> "true") {
        sql("""
              |CREATE TABLE char_pk_not_null (k CHAR(3), v INT)
              |TBLPROPERTIES ('primary-key'='k', 'bucket'='4', 'file.format'='parquet')
              |""".stripMargin)

        val baseTable = loadTable("char_pk_not_null")
        val baseSchema = baseTable.schema()
        val evolvedDataSchema = StructType(
          Seq(
            StructField("k", char3Type),
            StructField("v", IntegerType),
            StructField("s", StructType(Seq(StructField("x", IntegerType, nullable = true))))))
        val plannedTable =
          SchemaEvolutionHelper.evolvedTableInMemory(baseTable, evolvedDataSchema, spark).get

        val injected = new AtomicBoolean(false)
        val wrappedTable = withWrappedSchemaModification(
          plannedTable,
          delegate =>
            new SchemaModification {
              override def alterSchema(changes: JList[SchemaChange]): Unit = {
                throw new AssertionError("Unconditional alterSchema should not be called.")
              }

              override def alterSchema(
                  expectedBaseSchema: TableSchema,
                  changes: JList[SchemaChange]): Boolean = {
                if (injected.compareAndSet(false, true)) {
                  paimonCatalog.alterTable(
                    baseTable.catalogEnvironment().identifier(),
                    Collections.singletonList(
                      SchemaChange.addColumn(
                        "s",
                        DataTypes.ROW(new DataField(0, "x", DataTypes.INT().notNull())))),
                    false
                  )
                }
                delegate.alterSchema(expectedBaseSchema, changes)
              }

              override def close(): Unit = delegate.close()
            }
        )
        val relation = DataSourceV2Relation.create(SparkTable(wrappedTable), None, None)

        assertThatThrownBy(
          () =>
            SchemaEvolutionHelper.commitEvolvedSchemaAtExecution(
              wrappedTable,
              relation,
              spark,
              Some(baseSchema)))
          .isInstanceOf(classOf[IllegalStateException])
          .hasMessageContaining("changed concurrently")
        assertThat(injected.get()).isTrue()

        val reopened = loadTable("char_pk_not_null")
        assert(reopened.schemaManager().listAllIds().asScala == Seq(0L, 1L))
        assertThat(reopened.schema().id()).isEqualTo(1L)
      }
    }
  }

  test(
    "MERGE schema evolution fails before applying changes when conditional publication is unsupported") {
    withTable("char_pk_unsupported") {
      withSparkSQLConf(
        "spark.paimon.write.merge-schema" -> "true",
        "spark.paimon.write.merge-schema.type-widening" -> "true") {
        sql("""
              |CREATE TABLE char_pk_unsupported (k CHAR(3), v INT, other INT)
              |TBLPROPERTIES ('primary-key'='k', 'bucket'='4', 'file.format'='parquet')
              |""".stripMargin)

        val baseTable = loadTable("char_pk_unsupported")
        val baseSchema = baseTable.schema()
        val widenedDataSchema = StructType(
          Seq(
            StructField("k", char3Type),
            StructField("v", LongType),
            StructField("other", IntegerType)))
        val plannedTable =
          SchemaEvolutionHelper.evolvedTableInMemory(baseTable, widenedDataSchema, spark).get

        val unconditionalCalled = new AtomicBoolean(false)
        val closed = new AtomicBoolean(false)
        val wrappedTable = withWrappedSchemaModification(
          plannedTable,
          delegate =>
            new SchemaModification {
              override def alterSchema(changes: JList[SchemaChange]): Unit = {
                unconditionalCalled.set(true)
                delegate.alterSchema(changes)
              }

              override def close(): Unit = {
                closed.set(true)
                delegate.close()
              }
            }
        )
        val relation = DataSourceV2Relation.create(SparkTable(wrappedTable), None, None)

        assertThatThrownBy(
          () =>
            SchemaEvolutionHelper.commitEvolvedSchemaAtExecution(
              wrappedTable,
              relation,
              spark,
              Some(baseSchema)))
          .isInstanceOf(classOf[UnsupportedOperationException])
          .hasMessageContaining("conditional schema alteration")
        assertThat(unconditionalCalled.get()).isFalse()
        assertThat(closed.get()).isTrue()

        val reopened = loadTable("char_pk_unsupported")
        assert(reopened.schemaManager().listAllIds().asScala == Seq(0L))
        assertThat(reopened.schema().id()).isEqualTo(0L)
        assertThat(reopened.schema().fields().get(1).`type`()).isEqualTo(DataTypes.INT())
      }
    }
  }
}
