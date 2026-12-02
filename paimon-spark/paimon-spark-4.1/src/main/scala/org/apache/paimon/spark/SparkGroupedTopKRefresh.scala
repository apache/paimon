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

package org.apache.paimon.spark

import org.apache.paimon.CoreOptions.{BUCKET, DATA_EVOLUTION_ENABLED, DELETION_VECTORS_ENABLED, FILE_FORMAT, ROW_TRACKING_ENABLED, TYPE}
import org.apache.paimon.TableType
import org.apache.paimon.catalog.Catalog
import org.apache.paimon.catalog.Identifier.DEFAULT_MAIN_BRANCH
import org.apache.paimon.schema.{Schema, SchemaChange}
import org.apache.paimon.spark.SparkMaterializedViewIntermediateTable._
import org.apache.paimon.spark.catalog.WithPaimonCatalog
import org.apache.paimon.spark.utils.CatalogUtils.toIdentifier
import org.apache.paimon.table.FileStoreTable
import org.apache.paimon.utils.JsonSerdeUtil

import org.apache.spark.sql.{PaimonUtils, SparkSession}
import org.apache.spark.sql.catalyst.expressions.AttributeReference
import org.apache.spark.sql.catalyst.planning.PhysicalOperation
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, LogicalPlan}
import org.apache.spark.sql.connector.catalog.{Identifier, TableCatalog}
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.types.{StructField, StructType}

import java.util.{Collections, UUID}

import scala.collection.JavaConverters._

/** Persists a grouped input so an ordered limit can consume its changed rows. */
private[spark] object SparkGroupedTopKRefresh {

  def bind(
      spark: SparkSession,
      query: LogicalPlan,
      catalog: TableCatalog,
      identifier: Identifier,
      directRefresh: FileStoreTable => Unit): FileStoreTable => Unit = {
    val input = SparkMaterializedTopKRefresh
      .bind(query)
      .filter(_ => SparkMaterializedTopKRefresh.orderedLimitOperators(query).nonEmpty)
      .map(_.input)
    input match {
      case Some(groups: Aggregate) if query.subqueriesAll.isEmpty && eligible(groups) =>
        val output = groups.output.map(_.asInstanceOf[AttributeReference])
        val schema = StructType(
          output.map(field => StructField(field.name, field.dataType, field.nullable)))
        val refreshGroups = SparkMaterializedQueryRefresh.bind(spark, groups)
        target => {
          if (!canOwnIntermediate(target)) {
            directRefresh(target)
          } else {
            val (view, intermediate) = loadOrCreate(catalog, identifier, target, schema)
            val existing = SparkTypeUtils.fromPaimonRowType(intermediate.rowType())
            if (PaimonUtils.equalsIgnoreCompatibleNullability(schema, existing)) {
              refreshGroups(intermediate)
              // Keep the resolved IDs used by the sort and any projections above the grouped input.
              val relation = DataSourceV2Relation
                .create(SparkTable(intermediate), None, None)
                .copy(output = output)
              val consumer = query.transformDown { case node if node eq groups => relation }
              SparkMaterializedQueryRefresh.bind(spark, consumer)(view)
            } else {
              directRefresh(view)
            }
          }
        }
      case _ => directRefresh
    }
  }

  private def canOwnIntermediate(target: FileStoreTable): Boolean =
    !target.catalogEnvironment().isExternal &&
      target.snapshotManager().branch() == DEFAULT_MAIN_BRANCH

  private def eligible(groups: Aggregate): Boolean = groups.child match {
    case PhysicalOperation(_, _, _: DataSourceV2Relation) =>
      groups.groupingExpressions.nonEmpty &&
      groups.output.forall(SparkMaterializedQueryRefresh.canPushKeyFilter) &&
      groups.output.map(_.name).distinct.size == groups.output.size &&
      SparkMaterializedQueryRefresh.preferIncrementalQuery(groups)
    case _ => false
  }

  private def loadOrCreate(
      catalog: TableCatalog,
      identifier: Identifier,
      target: FileStoreTable,
      fields: StructType): (FileStoreTable, FileStoreTable) = {
    val paimon = catalog.asInstanceOf[WithPaimonCatalog].paimonCatalog()
    val ownerIdentifier = toIdentifier(identifier, catalog.name())
    val link = linkedTable(target)
    val stage = link.orElseGet(() => nameFor(ownerIdentifier))
    val current = load(paimon, stage)
    val collision = s"Intermediate table name ${stage.getFullName} is already in use."
    if (!current.isPresent) {
      val stageIdentifier = Identifier.of(Array(stage.getDatabaseName), stage.getObjectName)
      require(!SparkMaterializedView.viewExists(catalog, stageIdentifier), collision)
    }
    val (view, owner) = if (link.isPresent) {
      val token = target.schema().options().get(INTERMEDIATE_OWNER)
      require(token != null, s"The intermediate table for ${target.fullName()} needs an owner.")
      (target, token)
    } else {
      require(!current.isPresent, collision)
      val token = UUID.randomUUID().toString
      // Persist the link first so a failed CREATE rolls back both catalog tables.
      paimon.alterTable(
        ownerIdentifier,
        Seq(
          SchemaChange.setOption(INTERMEDIATE_TABLE, JsonSerdeUtil.toFlatJson(stage)),
          SchemaChange.setOption(INTERMEDIATE_OWNER, token)).asJava,
        false
      )
      catalog.invalidateTable(identifier)
      (catalog.loadTable(identifier).asInstanceOf[SparkMaterializedViewTable].table, token)
    }
    val table = current.orElseGet {
      () =>
        val options = Map(
          TYPE.key() -> TableType.TABLE.toString,
          BUCKET.key() -> "-1",
          ROW_TRACKING_ENABLED.key() -> "true",
          DATA_EVOLUTION_ENABLED.key() -> "true",
          DELETION_VECTORS_ENABLED.key() -> "true",
          FILE_FORMAT.key() -> view.coreOptions().fileFormatString(),
          INTERMEDIATE_OWNER -> owner
        )
        try {
          paimon.createTable(
            stage,
            new Schema(
              SparkTypeUtils.toPaimonRowType(fields).getFields,
              Collections.emptyList[String](),
              Collections.emptyList[String](),
              options.asJava,
              null),
            false
          )
        } catch {
          case _: Catalog.TableAlreadyExistException =>
        }
        load(paimon, stage).orElseThrow(() => new Catalog.TableNotExistException(stage))
    }
    require(isOwnedBy(table, owner), collision)
    val intermediate = table.asInstanceOf[FileStoreTable]
    require(!intermediate.catalogEnvironment().isExternal, "Expected a managed intermediate table.")
    (view, intermediate)
  }
}
