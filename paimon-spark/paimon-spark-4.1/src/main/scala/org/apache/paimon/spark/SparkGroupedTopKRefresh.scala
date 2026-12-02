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
import org.apache.paimon.catalog.Identifier.DEFAULT_MAIN_BRANCH
import org.apache.paimon.spark.utils.CatalogUtils.toIdentifier
import org.apache.paimon.table.FileStoreTable

import org.apache.spark.sql.{PaimonUtils, SparkSession}
import org.apache.spark.sql.catalyst.expressions.AttributeReference
import org.apache.spark.sql.catalyst.planning.PhysicalOperation
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, LogicalPlan}
import org.apache.spark.sql.connector.catalog.{Identifier, StagingTableCatalog, TableCatalog}
import org.apache.spark.sql.connector.expressions.Transform
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.types.{StructField, StructType}

import scala.collection.JavaConverters._

/** Persists a grouped input so an ordered limit can consume its changed rows. */
private[spark] object SparkGroupedTopKRefresh {

  def bind(
      spark: SparkSession,
      query: LogicalPlan,
      catalog: StagingTableCatalog,
      identifier: Identifier,
      creating: Boolean,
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
          if (target.snapshotManager().branch() != DEFAULT_MAIN_BRANCH) {
            directRefresh(target)
          } else {
            val view = toIdentifier(identifier, catalog.name())
            val stage =
              Identifier.of(Array(view.getDatabaseName), view.getTableName + "__mv_groups")

            def refresh(): Unit = {
              catalog.invalidateTable(stage)
              val intermediate = catalog.loadTable(stage) match {
                case SparkTable(table: FileStoreTable) => table
                case _ => throw new IllegalArgumentException(s"$stage must be a Paimon table.")
              }
              val existing = SparkTypeUtils.fromPaimonRowType(intermediate.rowType())
              require(
                PaimonUtils.equalsIgnoreCompatibleNullability(schema, existing),
                s"Intermediate table $stage schema must match the grouped output.")
              if (!creating) {
                val source = s"${intermediate.uuid()}@${intermediate.snapshotManager().branch()}"
                val previous = Option(target.snapshotManager().latestSnapshot())
                  .flatMap(snapshot => Option(snapshot.refreshState()))
                require(
                  previous.exists(_.sourceSnapshots().containsKey(source)),
                  s"Intermediate table $stage does not match the view's source snapshot.")
              }
              refreshGroups(intermediate)
              // Keep the resolved IDs used by the sort and projections above the grouped input.
              val relation = DataSourceV2Relation
                .create(SparkTable(intermediate), None, None)
                .copy(output = output)
              val consumer = query.transformDown { case node if node eq groups => relation }
              SparkMaterializedQueryRefresh.bind(spark, consumer)(target)
            }

            if (creating) {
              val options = Map(
                TableCatalog.PROP_PROVIDER -> SparkSource.NAME,
                TYPE.key() -> TableType.TABLE.toString,
                BUCKET.key() -> "-1",
                ROW_TRACKING_ENABLED.key() -> "true",
                DATA_EVOLUTION_ENABLED.key() -> "true",
                DELETION_VECTORS_ENABLED.key() -> "true",
                FILE_FORMAT.key() -> target.coreOptions().fileFormatString()
              )
              val staged =
                catalog.stageCreate(stage, schema, Array.empty[Transform], options.asJava)
              PaimonUtils.withFailureCleanup {
                refresh()
                staged.commitStagedChanges()
              }(staged.abortStagedChanges())
            } else {
              refresh()
            }
          }
        }
      case _ => directRefresh
    }
  }

  private def eligible(groups: Aggregate): Boolean = groups.child match {
    case PhysicalOperation(_, _, _: DataSourceV2Relation) =>
      groups.groupingExpressions.nonEmpty &&
      groups.output.forall(SparkMaterializedQueryRefresh.canPushKeyFilter) &&
      groups.output.map(_.name).distinct.size == groups.output.size &&
      SparkMaterializedQueryRefresh.preferIncrementalQuery(groups)
    case _ => false
  }

}
