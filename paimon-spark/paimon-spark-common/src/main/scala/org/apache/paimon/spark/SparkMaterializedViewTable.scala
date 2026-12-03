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

import org.apache.paimon.CoreOptions.MATERIALIZED_TABLE_MAINTENANCE_COLUMNS
import org.apache.paimon.table.FileStoreTable
import org.apache.paimon.table.materialized.DataEvolutionMaterializedTableRefresh.SOURCE_ROW_ID

import org.apache.spark.sql.PaimonUtils
import org.apache.spark.sql.connector.catalog.{SupportsRead, Table, TableCapability, TableCatalog}
import org.apache.spark.sql.connector.expressions.{Expression, Literal, NamedReference, Transform}
import org.apache.spark.sql.connector.expressions.filter.Predicate
import org.apache.spark.sql.connector.read.ScanBuilder
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.util.CaseInsensitiveStringMap

import java.util.{Collections, HashMap => JHashMap, Map => JMap, Set => JSet}

import scala.collection.JavaConverters._

/** The Spark relation for a materialization created by CREATE MATERIALIZED VIEW. */
final case class SparkMaterializedViewTable(table: FileStoreTable) extends Table with SupportsRead {

  override def name: String = table.fullName()

  override lazy val schema: StructType = {
    val hidden = SparkMaterializedViewTable.maintenanceColumns(table) + SOURCE_ROW_ID
    StructType(SparkTypeUtils.fromPaimonRowType(table.rowType()).fields.filterNot {
      field => hidden.contains(field.name)
    })
  }

  override def partitioning: Array[Transform] =
    table.partitionKeys().asScala.map(PaimonUtils.identityTransform).toArray

  override def capabilities(): JSet[TableCapability] =
    Collections.singleton(TableCapability.BATCH_READ)

  override def properties(): JMap[String, String] = {
    val properties = new JHashMap[String, String](table.options())
    properties.put(TableCatalog.PROP_PROVIDER, SparkSource.NAME)
    properties
  }

  override def newScanBuilder(options: CaseInsensitiveStringMap): ScanBuilder = {
    val builder = new PaimonScanBuilder(table.copy(options.asCaseSensitiveMap())) {
      override def pushPredicates(predicates: Array[Predicate]): Array[Predicate] = {
        val (pushable, residual) = predicates.partition(canPrune)
        val postScan = super.pushPredicates(pushable)
        hasPostScanPredicates = hasPostScanPredicates || residual.nonEmpty
        postScan ++ residual
      }
    }
    builder.pruneColumns(schema)
    builder
  }

  private def canPrune(expression: Expression): Boolean = expression match {
    case predicate: Predicate =>
      SparkMaterializedViewTable.PrunablePredicates.contains(predicate.name()) &&
      predicate.children().forall(canPrune)
    case reference: NamedReference if reference.fieldNames().length == 1 =>
      schema.fields
        .find(_.name == reference.fieldNames()(0))
        .exists(field => SparkMaterializedView.supportsFileComparison(field.dataType))
    case literal: Literal[_] =>
      literal.value() == null || SparkMaterializedView.supportsFileComparison(literal.dataType())
    case _ => false
  }
}

object SparkMaterializedViewTable {
  private[spark] def maintenanceColumns(table: FileStoreTable): Set[String] =
    Option(table.options().get(MATERIALIZED_TABLE_MAINTENANCE_COLUMNS.key()))
      .filter(_.nonEmpty)
      .fold(Set.empty[String])(_.split(",").toSet)

  private val PrunablePredicates =
    Set("=", "<=>", "<>", ">", ">=", "<", "<=", "IN", "IS_NULL", "IS_NOT_NULL", "AND", "OR", "NOT")
}
