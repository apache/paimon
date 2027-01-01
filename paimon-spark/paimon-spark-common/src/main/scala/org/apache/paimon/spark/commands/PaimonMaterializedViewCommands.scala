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

import org.apache.paimon.spark.{SparkMaterializedView, SparkMaterializedViewTable}
import org.apache.paimon.spark.catalog.WithPaimonCatalog

import org.apache.spark.sql.{Row, SparkSession}
import org.apache.spark.sql.connector.catalog.{Identifier, StagingTableCatalog}
import org.apache.spark.sql.execution.command.LeafRunnableCommand
import org.apache.spark.sql.internal.StaticSQLConf.GLOBAL_TEMP_DATABASE

case class CreatePaimonMaterializedViewCommand(
    name: Seq[String],
    definition: String,
    partitionColumns: Seq[String],
    ifNotExists: Boolean,
    comment: Option[String] = None,
    properties: Map[String, String] = Map.empty)
  extends LeafRunnableCommand {

  override def run(sparkSession: SparkSession): Seq[Row] = {
    val (catalog, ident) = PaimonMaterializedViewCommands.resolve(sparkSession, name)
    SparkMaterializedView.create(
      sparkSession,
      catalog,
      ident,
      definition,
      partitionColumns,
      ifNotExists,
      comment,
      properties)
    Nil
  }
}

case class RefreshPaimonMaterializedViewCommand(name: Seq[String]) extends LeafRunnableCommand {

  override def run(sparkSession: SparkSession): Seq[Row] = {
    val (catalog, ident) = PaimonMaterializedViewCommands.resolve(sparkSession, name)
    // Another catalog may have replaced the target since it was last loaded.
    catalog.invalidateTable(ident)
    catalog.loadTable(ident) match {
      case view: SparkMaterializedViewTable =>
        SparkMaterializedView.refresh(sparkSession, catalog, ident, view)
      case _ => throw new IllegalArgumentException(s"$ident is not a Paimon materialized view.")
    }
    Nil
  }
}

private object PaimonMaterializedViewCommands {

  def resolve(spark: SparkSession, name: Seq[String]): (StagingTableCatalog, Identifier) = {
    val analyzer = spark.sessionState.analyzer
    val globalTempDb = spark.sessionState.conf.getConf(GLOBAL_TEMP_DATABASE)
    name match {
      case Seq(db, _, _*) if db.equalsIgnoreCase(globalTempDb) =>
        throw new IllegalArgumentException(
          s"Materialized views cannot use the global temporary namespace '$db'.")
      case analyzer.CatalogAndIdentifier(catalog: StagingTableCatalog, ident)
          if catalog.isInstanceOf[WithPaimonCatalog] =>
        (catalog, ident)
      case _ =>
        throw new IllegalArgumentException("Materialized views require a Paimon catalog.")
    }
  }
}
