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

package org.apache.spark.sql.execution.shim

import org.apache.paimon.Snapshot
import org.apache.paimon.spark.SparkCatalog
import org.apache.paimon.spark.catalog.SparkBaseCatalog
import org.apache.paimon.spark.write.PaimonWriteOptions

import org.apache.spark.sql.{SparkSession, Strategy}
import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, ReplaceTable, ReplaceTableAsSelect}
import org.apache.spark.sql.connector.catalog.{CatalogV2Util, TableCatalog}
import org.apache.spark.sql.execution.PaimonTableAsSelectHelper.{canStageReplace, checkNonAtomicSelfReference, isV1SaveAsTableOverwrite, makeQualifiedDBObjectPath, pinSnapshotInQuery, rewriteToOverwrite, splitTableAndWriteOptions, supportsCatalog}
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.execution.datasources.v2.{AtomicReplaceTableAsSelectExec, AtomicReplaceTableExec, DataSourceV2Strategy, PaimonTableAsSelectWriteExec, ReplaceTableAsSelectExec, ReplaceTableExec}

import scala.collection.JavaConverters._

case class PaimonReplaceTableAsSelectStrategy(spark: SparkSession) extends Strategy {

  // Keep Spark's replacement planning and prepare the write after the target table is created.
  override def apply(plan: LogicalPlan): Seq[SparkPlan] = {
    plan match {
      case ReplaceTableAsSelect(
            catalog: SparkBaseCatalog,
            ident,
            parts,
            query,
            props,
            options,
            orCreate) if supportsCatalog(catalog, props.get(TableCatalog.PROP_PROVIDER).orNull) =>
        if (isV1SaveAsTableOverwrite) {
          val overwrite = rewriteToOverwrite(spark, catalog, ident, query, options)
          if (overwrite.isDefined) {
            val qe = spark.sessionState.executePlan(overwrite.get)
            return qe.sparkPlan :: Nil
          }
        }
        val (tableOptions, writeOptions) = splitTableAndWriteOptions(options)
        val mergedProps = props ++ tableOptions
        val qualifiedProps = mergedProps.get(TableCatalog.PROP_LOCATION) match {
          case Some(loc) =>
            mergedProps.updated(TableCatalog.PROP_LOCATION, makeQualifiedDBObjectPath(spark, loc))
          case None => mergedProps
        }
        val properties = CatalogV2Util.withDefaultOwnership(qualifiedProps)
        val providerOpt = properties.get(TableCatalog.PROP_PROVIDER)
        catalog match {
          case paimon: SparkCatalog =>
            paimon.checkPartitionedFormatTableCtas(
              ident,
              providerOpt.orNull,
              parts.nonEmpty,
              properties.asJava)
          case _ =>
        }
        val stageable = canStageReplace(
          spark,
          catalog,
          ident,
          providerOpt,
          properties,
          properties.get(TableCatalog.PROP_LOCATION),
          parts,
          query.output.map(_.name))
        if (!stageable) {
          checkNonAtomicSelfReference(catalog, ident, query)
        }
        val operation =
          if (orCreate) Snapshot.Operation.CREATE_OR_REPLACE_TABLE_AS_SELECT
          else Snapshot.Operation.REPLACE_TABLE_AS_SELECT
        val pinnedQuery = pinSnapshotInQuery(catalog, ident, query)
        val updatedPlan = ReplaceTableAsSelect(
          catalog,
          ident,
          parts,
          pinnedQuery,
          qualifiedProps,
          writeOptions + (PaimonWriteOptions.OPERATION_OPTION -> operation.name()),
          orCreate)
        return new DataSourceV2Strategy(spark)
          .apply(updatedPlan)
          .map {
            case exec: AtomicReplaceTableAsSelectExec if !stageable =>
              ReplaceTableAsSelectExec(
                exec.catalog,
                exec.ident,
                exec.partitioning,
                exec.plan,
                exec.query,
                exec.properties,
                exec.writeOptions,
                exec.orCreate,
                exec.invalidateCache)
            case other => other
          }
          .map(exec => PaimonTableAsSelectWriteExec.prepare(exec))
      case _ =>
    }
    Nil
  }
}

case class PaimonReplaceTableStrategy(spark: SparkSession) extends Strategy {

  override def apply(plan: LogicalPlan): Seq[SparkPlan] = {
    plan match {
      case replace @ ReplaceTable(catalog: SparkBaseCatalog, ident, columns, parts, props, orCreate)
          if supportsCatalog(catalog, props.get(TableCatalog.PROP_PROVIDER).orNull) =>
        val qualifiedProps = props.get(TableCatalog.PROP_LOCATION) match {
          case Some(loc) =>
            props.updated(TableCatalog.PROP_LOCATION, makeQualifiedDBObjectPath(spark, loc))
          case None => props
        }
        val properties = CatalogV2Util.withDefaultOwnership(qualifiedProps)
        val stageable = canStageReplace(
          spark,
          catalog,
          ident,
          properties.get(TableCatalog.PROP_PROVIDER),
          properties,
          properties.get(TableCatalog.PROP_LOCATION),
          parts,
          replace.tableSchema.fieldNames.toSeq
        )
        val updatedPlan = ReplaceTable(catalog, ident, columns, parts, qualifiedProps, orCreate)
        if (!stageable) {
          return new DataSourceV2Strategy(spark)
            .apply(updatedPlan)
            .map {
              case exec: AtomicReplaceTableExec =>
                ReplaceTableExec(
                  exec.catalog,
                  exec.identifier,
                  exec.tableSchema,
                  exec.partitioning,
                  exec.tableProperties,
                  exec.orCreate,
                  exec.invalidateCache)
              case other => other
            }
        }
        return new DataSourceV2Strategy(spark).apply(updatedPlan)
      case _ =>
    }
    Nil
  }
}
