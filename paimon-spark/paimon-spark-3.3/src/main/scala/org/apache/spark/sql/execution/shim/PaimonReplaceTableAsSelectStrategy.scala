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
import org.apache.spark.sql.catalyst.analysis.ResolvedDBObjectName
import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, ReplaceTable, ReplaceTableAsSelect, TableSpec}
import org.apache.spark.sql.connector.catalog.CatalogV2Util
import org.apache.spark.sql.execution.{PaimonTableAsSelectHelper, SparkPlan}
import org.apache.spark.sql.execution.PaimonTableAsSelectHelper.{canAtomicReplace, checkNonAtomicSelfReference, isV1SaveAsTableOverwrite, pinSnapshotInQuery, rewriteToOverwrite, splitTableAndWriteOptions, supportsCatalog}
import org.apache.spark.sql.execution.datasources.v2.{AtomicReplaceTableAsSelectExec, AtomicReplaceTableExec, DataSourceV2Strategy, PaimonTableAsSelectWriteExec, ReplaceTableAsSelectExec, ReplaceTableExec}

import scala.collection.JavaConverters._

case class PaimonReplaceTableAsSelectStrategy(spark: SparkSession)
  extends Strategy
  with PaimonTableAsSelectHelper {

  import org.apache.spark.sql.connector.catalog.CatalogV2Implicits._

  // Keep Spark's replacement planning and prepare the write after the target table is created.
  override def apply(plan: LogicalPlan): Seq[SparkPlan] = {
    plan match {
      case ReplaceTableAsSelect(
            name @ ResolvedDBObjectName(catalog: SparkBaseCatalog, ident),
            parts,
            query,
            tableSpec: TableSpec,
            options,
            orCreate) if supportsCatalog(catalog, tableSpec.provider.orNull) =>
        val v2Ident = ident.asIdentifier
        if (isV1SaveAsTableOverwrite) {
          val overwrite = rewriteToOverwrite(spark, catalog, v2Ident, query, options)
          if (overwrite.isDefined) {
            val qe = spark.sessionState.executePlan(overwrite.get)
            return qe.sparkPlan :: Nil
          }
        }
        val (tableOptions, writeOptions) = splitTableAndWriteOptions(options)
        val qualifiedSpec = qualifyTableSpec(tableSpec, tableOptions)
        val properties = CatalogV2Util.convertTableProperties(qualifiedSpec)
        catalog match {
          case paimon: SparkCatalog =>
            paimon.checkPartitionedFormatTableCtas(
              v2Ident,
              qualifiedSpec.provider.orNull,
              parts.nonEmpty,
              properties.asJava)
          case _ =>
        }
        val stageable =
          canAtomicReplace(spark, catalog, v2Ident, qualifiedSpec, parts, query.output.map(_.name))
        if (!stageable) {
          checkNonAtomicSelfReference(catalog, v2Ident, query)
        }
        val operation =
          if (orCreate) Snapshot.Operation.CREATE_OR_REPLACE_TABLE_AS_SELECT
          else Snapshot.Operation.REPLACE_TABLE_AS_SELECT
        val pinnedQuery = pinSnapshotInQuery(catalog, v2Ident, query)
        val updatedPlan = ReplaceTableAsSelect(
          name,
          parts,
          pinnedQuery,
          qualifiedSpec,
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
                exec.tableSpec,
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

case class PaimonReplaceTableStrategy(spark: SparkSession)
  extends Strategy
  with PaimonTableAsSelectHelper {

  import org.apache.spark.sql.connector.catalog.CatalogV2Implicits._

  override def apply(plan: LogicalPlan): Seq[SparkPlan] = {
    plan match {
      case replace @ ReplaceTable(
            name @ ResolvedDBObjectName(catalog: SparkBaseCatalog, ident),
            columns,
            parts,
            tableSpec: TableSpec,
            orCreate) if supportsCatalog(catalog, tableSpec.provider.orNull) =>
        val qualifiedSpec = qualifyTableSpec(tableSpec, Map.empty)
        val updatedPlan = ReplaceTable(name, columns, parts, qualifiedSpec, orCreate)
        if (
          !canAtomicReplace(
            spark,
            catalog,
            ident.asIdentifier,
            qualifiedSpec,
            parts,
            replace.tableSchema.fieldNames.toSeq)
        ) {
          return new DataSourceV2Strategy(spark)
            .apply(updatedPlan)
            .map {
              case exec: AtomicReplaceTableExec =>
                ReplaceTableExec(
                  exec.catalog,
                  exec.identifier,
                  exec.tableSchema,
                  exec.partitioning,
                  exec.tableSpec,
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
