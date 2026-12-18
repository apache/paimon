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

package org.apache.paimon.spark.extensions

import org.apache.paimon.CoreOptions
import org.apache.paimon.spark.SparkTable
import org.apache.paimon.spark.read.PaimonStatistics
import org.apache.paimon.spark.util.OptionUtils
import org.apache.paimon.stats.Statistics
import org.apache.paimon.table.AppendOnlyFileStoreTable
import org.apache.paimon.table.source.snapshot.TimeTravelUtil

import org.apache.spark.sql.catalyst.expressions.{Attribute, AttributeSet, SubqueryExpression}
import org.apache.spark.sql.catalyst.plans.logical.{Filter, LogicalPlan, Project}
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation

import scala.util.Try

// At the logical rewrite stage the table alone does not reflect per-read overrides.
// Leave those reads and scans with planning side effects to Spark's normal rules.
private[spark] object PaimonAppendRelation {
  private def appendTable(plan: LogicalPlan): Option[AppendOnlyFileStoreTable] = plan match {
    case Project(cols, child) if cols.forall(_.isInstanceOf[Attribute]) => appendTable(child)
    case Filter(c, child) if c.deterministic && !SubqueryExpression.hasSubquery(c) =>
      appendTable(child)
    case r: DataSourceV2Relation =>
      r.table match {
        case spark @ SparkTable(t: AppendOnlyFileStoreTable) if r.options.isEmpty =>
          val options = spark.coreOptions
          if (
            !options.queryAuthEnabled() && !options.rowTrackingEnabled() &&
            !options.dataEvolutionEnabled() && !options.deletionVectorsEnabled() &&
            options.scanBucket() == null && options.scanPlanAutoTagTimeRetained() == null
          ) Some(t)
          else None
        case _ => None
      }
    case _ => None
  }

  def ordinaryAppend(plan: LogicalPlan): Boolean = appendTable(plan).isDefined

  def canMergeScans(r: DataSourceV2Relation, keys: AttributeSet, extra: AttributeSet): Boolean =
    appendTable(r).exists {
      t =>
        val options = t.coreOptions()
        val format = options.fileFormatString()
        (format == CoreOptions.FILE_FORMAT_PARQUET || format == CoreOptions.FILE_FORMAT_ORC) &&
        (t.partitionKeys().isEmpty || OptionUtils.readAllowFullScan()) &&
        OptionUtils.readsSameRowsForAnyColumns(t, differentFilters = true) &&
        // Dropping an index option does not remove indexes from old files. Avoid
        // exposing extra columns in files previously pruned by another branch.
        (!options.fileIndexReadEnabled() || extra.intersect(r.outputSet).isEmpty ||
          (t.schema().id() == 0 && options.indexColumnsOptions().isEmpty)) &&
        !r.output.exists(
          a =>
            keys.contains(a) &&
              (t.partitionKeys().contains(a.name) || t.schema().bucketKeys().contains(a.name)))
    }

  def partitionedOn(plan: LogicalPlan, keys: AttributeSet): Boolean = appendTable(plan).exists {
    t => plan.output.exists(a => keys.contains(a) && t.partitionKeys().contains(a.name))
  }

  def lookupStats(plan: LogicalPlan): Option[Statistics] = appendTable(plan).flatMap {
    table =>
      Try {
        val snapshot = TimeTravelUtil.tryTravelOrLatest(table)
        Option(table.statistics(snapshot).orElse(null)).filter {
          s => s.colStats() != null && PaimonStatistics.matchesSnapshot(table, snapshot, s)
        }
      }.getOrElse(None)
  }
}
