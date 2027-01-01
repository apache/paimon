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

package org.apache.spark.sql.catalyst.analysis

import org.apache.paimon.catalog.TableQueryAuthResult.rejectRewriteUnderQueryAuth
import org.apache.paimon.spark.SparkTable
import org.apache.paimon.spark.catalyst.analysis.{MergeSchemaEvolutionHelper, PaimonAssignmentUtils, PaimonRelation}

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.plans.logical.{AnalysisHelper, LogicalPlan, MergeIntoTable, UpdateTable}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.util.CharVarcharUtils
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation

/**
 * Re-enter Spark's native rewrite with fresh, aligned commands that are not marked analyzed, and
 * turn a metadata-only DELETE that Spark has rewritten back into Paimon's command.
 */
object Spark42RowLevelCommandRewrite
  extends Rule[LogicalPlan]
  with MetadataOnlyDeleteRestore
  with MergeSchemaEvolutionHelper {

  override def apply(plan: LogicalPlan): LogicalPlan = {
    AnalysisHelper.allowInvokingTransformsInAnalyzer {
      plan.transformDown {
        case RestoredMetadataOnlyDelete(command) => command

        case u: UpdateTable if u.resolved && u.rewritable && eligible(u.table) =>
          val tableName = PaimonRelation.getPaimonRelation(u.table).table.name()
          val assignments = new PaimonAssignmentUtils(tableName).alignUpdateAssignments(
            u.table.output,
            u.assignments,
            fromStar = false,
            mergeSchemaEnabled = false)
          RewriteUpdateTable(u.copy(table = cleanAttrMetadata(u.table), assignments = assignments))

        case m: MergeIntoTable
            if m.resolved && m.rewritable && !m.withSchemaEvolution && eligible(m.targetTable) =>
          val relation = PaimonRelation.getPaimonRelation(m.targetTable)
          val table = relation.table.asInstanceOf[SparkTable]
          val evolved = evolveTargetIfNeeded(
            m,
            relation,
            table,
            SparkSession.active,
            _.notMatchedBySourceActions)
            .map(_._1)
            .getOrElse(m)
          val aligned = alignAllMergeActions(evolved, evolved.targetTable.output)
          if (aligned.matchedActions.isEmpty && aligned.notMatchedBySourceActions.isEmpty) {
            // Spark rewrites an insert-only merge as an append over an anti join, without the
            // row-level operation that checks query auth.
            rejectRewriteUnderQueryAuth(table.getTable, "MERGE")
          }
          RewriteMergeIntoTable(aligned.copy(targetTable = cleanAttrMetadata(aligned.targetTable)))
      }
    }
  }

  /**
   * Drops the CHAR/VARCHAR type strings from the target's output once the assignments are aligned
   * against it, as Spark's `ResolveRowLevelCommandAssignments` does. Spark's rewrite runs only on
   * aligned commands, and with the type strings left in place an assignment to a VARCHAR column
   * never counts as aligned.
   */
  private def cleanAttrMetadata(table: LogicalPlan): LogicalPlan = table.transform {
    case r: DataSourceV2Relation =>
      r.copy(output = r.output.map(CharVarcharUtils.cleanAttrMetadata))
  }

  private def eligible(table: LogicalPlan): Boolean =
    targetsV2CopyOnWriteTable(table) || targetsV2DeltaTable(table)
}
