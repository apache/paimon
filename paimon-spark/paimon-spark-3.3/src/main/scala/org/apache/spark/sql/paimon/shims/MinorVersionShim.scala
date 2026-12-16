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

package org.apache.spark.sql.paimon.shims

import org.apache.paimon.spark.catalyst.optimizer.PropagatePaimonColumnStats
import org.apache.paimon.spark.catalyst.plans.logical.PaimonDataSourceV2ScanRelation

import org.apache.spark.sql.catalyst.expressions.{Attribute, AttributeReference, Expression}
import org.apache.spark.sql.catalyst.plans.logical.{CTERelationRef, LogicalPlan, MergeAction, MergeIntoTable}
import org.apache.spark.sql.catalyst.plans.physical.{ClusteredDistribution, Distribution}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.connector.read.Scan
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2ScanRelation

object MinorVersionShim {

  def createCTERelationRef(
      cteId: Long,
      resolved: Boolean,
      output: Seq[Attribute],
      isStreaming: Boolean): CTERelationRef = CTERelationRef(cteId, resolved, output)

  def createClusteredDistribution(expressions: Seq[Expression], numPartitions: Int): Distribution =
    ClusteredDistribution(
      expressions,
      requireAllClusterKeys = false,
      requiredNumPartitions = Some(numPartitions))

  def createMergeIntoTable(
      targetTable: LogicalPlan,
      sourceTable: LogicalPlan,
      mergeCondition: Expression,
      matchedActions: Seq[MergeAction],
      notMatchedActions: Seq[MergeAction],
      notMatchedBySourceActions: Seq[MergeAction]): MergeIntoTable = {
    MergeIntoTable(targetTable, sourceTable, mergeCondition, matchedActions, notMatchedActions)
  }

  // Spark 3.3 has no `notMatchedBySourceActions` field on `MergeIntoTable` (added in 3.4).
  def notMatchedBySourceActions(merge: MergeIntoTable): Seq[MergeAction] = Seq.empty

  def createDataSourceV2ScanRelation(
      relation: DataSourceV2ScanRelation,
      scan: Scan,
      output: Seq[AttributeReference]): DataSourceV2ScanRelation = {
    DataSourceV2ScanRelation(relation.relation, scan, output, None)
  }

  def createClusteredDistribution(
      expressions: Seq[Expression],
      requiredNumPartitions: Option[Int]): Distribution = {
    ClusteredDistribution(expressions, requiredNumPartitions = requiredNumPartitions)
  }

  private val propagateColumnStatsRule: Rule[LogicalPlan] = PropagatePaimonColumnStats {
    case r: PaimonDataSourceV2ScanRelation => r
    case r =>
      new PaimonDataSourceV2ScanRelation(r.relation, r.scan, r.output, r.keyGroupedPartitioning)
  }

  def columnStatsOptimizerRule(): Option[Rule[LogicalPlan]] = Some(propagateColumnStatsRule)
}
