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

package org.apache.spark.sql.paimon

import org.apache.paimon.spark.SparkTable

import org.apache.spark.SPARK_VERSION
import org.apache.spark.sql.catalyst.expressions.{Alias, Attribute, Exists, Literal}
import org.apache.spark.sql.catalyst.plans.InnerLike
import org.apache.spark.sql.catalyst.plans.logical.{Filter, Join, LogicalPlan, Project, SubqueryAlias}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.trees.TreePattern.EXISTS_SUBQUERY
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.util.VersionUtils

object PrunePaimonExistsProjection extends Rule[LogicalPlan] {

  // SPARK-51831 first shipped in Spark 3.5.8, 4.0.2 and 4.1.0.
  def needed: Boolean = VersionUtils.majorMinorPatchVersion(SPARK_VERSION).exists {
    case (3, minor, patch) => minor < 5 || (minor == 5 && patch < 8)
    case (4, 0, patch) => patch < 2
    case _ => false
  }

  override def apply(plan: LogicalPlan): LogicalPlan =
    plan.resolveExpressionsWithPruning(_.containsPattern(EXISTS_SUBQUERY)) {
      case exists: Exists if exists.plan.resolved =>
        exists.plan match {
          case Project(fields, child)
              if fields.forall(_.isInstanceOf[Attribute]) && isPaimonInput(child) =>
            // Older Spark versions push the scan projection before rewriting EXISTS into a join.
            // The projected value only represents row presence. Decorrelation retains the join keys.
            exists.withNewPlan(Project(Seq(Alias(Literal(1), "exists")()), child))
          case _ => exists
        }
    }

  private def isPaimonInput(plan: LogicalPlan): Boolean = plan match {
    case alias: SubqueryAlias => isPaimonInput(alias.child)
    case Project(fields, child) if fields.forall(_.isInstanceOf[Attribute]) => isPaimonInput(child)
    case Filter(_, child) => isPaimonInput(child)
    case Join(left, right, _: InnerLike, _, _) => isPaimonInput(left) && isPaimonInput(right)
    case relation: DataSourceV2Relation => relation.table.isInstanceOf[SparkTable]
    case _ => false
  }
}
