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

import org.apache.paimon.spark.{PaimonAppendScan, PaimonScan, SparkConnectorOptions}
import org.apache.paimon.spark.util.OptionUtils

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.plans.Inner
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.execution.{SparkPlan, SparkStrategy}
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2ScanRelation

/** Prune inner joins only when split planning proves an input is empty. */
private[spark] class PaimonJoinStrategy(spark: SparkSession)
  extends SparkStrategy
  with PredicateHelper {

  private def sqlConf = spark.sessionState.conf

  override def apply(plan: LogicalPlan): Seq[SparkPlan] = plan match {
    case j @ Join(_, _, Inner, Some(_), JoinHint.NONE)
        if OptionUtils
          .getOptionString(SparkConnectorOptions.PRUNE_EMPTY_JOINS_ENABLED)
          .toBoolean && !j.isStreaming && !sqlConf.ansiEnabled && !sqlConf.joinReorderEnabled &&
          OptionUtils.readAllowFullScan() && emptyInnerJoin(j) =>
      // Let Spark select the version-specific physical operator for an empty batch.
      Seq(planLater(LocalRelation(j.output)))
    case _ => Nil
  }

  private def safe(c: Expression): Boolean =
    c.deterministic && !SubqueryExpression.hasSubquery(c) && canEvaluateWithinJoin(c)

  // Only an actual, immutable empty split plan proves emptiness. Neither selectivity
  // estimates nor missing statistics are evidence. Do not bypass other scan types.
  private def emptyInnerJoin(join: Join): Boolean = {
    def plain(p: LogicalPlan): Boolean = p match {
      case Project(attrs, child) if attrs.forall(_.isInstanceOf[Attribute]) => plain(child)
      case Filter(c, child) =>
        // A dynamic partition filter can reference another branch of this same star.
        splitConjunctivePredicates(c).forall {
          case d: DynamicPruningSubquery =>
            d.pruningKey.isInstanceOf[Attribute] && d.buildKeys.forall(safe) && plain(d.plan)
          case e => safe(e)
        } && plain(child)
      case Join(l, r, Inner, Some(c), JoinHint.NONE) if safe(c) => plain(l) && plain(r)
      case r: DataSourceV2ScanRelation =>
        r.scan match {
          case s: PaimonScan => PaimonAppendScan.isSimple(s)
          case _ => false
        }
      case _ => false
    }
    plain(join) && join.find {
      case r: DataSourceV2ScanRelation =>
        r.scan match {
          case s: PaimonScan if s.table.partitionKeys().isEmpty && s.pushedDataFilters.nonEmpty =>
            s.inputSplits.isEmpty
          case _ => false
        }
      case _ => false
    }.isDefined
  }
}
