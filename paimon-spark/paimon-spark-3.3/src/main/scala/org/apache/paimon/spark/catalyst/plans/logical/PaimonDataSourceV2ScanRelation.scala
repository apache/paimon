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

package org.apache.paimon.spark.catalyst.plans.logical

import org.apache.paimon.spark.read.PaimonStatistics

import org.apache.spark.sql.catalyst.expressions.{AttributeReference, Expression}
import org.apache.spark.sql.catalyst.plans.logical.Statistics
import org.apache.spark.sql.connector.read.{Scan, SupportsReportStatistics}
import org.apache.spark.sql.execution.datasources.v2.{DataSourceV2Relation, DataSourceV2ScanRelation}

/** Scan relation that propagates Paimon column statistics to Catalyst on Spark 3.3. */
class PaimonDataSourceV2ScanRelation(
    relation: DataSourceV2Relation,
    scan: Scan,
    output: Seq[AttributeReference],
    keyGroupedPartitioning: Option[Seq[Expression]] = None)
  extends DataSourceV2ScanRelation(relation, scan, output, keyGroupedPartitioning) {

  override def nodeName: String = "DataSourceV2ScanRelation"

  override def computeStats(): Statistics = {
    scan match {
      case r: SupportsReportStatistics =>
        val statistics = r.estimateStatistics()
        val base = DataSourceV2Relation.transformV2Stats(statistics, None, conf.defaultSizeInBytes)
        statistics match {
          case paimonStats: PaimonStatistics =>
            base.copy(attributeStats = paimonStats.catalystColumnStats(output))
          case _ => base
        }
      case _ =>
        Statistics(sizeInBytes = conf.defaultSizeInBytes)
    }
  }

  override def canEqual(other: Any): Boolean = other.isInstanceOf[PaimonDataSourceV2ScanRelation]

  override def equals(other: Any): Boolean = other match {
    case that: PaimonDataSourceV2ScanRelation => super.equals(that)
    case _ => false
  }
}
