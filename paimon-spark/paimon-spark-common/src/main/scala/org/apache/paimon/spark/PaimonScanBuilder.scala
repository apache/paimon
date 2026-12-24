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

import org.apache.paimon.options.Options
import org.apache.paimon.options.VectorIndexOptions
import org.apache.paimon.partition.PartitionPredicate
import org.apache.paimon.predicate._
import org.apache.paimon.predicate.SortValue.{NullOrdering, SortDirection}
import org.apache.paimon.spark.aggregate.AggregatePushDownUtils.tryPushdownAggregation
import org.apache.paimon.spark.catalyst.analysis.expressions.ExpressionUtils.normalizeVectorSearchFilters
import org.apache.paimon.spark.read.{PaimonLocalScan, PaimonSupportsPushDownVariantExtractions, VectorSearchResultUtils}
import org.apache.paimon.table.{FileStoreTable, InnerTable}
import org.apache.paimon.types.DataTypeChecks

import org.apache.spark.sql.connector.expressions
import org.apache.spark.sql.connector.expressions.{NamedReference, SortOrder}
import org.apache.spark.sql.connector.expressions.aggregate.Aggregation
import org.apache.spark.sql.connector.read._
import org.apache.spark.sql.internal.SQLConf

import scala.collection.JavaConverters._

class PaimonScanBuilder(val table: InnerTable)
  extends PaimonBaseScanBuilder
  with SupportsPushDownAggregates
  with SupportsPushDownTopN
  with PaimonSupportsPushDownVariantExtractions {

  private var localScan: Option[Scan] = None

  override def pushTopN(orders: Array[SortOrder], limit: Int): Boolean = {
    if (hasPostScanPredicates) {
      return false
    }

    if (!table.isInstanceOf[FileStoreTable]) {
      return false
    }

    val sorts: List[SortValue] = orders
      .map(
        order => {
          val fieldName = order.expression() match {
            case nr: NamedReference => nr.fieldNames.mkString(".")
            case _ => return false
          }

          val rowType = table.rowType()
          if (rowType.notContainsField(fieldName)) {
            return false
          }

          val field = rowType.getField(fieldName)
          if (DataTypeChecks.containsDecimal256(field.`type`())) {
            return false
          }
          val ref = new FieldRef(rowType.getFieldIndex(fieldName), field.name(), field.`type`())

          val nullOrdering = order.nullOrdering() match {
            case expressions.NullOrdering.NULLS_LAST => NullOrdering.NULLS_LAST
            case expressions.NullOrdering.NULLS_FIRST => NullOrdering.NULLS_FIRST
            case _ => return false
          }

          val direction = order.direction() match {
            case expressions.SortDirection.DESCENDING => SortDirection.DESCENDING
            case expressions.SortDirection.ASCENDING => SortDirection.ASCENDING
            case _ => return false
          }

          new SortValue(ref, direction, nullOrdering)
        })
      .toList

    pushedTopN = Some(new TopN(sorts.asJava, limit))

    // just make the best effort to push down TopN
    false
  }

  override def isPartiallyPushed: Boolean = super.isPartiallyPushed

  override def supportCompletePushDown(aggregation: Aggregation): Boolean = {
    // for now, we only support complete push down, so there is no difference with `pushAggregation`
    pushAggregation(aggregation)
  }

  // Spark does not support push down aggregation for streaming scan.
  override def pushAggregation(aggregation: Aggregation): Boolean = {
    if (PostponeMergeOnRead.usesCustomSource(table)) {
      return false
    }

    if (localScan.isDefined) {
      return true
    }

    if (!table.isInstanceOf[FileStoreTable]) {
      return false
    }

    // Only support when there is no post scan predicates.
    if (hasPostScanPredicates) {
      return false
    }

    val readBuilder = table.newReadBuilder
    if (pushedPartitionFilters.nonEmpty) {
      readBuilder.withPartitionFilter(PartitionPredicate.and(pushedPartitionFilters.toList.asJava))
    }
    assert(pushedDataFilters.isEmpty)

    tryPushdownAggregation(table.asInstanceOf[FileStoreTable], aggregation, readBuilder) match {
      case Some(agg) =>
        localScan = Some(
          PaimonLocalScan(agg.result(), agg.resultSchema(), table, pushedPartitionFilters)
        )
        true
      case None => false
    }
  }

  override def build(): Scan = {
    localScan match {
      case Some(scan) => scan
      case None =>
        val (actualTable, vectorSearch, hybridSearch, fullTextSearch) = table match {
          case vst: org.apache.paimon.table.VectorSearchTable =>
            (vst.origin(), Option(vst.vectorSearch()), None, None)
          case hst: org.apache.paimon.table.HybridSearchTable =>
            (hst.origin(), None, Option(hst.hybridSearch()), None)
          case ftst: org.apache.paimon.table.FullTextSearchTable =>
            (ftst.origin(), None, None, Option(ftst.fullTextSearch()))
          case _ => (table, pushedVectorSearch, None, pushedFullTextSearch)
        }
        val dataFilters = normalizeVectorSearchFilters(
          pushedDataFilters.toSeq,
          coreOptions.dataEvolutionEnabled() && (vectorSearch.isDefined || hybridSearch.isDefined))

        if (
          vectorSearch.isDefined &&
          !VectorIndexOptions
            .columns(Options.fromMap(actualTable.options))
            .contains(vectorSearch.get.fieldName()) &&
          VectorSearchResultUtils.isVectorSearchMetaOnly(requiredSchema.fieldNames.toSeq)
        ) {
          val result = PaimonBaseScan.evalVectorSearch(
            actualTable,
            vectorSearch.get,
            pushedPartitionFilters,
            dataFilters)
          return PaimonLocalScan(
            VectorSearchResultUtils.toRows(result, requiredSchema),
            requiredSchema,
            actualTable,
            pushedPartitionFilters)
        }

        // Capture the effective layout in the scan's value state, so copies and query reuse
        // cannot lose it or recompute it from a later session configuration.
        val preserveDataGrouping = Options
          .fromMap(actualTable.options())
          .get(SparkConnectorOptions.SCAN_PRESERVE_DATA_GROUPING) && SQLConf.get.v2BucketingEnabled
        PaimonScan(
          actualTable,
          requiredSchema,
          pushedPartitionFilters,
          dataFilters,
          pushedLimit,
          pushedTopN,
          vectorSearch,
          hybridSearch,
          fullTextSearch,
          acceptedVariantExtractions,
          preserveDataGrouping = preserveDataGrouping,
          pushedBucketFilters = pushedBucketFilters.toList
        )
    }
  }
}
