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

import org.apache.paimon.CoreOptions
import org.apache.paimon.partition.PartitionPredicate
import org.apache.paimon.partition.PartitionPredicate.splitPartitionPredicatesAndDataPredicates
import org.apache.paimon.predicate.{PartitionPredicateVisitor, Predicate, TopN, VectorSearch}
import org.apache.paimon.predicate.FullTextSearch
import org.apache.paimon.spark.schema.PaimonMetadataColumn.BUCKET_COLUMN
import org.apache.paimon.table.{FullTextSearchTable, HybridSearchTable, SpecialFields, Table, VectorSearchTable}
import org.apache.paimon.types.RowType

import org.apache.spark.sql.connector.expressions.{Expression, Literal}
import org.apache.spark.sql.connector.expressions.filter.{Predicate => SparkPredicate}
import org.apache.spark.sql.connector.read.{SupportsPushDownLimit, SupportsPushDownRequiredColumns, SupportsPushDownV2Filters}
import org.apache.spark.sql.paimon.shims.SparkShimLoader
import org.apache.spark.sql.types.StructType
import org.apache.spark.unsafe.types.UTF8String

import java.util.{List => JList}

import scala.collection.JavaConverters._
import scala.collection.mutable

/** Base Scan builder. */
abstract class PaimonBaseScanBuilder
  extends SupportsPushDownRequiredColumns
  with SupportsPushDownV2Filters
  with SupportsPushDownLimit {

  val table: Table
  val partitionKeys: JList[String] = table.partitionKeys()
  val rowType: RowType = table.rowType()
  val coreOptions: CoreOptions = CoreOptions.fromMap(table.options())

  private var pushedSparkPredicates = Array.empty[SparkPredicate]
  protected var hasPostScanPredicates = false

  protected var pushedPartitionFilters: Array[PartitionPredicate] = Array.empty
  protected var pushedDataFilters: Array[Predicate] = Array.empty
  protected var pushedBucketFilters: Array[Predicate] = Array.empty
  protected var pushedLimit: Option[Int] = None
  protected var pushedTopN: Option[TopN] = None
  protected var pushedVectorSearch: Option[VectorSearch] = None
  protected var pushedFullTextSearch: Option[FullTextSearch] = None

  protected var requiredSchema: StructType = SparkTypeUtils.fromPaimonRowType(table.rowType())

  protected def supportsPartitionFilterPushDown: Boolean = true

  override def pruneColumns(requiredSchema: StructType): Unit = {
    this.requiredSchema = requiredSchema
  }

  // A lossy String conversion in pruning can discard a matching file before Spark
  // evaluates the residual predicate. Leave these comparisons to Catalyst.
  private def hasMalformedString(expr: Expression): Boolean = expr match {
    case literal: Literal[_] =>
      literal.value() match {
        case value: UTF8String => UTF8String.fromString(value.toString) != value
        case _ => false
      }
    case _ => expr.children().exists(hasMalformedString)
  }

  override def pushPredicates(predicates: Array[SparkPredicate]): Array[SparkPredicate] = {
    val pushable = mutable.ArrayBuffer.empty[SparkPredicate]
    val pushablePartitionDataFilters = mutable.ArrayBuffer.empty[Predicate]
    val pushableDataFilters = mutable.ArrayBuffer.empty[Predicate]
    val postScan = mutable.ArrayBuffer.empty[SparkPredicate]
    val bucketFilters = mutable.ArrayBuffer.empty[Predicate]
    val bucketConverter = SparkV2FilterConverter(PhysicalBucketFilter.rowType)

    var newRowType = rowType
    if (
      coreOptions.rowTrackingEnabled() && coreOptions
        .dataEvolutionEnabled() && !rowType.containsField(SpecialFields.ROW_ID.name())
    ) {
      newRowType = SpecialFields.rowTypeWithRowTracking(newRowType);
    }
    val converter = SparkV2FilterConverter(newRowType)
    val partitionPredicateVisitor = new PartitionPredicateVisitor(partitionKeys)
    val canPushBucketFilters = PhysicalBucketFilter.supports(table)
    predicates.foreach {
      predicate =>
        val bucketPredicate =
          if (
            canPushBucketFilters &&
            predicate.references().nonEmpty &&
            predicate.references().forall(_.fieldNames().sameElements(Array(BUCKET_COLUMN)))
          ) {
            bucketConverter.convert(predicate)
          } else {
            None
          }
        bucketPredicate match {
          case Some(paimonPredicate) =>
            bucketFilters.append(paimonPredicate)
            pushable.append(predicate)
            // Keep the residual so aggregate and TopN shortcuts cannot bypass bucket filtering.
            postScan.append(predicate)
          case None if hasMalformedString(predicate) => postScan.append(predicate)
          case None =>
            converter.convert(predicate) match {
              case Some(paimonPredicate)
                  if coreOptions.queryAuthEnabled() && predicate.name() == "IS_NOT_NULL" &&
                    paimonPredicate.visit(partitionPredicateVisitor) =>
                // Spark infers null checks for joins. Masks can null partition keys, so evaluate
                // these checks on visible rows instead of using them for physical pruning.
                postScan.append(predicate)
              case Some(paimonPredicate) if paimonPredicate.visit(partitionPredicateVisitor) =>
                if (supportsPartitionFilterPushDown) {
                  pushable.append(predicate)
                  pushablePartitionDataFilters.append(paimonPredicate)
                } else {
                  postScan.append(predicate)
                }
              case Some(paimonPredicate) =>
                pushable.append(predicate)
                pushableDataFilters.append(paimonPredicate)
                postScan.append(predicate)
              case None =>
                // An envelope match can only prune candidates for the exact spatial predicate.
                if (coreOptions.dataEvolutionEnabled() && !coreOptions.queryAuthEnabled()) {
                  val ranked = table.isInstanceOf[FullTextSearchTable] ||
                    table.isInstanceOf[VectorSearchTable] || table.isInstanceOf[HybridSearchTable]
                  SparkShimLoader.shim.spatialCandidate(predicate, newRowType, ranked).foreach {
                    candidate =>
                      pushableDataFilters.append(candidate)
                      pushable.append(predicate)
                  }
                }
                postScan.append(predicate)
            }
        }
    }

    this.pushedBucketFilters = bucketFilters.toArray
    if (pushable.nonEmpty) {
      this.pushedSparkPredicates = pushable.toArray
    }
    if (pushablePartitionDataFilters.nonEmpty) {
      val pair = splitPartitionPredicatesAndDataPredicates(
        pushablePartitionDataFilters.asJava,
        rowType,
        partitionKeys)
      assert(pair.getRight.isEmpty)
      assert(pair.getLeft.isPresent)
      this.pushedPartitionFilters = Array(pair.getLeft.get())
    }
    if (pushableDataFilters.nonEmpty) {
      this.pushedDataFilters = pushableDataFilters.toArray
    }
    if (postScan.nonEmpty) {
      this.hasPostScanPredicates = true
    }
    postScan.toArray
  }

  override def pushedPredicates: Array[SparkPredicate] = {
    pushedSparkPredicates
  }

  override def pushLimit(limit: Int): Boolean = {
    // It is safe, since we will do nothing if it is the primary table and the split is not `rawConvertible`
    pushedLimit = Some(limit)
    // just make the best effort to push down limit
    false
  }
}
