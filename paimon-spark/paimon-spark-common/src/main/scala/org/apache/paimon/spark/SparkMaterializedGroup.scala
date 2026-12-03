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

import org.apache.paimon.data.BinaryRow
import org.apache.paimon.globalindex.IndexedSplit
import org.apache.paimon.predicate.{Predicate, PredicateBuilder}
import org.apache.paimon.table.FileStoreTable
import org.apache.paimon.table.materialized.DataEvolutionMaterializedGroupRefresh.GroupQuery
import org.apache.paimon.table.materialized.DataEvolutionMaterializedTableRefresh.newGroupedSourceScan
import org.apache.paimon.table.sink.CommitMessage
import org.apache.paimon.table.source.{DataSplit, Split}
import org.apache.paimon.types.RowType

import org.apache.spark.sql.{DataFrame, PaimonUtils, SparkSession}
import org.apache.spark.sql.catalyst.expressions.{AttributeReference, Expression, IsNull, Or}
import org.apache.spark.sql.catalyst.plans.logical.{LocalRelation, LogicalPlan}
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.types.StructType
import org.slf4j.LoggerFactory

import java.util.{List => JList, Map => JMap, Optional, Set => JSet}
import java.util.function.BooleanSupplier

import scala.collection.JavaConverters._
import scala.util.control.NonFatal

/** Evaluates complete affected groups at each pinned source snapshot. */
final private[spark] class SparkMaterializedGroup(
    spark: SparkSession,
    plan: LogicalPlan,
    relation: DataSourceV2Relation,
    key: AttributeReference,
    scanPredicate: Option[Predicate],
    sourceColumns: JList[String],
    viewName: String,
    output: StructType)
  extends GroupQuery {

  private val log = LoggerFactory.getLogger(classOf[SparkMaterializedGroup])
  private val execution = new SparkMaterializedQuery(spark, output)
  private var plannedFull: Option[GroupScan] = None

  override def write(target: FileStoreTable, input: FileStoreTable): JList[CommitMessage] = {
    val scan = plannedFull.filter(_.input eq input).getOrElse(planScan(input, Nil))
    plannedFull = None
    log.info(
      "Full grouped refresh of {} at source snapshot {} planned {} source bytes.",
      viewName,
      input.coreOptions().scanSnapshotId(),
      scan.bytes.fold("unknown")(_.toString)
    )
    execution.write(target, result(Some(scan)))
  }

  override def delta(
      outputType: RowType,
      before: FileStoreTable,
      after: FileStoreTable,
      keys: JSet[BinaryRow]): Optional[JMap[BinaryRow, java.lang.Long]] =
    delta(outputType, before, after, keys, () => false)

  override def delta(
      outputType: RowType,
      before: FileStoreTable,
      after: FileStoreTable,
      keys: JSet[BinaryRow],
      broadChange: BooleanSupplier): Optional[JMap[BinaryRow, java.lang.Long]] = {
    val values = keys.asScala.toSeq
    val previous = Option(before).map(planScan(_, values))
    val current = Option(after).map(planScan(_, values))
    val previousBytes = previous.fold[Option[BigInt]](Some(BigInt(0)))(_.bytes)
    val currentBytes = current.fold[Option[BigInt]](Some(BigInt(0)))(_.bytes)
    val snapshot = Option(after).fold(Long.box(0L))(_.coreOptions().scanSnapshotId())
    log.info(
      "Grouped replay of {} at source snapshot {} planned {} previous and {} current bytes for {} keys.",
      viewName,
      snapshot,
      previousBytes.fold("unknown")(_.toString),
      currentBytes.fold("unknown")(_.toString),
      Int.box(keys.size())
    )

    // An extra metadata scan pays off only when both the replay and the number of
    // affected groups are substantial.
    if (after != null) {
      val cheaperFull = for {
        oldSize <- previousBytes if oldSize > 0
        newSize <- currentBytes
        replaySize = oldSize + newSize if replaySize >= after.coreOptions().splitTargetSize()
        full <- planFullForEstimate(after, broadChange)
        // Leave room for the full refresh to rewrite the target as well as read the source.
        fullSize <- full.bytes if replaySize * 2 >= fullSize * 3
      } yield full
      if (cheaperFull.isDefined) {
        plannedFull = cheaperFull
        log.info(
          s"Skipping grouped replay of $viewName at source snapshot $snapshot " +
            "because the estimated full scan is cheaper.")
        return Optional.empty()
      }
    }
    val delta = execution.delta(outputType, result(previous), result(current))
    if (!delta.isPresent) {
      log.info(
        s"Projected group changes for $viewName at source snapshot $snapshot exceeded the replay budget.")
    }
    delta
  }

  private case class GroupScan(
      input: FileStoreTable,
      splits: Array[Split],
      keyFilter: Option[Expression]) {

    lazy val bytes: Option[BigInt] = splits.foldLeft(Option(BigInt(0))) {
      case (Some(size), data: DataSplit) =>
        Some(data.dataFiles().asScala.foldLeft(size)((bytes, file) => bytes + file.fileSize()))
      case (Some(size), indexed: IndexedSplit) =>
        Some(indexed.dataSplit().dataFiles().asScala.foldLeft(size) {
          (bytes, file) => bytes + file.fileSize()
        })
      case _ => None
    }
  }

  private def planFullForEstimate(
      input: FileStoreTable,
      broadChange: BooleanSupplier): Option[GroupScan] = {
    try {
      if (broadChange.getAsBoolean) Some(planScan(input, Nil)) else None
    } catch {
      case NonFatal(error) =>
        log.debug("Could not estimate the full grouped source scan.", error)
        None
    }
  }

  private def planScan(input: FileStoreTable, values: Seq[BinaryRow]): GroupScan = {
    val filter = if (values.nonEmpty) Some(groupFilters(input, values)) else None
    val predicate = PredicateBuilder.andNullable((scanPredicate.toSeq ++ filter.map(_._1)).asJava)
    val splits = newGroupedSourceScan(input, input.rowType().project(sourceColumns), predicate)
      .plan()
      .splits()
      .asScala
      .toArray
    GroupScan(input, splits, filter.map(_._2))
  }

  private def result(input: Option[GroupScan]): DataFrame = {
    val scan = input
      .map(scan => execution.scan(relation, scan.input, scan.splits, scan.keyFilter))
      .getOrElse(LocalRelation(relation.output))
    val pinned = plan.transformUp {
      case source: DataSourceV2Relation if source == relation => scan
    }
    PaimonUtils.createDataset(spark, pinned)
  }

  private def groupFilters(
      table: FileStoreTable,
      values: Seq[BinaryRow]): (Predicate, Expression) = {
    val (nullKeys, nonNullKeys) = values.partition(_.isNullAt(0))
    val nonNull =
      if (nonNullKeys.isEmpty) None
      else Some(execution.nonNullKeyFilters(table, key, nonNullKeys))
    if (nullKeys.isEmpty) {
      nonNull.get
    } else {
      // All rows with a NULL key contribute to the same group.
      val nullFilter = new PredicateBuilder(table.rowType())
        .isNull(table.rowType().getFieldIndex(key.name))
      val isNull = IsNull(key)
      nonNull match {
        case Some((file, row)) => (PredicateBuilder.or(file, nullFilter), Or(row, isNull))
        case None => (nullFilter, isNull)
      }
    }
  }
}
