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
import org.apache.paimon.predicate.PredicateBuilder
import org.apache.paimon.table.FileStoreTable
import org.apache.paimon.table.materialized.DataEvolutionMaterializedJoinRefresh.{JoinQuery, Source}
import org.apache.paimon.table.sink.CommitMessage
import org.apache.paimon.types.RowType
import org.apache.paimon.utils.Range

import org.apache.spark.sql.{DataFrame, PaimonUtils, SparkSession}
import org.apache.spark.sql.catalyst.expressions.{AttributeReference, IsNull}
import org.apache.spark.sql.catalyst.plans.logical.{LocalRelation, LogicalPlan, Union}
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.types.StructType

import java.util.{List => JList, Map => JMap, Optional, Set => JSet}

import scala.collection.JavaConverters._

/** Evaluates a join on the exact files and read schemas selected by the refresher. */
final private[spark] class SparkMaterializedJoin(
    spark: SparkSession,
    plan: LogicalPlan,
    sides: Seq[(DataSourceV2Relation, AttributeReference, Source)],
    output: StructType)
  extends JoinQuery {

  private val execution = new SparkMaterializedQuery(spark, output)

  override def write(target: FileStoreTable, inputs: JList[FileStoreTable]): JList[CommitMessage] =
    execution.write(target, result(inputs, None))

  override def delta(
      outputType: RowType,
      before: JList[FileStoreTable],
      after: JList[FileStoreTable],
      keys: JSet[BinaryRow]): Optional[JMap[BinaryRow, java.lang.Long]] =
    delta(outputType, before, after, keys, null, null)

  override def delta(
      outputType: RowType,
      before: JList[FileStoreTable],
      after: JList[FileStoreTable],
      keys: JSet[BinaryRow],
      leftNullKeyRanges: JList[Range],
      rightNullKeyRanges: JList[Range]): Optional[JMap[BinaryRow, java.lang.Long]] = {
    val nullKeyRanges = Seq(Option(leftNullKeyRanges), Option(rightNullKeyRanges))
    execution.delta(
      outputType,
      result(before, Some(keys), nullKeyRanges),
      result(after, Some(keys), nullKeyRanges))
  }

  private def result(
      inputs: JList[FileStoreTable],
      keys: Option[JSet[BinaryRow]],
      nullKeyRanges: Seq[Option[JList[Range]]] = Seq(None, None)): DataFrame = {
    val scans = sides
      .zip(inputs.asScala)
      .zip(nullKeyRanges)
      .map {
        case (((relation, key, source), table), ranges) =>
          relation -> scan(relation, key, table, source, keys, ranges)
      }
      .toMap
    val pinned = plan.transformUp { case relation: DataSourceV2Relation => scans(relation) }
    PaimonUtils.createDataset(spark, pinned)
  }

  private def scan(
      relation: DataSourceV2Relation,
      key: AttributeReference,
      table: FileStoreTable,
      source: Source,
      keys: Option[JSet[BinaryRow]],
      nullKeyRanges: Option[JList[Range]]): LogicalPlan = {
    if (table == null) {
      return LocalRelation(relation.output)
    }

    val sourcePredicates = Option(source.scanPredicate()).toSeq
    keys match {
      case None => execution.scan(relation, table, sourcePredicates, None)
      case Some(values) =>
        val (nullKeys, nonNullKeys) = values.asScala.toSeq.partition(_.isNullAt(0))
        val builder = new PredicateBuilder(table.rowType())
        val index = table.rowType().getFieldIndex(key.name)
        val scans = Seq.newBuilder[LogicalPlan]
        if (nonNullKeys.nonEmpty) {
          val (fileFilter, rowFilter) = execution.nonNullKeyFilters(table, key, nonNullKeys)
          scans += execution.scan(relation, table, sourcePredicates :+ fileFilter, Some(rowFilter))
        }
        // A NULL key only contributes its own unmatched row. Its peers stay outside this scan.
        if (
          nullKeys.nonEmpty && source.preservesUnmatchedRows() && nullKeyRanges.forall(!_.isEmpty)
        ) {
          scans += execution.scan(
            relation,
            table,
            sourcePredicates :+ builder.isNull(index),
            Some(IsNull(key)),
            nullKeyRanges)
        }
        scans.result() match {
          case Seq() => LocalRelation(relation.output)
          case Seq(single) => single
          case multiple => Union(multiple)
        }
    }
  }
}
