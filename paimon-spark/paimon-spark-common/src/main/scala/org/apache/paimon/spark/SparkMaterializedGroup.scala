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
import org.apache.paimon.predicate.{Predicate, PredicateBuilder}
import org.apache.paimon.table.FileStoreTable
import org.apache.paimon.table.materialized.DataEvolutionMaterializedGroupRefresh.GroupQuery
import org.apache.paimon.table.sink.CommitMessage
import org.apache.paimon.types.RowType

import org.apache.spark.sql.{DataFrame, PaimonUtils, SparkSession}
import org.apache.spark.sql.catalyst.expressions.{AttributeReference, Expression, IsNull, Or}
import org.apache.spark.sql.catalyst.plans.logical.{LocalRelation, LogicalPlan}
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.types.StructType

import java.util.{List => JList, Map => JMap, Optional, Set => JSet}

import scala.collection.JavaConverters._

/** Evaluates complete affected groups at each pinned source snapshot. */
final private[spark] class SparkMaterializedGroup(
    spark: SparkSession,
    plan: LogicalPlan,
    relation: DataSourceV2Relation,
    key: AttributeReference,
    scanPredicate: Option[Predicate],
    output: StructType)
  extends GroupQuery {

  private val execution = new SparkMaterializedQuery(spark, output)

  override def write(target: FileStoreTable, input: FileStoreTable): JList[CommitMessage] =
    execution.write(target, result(input, None))

  override def delta(
      outputType: RowType,
      before: FileStoreTable,
      after: FileStoreTable,
      keys: JSet[BinaryRow]): Optional[JMap[BinaryRow, java.lang.Long]] =
    execution.delta(outputType, result(before, Some(keys)), result(after, Some(keys)))

  private def result(input: FileStoreTable, keys: Option[JSet[BinaryRow]]): DataFrame = {
    val scan = if (input == null) {
      LocalRelation(relation.output)
    } else {
      val keyFilter = keys.map(values => groupFilters(input, values.asScala.toSeq))
      execution.scan(
        relation,
        input,
        scanPredicate.toSeq ++ keyFilter.map(_._1),
        keyFilter.map(_._2))
    }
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
