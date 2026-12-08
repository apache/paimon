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

package org.apache.paimon.spark.commands

import org.apache.paimon.data.BinaryRow
import org.apache.paimon.data.serializer.InternalRowSerializer
import org.apache.paimon.spark.{SparkInternalRowWrapper, SparkTable}
import org.apache.paimon.table.FileStoreTable

import org.apache.spark.sql.{Dataset, Row, SparkSession}
import org.apache.spark.sql.PaimonUtils.createDataset
import org.apache.spark.sql.catalyst.expressions.{Add, Alias, And, Attribute, AttributeSet, Coalesce, EqualNullSafe, EqualTo, Expression, GreaterThan, If, IsNotNull, Length, Literal, PredicateHelper, SubqueryExpression}
import org.apache.spark.sql.catalyst.plans.logical.{Filter, LocalRelation, LogicalPlan, Project, SubqueryAlias}
import org.apache.spark.sql.execution.LogicalRDD
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.types.{BooleanType, ByteType, DataType, DateType, IntegerType, LongType, ShortType, StringType, StructType}

import scala.collection.JavaConverters._

private[commands] object MergeRuntimePartitions extends PredicateHelper {

  val Enabled = "spark.paimon.data-evolution.merge-into.dynamic-partition-pruning.enabled"
  private val MaxPartitions = 1024
  private val MaxKeyCharacters = 512
  private val SupportedTypes: Set[DataType] =
    Set(StringType, ByteType, ShortType, IntegerType, LongType, DateType, BooleanType)

  def withPrunedSource(
      spark: SparkSession,
      table: FileStoreTable,
      target: DataSourceV2Relation,
      source: LogicalPlan,
      condition: Expression,
      requiredAttributes: AttributeSet)(
      merge: (Option[Seq[BinaryRow]], Option[Dataset[Row]]) => Unit): Unit = {
    val keys =
      if (isIndependentSource(table, source)) partitionKeys(table, target, source, condition)
      else None

    keys match {
      case Some(partitionKeys) =>
        val metadata = source.metadataOutput.filter {
          attr => requiredAttributes.contains(attr) && !source.outputSet.contains(attr)
        }
        val needed = source.output.filter(requiredAttributes.contains) ++ metadata
        // Only checkpoint attributes used by MERGE, so unused projections are not evaluated.
        // If a checkpoint block is lost, fail rather than re-reading a potentially changed source.
        val rows = createDataset(spark, Project(needed, source)).localCheckpoint(eager = false)
        val checkpoint = rows.queryExecution.analyzed.asInstanceOf[LogicalRDD].rdd
        try {
          // Finish checkpointing before using any values to constrain the target scan.
          checkpoint.count()
          merge(collect(spark, table, rows, partitionKeys), Some(rows))
        } finally {
          checkpoint.unpersist(blocking = false)
        }
      case None => merge(None, None)
    }
  }

  private def isIndependentSource(table: FileStoreTable, source: LogicalPlan): Boolean = {
    source.find {
      case relation: DataSourceV2Relation =>
        relation.table match {
          case SparkTable(input: FileStoreTable) => input.location() == table.location()
          case _ => true
        }
      case _: SubqueryAlias | _: Project | _: Filter | _: LocalRelation => false
      case _ => true
    }.isEmpty && source
      .find(
        _.expressions.exists(
          expression => !expression.deterministic || SubqueryExpression.hasSubquery(expression)))
      .isEmpty
  }

  private def partitionKeys(
      table: FileStoreTable,
      target: DataSourceV2Relation,
      source: LogicalPlan,
      condition: Expression): Option[Seq[(Attribute, Boolean)]] = {
    val equalities = splitConjunctivePredicates(condition).flatMap {
      case EqualTo(left: Attribute, right: Attribute) =>
        Seq((left, right, false), (right, left, false))
      case EqualNullSafe(left: Attribute, right: Attribute) =>
        Seq((left, right, true), (right, left, true))
      case _ => Nil
    }
    val mapped = table.partitionKeys().asScala.toSeq.map {
      name =>
        equalities.collectFirst {
          case (targetKey, sourceKey, nullSafe)
              if targetKey.name == name && target.outputSet.contains(targetKey) &&
                source.outputSet.contains(sourceKey) && sourceKey.dataType == targetKey.dataType &&
                SupportedTypes.contains(targetKey.dataType) =>
            (sourceKey, nullSafe)
        }
    }
    if (mapped.nonEmpty && mapped.forall(_.isDefined)) Some(mapped.flatten) else None
  }

  private def collect(
      spark: SparkSession,
      table: FileStoreTable,
      source: Dataset[Row],
      keys: Seq[(Attribute, Boolean)]): Option[Seq[BinaryRow]] = {
    val keyPlan = Project(keys.map(_._1), source.queryExecution.analyzed)
    val requiredNonNull = keys.collect {
      case (attribute, false) => IsNotNull(attribute): Expression
    }
    val matchingKeys = requiredNonNull.reduceOption(And).map(Filter(_, keyPlan)).getOrElse(keyPlan)
    val keyAttributes = keyPlan.output
    val characterCounts = keyAttributes.collect {
      case attr if attr.dataType == StringType =>
        Coalesce(Seq(Length(attr), Literal(0))): Expression
    }
    val oversized = characterCounts.reduceOption((left, right) => Add(left, right)) match {
      case Some(count) => GreaterThan(count, Literal(MaxKeyCharacters))
      case None => Literal.FalseLiteral
    }
    // Keep one bounded sentinel for oversized keys so they trigger fallback before collection.
    val boundedKeys = keyAttributes.map {
      attr => Alias(If(oversized, Literal.create(null, attr.dataType), attr), attr.name)()
    }
    val overflowIndex = keyAttributes.size
    val boundedRows = createDataset(
      spark,
      Project(boundedKeys :+ Alias(oversized, "oversized_merge_partition_key")(), matchingKeys))
    val rows = boundedRows
      .distinct()
      .limit(MaxPartitions + 1)
      .queryExecution
      .executedPlan
      .executeCollect()
    if (rows.length > MaxPartitions || rows.exists(_.getBoolean(overflowIndex))) {
      None
    } else {
      val partitionType = table.schema().logicalPartitionType()
      val serializer = new InternalRowSerializer(partitionType)
      val keySchema = StructType(boundedRows.schema.fields.take(overflowIndex))
      val keyRow = new SparkInternalRowWrapper(keySchema, overflowIndex)
      Some(rows.map(row => serializer.toBinaryRow(keyRow.replace(row)).copy()).toSeq)
    }
  }
}
