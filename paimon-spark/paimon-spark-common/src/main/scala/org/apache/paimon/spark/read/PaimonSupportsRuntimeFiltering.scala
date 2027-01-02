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

package org.apache.paimon.spark.read

import org.apache.paimon.partition.PartitionPredicate
import org.apache.paimon.predicate.PredicateVisitor
import org.apache.paimon.spark.{PaimonInputPartition, SparkV2FilterConverter}
import org.apache.paimon.table.source.{ReadBuilder, Split}

import org.apache.spark.sql.PaimonUtils.fieldReference
import org.apache.spark.sql.connector.expressions.NamedReference
import org.apache.spark.sql.connector.expressions.filter.{Predicate => SparkPredicate}
import org.apache.spark.sql.connector.read.SupportsRuntimeV2Filtering

import scala.collection.JavaConverters._

/**
 * Supports runtime filtering by applying runtime partition filters to the cached splits. The splits
 * are planned again only when [[RuntimeFilteredSplits]] cannot filter them.
 */
trait PaimonSupportsRuntimeFiltering extends BaseScan with SupportsRuntimeV2Filtering {

  private var _readBuilder: ReadBuilder = _
  private var _inputSplits: Array[Split] = _
  private var _inputPartitions: Seq[PaimonInputPartition] = _

  final override def readBuilder: ReadBuilder = synchronized {
    if (_readBuilder == null) {
      _readBuilder = super.readBuilder
    }
    _readBuilder
  }

  // Keep inputPartitions and readBuilder from the same filter generation.
  final override protected def batchInputPartitionsAndReadBuilder
      : (Seq[PaimonInputPartition], ReadBuilder) = synchronized {
    (inputPartitions, readBuilder)
  }

  final override def inputSplits: Array[Split] = synchronized {
    if (_inputSplits == null) {
      _inputSplits = getInputSplits
    }
    _inputSplits
  }

  final override def inputPartitions: Seq[PaimonInputPartition] = synchronized {
    if (_inputPartitions == null) {
      _inputPartitions = getInputPartitions(inputSplits)
    }
    _inputPartitions
  }

  override def filterAttributes(): Array[NamedReference] = {
    // Fields read only to construct metadata are not ordinary attributes in the scan output.
    val requiredFields = readTableRowType.getFieldNames.asScala
    table
      .partitionKeys()
      .asScala
      .toArray
      .filter(requiredFields.contains)
      .map(fieldReference)
  }

  override def filter(predicates: Array[SparkPredicate]): Unit = {
    val partitionType = table.rowType().project(table.partitionKeys())
    val converter = SparkV2FilterConverter(partitionType)
    val converted = predicates.toSeq.flatMap(converter.convert(_))
    val runtimePartitionFilters = converted.map(PartitionPredicate.fromPredicate(partitionType, _))
    if (runtimePartitionFilters.nonEmpty) {
      synchronized {
        appendRuntimePartitionFilters(runtimePartitionFilters)
        // Build a fresh ReadBuilder instead of mutating the previous instance in place:
        // batches already handed out (Spark AQE stage-cache keys) alias that instance.
        _readBuilder = buildReadBuilder(pushedPartitionFilters ++ pushedRuntimePartitionFilters)
        _inputPartitions = null
        // Filter the planned splits rather than plan again: a new plan would read the latest
        // snapshot, which can differ from the snapshot the other scans of the query read.
        _inputSplits = Option(_inputSplits)
          .flatMap(
            RuntimeFilteredSplits.filter(
              _,
              PartitionPredicate.and(runtimePartitionFilters.asJava),
              converted.flatMap(PredicateVisitor.collectFieldNames(_).asScala).toSet))
          .orNull
      }
    }
  }
}
