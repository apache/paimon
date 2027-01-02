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

import org.apache.paimon.data.BinaryRow
import org.apache.paimon.globalindex.IndexedSplit
import org.apache.paimon.partition.PartitionPredicate
import org.apache.paimon.table.FallbackReadFileStoreTable.FallbackSplit
import org.apache.paimon.table.source.{DataSplit, QueryAuthSplit, Split}

import scala.collection.JavaConverters._

/** Applies a runtime partition filter to splits that are already planned. */
object RuntimeFilteredSplits {

  /**
   * The splits `predicate` accepts, or None if some split has no known partition or masks one of
   * `predicateFields`, the fields `predicate` references: a masked field gets runtime filter values
   * that do not match its raw partition value.
   */
  def filter(
      splits: Array[Split],
      predicate: PartitionPredicate,
      predicateFields: Set[String]): Option[Array[Split]] = {
    val partitions = splits.map(partitionOf(_, predicateFields))
    if (partitions.exists(_.isEmpty)) {
      None
    } else {
      Some(splits.zip(partitions).collect { case (split, Some(p)) if predicate.test(p) => split })
    }
  }

  private def partitionOf(split: Split, predicateFields: Set[String]): Option[BinaryRow] =
    split match {
      case s: DataSplit => Option(s.partition())
      case s: FallbackSplit => partitionOf(s.wrapped(), predicateFields)
      case s: QueryAuthSplit if masksAny(s, predicateFields) => None
      case s: QueryAuthSplit => partitionOf(s.split(), predicateFields)
      case s: IndexedSplit => partitionOf(s.dataSplit(), predicateFields)
      case _ => None
    }

  private def masksAny(split: QueryAuthSplit, columns: Set[String]): Boolean =
    Option(split.authResult()).exists(_.extractColumnMasking().keySet.asScala.exists(columns))
}
