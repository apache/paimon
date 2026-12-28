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

import org.apache.paimon.globalindex.{GlobalIndexResult, ScoredGlobalIndexResult, ScoreGetter}
import org.apache.paimon.spark.schema.PaimonMetadataColumn
import org.apache.paimon.table.source.{DataSplit, PrimaryKeyScoredResult, PrimaryKeySearchPosition, PrimaryKeyVectorResult}

import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.GenericInternalRow
import org.apache.spark.sql.types.StructType

import java.util.{List => JList}

import scala.collection.JavaConverters._

/** Utilities for projecting vector search metadata and merging physical search results. */
object VectorSearchResultUtils {

  def isVectorSearchMetaOnly(fieldNames: Seq[String]): Boolean = {
    fieldNames.nonEmpty && fieldNames.forall(
      PaimonMetadataColumn.VECTOR_SEARCH_META_COLUMN_NAMES.contains)
  }

  def toRows(result: GlobalIndexResult, requiredSchema: StructType): Array[InternalRow] = {
    metadataRows(result, requiredSchema.fieldNames.toSeq).toArray
  }

  private[spark] case class PhysicalResult(
      snapshotId: Long,
      positions: JList[PrimaryKeySearchPosition],
      files: Seq[DataSplit])

  private[spark] def primaryKeyResult(result: GlobalIndexResult): Option[PhysicalResult] =
    result match {
      case vector: PrimaryKeyVectorResult =>
        Some(
          PhysicalResult(
            vector.snapshotId(),
            vector.positions(),
            vector.splits().asScala.map(_.dataSplit()).toVector))
      case scored: PrimaryKeyScoredResult =>
        Some(
          PhysicalResult(
            scored.snapshotId(),
            scored.positions(),
            scored.splits().asScala.map(_.dataSplit()).toVector))
      case _ => None
    }

  private[spark] def metadataRows(
      result: GlobalIndexResult,
      fieldNames: Seq[String]): Iterator[InternalRow] = {
    val names = fieldNames.toArray
    primaryKeyResult(result) match {
      case Some(physical) =>
        physical.positions.iterator().asScala.map {
          position =>
            new GenericInternalRow(
              names.map(name => metadataValue(name, position.rowPosition(), position.score())))
        }
      case None =>
        val scores = result match {
          case scored: ScoredGlobalIndexResult => Some(scored.scoreGetter())
          case _ => None
        }
        result.results().iterator().asScala.map {
          rowId => new GenericInternalRow(names.map(valueOf(_, rowId, scores)))
        }
    }
  }

  def valueOf(fieldName: String, rowId: Long, scoreGetter: Option[ScoreGetter]): Any =
    metadataValue(fieldName, rowId, scoreGetter.map(_.score(rowId)).getOrElse(Float.NaN))

  private def metadataValue(fieldName: String, rowId: Long, score: => Float): Any = {
    fieldName match {
      case PaimonMetadataColumn.ROW_ID_COLUMN => rowId
      case PaimonMetadataColumn.SEARCH_SCORE_COLUMN => score
      case _ =>
        throw new IllegalArgumentException(
          s"Field $fieldName cannot be returned directly from vector search result.")
    }
  }
}
