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

package org.apache.paimon.spark.write

import org.apache.paimon.CoreOptions.MergeEngine.SPARSE_UPDATE
import org.apache.paimon.spark.SparkTable
import org.apache.paimon.spark.schema.SparkSystemColumns.SPARK_SYSTEM_COLUMNS_NAME
import org.apache.paimon.table.FileStoreTable
import org.apache.paimon.types.RowType

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.catalyst.analysis.Resolver
import org.apache.spark.sql.catalyst.expressions.Attribute
import org.apache.spark.sql.types.StructType

import scala.collection.JavaConverters._

private[spark] object SparseUpdateSparkWrite {

  def expectedOutput(
      table: SparkTable,
      dataSchema: StructType,
      expected: Seq[Attribute],
      resolver: Resolver): Seq[Attribute] = {
    if (table.coreOptions.mergeEngine() == SPARSE_UPDATE) {
      // Align the supplied columns without turning omitted columns into explicit NULLs.
      val inputColumns = dataSchema.fieldNames
      expected.filter(target => inputColumns.exists(input => resolver(input, target.name)))
    } else {
      expected
    }
  }

  def inputType(table: FileStoreTable, dataSchema: StructType): Option[RowType] = {
    if (table.coreOptions().mergeEngine() != SPARSE_UPDATE) {
      None
    } else {
      val tableType = table.rowType()
      val columns = dataSchema.fieldNames.filter {
        name => tableType.containsField(name) || !SPARK_SYSTEM_COLUMNS_NAME.contains(name)
      }
      val unknown = columns.filterNot(name => tableType.containsField(name))
      require(unknown.isEmpty, s"Unknown sparse write columns: ${unknown.mkString(", ")}")
      Some(tableType.project(columns: _*))
    }
  }

  def v1InputType(table: FileStoreTable, data: DataFrame): Option[RowType] = {
    inputType(table, data.schema).map {
      writeType =>
        val resolver = data.sparkSession.sessionState.conf.resolver
        val conflicts = table.rowType().getFieldNames.asScala.filter {
          name => SPARK_SYSTEM_COLUMNS_NAME.exists(resolver(name, _))
        }
        require(
          conflicts.isEmpty,
          s"Spark V1 sparse updates reserve internal column names: ${conflicts.mkString(", ")}")
        writeType
    }
  }
}
