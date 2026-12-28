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

package org.apache.paimon.spark.catalog.functions

import org.apache.paimon.bucket.BucketFunctionFactory
import org.apache.paimon.factories.FactoryException
import org.apache.paimon.table.FileStoreTable
import org.apache.paimon.utils.StringUtils

import org.apache.spark.sql.PaimonUtils.fieldReference
import org.apache.spark.sql.connector.catalog.functions.{BoundFunction, UnboundFunction}
import org.apache.spark.sql.connector.expressions.{Expressions, Transform}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{DataType, IntegerType, StructType}

import java.nio.charset.StandardCharsets

/** A named transform describes existing buckets, without exposing a SQL function or table options. */
private[spark] object CustomBucketTransform {

  private val Prefix = "paimon_custom_bucket_"
  private val Name = (Prefix + "[1-9][0-9]*_[0-9a-f]+_[0-9a-f]+_[0-9a-f]+").r

  def create(table: FileStoreTable, numBuckets: Int, key: String): Option[Transform] = {
    // Spark 4 can evaluate a transform to shuffle the other side of a join. A grouping ID
    // describes equivalence only; it cannot reconstruct the provider's table-specific function.
    if (numBuckets <= 0 || shuffleEnabled || !BucketFunction.supportsTable(table)) {
      return None
    }
    val options = table.coreOptions()
    val provider = options.bucketFunctionProvider().get()
    val keyType = table.schema().logicalBucketKeyType()
    val factory =
      try {
        BucketFunctionFactory.discover(provider)
      } catch {
        // A full scan without the provider can still read the files without using their layout.
        case _: FactoryException => return None
      }
    val group = factory.bucketGroupingId(keyType, options.toConfiguration)
    if (!group.isPresent || group.get().isEmpty) {
      return None
    }

    // Spark only passes the name and the key's Spark type to FunctionCatalog. Include the
    // physical bucket count (which can predate a rescale) and keep the components unambiguous.
    val parts = Seq(provider, group.get(), keyType.getTypeAt(0).copy(true).asSQLString())
    val suffix = parts.map(s => StringUtils.byteToHexString(s.getBytes(StandardCharsets.UTF_8)))
    val name = s"$Prefix${numBuckets}_${suffix.mkString("_")}"
    Some(Expressions.apply(name, fieldReference(key)))
  }

  private def shuffleEnabled: Boolean =
    SQLConf.get.getConfString("spark.sql.sources.v2.bucketing.shuffle.enabled", "false").toBoolean

  def isCustomBucket(name: String): Boolean =
    name.startsWith(Prefix) && Name.pattern.matcher(name).matches()

  def function(transformName: String): UnboundFunction = new UnboundFunction {
    override def name(): String = transformName
    override def description(): String = transformName

    override def bind(inputType: StructType): BoundFunction = {
      if (inputType.length != 1 || shuffleEnabled) {
        throw new UnsupportedOperationException("Expected a single key for a grouped scan")
      }
      new BoundFunction {
        override def name(): String = transformName
        override def inputTypes(): Array[DataType] = Array(inputType.head.dataType)
        override def resultType(): DataType = IntegerType
        override def canonicalName(): String =
          s"paimon.$transformName(${inputType.head.dataType.catalogString})"
      }
    }
  }
}
