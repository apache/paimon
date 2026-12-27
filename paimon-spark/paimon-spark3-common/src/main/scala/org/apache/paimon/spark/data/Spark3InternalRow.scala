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

package org.apache.paimon.spark.data

import org.apache.paimon.spark.AbstractSparkInternalRow
import org.apache.paimon.types.{RowType, VariantType}

import org.apache.spark.unsafe.types.UTF8String

class Spark3InternalRow(rowType: RowType) extends AbstractSparkInternalRow(rowType) {

  // Spark 3 has no Variant type, VARIANT is exposed as its JSON string.
  override def getUTF8String(ordinal: Int): UTF8String = rowType.getTypeAt(ordinal) match {
    case _: VariantType => UTF8String.fromString(row.getVariant(ordinal).toJson)
    case _ => super.getUTF8String(ordinal)
  }
}
