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

import org.apache.paimon.spark.read.PaimonSupportsRuntimeFiltering

import org.apache.spark.sql.connector.expressions.{Expression, Expressions}
import org.apache.spark.sql.connector.expressions.filter.Predicate
import org.apache.spark.sql.util.CaseInsensitiveStringMap

class RuntimeFilteringReadBuilderTest extends PaimonSparkTestBase {

  private def newRuntimeFilteringScan(tableName: String): PaimonSupportsRuntimeFiltering =
    SparkTable(loadTable(tableName))
      .newScanBuilder(CaseInsensitiveStringMap.empty())
      .build()
      .asInstanceOf[PaimonSupportsRuntimeFiltering]

  test("runtime filter replaces ReadBuilder instead of mutating it in place") {
    sql("CREATE TABLE T (id INT, v INT, dt INT) PARTITIONED BY (dt)")
    sql("INSERT INTO T VALUES (1, 10, 202401), (2, 20, 202402), (3, 30, 202403)")

    val scan = newRuntimeFilteringScan("T")
    val before = scan.toBatch.asInstanceOf[PaimonBatch]
    val peerBatch = newRuntimeFilteringScan("T").toBatch.asInstanceOf[PaimonBatch]
    assert(before == peerBatch)
    assert(scan.inputSplits.length == 3)

    // A DPP runtime partition predicate, e.g. dt IN (202401).
    val predicate = new Predicate(
      "IN",
      Array(Expressions.column("dt"), Expressions.literal(202401)).toArray[Expression])
    scan.filter(Array(predicate))

    val after = scan.toBatch.asInstanceOf[PaimonBatch]
    // The already-published batch stays whole-batch equal to an unfiltered peer: it is
    // the key of the Spark AQE stage cache (BatchScanExec equality), and mutating the
    // shared ReadBuilder breaks cache lookup and exchange reuse.
    assert(before == peerBatch)
    assert(before.readBuilder ne after.readBuilder)
    // The next toBatch re-plans with the runtime partition filter.
    assert(scan.inputSplits.length == 1)
    assert(after.inputPartitions.map(_.splits.size).sum == 1)
  }
}
