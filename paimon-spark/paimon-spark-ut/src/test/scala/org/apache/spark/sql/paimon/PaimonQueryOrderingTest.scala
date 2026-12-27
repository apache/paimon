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

package org.apache.spark.sql.paimon

import org.apache.paimon.spark.PaimonSparkTestBase

import org.apache.spark.{HashPartitioner, SparkConf, TaskContext}
import org.apache.spark.rdd.DeterministicLevel
import org.apache.spark.sql.catalyst.expressions.UnsafeRow

import java.lang.Float.{floatToRawIntBits, intBitsToFloat}

class PaimonQueryOrderingTest extends PaimonSparkTestBase {

  override protected def sparkConf: SparkConf =
    super.sparkConf
      .set("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
      .set("spark.kryo.registrationRequired", "true")
      .set("spark.shuffle.spill.numElementsForceSpillThreshold", "8")

  test("leave deterministic and indeterminate inputs untouched") {
    val input = spark.sparkContext.parallelize(0 until 8, 2)
    val stable = input.map(i => (new UnsafeRow(0), Array(i.toFloat)))
    assert(stable.outputDeterministicLevel == DeterministicLevel.DETERMINATE)
    assert(PaimonQueryOrdering.zipWithStableIds(stable).dependencies.head.rdd.eq(stable))

    val sampled = input
      .map(i => (i, i))
      .partitionBy(new HashPartitioner(2))
      .sample(withReplacement = false, fraction = 0.5, seed = 42L)
      .map { case (_, i) => (new UnsafeRow(0), Array(i.toFloat)) }
    assert(sampled.outputDeterministicLevel == DeterministicLevel.INDETERMINATE)
    val sampledWithIds = PaimonQueryOrdering.zipWithStableIds(sampled)
    assert(sampledWithIds.dependencies.head.rdd.eq(sampled))
    assert(sampledWithIds.outputDeterministicLevel == DeterministicLevel.INDETERMINATE)
  }

  test("positional IDs survive changed shuffle read order, duplicate rows and spill") {
    val shuffled = spark.sparkContext
      .parallelize(0 until 128, 4)
      .map(i => (0, i))
      .partitionBy(new HashPartitioner(2))
      .values

    val nanBits = 0x7fc00001
    def numbered(reverse: Boolean): Array[(Long, Long, Seq[Int])] = {
      val queries = shuffled.mapPartitions {
        input =>
          val values = input.toArray.sorted
          val ordered = if (reverse) values.reverseIterator else values.iterator
          ordered.map {
            i =>
              val outer = new UnsafeRow(1)
              outer.pointTo(new Array[Byte](16), 16)
              outer.setLong(0, i % 2)
              (outer, Array((i % 7).toFloat, -0.0f, intBitsToFloat(nanBits)))
          }
      }
      assert(queries.outputDeterministicLevel == DeterministicLevel.UNORDERED)
      PaimonQueryOrdering
        .zipWithStableIds(queries)
        .mapPartitions {
          rows =>
            if (rows.hasNext) {
              require(
                TaskContext.get().taskMetrics().diskBytesSpilled > 0L,
                "Expected sorter spill")
            }
            // Routing holds a whole batch of rows while advancing the sorted iterator.
            rows.grouped(32).flatMap(_.iterator).map {
              case ((outer, vector), id) =>
                (id, (outer.getLong(0), vector.map(floatToRawIntBits)))
            }
        }
        .collect()
        .map { case (id, (outer, vector)) => (id, outer, vector.toList) }
    }

    val forward = numbered(reverse = false)
    assert(forward.length == 128)
    assert(forward.map(_._1).distinct.length == 128)
    val expected = (0 until 128).iterator.map {
      i => (i % 2L, List(floatToRawIntBits((i % 7).toFloat), floatToRawIntBits(-0.0f), nanBits))
    }.toList
    val actual = forward.iterator.map { case (_, outer, vector) => (outer, vector) }.toList
    assert(actual.groupBy(identity) == expected.groupBy(identity))
    assert(forward.sameElements(numbered(reverse = true)))
  }

  test("break sort prefix collisions with the full query row") {
    // The encoded query rows for these vectors have the same UnsafeRow hash.
    val first = 15215
    val second = 56120
    val shuffled = spark.sparkContext
      .parallelize(Seq((0, first), (0, second)), 2)
      .partitionBy(new HashPartitioner(1))
      .values

    def numbered(reverse: Boolean): Array[(Long, Int)] = {
      val queries = shuffled.mapPartitions {
        input =>
          val values = input.toArray.sorted
          val ordered = if (reverse) values.reverseIterator else values.iterator
          ordered.map {
            i =>
              val outer = new UnsafeRow(0)
              outer.pointTo(Array.empty[Byte], 0)
              (outer, Array(i.toFloat, (i * 11).toFloat))
          }
      }
      PaimonQueryOrdering
        .zipWithStableIds(queries)
        .map {
          case ((outer, vector), id) =>
            require(outer.numFields() == 0 && outer.getSizeInBytes == 0)
            (id, vector(0).toInt)
        }
        .collect()
    }

    val forward = numbered(reverse = false)
    assert(forward.map(_._2).sorted.sameElements(Array(first, second)))
    assert(forward.sameElements(numbered(reverse = true)))
  }
}
