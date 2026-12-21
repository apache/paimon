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

package org.apache.paimon.spark.execution

import org.apache.paimon.globalindex.GlobalIndexReader
import org.apache.paimon.table.source.CentroidVectorSearchPlan
import org.apache.paimon.utils.{InstantiationUtil, IOUtils}

import org.apache.spark.{HashPartitioner, Partitioner, TaskContext}
import org.apache.spark.rdd.{RDD, ShuffledRDD}
import org.apache.spark.serializer.JavaSerializer
import org.apache.spark.sql.catalyst.expressions.UnsafeRow
import org.apache.spark.sql.paimon.PaimonQueryOrdering

import java.util.Arrays

import scala.collection.mutable.ArrayBuffer

/**
 * Sends the query ID and vector for each probe. The projected outer row is sent once per query in
 * each shuffle.
 */
private[execution] object CentroidQueryShuffle {

  private case class RouteKey(centroidId: Int, rangeId: Int)
  implicit private val routeOrdering: Ordering[RouteKey] =
    Ordering.by(key => (key.rangeId, key.centroidId))

  private class ByCentroid(override val numPartitions: Int) extends Partitioner {
    override def getPartition(key: Any): Int = {
      val centroid = key.asInstanceOf[RouteKey].centroidId
      // Negative keys carry each original row once, distributed by query ID.
      if (centroid < 0) -centroid - 1 else Math.floorMod(centroid, numPartitions)
    }
  }

  sealed private trait Routed
  private case class Probe(id: Long, vector: Array[Float]) extends Routed
  private case class Outer(id: Long, row: UnsafeRow) extends Routed

  sealed private trait Partial
  private case class OuterRow(row: UnsafeRow) extends Partial
  private case class Hit(rowId: Long, score: Float) extends Partial

  // Spark's reducer can spill combiners with the application's serializer. Keep the
  // state as a tuple of built-in types: the heap, the left row's field count and its bytes.
  // The heap stores its size followed by (rowId, float score bits) pairs.
  type TopKState = (Array[Long], Int, Array[Byte])

  private def hitOffset(index: Int): Int = 1 + 2 * index

  private def scoreFromBits(bits: Long): Float = java.lang.Float.intBitsToFloat(bits.toInt)

  private def weakerHit(
      rowId: Long,
      scoreBits: Long,
      otherRowId: Long,
      otherScoreBits: Long): Boolean = {
    val score = java.lang.Float.compare(scoreFromBits(scoreBits), scoreFromBits(otherScoreBits))
    score < 0 || (score == 0 && rowId > otherRowId)
  }

  private def weakerHit(heap: Array[Long], left: Int, right: Int): Boolean = {
    val a = hitOffset(left)
    val b = hitOffset(right)
    weakerHit(heap(a), heap(a + 1), heap(b), heap(b + 1))
  }

  private def swapHits(heap: Array[Long], left: Int, right: Int): Unit = {
    val a = hitOffset(left)
    val b = hitOffset(right)
    val rowId = heap(a)
    val scoreBits = heap(a + 1)
    heap(a) = heap(b)
    heap(a + 1) = heap(b + 1)
    heap(b) = rowId
    heap(b + 1) = scoreBits
  }

  private def siftUp(heap: Array[Long], inserted: Int): Unit = {
    var index = inserted
    var parent = (index - 1) / 2
    while (index > 0 && weakerHit(heap, index, parent)) {
      swapHits(heap, index, parent)
      index = parent
      parent = (index - 1) / 2
    }
  }

  private def siftDown(heap: Array[Long], size: Int): Unit = {
    var index = 0
    while (index < size / 2) {
      val left = 2 * index + 1
      val right = left + 1
      val weaker = if (right < size && weakerHit(heap, right, left)) right else left
      if (!weakerHit(heap, weaker, index)) return
      swapHits(heap, index, weaker)
      index = weaker
    }
  }

  private def offerHit(heap: Array[Long], limit: Int, rowId: Long, scoreBits: Long): Array[Long] = {
    val size = heap(0).toInt
    if (size < limit) {
      val offset = hitOffset(size)
      val updated =
        if (offset < heap.length) heap
        else {
          val capacity = math.min(limit.toLong, math.max(16L, 2L * size))
          Arrays.copyOf(heap, Math.toIntExact(1L + 2L * capacity))
        }
      updated(offset) = rowId
      updated(offset + 1) = scoreBits
      updated(0) = size + 1
      siftUp(updated, size)
      updated
    } else {
      if (weakerHit(heap(1), heap(2), rowId, scoreBits)) {
        heap(1) = rowId
        heap(2) = scoreBits
        siftDown(heap, size)
      }
      heap
    }
  }

  private def withHeap(state: TopKState, heap: Array[Long]): TopKState = {
    if (heap eq state._1) state else (heap, state._2, state._3)
  }

  private def addPartial(state: TopKState, part: Partial, limit: Int): TopKState = {
    part match {
      case OuterRow(row) => (state._1, row.numFields(), row.getBytes)
      case Hit(rowId, score) =>
        // The plan admits disjoint row-ID ranges; a row belongs to one centroid within a range.
        val heap = offerHit(state._1, limit, rowId, java.lang.Float.floatToRawIntBits(score).toLong)
        withHeap(state, heap)
    }
  }

  private def mergeTopK(left: TopKState, right: TopKState, limit: Int): TopKState = {
    var heap = left._1
    val other = right._1
    var offset = hitOffset(0)
    val end = hitOffset(other(0).toInt)
    while (offset < end) {
      heap = offerHit(heap, limit, other(offset), other(offset + 1))
      offset += 2
    }
    withHeap(if (right._3 == null) left else right, heap)
  }

  def resultRows(state: TopKState): Iterator[(UnsafeRow, Long, Float)] = {
    val (heap, numFields, outerBytes) = state
    if (outerBytes == null) {
      Iterator.empty
    } else {
      val outer = new UnsafeRow(numFields)
      outer.pointTo(outerBytes, outerBytes.length)
      // Match the existing metadata-only reader's row-ID iteration order within each query.
      val offsets = (0 until heap(0).toInt).map(hitOffset).sortBy(offset => heap(offset))
      offsets.iterator.map(offset => (outer, heap(offset), scoreFromBits(heap(offset + 1))))
    }
  }

  def execute(
      queries: RDD[(UnsafeRow, Array[Float])],
      plan: CentroidVectorSearchPlan,
      partitions: Int,
      batchSize: Int,
      limit: Int): RDD[TopKState] = {
    // Keep support for Spark applications with Kryo registrationRequired=true: the plan is
    // broadcast as bytes and shuffle records use a serializer local to this operation.
    val broadcast = queries.sparkContext.broadcast(InstantiationUtil.serializeObject(plan))
    val serializer = new JavaSerializer(queries.sparkContext.getConf)
    def taskPlan(): CentroidVectorSearchPlan = {
      InstantiationUtil.deserializeObject[CentroidVectorSearchPlan](
        broadcast.value,
        Thread.currentThread().getContextClassLoader)
    }
    val routed = PaimonQueryOrdering.zipWithStableIds(queries).mapPartitions {
      input =>
        val plan = taskPlan()
        val worker = plan.newRoutingWorker()
        TaskContext.get().addTaskCompletionListener[Unit](_ => worker.close())
        input.grouped(batchSize).flatMap {
          batch =>
            // Visit one range at a time so a task with many ranges only reloads a
            // routing model once per input batch, not once per query.
            val hasRoute = new Array[Boolean](batch.size)
            val probes = (0 until plan.rangeCount()).iterator.flatMap {
              rangeId =>
                batch.iterator.zipWithIndex.flatMap {
                  case (((_, vector), id), ordinal) =>
                    val routes = worker.route(rangeId, vector)
                    if (routes.nonEmpty) hasRoute(ordinal) = true
                    routes.iterator.map {
                      centroidId => (RouteKey(centroidId, rangeId), Probe(id, vector): Routed)
                    }
                }
            }
            val rows = batch.iterator.zipWithIndex.collect {
              case (((row, _), id), ordinal) if hasRoute(ordinal) =>
                val outerPartition = Math.floorMod(id, partitions.toLong).toInt
                (RouteKey(-outerPartition - 1, -1), Outer(id, row): Routed)
            }
            probes ++ rows
        }
    }

    val shuffled = new ShuffledRDD[RouteKey, Routed, Routed](routed, new ByCentroid(partitions))
      .setKeyOrdering(routeOrdering)
      .setSerializer(serializer)
      .setName("Paimon centroid query shuffle")
    val partials: RDD[(Long, Partial)] = shuffled.mapPartitions {
      entries =>
        val worker = taskPlan().newSearchWorker()
        val input = entries.buffered
        var current: RouteKey = null
        var reader: GlobalIndexReader = null
        def closeShard(): Unit = {
          val previous = reader
          reader = null
          IOUtils.closeQuietly(previous)
        }

        def closeReaders(): Unit = {
          closeShard()
          worker.close()
        }

        TaskContext.get().addTaskCompletionListener[Unit](_ => closeReaders())
        Iterator
          .continually {
            if (!input.hasNext) {
              closeReaders()
              None
            } else {
              val key = input.head._1
              if (key.rangeId < 0) {
                val outer = input.next()._2.asInstanceOf[Outer]
                Some(Iterator.single((outer.id, OuterRow(outer.row): Partial)))
              } else {
                if (current != key) {
                  closeShard()
                  reader = worker.openShard(key.rangeId, key.centroidId)
                  current = key
                }
                val batch = ArrayBuffer[Probe]()
                while (batch.size < batchSize && input.hasNext && input.head._1 == key) {
                  batch += input.next()._2.asInstanceOf[Probe]
                }
                val results = worker.search(key.rangeId, reader, batch.map(_.vector).toArray)
                Some(batch.iterator.zipWithIndex.flatMap {
                  case (probe, index) =>
                    val found = results.get(index)
                    if (found.isPresent) {
                      val result = found.get()
                      val scores = result.scoreGetter()
                      val rows = result.results().iterator()
                      new Iterator[(Long, Partial)] {
                        override def hasNext: Boolean = rows.hasNext
                        override def next(): (Long, Partial) = {
                          val rowId = rows.next()
                          (probe.id, Hit(rowId, scores.score(rowId)))
                        }
                      }
                    } else {
                      Iterator.empty
                    }
                })
              }
            }
          }
          .takeWhile(_.isDefined)
          .flatMap(_.get)
    }
    partials
      .combineByKeyWithClassTag[TopKState](
        (part: Partial) => addPartial((Array(0L), 0, null), part, limit),
        (state: TopKState, part: Partial) => addPartial(state, part, limit),
        (left: TopKState, right: TopKState) => mergeTopK(left, right, limit),
        new HashPartitioner(partitions),
        mapSideCombine = true,
        serializer = serializer
      )
      .setName("Paimon centroid Top-K shuffle")
      .values
  }
}
