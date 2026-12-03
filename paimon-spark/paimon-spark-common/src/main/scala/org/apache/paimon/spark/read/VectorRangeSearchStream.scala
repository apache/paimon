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

import org.apache.paimon.table.source.VectorRangeRead

import java.io.IOException
import java.util.concurrent.{ArrayBlockingQueue, ExecutionException, Executors, TimeUnit}
import java.util.concurrent.atomic.AtomicBoolean

final private[spark] case class VectorRangeChunk(
    task: VectorRangeRead.Task,
    query: Int,
    rowIds: Array[Long],
    scores: Array[Float])

/** Adapts the synchronous Native consumer to Spark's pull iterator with bounded buffering. */
final private[spark] class VectorRangeSearchStream(read: VectorRangeRead) extends AutoCloseable {

  private val closed = new AtomicBoolean()
  private val worker = Executors.newSingleThreadExecutor(
    (runnable: Runnable) => {
      val thread = new Thread(runnable, "paimon-vector-range-search")
      thread.setDaemon(true)
      thread
    })

  def search(
      tasks: Seq[VectorRangeRead.Task],
      queries: Array[Array[Float]]): Iterator[VectorRangeChunk] = {
    val chunks = new ArrayBlockingQueue[VectorRangeChunk](2)
    val future = worker.submit(new Runnable {
      override def run(): Unit = {
        tasks.foreach {
          task =>
            if (closed.get()) {
              throw new IOException("Vector range search task was closed.")
            }
            read.searchBatch(
              task,
              queries,
              (query: Int, rowIds: Array[Long], scores: Array[Float]) => {
                val chunk = VectorRangeChunk(task, query, rowIds, scores)
                // JNI can deliver a chunk on a native thread. Closing the Spark task must also
                // unblock that thread, even if it does not receive the producer's interrupt.
                while (!closed.get() && !chunks.offer(chunk, 100, TimeUnit.MILLISECONDS)) {}
                if (closed.get()) {
                  throw new IOException("Vector range search task was closed.")
                }
              }
            )
        }
      }
    })

    new Iterator[VectorRangeChunk] {
      private var chunk: VectorRangeChunk = _
      private var finished = false

      override def hasNext: Boolean = {
        while (chunk == null && !finished) {
          if (future.isDone) {
            try {
              future.get()
            } catch {
              case e: ExecutionException => throw e.getCause
            }
            chunk = chunks.poll()
            finished = chunk == null
          } else {
            chunk = chunks.poll(100, TimeUnit.MILLISECONDS)
          }
        }
        !finished
      }

      override def next(): VectorRangeChunk = {
        if (!hasNext) {
          throw new NoSuchElementException("Vector range results are exhausted.")
        }
        val nextChunk = chunk
        chunk = null
        nextChunk
      }
    }
  }

  override def close(): Unit = {
    if (closed.compareAndSet(false, true)) {
      worker.shutdownNow()
    }
  }
}
