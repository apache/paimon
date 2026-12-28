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

import org.apache.paimon.globalindex.ScoredGlobalIndexResult
import org.apache.paimon.table.source.VectorRangeRead

import java.io.IOException
import java.util.ArrayDeque
import java.util.concurrent.{ExecutionException, Executors, FutureTask}

final private[spark] case class VectorRangeChunk(
    task: VectorRangeRead.Task,
    query: Int,
    matches: ScoredGlobalIndexResult)

/** Adapts the synchronous Native consumer to Spark's pull iterator with bounded buffering. */
final private[spark] class VectorRangeSearchStream(read: VectorRangeRead) extends AutoCloseable {

  private val maxQueuedChunks = 2
  private val monitor = new Object
  private var closed = false
  private val worker = Executors.newSingleThreadExecutor(
    (runnable: Runnable) => {
      val thread = new Thread(runnable, "paimon-vector-range-search")
      thread.setDaemon(true)
      thread
    })

  def search(
      tasks: Seq[VectorRangeRead.Task],
      queries: Array[Array[Float]]): Iterator[VectorRangeChunk] = {
    val chunks = new ArrayDeque[VectorRangeChunk](maxQueuedChunks)
    val search = new Runnable {
      override def run(): Unit = tasks.foreach {
        task =>
          monitor.synchronized(checkOpen())
          read.searchBatch(
            task,
            queries,
            (query: Int, matches: ScoredGlobalIndexResult) =>
              monitor.synchronized {
                // A native callback thread can also be waiting when the Spark task closes.
                while (!closed && chunks.size() == maxQueuedChunks) {
                  monitor.wait()
                }
                checkOpen()
                chunks.addLast(VectorRangeChunk(task, query, matches))
                monitor.notifyAll()
              }
          )
      }
    }
    val future = new FutureTask[Unit](search, ()) {
      override protected def done(): Unit = monitor.synchronized(monitor.notifyAll())
    }
    monitor.synchronized {
      checkOpen()
      worker.execute(future)
    }

    new Iterator[VectorRangeChunk] {
      private var chunk: VectorRangeChunk = _
      private var finished = false

      override def hasNext: Boolean = {
        if (chunk == null && !finished) {
          chunk = monitor.synchronized {
            while (!closed && chunks.isEmpty && !future.isDone) {
              monitor.wait()
            }
            if (closed) {
              null
            } else if (!chunks.isEmpty) {
              val result = chunks.removeFirst()
              monitor.notifyAll()
              result
            } else {
              try {
                future.get()
              } catch {
                case e: ExecutionException => throw e.getCause
              }
              null
            }
          }
          finished = chunk == null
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

  private def checkOpen(): Unit = {
    if (closed) {
      throw new IOException("Vector range search task was closed.")
    }
  }

  override def close(): Unit = monitor.synchronized {
    if (!closed) {
      closed = true
      monitor.notifyAll()
      worker.shutdownNow()
    }
  }
}
