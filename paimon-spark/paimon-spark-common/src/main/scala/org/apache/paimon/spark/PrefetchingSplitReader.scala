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

import org.apache.paimon.data.InternalRow
import org.apache.paimon.reader.RecordReader
import org.apache.paimon.reader.RecordReader.RecordIterator
import org.apache.paimon.table.source.{ReadBuilder, Split, TableRead}
import org.apache.paimon.utils.{IOUtils, ThreadPoolUtils}

import org.apache.spark.{SparkConf, SparkEnv}

import java.util.concurrent.{CompletableFuture, ExecutionException, Executor, ThreadPoolExecutor}

import scala.collection.mutable

private[spark] case class PrefetchPartition(splits: Seq[Split], depth: Int)
  extends PaimonInputPartition

/**
 * Consumes independent raw files in order while prefetching later files. A TableRead can keep
 * mutable decoder state. Reuse it only after its last reader has closed. Spark input-file metadata
 * and row conversion must stay on the task thread.
 */
final private[spark] class PrefetchingSplitReader(
    partition: PrefetchPartition,
    builder: ReadBuilder,
    executor: Executor = PrefetchingSplitReader.pool)
  extends AutoCloseable {

  import PrefetchingSplitReader._

  private val splits = partition.splits.iterator
  private val pending = mutable.Queue.empty[CompletableFuture[Opened]]
  private var reusable: TableRead = _
  @volatile private var closed = false

  def hasNext: Boolean = !closed && (pending.nonEmpty || splits.hasNext)

  private def open(input: TableRead, split: Split): Opened = {
    val reader = input.createReader(split)
    try {
      new Opened(input, split, reader, reader.readBatch())
    } catch {
      case t: Throwable =>
        IOUtils.closeQuietly(reader)
        throw t
    }
  }

  private def schedule(input: TableRead): Unit = {
    val split = splits.next()
    pending.enqueue(
      CompletableFuture
        .supplyAsync[Opened](() => if (closed) null else open(input, split), executor))
  }

  /** The caller owns the returned reader and closes it before asking for the next split. */
  def nextReader(): Opened = {
    if (reusable == null) {
      // Never queue the first file behind another task's speculative I/O. Start lookahead
      // before opening it so the first two files can still be read concurrently.
      val first = splits.next()
      reusable = builder.newRead()
      try {
        (0 until partition.depth).foreach(_ => if (splits.hasNext) schedule(builder.newRead()))
        return open(reusable, first)
      } catch {
        case t: Throwable =>
          close()
          throw t
      }
    }
    if (splits.hasNext) schedule(reusable)

    // Keep ownership in the queue until get succeeds, including on task interruption.
    val next =
      try pending.front.get()
      catch {
        case e: ExecutionException => throw e.getCause
        case e: InterruptedException =>
          Thread.currentThread().interrupt()
          throw e
      }
    pending.dequeue()
    reusable = next.input
    next
  }

  override def close(): Unit = {
    closed = true
    // A cancelled task must not wait for storage. A running open still owns its
    // reader until completion, and a failed open already closed its own reader.
    pending.dequeueAll(_ => true).foreach {
      future =>
        future.whenComplete(
          (opened: Opened, _: Throwable) => {
            if (opened != null) IOUtils.closeQuietly(opened)
          })
    }
  }
}

private[spark] object PrefetchingSplitReader {

  // All sessions share this executor. A task's SQLConf must not determine the pool size.
  private lazy val pool = createPool(SparkEnv.get.conf)

  private[spark] def createPool(conf: SparkConf): ThreadPoolExecutor = {
    val option = SparkConnectorOptions.READ_PARQUET_PREFETCH_THREADS
    val key = s"spark.paimon.${option.key()}"
    val threads = conf.getInt(key, option.defaultValue())
    require(threads > 0, s"$key must be positive")
    ThreadPoolUtils.createCachedThreadPool(threads, "paimon-split-prefetch")
  }

  final class Opened(
      val input: TableRead,
      val split: Split,
      reader: RecordReader[InternalRow],
      private var first: RecordIterator[InternalRow])
    extends RecordReader[InternalRow] {

    private var initial = true

    override def readBatch(): RecordIterator[InternalRow] = {
      if (!initial) return reader.readBatch()
      initial = false
      val batch = first
      first = null
      batch
    }

    override def close(): Unit = {
      try {
        if (first != null) first.releaseBatch()
      } finally {
        reader.close()
      }
    }
  }
}
