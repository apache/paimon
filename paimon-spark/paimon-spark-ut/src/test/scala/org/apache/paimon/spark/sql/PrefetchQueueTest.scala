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

package org.apache.paimon.spark.sql

import org.apache.paimon.data.InternalRow
import org.apache.paimon.reader.RecordReader
import org.apache.paimon.reader.RecordReader.RecordIterator
import org.apache.paimon.spark.{PrefetchingSplitReader, PrefetchPartition}
import org.apache.paimon.table.source.{ReadBuilder, Split, TableRead}

import org.apache.spark.SparkConf
import org.mockito.Mockito.{mock, verify, when}
import org.mockito.invocation.InvocationOnMock
import org.scalatest.funsuite.AnyFunSuite

import java.io.IOException
import java.util.concurrent.{CountDownLatch, Executor, Executors, TimeUnit}

import scala.collection.mutable

class PrefetchQueueTest extends AnyFunSuite {

  test("use the application configuration for the executor's prefetch pool") {
    val key = "spark.paimon.read.parquet.prefetch-threads"
    def poolSize(conf: SparkConf): Int = {
      val pool = PrefetchingSplitReader.createPool(conf)
      try pool.getMaximumPoolSize
      finally pool.shutdown()
    }
    assert(poolSize(new SparkConf(false)) == 32)
    assert(poolSize(new SparkConf(false).set(key, "2")) == 2)
    for (value <- Seq("0", "-1")) {
      val error =
        intercept[IllegalArgumentException](poolSize(new SparkConf(false).set(key, value)))
      assert(error.getMessage.contains(key))
    }
  }

  private class Inputs {
    val builder = mock(classOf[ReadBuilder])
    val splits = Seq.fill(2)(mock(classOf[Split]))
    val reads = splits.map(_ => mock(classOf[TableRead]))
    val files = splits.map(_ => mock(classOf[RecordReader[InternalRow]]))
    val batches = files.map(_ => mock(classOf[RecordIterator[InternalRow]]))
    when(builder.newRead()).thenReturn(reads.head, reads.last)
    splits.indices.foreach {
      i =>
        when(reads(i).createReader(splits(i))).thenReturn(files(i))
        when(files(i).readBatch()).thenReturn(batches(i))
    }

    def reader(executor: Executor = (op: Runnable) => op.run()): PrefetchingSplitReader =
      new PrefetchingSplitReader(PrefetchPartition(splits, 1), builder, executor)
  }

  test("early termination releases every unclaimed first batch once") {
    val inputs = new Inputs
    val reader = inputs.reader()
    val first = reader.nextReader()
    val batch = first.readBatch()
    assert(batch eq inputs.batches.head)
    batch.releaseBatch()
    first.close()
    reader.close()
    reader.close()
    inputs.batches.foreach(b => verify(b).releaseBatch())
    inputs.files.foreach(f => verify(f).close())
  }

  test("an open failure propagates only on demand and closes its reader") {
    for (consume <- Seq(false, true)) {
      val inputs = new Inputs
      val failure = new IOException("failed first batch")
      when(inputs.files.last.readBatch()).thenThrow(failure)
      val reader = inputs.reader()
      reader.nextReader().close()
      if (consume) {
        assert(intercept[IOException](reader.nextReader()) eq failure)
      }
      reader.close()
      inputs.files.foreach(f => verify(f).close())
    }
  }

  test("interruption leaves outstanding opens owned by the queue") {
    val inputs = new Inputs
    val pending = mutable.Queue.empty[Runnable]
    val reader = inputs.reader(op => pending.enqueue(op))
    reader.nextReader().close()
    assert(pending.size == 1)
    try {
      Thread.currentThread().interrupt()
      intercept[InterruptedException](reader.nextReader())
      assert(Thread.currentThread().isInterrupted)
    } finally {
      Thread.interrupted()
      pending.foreach(_.run())
      reader.close()
    }
    inputs.batches.foreach(b => verify(b).releaseBatch())
    inputs.files.foreach(f => verify(f).close())
  }

  test("a blocked prefetch cannot delay another task's first file") {
    val a = new Inputs
    val b = new Inputs
    val blocked = new CountDownLatch(1)
    val release = new CountDownLatch(1)
    val executor = Executors.newSingleThreadExecutor()
    val task = Executors.newSingleThreadExecutor()
    when(a.files.last.readBatch()).thenAnswer(
      (_: InvocationOnMock) => {
        blocked.countDown()
        release.await()
        a.batches.last
      })
    val first = a.reader(executor)
    val second = b.reader(executor)
    try {
      first.nextReader().close()
      assert(blocked.await(10, TimeUnit.SECONDS))
      first.close()
      task
        .submit(new Runnable {
          override def run(): Unit = {
            second.nextReader().close()
            second.close()
          }
        })
        .get(10, TimeUnit.SECONDS)
      verify(b.files.head).readBatch()
      verify(b.files.head).close()
    } finally {
      release.countDown()
      task.shutdown()
      executor.shutdown()
      assert(task.awaitTermination(10, TimeUnit.SECONDS))
      assert(executor.awaitTermination(10, TimeUnit.SECONDS))
      first.close()
      second.close()
    }
    verify(a.files.last).close()
    verify(a.batches.last).releaseBatch()
  }

  test("a failed first file closes the reader and any completed lookahead") {
    val inputs = new Inputs
    val failure = new IOException("failed first file")
    when(inputs.files.head.readBatch()).thenThrow(failure)
    val reader = inputs.reader()
    assert(intercept[IOException](reader.nextReader()) eq failure)
    assert(!reader.hasNext)
    reader.close()
    verify(inputs.batches.last).releaseBatch()
    inputs.files.foreach(f => verify(f).close())
  }

  test("closing does not wait for a running speculative read and releases its batch once") {
    val inputs = new Inputs
    val opened = new CountDownLatch(1)
    val release = new CountDownLatch(1)
    val executor = Executors.newSingleThreadExecutor()
    val closer = Executors.newSingleThreadExecutor()
    when(inputs.files.last.readBatch()).thenAnswer(
      (_: InvocationOnMock) => {
        opened.countDown()
        release.await()
        inputs.batches.last
      })
    val reader = inputs.reader(executor)
    try {
      reader.nextReader().close()
      assert(opened.await(10, TimeUnit.SECONDS))
      closer
        .submit(new Runnable {
          override def run(): Unit = reader.close()
        })
        .get(10, TimeUnit.SECONDS)
      reader.close()
    } finally {
      release.countDown()
      executor.shutdown()
      closer.shutdown()
      assert(executor.awaitTermination(10, TimeUnit.SECONDS))
      assert(closer.awaitTermination(10, TimeUnit.SECONDS))
    }
    inputs.files.foreach(f => verify(f).close())
    inputs.batches.foreach(b => verify(b).releaseBatch())
  }
}
