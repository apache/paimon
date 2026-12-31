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

package org.apache.paimon.spark.procedure

import org.apache.paimon.Snapshot
import org.apache.paimon.append.dataevolution.{DataEvolutionCompactCoordinator, DataEvolutionCompactTask}
import org.apache.paimon.data.BinaryRow
import org.apache.paimon.manifest.PartitionEntry
import org.apache.paimon.table.FileStoreTable
import org.apache.paimon.table.source.snapshot.SnapshotReader

import org.mockito.Mockito.{inOrder, mock, never, verify, verifyNoMoreInteractions, when}
import org.scalatest.funsuite.AnyFunSuite

import java.time.Duration
import java.util.Collections.emptyList

import scala.collection.JavaConverters._

class DataEvolutionCompactionIdleTest extends AnyFunSuite {

  test("Data Evolution idle checks skip partition reads for empty batches") {
    val coordinator = mock(classOf[DataEvolutionCompactCoordinator])
    val table = mock(classOf[FileStoreTable])
    when(coordinator.plan()).thenReturn(emptyList[DataEvolutionCompactTask]())

    val tasks =
      CompactProcedure.planDataEvolutionCompactionBatch(
        coordinator,
        table,
        Duration.ofDays(1),
        null)
    assert(tasks.isEmpty)
    verify(table, never()).newSnapshotReader()
  }

  test("Data Evolution idle checks read only distinct candidate partitions") {
    val coordinator = mock(classOf[DataEvolutionCompactCoordinator])
    val table = mock(classOf[FileStoreTable])
    val snapshot = mock(classOf[Snapshot])
    val idle = BinaryRow.singleColumn("idle")
    val recent = BinaryRow.singleColumn("recent")
    def task(partition: BinaryRow): DataEvolutionCompactTask = {
      val task = mock(classOf[DataEvolutionCompactTask])
      when(task.partition()).thenReturn(partition)
      task
    }
    val first = task(idle)
    val second = task(BinaryRow.singleColumn("idle"))
    val recentTask = task(recent)
    when(coordinator.plan()).thenReturn(Seq(first, recentTask, second).asJava)
    val partitions = Seq(idle, recent).asJava
    val entries = Seq(
      new PartitionEntry(idle, 1, 1, 1, 0, 0),
      new PartitionEntry(recent, 1, 1, 1, Long.MaxValue, 0)).asJava

    for (previewSnapshot <- Seq(Some(snapshot), None)) {
      val reader = mock(classOf[SnapshotReader])
      when(table.newSnapshotReader()).thenReturn(reader)
      when(reader.withPartitionFilter(partitions)).thenReturn(reader)
      when(reader.partitionEntries()).thenReturn(entries)

      val tasks = CompactProcedure.planDataEvolutionCompactionBatch(
        coordinator,
        table,
        Duration.ofDays(1),
        previewSnapshot.orNull)
      assert(tasks.asScala == Seq(first, second))

      val scan = inOrder(reader)
      scan.verify(reader).withPartitionFilter(partitions)
      previewSnapshot.foreach(s => scan.verify(reader).withSnapshot(s))
      scan.verify(reader).partitionEntries()
      verifyNoMoreInteractions(reader)
    }
  }
}
