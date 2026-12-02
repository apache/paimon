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

package org.apache.paimon.spark.clone

import org.apache.spark.{SparkContext, TaskContext}
import org.apache.spark.api.java.JavaSparkContext
import org.apache.spark.sql.PaimonUtils

import java.util.{ArrayList => JArrayList, List => JList}
import java.util.function.Consumer

/** Copies the files of a Hive table in Spark tasks. */
object CopyHiveFilesJob {

  /**
   * Returns the serialized partition and metadata of each copied file. If the job fails, calls
   * `abort` with the results of the tasks which have finished, because nothing references their
   * files. This is how the writes of Paimon abort the files of finished tasks.
   */
  def run(
      sc: SparkContext,
      files: JList[HiveCloneFile],
      slices: Int,
      function: CopyHiveFilesFunction,
      abort: Consumer[JList[(Array[Byte], Array[Byte])]]): JList[(Array[Byte], Array[Byte])] = {
    val copies = JavaSparkContext
      .fromSparkContext(sc)
      .parallelize(files, slices)
      .mapPartitions(function)
      .rdd
    val finished = new Array[Array[(Array[Byte], Array[Byte])]](copies.getNumPartitions)

    def results(): JList[(Array[Byte], Array[Byte])] = {
      val all = new JArrayList[(Array[Byte], Array[Byte])]()
      finished.filter(_ != null).foreach(_.foreach(copy => all.add(copy)))
      all
    }

    PaimonUtils.withFailureCleanup {
      sc.runJob(
        copies,
        (_: TaskContext, copied: Iterator[(Array[Byte], Array[Byte])]) => copied.toArray,
        copies.partitions.indices,
        (index: Int, copied: Array[(Array[Byte], Array[Byte])]) => finished(index) = copied
      )
      results()
    } {
      abort.accept(results())
    }
  }
}
