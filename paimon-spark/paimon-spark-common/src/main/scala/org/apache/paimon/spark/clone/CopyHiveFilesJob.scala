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

import org.apache.spark.SparkContext
import org.apache.spark.api.java.JavaSparkContext
import org.apache.spark.sql.PaimonUtils

import java.util.{List => JList}

/** Copies the files of a Hive table in Spark tasks. */
object CopyHiveFilesJob {

  /**
   * Returns the serialized partition and metadata of each copied file. If the job fails, calls
   * `abort`, because nothing references the files which the tasks have copied. The driver does not
   * know all of them: Spark can reject the result of a task which has copied its files.
   */
  def run(
      sc: SparkContext,
      files: JList[HiveCloneFile],
      slices: Int,
      function: CopyHiveFilesFunction,
      abort: Runnable): JList[(Array[Byte], Array[Byte])] = {
    PaimonUtils.withFailureCleanup {
      JavaSparkContext
        .fromSparkContext(sc)
        .parallelize(files, slices)
        .mapPartitions(function)
        .collect()
    } {
      abort.run()
    }
  }
}
