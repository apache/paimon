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

import org.apache.spark.SparkConf

import java.io.File
import java.nio.file.Files

class CloneProcedureRejectedResultTest extends CloneProcedureTestBase {

  // An insert of a row returns about 2.4 KiB, the metadata of 40 files about 18 KiB
  override protected def sparkConf: SparkConf =
    super.sparkConf.set("spark.driver.maxResultSize", "6k")

  test("Clone procedure: the files of a task whose result is rejected are removed") {
    val source = s"$sparkCatalogName.$hiveDbName.clone_src_rejected"
    val target = s"paimon.$dbName0.clone_dst_rejected"
    withTable(source, target) {
      sql(s"CREATE TABLE $source (id INT) USING parquet")
      sql(s"INSERT INTO $source VALUES (1)")
      val dir = partitionDir(source, "")
      val file = dir.listFiles().filter(_.getName.startsWith("part-")).head
      (1 until 40).foreach(
        i => Files.copy(file.toPath, new File(dir, s"part-copy-$i.parquet").toPath))

      // The task copies the 40 files, then Spark rejects its result, so the driver does not know
      // the files of the task.
      val e = intercept[Exception](
        clone("clone_src_rejected", "clone_dst_rejected", "copy_files => true, parallelism => 1"))

      assert(e.getMessage.contains("spark.driver.maxResultSize"))
      assert(dataFiles(tableDir("clone_dst_rejected")) == 0)
    }
  }
}
