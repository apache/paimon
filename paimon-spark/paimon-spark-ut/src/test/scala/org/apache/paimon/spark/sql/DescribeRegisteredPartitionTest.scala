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

import org.apache.paimon.catalog.Identifier
import org.apache.paimon.spark.PaimonSparkTestWithRestCatalogBase

import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.analysis.NoSuchPartitionException

import java.util.Collections

/** DESCRIBE ... PARTITION of a partition the REST catalog lists but no snapshot holds. */
class DescribeRegisteredPartitionTest extends PaimonSparkTestWithRestCatalogBase {

  override protected def afterEach(): Unit = {
    try restCatalogServer.setPartitionListingByNamesSupported(true)
    finally super.afterEach()
  }

  test("Paimon describe: describe a partition registered before its first write") {
    withTable("dp_registered") {
      createWithRegisteredPartition("dp_registered")
      assertRegisteredPartitionDescribed("dp_registered")
      intercept[NoSuchPartitionException] {
        sql("DESCRIBE dp_registered PARTITION (p = 'missing')")
      }
    }
  }

  test("Paimon describe: a REST server without list-by-names still lists registered partitions") {
    withTable("dp_old_server") {
      createWithRegisteredPartition("dp_old_server")
      restCatalogServer.setPartitionListingByNamesSupported(false)
      assertRegisteredPartitionDescribed("dp_old_server")
    }
  }

  test("Paimon describe: a scan of an earlier snapshot does not see registered partitions") {
    withTable("dp_travel_registered") {
      sql("""
            |CREATE TABLE dp_travel_registered (id INT, p STRING) PARTITIONED BY (p)
            |TBLPROPERTIES ('metastore.partitioned-table' = 'true')
            |""".stripMargin)
      sql("INSERT INTO dp_travel_registered VALUES (1, 'old_data')")
      val oldMillis =
        loadTable("dp_travel_registered").snapshotManager().latestSnapshot().timeMillis
      Thread.sleep(10)
      sql("INSERT INTO dp_travel_registered VALUES (2, 'later_data')")
      register("dp_travel_registered", "later_registered")

      Seq(
        "spark.paimon.scan.snapshot-id" -> "1",
        "spark.paimon.scan.timestamp-millis" -> oldMillis.toString,
        // The fallback key of scan.timestamp-millis.
        "spark.paimon.log.scan.timestamp-millis" -> oldMillis.toString
      ).foreach {
        selector =>
          withSparkSQLConf(selector) {
            checkAnswer(sql("SELECT p FROM dp_travel_registered"), Seq(Row("old_data")))
            Seq("later_data", "later_registered").foreach {
              p =>
                intercept[NoSuchPartitionException] {
                  sql(s"DESCRIBE FORMATTED dp_travel_registered PARTITION (p = '$p')")
                }
            }
          }
      }
    }
  }

  private def createWithRegisteredPartition(name: String): Unit = {
    sql(s"""
           |CREATE TABLE $name (id INT, p STRING) PARTITIONED BY (p)
           |TBLPROPERTIES ('metastore.partitioned-table' = 'true')
           |""".stripMargin)
    sql(s"INSERT INTO $name VALUES (1, 'a')")
    register(name, "registered")
    assert(paimonCatalog.listPartitions(Identifier.create(dbName0, name)).size() == 2)
  }

  /** The test server forgets partitions without statistics at each commit, so call it last. */
  private def register(name: String, partition: String): Unit =
    paimonCatalog.createPartitions(
      Identifier.create(dbName0, name),
      Collections.singletonList(Collections.singletonMap("p", partition)))

  private def assertRegisteredPartitionDescribed(name: String): Unit = {
    val details = partitionDetailsOf(s"DESCRIBE FORMATTED $name PARTITION (p = 'registered')")
    assert(details("Partition Values") == "[p=registered]", details)
    assert(details("Created Time") == "UNKNOWN", details)
    assert(!details.contains("Partition Statistics"), details)
    assert(sql(s"DESCRIBE $name PARTITION (p = 'registered')").collect().nonEmpty)
  }

  /** The "# Detailed Partition Information" rows of a DESCRIBE statement, by row name. */
  private def partitionDetailsOf(statement: String): Map[String, String] = {
    val rows = sql(statement).collect().map(row => (row.getString(0), row.getString(1))).toSeq
    val header = rows.indexWhere(_._1 == "# Detailed Partition Information")
    assert(header >= 0, rows.mkString("\n"))
    rows.drop(header + 1).takeWhile(_._1.nonEmpty).toMap
  }
}
