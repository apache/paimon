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
import org.apache.paimon.data.BinaryString
import org.apache.paimon.options.Options
import org.apache.paimon.partition.PartitionStatistics
import org.apache.paimon.predicate.PredicateBuilder
import org.apache.paimon.rest.RESTApi
import org.apache.paimon.schema.Schema
import org.apache.paimon.spark.PaimonSparkTestWithRestCatalogBase
import org.apache.paimon.types.DataTypes

import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.analysis.NoSuchPartitionException

import java.util.Collections

import scala.collection.JavaConverters._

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

  test("Paimon describe: a scan outside latest mode does not see registered partitions") {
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

      def assertNotDescribed(partitions: String*): Unit = partitions.foreach {
        p =>
          intercept[NoSuchPartitionException] {
            sql(s"DESCRIBE FORMATTED dp_travel_registered PARTITION (p = '$p')")
          }
      }

      Seq(
        "spark.paimon.scan.snapshot-id" -> "1",
        "spark.paimon.scan.timestamp-millis" -> oldMillis.toString,
        // The fallback key of scan.timestamp-millis.
        "spark.paimon.log.scan.timestamp-millis" -> oldMillis.toString,
        // The first snapshot at or after this time.
        "spark.paimon.scan.creation-time-millis" -> oldMillis.toString
      ).foreach {
        selector =>
          withSparkSQLConf(selector) {
            checkAnswer(sql("SELECT p FROM dp_travel_registered"), Seq(Row("old_data")))
            assertNotDescribed("later_data", "later_registered")
          }
      }
      withSparkSQLConf("spark.paimon.incremental-between" -> "1,2") {
        checkAnswer(sql("SELECT p FROM dp_travel_registered"), Seq(Row("later_data")))
        assertNotDescribed("old_data", "later_registered")
      }
    }
  }

  test("Paimon describe: describe a registered timestamp partition off UTC") {
    withTimeZone("Asia/Shanghai") {
      withTable("dp_ts_written", "dp_ts_registered") {
        Seq("dp_ts_written", "dp_ts_registered").foreach {
          name =>
            sql(s"""
                   |CREATE TABLE $name (id INT, ts TIMESTAMP) PARTITIONED BY (ts)
                   |TBLPROPERTIES ('metastore.partitioned-table' = 'true')
                   |""".stripMargin)
        }
        sql("INSERT INTO dp_ts_written VALUES (1, TIMESTAMP '2026-01-01 10:00:00')")
        registerSpecsOf("dp_ts_written", "dp_ts_registered")

        val details = partitionDetailsOf(
          "DESCRIBE FORMATTED dp_ts_registered PARTITION (ts = '2026-01-01 10:00:00')")
        assert(details("Partition Values") == "[ts=2026-01-01 10:00:00]", details)
      }
    }
  }

  test("Paimon describe: a registered name shared by two instants describes only one") {
    // Without legacy names, a timestamp is named at its local time in the JVM's time zone, which
    // repeats when the clock falls back. 08:30 and 09:30 UTC are both 01:30 there.
    withTimeZone("America/Los_Angeles") {
      withSparkSQLConf("spark.sql.session.timeZone" -> "UTC") {
        withTable("dp_fold_written", "dp_fold_registered") {
          Seq("dp_fold_written", "dp_fold_registered").foreach {
            name =>
              sql(s"""
                     |CREATE TABLE $name (id INT, ts TIMESTAMP) PARTITIONED BY (ts)
                     |TBLPROPERTIES (
                     |  'metastore.partitioned-table' = 'true',
                     |  'partition.legacy-name' = 'false')
                     |""".stripMargin)
          }
          sql("INSERT INTO dp_fold_written VALUES (1, TIMESTAMP '2026-11-01 08:30:00')")
          registerSpecsOf("dp_fold_written", "dp_fold_registered")

          val describe = "DESCRIBE dp_fold_registered PARTITION (ts = '2026-11-01 %s:30:00')"
          assert(sql(describe.format("08")).collect().nonEmpty)
          intercept[NoSuchPartitionException] {
            sql(describe.format("09"))
          }
        }
      }
    }
  }

  test("Paimon describe: a blank partition is not described as the NULL one") {
    withTable("dp_blank") {
      sql("""
            |CREATE TABLE dp_blank (id INT, p STRING) PARTITIONED BY (p)
            |TBLPROPERTIES ('metastore.partitioned-table' = 'true')
            |""".stripMargin)
      sql("INSERT INTO dp_blank VALUES (1, '')")
      // The catalog lists the blank partition under the default partition name.
      assert(sql("DESCRIBE dp_blank PARTITION (p = '')").collect().nonEmpty)
      intercept[NoSuchPartitionException] {
        sql("DESCRIBE dp_blank PARTITION (p = NULL)")
      }
    }
  }

  test("Paimon describe: a partition whose files the read leaves out is not described") {
    withTable("dp_bucket") {
      sql("""
            |CREATE TABLE dp_bucket (id INT, p STRING) PARTITIONED BY (p)
            |TBLPROPERTIES (
            |  'metastore.partitioned-table' = 'true',
            |  'primary-key' = 'id, p',
            |  'bucket' = '2')
            |""".stripMargin)
      sql("INSERT INTO dp_bucket VALUES (1, 'a')")
      val buckets = sql("SELECT bucket FROM `dp_bucket$files`").collect().map(_.getInt(0))
      assert(buckets.length == 1, buckets.mkString(", "))

      withSparkSQLConf("spark.paimon.scan.bucket" -> (1 - buckets.head).toString) {
        checkAnswer(sql("SELECT * FROM dp_bucket"), Nil)
        def assertPartitionMissing(): Unit = {
          intercept[NoSuchPartitionException] {
            sql("DESCRIBE dp_bucket PARTITION (p = 'a')")
          }
        }
        assertPartitionMissing()

        val identifier = Identifier.create(dbName0, "dp_bucket")
        val spec = Collections.singletonMap("p", "a")
        val specs = Collections.singletonList(spec)
        val reported = paimonCatalog.listPartitions(identifier).get(0)
        // Unregister only the catalog entry so the new one can leave fileCount unknown.
        new RESTApi(Options.fromMap(paimonCatalog.options()))
          .dropPartitions(identifier, specs, false)
        val statistics = new PartitionStatistics(
          spec,
          reported.recordCount(),
          reported.fileSizeInBytes(),
          PartitionStatistics.UNKNOWN,
          reported.lastFileCreationTime(),
          reported.totalBuckets())
        paimonCatalog.createPartitions(
          identifier,
          specs,
          true,
          Collections.singletonList(statistics),
          true,
          null)
        val updated = paimonCatalog.listPartitions(identifier).get(0)
        assert(updated.fileCount() == PartitionStatistics.UNKNOWN)
        assert(updated.recordCount() == 1 && updated.fileSizeInBytes() > 0)
        assertPartitionMissing()
      }
    }
  }

  test("Paimon describe: a value longer than its VARBINARY column is not found") {
    withTable("dp_varbinary") {
      paimonCatalog.createTable(
        Identifier.create(dbName0, "dp_varbinary"),
        Schema
          .newBuilder()
          .column("id", DataTypes.INT())
          .column("p", DataTypes.VARBINARY(2))
          .partitionKeys("p")
          .option("metastore.partitioned-table", "true")
          .build(),
        false
      )
      intercept[NoSuchPartitionException] {
        sql("DESCRIBE dp_varbinary PARTITION (p = 'abc')")
      }
    }
  }

  test("Paimon describe: list the registered partitions of the branch the session reads") {
    withTable("dp_branch") {
      sql("""
            |CREATE TABLE dp_branch (id INT, p STRING) PARTITIONED BY (p)
            |TBLPROPERTIES ('metastore.partitioned-table' = 'true')
            |""".stripMargin)
      sql("INSERT INTO dp_branch VALUES (1, 'a')")
      sql(s"CALL sys.create_branch('$dbName0.dp_branch', 'b1')")
      register("dp_branch", "on_main")
      paimonCatalog.createPartitions(
        new Identifier(dbName0, "dp_branch", "b1"),
        Collections.singletonList(Collections.singletonMap("p", "on_branch")))

      withSparkSQLConf("spark.paimon.branch" -> "b1") {
        assert(sql("DESCRIBE dp_branch PARTITION (p = 'on_branch')").collect().nonEmpty)
        intercept[NoSuchPartitionException] {
          sql("DESCRIBE dp_branch PARTITION (p = 'on_main')")
        }
      }
    }
  }

  test("Paimon describe: a partition cache does not hide a partition registered later") {
    withTable("dp_cached") {
      sql("""
            |CREATE TABLE dp_cached (id INT, p STRING) PARTITIONED BY (p)
            |TBLPROPERTIES ('metastore.partitioned-table' = 'true')
            |""".stripMargin)
      sql("INSERT INTO dp_cached VALUES (1, 'a')")
      // A second catalog on the same server, with a partition cache the first one does not share.
      val cached = "paimon_partition_cached"
      val catalogConf = spark.conf.getAll.toSeq.collect {
        case (key, value) if key.startsWith("spark.sql.catalog.paimon.") =>
          s"spark.sql.catalog.$cached.${key.stripPrefix("spark.sql.catalog.paimon.")}" -> value
      }
      withSparkSQLConf(
        catalogConf ++ Seq(
          s"spark.sql.catalog.$cached" -> spark.conf.get("spark.sql.catalog.paimon"),
          s"spark.sql.catalog.$cached.cache.partition.max-num" -> "1000"): _*) {
        val describe = s"DESCRIBE $cached.$dbName0.dp_cached PARTITION (p = 'later')"
        intercept[NoSuchPartitionException](sql(describe))
        register("dp_cached", "later")
        assert(sql(describe).collect().nonEmpty)
      }
    }
  }

  test("Paimon describe: query auth row filter hides forbidden registered empty partitions") {
    withTable("dp_auth_registered") {
      sql("""
            |CREATE TABLE dp_auth_registered (id INT, p STRING) PARTITIONED BY (p)
            |TBLPROPERTIES (
            |  'metastore.partitioned-table' = 'true',
            |  'query-auth.enabled' = 'true')
            |""".stripMargin)
      register("dp_auth_registered", "allowed")
      register("dp_auth_registered", "forbidden")

      val identifier = Identifier.create(dbName0, "dp_auth_registered")
      val rowType = loadTable("dp_auth_registered").rowType()
      val rowFilter =
        new PredicateBuilder(rowType).equal(1, BinaryString.fromString("allowed"))
      restCatalogServer.setRowFilterAuth(identifier, Collections.singletonList(rowFilter))
      try {
        val allowed =
          partitionDetailsOf("DESCRIBE FORMATTED dp_auth_registered PARTITION (p = 'allowed')")
        assert(allowed("Partition Values") == "[p=allowed]", allowed)
        assert(allowed("Created Time") == "UNKNOWN", allowed)
        intercept[NoSuchPartitionException] {
          sql("DESCRIBE FORMATTED dp_auth_registered PARTITION (p = 'forbidden')")
        }
        intercept[NoSuchPartitionException] {
          sql("DESCRIBE dp_auth_registered PARTITION (p = 'forbidden')")
        }
      } finally {
        restCatalogServer.setRowFilterAuth(identifier, null)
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

  /** Registers on `to` the spec the catalog lists the one partition of `from` under. */
  private def registerSpecsOf(from: String, to: String): Unit = {
    val specs = paimonCatalog.listPartitions(Identifier.create(dbName0, from)).asScala.map(_.spec())
    assert(specs.size == 1, specs)
    paimonCatalog.createPartitions(Identifier.create(dbName0, to), specs.asJava)
  }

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
