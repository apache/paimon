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
import org.apache.paimon.data.{GenericArray, GenericRow, Timestamp}
import org.apache.paimon.schema.Schema
import org.apache.paimon.spark.PaimonSparkTestBase
import org.apache.paimon.types.DataTypes

/**
 * Spark reads a timestamp with sub-microsecond precision truncated to whole microseconds. Filters
 * pushed into Paimon must select the rows that Spark's own evaluation of the filter accepts.
 */
class SubMicrosecondTimestampPushDownTest extends PaimonSparkTestBase {

  test("pre-ranking vector search filters compare Spark's microsecond values") {
    withTable("ts_vectors") {
      createTable("ts_vectors", partitioned = false)
      spark
        .sql("""
               |CALL sys.create_global_index(
               |  table => 'ts_vectors', index_column => 'v', index_type => 'ivf-flat',
               |  options => 'ivf-flat.sharding=centroid,ivf-flat.dimension=2,ivf-flat.metric=l2,ivf-flat.centroid.nlist=1')
               |""".stripMargin)
        .collect()
      val literal = truncatedLiteral("ts_vectors")

      def ids(query: String): List[Int] =
        spark.sql(query).collect().map(_.getInt(0)).toList.sorted

      // Spark reads id 1 as the literal and id 2 as the epoch. Id 1 is nearer to the query, so
      // k = 1 only returns id 2 when the filter is applied before ranking.
      Seq(
        s"ts = $literal" -> List(1),
        s"ts < $literal" -> List(2),
        s"ts <= $literal" -> List(1, 2)
      ).foreach {
        case (filter, expected) =>
          assert(ids(s"SELECT id FROM ts_vectors WHERE $filter") == expected, filter)
          assert(
            ids(
              s"SELECT id FROM vector_search('ts_vectors', 'v', array(0.0F, 0.0F), 1) WHERE $filter") ==
              expected.take(1),
            filter)
          assert(
            ids(
              s"""
                 |SELECT r.id
                 |FROM VALUES (1, array(0.0F, 0.0F)) AS q(qid, qv),
                 |LATERAL (SELECT id FROM vector_search('ts_vectors', 'v', q.qv, 1) WHERE $filter) r
                 |""".stripMargin) == expected.take(1),
            filter
          )
      }
    }
  }

  test("partition filters keep the partition Spark's microsecond value matches") {
    withTable("ts_partitioned") {
      createTable("ts_partitioned", partitioned = true)
      val literal = truncatedLiteral("ts_partitioned")
      assert(
        spark
          .sql(s"SELECT id FROM ts_partitioned WHERE ts = $literal")
          .collect()
          .map(_.getInt(0))
          .toList == List(1))
    }
  }

  /**
   * Creates a table whose row 1 stores 00:00:00.123456789 and row 2 the epoch, with row 1 nearer to
   * the origin. The rows are written with the Paimon API to keep nanosecond precision, each in its
   * own file.
   */
  private def createTable(name: String, partitioned: Boolean): Unit = {
    val builder = Schema
      .newBuilder()
      .column("id", DataTypes.INT())
      .column("ts", DataTypes.TIMESTAMP(9))
      .column("v", DataTypes.ARRAY(DataTypes.FLOAT()))
      .option("bucket", "-1")
      .option("row-tracking.enabled", "true")
      .option("data-evolution.enabled", "true")
      .option("ivf-flat.metric", "l2")
    if (partitioned) {
      builder.partitionKeys("ts")
    }
    paimonCatalog.createTable(Identifier.create(dbName0, name), builder.build(), false)
    Seq(
      GenericRow.of(
        Int.box(1),
        Timestamp.fromEpochMillis(123, 456789),
        new GenericArray(Array(0.0f, 0.0f))),
      GenericRow.of(Int.box(2), Timestamp.fromEpochMillis(0), new GenericArray(Array(0.5f, 0.0f)))
    ).foreach {
      row =>
        val writeBuilder = loadTable(name).newBatchWriteBuilder()
        val write = writeBuilder.newWrite()
        val commit = writeBuilder.newCommit()
        try {
          write.write(row)
          commit.commit(write.prepareCommit())
        } finally {
          write.close()
          commit.close()
        }
    }
  }

  /** Returns a typed SQL literal for row 1's timestamp as Spark reads it. */
  private def truncatedLiteral(table: String): String = {
    val Array(probe) =
      spark.sql(s"SELECT CAST(ts AS STRING), typeof(ts) FROM $table WHERE id = 1").collect()
    assert(probe.getString(0).endsWith(".123456"))
    // A typed literal stays a literal during analysis, where LATERAL predicates are converted.
    s"${probe.getString(1).toUpperCase(java.util.Locale.ROOT)} '${probe.getString(0)}'"
  }
}
