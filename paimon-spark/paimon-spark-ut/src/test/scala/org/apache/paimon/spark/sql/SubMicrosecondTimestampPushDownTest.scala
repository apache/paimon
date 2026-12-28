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

  test("vector search filters top-level and nested timestamps before top-k ranking") {
    withTable("ts_vectors") {
      createTable("ts_vectors", partitioned = false)
      spark
        .sql("""
               |CALL sys.create_global_index(
               |  table => 'ts_vectors', index_column => 'v', index_type => 'ivf-flat',
               |  options => 'ivf-flat.sharding=centroid,ivf-flat.dimension=2,ivf-flat.metric=l2,ivf-flat.centroid.nlist=1')
               |""".stripMargin)
        .collect()
      val literal = timestampLiteral("ts_vectors", 1)
      val epoch = timestampLiteral("ts_vectors", 2)
      assert(literal.endsWith(".123456'"))

      def ids(query: String): List[Int] =
        spark.sql(query).collect().map(_.getInt(0)).toList.sorted

      // The nearest row (id 3) is exactly one microsecond past the literal and must be
      // excluded before ranking. Of the remaining rows, id 1 is nearer than id 2.
      val topK = "SELECT id FROM vector_search('ts_vectors', 'v', array(0.0F, 0.0F), 1)"
      assert(ids(topK) == List(3))
      Seq(
        s"ts = $literal" -> List(1),
        s"ts < $literal" -> List(2),
        s"ts <= $literal" -> List(1, 2),
        s"meta.ts = $epoch" -> List(2),
        s"meta.ts = $literal" -> List(1),
        s"meta.ts <=> $literal" -> List(1),
        s"meta.ts <= $literal" -> List(1, 2),
        s"meta.ts IN ($epoch, $literal)" -> List(1, 2)
      ).foreach {
        case (filter, expected) =>
          assert(ids(s"SELECT id FROM ts_vectors WHERE $filter") == expected, filter)
          assert(ids(s"$topK WHERE $filter") == expected.take(1), filter)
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
      val literal = timestampLiteral("ts_partitioned", 1)
      assert(
        spark
          .sql(s"SELECT id FROM ts_partitioned WHERE ts = $literal")
          .collect()
          .map(_.getInt(0))
          .toList == List(1))
    }
  }

  /** Write each row in its own file through the Paimon API to retain nanosecond precision. */
  private def createTable(name: String, partitioned: Boolean): Unit = {
    val builder = Schema
      .newBuilder()
      .column("id", DataTypes.INT())
      .column("ts", DataTypes.TIMESTAMP(9))
      .column("meta", DataTypes.ROW(DataTypes.FIELD(0, "ts", DataTypes.TIMESTAMP(9))))
      .column("v", DataTypes.ARRAY(DataTypes.FLOAT()))
      .option("bucket", "-1")
      .option("row-tracking.enabled", "true")
      .option("data-evolution.enabled", "true")
      .option("ivf-flat.metric", "l2")
    if (partitioned) {
      builder.partitionKeys("ts")
    }
    paimonCatalog.createTable(Identifier.create(dbName0, name), builder.build(), false)

    def row(id: Int, ts: Timestamp, x: Float): GenericRow =
      GenericRow.of(Int.box(id), ts, GenericRow.of(ts), new GenericArray(Array(x, 0.0f)))

    Seq(
      row(1, Timestamp.fromEpochMillis(123, 456789), 0.25f),
      row(2, Timestamp.fromEpochMillis(0), 0.5f),
      row(3, Timestamp.fromEpochMillis(123, 457000), 0.0f)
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

  /** Returns a typed SQL literal for the timestamp as Spark reads it. */
  private def timestampLiteral(table: String, id: Int): String = {
    val Array(probe) =
      spark.sql(s"SELECT CAST(ts AS STRING), typeof(ts) FROM $table WHERE id = $id").collect()
    // A typed literal stays a literal during analysis, where LATERAL predicates are converted.
    s"${probe.getString(1).toUpperCase(java.util.Locale.ROOT)} '${probe.getString(0)}'"
  }
}
