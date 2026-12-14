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

package org.apache.spark.sql.execution

import org.apache.paimon.options.Options

import org.apache.hadoop.conf.Configuration
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.execution.datasources.v2.parquet.ParquetScan
import org.apache.spark.sql.internal.SessionState
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.mockito.Mockito.{mock, when}
import org.scalatest.FunSuite

import java.net.URI

import scala.collection.JavaConverters._

class PaimonTableAsSelectHelperTest extends FunSuite {

  test("HDFS identity inherits the implicit authority only from an HDFS default") {
    def authority(path: String, default: String): String =
      PaimonTableAsSelectHelper.effectiveHdfsAuthority(new URI(path), Some(new URI(default)))

    assert(authority("hdfs:///w", "hdfs://NameNode:8020") == "namenode:8020")
    assert(authority("hdfs://explicit:8020/w", "hdfs://default:8020") == "explicit:8020")
    assert(authority("hdfs:///w", "file:///") == "")
    assert(authority("hdfs:///w", "hdfs://another:8020") != "namenode:8020")
  }

  test("S3 endpoint identity uses the effective protocol, bucket options and port") {
    def endpoint(options: (String, String)*): Option[String] =
      PaimonTableAsSelectHelper
        .effectiveS3Address(Options.fromMap(options.toMap.asJava), "bucket")
        .endpoint

    assert(
      endpoint("s3.endpoint" -> "MINIO:9000", "s3.connection.ssl.enabled" -> "false")
        .contains("http://minio:9000"))
    assert(endpoint("s3a.endpoint" -> "http://minio:9000/").contains("http://minio:9000"))
    assert(endpoint("fs.s3a.endpoint" -> "MINIO").contains("https://minio"))
    assert(endpoint("fs.s3a.endpoint" -> "https://minio:443/").contains("https://minio"))
    assert(endpoint("fs.s3a.endpoint" -> "").contains("aws"))
    assert(endpoint("s3.endpoint" -> "s3.amazonaws.com").contains("aws"))
    assert(endpoint("s3a.endpoint" -> "https://s3.amazonaws.com").contains("aws"))
    assert(endpoint("s3.endpoint.region" -> "us-west-2").contains("aws"))
    assert(endpoint("s3a.endpoint" -> "https://s3.us-west-2.amazonaws.com").contains("aws"))
    assert(endpoint("s3.endpoint.region" -> "cn-north-1").contains("aws-cn"))
    assert(endpoint("s3a.endpoint" -> "https://s3.cn-north-1.amazonaws.com.cn").contains("aws-cn"))
    assert(
      endpoint(
        "s3.endpoint" -> "http://minio:9000",
        "s3a.bucket.bucket.endpoint" -> "other:80",
        "fs.s3a.bucket.bucket.connection.ssl.enabled" -> "false").contains("http://other"))
  }
  test("Spark engine and Paimon catalog configurations identify the same S3 location") {
    val endpoint = "http://minio:9000"
    val sparkConf = new Configuration()
    sparkConf.set("fs.s3a.endpoint", endpoint)
    val paimonOptions = new Options()
    paimonOptions.set("s3.endpoint", endpoint)
    val expected = PaimonTableAsSelectHelper.effectiveS3Address(paimonOptions, "bucket")

    val engineOptions = Map("fs.s3a.endpoint" -> endpoint)
    val session = mock(classOf[SparkSession])
    val state = mock(classOf[SessionState])
    val table = mock(classOf[PartitionedParquetTable])
    when(table.sparkSession).thenReturn(session)
    when(table.options).thenReturn(new CaseInsensitiveStringMap(engineOptions.asJava))
    when(session.sessionState).thenReturn(state)
    when(state.newHadoopConfWithOptions(engineOptions)).thenReturn(sparkConf)

    val scan = mock(classOf[ParquetScan])
    when(scan.hadoopConf).thenReturn(sparkConf)
    assert(
      PaimonTableAsSelectHelper
        .effectiveS3Address(SparkFormatTable.tableHadoopConf(table), "bucket") == expected)
    assert(
      PaimonTableAsSelectHelper
        .effectiveS3Address(SparkFormatTable.scanHadoopConf(scan), "bucket") == expected)
  }

  test("S3 access point identity uses the ARN across bucket aliases") {
    def address(bucket: String, arn: String): PaimonTableAsSelectHelper.S3Address = {
      val options = new Options()
      options.set("s3.endpoint", "http://minio:9000")
      options.set(s"s3.bucket.$bucket.accesspoint.arn", arn)
      PaimonTableAsSelectHelper.effectiveS3Address(options, bucket)
    }

    val arn = "arn:aws:s3:us-west-2:123456789012:accesspoint/example"
    assert(address("alias-a", arn) == address("alias-b", arn))
    assert(address("alias-a", arn) != address("alias-a", arn + "-other"))
  }

}
