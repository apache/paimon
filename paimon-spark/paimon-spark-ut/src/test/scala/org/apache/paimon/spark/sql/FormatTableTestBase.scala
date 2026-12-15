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

import org.apache.paimon.catalog.{CatalogContext, DelegateCatalog, Identifier}
import org.apache.paimon.fs.Path
import org.apache.paimon.hive.HiveCatalog
import org.apache.paimon.options.Options
import org.apache.paimon.spark.{PaimonFormatTableScan, PaimonHiveTestBase, PaimonInputPartition}
import org.apache.paimon.spark.PaimonHiveTestBase.hiveUri
import org.apache.paimon.spark.format.PaimonFormatTable
import org.apache.paimon.table.FormatTable
import org.apache.paimon.table.source.Split
import org.apache.paimon.types.DataTypes
import org.apache.paimon.utils.{CompressUtils, PartitionPathUtils}

import org.apache.hadoop.io.compress.ZStandardCodec
import org.apache.spark.sql.{AnalysisException, PaimonUtils, Row}
import org.apache.spark.sql.catalyst.analysis.NoSuchPartitionException
import org.apache.spark.sql.catalyst.plans.logical.AppendData
import org.apache.spark.sql.connector.catalog.{Identifier => SparkIdentifier, TableCatalog}
import org.apache.spark.sql.connector.read.InputPartition
import org.apache.spark.sql.connector.write.LogicalWriteInfo
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanHelper
import org.apache.spark.sql.execution.datasources.InsertIntoHadoopFsRelationCommand
import org.apache.spark.sql.execution.datasources.v2.{BatchScanExec, DataSourceV2Relation, FileTable}
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.types.{LongType, StringType, StructField, StructType}
import org.apache.spark.sql.util.CaseInsensitiveStringMap

import java.util.{Collections, Locale}

abstract class FormatTableTestBase extends PaimonHiveTestBase with AdaptiveSparkPlanHelper {

  import testImplicits._

  override protected def beforeEach(): Unit = {
    sql(s"USE $paimonHiveCatalogName")
    sql(s"USE $hiveDbName")
  }

  test("Format table: LEGACY casts strings without changing the SQL or schema") {
    for (ansiEnabled <- Seq("true", "false")) {
      withSparkSQLConf(
        "spark.sql.storeAssignmentPolicy" -> "LEGACY",
        "spark.sql.ansi.enabled" -> ansiEnabled,
        "spark.paimon.format-table.implementation" -> "paimon") {
        withTable("t") {
          sql("CREATE TABLE t (group_id BIGINT, label STRING) USING parquet")
          val schema = spark.table("t").schema
          sql("INSERT INTO t SELECT '123', 'valid'")
          sql(
            "INSERT INTO t VALUES ('-456', 'negative'), ('bad', 'invalid'), " +
              "('9223372036854775808', 'overflow'), (NULL, 'null')")
          checkAnswer(
            sql("SELECT * FROM t"),
            Seq(
              Row(123L, "valid"),
              Row(-456L, "negative"),
              Row(null, "invalid"),
              Row(null, "overflow"),
              Row(null, "null")))
          assert(spark.table("t").schema == schema)
          assert(spark.conf.get("spark.sql.ansi.enabled") == ansiEnabled)
        }
      }
    }
  }

  test("Format table: LEGACY aligns by name without filling missing columns or evolving schema") {
    withSparkSQLConf(
      "spark.sql.storeAssignmentPolicy" -> "LEGACY",
      "spark.paimon.format-table.implementation" -> "paimon",
      "spark.paimon.write.merge-schema" -> "true") {
      withTable("t") {
        sql("CREATE TABLE t (group_id BIGINT, label STRING) USING parquet")
        val schema = spark.table("t").schema
        val source = Seq(("first", "123")).toDF("label", "group_id")
        source.writeTo("t").append()
        // Reusing the source for a different table must not reuse that table's alignment.
        withTable("other") {
          sql("CREATE TABLE other (group_id STRING, label STRING) USING parquet")
          source.writeTo("other").append()
          checkAnswer(sql("SELECT * FROM other"), Row("123", "first"))
        }
        intercept[AnalysisException] {
          source.drop("label").writeTo("t").append()
        }
        intercept[AnalysisException] {
          Seq(("123", "first", "extra"))
            .toDF("group_id", "label", "extra")
            .writeTo("t")
            .append()
        }
        intercept[AnalysisException] {
          Seq(("123", "first")).toDF("wrong_name", "label").writeTo("t").append()
        }
        intercept[AnalysisException] {
          sql("INSERT INTO t SELECT '123'")
        }
        intercept[AnalysisException] {
          sql("INSERT INTO t SELECT '123', 'first', 'extra'")
        }
        assert(spark.table("t").schema == schema)
        checkAnswer(sql("SELECT * FROM t"), Row(123L, "first"))
      }
    }
  }

  test("Format table: LEGACY keeps fixed nested schemas and Spark's field matching rules") {
    withSparkSQLConf(
      "spark.sql.storeAssignmentPolicy" -> "LEGACY",
      "spark.paimon.format-table.implementation" -> "paimon") {
      withTable("t") {
        sql(
          "CREATE TABLE t (s STRUCT<id: BIGINT>, a ARRAY<BIGINT>, m MAP<STRING, BIGINT>) " +
            "USING parquet")
        sql("INSERT INTO t SELECT named_struct('id', '123'), array('4', '5'), map('key', '6')")
        checkAnswer(sql("SELECT * FROM t"), Row(Row(123L), Seq(4L, 5L), Map("key" -> 6L)))
        intercept[AnalysisException] {
          sql(
            "INSERT INTO t SELECT named_struct('id', '1', 'extra', '2'), " +
              "array('4'), map('key', '6')")
        }
        val renamedField =
          sql("SELECT named_struct('other', '1') AS s, array('4') AS a, map('key', '6') AS m")
        if (gteqSpark3_3) {
          intercept[AnalysisException] {
            renamedField.writeTo("t").append()
          }
        } else {
          // Spark 3.2's resolver aligns nested structs positionally, even for a by-name write.
          // Preserve its matching semantics while retaining the target's field names and types.
          renamedField.writeTo("t").append()
          checkAnswer(
            sql("SELECT * FROM t"),
            Seq(
              Row(Row(123L), Seq(4L, 5L), Map("key" -> 6L)),
              Row(Row(1L), Seq(4L), Map("key" -> 6L))))
        }
      }
    }
  }

  test("Format table: LEGACY casts append and static or dynamic partition overwrites") {
    withSparkSQLConf(
      "spark.sql.storeAssignmentPolicy" -> "LEGACY",
      "spark.paimon.format-table.implementation" -> "paimon") {
      withTable("t") {
        sql("CREATE TABLE t (group_id BIGINT, pt INT) USING parquet PARTITIONED BY (pt)")
        sql("INSERT INTO t VALUES ('1', '1'), ('2', '2')")
        sql("INSERT OVERWRITE t PARTITION (pt=1) SELECT '3'")
        checkAnswer(sql("SELECT * FROM t"), Seq(Row(3L, 1), Row(2L, 2)))
        withSparkSQLConf("spark.sql.sources.partitionOverwriteMode" -> "dynamic") {
          sql("INSERT OVERWRITE t PARTITION (pt) SELECT '4', '2'")
        }
        checkAnswer(sql("SELECT * FROM t"), Seq(Row(3L, 1), Row(4L, 2)))
      }
      withTable("t") {
        sql("CREATE TABLE t (group_id BIGINT) USING parquet")
        sql("INSERT INTO t SELECT '1'")
        sql("INSERT OVERWRITE t SELECT '2'")
        checkAnswer(sql("SELECT * FROM t"), Row(2L))
      }
    }
  }

  test("Format table: ANSI and STRICT retain their assignment rules for both implementations") {
    for (implementation <- Seq("paimon", "engine"); policy <- Seq("ANSI", "STRICT")) {
      withSparkSQLConf(
        "spark.paimon.format-table.implementation" -> implementation,
        "spark.sql.storeAssignmentPolicy" -> policy,
        "spark.sql.ansi.enabled" -> "false") {
        withTable("t") {
          sql("CREATE TABLE t (group_id BIGINT) USING parquet")
          intercept[AnalysisException] {
            sql("INSERT INTO t SELECT '123'")
          }
          sql("INSERT INTO t SELECT 123")
          checkAnswer(sql("SELECT * FROM t"), Row(123L))
        }
        if (policy == "STRICT") {
          withTable("t") {
            sql("CREATE TABLE t (group_id INT) USING parquet")
            intercept[AnalysisException] {
              sql("INSERT INTO t SELECT 123L")
            }
          }
        } else {
          withTable("t") {
            sql("CREATE TABLE t (group_id INT) USING parquet")
            val error = intercept[Exception] {
              sql("INSERT INTO t SELECT 2147483648L")
            }
            assert(
              Iterator
                .iterate[Throwable](error)(_.getCause)
                .takeWhile(_ != null)
                .exists(
                  e =>
                    Option(e.getMessage).exists(_.toLowerCase(Locale.ROOT).contains("overflow"))))
          }
        }
      }
    }
  }

  private def formatTable(name: String): FormatTable =
    paimonCatalog.getTable(Identifier.create(hiveDbName, name)).asInstanceOf[FormatTable]

  private def dataFiles(name: String): Seq[String] = {
    val table = formatTable(name)
    table
      .fileIO()
      .listStatus(new Path(table.location()))
      .map(_.getPath.getName)
      .filterNot(n => n.startsWith("_") || n.startsWith("."))
      .toSeq
  }

  test("Format table: engine writes with the format options of the table") {
    withSparkSQLConf("spark.paimon.format-table.implementation" -> "engine") {
      withTable("t") {
        sql("CREATE TABLE t (v STRING) USING text TBLPROPERTIES ('file.compression' = 'gzip')")
        sql("INSERT INTO t VALUES ('a')")
        checkAnswer(sql("SELECT * FROM t"), Row("a"))
        val files = dataFiles("t")
        assert(files.nonEmpty && files.forall(_.endsWith(".txt.gz")), files)
      }

      withTable("t") {
        sql("""
              |CREATE TABLE t (id INT, data STRING) USING csv
              |TBLPROPERTIES ('csv.field-delimiter' = ';', 'file.compression' = 'gzip')
              |""".stripMargin)
        sql("INSERT INTO t VALUES (1, 'x,y')")
        checkAnswer(sql("SELECT * FROM t"), Row(1, "x,y"))
        val files = dataFiles("t")
        assert(files.nonEmpty && files.forall(_.endsWith(".csv.gz")), files)
      }

      // zstd is no short codec name in Spark, which resolves the codec of a CSV or TEXT table
      // whenever it reads or writes one
      for (
        (format, file, content, row) <- Seq(
          ("csv", "part-00000-0-c000.csv", "1,a", Row(1, "a")),
          ("text", "part-00000-0-c000.txt", "1", Row("1")))
      ) {
        withTable("t") {
          val columns = if (format == "csv") "id INT, data STRING" else "v STRING"
          sql(
            s"CREATE TABLE t ($columns) USING $format TBLPROPERTIES ('file.compression' = 'zstd')")
          val table = formatTable("t")
          table.fileIO().writeFile(new Path(table.location(), file), content, false)
          checkAnswer(sql("SELECT * FROM t"), row)
        }
      }
    }
  }

  test("Format table: engine round trips zstd-compressed CSV and TEXT") {
    assume(ZStandardCodec.isNativeCodeLoaded(), "Hadoop native zstd codec is not available")
    withSparkSQLConf("spark.paimon.format-table.implementation" -> "engine") {
      for (
        (format, columns, values, row) <- Seq(
          ("csv", "id INT, data STRING", "1, 'a'", Row(1, "a")),
          ("text", "v STRING", "'a'", Row("a")))
      ) {
        withTable("t") {
          sql(
            s"CREATE TABLE t ($columns) USING $format TBLPROPERTIES ('file.compression' = 'zstd')")
          sql(s"INSERT INTO t VALUES ($values)")
          val extension = if (format == "csv") ".csv.zst" else ".txt.zst"
          val files = dataFiles("t")
          assert(files.nonEmpty && files.forall(_.endsWith(extension)), files)
          checkAnswer(sql("SELECT * FROM t"), row)
        }
      }
    }
  }

  test("Format table: engine writes a table with a streaming sink log with its format options") {
    withSparkSQLConf("spark.paimon.format-table.implementation" -> "engine") {
      withTable("t") {
        sql("CREATE TABLE t (v STRING) USING text TBLPROPERTIES ('file.compression' = 'gzip')")
        // with this directory the table's file index is the metadata log index of the shim
        val table = formatTable("t")
        assert(table.fileIO().mkdirs(new Path(table.location(), "_spark_metadata")))
        sql("INSERT INTO t VALUES ('a')")
        val files = dataFiles("t")
        assert(files.nonEmpty && files.forall(_.endsWith(".txt.gz")), files)
        // the empty log lists no files, so an empty read shows the metadata log index was used
        checkAnswer(sql("SELECT * FROM t"), Seq.empty)
      }
    }
  }

  test("Format table: engine INSERT options override the format options of the table") {
    // INSERT ... WITH (options) comes with Spark 4.0
    assume(gteqSpark4_0)
    withSparkSQLConf("spark.paimon.format-table.implementation" -> "engine") {
      withTable("t") {
        sql("""
              |CREATE TABLE t (id INT, data STRING) USING csv
              |TBLPROPERTIES ('csv.field-delimiter' = ';', 'file.compression' = 'gzip')
              |""".stripMargin)
        sql("INSERT INTO t WITH ('compression' = 'none') VALUES (1, 'x,y')")
        // the delimiter of the table still applies
        checkAnswer(sql("SELECT * FROM t"), Row(1, "x,y"))
        val files = dataFiles("t")
        assert(files.nonEmpty && files.forall(_.endsWith(".csv")), files)
      }

      // the table spells lineSep in camel case, and the statement's key still replaces it
      withTable("t") {
        sql("CREATE TABLE t (v STRING) USING text TBLPROPERTIES ('file.compression' = 'gzip')")
        val insert = sql("INSERT INTO t WITH ('lineSep' = '|', 'codec' = 'none') VALUES ('a')")
        val options = insert.queryExecution.analyzed
          .collectFirst { case command: InsertIntoHadoopFsRelationCommand => command.options }
          .getOrElse(fail("INSERT is not a V1 write"))
        assert(options.filter(_._1.equalsIgnoreCase("lineSep")).values.toSeq == Seq("|"), options)
        // TEXT only looks at the compression key.
        val files = dataFiles("t")
        assert(files.nonEmpty && files.forall(_.endsWith(".txt.gz")), files)
      }
    }
  }

  test("Format table: engine CSV INSERT options override table option aliases") {
    assume(gteqSpark4_0)
    withSparkSQLConf("spark.paimon.format-table.implementation" -> "engine") {
      withTable("t") {
        sql("""
              |CREATE TABLE t (id INT, data STRING) USING csv
              |TBLPROPERTIES (
              |  'csv.field-delimiter' = ';', 'file.compression' = 'gzip', 'encoding' = 'UTF-8')
              |""".stripMargin)
        val value = "\u00e9,x"
        sql(s"""INSERT INTO t
               |WITH ('CoDeC' = 'none', 'DeLiMiTeR' = '|', 'ChArSeT' = 'ISO-8859-1')
               |VALUES (1, '$value')""".stripMargin)
        val files = dataFiles("t")
        assert(files.nonEmpty && files.forall(_.endsWith(".csv")), files)
        val written = spark.read
          .schema("id INT, data STRING")
          .option("sep", "|")
          .option("encoding", "ISO-8859-1")
          .csv(formatTable("t").location())
        checkAnswer(written, Row(1, value))
      }
    }
  }

  test("Format table: engine retains Spark's V1 write path and LEGACY casts") {
    withSparkSQLConf(
      "spark.paimon.format-table.implementation" -> "engine",
      "spark.sql.storeAssignmentPolicy" -> "LEGACY") {
      withTable("t") {
        sql("CREATE TABLE t (group_id BIGINT) USING parquet")
        val table = spark.sessionState.catalogManager.currentCatalog
          .asInstanceOf[TableCatalog]
          .loadTable(SparkIdentifier.of(Array(hiveDbName), "t"))
        assert(table.isInstanceOf[FileTable], table.getClass.getName)
        assert(table.schema().fields.head.dataType == LongType)
        val result = sql("INSERT INTO t SELECT '123'")
        assert(result.queryExecution.analyzed.collect {
          case command: InsertIntoHadoopFsRelationCommand => command
        }.nonEmpty)
        sql("INSERT INTO t SELECT 'bad'")
        checkAnswer(sql("SELECT * FROM t"), Seq(Row(123L), Row(null)))
      }
    }
  }

  test("Format table: LEGACY casts preserve NOT NULL enforcement and analyzer convergence") {
    withSparkSQLConf(
      "spark.sql.storeAssignmentPolicy" -> "LEGACY",
      "spark.sql.ansi.enabled" -> "true") {
      withTempDir {
        dir =>
          // Build the relation directly so the Hive metastore cannot erase field nullability.
          val options = new Options
          options.setString("path", dir.toURI.toString)
          options.setString("file.format", "parquet")
          val table = FormatTable
            .builder()
            .fileIO(fileIO)
            .identifier(Identifier.create(hiveDbName, "not_null_format"))
            .rowType(DataTypes.ROW(DataTypes.FIELD(0, "group_id", DataTypes.BIGINT().notNull())))
            .partitionKeys(Collections.emptyList[String]())
            .location(dir.toURI.toString)
            .format(FormatTable.Format.PARQUET)
            .options(options.toMap)
            .catalogContext(CatalogContext.create(new Options))
            .build()
          val relation = DataSourceV2Relation.create(PaimonFormatTable(table), None, None)

          def insert(value: String): Unit = {
            val query = Seq(value).toDF("group_id").queryExecution.analyzed
            PaimonUtils.createDataset(spark, AppendData.byPosition(relation, query)).collect()
          }

          insert("123")
          checkAnswer(PaimonUtils.createDataset(spark, relation), Row(123L))
          val error = intercept[Exception] {
            insert("bad")
          }
          assert(
            Iterator
              .iterate[Throwable](error)(_.getCause)
              .takeWhile(_ != null)
              .exists(
                e => Option(e.getMessage).exists(_.contains("Cannot write null to non-null"))))
      }
    }
  }

  test("Format table: write builder rejects a schema that bypassed output resolution") {
    withTable("t") {
      sql("CREATE TABLE t (group_id BIGINT) USING parquet")
      val table =
        paimonCatalog.getTable(Identifier.create(hiveDbName, "t")).asInstanceOf[FormatTable]
      val sparkTable = PaimonFormatTable(table)
      for (
        inputSchema <- Seq(
          StructType(Seq(StructField("group_id", StringType))),
          StructType(Seq(StructField("wrong_name", LongType))),
          StructType(Nil))
      ) {
        val error = intercept[IllegalArgumentException] {
          sparkTable.newWriteBuilder(new LogicalWriteInfo {
            override def queryId(): String = "unresolved-format-write"
            override def schema(): StructType = inputSchema
            override def options(): CaseInsensitiveStringMap =
              new CaseInsensitiveStringMap(Collections.emptyMap[String, String]())
          })
        }
        assert(error.getMessage.contains("Format table writes must match the table schema"))
      }
    }
  }

  test("Format table: csv with field-delimiter") {
    withTable("t") {
      sql(s"CREATE TABLE t (f0 INT, f1 INT) USING CSV OPTIONS ('csv.field-delimiter' ';')")
      val table =
        paimonCatalog.getTable(Identifier.create(hiveDbName, "t")).asInstanceOf[FormatTable]
      val csvFile =
        new Path(table.location(), "part-00000-0a28422e-68ba-4713-8870-2fde2d36ed06-c000.csv")
      table.fileIO().writeFile(csvFile, "1;2\n3;4", false)
      checkAnswer(sql("SELECT * FROM t"), Seq(Row(1, 2), Row(3, 4)))
    }
  }

  test("Format table: check partition sync") {
    val tableName = "t"
    withTable(tableName) {
      val hiveCatalog =
        paimonCatalog.asInstanceOf[DelegateCatalog].wrapped().asInstanceOf[HiveCatalog]
      sql(s"CREATE TABLE $tableName (f0 INT) USING CSV PARTITIONED BY (`ds` bigint)")
      sql(s"INSERT INTO $tableName VALUES (1, 2023)")
      var ds = 2023L
      checkAnswer(sql(s"SELECT * FROM $tableName"), Seq(Row(1, ds)))
      var partitions = hiveCatalog.listPartitionsFromHms(Identifier.create(hiveDbName, tableName))
      assert(partitions.size == 0)
      sql(s"DROP TABLE $tableName")
      sql(
        s"CREATE TABLE $tableName (f0 INT) USING CSV PARTITIONED BY (`ds` bigint, `hh` int) TBLPROPERTIES ('format-table.commit-hive-sync-url'='$hiveUri')")
      ds = 2024L
      val hh = 10
      sql(s"INSERT OVERWRITE $tableName PARTITION(ds=$ds, hh) VALUES (1, $hh)")
      checkAnswer(sql(s"SELECT * FROM $tableName"), Seq(Row(1, ds, hh)))
      partitions = hiveCatalog.listPartitionsFromHms(Identifier.create(hiveDbName, tableName))
      assert(partitions.get(0).getValues.get(0).equals(ds.toString))
      assert(partitions.get(0).getSd.getLocation.split("/").last.equals(s"hh=$hh"))
      sql(s"DROP TABLE $tableName")
      sql(s"CREATE TABLE $tableName (f0 INT) USING CSV PARTITIONED BY (`ds` bigint) " +
        s"TBLPROPERTIES ('format-table.commit-hive-sync-url'='$hiveUri', 'format-table.partition-path-only-value'='true')")
      ds = 2025L
      sql(s"INSERT INTO $tableName VALUES (1, $ds)")
      partitions = hiveCatalog.listPartitionsFromHms(Identifier.create(hiveDbName, tableName))
      assert(partitions.get(0).getSd.getLocation.split("/").last.equals(ds.toString))
    }
  }

  test("Format table: write partitioned table") {
    for (
      (format, compression) <- Seq(
        ("csv", "gzip"),
        ("orc", "zlib"),
        ("parquet", "zstd"),
        ("json", "none"))
    ) {
      withTable("t") {
        sql(
          s"CREATE TABLE t (id INT, p1 INT, p2 INT) USING $format PARTITIONED BY (p1, p2) TBLPROPERTIES ('file.compression'='$compression')")
        sql("INSERT INTO t VALUES (1, 2, 3)")

        // check show create table
        assert(
          sql("SHOW CREATE TABLE t").collectAsList().toString.contains("PARTITIONED BY (p1, p2)"))

        // check partition in file system
        val table =
          paimonCatalog.getTable(Identifier.create(hiveDbName, "t")).asInstanceOf[FormatTable]
        val dirs = table.fileIO().listStatus(new Path(table.location())).map(_.getPath.getName)
        assert(dirs.count(_.startsWith("p1=")) == 1)

        // check select
        checkAnswer(sql("SELECT * FROM t"), Row(1, 2, 3))
        checkAnswer(sql("SELECT id FROM t"), Row(1))
        checkAnswer(sql("SELECT p1 FROM t"), Row(2))
        checkAnswer(sql("SELECT p2 FROM t"), Row(3))
      }
    }
  }

  test("Format table: show partitions") {
    for (
      (format, compression) <- Seq(
        ("csv", "gzip"),
        ("orc", "zlib"),
        ("parquet", "zstd"),
        ("json", "none"))
    ) {
      withTable("t") {
        sql(
          s"CREATE TABLE t (id INT, p1 INT, p2 STRING) USING $format PARTITIONED BY (p1, p2) TBLPROPERTIES ('file.compression'='$compression')")
        sql("INSERT INTO t VALUES (1, 1, '1')")
        sql("INSERT INTO t VALUES (2, 1, '1')")
        sql("INSERT INTO t VALUES (3, 2, '1')")
        sql("INSERT INTO t VALUES (3, 2, '2')")

        checkAnswer(
          spark.sql("SHOW PARTITIONS T"),
          Seq(Row("p1=1/p2=1"), Row("p1=2/p2=1"), Row("p1=2/p2=2")))

        checkAnswer(spark.sql("SHOW PARTITIONS T PARTITION (p1=1)"), Seq(Row("p1=1/p2=1")))

        checkAnswer(spark.sql("SHOW PARTITIONS T PARTITION (p1=2, p2='2')"), Seq(Row("p1=2/p2=2")))
      }
    }
  }

  test("Format table: truncate table") {
    withTable("t") {
      sql("CREATE TABLE t (id INT, p1 INT, p2 STRING) USING csv PARTITIONED BY (p1, p2)")
      sql("INSERT INTO t VALUES (1, 1, '1'), (2, 2, '1'), (3, 2, '2')")

      sql("TRUNCATE TABLE t")

      checkAnswer(sql("SELECT * FROM t"), Seq.empty)
      // Emptying a table does not redefine which partitions it has (SPARK-34418). Here they are
      // the directories, and those stay.
      checkAnswer(
        sql("SHOW PARTITIONS t"),
        Seq(Row("p1=1/p2=1"), Row("p1=2/p2=1"), Row("p1=2/p2=2")))
    }
  }

  test("Format table: truncate partition") {
    withTable("t") {
      sql("CREATE TABLE t (id INT, p1 INT, p2 STRING) USING csv PARTITIONED BY (p1, p2)")
      sql("INSERT INTO t VALUES (1, 1, '1'), (2, 2, '1'), (3, 2, '2')")

      sql("TRUNCATE TABLE t PARTITION (p1 = 2, p2 = '2')")
      checkAnswer(sql("SELECT * FROM t"), Seq(Row(1, 1, "1"), Row(2, 2, "1")))

      // A partial spec truncates the partitions it covers.
      sql("TRUNCATE TABLE t PARTITION (p1 = 2)")
      checkAnswer(sql("SELECT * FROM t"), Seq(Row(1, 1, "1")))

      checkAnswer(
        sql("SHOW PARTITIONS t"),
        Seq(Row("p1=1/p2=1"), Row("p1=2/p2=1"), Row("p1=2/p2=2")))
    }
  }

  test("Format table: truncate a partition the table does not have") {
    withTable("t") {
      sql("CREATE TABLE t (id INT, p1 INT, p2 STRING) USING csv PARTITIONED BY (p1, p2)")
      sql("INSERT INTO t VALUES (1, 1, '1')")

      // A complete spec matching nothing is an error, as for any other Spark table; a partial one
      // matching nothing does nothing.
      intercept[NoSuchPartitionException] {
        sql("TRUNCATE TABLE t PARTITION (p1 = 9, p2 = '9')")
      }
      sql("TRUNCATE TABLE t PARTITION (p1 = 9)")

      checkAnswer(sql("SELECT * FROM t"), Seq(Row(1, 1, "1")))
    }
  }

  test("Format table: CTAS with partitioned table") {
    withTable("t1", "t2") {
      sql("CREATE TABLE t1 (id INT, p1 INT, p2 INT) USING csv")
      sql("INSERT INTO t1 VALUES (1, 2, 3), (2, 2, 4), (3, 5, 6)")

      sql("""
            |CREATE TABLE t2
            |USING parquet
            |PARTITIONED BY (p1, p2)
            |AS SELECT * FROM t1
            |""".stripMargin)

      checkAnswer(
        sql("SELECT * FROM t2 ORDER BY id"),
        Seq(Row(1, 2, 3), Row(2, 2, 4), Row(3, 5, 6)))
      checkAnswer(
        sql("SHOW PARTITIONS t2"),
        Seq(Row("p1=2/p2=3"), Row("p1=2/p2=4"), Row("p1=5/p2=6")))

      val filtered = sql("SELECT * FROM t2 WHERE p1 = 2 AND p2 = 4")
      checkAnswer(filtered, Seq(Row(2, 2, 4)))
      assert(collectFilteredInputSplits(filtered.queryExecution.executedPlan, "t2").size == 1)
    }
  }

  test("Format table: CTAS with partitioned engine table") {
    def checkRejected(tableProperties: String): Unit = {
      withTable("t1", "t2") {
        sql("CREATE TABLE t1 (id INT, p1 INT, p2 INT) USING csv")
        sql("INSERT INTO t1 VALUES (1, 2, 3)")

        val exception = intercept[UnsupportedOperationException] {
          sql(s"""
                 |CREATE TABLE t2
                 |USING parquet
                 |PARTITIONED BY (p1, p2)
                 |$tableProperties
                 |AS SELECT * FROM t1
                 |""".stripMargin)
        }
        assert(exception.getMessage.contains("partitioned engine format table"))
        assert(!spark.catalog.tableExists("t2"))
      }
    }

    checkRejected("TBLPROPERTIES ('format-table.implementation'='engine')")
    withSparkSQLConf("spark.paimon.format-table.implementation" -> "engine") {
      checkRejected("")
      checkRejected("TBLPROPERTIES ('format-table.implementation'='paimon')")
    }
  }

  test("Format table: DataFrame writes to a partitioned engine table are rejected") {
    withSparkSQLConf("spark.paimon.format-table.implementation" -> "engine") {
      withTable("t") {
        sql("CREATE TABLE t (a INT, b STRING, pt STRING) USING csv PARTITIONED BY (pt)")
        sql("INSERT INTO t VALUES (1, 'old1', 'p1')")

        // Spark's V2 file write does not write partition directories, so these rows would land
        // in the table root, where the partitioned file index never reads them.
        val source = Seq((5, "x5", "p1")).toDF("a", "b", "pt")
        val writes: Seq[() => Unit] = Seq(
          () => source.writeTo("t").append(),
          () => source.writeTo("t").overwrite(col("pt") === "p1"),
          () => source.write.insertInto("t"),
          () => source.write.mode("overwrite").insertInto("t")
        )
        writes.foreach {
          write =>
            val e = intercept[UnsupportedOperationException](write())
            assert(e.getMessage.contains("partitioned engine format table"))
        }
        checkAnswer(sql("SELECT * FROM t"), Row(1, "old1", "p1"))

        // SQL INSERT is rewritten to Spark's V1 write and is unaffected.
        sql("INSERT INTO t VALUES (5, 'x5', 'p1')")
        checkAnswer(sql("SELECT * FROM t"), Seq(Row(1, "old1", "p1"), Row(5, "x5", "p1")))

        // RTAS writes the same way, so it is rejected before the old table is dropped.
        val replaces: Seq[() => Unit] = Seq(
          () =>
            sql(
              "CREATE OR REPLACE TABLE t USING csv PARTITIONED BY (pt) " +
                "AS SELECT 6 AS a, 'x6' AS b, 'p1' AS pt"),
          () => source.write.format("csv").partitionBy("pt").mode("overwrite").saveAsTable("t")
        )
        replaces.foreach {
          replace =>
            val e = intercept[UnsupportedOperationException](replace())
            assert(e.getMessage.contains("partitioned engine format table"))
        }
        checkAnswer(sql("SELECT * FROM t"), Seq(Row(1, "old1", "p1"), Row(5, "x5", "p1")))
      }
      // Spark 3.2 and 3.3 have no SupportsOverwriteV2, so these V2 writes fail there
      if (gteqSpark3_4) {
        withTable("t") {
          sql("CREATE TABLE t (a INT, b STRING) USING csv")
          Seq((5, "x5")).toDF("a", "b").writeTo("t").append()
          checkAnswer(sql("SELECT * FROM t"), Row(5, "x5"))
          sql("CREATE OR REPLACE TABLE t USING csv AS SELECT 6 AS a, 'x6' AS b")
          checkAnswer(sql("SELECT * FROM t"), Row(6, "x6"))
        }
      }
    }
  }

  test("Format table: create or replace as select supports table type change") {
    assume(gteqSpark3_4)
    withTable("t") {
      sql("""
            |CREATE TABLE t (id BIGINT, data STRING)
            |USING paimon
            |TBLPROPERTIES ('primary-key' = 'id', 'bucket' = '2')
            |""".stripMargin)
      sql("INSERT INTO t VALUES (1, 'old')")
      Seq((2L, "new")).toDF("id", "data").createOrReplaceTempView("source")

      sql("""
            |CREATE OR REPLACE TABLE t
            |USING csv
            |AS SELECT * FROM source
            |""".stripMargin)

      assert(paimonCatalog.getTable(Identifier.create(hiveDbName, "t")).isInstanceOf[FormatTable])
      checkAnswer(sql("SELECT * FROM t"), Seq(Row(2L, "new")))
    }
  }

  test("Format table: replace table supports table type change") {
    assume(gteqSpark3_4)
    withTable("t") {
      sql("""
            |CREATE TABLE t (id BIGINT, data STRING)
            |USING paimon
            |TBLPROPERTIES ('primary-key' = 'id', 'bucket' = '2')
            |""".stripMargin)
      sql("INSERT INTO t VALUES (1, 'old')")

      sql("""
            |REPLACE TABLE t (id BIGINT, data STRING)
            |USING csv
            |""".stripMargin)

      assert(paimonCatalog.getTable(Identifier.create(hiveDbName, "t")).isInstanceOf[FormatTable])
      checkAnswer(sql("SELECT * FROM t"), Seq.empty[Row])
    }
  }

  test("Format table: read compressed files") {
    for (format <- Seq("csv", "json")) {
      withTable("compress_t") {
        sql(s"CREATE TABLE compress_t (a INT, b INT, c INT) USING $format")
        sql("INSERT INTO compress_t VALUES (1, 2, 3)")
        val table =
          paimonCatalog
            .getTable(Identifier.create(hiveDbName, "compress_t"))
            .asInstanceOf[FormatTable]
        val fileIO = table.fileIO()
        val file = fileIO
          .listStatus(new Path(table.location()))
          // The same rule the reader applies: a writer's staging directory stays behind, and it
          // is not a data file.
          .filter(file => !PartitionPathUtils.isHiddenName(file.getPath.getName))
          .head
          .getPath
          .toUri
          .getPath
        CompressUtils.gzipCompressFile(file, file + ".gz")
        fileIO.deleteQuietly(new Path(file))
        checkAnswer(sql("SELECT * FROM compress_t"), Row(1, 2, 3))
      }
    }
  }

  test("Format table: field delimiter in HMS") {
    withTable("t1") {
      sql("CREATE TABLE t1 (id INT, p1 INT, p2 INT) USING csv OPTIONS ('csv.field-delimiter' ';')")
      val row = sql("SHOW CREATE TABLE t1").collect()(0)
      assert(row.toString().contains("'csv.field-delimiter' = ';'"))
    }
  }

  test("Format table: broadcast join for small table") {
    withTable("t") {
      sql("CREATE TABLE t1 (f0 INT, f1 INT) USING CSV")
      sql("CREATE TABLE t2 (f0 INT, f2 INT) USING CSV")
      sql("INSERT INTO t1 VALUES (1, 1)")
      sql("INSERT INTO t2 VALUES (1, 1)")
      val df = sql("SELECT t1.f0, t1.f1, t2.f2 FROM t1, t2 WHERE t1.f0 = t2.f0")
      assert(df.queryExecution.executedPlan.toString().contains("BroadcastExchange"))
    }
  }

  test("Format table: csv with empty quote-character should fail") {
    withTable("t") {
      withSparkSQLConf("spark.paimon.format-table.implementation" -> "paimon") {
        val error = intercept[IllegalArgumentException] {
          sql("CREATE TABLE t (f0 INT, f1 STRING) USING CSV OPTIONS ('csv.quote-character' '')")
        }
        assert(error.getMessage.contains("csv.quote-character must not be empty"))
      }
    }
  }

  test("Format table: format table and spark table props recognize") {
    val paimonFormatTblProps =
      """
        |'csv.field-delimiter'=';',
        |'csv.line-delimiter'='?',
        |'csv.quote-character'='%',
        |'csv.include-header'='true',
        |'csv.null-literal'='null',
        |'csv.mode'='permissive',
        |'format-table.file.compression'='gzip'
        |""".stripMargin

    val sparkTblProps =
      """
        |'sep'=';',
        |'lineSep'='?',
        |'quote'='%',
        |'header'='true',
        |'nullvalue'='null',
        |'mode'='permissive',
        |'compression'='gzip'
        |""".stripMargin

    val defaultProps = "'k'='v'"

    for (tblProps <- Seq(paimonFormatTblProps, sparkTblProps, defaultProps)) {
      withTable("t") {
        sql(s"CREATE TABLE t (id INT, v STRING) USING CSV TBLPROPERTIES ($tblProps)")
        sql("INSERT INTO t SELECT /*+ REPARTITION(1) */ id, id + 1 FROM range(2)")
        sql("INSERT INTO t VALUES (2, null)")

        for (impl <- Seq("engine", "paimon")) {
          withSparkSQLConf("spark.paimon.format-table.implementation" -> impl) {
            checkAnswer(
              sql("SELECT * FROM t ORDER BY id"),
              Seq(Row(0, "1"), Row(1, "2"), Row(2, null))
            )
          }
        }
      }
    }
  }

  test("Paimon format table: text format") {
    withTable("t") {
      sql(s"""
             |CREATE TABLE t (v STRING) USING text
             |TBLPROPERTIES ('text.line-delimiter'='?')
             |""".stripMargin)
      sql("INSERT INTO t VALUES ('aaaa'), ('bbbb'), ('cccc'), (null), ('dddd')")

      for (impl <- Seq("paimon", "engine")) {
        withSparkSQLConf("spark.paimon.format-table.implementation" -> impl) {
          checkAnswer(sql("SELECT COUNT(*) FROM t"), Row(5))
          // Follow spark, write null as empty string and read as empty string too.
          checkAnswer(
            sql("SELECT * FROM t ORDER BY v"),
            Seq(Row(""), Row("aaaa"), Row("bbbb"), Row("cccc"), Row("dddd"))
          )
        }
      }
    }
  }

  test("Paimon format table: write text format with value with line-delimiter") {
    withTable("t") {
      sql(s"""
             |CREATE TABLE t (v STRING) USING text
             |TBLPROPERTIES ('text.line-delimiter'='?')
             |""".stripMargin)
      sql("INSERT INTO t VALUES ('aa'), ('bb?cc')")

      for (impl <- Seq("paimon", "engine")) {
        withSparkSQLConf("spark.paimon.format-table.implementation" -> impl) {
          checkAnswer(sql("SELECT COUNT(*) FROM t"), Row(3))
          checkAnswer(
            sql("SELECT * FROM t ORDER BY v"),
            Seq(Row("aa"), Row("bb"), Row("cc"))
          )
        }
      }
    }
  }

  test("Paimon format table: runtime filter") {
    withTable("fact_table", "dim_table", "filter_table") {
      sql("""
            |CREATE TABLE fact_table (
            |  id INT,
            |  amount DOUBLE,
            |  category STRING,
            |  date_pt STRING
            |)
            |USING PARQUET
            |TBLPROPERTIES ('format-table.implementation'='paimon')
            |PARTITIONED BY (date_pt)
            |""".stripMargin)

      sql("""
            |CREATE TABLE dim_table (
            |  category STRING,
            |  category_name STRING,
            |  region STRING,
            |  pt STRING
            |)
            |USING PARQUET
            |TBLPROPERTIES ('format-table.implementation'='paimon')
            |PARTITIONED BY (pt)
            |""".stripMargin)

      sql("""
            |CREATE TABLE filter_table (
            |  region STRING,
            |  date_pt STRING
            |)
            |USING PARQUET
            |TBLPROPERTIES ('format-table.implementation'='paimon')
            |""".stripMargin)

      sql("""
            |INSERT INTO fact_table VALUES
            |(1, 100.0, 'A', '2023-01-01'),
            |(2, 200.0, 'B', '2023-01-02'),
            |(3, 150.0, 'A', '2023-01-15'),
            |(4, 250.0, 'C', '2023-02-01'),
            |(5, 300.0, 'A', '2023-02-15'),
            |(6, 180.0, 'B', '2024-01-01'),
            |(7, 220.0, 'A', '2024-01-15'),
            |(8, 400.0, 'C', '2024-02-01'),
            |(9, 350.0, 'B', '2024-02-15'),
            |(10, 500.0, 'A', '2025-03-01'),
            |(11, 450.0, 'C', '2025-03-15'),
            |(12, 600.0, 'B', '2025-04-01')
            |""".stripMargin)

      sql("""
            |INSERT INTO dim_table VALUES
            |('A', 'Category A', 'East', '2023-01'),
            |('B', 'Category B', 'West', '2023-01'),
            |('C', 'Category C', 'North', '2023-02'),
            |('A', 'Category A', 'East', '2024-01'),
            |('B', 'Category B', 'West', '2024-02'),
            |('C', 'Category C', 'North', '2024-02')
            |""".stripMargin)

      sql("""
            |INSERT INTO filter_table VALUES
            |('East', '2023-01-01'),
            |('East', '2023-01-15'),
            |('East', '2024-01-15')
            |""".stripMargin)

      val df = sql("""
                     |SELECT
                     |  f.id,
                     |  f.amount,
                     |  f.category,
                     |  d.category_name,
                     |  d.region,
                     |  f.date_pt
                     |FROM fact_table f
                     |JOIN dim_table d
                     |  ON f.category = d.category
                     |  AND SUBSTRING(f.date_pt, 1, 7) = d.pt
                     |JOIN filter_table ft
                     |  ON d.region = ft.region
                     |  AND f.date_pt = ft.date_pt
                     |WHERE d.region = 'East' AND f.date_pt < '2024-01-15'
                     |ORDER BY f.id
                     |""".stripMargin)

      checkAnswer(
        df,
        Seq(
          Row(1, 100.0, "A", "Category A", "East", "2023-01-01"),
          Row(3, 150.0, "A", "Category A", "East", "2023-01-15")
        )
      )

      val filteredSplits = collectFilteredInputSplits(df.queryExecution.executedPlan, "fact_table")
      assert(filteredSplits.size == 2)
    }
  }

  test("Paimon format table: runtime filter combined with pushed-down partition filter") {
    withTable("dwd_fact", "dim_date") {
      sql("""
            |CREATE TABLE dwd_fact (id INT, amount DOUBLE, dt STRING, hour STRING)
            |USING PARQUET
            |TBLPROPERTIES ('format-table.implementation'='paimon')
            |PARTITIONED BY (dt, hour)
            |""".stripMargin)
      sql("""
            |CREATE TABLE dim_date (dt STRING, name STRING)
            |USING PARQUET
            |TBLPROPERTIES ('format-table.implementation'='paimon')
            |""".stripMargin)

      sql("""
            |INSERT INTO dwd_fact VALUES
            |(1, 10.0, '20260622', '00'),
            |(2, 20.0, '20260622', '01'),
            |(3, 30.0, '20260621', '00'),
            |(4, 40.0, '20260620', '23')
            |""".stripMargin)
      sql("INSERT INTO dim_date VALUES ('20260622', 'today')")

      val df = sql("""
                     |SELECT f.id, f.dt, f.hour, d.name
                     |FROM dwd_fact f
                     |JOIN dim_date d ON f.dt = d.dt
                     |WHERE f.dt >= '20260620'
                     |ORDER BY f.id
                     |""".stripMargin)

      checkAnswer(df, Seq(Row(1, "20260622", "00", "today"), Row(2, "20260622", "01", "today")))

      // Static pushdown (dt >= '20260620') alone keeps all 4 partitions; the runtime filter on dt
      // prunes the scan down to the two partitions of dt='20260622'.
      val filteredSplits = collectFilteredInputSplits(df.queryExecution.executedPlan, "dwd_fact")
      assert(filteredSplits.size == 2)
    }
  }

  for (onlyValueInPath <- Seq(false, true)) {
    val suffix = if (onlyValueInPath) " (partition-path-only-value)" else ""
    test(s"Paimon format table: OR cross-field partition pruning$suffix") {
      withTable("dwd_fact") {
        val props =
          if (onlyValueInPath) {
            "'format-table.implementation'='paimon', 'format-table.partition-path-only-value'='true'"
          } else {
            "'format-table.implementation'='paimon'"
          }
        sql(s"""
               |CREATE TABLE dwd_fact (id INT, amount DOUBLE, dt STRING, hour STRING)
               |USING PARQUET
               |TBLPROPERTIES ($props)
               |PARTITIONED BY (dt, hour)
               |""".stripMargin)

        sql("""
              |INSERT INTO dwd_fact VALUES
              |(1, 10.0, '20260625', '10'),
              |(2, 20.0, '20260625', '18'),
              |(3, 30.0, '20260624', '20'),
              |(4, 40.0, '20260624', '08'),
              |(5, 50.0, '20260101', '10')
              |""".stripMargin)

        val df =
          sql("""
                |SELECT id, dt, hour FROM dwd_fact
                |WHERE (dt = '20260625' AND hour < '16') OR (dt = '20260624' AND hour >= '16')
                |ORDER BY id
                |""".stripMargin)

        checkAnswer(df, Seq(Row(1, "20260625", "10"), Row(3, "20260624", "20")))

        // The cross-field OR is pushed down as a partition filter, so only the two matching
        // partitions produce splits. (Pruning effectiveness is covered by FormatTableScanTest.)
        val filteredSplits = collectFilteredInputSplits(df.queryExecution.executedPlan, "dwd_fact")
        assert(filteredSplits.size == 2)
      }
    }
  }

  test(
    "Format table: INSERT OVERWRITE empties an unpartitioned table when the query returns nothing") {
    withTable("t") {
      sql("CREATE TABLE t (id INT, payload STRING) USING CSV")
      sql("INSERT INTO t VALUES (1, 'a'), (2, 'b')")

      sql("INSERT OVERWRITE t SELECT * FROM t WHERE false")

      // An unpartitioned overwrite replaces the table, and it replaces it with nothing here. Left
      // to the files this commit wrote, an empty query would leave the old rows readable.
      checkAnswer(sql("SELECT * FROM t"), Seq.empty)
    }
  }

  test("Format table: static INSERT OVERWRITE replaces every partition of the table") {
    withTable("t") {
      withSQLConf("spark.sql.sources.partitionOverwriteMode" -> "STATIC") {
        sql("CREATE TABLE t (id INT, dt STRING) USING CSV PARTITIONED BY (dt)")
        sql("INSERT INTO t VALUES (1, '20260101'), (2, '20260102')")

        sql("INSERT OVERWRITE t VALUES (9, '20260101')")

        // The statement names no partition and the mode is STATIC, so it is about the whole
        // table: the partition it does not write is replaced too, not left as it was.
        checkAnswer(sql("SELECT * FROM t"), Seq(Row(9, "20260101")))

        sql("INSERT OVERWRITE t SELECT * FROM t WHERE false")
        checkAnswer(sql("SELECT * FROM t"), Seq.empty)
      }
    }
  }

  test("Format table: dynamic INSERT OVERWRITE replaces only the partitions it writes") {
    withTable("t") {
      withSQLConf("spark.sql.sources.partitionOverwriteMode" -> "DYNAMIC") {
        sql("CREATE TABLE t (id INT, dt STRING) USING CSV PARTITIONED BY (dt)")
        sql("INSERT INTO t VALUES (1, '20260101'), (2, '20260102')")

        sql("INSERT OVERWRITE t VALUES (9, '20260101')")
        checkAnswer(sql("SELECT * FROM t ORDER BY id"), Seq(Row(2, "20260102"), Row(9, "20260101")))

        // Nothing written means no partition selected, which is not the same as selecting all.
        sql("INSERT OVERWRITE t SELECT * FROM t WHERE false")
        checkAnswer(sql("SELECT * FROM t ORDER BY id"), Seq(Row(2, "20260102"), Row(9, "20260101")))
      }
    }
  }

  def collectFilteredInputSplits(plan: SparkPlan, tableName: String): Seq[Split] = {
    flatMap(plan) {
      case s: BatchScanExec =>
        s.scan match {
          case p: PaimonFormatTableScan if p.table.name() == tableName =>
            val filteredPartitionsField = s.getClass.getDeclaredField("filteredPartitions")
            filteredPartitionsField.setAccessible(true)
            val filteredPartitions = if (gteqSpark3_3) {
              filteredPartitionsField.get(s).asInstanceOf[Seq[Seq[InputPartition]]].flatten
            } else {
              filteredPartitionsField.get(s).asInstanceOf[Seq[InputPartition]]
            }
            filteredPartitions.flatMap { case p: PaimonInputPartition => p.splits }
          case _ => Nil
        }
      case _ => Nil
    }
  }
}
