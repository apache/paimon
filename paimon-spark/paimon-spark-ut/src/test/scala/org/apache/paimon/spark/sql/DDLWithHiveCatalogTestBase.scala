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
import org.apache.paimon.fs.Path
import org.apache.paimon.spark.{PaimonHiveTestBase, SparkCatalog}
import org.apache.paimon.table.`object`.ObjectTable
import org.apache.paimon.table.FileStoreTable
import org.apache.paimon.utils.ExceptionUtils

import org.apache.spark.SparkConf
import org.apache.spark.sql.{AnalysisException, Row}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.junit.jupiter.api.Assertions

import scala.collection.JavaConverters._

abstract class DDLWithHiveCatalogTestBase extends PaimonHiveTestBase {

  import testImplicits._

  test("Paimon DDL with hive catalog: create database with location and comment") {
    Seq(sparkCatalogName, paimonHiveCatalogName).foreach {
      catalogName =>
        spark.sql(s"USE $catalogName")
        withTempDir {
          dBLocation =>
            withDatabase("paimon_db") {
              val comment = "this is a test comment"
              spark.sql(
                s"CREATE DATABASE paimon_db LOCATION '${dBLocation.getCanonicalPath}' COMMENT '$comment'")
              Assertions.assertEquals(getDatabaseLocation("paimon_db"), dBLocation.getCanonicalPath)
              Assertions.assertEquals(getDatabaseComment("paimon_db"), comment)

              withTable("paimon_db.paimon_tbl") {
                spark.sql(s"""
                             |CREATE TABLE paimon_db.paimon_tbl (id STRING, name STRING, pt STRING)
                             |USING PAIMON
                             |TBLPROPERTIES ('primary-key' = 'id')
                             |""".stripMargin)
                Assertions.assertEquals(
                  getTableLocation("paimon_db.paimon_tbl"),
                  s"${dBLocation.getCanonicalPath}/paimon_tbl")

                val fileStoreTable = getPaimonScan("SELECT * FROM paimon_db.paimon_tbl").table
                  .asInstanceOf[FileStoreTable]
                Assertions.assertEquals("paimon_tbl", fileStoreTable.name())
                Assertions.assertEquals("paimon_db.paimon_tbl", fileStoreTable.fullName())
              }
            }
        }
    }
  }

  test("Paimon DDL with hive catalog: drop partition for paimon table sparkCatalogName") {
    Seq(paimonHiveCatalogName).foreach {
      catalogName =>
        spark.sql(s"USE $catalogName")
        withTempDir {
          dBLocation =>
            withDatabase("paimon_db") {
              val comment = "this is a test comment"
              spark.sql(
                s"CREATE DATABASE paimon_db LOCATION '${dBLocation.getCanonicalPath}' COMMENT '$comment'")
              Assertions.assertEquals(getDatabaseLocation("paimon_db"), dBLocation.getCanonicalPath)
              Assertions.assertEquals(getDatabaseComment("paimon_db"), comment)

              withTable("paimon_db.paimon_tbl") {
                spark.sql(s"""
                             |CREATE TABLE paimon_db.paimon_tbl (id STRING, name STRING, pt STRING)
                             |USING PAIMON
                             |PARTITIONED BY (name, pt)
                             |TBLPROPERTIES('metastore.partitioned-table' = 'true')
                             |""".stripMargin)
                Assertions.assertEquals(
                  getTableLocation("paimon_db.paimon_tbl"),
                  s"${dBLocation.getCanonicalPath}/paimon_tbl")
                spark.sql("insert into paimon_db.paimon_tbl select '1', 'n', 'cc'")
                spark.sql("insert into paimon_db.paimon_tbl select '1', 'n1', 'aa'")
                spark.sql("insert into paimon_db.paimon_tbl select '1', 'n2', 'bb'")

                spark.sql("show partitions paimon_db.paimon_tbl")
                checkAnswer(
                  spark.sql("show partitions paimon_db.paimon_tbl"),
                  Row("name=n/pt=cc") :: Row("name=n1/pt=aa") :: Row("name=n2/pt=bb") :: Nil)
                spark.sql(
                  "alter table paimon_db.paimon_tbl drop partition (name='n1', `pt`='aa'), partition (name='n2', `pt`='bb')")
                spark.sql("show partitions paimon_db.paimon_tbl")
                checkAnswer(
                  spark.sql("show partitions paimon_db.paimon_tbl"),
                  Row("name=n/pt=cc") :: Nil)

              }

              // disable metastore.partitioned-table
              withTable("paimon_db.paimon_tbl2") {
                spark.sql(s"""
                             |CREATE TABLE paimon_db.paimon_tbl2 (id STRING, name STRING, pt STRING)
                             |USING PAIMON
                             |PARTITIONED BY (name, pt)
                             |TBLPROPERTIES('metastore.partitioned-table' = 'false')
                             |""".stripMargin)
                Assertions.assertEquals(
                  getTableLocation("paimon_db.paimon_tbl2"),
                  s"${dBLocation.getCanonicalPath}/paimon_tbl2")
                spark.sql("insert into paimon_db.paimon_tbl2 select '1', 'n', 'cc'")
                spark.sql("insert into paimon_db.paimon_tbl2 select '1', 'n1', 'aa'")
                spark.sql("insert into paimon_db.paimon_tbl2 select '1', 'n2', 'bb'")

                spark.sql("show partitions paimon_db.paimon_tbl2")
                checkAnswer(
                  spark.sql("show partitions paimon_db.paimon_tbl2"),
                  Row("name=n/pt=cc") :: Row("name=n1/pt=aa") :: Row("name=n2/pt=bb") :: Nil)
                spark.sql(
                  "alter table paimon_db.paimon_tbl2 drop partition (name='n1', `pt`='aa'), partition (name='n2', `pt`='bb')")
                spark.sql("show partitions paimon_db.paimon_tbl2")
                checkAnswer(
                  spark.sql("show partitions paimon_db.paimon_tbl2"),
                  Row("name=n/pt=cc") :: Nil)

              }
            }
        }
    }
  }

  test("Paimon DDL with hive catalog: drop a blank partition") {
    spark.sql(s"USE $paimonHiveCatalogName")
    withDatabase("paimon_db") {
      spark.sql("CREATE DATABASE paimon_db")
      Seq("false", "true").foreach {
        inMetastore =>
          withTable("paimon_db.blank_tbl") {
            spark.sql(
              "CREATE TABLE paimon_db.blank_tbl (a INT, p STRING) USING PAIMON " +
                "PARTITIONED BY (p) " +
                s"TBLPROPERTIES ('metastore.partitioned-table' = '$inMetastore')")
            // In a metastore, blank and NULL have the same partition name, so one commit cannot
            // add both.
            Seq("(1, ' ')", "(2, NULL)", "(3, 'a')").foreach {
              row => spark.sql(s"INSERT INTO paimon_db.blank_tbl VALUES $row")
            }
            // The Hive catalog drops partitions by name, and a blank partition is named as the
            // null one is, with or without metastore partitions.
            val e = intercept[IllegalArgumentException] {
              spark.sql("ALTER TABLE paimon_db.blank_tbl DROP PARTITION (p = ' ')")
            }
            assert(e.getMessage.contains("does not parse back"))
            assert(!e.getMessage.contains("= NULL"))
            checkAnswer(
              spark.sql("SELECT a FROM paimon_db.blank_tbl"),
              Row(1) :: Row(2) :: Row(3) :: Nil)
          }
      }
    }
  }

  test(
    "Paimon partition expire test with hive catalog: expire partition for paimon table sparkCatalogName") {
    spark.sql(s"USE $paimonHiveCatalogName")
    withTempDir {
      dBLocation =>
        withDatabase("paimon_db") {
          spark.sql(s"CREATE DATABASE paimon_db LOCATION '${dBLocation.getCanonicalPath}'")
          withTable("paimon_db.paimon_tbl") {
            spark.sql(s"""
                         |CREATE TABLE paimon_db.paimon_tbl (id STRING, name STRING, pt STRING)
                         |USING PAIMON
                         |PARTITIONED BY (pt)
                         |TBLPROPERTIES('metastore.partitioned-table' = 'false')
                         |""".stripMargin)
            spark.sql("insert into paimon_db.paimon_tbl select '1', 'n', '2024-11-01'")
            spark.sql("insert into paimon_db.paimon_tbl select '2', 'n', '9999-11-01'")

            spark.sql(
              "CALL paimon_hive.sys.expire_partitions(table => 'paimon_db.paimon_tbl', expiration_time => '1 d', timestamp_formatter => 'yyyy-MM-dd')")

            checkAnswer(
              spark.sql("SELECT * FROM paimon_db.paimon_tbl"),
              Row("2", "n", "9999-11-01") :: Nil)
          }

          withTable("paimon_db.paimon_tbl2") {
            spark.sql(s"""
                         |CREATE TABLE paimon_db.paimon_tbl2 (id STRING, name STRING, pt STRING)
                         |USING PAIMON
                         |PARTITIONED BY (pt)
                         |TBLPROPERTIES('metastore.partitioned-table' = 'true')
                         |""".stripMargin)
            spark.sql("insert into paimon_db.paimon_tbl2 select '1', 'n', '2024-11-01'")

            spark.sql("insert into paimon_db.paimon_tbl2 select '2', 'n', '9999-11-01'")

            spark.sql(
              "CALL paimon_hive.sys.expire_partitions(table => 'paimon_db.paimon_tbl2', expiration_time => '1 d', timestamp_formatter => 'yyyy-MM-dd')")

            checkAnswer(
              spark.sql("SELECT * FROM paimon_db.paimon_tbl2"),
              Row("2", "n", "9999-11-01") :: Nil)
          }

        }
    }
  }

  test("Paimon DDL with hive catalog: create partition for paimon table sparkCatalogName") {
    Seq(paimonHiveCatalogName).foreach {
      catalogName =>
        spark.sql(s"USE $catalogName")
        withTempDir {
          dBLocation =>
            withDatabase("paimon_db") {
              val comment = "this is a test comment"
              spark.sql(
                s"CREATE DATABASE paimon_db LOCATION '${dBLocation.getCanonicalPath}' COMMENT '$comment'")
              Assertions.assertEquals(getDatabaseLocation("paimon_db"), dBLocation.getCanonicalPath)
              Assertions.assertEquals(getDatabaseComment("paimon_db"), comment)

              withTable("paimon_db.paimon_tbl") {
                spark.sql(s"""
                             |CREATE TABLE paimon_db.paimon_tbl (id STRING, name STRING, pt STRING)
                             |USING PAIMON
                             |PARTITIONED BY (name, pt)
                             |TBLPROPERTIES('metastore.partitioned-table' = 'true')
                             |""".stripMargin)
                Assertions.assertEquals(
                  getTableLocation("paimon_db.paimon_tbl"),
                  s"${dBLocation.getCanonicalPath}/paimon_tbl")
                spark.sql("insert into paimon_db.paimon_tbl select '1', 'n', 'cc'")

                spark.sql("alter table paimon_db.paimon_tbl add partition(name='cc', `pt`='aa') ")
              }

              // disable metastore.partitioned-table
              withTable("paimon_db.paimon_tbl2") {
                spark.sql(s"""
                             |CREATE TABLE paimon_db.paimon_tbl2 (id STRING, name STRING, pt STRING)
                             |USING PAIMON
                             |PARTITIONED BY (name, pt)
                             |TBLPROPERTIES('metastore.partitioned-table' = 'false')
                             |""".stripMargin)
                Assertions.assertEquals(
                  getTableLocation("paimon_db.paimon_tbl2"),
                  s"${dBLocation.getCanonicalPath}/paimon_tbl2")
                spark.sql("insert into paimon_db.paimon_tbl2 select '1', 'n', 'cc'")

                spark.sql("alter table paimon_db.paimon_tbl2 add partition(name='cc', `pt`='aa') ")
              }
            }
        }
    }
  }

  test("Paimon DDL with hive catalog: create database with props") {
    Seq(sparkCatalogName, paimonHiveCatalogName).foreach {
      catalogName =>
        spark.sql(s"USE $catalogName")
        withDatabase("paimon_db") {
          spark.sql(s"CREATE DATABASE paimon_db WITH DBPROPERTIES ('k1' = 'v1', 'k2' = 'v2')")
          val props = getDatabaseProps("paimon_db")
          Assertions.assertEquals(props("k1"), "v1")
          Assertions.assertEquals(props("k2"), "v2")
          Assertions.assertTrue(getDatabaseOwner("paimon_db").nonEmpty)
        }
    }
  }

  test("Paimon DDL with hive catalog: alter database's properties") {
    Seq(sparkCatalogName, paimonHiveCatalogName).foreach {
      catalogName =>
        spark.sql(s"USE $catalogName")
        val databaseName = "paimon_db"
        withDatabase(databaseName) {
          spark.sql(s"CREATE DATABASE $databaseName WITH DBPROPERTIES ('k1' = 'v1', 'k2' = 'v2')")
          var props = getDatabaseProps(databaseName)
          Assertions.assertEquals(props("k1"), "v1")
          Assertions.assertEquals(props("k2"), "v2")
          spark.sql(s"ALTER DATABASE $databaseName SET DBPROPERTIES ('k1' = 'v11', 'k2' = 'v22')")
          props = getDatabaseProps(databaseName)
          Assertions.assertEquals(props("k1"), "v11")
          Assertions.assertEquals(props("k2"), "v22")
        }
    }
  }

  test("Paimon DDL with hive catalog: alter database location") {
    Seq(sparkCatalogName, paimonHiveCatalogName).foreach {
      catalogName =>
        spark.sql(s"USE $catalogName")
        val databaseName = "paimon_db"
        withDatabase(databaseName) {
          spark.sql(s"CREATE DATABASE $databaseName WITH DBPROPERTIES ('k1' = 'v1', 'k2' = 'v2')")
          withTempDir {
            dBLocation =>
              try {
                spark.sql(
                  s"ALTER DATABASE $databaseName SET LOCATION '${dBLocation.getCanonicalPath}'")
              } catch {
                case e: AnalysisException =>
                  Assertions.assertTrue(
                    e.getMessage.contains("does not support altering database location"))
              }
          }
        }
    }
  }

  test("Paimon DDL with hive catalog: drop database cascade which contains paimon table") {
    // Spark supports DROP DATABASE CASCADE since 3.3
    if (gteqSpark3_3) {
      Seq(sparkCatalogName, paimonHiveCatalogName).foreach {
        catalogName =>
          spark.sql(s"USE $catalogName")
          spark.sql(s"CREATE DATABASE paimon_db")
          spark.sql(s"USE paimon_db")
          spark.sql(s"CREATE TABLE paimon_tbl (id int, name string, dt string) using paimon")
          // Only spark_catalog supports create other table
          if (catalogName.equals(sparkCatalogName)) {
            spark.sql(s"CREATE TABLE parquet_tbl (id int, name string, dt string) using parquet")
            spark.sql(s"CREATE VIEW parquet_tbl_view AS SELECT * FROM parquet_tbl")
          }
          spark.sql(s"CREATE VIEW paimon_tbl_view AS SELECT * FROM paimon_tbl")
          spark.sql(s"USE default")
          spark.sql(s"DROP DATABASE paimon_db CASCADE")
      }
    }
  }

  test("Paimon DDL with hive catalog: sync partitions to HMS") {
    Seq(sparkCatalogName, paimonHiveCatalogName).foreach {
      catalogName =>
        Seq("", "data").foreach {
          dataFilePathDir =>
            val dbName = "default"
            val tblName = "t"
            spark.sql(s"USE $catalogName.$dbName")
            withTable(tblName) {
              spark.sql(s"""
                           |CREATE TABLE $tblName (id INT, pt INT)
                           |USING PAIMON
                           |TBLPROPERTIES (
                           |${if (dataFilePathDir.isEmpty) ""
                          else s"'data-file.path-directory' = '$dataFilePathDir',"}
                           |'metastore.partitioned-table' = 'true'
                           |)
                           |PARTITIONED BY (pt)
                           |""".stripMargin)

              val table = loadTable(dbName, tblName)
              val fileIO = table.fileIO()

              def containsDir(root: Path, targets: Array[String]): Boolean = {
                targets.forall(fileIO.listDirectories(root).map(_.getPath.getName).contains)
              }

              spark.sql(s"INSERT INTO $tblName VALUES (1, 1), (2, 2), (3, 3)")
              // check partitions in paimon
              checkAnswer(
                spark.sql(s"show partitions $tblName"),
                Seq(Row("pt=1"), Row("pt=2"), Row("pt=3")))
              // check partitions in HMS
              val hmsClient = getHmsClient(paimonCatalog)
              assert(hmsClient.listPartitions(dbName, tblName, 100).size() == 3)
              // check partitions in filesystem
              if (dataFilePathDir.isEmpty) {
                assert(containsDir(table.location(), Array("pt=1", "pt=2", "pt=3")))
              } else {
                assert(!containsDir(table.location(), Array("pt=1", "pt=2", "pt=3")))
                assert(
                  containsDir(new Path(table.location(), "data"), Array("pt=1", "pt=2", "pt=3")))
              }

              spark.sql(s"INSERT INTO $tblName VALUES (4, 3), (5, 4)")
              checkAnswer(
                spark.sql(s"show partitions $tblName"),
                Seq(Row("pt=1"), Row("pt=2"), Row("pt=3"), Row("pt=4")))
              assert(hmsClient.listPartitions(dbName, tblName, 100).size() == 4)

              spark.sql(s"ALTER TABLE $tblName DROP PARTITION (pt=1)")
              checkAnswer(
                spark.sql(s"show partitions $tblName"),
                Seq(Row("pt=2"), Row("pt=3"), Row("pt=4")))
              assert(hmsClient.listPartitions(dbName, tblName, 100).size() == 3)
            }
        }
    }
  }

  test("Paimon DDL with hive catalog: create and drop external / managed table") {
    Seq(sparkCatalogName, paimonHiveCatalogName).foreach {
      catalogName =>
        spark.sql(s"USE $catalogName")
        withTempDir {
          tbLocation =>
            withDatabase("paimon_db") {
              spark.sql(s"CREATE DATABASE IF NOT EXISTS paimon_db")
              spark.sql(s"USE paimon_db")
              withTable("external_tbl", "managed_tbl") {
                val expertTbLocation = tbLocation.getCanonicalPath
                // create external table
                spark.sql(
                  s"CREATE TABLE external_tbl (id INT) USING paimon LOCATION '$expertTbLocation'")
                spark.sql("INSERT INTO external_tbl VALUES (1)")
                checkAnswer(spark.sql("SELECT * FROM external_tbl"), Row(1))
                val table = loadTable("paimon_db", "external_tbl")
                val fileIO = table.fileIO()
                val actualTbLocation = table.location()
                assert(actualTbLocation.toString.split(':').apply(1).equals(expertTbLocation))

                // drop external table
                spark.sql("DROP TABLE external_tbl")
                assert(fileIO.exists(actualTbLocation))

                // create external table again using the same location
                spark.sql(
                  s"CREATE TABLE external_tbl (id INT) USING paimon LOCATION '$expertTbLocation'")
                checkAnswer(spark.sql("SELECT * FROM external_tbl"), Row(1))
                assert(getActualTableLocation("paimon_db", "external_tbl").equals(expertTbLocation))

                // create managed table
                spark.sql(s"CREATE TABLE managed_tbl (id INT) USING paimon")
                val managedTbLocation = loadTable("paimon_db", "managed_tbl").location()

                // drop managed table
                spark.sql("DROP TABLE managed_tbl")
                assert(!fileIO.exists(managedTbLocation))
              }
            }
        }
    }
  }

  test("Paimon DDL with hive catalog: rename external / managed table") {
    Seq(sparkCatalogName, paimonHiveCatalogName).foreach {
      catalogName =>
        spark.sql(s"USE $catalogName")
        withTempDir {
          tbLocation =>
            withDatabase("paimon_db") {
              spark.sql(s"CREATE DATABASE paimon_db")
              spark.sql(s"USE paimon_db")
              withTable(
                "external_tbl",
                "managed_tbl",
                "external_tbl_renamed",
                "managed_tbl_renamed") {
                val expertTbLocation = tbLocation.getCanonicalPath
                // create external table
                spark.sql(
                  s"CREATE TABLE external_tbl (id INT) USING paimon LOCATION '$expertTbLocation'")
                spark.sql("INSERT INTO external_tbl VALUES (1)")
                val actualTbLocation = loadTable("paimon_db", "external_tbl").location()
                assert(actualTbLocation.toString.split(':').apply(1).equals(expertTbLocation))

                // rename external table, location should not change
                spark.sql("ALTER TABLE external_tbl RENAME TO external_tbl_renamed")
                checkAnswer(spark.sql("SELECT * FROM external_tbl_renamed"), Row(1))
                assert(
                  getActualTableLocation("paimon_db", "external_tbl_renamed").equals(
                    expertTbLocation))

                // create managed table
                spark.sql(s"CREATE TABLE managed_tbl (id INT) USING paimon")
                spark.sql("INSERT INTO managed_tbl VALUES (1)")
                val managedTbLocation = loadTable("paimon_db", "managed_tbl").location()

                // rename managed table, location should change
                spark.sql("ALTER TABLE managed_tbl RENAME TO managed_tbl_renamed")
                checkAnswer(spark.sql("SELECT * FROM managed_tbl_renamed"), Row(1))
                assert(
                  !getActualTableLocation("paimon_db", "managed_tbl_renamed").equals(
                    managedTbLocation.toString))
              }
            }
        }
    }
  }

  test("Paimon DDL with hive catalog: create external table without schema") {
    Seq(sparkCatalogName, paimonHiveCatalogName).foreach {
      catalogName =>
        spark.sql(s"USE $catalogName")
        withTempDir {
          tbLocation =>
            withDatabase("paimon_db") {
              spark.sql(s"CREATE DATABASE IF NOT EXISTS paimon_db")
              spark.sql(s"USE paimon_db")
              withTable("t1", "t2", "t3", "t4", "t5") {
                val expertTbLocation = tbLocation.getCanonicalPath
                spark.sql(s"""
                             |CREATE TABLE t1 (id INT, pt INT) USING paimon
                             |PARTITIONED BY (pt)
                             |TBLPROPERTIES('primary-key' = 'id', 'k1' = 'v1')
                             |LOCATION '$expertTbLocation'
                             |""".stripMargin)
                spark.sql("INSERT INTO t1 VALUES (1, 1)")

                // create table without schema
                spark.sql(s"CREATE TABLE t2 USING paimon LOCATION '$expertTbLocation'")
                checkAnswer(spark.sql("SELECT * FROM t2"), Row(1, 1))
                assert(getActualTableLocation("paimon_db", "t2").equals(expertTbLocation))

                // create table with wrong schema
                intercept[Exception] {
                  spark.sql(
                    s"CREATE TABLE t3 (fake_col INT) USING paimon LOCATION '$expertTbLocation'")
                }

                // create table with exists props
                spark.sql(
                  s"CREATE TABLE t4 USING paimon TBLPROPERTIES ('k1' = 'v1') LOCATION '$expertTbLocation'")
                checkAnswer(spark.sql("SELECT * FROM t4"), Row(1, 1))
                assert(getActualTableLocation("paimon_db", "t4").equals(expertTbLocation))

                // create table with new props
                intercept[Exception] {
                  spark.sql(
                    s"CREATE TABLE t5 USING paimon TBLPROPERTIES ('k2' = 'v2') LOCATION '$expertTbLocation'")
                }
              }
            }
        }
    }
  }

  test("Paimon DDL with hive catalog: create external table with schema evolution") {
    Seq(sparkCatalogName, paimonHiveCatalogName).foreach {
      catalogName =>
        spark.sql(s"USE $catalogName")
        withTempDir {
          tbLocation =>
            withDatabase("paimon_db") {
              spark.sql(s"CREATE DATABASE IF NOT EXISTS paimon_db")
              spark.sql(s"USE paimon_db")
              withTable("t1", "t2") {
                val expertTbLocation = tbLocation.getCanonicalPath
                spark.sql(
                  s"""
                     |CREATE TABLE t1 (a INT, b INT, c STRUCT<f1: INT, f2: INT, f3: INT>) USING paimon
                     |LOCATION '$expertTbLocation'
                     |""".stripMargin)
                spark.sql("INSERT INTO t1 VALUES (1, 1, STRUCT(1, 1, 1))")
                spark.sql("ALTER TABLE t1 DROP COLUMN b")
                spark.sql("ALTER TABLE t1 ADD COLUMN b INT")
                spark.sql("ALTER TABLE t1 DROP COLUMN c.f2")
                spark.sql("ALTER TABLE t1 ADD COLUMN c.f2 INT")
                spark.sql("INSERT INTO t1 VALUES (2, STRUCT(1, 1, 1), 1)")
                checkAnswer(
                  spark.sql("SELECT * FROM t1 ORDER by a"),
                  Seq(Row(1, Row(1, 1, null), null), Row(2, Row(1, 1, 1), 1)))

                spark.sql(
                  s"""
                     |CREATE TABLE t2 (a INT, c STRUCT<f1: INT, f3: INT, f2: INT>, b INT) USING paimon
                     |LOCATION '$expertTbLocation'
                     |""".stripMargin)
                checkAnswer(
                  spark.sql("SELECT * FROM t2 ORDER by a"),
                  Seq(Row(1, Row(1, 1, null), null), Row(2, Row(1, 1, 1), 1)))

                // create table with wrong schema
                intercept[Exception] {
                  spark.sql(
                    s"""
                       |CREATE TABLE t3 (a INT, b INT, c STRUCT<f1: INT, f3: INT, f2: INT>) USING paimon
                       |LOCATION '$expertTbLocation'
                       |""".stripMargin)
                }

                intercept[Exception] {
                  spark.sql(
                    s"""
                       |CREATE TABLE t4 (a INT, c STRUCT<f1: INT, f2: INT, f3: INT>, b INT) USING paimon
                       |LOCATION '$expertTbLocation'
                       |""".stripMargin)
                }
              }
            }
        }
    }
  }

  test("Paimon DDL with hive catalog: create external table on managed table location") {
    Seq(sparkCatalogName, paimonHiveCatalogName).foreach {
      catalogName =>
        spark.sql(s"USE $catalogName")
        withDatabase("paimon_db") {
          spark.sql(s"CREATE DATABASE IF NOT EXISTS paimon_db")
          spark.sql(s"USE paimon_db")
          withTable("external_tbl", "managed_tbl") {
            spark.sql(s"CREATE TABLE managed_tbl (id INT) USING paimon")
            spark.sql("INSERT INTO managed_tbl VALUES (1)")
            checkAnswer(spark.sql("SELECT * FROM managed_tbl"), Row(1))

            val tablePath = loadTable("paimon_db", "managed_tbl").location().toString
            spark.sql(s"CREATE TABLE external_tbl (id INT) USING paimon LOCATION '$tablePath'")
            checkAnswer(spark.sql("SELECT * FROM external_tbl"), Row(1))
            assert(loadTable("paimon_db", "external_tbl").location().toString.equals(tablePath))
          }
        }
    }
  }

  test("Paimon DDL with hive catalog: case sensitive") {
    Seq(sparkCatalogName, paimonHiveCatalogName).foreach {
      catalogName =>
        Seq(false, true).foreach {
          caseSensitive =>
            withSparkSQLConf("spark.sql.caseSensitive" -> caseSensitive.toString) {
              spark.sql(s"USE $catalogName")
              withDatabase("paimon_case_sensitive_DB") {
                spark.sql(s"CREATE DATABASE paimon_case_sensitive_DB")

                // check create db
                // note: db name is always lower case in hive
                intercept[Exception](spark.sql("CREATE DATABASE paimon_case_sensitive_db"))

                spark.sql(s"USE paimon_case_sensitive_DB")
                withTable("tT", "tt") {
                  spark.sql("CREATE TABLE tT (aA INT) USING paimon")
                  spark.sql("INSERT INTO tT VALUES 1")

                  // check select
                  checkAnswer(spark.sql("SELECT aA FROM tT"), Row(1))
                  if (caseSensitive) {
                    intercept[Exception](spark.sql(s"SELECT aa FROM tT"))
                  } else {
                    checkAnswer(spark.sql("SELECT aa FROM tT"), Row(1))
                  }

                  // check alter table rename
                  // note: table name is always lower case in hive
                  intercept[Exception](spark.sql(s"ALTER TABLE tT RENAME TO tt"))

                  // check alter table rename column
                  // note: col name can be upper case in hive
                  if (caseSensitive) {
                    spark.sql("ALTER TABLE tT RENAME COLUMN aA TO aa")
                    checkAnswer(spark.sql("SELECT aa FROM tT"), Row(1))
                    intercept[Exception](spark.sql(s"SELECT aA FROM tT"))
                  } else {
                    intercept[Exception](spark.sql("ALTER TABLE tT RENAME COLUMN aA TO aa"))
                  }
                }
              }
            }
        }
    }
  }

  test("Paimon DDL with hive catalog: sync unset table props to HMS") {
    spark.sql(s"USE $paimonHiveCatalogName")
    withDatabase("paimon_db") {
      spark.sql(s"CREATE DATABASE IF NOT EXISTS paimon_db")
      spark.sql(s"USE paimon_db")
      withTable("t") {
        spark.sql("CREATE TABLE t (id INT) USING paimon")

        val hmsClient = getHmsClient(paimonCatalog)
        spark.sql("ALTER TABLE t SET TBLPROPERTIES ('write-buffer-spillable' = 'true')")
        assert(
          hmsClient.getTable("paimon_db", "t").getParameters.containsKey("write-buffer-spillable"))
        spark.sql("ALTER TABLE t UNSET TBLPROPERTIES ('write-buffer-spillable')")
        assert(
          !hmsClient.getTable("paimon_db", "t").getParameters.containsKey("write-buffer-spillable"))
      }
    }
  }

  test("Paimon DDL with hive catalog: create table like with SparkGenericCatalog") {
    assume(gteqSpark3_4)
    spark.sql(s"USE $sparkCatalogName")
    withDatabase("paimon_db") {
      spark.sql("CREATE DATABASE paimon_db")
      spark.sql("USE paimon_db")

      withTable("paimon_source", "paimon_like", "csv_source", "csv_like", "csv_like_paimon") {
        spark.sql("""
                    |CREATE TABLE paimon_source (
                    |  id INT,
                    |  name STRING,
                    |  pt STRING
                    |) USING paimon
                    |PARTITIONED BY (pt)
                    |COMMENT 'paimon source comment'
                    |TBLPROPERTIES (
                    |  'primary-key' = 'id,pt',
                    |  'bucket' = '4',
                    |  'target-file-size' = '128MB'
                    |)
                    |""".stripMargin)
        spark.sql("CREATE TABLE paimon_like LIKE paimon_source USING paimon")

        val paimonLike = loadTable("paimon_db", "paimon_like")
        Assertions.assertEquals(
          spark.table("paimon_source").schema,
          spark.table("paimon_like").schema)
        Assertions.assertEquals("paimon source comment", paimonLike.comment().get())
        Assertions.assertEquals(List("pt"), paimonLike.partitionKeys().asScala.toList)
        Assertions.assertEquals(List("id", "pt"), paimonLike.primaryKeys().asScala.toList)
        Assertions.assertEquals("4", paimonLike.options().get("bucket"))
        Assertions.assertEquals("128MB", paimonLike.options().get("target-file-size"))

        spark.sql("""
                    |CREATE TABLE csv_source (
                    |  id INT,
                    |  c_char CHAR(9),
                    |  c_varchar VARCHAR(10),
                    |  pt STRING
                    |) USING csv
                    |PARTITIONED BY (pt)
                    |COMMENT 'csv source comment'
                    |TBLPROPERTIES ('target-file-size' = '256MB')
                    |""".stripMargin)
        spark.sql("CREATE TABLE csv_like LIKE csv_source")

        val csvLike = spark.sessionState.catalog.getTableMetadata(
          TableIdentifier("csv_like", Some("paimon_db")))
        Assertions.assertEquals(Seq("pt"), csvLike.partitionColumnNames)
        Assertions.assertTrue(csvLike.provider.contains("csv"))
        Assertions.assertTrue(csvLike.comment.isEmpty)
        Assertions.assertFalse(csvLike.properties.contains("target-file-size"))

        spark.sql("CREATE TABLE csv_like_paimon LIKE csv_source USING paimon")

        val csvLikePaimon = loadTable("paimon_db", "csv_like_paimon")
        Assertions.assertEquals(
          spark.table("csv_source").schema,
          spark.table("csv_like_paimon").schema)
        checkAnswer(
          spark
            .sql("DESC csv_like_paimon")
            .select("col_name", "data_type")
            .where("col_name IN ('c_char', 'c_varchar')")
            .orderBy("col_name"),
          Row("c_char", "char(9)") :: Row("c_varchar", "varchar(10)") :: Nil
        )
        Assertions.assertEquals("csv source comment", csvLikePaimon.comment().get())
        Assertions.assertEquals(List("pt"), csvLikePaimon.partitionKeys().asScala.toList)
        Assertions.assertTrue(csvLikePaimon.primaryKeys().isEmpty)
        Assertions.assertFalse(csvLikePaimon.options().containsKey("target-file-size"))
      }
    }
  }

  test("Paimon DDL with hive catalog: create table like rejects a temporary view source") {
    assume(gteqSpark3_4)
    spark.sql(s"USE $sparkCatalogName")
    withTable("view_like") {
      withTempView("v") {
        spark.sql("CREATE TEMPORARY VIEW v AS SELECT 1 AS from_view")

        val e = intercept[UnsupportedOperationException] {
          spark.sql("CREATE TABLE view_like LIKE v USING paimon")
        }

        Assertions.assertTrue(e.getMessage.contains("temporary view"), e.getMessage)
        Assertions.assertFalse(spark.catalog.tableExists("view_like"))
      }
    }
  }

  test("Paimon DDL with hive catalog: SparkGenericCatalog explicit Paimon replace") {
    assume(gteqSpark3_4)
    spark.sql(s"USE $sparkCatalogName")
    withDatabase("paimon_db") {
      spark.sql("CREATE DATABASE paimon_db")
      spark.sql("USE paimon_db")

      withTable("rt", "rtas", "missing") {
        spark.sql("""
                    |CREATE TABLE rt (id BIGINT, data STRING)
                    |USING paimon
                    |TBLPROPERTIES ('primary-key' = 'id', 'bucket' = '2')
                    |""".stripMargin)
        spark.sql("INSERT INTO rt VALUES (1, 'old')")
        val oldSnapshotId = loadTable("paimon_db", "rt").snapshotManager().latestSnapshotId()

        spark.sql("""
                    |REPLACE TABLE rt (id BIGINT, name STRING)
                    |USING paimon
                    |TBLPROPERTIES ('primary-key' = 'id', 'bucket' = '4')
                    |""".stripMargin)

        val replaced = loadTable("paimon_db", "rt")
        Assertions.assertEquals("4", replaced.options().get("bucket"))
        Assertions.assertEquals(Seq("id", "name"), spark.table("rt").schema.fieldNames.toSeq)
        checkAnswer(spark.sql("SELECT * FROM rt"), Seq.empty[Row])
        checkAnswer(
          spark.sql(s"SELECT id, data FROM rt VERSION AS OF $oldSnapshotId"),
          Row(1L, "old") :: Nil)

        val error = intercept[AnalysisException] {
          spark.sql("""
                      |REPLACE TABLE missing (id BIGINT, data STRING)
                      |USING paimon
                      |TBLPROPERTIES ('primary-key' = 'id', 'bucket' = '2')
                      |""".stripMargin)
        }.getMessage
        Assertions.assertTrue(
          error.contains("TABLE_OR_VIEW_NOT_FOUND") ||
            error.contains("cannot be found") ||
            error.contains("not found"))

        Seq((2L, "new")).toDF("id", "data").createOrReplaceTempView("source")
        spark.sql("""
                    |CREATE TABLE rtas (id BIGINT, data STRING)
                    |USING paimon
                    |TBLPROPERTIES ('primary-key' = 'id', 'bucket' = '2')
                    |""".stripMargin)
        spark.sql("INSERT INTO rtas VALUES (1, 'old')")
        val oldLocation = loadTable("paimon_db", "rtas").location().toString
        val oldRtasSnapshotId =
          loadTable("paimon_db", "rtas").snapshotManager().latestSnapshotId()
        spark.sql("""
                    |CREATE OR REPLACE TABLE rtas
                    |USING paimon
                    |TBLPROPERTIES ('primary-key' = 'id', 'bucket' = '3')
                    |AS SELECT * FROM source
                    |""".stripMargin)

        val replacedAsSelect = loadTable("paimon_db", "rtas")
        Assertions.assertEquals(oldLocation, replacedAsSelect.location().toString)
        Assertions.assertEquals("3", replacedAsSelect.options().get("bucket"))
        checkAnswer(spark.sql("SELECT * FROM rtas"), Row(2L, "new") :: Nil)
        checkAnswer(
          spark.sql(s"SELECT id, data FROM rtas VERSION AS OF $oldRtasSnapshotId"),
          Row(1L, "old") :: Nil)
      }
    }
  }

  test("Paimon DDL with hive catalog: SparkGenericCatalog explicit Paimon replace fallback") {
    assume(gteqSpark3_4)
    spark.sql(s"USE $sparkCatalogName")
    withDatabase("paimon_db") {
      spark.sql("CREATE DATABASE paimon_db")
      spark.sql("USE paimon_db")

      withTable("csv_to_paimon", "rtas_csv_to_paimon") {
        spark.sql("CREATE TABLE csv_to_paimon (id BIGINT, data STRING) USING csv")
        spark.sql("INSERT INTO csv_to_paimon VALUES (1, 'csv')")

        spark.sql("""
                    |REPLACE TABLE csv_to_paimon (id BIGINT, name STRING)
                    |USING paimon
                    |TBLPROPERTIES ('bucket' = '-1')
                    |""".stripMargin)

        val paimonTable = loadTable("paimon_db", "csv_to_paimon")
        Assertions.assertEquals("-1", paimonTable.options().get("bucket"))
        Assertions.assertEquals(
          Seq("id", "name"),
          spark.table("csv_to_paimon").schema.fieldNames.toSeq)
        checkAnswer(spark.sql("SELECT * FROM csv_to_paimon"), Seq.empty[Row])

        Seq((2L, "new")).toDF("id", "data").createOrReplaceTempView("provider_source")
        spark.sql("""
                    |CREATE TABLE rtas_csv_to_paimon (id BIGINT, data STRING)
                    |USING csv
                    |""".stripMargin)

        spark.sql("""
                    |CREATE OR REPLACE TABLE rtas_csv_to_paimon
                    |USING paimon
                    |TBLPROPERTIES ('primary-key' = 'id', 'bucket' = '3')
                    |AS SELECT * FROM provider_source
                    |""".stripMargin)

        val rtasPaimonTable = loadTable("paimon_db", "rtas_csv_to_paimon")
        Assertions.assertEquals("3", rtasPaimonTable.options().get("bucket"))
        checkAnswer(spark.sql("SELECT * FROM rtas_csv_to_paimon"), Row(2L, "new") :: Nil)
      }
    }
  }

  test("Paimon DDL with hive catalog: SparkGenericCatalog CTAS with non-Paimon provider") {
    assume(gteqSpark3_4)
    spark.sql(s"USE $sparkCatalogName")
    withDatabase("paimon_db") {
      spark.sql("CREATE DATABASE paimon_db")
      spark.sql("USE paimon_db")

      withTable("csv_ctas") {
        Seq((1L, "x1"), (2L, "x2")).toDF("id", "data").createOrReplaceTempView("source")
        spark.sql("CREATE TABLE csv_ctas USING csv AS SELECT * FROM source")

        val csvTable = spark.sessionState.catalog.getTableMetadata(
          TableIdentifier("csv_ctas", Some("paimon_db")))
        Assertions.assertTrue(csvTable.provider.contains("csv"))
        checkAnswer(
          spark.sql("SELECT * FROM csv_ctas ORDER BY id"),
          Row(1L, "x1") :: Row(2L, "x2") :: Nil)
      }
    }
  }

  test("Paimon DDL with hive catalog: Create Table As Select") {
    Seq("paimon", sparkCatalogName, paimonHiveCatalogName).foreach {
      catalogName =>
        spark.sql(s"USE $catalogName")
        withDatabase("paimon_db") {
          spark.sql(s"CREATE DATABASE paimon_db")
          spark.sql(s"USE paimon_db")

          withTable("source", "t1", "t2") {
            Seq((1L, "x1", "2023"), (2L, "x2", "2023"))
              .toDF("a", "b", "pt")
              .createOrReplaceTempView("source")

            spark.sql("""
                        |CREATE TABLE t1 USING paimon AS SELECT * FROM source
                        |""".stripMargin)
            val t1 = loadTable("paimon_db", "t1")
            Assertions.assertTrue(t1.primaryKeys().isEmpty)
            Assertions.assertTrue(t1.partitionKeys().isEmpty)

            spark.sql(
              """
                |CREATE TABLE t2
                |USING paimon
                |PARTITIONED BY (pt)
                |TBLPROPERTIES ('bucket' = '5', 'primary-key' = 'a,pt', 'target-file-size' = '128MB')
                |AS SELECT * FROM source
                |""".stripMargin)
            val t2 = loadTable("paimon_db", "t2")
            Assertions.assertEquals(2, t2.primaryKeys().size())
            Assertions.assertTrue(t2.primaryKeys().contains("a"))
            Assertions.assertTrue(t2.primaryKeys().contains("pt"))
            Assertions.assertEquals(1, t2.partitionKeys().size())
            Assertions.assertEquals("pt", t2.partitionKeys().get(0))

            // check all the core options
            Assertions.assertEquals("5", t2.options().get("bucket"))
            Assertions.assertEquals("128MB", t2.options().get("target-file-size"))
          }
        }
    }
  }

  test("Paimon DDL with hive catalog: default value") {
    // Spark support default value since 3.4
    if (gteqSpark3_4) {
      Seq(sparkCatalogName, paimonHiveCatalogName).foreach {
        catalogName =>
          spark.sql(s"USE $catalogName")
          val databaseName = "paimon_db"
          withDatabase(databaseName) {
            withTable("t1", "t2") {
              // test paimon table
              spark.sql("CREATE TABLE t1 (a INT, b int default 3) using paimon")
              spark.sql("INSERT INTO t1 (a) VALUES (1)")
              checkAnswer(spark.sql("SELECT * FROM t1"), Seq(Row(1, 3)))

              // test non paimon table
              // todo: support default value for paimon format table
              if (catalogName != paimonHiveCatalogName) {
                spark.sql("CREATE TABLE t2 (a INT, b int default 3) using csv")
                spark.sql("INSERT INTO t2 (a) VALUES (1)")
                checkAnswer(spark.sql("SELECT * FROM t2"), Seq(Row(1, 3)))
              }
            }
          }
      }
    }
  }

  test("Paimon Dataframe: read write with catalog name") {
    withTempDir {
      tmpDir =>
        spark.sql(s"USE $paimonHiveCatalogName")
        val dbName = "paimon_db"
        withDatabase(dbName) {
          spark.sql(s"CREATE DATABASE $dbName")
          spark.sql(s"USE $dbName")
          withTable("t") {
            val tblLocation = tmpDir.getCanonicalPath
            spark.sql(s"CREATE TABLE t (a INT, b STRING) USING paimon LOCATION '$tblLocation'")

            // write by path
            Seq((1, "x1"), (2, "x2"))
              .toDF("a", "b")
              .write
              .format("paimon")
              .option("catalog", paimonHiveCatalogName)
              .option("database", dbName)
              .option("table", "t")
              .mode("append")
              .save(tblLocation)

            // write by name
            Seq((3, "x3"), (2, "x4"))
              .toDF("a", "b")
              .write
              .format("paimon")
              .mode("append")
              .saveAsTable(s"$paimonHiveCatalogName.$dbName.t")

            // read by path with time travel
            checkAnswer(
              spark.read
                .format("paimon")
                .option("catalog", paimonHiveCatalogName)
                .option("database", dbName)
                .option("table", "t")
                .option("scan.snapshot-id", 1)
                .load(tblLocation),
              Seq(Row(1, "x1"), Row(2, "x2"))
            )

            // read by name with time travel
            checkAnswer(
              spark.read
                .format("paimon")
                .option("scan.snapshot-id", 1)
                .table(s"$paimonHiveCatalogName.$dbName.t"),
              Seq(Row(1, "x1"), Row(2, "x2"))
            )
          }
        }
    }
  }

  def getDatabaseProp(dbName: String, propertyName: String): String = {
    spark
      .sql(s"DESC DATABASE EXTENDED $dbName")
      .filter(s"info_name == '$propertyName'")
      .head()
      .getAs[String]("info_value")
  }

  def getDatabaseLocation(dbName: String): String =
    getDatabaseProp(dbName, "Location").split(":")(1)

  def getDatabaseComment(dbName: String): String = getDatabaseProp(dbName, "Comment")

  def getDatabaseOwner(dbName: String): String = getDatabaseProp(dbName, "Owner")

  def getDatabaseProps(dbName: String): Map[String, String] = {
    val dbPropsStr = getDatabaseProp(dbName, "Properties")
    val pattern = "\\(([^,]+),([^)]+)\\)".r
    pattern
      .findAllIn(dbPropsStr.drop(1).dropRight(1))
      .matchData
      .map {
        m =>
          val key = m.group(1).trim
          val value = m.group(2).trim
          (key, value)
      }
      .toMap
  }

  test("Paimon DDL with hive catalog: protect managed objects read through an alias during RTAS") {
    sql(s"USE $paimonHiveCatalogName.$hiveDbName")
    val alias = "object_alias"
    val conf = s"spark.sql.catalog.$alias"
    withSparkSQLConf(
      conf -> classOf[SparkCatalog].getName,
      s"$conf.metastore" -> "hive",
      s"$conf.uri" -> PaimonHiveTestBase.hiveUri,
      s"$conf.warehouse" -> tempHiveDBDir.getCanonicalPath
    ) {
      withTable("objects") {
        sql("CREATE TABLE objects USING paimon TBLPROPERTIES ('type' = 'object-table')")
        val objects = paimonCatalog
          .getTable(Identifier.create(hiveDbName, "objects"))
          .asInstanceOf[ObjectTable]
        val directory = new Path(objects.location())
        val file = new Path(directory, "data.txt")
        objects.fileIO().mkdirs(directory)
        objects.fileIO().writeFile(file, "example", false)
        val source = s"SELECT path FROM $alias.$hiveDbName.objects WHERE path = 'data.txt'"
        checkAnswer(sql(source), Row("data.txt"))

        val error = intercept[Exception](sql(s"REPLACE TABLE objects USING paimon AS $source"))
        assert(
          ExceptionUtils
            .findThrowableWithMessage(error, "requires a non-atomic drop-and-create")
            .isPresent,
          error.toString)
        checkAnswer(sql("SELECT path FROM objects WHERE path = 'data.txt'"), Row("data.txt"))
        assert(objects.fileIO().exists(file))
      }
    }
  }

  test("Paimon DDL with hive catalog: self-referencing RTAS rejects a missing scoped branch") {
    assume(gteqSpark3_4)
    val source = s"$paimonHiveCatalogName.$hiveDbName.q"
    withTable(source) {
      sql(s"CREATE TABLE $source (id INT) USING paimon")
      sql(s"INSERT INTO $source VALUES (1), (2)")
      val snapshotQuery =
        s"SELECT max(snapshot_id) FROM $paimonHiveCatalogName.$hiveDbName.`q$$snapshots`"
      val snapshot = sql(snapshotQuery).collect().toSeq

      withSparkSQLConf(s"spark.paimon.$sparkCatalogName.$hiveDbName.q.branch" -> "missing") {
        val e = intercept[Exception] {
          sql(
            s"CREATE OR REPLACE TABLE $sparkCatalogName.$hiveDbName.q USING paimon " +
              s"AS SELECT * FROM $source")
        }
        assert(
          ExceptionUtils
            .findThrowableWithMessage(e, "requires a non-atomic drop-and-create")
            .isPresent ||
            ExceptionUtils
              .findThrowableWithMessage(e, "selects 'missing' for the target")
              .isPresent,
          e.toString
        )
      }

      checkAnswer(sql(s"SELECT * FROM $source"), Row(1) :: Row(2) :: Nil)
      checkAnswer(sql(snapshotQuery), snapshot)
    }
  }

  test(
    "Paimon DDL with hive catalog: RTAS reading a system table in another case keeps the table") {
    spark.sql(s"USE $paimonHiveCatalogName")
    withDatabase("paimon_db") {
      spark.sql("CREATE DATABASE paimon_db")
      withTable("paimon_db.q", "paimon_db.src") {
        spark.sql("CREATE TABLE paimon_db.src (id INT, dt STRING) USING paimon")
        spark.sql("INSERT INTO paimon_db.src VALUES (1, 'a'), (2, 'b'), (3, 'c')")
        spark.sql("CREATE TABLE paimon_db.q (id INT, dt STRING) USING paimon PARTITIONED BY (dt)")
        spark.sql("INSERT INTO paimon_db.q VALUES (1, 'a'), (2, 'b')")

        // The Hive catalog is case-insensitive, so `Q$snapshots` is a system table of `q`.
        val e = intercept[Exception] {
          spark.sql(
            "REPLACE TABLE paimon_db.q AS SELECT * FROM paimon_db.src " +
              "WHERE id <= (SELECT count(*) FROM paimon_db.`Q$snapshots`)")
        }
        assert(
          ExceptionUtils
            .findThrowableWithMessage(e, "requires a non-atomic drop-and-create")
            .isPresent,
          ExceptionUtils.stringifyException(e))

        checkAnswer(
          spark.sql("SELECT * FROM paimon_db.q ORDER BY id"),
          Row(1, "a") :: Row(2, "b") :: Nil)
      }
    }
  }

  test(
    "Paimon DDL with hive catalog: RTAS reading a cached system table at another path keeps it") {
    spark.sql(s"USE $paimonHiveCatalogName")
    withTempDir {
      dir =>
        withDatabase("paimon_db") {
          spark.sql("CREATE DATABASE paimon_db")
          withTable("paimon_db.q", "paimon_db.src") {
            spark.sql("CREATE TABLE paimon_db.src (id INT, dt STRING) USING paimon")
            spark.sql("INSERT INTO paimon_db.src VALUES (1, 'a'), (2, 'b'), (3, 'c')")
            // Its directory, which names system tables such as `q$snapshots`, is not `q`.
            spark.sql(
              "CREATE TABLE paimon_db.q (id INT, dt STRING) USING paimon PARTITIONED BY (dt) " +
                s"LOCATION '${dir.getCanonicalPath}/q_dir'")
            spark.sql("INSERT INTO paimon_db.q VALUES (7, 'a'), (8, 'b')")

            withTempView("s") {
              // A view of a cached DataFrame keeps its plan, so Spark 3.2 and 3.3 use the cache.
              val cached =
                spark.table("paimon_db.`q$snapshots`").select("snapshot_id").cache()
              cached.createOrReplaceTempView("s")
              try {
                val inPlace =
                  if (gteqSpark3_4) "through q$snapshots, which is read after"
                  else "through a cached plan, which is read after"
                for (
                  (partitioning, reason) <- Seq(
                    "" -> "requires a non-atomic drop-and-create",
                    "PARTITIONED BY (dt)" -> inPlace)
                ) {
                  val e = intercept[Exception] {
                    spark.sql(
                      s"REPLACE TABLE paimon_db.q $partitioning AS SELECT * FROM paimon_db.src " +
                        "WHERE id <= (SELECT count(*) FROM s)")
                  }
                  assert(
                    ExceptionUtils.findThrowableWithMessage(e, reason).isPresent,
                    ExceptionUtils.stringifyException(e))
                }
              } finally {
                cached.unpersist()
              }
            }

            checkAnswer(
              spark.sql("SELECT * FROM paimon_db.q ORDER BY id"),
              Row(7, "a") :: Row(8, "b") :: Nil)
          }
        }
    }
  }

  def getTableLocation(tblName: String): String = {
    val tablePropsStr = spark
      .sql(s"DESC TABLE EXTENDED $tblName")
      .filter("col_name == 'Table Properties'")
      .head()
      .getAs[String]("data_type")
    val tableProps = tablePropsStr
      .substring(1, tablePropsStr.length - 1)
      .split(",")
      .map(_.split("="))
      .map { case Array(key, value) => (key, value) }
      .toMap
    tableProps("path").split(":")(1)
  }

  def getActualTableLocation(dbName: String, tblName: String): String = {
    loadTable(dbName, tblName).location().toString.split(':').apply(1)
  }
}

abstract class DefaultDatabaseTestBase extends PaimonHiveTestBase {

  def databaseName(catalogName: String) = s"${catalogName}_test_default_db"

  override protected def sparkConf: SparkConf = {
    super.sparkConf
      .set(s"spark.sql.catalog.paimon.defaultDatabase", databaseName("paimon"))
      .set(s"spark.sql.catalog.$sparkCatalogName.defaultDatabase", databaseName(sparkCatalogName))
      .set(
        s"spark.sql.catalog.$paimonHiveCatalogName.defaultDatabase",
        databaseName(paimonHiveCatalogName))
  }

  test("Paimon DDL with hive catalog: set default database") {
    Seq("paimon", sparkCatalogName, paimonHiveCatalogName).foreach {
      catalogName =>
        val dbName = databaseName(catalogName)
        val tblName = s"${dbName}_tbl"

        sql(s"USE $catalogName")
        sql(s"CREATE DATABASE IF NOT EXISTS default")
        sql(s"CREATE DATABASE IF NOT EXISTS $dbName")
        sql(s"CREATE TABLE $dbName.$tblName (id INT) USING paimon")

        // spark_catalog support default database since spark 3.4
        if (catalogName.equals(sparkCatalogName) && !gteqSpark3_4) {
          checkAnswer(sql("SHOW TABLES").select("tableName"), Seq())
          sql(s"USE $dbName")
        }
        checkAnswer(sql("SHOW TABLES").select("tableName"), Seq(Row(tblName)))

        sql(s"DROP TABLE $tblName")
        sql("USE default")
    }
  }
}
