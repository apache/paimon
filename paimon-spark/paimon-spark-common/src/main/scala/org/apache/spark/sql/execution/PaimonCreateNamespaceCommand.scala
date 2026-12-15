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

import org.apache.paimon.spark.SparkCatalog
import org.apache.paimon.spark.leafnode.PaimonLeafRunnableCommand

import org.apache.spark.sql.{Row, SparkSession}
import org.apache.spark.sql.catalyst.analysis.NamespaceAlreadyExistsException
import org.apache.spark.sql.catalyst.catalog.CatalogUtils
import org.apache.spark.sql.connector.catalog.SupportsNamespaces.{PROP_LOCATION, PROP_OWNER}
import org.apache.spark.sql.internal.StaticSQLConf.WAREHOUSE_PATH
import org.apache.spark.util.Utils

import scala.collection.JavaConverters._

/** Create a stored REST database even when its namespace is already visible as a prefix. */
case class PaimonCreateNamespaceCommand(
    catalog: SparkCatalog,
    namespace: Seq[String],
    ifNotExists: Boolean,
    properties: Map[String, String])
  extends PaimonLeafRunnableCommand {

  override def run(spark: SparkSession): Seq[Row] = {
    val parts = namespace.toArray
    if (ifNotExists && catalog.physicalNamespaceExists(parts)) {
      return Seq.empty
    }
    val metadata = properties.get(PROP_LOCATION) match {
      case Some(location) =>
        require(location.nonEmpty, "Namespace location cannot be empty")
        val path = CatalogUtils.makeQualifiedDBObjectPath(
          spark.sharedState.conf.get(WAREHOUSE_PATH),
          location,
          spark.sharedState.hadoopConf)
        properties + (PROP_LOCATION -> path)
      case None => properties
    }
    try {
      catalog.createNamespace(parts, (metadata + (PROP_OWNER -> Utils.getCurrentUserName())).asJava)
    } catch {
      // Another client may have created the database after our check.
      case _: NamespaceAlreadyExistsException if ifNotExists =>
    }
    Seq.empty
  }
}
