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

package org.apache.paimon.spark

import org.apache.paimon.table.FileStoreTable

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.connector.catalog.{Identifier, StagingTableCatalog}

/** The version-specific Catalyst planner for compound materialized view definitions. */
trait SparkMaterializedViewPlanner {

  def analyze(
      spark: SparkSession,
      catalog: String,
      namespace: Seq[String],
      parsed: LogicalPlan): (LogicalPlan, Seq[Seq[String]])

  def preferIncrementalQuery(plan: LogicalPlan): Boolean = false

  def withAggregateState(plan: LogicalPlan, creating: Boolean): LogicalPlan = plan

  def bind(
      spark: SparkSession,
      plan: LogicalPlan,
      catalog: StagingTableCatalog,
      identifier: Identifier,
      creating: Boolean): FileStoreTable => Unit
}
