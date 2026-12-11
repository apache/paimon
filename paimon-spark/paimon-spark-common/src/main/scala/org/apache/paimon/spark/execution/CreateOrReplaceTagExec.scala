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

package org.apache.paimon.spark.execution

import org.apache.paimon.spark.SparkTable
import org.apache.paimon.spark.catalyst.plans.logical.TagOptions
import org.apache.paimon.spark.leafnode.PaimonLeafV2CommandExec
import org.apache.paimon.table.FileStoreTable

import org.apache.spark.internal.Logging
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.Attribute
import org.apache.spark.sql.connector.catalog.{Identifier, TableCatalog}

case class CreateOrReplaceTagExec(
    catalog: TableCatalog,
    ident: Identifier,
    tagName: String,
    tagOptions: TagOptions,
    create: Boolean,
    replace: Boolean,
    ifNotExists: Boolean)
  extends PaimonLeafV2CommandExec
  with Logging {

  override protected def run(): Seq[InternalRow] = {
    catalog.loadTable(ident) match {
      case SparkTable(paimonTable: FileStoreTable) =>
        val tagExists = paimonTable.tagManager().tagExists(tagName)
        val timeRetained = tagOptions.timeRetained.orNull
        val snapshotIdOpt = tagOptions.snapshotId

        if ((create || replace) && !tagExists) {
          (snapshotIdOpt, tagOptions.timeRetained) match {
            case (Some(snapshotId), Some(retained)) =>
              paimonTable.createTag(tagName, snapshotId, retained)
            case (Some(snapshotId), None) => paimonTable.createTag(tagName, snapshotId)
            case (None, Some(retained)) => paimonTable.createTag(tagName, retained)
            case (None, None) => paimonTable.createTag(tagName)
          }
        } else if (replace) {
          // CREATE OR REPLACE TAG without RETAIN keeps the existing tag's retention, so
          // re-running the same statement does not turn an expiring tag into a permanent one.
          val replaceRetained =
            if (create && tagOptions.timeRetained.isEmpty) {
              paimonTable.tagManager().getOrThrow(tagName).getTagTimeRetained
            } else {
              timeRetained
            }
          if (snapshotIdOpt.isDefined) {
            paimonTable.replaceTag(tagName, snapshotIdOpt.get, replaceRetained)
          } else {
            paimonTable.replaceTag(tagName, null, replaceRetained)
          }
        } else {
          if (ifNotExists) {
            logInfo(s"Tag $tagName is exists, skip creating tag.")
          } else {
            throw new RuntimeException(s"Tag $tagName is exists.")
          }
        }
      case t =>
        throw new UnsupportedOperationException(s"Unsupported table : $t")
    }
    Nil
  }

  override def output: Seq[Attribute] = Nil
}
