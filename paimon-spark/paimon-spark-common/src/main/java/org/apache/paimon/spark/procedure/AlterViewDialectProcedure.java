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

package org.apache.paimon.spark.procedure;

import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.spark.SparkCatalog;
import org.apache.paimon.spark.catalog.SupportView;
import org.apache.paimon.spark.catalog.WithPaimonCatalog;
import org.apache.paimon.spark.catalyst.analysis.PaimonViewResolver$;
import org.apache.paimon.utils.StringUtils;
import org.apache.paimon.view.ViewChange;

import org.apache.paimon.shade.guava30.com.google.common.collect.ImmutableList;

import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.catalyst.expressions.GenericInternalRow;
import org.apache.spark.sql.connector.catalog.TableCatalog;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.Metadata;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;

import java.util.List;

import static org.apache.spark.sql.types.DataTypes.StringType;

/**
 * alter view dialect procedure. Usage:
 *
 * <pre><code>
 *  -- NOTE: use '' as placeholder for optional arguments
 *
 *  -- add dialect in the view
 *  CALL sys.alter_view_dialect('view_identifier', 'add', 'spark', 'query')
 *  CALL sys.alter_view_dialect(`view` => 'view_identifier', `action` => 'add', `query` => 'query')
 *
 *  -- update dialect in the view
 *  CALL sys.alter_view_dialect('view_identifier', 'update', 'spark', 'query')
 *  CALL sys.alter_view_dialect(`view` => 'view_identifier', `action` => 'update', `query` => 'query')
 *
 *  -- drop dialect in the view
 *  CALL sys.alter_view_dialect('view_identifier', 'drop', 'spark')
 *  CALL sys.alter_view_dialect(`view` => 'view_identifier', `action` => 'drop')
 *
 * </code></pre>
 */
public class AlterViewDialectProcedure extends BaseProcedure {

    private static final ProcedureParameter[] PARAMETERS =
            new ProcedureParameter[] {
                ProcedureParameter.required("view", StringType),
                ProcedureParameter.required("action", StringType),
                ProcedureParameter.optional("engine", StringType),
                ProcedureParameter.optional("query", StringType)
            };

    private static final StructType OUTPUT_TYPE =
            new StructType(
                    new StructField[] {
                        new StructField("result", DataTypes.BooleanType, true, Metadata.empty())
                    });

    protected AlterViewDialectProcedure(TableCatalog tableCatalog) {
        super(tableCatalog);
    }

    @Override
    public ProcedureParameter[] parameters() {
        return PARAMETERS;
    }

    @Override
    public StructType outputType() {
        return OUTPUT_TYPE;
    }

    @Override
    public InternalRow[] call(InternalRow args) {
        WithPaimonCatalog sparkCatalog = (WithPaimonCatalog) tableCatalog();
        Catalog paimonCatalog = sparkCatalog.paimonCatalog();
        org.apache.spark.sql.connector.catalog.Identifier ident =
                toIdentifier(args.getString(0), PARAMETERS[0].name());
        Identifier view = sparkCatalog.toPaimonIdentifier(ident);
        String dialect =
                ((GenericInternalRow) args).genericGet(2) == null
                                || StringUtils.isNullOrWhitespaceOnly(args.getString(2))
                        ? SupportView.DIALECT
                        : args.getString(2);
        String query = ((GenericInternalRow) args).genericGet(3) == null ? null : args.getString(3);
        String action = args.getString(1);
        switch (action) {
            case "add":
            case "update":
                if (StringUtils.isNullOrWhitespaceOnly(query)) {
                    throw new IllegalArgumentException(
                            "query is required for " + action + " action.");
                }
                break;
            case "drop":
                break;
            default:
                {
                    throw new IllegalArgumentException("Unsupported action: " + action);
                }
        }
        List<ViewChange> changes;
        if (SupportView.DIALECT.equals(dialect)
                && sparkCatalog instanceof SparkCatalog
                && ((SparkCatalog) sparkCatalog).supportsNestedNamespaces()) {
            changes =
                    PaimonViewResolver$.MODULE$.dialectChanges(
                            spark(), (SparkCatalog) sparkCatalog, ident, query, action);
        } else if ("drop".equals(action)) {
            changes = ImmutableList.of(ViewChange.dropDialect(dialect));
        } else {
            changes =
                    ImmutableList.of(
                            "add".equals(action)
                                    ? ViewChange.addDialect(dialect, query)
                                    : ViewChange.updateDialect(dialect, query));
        }
        try {
            paimonCatalog.alterView(view, changes, false);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
        return new InternalRow[] {newInternalRow(true)};
    }

    public static ProcedureBuilder builder() {
        return new BaseProcedure.Builder<AlterViewDialectProcedure>() {
            @Override
            public AlterViewDialectProcedure doBuild() {
                return new AlterViewDialectProcedure(tableCatalog());
            }
        };
    }

    @Override
    public String description() {
        return "AlterViewDialectProcedure";
    }
}
