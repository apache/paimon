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

package org.apache.paimon.flink.procedure;

import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.utils.StringUtils;
import org.apache.paimon.view.View;
import org.apache.paimon.view.ViewChange;

import org.apache.flink.table.annotation.ArgumentHint;
import org.apache.flink.table.annotation.DataTypeHint;
import org.apache.flink.table.annotation.ProcedureHint;
import org.apache.flink.table.procedure.ProcedureContext;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;

import static org.apache.paimon.flink.FlinkCatalog.DIALECT;

/**
 * alter view procedure. Usage:
 *
 * <pre><code>
 *  -- NOTE: use '' as placeholder for optional arguments
 *
 *  -- add dialect in the view
 *  CALL sys.alter_view_dialect('view_identifier', 'add', 'flink', 'query')
 *  CALL sys.alter_view_dialect(`view` => 'view_identifier', `action` => 'add', `query` => 'query')
 *
 *  -- update dialect in the view
 *  CALL sys.alter_view_dialect('view_identifier', 'update', 'flink', 'query')
 *  CALL sys.alter_view_dialect(`view` => 'view_identifier', `action` => 'update', `query` => 'query')
 *
 *  -- drop dialect in the view
 *  CALL sys.alter_view_dialect('view_identifier', 'drop', 'flink')
 *  CALL sys.alter_view_dialect(`view` => 'view_identifier', `action` => 'drop')
 *
 * </code></pre>
 */
public class AlterViewDialectProcedure extends ProcedureBase {

    private static final String SPARK_DIALECT = "spark";

    private static final String SPARK_REFERRED_CATALOGS = "spark.view.referred-catalogs";

    private static final String SPARK_DEFAULT_REFERRED_CATALOGS =
            "spark.view.default-referred-catalogs";

    @ProcedureHint(
            argument = {
                @ArgumentHint(name = "view", type = @DataTypeHint("STRING")),
                @ArgumentHint(name = "action", type = @DataTypeHint("STRING")),
                @ArgumentHint(name = "engine", type = @DataTypeHint("STRING"), isOptional = true),
                @ArgumentHint(name = "query", type = @DataTypeHint("STRING"), isOptional = true)
            })
    public String[] call(
            ProcedureContext procedureContext,
            String view,
            String action,
            String engine,
            String query)
            throws Catalog.ViewNotExistException, Catalog.DialectAlreadyExistException,
                    Catalog.DialectNotExistException {
        Identifier identifier = Identifier.fromString(view);
        ViewChange viewChange;
        String dialect = StringUtils.isNullOrWhitespaceOnly(engine) ? DIALECT : engine;
        switch (action) {
            case "add":
                {
                    if (StringUtils.isNullOrWhitespaceOnly(query)) {
                        throw new IllegalArgumentException("query is required for add action.");
                    }
                    viewChange = ViewChange.addDialect(dialect, query);
                    break;
                }
            case "update":
                {
                    if (StringUtils.isNullOrWhitespaceOnly(query)) {
                        throw new IllegalArgumentException("query is required for update action.");
                    }
                    viewChange = ViewChange.updateDialect(dialect, query);
                    break;
                }
            case "drop":
                {
                    viewChange = ViewChange.dropDialect(dialect);
                    break;
                }
            default:
                {
                    throw new IllegalArgumentException("Unsupported action: " + action);
                }
        }
        List<ViewChange> changes = new ArrayList<>();
        changes.add(viewChange);
        if (SPARK_DIALECT.equals(dialect)) {
            changes.addAll(
                    sparkReferredCatalogsChanges(catalog.getView(identifier), action, query));
        }
        catalog.alterView(identifier, changes, false);
        return new String[] {"Success"};
    }

    /**
     * Spark records the catalogs its query names, which this procedure cannot parse. A new Spark
     * query removes the record, so that Spark takes the catalogs registered when the view is read,
     * and keeps that of the default query apart. Identical SQL keeps its binding. Dropping the
     * Spark override or returning to the default SQL restores the default query's record.
     */
    private static List<ViewChange> sparkReferredCatalogsChanges(
            View view, String action, String query) {
        Map<String, String> options =
                view.options() == null ? Collections.emptyMap() : view.options();
        String recorded = options.get(SPARK_REFERRED_CATALOGS);
        String saved = options.get(SPARK_DEFAULT_REFERRED_CATALOGS);
        String currentQuery = view.query(SPARK_DIALECT);
        boolean dropping = "drop".equals(action);
        if (!dropping && query.equals(currentQuery)) {
            return Collections.emptyList();
        }
        boolean defaultApplies = currentQuery.equals(view.query());
        List<ViewChange> changes = new ArrayList<>();
        if (dropping || query.equals(view.query())) {
            if (saved != null) {
                changes.add(ViewChange.setOption(SPARK_REFERRED_CATALOGS, saved));
                changes.add(ViewChange.removeOption(SPARK_DEFAULT_REFERRED_CATALOGS));
            } else if (!defaultApplies && recorded != null) {
                changes.add(ViewChange.removeOption(SPARK_REFERRED_CATALOGS));
            }
            return changes;
        }
        if (recorded != null) {
            if (saved == null && defaultApplies) {
                changes.add(ViewChange.setOption(SPARK_DEFAULT_REFERRED_CATALOGS, recorded));
            }
            changes.add(ViewChange.removeOption(SPARK_REFERRED_CATALOGS));
        }
        return changes;
    }

    @Override
    public String identifier() {
        return "alter_view_dialect";
    }
}
