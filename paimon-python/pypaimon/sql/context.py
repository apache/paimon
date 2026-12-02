# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

"""SQL entry point with single-node materialized-view refresh."""

import re


class SQLContext:
    def __init__(self, **kwargs):
        from pypaimon_rust.datafusion import SQLContext as NativeContext
        self._native = NativeContext(**kwargs)
        self._catalogs = {}
        self._scan_options = {}

    def __getattr__(self, name):
        return getattr(self._native, name)

    def register_catalog(self, catalog_name, catalog_options, default_database=None):
        self._native.register_catalog(catalog_name, catalog_options, default_database)
        self._catalogs[catalog_name] = dict(catalog_options)

    @staticmethod
    def _materialized_statement(sql):
        # Leave ordinary queries on the native path without another parser pass.
        prefix = r'(?is)^\s*(?:(?:--[^\n]*(?:\n|$)|/\*.*?\*/)\s*)*(CREATE|REFRESH)\b'
        if not re.match(prefix, sql):
            return None
        import sqlglot
        from sqlglot import exp
        try:
            statements = sqlglot.parse(sql, read='spark')
        except sqlglot.errors.ParseError:
            return None
        materialized = [s for s in statements if (
            isinstance(s, exp.Create) and s.find(exp.MaterializedProperty)
            or isinstance(s, exp.Refresh) and s.args.get('kind') == 'MATERIALIZED VIEW')]
        if not materialized:
            return None
        if len(statements) != 1:
            raise ValueError('Execute one materialized-view statement at a time')
        from sqlglot.optimizer.normalize_identifiers import normalize_identifiers
        return normalize_identifiers(materialized[0], dialect='postgres')

    def _resolve(self, table):
        from sqlglot import exp
        if not isinstance(table, exp.Table) or not isinstance(table.this, exp.Identifier):
            raise ValueError('Expected a table name')
        settings = {row['name']: row['value'] for batch in self._native.sql('SHOW ALL')
                    for row in batch.to_pylist()}
        current_catalog = settings['datafusion.catalog.default_catalog']
        current_database = settings['datafusion.catalog.default_schema']
        catalog = table.catalog or current_catalog
        database = table.db or current_database
        if catalog not in self._catalogs:
            raise ValueError('Register the source and destination catalog before creating a view')
        return catalog, database + '.' + table.name

    def _execute_materialized(self, statement):
        from sqlglot import exp
        from pypaimon.catalog.catalog_factory import CatalogFactory
        from pypaimon.snapshot.time_travel_util import SCAN_KEYS
        from pypaimon.table.materialized_view import _MaterializedView

        name, identifier = self._resolve(statement.this)
        catalog = CatalogFactory.create(self._catalogs[name])
        if isinstance(statement, exp.Refresh):
            _MaterializedView(catalog, identifier).refresh()
            return
        if (statement.args.get('kind') != 'VIEW'
                or any(value for key, value in statement.args.items()
                       if key not in {'this', 'kind', 'expression', 'properties'})
                or len(statement.args['properties'].expressions) != 1):
            raise ValueError('Only CREATE MATERIALIZED VIEW name AS SELECT is supported')
        query = statement.expression
        if not isinstance(query, exp.Select):
            raise ValueError('Expected a single-table SELECT')
        for table in query.find_all(exp.Table):
            source_catalog, source_name = self._resolve(table)
            if source_catalog != name:
                raise ValueError('Source and destination must use the same catalog')
            table.set('catalog', None)
            table.set('db', exp.to_identifier(source_name.rsplit('.', 1)[0], quoted=True))
        for column in query.find_all(exp.Column):
            if column.catalog:
                if column.catalog != name:
                    raise ValueError('Column qualifier must match the source catalog')
                column.set('catalog', None)
        options = {k: v for k, v in self._scan_options.items() if k in SCAN_KEYS}
        _MaterializedView.create(catalog, identifier, query.sql(dialect='spark'), options=options)

    def _execute_native(self, method, sql, *args):
        result = getattr(self._native, method)(sql, *args)
        # Remember only successful session selectors for future refreshes.
        # Query execution and validation remain owned by the native context.
        prefix = r'(?is)^\s*(?:SET\b|RESET\b|--|/\*)'
        if not re.match(prefix, sql):
            return result
        from sqlglot.tokens import Tokenizer, TokenType
        tokens = Tokenizer().tokenize(sql)
        if not tokens or tokens[0].text.upper() not in {'SET', 'RESET'}:
            return result
        from pypaimon.snapshot.time_travel_util import SCAN_KEYS
        action = tokens[0].text.upper()
        tail = [token for token in tokens[1:] if token.token_type != TokenType.SEMICOLON]
        if action == 'SET' and tail and tail[0].text.upper() in {'LOCAL', 'SESSION'}:
            tail = tail[1:]
        split = next((i for i, token in enumerate(tail)
                      if token.text == '=' or token.text.upper() == 'TO'), len(tail))
        key = ''.join(token.text for token in tail[:split])
        if key.startswith('paimon.') and key[7:] in SCAN_KEYS:
            if action == 'RESET':
                self._scan_options.pop(key[7:], None)
            elif split + 1 < len(tail):
                value = sql[tail[split + 1].start:tail[-1].end + 1]
                self._scan_options[key[7:]] = value[1:-1] if value.startswith("'") else value
        return result

    def sql(self, sql):
        statement = self._materialized_statement(sql)
        if statement is None:
            return self._execute_native('sql', sql)
        self._execute_materialized(statement)
        return self._native.sql("SELECT 'OK' AS result")

    def sql_stream(self, sql):
        statement = self._materialized_statement(sql)
        if statement is None:
            return self._execute_native('sql_stream', sql)
        self._execute_materialized(statement)
        return self._native.sql_stream("SELECT 'OK' AS result")

    def sql_with_options(self, sql, options):
        if self._materialized_statement(sql) is not None:
            raise ValueError('Materialized-view commands require sql() or sql_stream()')
        return self._execute_native('sql_with_options', sql, options)

    def sql_stream_with_options(self, sql, options):
        if self._materialized_statement(sql) is not None:
            raise ValueError('Materialized-view commands require sql() or sql_stream()')
        return self._execute_native('sql_stream_with_options', sql, options)
