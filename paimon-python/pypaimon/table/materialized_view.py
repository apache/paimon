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

"""Single-node materialized views with explicit full refresh."""

import hashlib
import json
import os
import stat
import tempfile
from contextlib import ExitStack, contextmanager


from pypaimon.schema.schema import Schema
from pypaimon.snapshot.time_travel_util import SCAN_KEYS, TimeTravelUtil


_DEFINITION = 'python.materialized-view.definition'
_SOURCE_SNAPSHOT = 'python.materialized-view.source-snapshot'


class _MaterializedView:
    """Persist a single-table SQL projection with atomic full refresh."""

    def __init__(self, catalog, identifier):
        self.catalog = catalog
        self.identifier = identifier

    @classmethod
    def create(cls, catalog, identifier, query, *, options=None):
        """Create and populate a view. Retry failed population with refresh()."""
        if not isinstance(identifier, str):
            raise TypeError('identifier must be a table name string')
        source, _ = cls._query(query)
        definition = dict(version=3, source=source, query=query,
                          options=cls._options(options))
        definition['source_identity'] = cls._source_identity(catalog.get_table(source))
        encoded = json.dumps(definition)
        view = cls(catalog, identifier)
        with view._read_source(definition) as (reader, snapshot_id):
            catalog.create_table(identifier, Schema.from_pyarrow_schema(
                reader.schema, options={'bucket': '-1', _DEFINITION: encoded}), False)
            target = catalog.get_table(identifier)
            with view._refresh_lock(target):
                view._populate(target, reader, snapshot_id)
        return view

    def refresh(self, *, options=None):
        """Refresh with stored options, or replace them for this call only."""
        table = self.catalog.get_table(self.identifier)
        with self._refresh_lock(table):
            self._refresh(self.catalog.get_table(self.identifier), options)

    def _refresh(self, table, options):
        encoded = table.table_schema.options.get(_DEFINITION)
        if encoded is None:
            raise ValueError('Table is not a Python materialized view')
        definition = json.loads(encoded)
        if definition.get('version') != 3:
            raise ValueError('Unsupported materialized-view definition version')
        if options is not None:
            definition['options'] = self._options(options)
        with self._read_source(definition) as (reader, snapshot_id):
            self._populate(table, reader, snapshot_id)

    @staticmethod
    def _options(options):
        if options is None:
            return {}
        if not isinstance(options, dict) or any(
                not isinstance(k, str) or not isinstance(v, str) for k, v in options.items()):
            raise TypeError('options must map strings to strings')
        if set(options) - set(SCAN_KEYS):
            raise ValueError('Only snapshot selection options are supported')
        if len(options) > 1:
            raise ValueError('Only one snapshot selection option may be set')
        return dict(options)

    @staticmethod
    def _query(query):
        try:
            import sqlglot
            from sqlglot import exp
        except ImportError as error:
            raise ImportError("Install SQL support with pip install 'pypaimon[sql]'") from error
        if not isinstance(query, str) or not query.strip():
            raise ValueError('query must be a nonempty SELECT statement')
        statements = sqlglot.parse(query, read='spark')
        if len(statements) != 1 or not isinstance(statements[0], exp.Select):
            raise ValueError('Only a single-table SELECT projection and filter are supported')
        select = statements[0]
        if any(value for key, value in select.args.items()
               if key not in {'expressions', 'from_', 'where'}):
            raise ValueError('Only a single-table SELECT projection and filter are supported')
        if (len(list(select.find_all(exp.Select))) != 1
                or select.find(exp.AggFunc, exp.Window, exp.Subquery, exp.Star)):
            raise ValueError('Subqueries, aggregates, windows and wildcards are unsupported')
        tables = list(select.find_all(exp.Table))
        if (len(tables) != 1 or not isinstance(tables[0].this, exp.Identifier)
                or not tables[0].db or tables[0].catalog
                or any(value for key, value in tables[0].args.items()
                       if key not in {'this', 'db', 'catalog', 'alias'})):
            raise ValueError('FROM must name one database.table in this catalog')
        table = tables[0]
        if table.args.get('alias') and table.args['alias'].args.get('columns'):
            raise ValueError('Column aliases in FROM are unsupported')
        source = table.db + '.' + table.name
        alias = table.alias or table.name
        for column in select.find_all(exp.Column):
            if column.db or column.catalog:
                if column.db != table.db or column.table != table.name or column.catalog:
                    raise ValueError('Column qualifier must match the source table')
                column.set('db', None)
                column.set('table', exp.to_identifier(alias, quoted=True))
        table.replace(exp.Table(this=exp.to_identifier('_mv_source'),
                                alias=exp.TableAlias(this=exp.to_identifier(alias, quoted=True))))
        return source, select.sql(dialect='postgres')

    @contextmanager
    def _read_source(self, definition):
        from pypaimon.common.json_util import JSON
        from pypaimon.execution.native.table import _native_table
        from pypaimon_rust.datafusion import SQLContext, SQLOptions

        source_name, query = self._query(definition['query'])
        if source_name != definition['source']:
            raise ValueError('Materialized-view source does not match its query')
        source = self.catalog.get_table(source_name)
        if source.primary_keys:
            raise ValueError('Only append and Data Evolution sources are supported')
        if self._source_identity(source) != definition['source_identity']:
            raise ValueError('Source table identity changed; create a new view')
        selected = source.copy_without_time_travel(self._options(definition['options']))
        snapshot = TimeTravelUtil.resolve_snapshot(selected)
        native = _native_table(source).copy_with_pinned_snapshot(
            JSON.to_json(snapshot) if snapshot is not None else None, with_schema=True)
        context = SQLContext()
        if not hasattr(context, 'register_table'):
            raise RuntimeError('Upgrade pypaimon-rust to a version with SQLContext.register_table')
        context.register_table('_mv_source', native)
        restrictions = SQLOptions().with_allow_ddl(False).with_allow_dml(False).with_allow_statements(False)
        reader = context.sql_stream_with_options(query, restrictions)
        try:
            yield reader, snapshot.id if snapshot is not None else None
        finally:
            reader.close()

    @staticmethod
    def _source_identity(table):
        identity = table.catalog_environment.uuid
        if identity is None:
            # Use creation time to distinguish same-name table generations.
            initial = table.schema_manager.get_schema(0)
            if initial is None:
                raise ValueError('Cannot establish source table identity')
            identity = str(initial.time_millis)
        return dict(location=table.table_path, uuid=identity,
                    branch=str(table.identifier))

    @staticmethod
    @contextmanager
    def _refresh_lock(table):
        """Lock by destination on this host/user, using a shared temp directory.

        Never unlink the file: another process may already have its inode open.
        """
        try:
            import fcntl
        except ImportError:
            raise NotImplementedError('Single-node refresh locking requires POSIX flock')
        directory = os.path.join(tempfile.gettempdir(), 'pypaimon-mv-' + str(os.getuid()))
        os.makedirs(directory, mode=0o700, exist_ok=True)
        info = os.lstat(directory)
        if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o077:
            raise ValueError('Refresh lock directory must be private to the current user')
        path = table.table_path
        if '://' not in path:
            path = os.path.realpath(path)
        key = hashlib.sha256(path.encode('utf-8')).hexdigest()
        descriptor = os.open(os.path.join(directory, key),
                             os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
        try:
            try:
                fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                raise RuntimeError('A refresh is already running for this destination')
            yield
        finally:
            os.close(descriptor)

    def _populate(self, table, reader, snapshot_id):
        from pypaimon.schema.arrow_schema import read_arrow_schema
        expected = read_arrow_schema(table.fields)
        actual = reader.schema
        if not actual.equals(expected, check_metadata=False):
            raise ValueError('Materialized-view result schema changed; create a new view')
        builder = table.new_batch_write_builder().overwrite()
        with ExitStack() as resources:
            writer = builder.new_write()
            resources.callback(writer.close)
            commit = builder.new_commit()
            resources.callback(commit.close)
            for batch in reader:
                writer.write_arrow(batch)
            commit.commit(writer.prepare_commit(), snapshot_properties={
                _SOURCE_SNAPSHOT: str(snapshot_id) if snapshot_id is not None else 'empty'})
