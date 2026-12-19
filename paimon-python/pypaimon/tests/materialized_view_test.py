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

import json
from unittest.mock import patch

import pyarrow as pa
import pytest

from pypaimon import CatalogFactory, Schema
from pypaimon.table.materialized_view import _MaterializedView as MaterializedView, _DEFINITION


@pytest.fixture(params=[False, True], ids=['append', 'data-evolution'])
def catalog(tmp_path, request):
    catalog = CatalogFactory.create({'warehouse': str(tmp_path)})
    catalog.create_database('db', False)
    options = {'bucket': '-1'}
    if request.param:
        options.update({'data-evolution.enabled': 'true', 'row-tracking.enabled': 'true'})
    catalog.create_table('db.source', Schema.from_pyarrow_schema(pa.schema([
        ('id', pa.int64()), ('x', pa.float32()), ('y', pa.float32())]), options=options), False)
    return catalog


def write(catalog, rows, overwrite=False):
    table = catalog.get_table('db.source')
    builder = table.new_batch_write_builder()
    if overwrite:
        builder.overwrite()
    writer = builder.new_write()
    commit = builder.new_commit()
    try:
        writer.write_arrow(pa.Table.from_pylist(rows, schema=pa.schema([
            ('id', pa.int64()), ('x', pa.float32()), ('y', pa.float32())])))
        commit.commit(writer.prepare_commit())
    finally:
        writer.close()
        commit.close()


def rows(catalog, name='db.view'):
    builder = catalog.get_table(name).new_read_builder()
    return sorted(builder.new_read().to_arrow(builder.new_scan().plan().splits()).to_pylist(),
                  key=lambda row: row['id'])


def create(catalog, **kwargs):
    return MaterializedView.create(
        catalog, 'db.view', 'SELECT id, ARRAY[x, y] AS pose FROM db.source', **kwargs)


def test_reopen_refresh_and_null_array_elements(catalog):
    write(catalog, [{'id': 1, 'x': 2, 'y': None}])
    create(catalog)
    assert rows(catalog) == [{'id': 1, 'pose': [2.0, None]}]
    write(catalog, [{'id': 2, 'x': 4, 'y': 5}])
    assert len(rows(catalog)) == 1
    MaterializedView(catalog, 'db.view').refresh()
    assert rows(catalog) == [{'id': 1, 'pose': [2.0, None]}, {'id': 2, 'pose': [4.0, 5.0]}]
    target = catalog.get_table('db.view')
    assert 'ARRAY[x, y]' in json.loads(target.table_schema.options[_DEFINITION])['query']


def test_filter_full_refresh_removes_previous_rows(catalog):
    write(catalog, [{'id': 1, 'x': 2, 'y': 3}, {'id': 2, 'x': 4, 'y': 5}])
    view = MaterializedView.create(catalog, 'db.view',
                                   'SELECT id, ARRAY[x, y] AS pose FROM db.source WHERE id = 1')
    assert rows(catalog) == [{'id': 1, 'pose': [2.0, 3.0]}]
    write(catalog, [{'id': 2, 'x': 4, 'y': 5}], overwrite=True)
    view.refresh()
    assert rows(catalog) == []


def test_empty_source_can_be_refreshed(catalog):
    view = create(catalog)
    assert rows(catalog) == []
    write(catalog, [{'id': 1, 'x': 2, 'y': 3}])
    view.refresh()
    assert rows(catalog) == [{'id': 1, 'pose': [2.0, 3.0]}]


def test_reader_failure_preserves_old_result_and_progress(catalog):
    write(catalog, [{'id': 1, 'x': 2, 'y': 3}])
    view = create(catalog)
    before = catalog.get_table('db.view').snapshot_manager().get_latest_snapshot()
    write(catalog, [{'id': 2, 'x': 4, 'y': 5}])
    from contextlib import contextmanager
    original = MaterializedView._read_source

    class FailingReader:
        def __init__(self, reader):
            self.reader = reader
            self.schema = reader.schema

        def __iter__(self):
            yield from self.reader
            raise IOError('injected source failure')

    @contextmanager
    def failing_source(view, definition):
        with original(view, definition) as reader:
            yield FailingReader(reader)

    with patch.object(MaterializedView, '_read_source', failing_source):
        with pytest.raises(IOError, match='injected'):
            view.refresh()
    after = catalog.get_table('db.view').snapshot_manager().get_latest_snapshot()
    assert after.id == before.id
    assert after.properties == before.properties
    assert rows(catalog) == [{'id': 1, 'pose': [2.0, 3.0]}]
    view.refresh()
    assert len(rows(catalog)) == 2


def test_refresh_uses_one_sql_read_view(catalog):
    write(catalog, [{'id': 1, 'x': 2, 'y': 3}])
    original = MaterializedView._populate

    def concurrent_append(view, table, reader):
        write(catalog, [{'id': 2, 'x': 4, 'y': 5}])
        original(view, table, reader)

    with patch.object(MaterializedView, '_populate', concurrent_append):
        create(catalog)
    assert rows(catalog) == [{'id': 1, 'pose': [2.0, 3.0]}]
    assert len(rows(catalog, 'db.source')) == 2


def test_create_never_overwrites_existing_table(catalog):
    write(catalog, [{'id': 1, 'x': 2, 'y': 3}])
    create(catalog)
    with pytest.raises(Exception):
        create(catalog)
    assert rows(catalog) == [{'id': 1, 'pose': [2.0, 3.0]}]


def test_plain_table_cannot_be_refreshed(catalog):
    with pytest.raises(ValueError, match='not a Python materialized view'):
        MaterializedView(catalog, 'db.source').refresh()


def test_invalid_sql_does_not_create_target(catalog):
    with pytest.raises(Exception, match='missing'):
        MaterializedView.create(catalog, 'db.view', 'SELECT missing FROM db.source')
    assert 'view' not in catalog.list_tables('db')


def test_variant_extraction_and_array_order(catalog):
    from pypaimon.data.generic_variant import GenericVariant
    schema = pa.schema([('id', pa.int64()), ('payload', GenericVariant.to_arrow_array([]).type)])
    catalog.create_table('db.variant', Schema.from_pyarrow_schema(schema), False)
    builder = catalog.get_table('db.variant').new_batch_write_builder()
    writer, commit = builder.new_write(), builder.new_commit()
    try:
        writer.write_arrow(pa.table({
            'id': [1, 2],
            'payload': GenericVariant.to_arrow_array([
                GenericVariant.from_python({'joint.x': 1.25, 'joint.y': 2.5}),
                GenericVariant.from_python({'joint.y': 3})]),
        }, schema=schema))
        commit.commit(writer.prepare_commit())
    finally:
        writer.close()
        commit.close()
    MaterializedView.create(catalog, 'db.view', """
        SELECT id, ARRAY[
            TRY_VARIANT_GET(payload, '$["joint.y"]', 'float'),
            TRY_VARIANT_GET(payload, '$["joint.x"]', 'float')
        ] AS pose FROM db.variant
    """)
    assert rows(catalog) == [{'id': 1, 'pose': [2.5, 1.25]}, {'id': 2, 'pose': [3.0, None]}]


def test_projection_only(catalog):
    write(catalog, [{'id': 1, 'x': 2, 'y': 3}])
    MaterializedView.create(catalog, 'db.view', 'SELECT id, x AS value FROM db.source')
    assert rows(catalog) == [{'id': 1, 'value': 2.0}]


def test_commit_failure_preserves_previous_snapshot(catalog):
    from pypaimon.write.table_commit import BatchTableCommit
    write(catalog, [{'id': 1, 'x': 2, 'y': 3}])
    view = create(catalog)
    before = catalog.get_table('db.view').snapshot_manager().get_latest_snapshot().id
    write(catalog, [{'id': 2, 'x': 4, 'y': 5}])
    with patch.object(BatchTableCommit, 'commit', side_effect=IOError('before publication')):
        with pytest.raises(IOError, match='before publication'):
            view.refresh()
    assert catalog.get_table('db.view').snapshot_manager().get_latest_snapshot().id == before
    assert rows(catalog) == [{'id': 1, 'pose': [2.0, 3.0]}]
    view.refresh()
    assert len(rows(catalog)) == 2


def test_result_schema_change_rejected(catalog):
    from pypaimon.schema.schema_change import SchemaChange
    from pypaimon.schema.data_types import AtomicType
    write(catalog, [{'id': 1, 'x': 2, 'y': 3}])
    view = MaterializedView.create(catalog, 'db.view', 'SELECT id, x FROM db.source')
    catalog.alter_table('db.source', [SchemaChange.update_column_type('x', AtomicType('DOUBLE'))], False)
    # Commit with the new schema, so the refresh resolves the changed snapshot schema.
    table = catalog.get_table('db.source')
    builder = table.new_batch_write_builder()
    writer, commit = builder.new_write(), builder.new_commit()
    try:
        writer.write_arrow(pa.table({'id': [2], 'x': [4.0], 'y': pa.array([5.0], type=pa.float32())}))
        commit.commit(writer.prepare_commit())
    finally:
        writer.close()
        commit.close()
    with pytest.raises(ValueError, match='schema changed'):
        view.refresh()
    assert rows(catalog) == [{'id': 1, 'x': 2.0}]


def test_frozen_snapshot_survives_new_commits_and_reopen(catalog):
    write(catalog, [{'id': 1, 'x': 2, 'y': 3}])
    view = create(catalog, options={'scan.snapshot-id': '1'})
    write(catalog, [{'id': 2, 'x': 4, 'y': 5}], overwrite=True)
    MaterializedView(catalog, 'db.view').refresh()
    assert rows(catalog) == [{'id': 1, 'pose': [2.0, 3.0]}]
    assert view.identifier == 'db.view'


def test_tag_is_resolved_again_on_each_refresh(catalog):
    write(catalog, [{'id': 1, 'x': 2, 'y': 3}])
    source = catalog.get_table('db.source')
    source.create_tag('training', 1)
    view = create(catalog, options={'scan.tag-name': 'training'})
    write(catalog, [{'id': 2, 'x': 4, 'y': 5}])
    source.replace_tag('training', 2)
    view.refresh()
    assert rows(catalog) == [{'id': 1, 'pose': [2.0, 3.0]}, {'id': 2, 'pose': [4.0, 5.0]}]


def test_retained_tag_without_snapshot_file(catalog):
    import os
    write(catalog, [{'id': 1, 'x': 2, 'y': 3}])
    source = catalog.get_table('db.source')
    source.create_tag('training', 1)
    view = create(catalog, options={'scan.tag-name': 'training'})
    write(catalog, [{'id': 2, 'x': 4, 'y': 5}])
    os.unlink(os.path.join(source.snapshot_manager().snapshot_dir, 'snapshot-1'))
    view.refresh()
    assert rows(catalog) == [{'id': 1, 'pose': [2.0, 3.0]}]


def test_missing_frozen_snapshot_does_not_fall_back_to_latest(catalog):
    import os
    write(catalog, [{'id': 1, 'x': 2, 'y': 3}])
    view = create(catalog, options={'scan.snapshot-id': '1'})
    write(catalog, [{'id': 2, 'x': 4, 'y': 5}])
    source = catalog.get_table('db.source')
    os.unlink(os.path.join(source.snapshot_manager().snapshot_dir, 'snapshot-1'))
    with pytest.raises(ValueError, match="does not exist"):
        view.refresh()
    assert rows(catalog) == [{'id': 1, 'pose': [2.0, 3.0]}]


def test_concurrent_refresh_rejected_across_handles(catalog):
    create(catalog)
    with MaterializedView._refresh_lock(catalog.get_table('db.view')):
        with pytest.raises(RuntimeError, match='already running'):
            MaterializedView(catalog, 'db.view').refresh()
    MaterializedView(catalog, 'db.view').refresh()


def test_concurrent_refresh_rejected_across_processes(catalog):
    import subprocess
    import sys
    create(catalog)
    table = catalog.get_table('db.view')
    script = '''
import sys
from pypaimon import CatalogFactory
from pypaimon.table.materialized_view import _MaterializedView as MaterializedView
c = CatalogFactory.create({'warehouse': sys.argv[1]})
try:
    MaterializedView(c, 'db.view').refresh()
except RuntimeError as error:
    assert 'already running' in str(error)
else:
    raise AssertionError('concurrent refresh was admitted')
'''
    import os
    warehouse = os.path.dirname(os.path.dirname(table.table_path))
    with MaterializedView._refresh_lock(table):
        result = subprocess.run([sys.executable, '-c', script, warehouse],
                                capture_output=True, text=True, timeout=20)
        assert result.returncode == 0, result.stderr


@pytest.mark.parametrize('options', [
    {'scan.snapshot-id': True}, {'scan.snapshot-id': '0'},
    {'scan.snapshot-id': '-1'}, {'scan.tag-name': ''},
    {'scan.snapshot-id': '1', 'scan.tag-name': 'training'},
    {'token': 'must-not-persist'},
])
def test_invalid_selection(catalog, options):
    with pytest.raises((ValueError, TypeError)):
        create(catalog, options=options)
    assert 'view' not in catalog.list_tables('db')


def test_source_recreated_under_same_name_is_rejected(catalog):
    import time
    write(catalog, [{'id': 1, 'x': 2, 'y': 3}])
    view = create(catalog, options={'scan.snapshot-id': '1'})
    schema = catalog.get_table('db.source').table_schema
    catalog.drop_table('db.source', False)
    time.sleep(0.002)  # Filesystem table generation uses the creation timestamp.
    catalog.create_table('db.source', Schema(fields=schema.fields, options=schema.options), False)
    write(catalog, [{'id': 2, 'x': 4, 'y': 5}])
    with pytest.raises(ValueError, match='identity changed'):
        view.refresh()
    assert rows(catalog) == [{'id': 1, 'pose': [2.0, 3.0]}]


def test_refresh_options_are_call_local(catalog):
    write(catalog, [{'id': 1, 'x': 2, 'y': 3}])
    source = catalog.get_table('db.source')
    source.create_tag('training', 1)
    options = {'scan.tag-name': 'training'}
    view = create(catalog, options=options)
    options['scan.tag-name'] = 'absent'
    write(catalog, [{'id': 2, 'x': 4, 'y': 5}])
    view.refresh(options={})
    assert len(rows(catalog)) == 2
    MaterializedView(catalog, 'db.view').refresh()
    assert rows(catalog) == [{'id': 1, 'pose': [2.0, 3.0]}]


def test_tag_retarget_during_refresh_does_not_change_captured_view(catalog):
    write(catalog, [{'id': 1, 'x': 2, 'y': 3}])
    write(catalog, [{'id': 2, 'x': 4, 'y': 5}])
    source = catalog.get_table('db.source')
    source.create_tag('training', 1)
    original = MaterializedView._populate

    def retarget(view, table, reader):
        source.replace_tag('training', 2)
        original(view, table, reader)

    with patch.object(MaterializedView, '_populate', retarget):
        view = create(catalog, options={'scan.tag-name': 'training'})
    assert rows(catalog) == [{'id': 1, 'pose': [2.0, 3.0]}]
    view.refresh()
    assert len(rows(catalog)) == 2


@pytest.mark.parametrize('query', [
    'DELETE FROM db.source',
    'SELECT id FROM db.source; SELECT id FROM db.source',
    'SELECT id FROM db.source JOIN db.source b ON source.id=b.id',
    'SELECT COUNT(id) FROM db.source',
    'SELECT id FROM db.source LIMIT 1',
    'SELECT id FROM db.source ORDER BY id',
    'SELECT DISTINCT id FROM db.source',
    'SELECT id FROM (SELECT id FROM db.source)',
    'SELECT id FROM db.source WHERE id IN (SELECT id FROM db.source)',
    'SELECT * FROM db.source',
    'SELECT id FROM source',
    "SELECT id FROM read_files('x')",
    'SELECT id FROM db.source UNION ALL SELECT id FROM db.source',
])
def test_unsupported_queries_fail_before_creation(catalog, query):
    with pytest.raises(ValueError):
        MaterializedView.create(catalog, 'db.view', query)
    assert 'view' not in catalog.list_tables('db')


def test_qualified_columns_and_aliases(catalog):
    write(catalog, [{'id': 1, 'x': 2, 'y': 3}])
    MaterializedView.create(catalog, 'db.view',
                            'SELECT db.source.id, ARRAY[source.y, source.x] AS pose FROM db.source')
    assert rows(catalog) == [{'id': 1, 'pose': [3.0, 2.0]}]


def sql_context(catalog):
    from pypaimon import SQLContext
    ctx = SQLContext()
    ctx.register_catalog('paimon', catalog.catalog_options.to_map(), default_database='db')
    ctx.set_current_catalog('paimon')
    ctx.set_current_database('db')
    return ctx


def test_sql_create_refresh_reopen_and_reset(catalog):
    write(catalog, [{'id': 1, 'x': 2, 'y': 3}])
    source = catalog.get_table('db.source')
    source.create_tag('training', 1)
    ctx = sql_context(catalog)
    ctx.sql("SET 'paimon.scan.tag-name' = 'training'")
    ctx.sql('CREATE MATERIALIZED VIEW view AS SELECT id, ARRAY[x,y] AS pose FROM source')
    ctx.sql("RESET 'paimon.scan.tag-name'")
    write(catalog, [{'id': 2, 'x': 4, 'y': 5}])
    other = sql_context(catalog)
    other.sql("SET 'paimon.scan.snapshot-id' = '2'")
    other.sql('REFRESH MATERIALIZED VIEW view')
    assert rows(catalog) == [{'id': 1, 'pose': [2.0, 3.0]}]
    source.replace_tag('training', 2)
    other.sql('REFRESH MATERIALIZED VIEW view')
    assert len(rows(catalog)) == 2
    definition = json.loads(catalog.get_table('db.view').table_schema.options[_DEFINITION])
    assert definition['options'] == {'scan.tag-name': 'training'}


def test_sql_default_refresh_and_qualified_source(catalog):
    ctx = sql_context(catalog)
    ctx.sql('CREATE MATERIALIZED VIEW paimon.db.view AS SELECT id, x FROM paimon.db.source')
    assert rows(catalog) == []
    write(catalog, [{'id': 1, 'x': 2, 'y': 3}])
    reader = ctx.sql_stream('REFRESH MATERIALIZED VIEW paimon.db.view')
    reader.close()  # The command has already committed, independently of result consumption.
    assert rows(catalog) == [{'id': 1, 'x': 2.0}]


def test_sql_rejects_unsupported_ddl_before_writing(catalog):
    ctx = sql_context(catalog)
    for query in [
        'CREATE OR REPLACE MATERIALIZED VIEW db.view AS SELECT id FROM db.source',
        'CREATE MATERIALIZED VIEW IF NOT EXISTS db.view AS SELECT id FROM db.source',
        'CREATE MATERIALIZED VIEW db.view AS SELECT COUNT(*) FROM db.source',
        'CREATE MATERIALIZED VIEW db.view AS SELECT id FROM db.source; DROP TABLE db.source',
    ]:
        with pytest.raises(ValueError):
            ctx.sql(query)
        assert 'view' not in catalog.list_tables('db')
    from pypaimon_rust.datafusion import SQLOptions
    for method in [ctx.sql_with_options, ctx.sql_stream_with_options]:
        with pytest.raises(ValueError):
            method('CREATE MATERIALIZED VIEW db.view AS SELECT id FROM db.source',
                   SQLOptions().with_allow_ddl(False))
        assert 'view' not in catalog.list_tables('db')


def test_sql_create_does_not_save_unrelated_session_options(catalog):
    ctx = sql_context(catalog)
    ctx.sql("SET 'paimon.read.batch-size' = '128'")
    ctx.sql('CREATE MATERIALIZED VIEW db.view AS SELECT id FROM db.source')
    definition = json.loads(catalog.get_table('db.view').table_schema.options[_DEFINITION])
    assert definition['options'] == {}


def test_sql_use_namespace_and_plain_select(catalog):
    ctx = sql_context(catalog)
    ctx.sql('USE db')
    ctx.sql('/* example */ CREATE MATERIALIZED VIEW view AS SELECT id FROM source')
    assert rows(catalog) == []
    assert pa.Table.from_batches(ctx.sql('SELECT 42 AS n')).to_pylist() == [{'n': 42}]


def test_sql_native_statements_and_restrictions(catalog):
    from pypaimon_rust.datafusion import SQLOptions
    ctx = sql_context(catalog)
    ctx.sql('CREATE TABLE db.other (id INT)')
    ctx.sql('INSERT INTO db.other VALUES (1), (2)')
    assert pa.Table.from_batches(ctx.sql('SELECT id FROM db.other ORDER BY id')).to_pylist() == [
        {'id': 1}, {'id': 2}]
    result = ctx.sql_with_options('SELECT COUNT(*) AS n FROM db.other',
                                  SQLOptions().with_allow_ddl(False))
    assert pa.Table.from_batches(result).to_pylist() == [{'n': 2}]


def test_sql_materialized_view_with_rest_catalog(native_rest_catalog):
    from pypaimon import SQLContext
    catalog = native_rest_catalog
    catalog.create_database('db', True)
    catalog.create_table('db.source', Schema.from_pyarrow_schema(pa.schema([
        ('id', pa.int64()), ('x', pa.float32()), ('y', pa.float32())])), False)
    write(catalog, [{'id': 1, 'x': 2, 'y': 3}])
    source = catalog.get_table('db.source')
    source.create_tag('training', 1)
    ctx = SQLContext()
    ctx.register_catalog('paimon', catalog.context.options.to_map(),
                         default_database='db')
    ctx.set_current_catalog('paimon')
    ctx.set_current_database('db')
    ctx.sql("SET 'paimon.scan.tag-name' = 'training'")
    ctx.sql('CREATE MATERIALIZED VIEW view AS SELECT id, ARRAY[x,y] AS pose FROM source')
    write(catalog, [{'id': 2, 'x': 4, 'y': 5}])
    ctx.sql('REFRESH MATERIALIZED VIEW view')
    assert rows(catalog) == [{'id': 1, 'pose': [2.0, 3.0]}]
    source.replace_tag('training', 2)
    ctx.sql('REFRESH MATERIALIZED VIEW view')
    assert len(rows(catalog)) == 2


def test_retained_tag_schema_and_rows_stay_together_during_refresh(catalog):
    import os
    from pypaimon.schema.schema_change import SchemaChange
    from pypaimon.schema.data_types import AtomicType
    write(catalog, [{'id': 1, 'x': 2, 'y': 3}])
    source = catalog.get_table('db.source')
    source.create_tag('training', 1)
    catalog.alter_table('db.source', [SchemaChange.update_column_type('x', AtomicType('DOUBLE'))], False)
    builder = catalog.get_table('db.source').new_batch_write_builder().overwrite()
    writer, commit = builder.new_write(), builder.new_commit()
    try:
        writer.write_arrow(pa.table({'id': [2], 'x': [4.5], 'y': pa.array([5.0], type=pa.float32())}))
        commit.commit(writer.prepare_commit())
    finally:
        writer.close()
        commit.close()
    os.unlink(os.path.join(source.snapshot_manager().snapshot_dir, 'snapshot-1'))
    original = MaterializedView._populate

    def retarget(view, table, reader):
        assert reader.schema.field('x').type == pa.float32()
        source.replace_tag('training', 2)
        original(view, table, reader)

    with patch.object(MaterializedView, '_populate', retarget):
        view = MaterializedView.create(catalog, 'db.view', 'SELECT id, x FROM db.source',
                                       options={'scan.tag-name': 'training'})
    assert rows(catalog) == [{'id': 1, 'x': 2.0}]
    with pytest.raises(ValueError, match='schema changed'):
        view.refresh()
    assert rows(catalog) == [{'id': 1, 'x': 2.0}]


def test_empty_read_stays_empty_during_population(catalog):
    original = MaterializedView._populate

    def append(view, table, reader):
        write(catalog, [{'id': 1, 'x': 2, 'y': 3}])
        original(view, table, reader)

    with patch.object(MaterializedView, '_populate', append):
        view = create(catalog)
    assert rows(catalog) == []
    view.refresh()
    assert rows(catalog) == [{'id': 1, 'pose': [2.0, 3.0]}]


@pytest.mark.parametrize('method', ['sql', 'sql_stream', 'sql_with_options', 'sql_stream_with_options'])
def test_session_selector_capture_across_entry_points(catalog, method):
    from pypaimon_rust.datafusion import SQLOptions
    write(catalog, [{'id': 1, 'x': 2, 'y': 3}])
    write(catalog, [{'id': 2, 'x': 4, 'y': 5}])
    ctx = sql_context(catalog)
    args = [SQLOptions()] if method.endswith('with_options') else []
    result = getattr(ctx, method)("/* selector */ SET 'paimon.scan.snapshot-id' TO '1'", *args)
    if hasattr(result, 'close'):
        result.close()
    ctx.sql('CREATE MATERIALIZED VIEW view AS SELECT id FROM source')
    assert rows(catalog) == [{'id': 1}]
    result = getattr(ctx, method)("RESET 'paimon.scan.snapshot-id'", *args)
    if hasattr(result, 'close'):
        result.close()
    ctx.sql('CREATE MATERIALIZED VIEW latest AS SELECT id FROM source')
    assert rows(catalog, 'db.latest') == [{'id': 1}, {'id': 2}]
    ctx.sql("SET 'paimon.scan.snapshot-id' = '2'")
    ctx.sql('REFRESH MATERIALIZED VIEW view')
    assert rows(catalog) == [{'id': 1}]


def test_missing_tag_preserves_previous_result(catalog):
    write(catalog, [{'id': 1, 'x': 2, 'y': 3}])
    source = catalog.get_table('db.source')
    source.create_tag('training', 1)
    view = create(catalog, options={'scan.tag-name': 'training'})
    source.delete_tag('training')
    write(catalog, [{'id': 2, 'x': 4, 'y': 5}])
    with pytest.raises(ValueError):
        view.refresh()
    assert rows(catalog) == [{'id': 1, 'pose': [2.0, 3.0]}]


def test_uses_only_existing_native_sql_apis(catalog, monkeypatch):
    import pypaimon_rust.datafusion as native
    original = native.SQLContext

    class ExistingContext:
        def __init__(self, **kwargs):
            self.context = original(**kwargs)

        def __getattr__(self, name):
            if name in {'register_table', 'table_options', 'current_namespace'}:
                raise AssertionError('Unexpected new native API: ' + name)
            return getattr(self.context, name)

    monkeypatch.setattr(native, 'SQLContext', ExistingContext)
    write(catalog, [{'id': 1, 'x': 2, 'y': 3}])
    ctx = sql_context(catalog)
    ctx.sql("SET 'paimon.scan.snapshot-id' = '1'")
    ctx.sql('CREATE MATERIALIZED VIEW view AS SELECT id FROM source')
    ctx.sql('REFRESH MATERIALIZED VIEW view')
    assert rows(catalog) == [{'id': 1}]


@pytest.mark.parametrize('modifier', ['LOCAL ', 'SESSION ', ''])
def test_capture_tag_literal_and_session_modifier(catalog, modifier):
    write(catalog, [{'id': 1, 'x': 2, 'y': 3}])
    catalog.get_table('db.source').create_tag(';', 1)
    ctx = sql_context(catalog)
    ctx.sql("SET " + modifier + "'paimon.scan.tag-name' = ';';")
    ctx.sql('CREATE MATERIALIZED VIEW view AS SELECT id FROM source')
    write(catalog, [{'id': 2, 'x': 4, 'y': 5}])
    ctx.sql('REFRESH MATERIALIZED VIEW view')
    assert rows(catalog) == [{'id': 1}]
