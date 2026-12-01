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
from pypaimon.table.materialized_view import MaterializedView, _DEFINITION, _SOURCE_SNAPSHOT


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
        catalog, 'db.view', 'db.source', {'id': 'id', 'a': 'x', 'b': 'y'},
        arrays={'pose': ['a', 'b']}, **kwargs)


def test_reopen_refresh_and_null_array_elements(catalog):
    write(catalog, [{'id': 1, 'x': 2, 'y': None}])
    create(catalog)
    assert rows(catalog) == [{'id': 1, 'pose': [2.0, None]}]
    write(catalog, [{'id': 2, 'x': 4, 'y': 5}])
    assert len(rows(catalog)) == 1
    MaterializedView(catalog, 'db.view').refresh()
    assert rows(catalog) == [{'id': 1, 'pose': [2.0, None]}, {'id': 2, 'pose': [4.0, 5.0]}]
    target = catalog.get_table('db.view')
    assert target.snapshot_manager().get_latest_snapshot().properties[_SOURCE_SNAPSHOT] == '2'
    assert json.loads(target.table_schema.options[_DEFINITION])['arrays'] == {'pose': ['a', 'b']}


def test_filter_full_refresh_removes_previous_rows(catalog):
    write(catalog, [{'id': 1, 'x': 2, 'y': 3}, {'id': 2, 'x': 4, 'y': 5}])
    view = create(catalog, where='id = 1')
    assert rows(catalog) == [{'id': 1, 'pose': [2.0, 3.0]}]
    write(catalog, [{'id': 2, 'x': 4, 'y': 5}], overwrite=True)
    view.refresh()
    assert rows(catalog) == []
    assert catalog.get_table('db.view').snapshot_manager().get_latest_snapshot().properties[
        _SOURCE_SNAPSHOT] == '2'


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
    original = MaterializedView._transform

    def fail_on_nonempty(batch, definition):
        if batch.num_rows:
            raise IOError('injected source failure')
        return original(batch, definition)
    with patch.object(MaterializedView, '_transform', side_effect=fail_on_nonempty):
        with pytest.raises(IOError, match='injected'):
            view.refresh()
    after = catalog.get_table('db.view').snapshot_manager().get_latest_snapshot()
    assert after.id == before.id
    assert after.properties == before.properties
    assert rows(catalog) == [{'id': 1, 'pose': [2.0, 3.0]}]
    view.refresh()
    assert len(rows(catalog)) == 2


def test_refresh_pins_source_before_planning(catalog):
    from pypaimon.table.file_store_table import FileStoreTable
    write(catalog, [{'id': 1, 'x': 2, 'y': 3}])
    original = FileStoreTable.copy
    fired = []

    def concurrent_append(table, options):
        result = original(table, options)
        if not fired and 'scan.snapshot-id' in options:
            fired.append(True)
            write(catalog, [{'id': 2, 'x': 4, 'y': 5}])
        return result
    with patch.object(FileStoreTable, 'copy', concurrent_append):
        create(catalog)
    assert fired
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


def test_array_type_mismatch_does_not_create_target(catalog):
    with pytest.raises(ValueError, match='identical types'):
        MaterializedView.create(catalog, 'db.view', 'db.source',
                                {'a': 'id', 'b': 'x'}, arrays={'pose': ['a', 'b']})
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
    MaterializedView.create(catalog, 'db.view', 'db.variant', {
        'id': 'id',
        'x': "try_variant_get(payload, '$[\"joint.x\"]', 'float')",
        'y': "try_variant_get(payload, '$[\"joint.y\"]', 'float')",
    }, arrays={'pose': ['y', 'x']})
    assert rows(catalog) == [{'id': 1, 'pose': [2.5, 1.25]}, {'id': 2, 'pose': [3.0, None]}]


def test_projection_only(catalog):
    write(catalog, [{'id': 1, 'x': 2, 'y': 3}])
    MaterializedView.create(catalog, 'db.view', 'db.source', {'id': 'id', 'value': 'x'})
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
    view = MaterializedView.create(catalog, 'db.view', 'db.source', {'id': 'id', 'x': 'x'})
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
    view = create(catalog, source_snapshot_id=1)
    write(catalog, [{'id': 2, 'x': 4, 'y': 5}], overwrite=True)
    MaterializedView(catalog, 'db.view').refresh()
    assert rows(catalog) == [{'id': 1, 'pose': [2.0, 3.0]}]
    assert catalog.get_table('db.view').snapshot_manager().get_latest_snapshot().properties[
        _SOURCE_SNAPSHOT] == '1'
    assert view.identifier == 'db.view'


def test_frozen_tag_retarget_is_rejected(catalog):
    write(catalog, [{'id': 1, 'x': 2, 'y': 3}])
    source = catalog.get_table('db.source')
    source.create_tag('training', 1)
    view = create(catalog, source_tag='training')
    write(catalog, [{'id': 2, 'x': 4, 'y': 5}])
    source.replace_tag('training', 2)
    with pytest.raises(ValueError, match='Frozen source'):
        view.refresh()
    assert rows(catalog) == [{'id': 1, 'pose': [2.0, 3.0]}]


def test_retained_tag_without_snapshot_file(catalog):
    import os
    write(catalog, [{'id': 1, 'x': 2, 'y': 3}])
    source = catalog.get_table('db.source')
    source.create_tag('training', 1)
    view = create(catalog, source_tag='training')
    write(catalog, [{'id': 2, 'x': 4, 'y': 5}])
    os.unlink(os.path.join(source.snapshot_manager().snapshot_dir, 'snapshot-1'))
    view.refresh()
    assert rows(catalog) == [{'id': 1, 'pose': [2.0, 3.0]}]


def test_missing_frozen_snapshot_does_not_fall_back_to_latest(catalog):
    import os
    write(catalog, [{'id': 1, 'x': 2, 'y': 3}])
    view = create(catalog, source_snapshot_id=1)
    write(catalog, [{'id': 2, 'x': 4, 'y': 5}])
    source = catalog.get_table('db.source')
    os.unlink(os.path.join(source.snapshot_manager().snapshot_dir, 'snapshot-1'))
    with pytest.raises(ValueError, match="doesn't exist"):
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
from pypaimon.table.materialized_view import MaterializedView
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


@pytest.mark.parametrize('kwargs', [
    {'source_snapshot_id': True}, {'source_snapshot_id': 0},
    {'source_snapshot_id': -1}, {'source_tag': ''},
    {'source_snapshot_id': 1, 'source_tag': 'training'},
])
def test_invalid_frozen_selection(catalog, kwargs):
    with pytest.raises(ValueError):
        create(catalog, **kwargs)
    assert 'view' not in catalog.list_tables('db')


def test_source_recreated_under_same_name_is_rejected(catalog):
    import time
    write(catalog, [{'id': 1, 'x': 2, 'y': 3}])
    view = create(catalog, source_snapshot_id=1)
    schema = catalog.get_table('db.source').table_schema
    catalog.drop_table('db.source', False)
    time.sleep(0.002)  # Filesystem table generation uses the creation timestamp.
    catalog.create_table('db.source', Schema(fields=schema.fields, options=schema.options), False)
    write(catalog, [{'id': 2, 'x': 4, 'y': 5}])
    with pytest.raises(ValueError, match='identity changed'):
        view.refresh()
    assert rows(catalog) == [{'id': 1, 'pose': [2.0, 3.0]}]
