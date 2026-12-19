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

import pickle
from unittest.mock import patch

import pytest

from pypaimon import CatalogFactory, Schema
from pypaimon.execution.native.object_table import native_object_table
from pypaimon.filesystem.local_file_io import LocalFileIO
from pypaimon.table.object.object_split import ObjectSplit
from pypaimon.table.object.object_table import ObjectTable
from pypaimon.table.object.object_table_read import OBJECT_TABLE_ARROW_SCHEMA
from pypaimon.tests.native_plan_rest_test import rest_catalog  # noqa: F401

pytestmark = pytest.mark.native_plan


def _objects(tmp_path):
    catalog = CatalogFactory.create({'warehouse': str(tmp_path / 'warehouse')})
    catalog.create_database('default', True)
    root = tmp_path / 'objects'
    root.mkdir()
    catalog.create_table('default.t', Schema(options={'type': 'object-table', 'path': str(root)}), False)
    return catalog, root


def test_filesystem_objects_are_lazy_and_keep_the_resolved_location(tmp_path):
    from pypaimon_rust import ReadBuilder as NativeReadBuilder, Table as NativeTable

    catalog, root = _objects(tmp_path)
    table = catalog.get_table('default.t')
    assert isinstance(table, ObjectTable)
    assert native_object_table(table) is native_object_table(table.copy({'custom': 'true'}))
    builder = table.new_read_builder().with_projection(['length', 'path'])
    with patch('pypaimon.execution.python.read.object_table_read.to_arrow',
               side_effect=AssertionError('Python listing')):
        splits = builder.new_scan().plan().splits()
        assert len(splits) == 1
        assert splits[0]._native_split is not None
        restored = pickle.loads(pickle.dumps(splits))
        (root / 'nested').mkdir()
        (root / 'nested' / 'a').write_bytes(b'abc')
        with patch.object(NativeReadBuilder, 'new_scan', side_effect=AssertionError('Object Table was replanned')), \
                patch.object(NativeTable, 'from_resolved_schema',
                             side_effect=AssertionError('Object Table lost its catalog')):
            assert builder.new_read().to_arrow(splits).to_pydict() == {'length': [3], 'path': ['nested/a']}
            catalog.drop_table('default.t', False)
            assert builder.new_read().to_arrow(restored).to_pydict() == {'length': [3], 'path': ['nested/a']}


def test_filesystem_objects_rebuild_for_effective_storage_options(tmp_path):
    from pypaimon_rust import Table as NativeTable

    catalog, root = _objects(tmp_path)
    table = catalog.get_table('default.t')
    original = native_object_table(table)
    with patch('pypaimon.execution.native.object_table._catalog_options',
               return_value={'metastore': 'filesystem', 'warehouse': catalog.warehouse, 'fs.oss.impl': 'jindo'}), \
            patch.object(NativeTable, 'from_resolved_schema',
                         side_effect=AssertionError('Object Table lost its catalog')):
        restored = native_object_table(table)
        assert restored is not original
        assert restored.location() == str(root)
        assert native_object_table(table) is restored


def test_rest_objects_reuse_metadata_and_limit_across_splits(rest_catalog):  # noqa: F811
    catalog, server = rest_catalog
    catalog.create_table('default.t', Schema(options={'type': 'object-table'}), False)
    with patch.object(server, '_table_handle', wraps=server._table_handle) as requests, \
            patch('pypaimon.execution.python.read.object_table_read.to_arrow',
                  side_effect=AssertionError('Python listing')):
        table = catalog.get_table('default.t')
        builder = table.new_read_builder()
        splits = builder.new_scan().plan().splits()
        root = LocalFileIO._to_file(table.location())
        root.mkdir(parents=True, exist_ok=True)
        (root / 'b').write_bytes(b'data')
        rows = builder.new_read().to_arrow(splits)
        assert rows.schema == OBJECT_TABLE_ARROW_SCHEMA
        assert 'b' in rows.column('path').to_pylist()
        worker, restored = pickle.loads(pickle.dumps((table.copy({}), splits)))
        reader = worker.new_read_builder().with_projection(['name']).with_limit(1).new_read()
        result = reader.to_arrow(restored * 2)
        assert result.num_rows == 1 and result.column_names == ['name']
        assert requests.call_count == 1
        assert catalog._rest_api is None


def test_object_read_respects_opt_out_and_does_not_retry_errors(tmp_path):
    catalog, root = _objects(tmp_path)
    table = catalog.get_table('default.t')
    (root / 'b').write_bytes(b'data')
    builder = table.new_read_builder()
    splits = builder.new_scan().plan().splits()
    with patch('pypaimon.execution.native.object_table.native_object_table',
               side_effect=OSError('listing failed')):
        with pytest.raises(OSError, match='listing failed'):
            builder.new_read().to_arrow(splits)
        empty = builder.with_limit(0).new_read().to_arrow(splits)
        assert empty.schema == OBJECT_TABLE_ARROW_SCHEMA and empty.num_rows == 0
        disabled = table.copy({'read.native.enabled': 'false'}).new_read_builder()
        assert disabled.new_read().to_arrow(splits).column('name').to_pylist() == ['b']


def test_standalone_object_table_preserves_file_names_and_custom_io(tmp_path):
    catalog, root = _objects(tmp_path)
    source = catalog.get_table('default.t')
    table = ObjectTable(LocalFileIO(), source.identifier, source.table_schema, root.as_uri())
    name = '视频 %2F#1.txt'
    (root / name).write_bytes(b'data')
    reader = table.new_read_builder().with_projection(['path', 'name']).new_read()
    splits = [ObjectSplit(table.file_io, table.location())]
    with patch('pypaimon.execution.python.read.object_table_read.to_arrow',
               side_effect=AssertionError('Python listing')):
        assert reader.to_arrow(splits).to_pydict() == {'path': [name], 'name': [name]}
        scan_disabled = table.copy({'scan.native-plan.enabled': 'false'}).new_read_builder()
        split, = scan_disabled.new_scan().plan().splits()
        assert split._native_split is None
        assert scan_disabled.new_read().to_arrow([split]).column('path').to_pylist() == [name]
    with patch.object(table.file_io, 'list_status', return_value=[]) as listing:
        assert reader.to_arrow(splits).num_rows == 0
        listing.assert_called_once_with(table.location())


def test_object_reader_limits_mixed_splits_in_order(tmp_path):
    from pypaimon_rust import ReadBuilder as NativeReadBuilder

    catalog, root = _objects(tmp_path)
    table = catalog.get_table('default.t')
    (root / 'a').write_bytes(b'data')
    other = tmp_path / 'other'
    other.mkdir()
    (other / 'b').write_bytes(b'data')
    builder = table.new_read_builder().with_projection(['name']).with_limit(3)
    split, = builder.new_scan().plan().splits()
    custom = ObjectSplit(LocalFileIO(), str(other))
    with patch.object(NativeReadBuilder, 'new_scan', side_effect=AssertionError('Object Table was replanned')), \
            patch.object(custom.file_io, 'list_status', wraps=custom.file_io.list_status) as listing:
        rows = builder.new_read().to_arrow([split, custom, split, custom])
    assert rows.column('name').to_pylist() == ['a', 'b', 'a']
    listing.assert_called_once_with(str(other))
