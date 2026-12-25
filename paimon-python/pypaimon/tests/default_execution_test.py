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

"""Default execution, explicit Python selection and missing-runtime errors."""

import sys

import pyarrow as pa
import pytest

from pypaimon import CatalogFactory, Schema
from pypaimon.table.rust_table import RustTable
from pypaimon.table.table import Table
from pypaimon.execution.native.runtime import native_runtime_available
from pypaimon.execution.native.write.native_write import NativeTableWrite


pytestmark = pytest.mark.execution_defaults


@pytest.mark.parametrize('source', ['rest', 'filesystem', 'path'])
@pytest.mark.parametrize('mode', ['append', 'primary-key', 'data-evolution'])
@pytest.mark.parametrize('backend', [
    pytest.param('native', marks=pytest.mark.skipif(
        not native_runtime_available(), reason='pypaimon-rust not installed')),
    'python',
])
def test_default_execution_roundtrip(request, monkeypatch, tmp_path, source, mode, backend):
    options = {'bucket': '1' if mode == 'primary-key' else '-1'}
    if mode == 'data-evolution':
        options.update({'data-evolution.enabled': 'true', 'row-tracking.enabled': 'true'})

    # Resolve the catalog after selecting the runtime available to this client.
    client_options = {'native.enabled': False} if backend == 'python' else {}
    if source == 'rest':
        catalog = request.getfixturevalue('native_rest_catalog')
        if client_options:
            catalog = CatalogFactory.create({**catalog.context.options.to_map(), **client_options})
    else:
        catalog = CatalogFactory.create({'warehouse': str(tmp_path / 'warehouse'), **client_options})
        catalog.create_database('default', True)
    # A table written by an older client can carry conflicting per-operation options.
    options.update({key: str(backend != 'native').lower() for key in (
        'scan.native-plan.enabled', 'read.native.enabled', 'write.native.enabled', 'commit.native.enabled')})
    schema = pa.schema([('id', pa.int64()), ('value', pa.string())])
    catalog.create_table('default.t', Schema.from_pyarrow_schema(
        schema, primary_keys=['id'] if mode == 'primary-key' else [], options=options), False)
    table = catalog.get_table('default.t')
    if source == 'path':
        table = Table.from_path(table.location(), client_options)
    data = pa.Table.from_pylist([{'id': 1, 'value': 'a'}, {'id': 2, 'value': 'b'}], schema=schema)
    builder = table.new_batch_write_builder()
    writer, commit = builder.new_write(), builder.new_commit()
    native = backend == 'native'
    assert isinstance(table, RustTable) == native
    assert table.options.native_read_enabled() == native
    try:
        assert isinstance(writer, NativeTableWrite) == native
        writer.write_arrow(data)
        commit.commit(writer.prepare_commit())
        from pypaimon.execution.native.write.commit import NativeTableCommit
        assert isinstance(commit._execution, NativeTableCommit) == native
    finally:
        writer.close()
        commit.close()

    read_builder = table.new_read_builder()
    scan = read_builder.new_scan()
    splits = scan.plan().splits()
    assert scan._execution._is_native == native
    if native:
        def reject_python_read(*args, **kwargs):
            raise AssertionError('Default Native read fell back to Python')

        monkeypatch.setattr('pypaimon.execution.python.read.table_read.PythonTableRead._materialize',
                            reject_python_read)
    else:
        def reject_native_read(*args, **kwargs):
            raise AssertionError('Explicit Python read used Rust')

        monkeypatch.setattr('pypaimon.execution.native.read.table_read.NativeTableRead.read_batches',
                            reject_native_read)
    actual = read_builder.new_read().to_arrow(splits).to_pylist()
    assert sorted(actual, key=lambda row: row['id']) == data.to_pylist()


def test_missing_runtime_requires_explicit_python(monkeypatch, tmp_path):
    monkeypatch.setitem(sys.modules, 'pypaimon_rust', None)
    monkeypatch.setitem(sys.modules, 'pypaimon_rust.datafusion', None)
    for options in ({'warehouse': str(tmp_path)}, {'metastore': 'rest', 'uri': 'http://localhost'}):
        with pytest.raises(NotImplementedError, match='native.enabled=false'):
            CatalogFactory.create(dict(options, **{'native.enabled': True}))
    with pytest.raises(NotImplementedError, match='native.enabled=false'):
        Table.from_path(str(tmp_path), {'native.enabled': True})
    catalog = CatalogFactory.create({'warehouse': str(tmp_path), 'native.enabled': False})
    catalog.create_database('default', True)
    catalog.create_table('default.t', Schema.from_pyarrow_schema(pa.schema([('id', pa.int64())])), False)
    table = Table.from_path(catalog.get_table('default.t').location(), {'native.enabled': False})
    assert not isinstance(table, RustTable)
