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

"""Public workflows load only their selected execution backend."""

from pathlib import Path
import subprocess
import sys
import textwrap


def test_python_read_update_and_index_roundtrip_never_loads_native(tmp_path):
    source = r"""
import importlib.abc
import sys
import pyarrow as pa

class BlockNative(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if fullname.startswith(('pypaimon.execution.native', 'pypaimon_rust')):
            raise AssertionError('Python workflow loaded Native execution: ' + fullname)

sys.meta_path.insert(0, BlockNative())
from pypaimon import CatalogFactory, Schema

catalog = CatalogFactory.create({'warehouse': sys.argv[1], 'native.enabled': 'false'})
catalog.create_database('default', True)
catalog.create_table('default.records', Schema.from_pyarrow_schema(
    pa.schema([('id', pa.int64()), ('value', pa.string())]), options={
        'bucket': '-1', 'row-tracking.enabled': 'true', 'data-evolution.enabled': 'true',
    }), False)
table = catalog.get_table('default.records')
builder = table.new_batch_write_builder()
writer, commit = builder.new_write(), builder.new_commit()
try:
    writer.write_arrow(pa.table({'id': [1, 2], 'value': ['old', 'kept']}))
    commit.commit(writer.prepare_commit())
finally:
    writer.close()
    commit.close()

builder = table.new_batch_write_builder()
commit = builder.new_commit()
try:
    messages = builder.new_update().update_by_arrow_with_row_id(
        pa.table({'_ROW_ID': [0], 'value': ['changed']}))
    commit.commit(messages)
finally:
    commit.close()

read = table.new_read_builder()
rows = read.new_read().to_arrow(read.new_scan().plan().splits()).to_pylist()
assert sorted(rows, key=lambda row: row['id']) == [
    {'id': 1, 'value': 'changed'}, {'id': 2, 'value': 'kept'}]
assert table.create_global_index('value', 'btree') > 0
filtered = table.new_read_builder()
filtered.with_filter(filtered.new_predicate_builder().equal('value', 'changed'))
assert filtered.new_read().to_arrow(filtered.new_scan().plan().splits()).to_pylist() == [
    {'id': 1, 'value': 'changed'}]
assert table.drop_global_index('value', 'btree', dry_run=True) > 0
assert table.drop_global_index('value', 'btree') > 0
assert not any(name.startswith(('pypaimon.execution.native', 'pypaimon_rust')) for name in sys.modules)
"""
    _run_isolated(tmp_path, source)


def test_metadata_and_search_load_only_the_selected_backend(tmp_path, rest_catalog):
    from pypaimon.common.options import Options
    from pypaimon.common.options.config import CatalogOptions

    native = Options({}).get(CatalogOptions.NATIVE_ENABLED)
    source = r"""
import importlib.abc
import sys
from pathlib import Path
import pyarrow as pa

native = sys.argv[2] == 'true'
blocked = ('pypaimon.execution.python',) if native else ('pypaimon.execution.native', 'pypaimon_rust')

class BlockOtherBackend(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if fullname.startswith(blocked):
            raise AssertionError('Unexpected execution backend: ' + fullname)

sys.meta_path.insert(0, BlockOtherBackend())
import pickle
import pypaimon.multimodal as pm
from pypaimon import CatalogFactory, Schema, Table
from pypaimon.cli.cli_table import _manifest_rows, _read_manifest
from pypaimon.table.table_factory import is_rust_table
from pypaimon.table.system.system_table_loader import SYSTEM_TABLES, load

db = pm.connect(options={'warehouse': sys.argv[1], 'native.enabled': sys.argv[2]})
schema = pa.schema([('id', pa.int64()), ('pt', pa.string()), ('embedding', pa.list_(pa.float32(), 2))])
db.catalog._validate_table_schema(Schema.from_pyarrow_schema(schema))
external = Path(sys.argv[1]).parent / 'external'
docs = db.create_table('docs', schema=schema, partitioned=['pt'], options={
    'file.format': 'parquet', 'vector.file.format': 'parquet', 'vector-index.search-mode': 'full',
    'data-file.external-paths': external.as_uri(), 'data-file.external-paths.strategy': 'round-robin',
    'global-index.external-paths': ','.join((external / name).as_uri() for name in ('a', 'b'))})
docs.add(pa.table({'id': [0, 1], 'pt': ['a', 'b'], 'embedding': [[0., 1.], [1., 0.]]}, schema=schema))
table = docs.raw_table
assert list(external.rglob('*.parquet'))
assert is_rust_table(table) == native
if native:
    from pypaimon.execution.native.rust_table import RustTable as expected
    assert expected.__module__ == 'pypaimon.execution.native.rust_table'
    assert 'pypaimon.execution.python.catalog.catalog_environment' not in sys.modules
    assert not hasattr(table, 'catalog_environment')
else:
    from pypaimon.execution.python.file_store_table import FileStoreTable as expected
    assert expected.__module__ == 'pypaimon.execution.python.file_store_table'
    from pypaimon.execution.python.catalog.catalog_environment import CatalogEnvironment
    assert type(table.catalog_environment) is CatalogEnvironment
for view in (table, Table.from_path(table.location(), {'native.enabled': sys.argv[2]}),
             table.copy({}), pickle.loads(pickle.dumps(table))):
    assert type(view) is expected
    assert is_rust_table(view) == native
    metadata = view.metadata_reader()
    assert metadata.latest_schema().id == table.schema().id
    assert metadata.snapshot(1).id == 1
    assert metadata.path_factory().manifest_path() == table.path_factory().manifest_path()
    assert metadata.path_factory().relative_bucket_path(('a/b',), 0) == 'pt=a%2Fb/bucket-0'

class CustomTable(expected):
    pass

custom = CustomTable(table.file_io, table.identifier, table.location(), table.schema())
assert not is_rust_table(custom)
assert len(db.catalog.list_partitions_paged('default.docs').elements) == 2
manifest, = _manifest_rows(table, table.latest_snapshot(), ('delta',), 1)
assert _read_manifest(table, manifest['file_name'])
for name in SYSTEM_TABLES:
    read = load(name, table).new_read_builder()
    rows = read.new_read().to_arrow(read.new_scan().plan().splits())
    if name == 'files':
        assert rows.num_rows > 0
    assert rows.column_names == [field.name for field in read.read_type()]
results = docs.search_vectors([[0., 1.], [1., 0.]]).limit(2).select(['id']).with_score().order_by_score().to_arrow()
assert [t['id'][0].as_py() for t in results] == [0, 1]
before_index = table.latest_snapshot()
assert table.create_global_index('id', 'btree') > 0
for view, count in ((table, 2), (table.copy_with_snapshot(before_index), 0)):
    builder = load('table_indexes', view).new_read_builder().with_projection(['index_type', 'index_field_name'])
    indexes = builder.new_read().to_arrow(builder.new_scan().plan().splits())
    assert indexes.to_pydict() == {'index_type': ['btree'] * count, 'index_field_name': ['id'] * count}
rest = CatalogFactory.create({
    'metastore': 'rest', 'uri': sys.argv[3], 'warehouse': 'warehouse', 'native.enabled': sys.argv[2],
    'token.provider': 'bear', 'token': 'test-token', 'data-token.enabled': 'false'})
rest.create_table('default.registered', Schema(options={'path': table.location()}), False)
rest = pickle.loads(pickle.dumps(rest.catalog_loader())).load()
registered = rest.get_table('default.registered')
assert type(registered) is expected
assert is_rust_table(registered) == native
assert registered.field_names == table.field_names
if native:
    for view in (registered, registered.copy({}), pickle.loads(pickle.dumps(registered))):
        assert view._native_table() is view._native
        assert view.uuid() == registered.uuid()
        assert not hasattr(view, 'catalog_environment')
    assert 'pypaimon.execution.python.catalog.catalog_environment' not in sys.modules
assert not any(name.startswith(blocked) for name in sys.modules)
"""
    _, server = rest_catalog
    _run_isolated(tmp_path, source, str(native).lower(), server.get_url())


def _run_isolated(tmp_path, source, *args):
    result = subprocess.run(
        [sys.executable, '-c', textwrap.dedent(source), str(tmp_path / 'warehouse'), *args],
        cwd=str(Path(__file__).resolve().parents[2]),
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, universal_newlines=True, timeout=45)
    assert result.returncode == 0, result.stdout + result.stderr
