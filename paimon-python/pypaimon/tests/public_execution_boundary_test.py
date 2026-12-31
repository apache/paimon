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

"""Public imports and actual Native temporal reads keep Python execution unloaded."""

import subprocess
import sys

import pytest

from pypaimon.execution.native.runtime import native_runtime_available


def test_public_imports_and_shared_validation_do_not_load_either_executor():
    script = r'''
import importlib
import importlib.abc
import sys

class RejectExecutors(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if fullname.startswith(('pypaimon.execution.python.', 'pypaimon.execution.native.')):
            raise AssertionError('Shared API loaded execution: ' + fullname)

sys.meta_path.insert(0, RejectExecutors())
for name in (
    'pypaimon.multimodal', 'pypaimon.catalog.metadata', 'pypaimon.table.table',
    'pypaimon.table.table_factory', 'pypaimon.table.metadata_reader',
    'pypaimon.catalog.table_query_auth', 'pypaimon.filesystem.local_file_io',
    'pypaimon.common.file_io', 'pypaimon.common.uri_utils',
    'pypaimon.ray.global_index_build', 'pypaimon.execution.common.catalog',
    'pypaimon.data.map_shared_shredding', 'pypaimon.data.variant_shredding',
    'pypaimon.schema.arrow_schema', 'pypaimon.schema.column_directive_utils',
    'pypaimon.globalindex.vindex_options', 'pypaimon.globalindex.full_text_options',
    'pypaimon.read.scan_request', 'pypaimon.common.predicate_utils', 'pypaimon.read.read_builder',
    'pypaimon.common.predicate_utils', 'pypaimon.common.projection_parser', 'pypaimon.common.split_serializer',
    'pypaimon.schema.variant_read_type', 'pypaimon.diagnostics.read_explain', 'pypaimon.diagnostics.scan_stats',
    'pypaimon.ray.compute_columns', 'pypaimon.execution.common.merge_arrow', 'pypaimon.execution.common.row_input',
    'pypaimon.write.write_builder', 'pypaimon.write.table_upsert_by_key', 'pypaimon.write.row_id_conflict',
    'pypaimon.write.postpone_batch_table_write', 'pypaimon.write.commit_message_serializer',
):
    importlib.import_module(name)
assert not {'pypaimon.torch.dataset', 'pypaimon.ray.datasource'}.intersection(sys.modules)
import pypaimon.globalindex as indexes
for name in indexes.__all__:
    getattr(indexes, name)
from pypaimon.common.file_io import FileIO
from pypaimon.common.predicate_builder import PredicateBuilder
from pypaimon.schema.data_types import AtomicType, DataField
assert not {'write_avro', 'write_orc', 'write_parquet', '_resolve_coalesce_limits'}.intersection(vars(FileIO))
predicate = PredicateBuilder([DataField(0, 'id', AtomicType('INT'))]).equal('id', 1)
assert predicate.field == 'id'
assert not {'test', 'test_by_simple_stats', 'to_arrow'}.intersection(vars(type(predicate)))
from pypaimon.ray import lit, source_col, target_col
from pypaimon.write import merge_types
assert (lit, source_col, target_col) == (merge_types.lit, merge_types.source_col, merge_types.target_col)
from types import SimpleNamespace
from pypaimon.utils.range import Range
from pypaimon.write.table_update import ShardTableUpdator
files = [SimpleNamespace(row_id_range=lambda r=r: r) for r in (Range(3, 4), Range(0, 1), Range(1, 2))]
assert ShardTableUpdator.compute_from_files(files) == [Range(0, 2), Range(3, 4)]
assert not any(name.startswith(('pypaimon.execution.python.', 'pypaimon.execution.native.'))
               for name in sys.modules)
'''
    result = subprocess.run(
        [sys.executable, '-B', '-c', script], stdout=subprocess.PIPE,
        stderr=subprocess.PIPE, universal_newlines=True, timeout=30)
    assert result.returncode == 0, result.stderr


@pytest.mark.skipif(not native_runtime_available(), reason='pypaimon-rust not installed')
def test_temporal_reads_never_import_python_execution(tmp_path):
    script = r'''
# NATIVE_TEMPORAL_BOUNDARY: the test requires the current SDK in this process.
import importlib.abc
import sys

class RejectPythonExecution(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if fullname == 'pypaimon.execution.python' or fullname.startswith('pypaimon.execution.python.'):
            raise AssertionError('Native temporal loaded Python execution: ' + fullname)

sys.meta_path.insert(0, RejectPythonExecution())
from pypaimon_rust.datafusion import SQLContext
context = SQLContext()
context.register_catalog('paimon', {'warehouse': sys.argv[1]})
context.sql('CREATE SCHEMA paimon.temporal_boundary')
for name, extra, values in (
    ('anchors', '', '(1, 1), (1, 3)'),
    ('samples', ', value INT', '(1, 0, 0), (1, 4, 40)'),
):
    definition = "CREATE TABLE paimon.temporal_boundary." + name + " (episode INT, event_time BIGINT" + extra
    context.sql(definition + """) WITH (
        'row-tracking.enabled' = 'true', 'data-evolution.enabled' = 'true')""")
    columns = '(episode, event_time)' if name == 'anchors' else '(episode, event_time, value)'
    context.sql('INSERT INTO paimon.temporal_boundary.' + name + ' ' + columns + ' VALUES ' + values)

from pypaimon import CatalogFactory
from pypaimon.multimodal import join_asof, interpolate, join_window
from pypaimon.multimodal.query import ScanQuery
catalog = CatalogFactory.create({'warehouse': sys.argv[1]})
anchors = ScanQuery(catalog.get_table('temporal_boundary.anchors'))
samples = ScanQuery(catalog.get_table('temporal_boundary.samples')).select('value')
asof = join_asof(anchors, samples, on='event_time', by='episode')
assert asof.to_arrow()['value'].to_pylist() == [0, 0]
linear = interpolate(anchors, samples, on='event_time', by='episode')
assert linear.to_arrow()['value'].to_pylist() == [10., 30.]
window = join_window(anchors, samples, on='event_time', by='episode',
                     preceding=1, following=1, aggregations={'mean_value': ('value', 'mean')})
assert window.to_arrow()['mean_value'].to_pylist() == [0., 40.]
reader = asof.to_arrow_batch_reader(batch_size=1)
try:
    assert reader.read_next_batch().num_rows == 1
finally:
    reader.close()
assert not any(name.startswith('pypaimon.execution.python') for name in sys.modules)
'''
    result = subprocess.run(
        [sys.executable, '-B', '-c', script, str(tmp_path)], stdout=subprocess.PIPE,
        stderr=subprocess.PIPE, universal_newlines=True, timeout=90)
    assert result.returncode == 0, result.stderr


@pytest.mark.skipif(not native_runtime_available(), reason='pypaimon-rust not installed')
def test_rest_catalog_does_not_load_python_transport(tmp_path):
    from pypaimon.execution.python.rest.api_response import ConfigResponse
    from pypaimon.execution.python.rest.auth import BearTokenAuthProvider
    from pypaimon.tests.rest.rest_server import RESTCatalogServer

    server = RESTCatalogServer(str(tmp_path), BearTokenAuthProvider("test-token"),
                               ConfigResponse(defaults={"prefix": "native-test"}), "warehouse")
    server.start()
    try:
        subprocess.run([sys.executable, '-c', """
import sys
import pyarrow as pa
from pypaimon import CatalogFactory, Schema
catalog = CatalogFactory.create({
    'native.enabled': True, 'metastore': 'rest', 'uri': sys.argv[1], 'warehouse': 'warehouse',
    'token.provider': 'bear', 'token': 'test-token', 'data-token.enabled': 'false'})
catalog.create_database('default', True)
catalog.create_table('default.demo', Schema.from_pyarrow_schema(pa.schema([('id', pa.int32())])), False)
table = catalog.get_table('default.demo')
assert catalog.list_tables('default') == ['demo']
assert catalog.permission_management() is catalog
assert catalog.policy_management() is catalog
assert not any(m.startswith('pypaimon.execution.python') for m in sys.modules)
""", server.get_url()], check=True)
    finally:
        server.shutdown()


@pytest.mark.parametrize('module, name', [
    ('local_file_io', 'LocalFileIO'),
    ('local_file_io', 'FuseLocalFileIO'),
])
def test_old_filesystem_imports_and_pickles_resolve_to_the_same_class(module, name):
    import importlib
    import pickle

    old_module = 'pypaimon.filesystem.' + module
    implementation = importlib.import_module('pypaimon.execution.python.filesystem.' + module)
    expected = getattr(implementation, name)
    assert getattr(importlib.import_module(old_module), name) is expected
    # Protocol 0 GLOBAL from workers that serialized the previous qualified name.
    assert pickle.loads(f'c{old_module}\n{name}\n.'.encode('ascii')) is expected


def test_schema_cast_support():
    from pypaimon.execution.python.schema.data_type_casts import supports_cast
    from pypaimon.schema.data_types import AtomicType

    assert supports_cast(AtomicType('INT'), AtomicType('BIGINT'))


@pytest.mark.skipif(not native_runtime_available(), reason='pypaimon-rust not installed')
def test_primary_key_write_and_explain_keep_python_execution_unloaded(tmp_path):
    script = r"""
import sys
import pyarrow as pa
from pypaimon import CatalogFactory, Schema

catalog = CatalogFactory.create({'warehouse': sys.argv[1], 'native.enabled': True})
catalog.create_database('db', True)
data = pa.table({'id': [1, 2], 'value': [10, 20]})
catalog.create_table('db.t', Schema.from_pyarrow_schema(
    data.schema, primary_keys=['id'], options={'bucket': '1'}), False)
table = catalog.get_table('db.t')
builder = table.new_batch_write_builder()
writer, commit = builder.new_write(), builder.new_commit()
try:
    writer.write_arrow(data)
    commit.commit(writer.prepare_commit())
finally:
    writer.close()
    commit.close()
reader = table.new_read_builder().with_filter('id = 1').with_projection(['value'])
assert reader.explain().file_count == 1
assert reader.new_read().to_arrow(reader.new_scan().plan())['value'].to_pylist() == [10]
assert not any(m.startswith('pypaimon.execution.python') for m in sys.modules)
"""
    subprocess.run([sys.executable, '-c', script, str(tmp_path)], check=True, timeout=60)
