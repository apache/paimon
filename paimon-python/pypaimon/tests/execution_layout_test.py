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

"""Execution packages contain the two backends and their shared implementations."""

from pathlib import Path
import subprocess
import sys

import pytest


def test_public_write_package_contains_only_callbacks_and_bucket_plan():
    root = Path(__file__).resolve().parents[1] / 'write'
    assert {path.name for path in root.glob('*.py')} == {'__init__.py', 'commit_callback.py', 'postpone_bucket.py'}


def test_execution_package_layout():
    root = Path(__file__).resolve().parents[1] / 'execution'
    modules = {path.name for path in root.iterdir() if path.is_file() and path.suffix == '.py'}
    packages = {path.name for path in root.iterdir()
                if path.is_dir() and any(path.glob('*.py'))}
    assert modules == {'__init__.py'}
    assert packages == {'common', 'python', 'native'}


@pytest.mark.skipif(sys.version_info < (3, 7), reason='Python 3.6 retains eager package exports')
def test_common_adapters_do_not_load_either_execution_backend():
    source = r"""
import importlib
import importlib.abc
import sys

class RejectExecution(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if fullname == 'pypaimon.execution' or fullname.startswith('pypaimon.execution.'):
            raise AssertionError('A common adapter imported an execution backend: ' + fullname)

sys.meta_path.insert(0, RejectExecution())
modules = [
    'pypaimon.read.table_read', 'pypaimon.common.read_support',
    'pypaimon.diagnostics.read_explain', 'pypaimon.table.source.vector_search_builder',
    'pypaimon.write.commit_callback', 'pypaimon.write.postpone_bucket',
    'pypaimon.table.data_evolution_merge_into',
    'pypaimon.globalindex.vindex_options',
    'pypaimon.table.system.system_table_read', 'pypaimon.table.system.system_table_scan',
    'pypaimon.manifest.reader', 'pypaimon.manifest.schema.manifest_entry',
    'pypaimon.catalog.catalog_utils', 'pypaimon.catalog.catalog_factory',
    'pypaimon.catalog.catalog_context', 'pypaimon.catalog.metadata',
    'pypaimon.multimodal.query', 'pypaimon.multimodal.temporal',
    'pypaimon.table.source.deletion_file', 'pypaimon.index.deletion_vector_meta',
    'pypaimon.index.index_file_meta',
    'pypaimon.data.map_shared_shredding',
    'pypaimon.data.variant_path',
    'pypaimon.tag.tag_manager', 'pypaimon.consumer.consumer_manager',
    'pypaimon.changelog.changelog_manager', 'pypaimon.branch.branch_manager',
    'pypaimon.snapshot.time_travel_util',
    'pypaimon.schema.arrow_schema', 'pypaimon.schema.data_types',
    'pypaimon.schema.schema_manager', 'pypaimon.table.paths', 'pypaimon.table.simple_table',
    'pypaimon.common.auth_transform',
    'pypaimon.common.predicate',
    'pypaimon.common.uri_reader', 'pypaimon.table.format',
    'pypaimon.common.file_io',
]
from pypaimon.table.system.system_table_loader import SYSTEM_TABLES
modules.extend('pypaimon.table.system.' + name + '_table' for name in SYSTEM_TABLES)
for name in modules:
    importlib.import_module(name)

from pypaimon.table.table_factory import is_rust_table
assert not is_rust_table(object())
from pypaimon.table.paths import TablePaths
from types import SimpleNamespace
from pypaimon.common.options import CoreOptions
paths = TablePaths('/warehouse', CoreOptions.from_dict({}))
index = SimpleNamespace(file_name='existing', external_path=None)
assert paths.index_file_path(index) == '/warehouse/index/existing'
assert paths.bucket_index_path(('x',), 0, index) == '/warehouse/index/existing'
index.external_path = '/external/existing'
assert paths.index_file_path(index) == paths.bucket_index_path(('x',), 0, index) == index.external_path
assert not any(name == 'pypaimon.execution' or name.startswith('pypaimon.execution.')
               for name in sys.modules)
"""
    result = subprocess.run([sys.executable, '-c', source],
                            stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                            universal_newlines=True, timeout=30)
    assert result.returncode == 0, result.stdout + result.stderr


def test_python_writers_allocate_external_paths():
    from types import SimpleNamespace

    from pypaimon.common.options import CoreOptions
    from pypaimon.execution.python.common.external_path_provider import ExternalPathProvider, IndexPathProvider
    from pypaimon.execution.python.table_paths import PythonTablePaths
    from pypaimon.schema.data_types import AtomicType, DataField

    options = CoreOptions.from_dict({
        'global-index.external-paths': '/a,/b',
        'data-file.external-paths': 'file:///external',
        'data-file.external-paths.strategy': 'round-robin',
    })
    table = SimpleNamespace(table_path='/warehouse', options=options,
                            partition_keys_fields=[DataField(0, 'p', AtomicType('STRING'))])
    table.path_factory = lambda: PythonTablePaths(table)
    indexes = IndexPathProvider(table)
    assert {indexes.new_root_path(), indexes.new_root_path()} == {'/a', '/b'}
    provider = ExternalPathProvider.for_bucket(table, ('x',), 0)
    assert provider.get_next_external_data_path('data.parquet').endswith('/external/p=x/bucket-0/data.parquet')


@pytest.mark.skipif(sys.version_info < (3, 7), reason='Python 3.6 retains eager package exports')
def test_partition_listing_does_not_import_system_tables():
    source = r"""
import sys
from types import SimpleNamespace
from pypaimon.data.timestamp import Timestamp
from pypaimon.execution.python.manifest.partition_listing import partition_entries
from pypaimon.execution.python.utils.temporal_utils import metadata_local_millis
from pypaimon.table.row.generic_row import GenericRow
table = SimpleNamespace(metadata_reader=lambda: SimpleNamespace(partition_spec=lambda row: {}))
file = SimpleNamespace(creation_time=Timestamp(metadata_local_millis(1700000000123)), file_size=8, row_count=1)
entry = SimpleNamespace(partition=GenericRow([], []), file=file, total_buckets=1)
stats, = partition_entries(table, [entry])
assert stats.last_file_creation_time == 1700000000123
assert not any(name.startswith("pypaimon.execution.python.read.system") for name in sys.modules)
"""
    subprocess.run([sys.executable, '-c', source], check=True, timeout=30)


def test_file_io_managers_require_an_explicit_backend(tmp_path):
    from inspect import isabstract

    from pypaimon import TagManager
    from pypaimon.consumer import Consumer, ConsumerManager
    from pypaimon.execution.python.consumer_manager import PythonConsumerManager
    from pypaimon.execution.python.tag_manager import PythonTagManager
    from pypaimon.execution.python.filesystem.local_file_io import LocalFileIO

    path = str(tmp_path)
    file_io = LocalFileIO(path)
    for interface in (ConsumerManager, TagManager):
        assert isabstract(interface)
        with pytest.raises(TypeError):
            interface(file_io, path)

    consumers = PythonConsumerManager(file_io, path)
    assert isinstance(consumers, ConsumerManager)
    consumers.reset_consumer('job', Consumer(3))
    assert consumers.consumer('job') == Consumer(3)
    tags = PythonTagManager(file_io, path)
    assert isinstance(tags, TagManager)
    assert tags.tag_path('saved') == path + '/tag/tag-saved'
    assert tags.get('saved') is None


def test_bucket_indexes_preserve_literal_escapes_in_file_uris():
    from types import SimpleNamespace

    from pypaimon.common.options import CoreOptions
    from pypaimon.execution.python.table_paths import PythonTablePaths
    from pypaimon.schema.data_types import AtomicType, DataField

    options = CoreOptions.from_dict({'index-file-in-data-file-dir': 'true'})
    paths = PythonTablePaths(SimpleNamespace(
        table_path='file:///warehouse/t', options=options,
        partition_keys_fields=[DataField(0, 'p#t', AtomicType('STRING'))]))
    index = SimpleNamespace(file_name='idx', external_path=None)
    directory = paths.bucket_index_directory(('a/b%',), 2)
    assert directory == '/warehouse/t/p%23t=a%2Fb%25/bucket-2'
    assert paths.bucket_index_path(('a/b%',), 2, index) == directory + '/idx'
    index.external_path = 'file:///external/p=a%2Fb/idx'
    assert paths.bucket_index_path(('a/b%',), 2, index) == '/external/p=a%2Fb/idx'


def test_snapshot_loader_annotation_resolves():
    from typing import Optional, get_type_hints

    from pypaimon.execution.python.snapshot.snapshot_loader import SnapshotLoader
    from pypaimon.execution.python.snapshot_manager import SnapshotManager

    assert get_type_hints(SnapshotManager.__init__)['snapshot_loader'] == Optional[SnapshotLoader]


@pytest.mark.execution_defaults
def test_restored_stream_commit_publishes_empty_checkpoints(tmp_path):
    import pickle
    import pyarrow as pa
    from pypaimon import CatalogFactory, Schema

    catalog = CatalogFactory.create({'warehouse': str(tmp_path), 'native.enabled': False})
    catalog.create_database('db', True)
    catalog.create_table('db.t', Schema.from_pyarrow_schema(pa.schema([('id', pa.int32())])), False)
    table = catalog.get_table('db.t')
    commit = table.new_stream_write_builder().new_commit()
    try:
        commit.commit([], 1)
        restored = pickle.loads(pickle.dumps(commit))
    finally:
        commit.close()
    try:
        restored.commit([], 2)
        assert table.snapshot_manager().get_latest_snapshot().commit_identifier == 2
    finally:
        restored.close()
