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
    'pypaimon.read.table_read', 'pypaimon.read.read_support',
    'pypaimon.read.read_explain', 'pypaimon.table.source.vector_search_builder',
    'pypaimon.write.write_builder',
    'pypaimon.write.table_update', 'pypaimon.write.input_adapter',
    'pypaimon.write.merge_transform',
    'pypaimon.globalindex.vindex_reader', 'pypaimon.globalindex.vindex_input',
    'pypaimon.table.system.system_table_read', 'pypaimon.table.system.system_table_scan',
    'pypaimon.manifest.reader', 'pypaimon.manifest.schema.manifest_entry',
    'pypaimon.catalog.catalog_utils', 'pypaimon.catalog.catalog_factory',
    'pypaimon.catalog.catalog_context', 'pypaimon.catalog.metadata',
    'pypaimon.multimodal.query', 'pypaimon.multimodal.temporal',
    'pypaimon.table.source.deletion_file', 'pypaimon.index.deletion_vector_meta',
    'pypaimon.index.index_file_meta',
    'pypaimon.index.dynamic_bucket', 'pypaimon.data.map_shared_shredding',
    'pypaimon.data.variant_shredding', 'pypaimon.data.variant_path',
    'pypaimon.tag.tag_manager', 'pypaimon.consumer.consumer_manager',
    'pypaimon.changelog.changelog_manager', 'pypaimon.branch.branch_manager',
    'pypaimon.snapshot.time_travel_util',
    'pypaimon.schema.arrow_schema', 'pypaimon.schema.data_types',
    'pypaimon.schema.schema_manager', 'pypaimon.utils.file_store_path_factory',
    'pypaimon.common.predicate_json_parser',
    'pypaimon.common.predicate',
    'pypaimon.common.uri_reader', 'pypaimon.table.format',
    'pypaimon.table.object', 'pypaimon.common.file_io',
]
from pypaimon.table.system.system_table_loader import SYSTEM_TABLES
modules.extend('pypaimon.table.system.' + name + '_table' for name in SYSTEM_TABLES)
for name in modules:
    importlib.import_module(name)

from pypaimon.table.table_factory import is_rust_table
assert not is_rust_table(object())
from pypaimon.utils.file_store_path_factory import FileStorePathFactory
factory = FileStorePathFactory(
    '/warehouse', ['p'], '__DEFAULT_PARTITION__', 'parquet', 'data-', 'changelog-',
    False, False, 'zstd', global_index_external_paths=['/a', '/b'])
indexes = factory.global_index_path_factory()
assert indexes.to_path('existing') == factory.index_path() + '/existing'
assert factory.relative_bucket_path(('x',), 0, canonical_partition=True) == 'p=x/bucket-0'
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
    from pypaimon.utils.file_store_path_factory import FileStorePathFactory

    factory = FileStorePathFactory(
        '/warehouse', ['p'], '__DEFAULT_PARTITION__', 'parquet', 'data-', 'changelog-',
        False, False, 'zstd', global_index_external_paths=['/a', '/b'])
    table = SimpleNamespace(path_factory=lambda: factory, options=CoreOptions.from_dict({
        'data-file.external-paths': 'file:///external',
        'data-file.external-paths.strategy': 'round-robin',
    }))
    indexes = IndexPathProvider(table)
    assert {indexes.new_root_path(), indexes.new_root_path()} == {'/a', '/b'}
    provider = ExternalPathProvider.for_bucket(table, ('x',), 0)
    assert provider.get_next_external_data_path('data.parquet').endswith('/external/p=x/bucket-0/data.parquet')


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
