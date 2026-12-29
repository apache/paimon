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

"""Execution packages hold paired Paimon backends, not common adapters."""

from pathlib import Path
import subprocess
import sys

import pytest


def test_execution_package_contains_only_backend_implementations():
    root = Path(__file__).resolve().parents[1] / 'execution'
    modules = {path.name for path in root.iterdir() if path.is_file() and path.suffix == '.py'}
    packages = {path.name for path in root.iterdir()
                if path.is_dir() and any(path.glob('*.py'))}
    assert modules == {'__init__.py'}
    assert packages == {'python', 'native'}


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
    'pypaimon.write.merge_condition', 'pypaimon.write.merge_transform',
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
    'pypaimon.changelog.changelog_manager', 'pypaimon.branch.filesystem_branch_manager',
    'pypaimon.snapshot.time_travel_util',
    'pypaimon.schema.arrow_schema', 'pypaimon.schema.data_types',
    'pypaimon.schema.schema_manager', 'pypaimon.utils.file_store_path_factory',
    'pypaimon.common.predicate_json_parser',
    'pypaimon.common.predicate', 'pypaimon.common.arrow_predicate',
    'pypaimon.common.external_path_provider',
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
    False, False, 'zstd', external_paths=['/external'], external_path_strategy='round-robin')
provider = factory.create_external_path_provider(('x',), 0, canonical_partition=True)
assert provider.get_next_external_data_path('data.parquet') == '/external/p=x/bucket-0/data.parquet'
assert not any(name == 'pypaimon.execution' or name.startswith('pypaimon.execution.')
               for name in sys.modules)
"""
    result = subprocess.run([sys.executable, '-c', source],
                            stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                            universal_newlines=True, timeout=30)
    assert result.returncode == 0, result.stdout + result.stderr


@pytest.mark.parametrize('name', [
    'catalog.filesystem_catalog_loader',
    'catalog.jdbc_catalog',
    'catalog.jdbc_catalog_loader',
    'catalog.table_rollback',
    'common.delta_varint_compressor',
    'common.jindo',
    'common.mp4_moov',
    'common.range_read_session',
    'common.transform_schema',
    'common.user_agent',
    'globalindex.global_index_evaluation',
    'index.data_evolution_index_source_meta',
    'index.file_index_format',
    'index.pk.primary_key_index_source_file',
    'index.pk.primary_key_index_source_meta',
    'read.partition_info',
    'read.reader.iface.record_batch_reader',
    'read.reader.iface.record_iterator',
    'read.reader.iface.record_reader',
    'schema.data_type_casts',
    'schema.default_value',
    'snapshot.catalog_snapshot_commit',
    'snapshot.renaming_snapshot_commit',
    'snapshot.snapshot_loader',
    'table.rollback_helper',
    'table.row.key_value',
    'table.row.projected_row',
    'table.source.primary_key_sorted_index_result',
    'utils.data_evolution_utils',
    'utils.file_type',
    'utils.range_helper',
    'common.blob_index_cache',
    'common.decimal_arrow_predicate',
    'read.sequence_fields',
])
def test_legacy_execution_imports_resolve_to_the_same_module(name):
    from importlib import import_module

    legacy = import_module('pypaimon.' + name)
    assert legacy is import_module('pypaimon.execution.python.' + name)


def test_legacy_pickle_names_and_exports():
    import pickle
    from pypaimon.execution.python.catalog.filesystem_catalog_loader import FileSystemCatalogLoader
    from pypaimon.execution.python.read.predicate import Equal
    from pypaimon.execution.python.snapshot.time_travel_util import TimeTravelUtil
    from pypaimon.execution.python.table.row.key_value import KeyValue

    for module, cls in [('catalog.filesystem_catalog_loader', FileSystemCatalogLoader),
                        ('table.row.key_value', KeyValue), ('common.predicate', Equal),
                        ('snapshot.time_travel_util', TimeTravelUtil)]:
        payload = 'cpypaimon.{}\n{}\n.'.format(module, cls.__name__).encode()
        assert pickle.loads(payload) is cls
        names = {}
        exec('from pypaimon.{} import *'.format(module), names)
        assert names[cls.__name__] is cls
