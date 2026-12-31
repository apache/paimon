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

"""Storage and table metadata must not eagerly load Python write engines."""

import subprocess
import sys
from types import ModuleType
from unittest.mock import patch

import pytest


def test_table_preparation_does_not_load_python_write_implementations():
    source = """
import importlib.abc
import sys
from unittest.mock import Mock

class RejectPythonWriters(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if fullname.startswith('pypaimon.execution.python'):
            raise AssertionError('Native preparation loaded a Python writer: ' + fullname)

sys.meta_path.insert(0, RejectPythonWriters())
from pypaimon.common.identifier import Identifier
from pypaimon.common.options import Options
from pypaimon.execution.native.file_io import RustFileIO
from pypaimon.schema.table_schema import TableSchema
from pypaimon.execution.native.rust_table import RustTable

handle = Mock()
handle.branch.return_value = 'main'
table = RustTable(RustFileIO(handle, Options({})), Identifier('db', 't'), '/db/t', TableSchema(), native=handle)
assert not hasattr(table, 'catalog_environment')
assert table._native_table() is handle
handle._with_catalog.assert_not_called()
assert RustTable.__module__ == 'pypaimon.execution.native.rust_table'
"""
    result = subprocess.run([sys.executable, '-c', source], stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                            universal_newlines=True, timeout=30)
    assert result.returncode == 0, result.stdout + result.stderr


def test_native_management_records_do_not_load_python_rest():
    source = """
import sys
from types import SimpleNamespace
from pypaimon.execution.native.catalog import records

resource = SimpleNamespace(resource_type=SimpleNamespace(name='TABLE'), database='db', table='orders',
                           function=None, view=None)
grant = SimpleNamespace(resource=resource, access='select', principal='analyst', columns=None,
                        expire_time='2027-01-01T00:00:00.123456Z')
policy = SimpleNamespace(resource=resource, principal='analyst', column_mask=None,
                         row_filter=SimpleNamespace(predicate='id > 0'))
listed = records.assignment(grant)
assert listed.get_access() == grant.access
assert listed.get_expire_time() == grant.expire_time
assert records.policy(policy).get_row_filter().get_predicate() == 'id > 0'
assert not any(name.startswith('pypaimon.execution.python.rest') for name in sys.modules)
"""
    subprocess.run([sys.executable, '-c', source], check=True, timeout=30)


def test_native_management_records_round_trip():
    sdk = pytest.importorskip('pypaimon_rust')
    if not hasattr(sdk, 'PermissionAssignment') or not hasattr(sdk, 'DataPolicy'):
        pytest.skip('This pypaimon-rust version predates management records')
    from pypaimon.execution.native.catalog import records
    from pypaimon.management.data_policy import DataPolicy
    from pypaimon.management.permission_assignment import PermissionAssignment
    from pypaimon.management.permission_resource import PermissionResource
    from pypaimon.management.resource_type import ResourceType
    from pypaimon.management.row_filter import RowFilter

    resource = PermissionResource(ResourceType.TABLE, 'db', 'orders', None, None)
    grant = PermissionAssignment(resource, 'select', 'analyst')
    policy = DataPolicy.row_filter(resource, RowFilter('id > 0'), 'analyst')
    listed = records.assignment(records.native_assignment(grant))
    assert listed.get_resource() == resource
    assert listed.get_principal() == grant.get_principal()
    assert listed.get_access() == grant.get_access()
    assert listed.get_columns() == grant.get_columns()
    assert listed.get_expire_time() == grant.get_expire_time()
    restored = records.policy(records.native_policy(policy))
    assert restored.get_resource() == resource
    assert restored.get_principal() == policy.get_principal()
    assert restored.get_row_filter().get_predicate() == 'id > 0'
    assert restored.get_column_mask() is None


@pytest.mark.parametrize('link', ['direct', 'cause', 'context'])
def test_loaded_fork_error_is_propagated_without_loading_native(link):
    from pypaimon.execution.native.runtime import propagate_fork_safety_error

    class ForkSafetyError(RuntimeError):
        pass

    sdk = ModuleType('pypaimon_rust')
    sdk.ForkSafetyError = ForkSafetyError
    failure = ForkSafetyError('inherited SDK state')
    wrapped = failure if link == 'direct' else RuntimeError('prefetch failed')
    if link == 'cause':
        wrapped.__cause__ = failure
    elif link == 'context':
        wrapped.__context__ = failure
    with patch.dict(sys.modules, {'pypaimon_rust': sdk, 'pypaimon.execution.native.runtime': None}):
        with pytest.raises(ForkSafetyError) as caught:
            propagate_fork_safety_error(wrapped)
    assert caught.value is failure


def test_loaded_fork_error_check_terminates_on_cyclic_exception_chain():
    from pypaimon.execution.native.runtime import propagate_fork_safety_error

    sdk = ModuleType('pypaimon_rust')
    sdk.ForkSafetyError = type('ForkSafetyError', (RuntimeError,), {})
    first, second = ValueError('first'), RuntimeError('second')
    first.__cause__, second.__context__ = second, first
    with patch.dict(sys.modules, {'pypaimon_rust': sdk, 'pypaimon.execution.native.runtime': None}):
        assert propagate_fork_safety_error(first) is None


def test_python_streaming_prefetch_failure_never_loads_native():
    source = """
import importlib.abc
import sys
from types import SimpleNamespace
from unittest.mock import Mock
import pytest

class BlockNative(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if fullname.startswith(('pypaimon.execution.native', 'pypaimon_rust')):
            raise AssertionError('Python prefetch loaded Native: ' + fullname)

sys.meta_path.insert(0, BlockNative())
from pypaimon.execution.python.read.streaming_table_scan import AsyncStreamingTableScan

scan = object.__new__(AsyncStreamingTableScan)
failure = OSError('prefetch unavailable')
scan._snapshot_manager = SimpleNamespace(find_next_scannable=Mock(side_effect=failure))
scan.follow_up_scanner = SimpleNamespace(should_scan=Mock())
scan._lookahead_size = 4
with pytest.raises(OSError) as caught:
    scan._fetch_plan_with_lookahead(1)
assert caught.value is failure
scan._snapshot_manager.find_next_scannable.assert_called_once_with(
    1, scan.follow_up_scanner.should_scan, lookahead_size=4)
assert not any(name.startswith(('pypaimon.execution.native', 'pypaimon_rust')) for name in sys.modules)
"""
    result = subprocess.run([sys.executable, '-c', source], stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                            universal_newlines=True, timeout=30)
    assert result.returncode == 0, result.stdout + result.stderr


def test_read_schema_and_commit_path_adapters_do_not_load_python_casts():
    source = """
import importlib.abc
import sys
from datetime import datetime
from decimal import Decimal
from types import SimpleNamespace
import pyarrow as pa

class BlockPythonCasts(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if fullname.startswith(('pypaimon.execution.python', 'pypaimon_rust')):
            raise AssertionError('Shared Native adapter loaded execution: ' + fullname)

sys.meta_path.insert(0, BlockPythonCasts())
from pypaimon.schema.arrow_schema import read_arrow_schema
from pypaimon.schema.data_types import ArrayType, AtomicType, DataField, RowType
from pypaimon.execution.native.read import table_read as native_read_api
from pypaimon.execution.native.write.native_commit import validate_file_store_messages
from pypaimon.execution.native.metadata import RustTablePaths
from pypaimon.common.options import CoreOptions
from pypaimon.table.row.generic_row import GenericRowDeserializer

fields = [DataField(0, 'nested', RowType(False, [
    DataField(1, 'values', ArrayType(False, AtomicType('INT', nullable=False)))]))]
schema = read_arrow_schema(fields)
assert schema.field('nested').nullable
assert schema.field('nested').type.field('values').nullable
assert schema.field('nested').type.field('values').type.value_field.nullable
assert pa.array([{'values': [1, None]}, None], type=schema.field('nested').type).to_pylist() == [
    {'values': [1, None]}, None]

partition = (Decimal('2.30'), datetime(2024, 1, 2, 3, 4, 5, 123456))
fields = [DataField(0, 'amount', AtomicType('DECIMAL(10,2)')),
          DataField(1, 'created', AtomicType('TIMESTAMP(6)'))]
def bucket_path(raw, bucket):
    assert tuple(GenericRowDeserializer.from_bytes(raw, fields).values) == partition
    assert bucket == 0
    return '/warehouse/from-rust/bucket-0'
table = SimpleNamespace(table_path='/warehouse', partition_keys=['amount', 'created'],
                        partition_keys_fields=fields,
                        options=CoreOptions.from_dict({'index-file-in-data-file-dir': 'true'}),
                        _native_table=lambda: SimpleNamespace(bucket_path=bucket_path))
factory = RustTablePaths(table)
table.path_factory = lambda: factory
path = '/warehouse/from-rust/bucket-0/data.parquet'
index = SimpleNamespace(file_name='index-1', external_path=None)
assert factory.bucket_index_path(partition, 0, index) == path.rsplit('/', 1)[0] + '/index-1'
index.external_path = '/previous-external-root/index-1'
assert factory.bucket_index_path(partition, 0, index) == index.external_path
file = SimpleNamespace(external_path=None, file_path=path, file_name='data.parquet')
message = SimpleNamespace(partition=partition, bucket=0, new_files=[file], changelog_files=[],
                          compact_before=[], compact_after=[], compact_changelog_files=[],
                          compact_index_adds=[], compact_index_deletes=[])
validate_file_store_messages(table, [message])
file.file_path = path + '.wrong'
try:
    validate_file_store_messages(table, [message])
except NotImplementedError as error:
    assert 'native.enabled=false' in str(error)
else:
    raise AssertionError('accepted non-canonical file path')
assert not any(name.startswith(('pypaimon.execution.python', 'pypaimon_rust')) for name in sys.modules)
"""
    result = subprocess.run([sys.executable, '-c', source], stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                            universal_newlines=True, timeout=30)
    assert result.returncode == 0, result.stdout + result.stderr


def test_all_native_adapters_import_without_python_execution_or_sdk_initialization():
    source = """
import importlib
import importlib.abc
import pkgutil
import sys

class BlockExecution(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if fullname.startswith(('pypaimon.execution.python', 'pypaimon_rust')):
            raise AssertionError('Native adapter initialized another executor: ' + fullname)

sys.meta_path.insert(0, BlockExecution())
from pypaimon.execution import native
for module in pkgutil.walk_packages(native.__path__, native.__name__ + '.'):
    importlib.import_module(module.name)

from unittest.mock import Mock
from pypaimon.execution.native.metadata import RustChangelogManager, RustConsumerManager, RustTagManager
from pypaimon.changelog import ChangelogManager
from pypaimon.consumer import ConsumerManager
from pypaimon.tag import TagManager
table = Mock(spec=['table_path', 'current_branch'], table_path='/warehouse/db/t/')
table.current_branch.return_value = 'dev'
tags = RustTagManager(table)
assert isinstance(tags, TagManager)
assert tags.tag_path('saved') == '/warehouse/db/t/branch/branch-dev/tag/tag-saved'
assert isinstance(RustConsumerManager(table), ConsumerManager)
table.file_io = Mock()
assert isinstance(RustChangelogManager(table), ChangelogManager)
assert not any(name.startswith(('pypaimon.execution.python', 'pypaimon_rust')) for name in sys.modules)
"""
    result = subprocess.run([sys.executable, '-c', source], stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                            universal_newlines=True, timeout=30)
    assert result.returncode == 0, result.stdout + result.stderr
