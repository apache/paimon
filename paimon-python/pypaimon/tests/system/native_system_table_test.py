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

"""End-to-end tests for the ``$files`` system table."""

from types import SimpleNamespace
from unittest.mock import patch

import pyarrow as pa
import pytest

from pypaimon.schema.data_types import AtomicType, DataField, RowType
from pypaimon.execution.native.read.system_table import try_read_native_system_table


def _table(name='files', enabled=True):
    return SimpleNamespace(
        base_table=SimpleNamespace(
            table_path='file:///warehouse/db.db/t',
            options=SimpleNamespace(native_read_enabled=lambda: enabled)),
        system_table_name=lambda: name,
        row_type=lambda: RowType(False, [DataField(0, 'id', AtomicType('INT', nullable=False))]))


@pytest.mark.parametrize('reason', ['disabled', 'no-runtime', 'custom-io', 'unknown-table'])
def test_unsupported_metadata_reads_do_not_create_native_tables(reason):
    table = _table('unknown' if reason == 'unknown-table' else 'files', enabled=reason != 'disabled')
    with patch('pypaimon.execution.native.read.system_table.native_runtime_available',
               return_value=reason != 'no-runtime'):
        with patch('pypaimon.execution.native.read.system_table._native_catalog_supported',
                   return_value=reason != 'custom-io'):
            with patch('pypaimon.execution.native.read.system_table._native_table') as create:
                assert try_read_native_system_table(table) is None
                create.assert_not_called()


def _read_with_native_result(result=None, error=None):
    with patch('pypaimon.execution.native.read.system_table.native_runtime_available', return_value=True):
        with patch('pypaimon.execution.native.read.system_table._native_catalog_supported', return_value=True):
            with patch('pypaimon.execution.native.read.system_table._native_table') as create:
                native = create.return_value
                native.location.return_value = '/warehouse/db.db/t'
                reader = native._new_system_read_with_catalog_location.return_value
                reader.read.return_value = result
                reader.read.side_effect = error
                table = try_read_native_system_table(_table())
                native._new_system_read_with_catalog_location.assert_called_once_with(
                    'files', 'file:/warehouse/db.db/t')
                return table


def test_native_read_failure_is_propagated():
    with pytest.raises(RuntimeError, match='metadata read failed'):
        _read_with_native_result(error=RuntimeError('metadata read failed'))


def test_native_empty_result_uses_declared_schema():
    batch = pa.record_batch([pa.array([], type=pa.int32())], names=['id'])
    result = _read_with_native_result(batch)
    assert result.num_rows == 0
    assert result.schema == pa.schema([pa.field('id', pa.int32(), nullable=False)])
