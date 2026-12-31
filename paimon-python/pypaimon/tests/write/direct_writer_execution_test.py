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

"""Writer preparation and backend isolation through the table builders."""

from pathlib import Path
import subprocess
import sys
from unittest.mock import patch

import pyarrow as pa
import pytest

from pypaimon import CatalogFactory, Schema


def _table(tmp_path, native=True, postpone=False):
    catalog = CatalogFactory.create({'warehouse': str(tmp_path), 'native.enabled': native})
    catalog.create_database('default', True)
    schema = pa.schema([('id', pa.int32()), ('value', pa.int32())])
    catalog.create_table('default.direct', Schema.from_pyarrow_schema(
        schema, primary_keys=['id'] if postpone else [], options={
            'bucket': '-2' if postpone else '-1', 'postpone.default-bucket-num': '2',
        }), False)
    return catalog.get_table('default.direct'), schema


@pytest.mark.python_only
@pytest.mark.parametrize('overwrite', [False, True])
def test_explicit_python_postpone_only_builds_planner_for_distributed_input(tmp_path, overwrite):
    table, _ = _table(tmp_path, native=False, postpone=True)
    with patch('pypaimon.execution.python.write.postpone_bucket.PythonPostponeBucketPlanner._load_bucket_metadata',
               side_effect=AssertionError('worker reloaded table metadata')):
        writer = table._write.postpone_write_builder(table, {(): 2}).new_write()
        try:
            assert writer._planner is None
            options = writer._distributed_write_options(overwrite=overwrite)
            assert options['postpone_bucket_planner'].current_plan() == {(): 2}
        finally:
            writer.close()


@pytest.mark.execution_defaults
def test_native_batch_preparation_failure_consumes_one_attempt(tmp_path):
    table, _ = _table(tmp_path)
    writer = table.new_batch_write_builder().new_write()
    try:
        writer._native_writer.close()
        with pytest.raises(TypeError):
            writer.prepare_commit(1)
        with pytest.raises(RuntimeError, match='closed'):
            writer.prepare_commit()
        with pytest.raises(RuntimeError, match='one-time committing'):
            writer.prepare_commit()
    finally:
        writer.close()


@pytest.mark.execution_defaults
def test_native_stream_preparation_validates_before_io_and_supports_multiple_rounds(tmp_path):
    table, schema = _table(tmp_path)
    writer = table.new_stream_write_builder().new_write()
    try:
        with pytest.raises(TypeError):
            writer.prepare_commit()
        for identifier in (None, 7.5, '7'):
            with pytest.raises(TypeError):
                writer.prepare_commit(identifier)
        for identifier in (7, 8):
            writer.write_arrow(pa.table({'id': [identifier], 'value': [10]}, schema=schema))
            assert writer.prepare_commit(identifier)
    finally:
        writer.close()


@pytest.mark.parametrize('method', ['new_batch_write_builder', 'new_stream_write_builder'])
@pytest.mark.execution_defaults
def test_native_writer_never_imports_python_execution(tmp_path, method):
    source = r'''
import importlib.abc
import sys

class BlockPythonExecution(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if fullname == 'pypaimon.execution.python' or fullname.startswith('pypaimon.execution.python.'):
            raise AssertionError('Native imported Python execution: ' + fullname)

sys.meta_path.insert(0, BlockPythonExecution())
import pyarrow as pa
from pypaimon import CatalogFactory, Schema

catalog = CatalogFactory.create({'warehouse': sys.argv[2], 'native.enabled': True})
catalog.create_database('default', True)
schema = pa.schema([('id', pa.int32()), ('value', pa.int32())])
catalog.create_table('default.direct', Schema.from_pyarrow_schema(
    schema, options={'bucket': '-1'}), False)
table = catalog.get_table('default.direct')
writer = getattr(table, sys.argv[1])().new_write()
try:
    writer.write_arrow(pa.table({'id': [1], 'value': [10]}, schema=schema))
    assert writer.prepare_commit(7) if 'stream' in sys.argv[1] else writer.prepare_commit()
finally:
    writer.close()
assert not any(name.startswith('pypaimon.execution.python') for name in sys.modules)
'''
    result = subprocess.run(
        [sys.executable, '-c', source, method, str(tmp_path / 'warehouse')],
        cwd=str(Path(__file__).resolve().parents[3]),
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, universal_newlines=True, timeout=90)
    assert result.returncode == 0, result.stdout + result.stderr
