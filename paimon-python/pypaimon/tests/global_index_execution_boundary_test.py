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

"""Shared index contracts and Native builds do not load Python index executors."""

from pathlib import Path
import subprocess
import sys
import textwrap

import pytest


def test_batch_reader_collects_in_query_order_without_blocking():
    from concurrent.futures import Future
    from types import SimpleNamespace

    from pypaimon.globalindex import GlobalIndexReader

    class Reader(GlobalIndexReader):
        def visit_vector_search(self, vector_search):
            return pending[vector_search]

        def close(self):
            pass

    reader = Reader()
    batch = SimpleNamespace(vector_count=2, for_index=lambda i: i)
    pending = [Future(), Future()]
    result = reader.visit_batch_vector_search(batch)
    pending[1].set_result('second')
    assert not result.done()
    pending[0].set_result('first')
    assert result.result(timeout=1) == ['first', 'second']

    pending = [Future(), Future()]
    result = reader.visit_batch_vector_search(batch)
    pending[0].set_exception(ValueError("invalid vector"))
    pending[1].set_result(None)
    with pytest.raises(ValueError, match="invalid vector"):
        result.result(timeout=1)


def test_index_metadata_does_not_load_array_libraries_or_execution():
    script = r"""
import sys
from pypaimon.index.index_file_meta import IndexFileMeta
from pypaimon.globalindex.global_index_meta import CENTROID_INDEX_MAGIC, GlobalIndexMeta
from pypaimon.globalindex import global_index_meta, global_index_reader, index_request, index_types

assert index_types.FULL_TEXT_IDENTIFIER == 'full-text'
assert 'ivf-flat' in index_types.VINDEX_IDENTIFIERS
assert not hasattr(global_index_meta, 'range_vector_index_file')
assert not hasattr(global_index_reader, '_BatchVectorReader')
assert not hasattr(index_request, 'IndexRequest')

meta = GlobalIndexMeta(0, 1, 2, [3], CENTROID_INDEX_MAGIC + b"\x01R")
assert meta.has_centroid_scalar_fields() and meta.is_centroid_router()
assert not hasattr(meta, 'index_field_ids')
assert 'pyarrow' not in sys.modules and 'numpy' not in sys.modules
assert 'pypaimon.execution.python' not in sys.modules
"""
    subprocess.run([sys.executable, '-c', script], check=True, timeout=30)


def test_index_read_build_and_drop_do_not_import_python_index_execution():
    script = r"""
import importlib.abc
import sys
from types import ModuleType, SimpleNamespace
from unittest.mock import Mock, patch

class RejectPythonIndexes(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if fullname == 'ray' or fullname.startswith('pypaimon.ray'):
            raise AssertionError('Ray integration imported for a local index: ' + fullname)
        if fullname.startswith('pypaimon.execution.python'):
            raise AssertionError('Python index execution imported: ' + fullname)
        if fullname in ('paimon_vindex', 'paimon_ftindex', 'lumina'):
            raise AssertionError('Python index SDK imported: ' + fullname)

sys.meta_path.insert(0, RejectPythonIndexes())
from pypaimon.common.options.core_options import CoreOptions
from pypaimon.common.options.options import Options
from pypaimon.common.predicate import Predicate
from pypaimon.globalindex import GlobalIndexBuilder, GlobalIndexDropper
from pypaimon.globalindex.global_index_reader import GlobalIndexReader
from pypaimon.globalindex.global_index_result import GlobalIndexResult
from pypaimon.globalindex.global_index_meta import GlobalIndexMeta
from pypaimon.globalindex.index_types import VINDEX_IDENTIFIERS
from pypaimon.schema.data_types import ArrayType, AtomicType, DataField
from pypaimon.execution.native.write import builder as native_write, native_index_build

runtime = ModuleType('pypaimon_rust')
runtime.__path__ = []
ffi = ModuleType('pypaimon_rust.datafusion')
ffi.GlobalIndexBuildBuilder = SimpleNamespace(supports_index_type=lambda kind: True)
ffi.GlobalIndexDropBuilder = SimpleNamespace(supports_index_type=lambda kind: True)
sys.modules['pypaimon_rust'] = runtime
sys.modules['pypaimon_rust.datafusion'] = ffi

native = Mock()
for name in ('with_index_column', 'with_index_columns', 'with_index_type', 'with_options'):
    getattr(native, name).return_value = native
native.build.return_value = []
native_table = Mock()
native_table.new_global_index_build_builder.return_value = native
native_table.new_global_index_drop_builder.return_value = native
options = CoreOptions(Options({
    'bucket': '-1', 'row-tracking.enabled': 'true', 'native.enabled': 'true',
}))
table = SimpleNamespace(
    is_snapshot_pinned=lambda: False,
    _write=native_write, options=options, identifier='db.table', is_primary_key_table=False,
    partition_keys=['pt'],
    field_dict={'embedding': DataField(0, 'embedding', ArrayType('ARRAY', AtomicType('FLOAT')))},
)
def copy_table(values):
    copied = SimpleNamespace(**vars(table))
    copied.options = CoreOptions(Options(dict(table.options.to_map(), **values)))
    return copied
table.copy_without_time_travel = copy_table
# An empty Native result is a successful build/drop, never a Python fallback.
with patch.object(native_index_build, '_native_table', return_value=native_table):
    for kind in ('btree', 'bitmap', 'full-text') + VINDEX_IDENTIFIERS:
        for request in (GlobalIndexBuilder, GlobalIndexDropper):
            assert request(table, 'embedding', index_type=kind).build() == []
            native.with_index_columns.assert_called_with(['embedding'])
            native.with_index_type.assert_called_with(kind)
    assert native.build.call_count == 2 * (3 + len(VINDEX_IDENTIFIERS))
    native.with_partition_filter.assert_not_called()
    predicate = Predicate('equal', 1, 'pt', [2])
    for request in (GlobalIndexBuilder, GlobalIndexDropper):
        native.with_partition_filter.reset_mock()
        request(table, 'embedding', partition_filter=predicate).build()
        native.with_partition_filter.assert_called_once_with(predicate)

assert not any(name.startswith('pypaimon.execution.python') for name in sys.modules)
"""
    result = subprocess.run(
        [sys.executable, '-c', textwrap.dedent(script)],
        cwd=str(Path(__file__).resolve().parents[2]),
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, universal_newlines=True,
    )
    assert result.returncode == 0, result.stdout + result.stderr


def test_local_python_index_build_does_not_import_ray_integration():
    script = r"""
import importlib.abc
import sys
from types import SimpleNamespace
from unittest.mock import Mock

class RejectRay(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if fullname == 'ray' or fullname.startswith('pypaimon.ray'):
            raise AssertionError('Ray integration imported for a local index: ' + fullname)

sys.meta_path.insert(0, RejectRay())
from pypaimon.common.options.core_options import CoreOptions
from pypaimon.common.options.options import Options
from pypaimon.globalindex.create_global_index import GlobalIndexBuilder
from pypaimon.globalindex.index_types import VINDEX_IDENTIFIERS
from pypaimon.schema.data_types import ArrayType, AtomicType, DataField

from pypaimon.execution.python.write import builder as python_write

read_builder = Mock()
read_builder.new_scan.return_value.plan.return_value.splits.return_value = []
table = SimpleNamespace(
    is_snapshot_pinned=lambda: False,
    _write=python_write, options=CoreOptions(Options({
        'bucket': '-1', 'row-tracking.enabled': 'true', 'native.enabled': 'false',
    })),
    identifier='db.table', is_primary_key_table=False,
    field_dict={'embedding': DataField(0, 'embedding', ArrayType('ARRAY', AtomicType('FLOAT')))},
    new_read_builder=lambda: read_builder,
)
for kind in ('btree', 'bitmap', 'full-text') + VINDEX_IDENTIFIERS:
    builder = GlobalIndexBuilder(table, 'embedding', index_type=kind)
    assert builder.build() == []
    try:
        builder.build(execution='local', concurrency=1)
    except ValueError as error:
        assert "execution='ray'" in str(error)
    else:
        raise AssertionError('Local index build accepted Ray-only options')
assert not any(name == 'ray' or name.startswith('pypaimon.ray') for name in sys.modules)
"""
    result = subprocess.run(
        [sys.executable, '-c', textwrap.dedent(script)],
        cwd=str(Path(__file__).resolve().parents[2]),
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, universal_newlines=True,
    )
    assert result.returncode == 0, result.stdout + result.stderr


@pytest.mark.skipif(sys.version_info < (3, 7), reason='Python 3.6 retains eager package exports')
def test_public_index_exports_are_backend_independent_contracts():
    script = r"""
import importlib.abc
import pickle
import sys

class RejectExecution(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if fullname == 'pypaimon.execution' or fullname.startswith('pypaimon.execution.'):
            raise AssertionError('Public index export imported execution: ' + fullname)

sys.meta_path.insert(0, RejectExecution())
import pypaimon.globalindex as indexes

from concurrent.futures import Future
from types import SimpleNamespace

class PartialReader(indexes.GlobalIndexReader):
    def visit_vector_search(self, vector_search):
        future = Future()
        future.set_result(vector_search)
        return future

    def close(self):
        pass

reader = PartialReader()
for count in (0, 2):
    batch = SimpleNamespace(vector_count=count, for_index=lambda i: i)
    assert reader.visit_batch_vector_search(batch).result(timeout=1) == list(range(count))
ref = indexes.FieldRef(0, 'id', 'INT')
assert reader.visit_equal(field_ref=ref, literal=2).result() is None
assert reader.visit_is_null(field_ref=ref).result() is None
assert reader.visit_in(field_ref=ref, literals=[2]).result() is None
assert reader.visit_not_between(field_ref=ref, min_v=1, max_v=3).result() is None
for name in indexes.__all__:
    exported = getattr(indexes, name)
    # Existing public import paths still resolve in transported references.
    reference = ('cpypaimon.globalindex\n%s\n.' % name).encode('ascii')
    assert pickle.loads(reference) is exported
for name in ('GlobalIndexEvaluator', 'DataEvolutionGlobalIndexScanner',
             'KeySerializer', 'MemorySliceInput', 'OffsetGlobalIndexReader',
             'SortedFileGlobalIndexReader', 'SortedFileMetaSelector'):
    assert name not in indexes.__all__ and not hasattr(indexes, name), name
assert not any(name == 'pypaimon.execution' or name.startswith('pypaimon.execution.')
               for name in sys.modules)
"""
    result = subprocess.run(
        [sys.executable, '-c', textwrap.dedent(script)],
        cwd=str(Path(__file__).resolve().parents[2]),
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, universal_newlines=True,
    )
    assert result.returncode == 0, result.stdout + result.stderr


@pytest.mark.parametrize('first', ['builders', 'functions', 'modules'])
def test_index_functions_are_callable_in_any_import_order(first):
    imports = {
        'builders': 'from pypaimon.globalindex import GlobalIndexBuilder, GlobalIndexDropper',
        'functions': 'from pypaimon.globalindex import create_global_index, drop_global_index',
        'modules': 'import pypaimon.globalindex.create_global_index, pypaimon.globalindex.drop_global_index',
    }
    script = imports[first] + """
from pypaimon.globalindex import create_global_index, drop_global_index
from pypaimon.globalindex import GlobalIndexBuilder, GlobalIndexDropper
from pypaimon.globalindex.create_global_index import GlobalIndexBuilder as Builder
from pypaimon.globalindex.drop_global_index import GlobalIndexDropper as Dropper
from typing import get_type_hints, List, Optional
from pypaimon.common.predicate import Predicate
from pypaimon.table.sink import BatchCommitMessage
for action, builder in [(create_global_index, Builder), (drop_global_index, Dropper)]:
    assert get_type_hints(action)['partition_filter'] == Optional[Predicate]
    assert get_type_hints(builder.build)['return'] == List[BatchCommitMessage]
assert Builder is GlobalIndexBuilder and Dropper is GlobalIndexDropper
assert callable(create_global_index) and callable(drop_global_index)
"""
    subprocess.run([sys.executable, '-c', script], check=True, timeout=30)
