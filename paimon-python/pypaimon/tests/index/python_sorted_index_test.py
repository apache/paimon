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

"""Visibility and publication of Python-built sorted indexes."""

from dataclasses import replace
from decimal import Decimal
from pathlib import Path
from unittest.mock import patch
from urllib.parse import urlparse

import pyarrow as pa
import pytest

from pypaimon import CatalogFactory
from pypaimon.common.options.core_options import CoreOptions
from pypaimon.execution.python.index.data_evolution_index_source_meta import DataEvolutionIndexSourceMeta
from pypaimon.execution.python.manifest.index_manifest_file import IndexManifestFile
from pypaimon.execution.python.write.file_store_commit import CommitFailRetryResult, FileStoreCommit
from pypaimon.globalindex import GlobalIndexBuilder
from pypaimon.schema.data_types import AtomicType
from pypaimon.schema.schema_change import SchemaChange
from pypaimon.tests.index import sorted_index_build_test as indexes

pytestmark = pytest.mark.execution_defaults


@pytest.fixture
def catalog(tmp_path):
    catalog = CatalogFactory.create({'warehouse': str(tmp_path), 'native.enabled': False})
    catalog.create_database('default', True)
    return catalog


def test_missing_referenced_manifest_cannot_resurrect_rows_or_publish_an_index(catalog):
    table = indexes._create(catalog, options={'deletion-vectors.enabled': 'true'})
    indexes._append(table, [{'id': 0, 'name': 'deleted'}, {'id': 1, 'name': 'live'}])
    indexes._delete(table, [0])
    assert indexes._ids(table) == [1]
    snapshot = table.latest_snapshot()
    path = Path(urlparse(table.table_path).path) / 'manifest' / snapshot.index_manifest
    hidden = path.with_suffix('.hidden')
    path.rename(hidden)
    try:
        with pytest.raises(FileNotFoundError):
            indexes._ids(table)
        with pytest.raises(FileNotFoundError):
            table.create_global_index('id', 'btree')
    finally:
        hidden.rename(path)
    assert table.latest_snapshot().id == snapshot.id
    assert indexes._ids(table) == [1]


@pytest.mark.parametrize('action', ['THROW_ERROR', 'DROP_PARTITION_INDEX'])
def test_update_rechecks_index_built_between_attempts(catalog, action):
    coordinator = indexes._create(catalog, options={CoreOptions.GLOBAL_INDEX_COLUMN_UPDATE_ACTION.key(): action})
    # The coordinator predates the indexed column used by the workers.
    catalog.alter_table(coordinator.identifier, [SchemaChange.add_column('value', AtomicType('STRING'))])
    table = catalog.get_table(coordinator.identifier)
    indexes._append(table, [{'id': 1, 'value': 'old'}], indexes.SCHEMA.append(pa.field('value', pa.string())))
    if action == 'DROP_PARTITION_INDEX':
        # The first attempt schedules this file for deletion. It must not
        # carry that delete into the retry after a concurrent replacement.
        assert table.create_global_index('value', 'bitmap') == 1
    update = table.new_batch_write_builder().new_update()
    messages = update.update_by_arrow_with_row_id(pa.table({'_ROW_ID': [0], 'value': ['updated']}))
    original = FileStoreCommit._try_commit_once

    def concurrent_build(committer, **kwargs):
        if kwargs['retry_result'] is not None:
            return original(committer, **kwargs)
        with patch.object(FileStoreCommit, '_try_commit_once', original):
            if action == 'DROP_PARTITION_INDEX':
                assert table.drop_global_index('value', 'bitmap') == 1
            assert table.create_global_index('value', 'bitmap') == 1
        return CommitFailRetryResult(kwargs['latest_snapshot'])

    with patch.object(FileStoreCommit, '_try_commit_once', concurrent_build):
        if action == 'THROW_ERROR':
            with pytest.raises(RuntimeError, match='Conflicted columns'):
                indexes._commit(coordinator, messages)
            assert len(indexes._files(table)) == 1
        else:
            indexes._commit(coordinator, messages)
            assert not indexes._files(table)
        predicate = table.new_read_builder().new_predicate_builder().equal('value', 'updated')
        assert indexes._ids(table, predicate) == ([] if action == 'THROW_ERROR' else [1])


@pytest.mark.parametrize('action', ['THROW_ERROR', 'DROP_PARTITION_INDEX'])
def test_updates_keep_columns_scoped_to_each_partition(catalog, action):
    table = indexes._create(catalog, partitioned=True, options={
        CoreOptions.GLOBAL_INDEX_COLUMN_UPDATE_ACTION.key(): action})
    indexes._append(table, [{'id': 1, 'name': 'old', 'pt': 0}, {'id': 2, 'name': 'other', 'pt': 1}])
    assert table.create_global_index('name', partitions={'pt': 0}) == 1
    before = indexes._files(table)
    builder = table.new_batch_write_builder()
    first = builder.new_update().update_by_arrow_with_row_id(
        pa.table({'_ROW_ID': [0], 'id': pa.array([10], type=pa.int32())}))
    second = builder.new_update().update_by_arrow_with_row_id(pa.table({'_ROW_ID': [1], 'name': ['new']}))
    indexes._commit(table, first + second)
    assert indexes._files(table) == before
    assert indexes._ids(table) == [2, 10]


@pytest.mark.parametrize('kind', ['btree', 'bitmap'])
@pytest.mark.parametrize('source_schema', ['current', None, -1, 'absent'])
def test_changed_key_encoding_requires_atomic_replacement(catalog, kind, source_schema):
    schema = pa.schema([('id', pa.int32()), ('v', pa.decimal128(10, 2))])
    table = indexes._create(catalog, schema=schema, options={'sorted-index.records-per-file': '1'})
    indexes._append(table, [{'id': 1, 'v': Decimal('1.23')}, {'id': 2, 'v': Decimal('2.34')}], schema)
    staged = GlobalIndexBuilder(table, 'v', kind).build()
    if source_schema != 'current':
        for file in indexes._message_files(staged):
            file.global_index_meta.source_meta = (
                None if source_schema == 'absent' else DataEvolutionIndexSourceMeta(1, source_schema).serialize())
    indexes._commit(table, staged)
    old = indexes._files(table)
    assert len(old) == 2
    # Persist a legacy manifest with repeated ADDs. Each file must be deleted just once.
    manifest = IndexManifestFile(table)
    name = table.latest_snapshot().index_manifest
    entries = manifest.read(name)
    path = Path(urlparse(table.path_factory().manifest_path()).path)
    (path / manifest.write(entries + entries)).replace(path / name)
    catalog.alter_table(table.identifier, [SchemaChange.rename_column('id', 'key')])
    table = catalog.get_table(table.identifier)
    if source_schema == 'current':
        assert table.create_global_index('v', kind) == 0
    catalog.alter_table(table.identifier, [SchemaChange.rename_column('key', 'id')])
    table = catalog.get_table(table.identifier)
    snapshot = table.latest_snapshot()
    catalog.alter_table(table.identifier, [SchemaChange.update_column_type('v', AtomicType('DECIMAL(11, 3)'))])
    current = catalog.get_table(table.identifier)
    predicate = current.new_read_builder().new_predicate_builder()
    equal = predicate.equal('v', Decimal('1.230'))
    assert indexes._ids(current, equal) == [1]
    assert indexes._ids(current, predicate.greater_or_equal('v', Decimal('1.230'))) == [1, 2]
    messages = GlobalIndexBuilder(current, 'v', kind).build()
    assert indexes._files(current) == old
    assert sum(message.deleted_index_count() for message in messages) == len(old)
    indexes._commit(current, messages)
    assert len(indexes._files(current)) == 2
    indexes._assert_index_source(indexes._files(current), snapshot.id, current.table_schema.id)
    assert current.create_global_index('v', kind) == 0
    assert indexes._ids(current, equal) == [1]
    historical = table.copy({'scan.snapshot-id': str(snapshot.id)})
    assert indexes._ids(historical, historical.new_read_builder().new_predicate_builder().equal(
        'v', Decimal('1.23'))) == [1]


@pytest.mark.parametrize('kind', ['btree', 'bitmap'])
def test_stale_handle_cannot_replace_one_partition_of_a_newer_index(catalog, kind):
    schema = pa.schema([('id', pa.int32()), ('v', pa.decimal128(10, 2)), ('pt', pa.int32())])
    stale = indexes._create(catalog, schema=schema, partitioned=True)
    indexes._append(stale, [{'id': i + 1, 'v': Decimal('1.23'), 'pt': i} for i in range(2)], schema)
    catalog.alter_table(stale.identifier, [SchemaChange.update_column_type('v', AtomicType('DECIMAL(11, 3)'))])
    current = catalog.get_table(stale.identifier)
    assert current.create_global_index('v', kind) == 2
    before = current.latest_snapshot()
    with pytest.raises(RuntimeError, match='Reload the table'):
        stale.create_global_index('v', kind, partitions={'pt': 0})
    assert current.latest_snapshot().id == before.id
    equal = current.new_read_builder().new_predicate_builder().equal('v', Decimal('1.230'))
    assert indexes._ids(current.copy({'global-index.search-mode': 'fast'}), equal) == [1, 2]


@pytest.mark.parametrize('kind', ['btree', 'bitmap'])
@pytest.mark.parametrize('retry', [False, True])
def test_sorted_build_checks_key_on_each_commit_attempt(catalog, kind, retry):
    table = indexes._create(catalog)
    indexes._append(table, indexes.ROWS)
    staged = GlobalIndexBuilder(table, 'id', kind).build()
    before = table.latest_snapshot()

    def change_key(*args):
        if table.schema_manager.latest().id != table.table_schema.id:
            return True
        catalog.alter_table(table.identifier, [SchemaChange.update_column_type('id', AtomicType('BIGINT'))])
        return False

    if not retry:
        change_key()
    # If the first CAS fails after a schema change, the retry must revalidate
    # its staged keys before making another publication attempt.
    snapshot_commit = type(table.metadata_reader().new_snapshot_commit())
    with patch.object(snapshot_commit, 'commit', side_effect=change_key) as publish:
        with pytest.raises(RuntimeError, match='Reload the table'):
            indexes._commit(table, staged)
    assert publish.call_count == int(retry)
    assert table.latest_snapshot().id == before.id
    assert not indexes._files(table)


def test_sorted_build_accepts_renamed_key(catalog):
    table = indexes._create(catalog)
    indexes._append(table, indexes.ROWS)
    catalog.alter_table(table.identifier, [SchemaChange.rename_column('name', 'label')])
    assert table.create_global_index('name', 'bitmap') > 0
    current = catalog.get_table(table.identifier)
    assert current.create_global_index('label', 'bitmap') == 0
    predicate = current.new_read_builder().new_predicate_builder().equal('label', 'a')
    assert indexes._ids(current, predicate) == [1, 5]


def test_one_incompatible_file_disqualifies_only_its_sorted_run(catalog):
    from pypaimon.execution.python.globalindex.sorted_index_schema import compatible_index_files

    table = indexes._create(catalog, options={'sorted-index.records-per-file': '1'})
    indexes._append(table, [{'id': 1, 'name': 'a'}, {'id': 2, 'name': 'b'}])
    assert table.create_global_index('name', 'bitmap') == 2
    first, second = indexes._files(table)
    assert first.global_index_meta.row_range_start == second.global_index_meta.row_range_start
    # A single missing build schema makes both pieces unsafe. Other ranges
    # and other index types can still serve the same column.
    source = DataEvolutionIndexSourceMeta(1, 999).serialize()
    first.global_index_meta.source_meta = source
    other_type = replace(second, index_type='btree')
    other_range = replace(second, file_name='other.index', global_index_meta=replace(
        second.global_index_meta, row_range_start=2, row_range_end=3))
    assert compatible_index_files(table, [first, second, other_type, other_range]) == [other_type, other_range]


@pytest.mark.parametrize('kind', ['btree', 'bitmap'])
def test_sorted_build_cleans_only_its_own_files_after_metadata_failure(catalog, kind):
    table = indexes._create(catalog, options={'sorted-index.records-per-file': '1'})
    indexes._append(table, [{'id': 1, 'name': 'old'}, {'id': 2, 'name': 'new'}])
    assert table.create_global_index('id', kind) == 2
    before = indexes._files(table)
    get_size = table.file_io.get_file_size
    outputs = []

    def fail_second_index(path):
        if str(path).endswith('.index'):
            outputs.append(path)
            if len(outputs) == 2:
                raise OSError('injected size failure')
        return get_size(path)

    with patch.object(table.file_io, 'get_file_size', fail_second_index):
        with pytest.raises(OSError, match='injected size failure'):
            table.create_global_index('name', kind)
    assert not any(table.file_io.exists(path) for path in outputs)
    assert indexes._files(table) == before
    assert indexes._ids(table, table.new_read_builder().new_predicate_builder().equal('id', 1)) == [1]
