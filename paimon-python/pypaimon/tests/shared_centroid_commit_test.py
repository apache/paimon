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

"""Python commits against a shared Router and two batches written by Java."""

from dataclasses import replace
from pathlib import Path
from zipfile import ZipFile

import pyarrow as pa
import pytest

from pypaimon import CatalogFactory
from pypaimon.index.index_file_handler import IndexFileHandler
from pypaimon.schema.data_types import AtomicType
from pypaimon.schema.schema_change import SchemaChange
from pypaimon.write.commit_message import CommitMessage


pytestmark = [pytest.mark.python_write, pytest.mark.python_commit, pytest.mark.python_plan]


@pytest.fixture
def table(tmp_path):
    # The Router covers [1, 2]. Its appended batch covers [4, 6] with native labels 0 and 2.
    with ZipFile(Path(__file__).parent / 'resources' / 'java-centroid-shared.zip') as fixture:
        fixture.extractall(tmp_path)
    catalog = CatalogFactory.create({'warehouse': str(tmp_path)})
    catalog.alter_table('default.MyTable', [SchemaChange.add_column('note', AtomicType('STRING'))])
    return catalog.get_table('default.MyTable').copy({
        'read.native.enabled': 'false',
        'scan.native-plan.enabled': 'false',
        'write.native.enabled': 'false',
        'commit.native.enabled': 'false',
        'global-index.column-update-action': 'IGNORE',
    })


def _commit(table, messages):
    commit = table.new_batch_write_builder().new_commit()
    try:
        commit.commit(messages)
    finally:
        commit.close()


def test_update_protects_appended_bitmap_fields(table):
    def update(column, value):
        updater = table.new_batch_write_builder().new_update()
        _commit(table, updater.update_by_arrow_with_row_id(pa.table({'_ROW_ID': [6], column: value})))

    update('note', ['allowed'])
    latest = table.snapshot_manager().get_latest_snapshot().id
    with pytest.raises(RuntimeError, match='active centroid index with Bitmap fields'):
        update('id', pa.array([100], type=pa.int32()))
    assert table.snapshot_manager().get_latest_snapshot().id == latest


def test_cannot_retire_router_while_appended_batch_remains(table):
    entries = IndexFileHandler(table).scan(None)
    first = [replace(entry, kind=1) for entry in entries if entry.index_file.global_index_meta.row_range_start == 1]
    with pytest.raises(RuntimeError, match='centroid routing model'):
        _commit(table, [CommitMessage((), 0, [], index_deletes=first)])

    assert table.drop_global_index('v', 'ivf-flat') == len(entries)
    assert not IndexFileHandler(table).scan(None)


def test_ordinary_index_cannot_overlap_appended_batch(table):
    appended = next(entry for entry in IndexFileHandler(table).scan(None)
                    if entry.index_file.global_index_meta.row_range_start == 4)
    meta = replace(appended.index_file.global_index_meta, extra_field_ids=None, index_meta=None, source_meta=None)
    ordinary = replace(appended, index_file=replace(appended.index_file, file_name='ordinary', global_index_meta=meta))
    with pytest.raises(RuntimeError, match='overlapping row range'):
        _commit(table, [CommitMessage((), 0, [], index_adds=[ordinary])])


def test_can_retire_only_a_complete_appended_batch(table):
    entries = IndexFileHandler(table).scan(None)
    appended = [replace(entry, kind=1) for entry in entries
                if entry.index_file.global_index_meta.row_range_start == 4]
    with pytest.raises(RuntimeError, match='Cannot partially delete centroid generation'):
        _commit(table, [CommitMessage((), 0, [], index_deletes=appended[:1])])
    _commit(table, [CommitMessage((), 0, [], index_deletes=appended)])
    assert {entry.index_file.file_name for entry in IndexFileHandler(table).scan(None)} == {
        entry.index_file.file_name for entry in entries if entry.index_file.global_index_meta.row_range_start == 1}
    # Python publishes complete generations. Old shards alone cannot be reattached to a model.
    with pytest.raises(RuntimeError, match='centroid generation'):
        _commit(table, [CommitMessage((), 0, [], index_adds=[replace(entry, kind=0) for entry in appended])])
