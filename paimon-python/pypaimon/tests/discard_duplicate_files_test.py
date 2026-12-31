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

from unittest.mock import patch

import pyarrow as pa
import pytest

from pypaimon.execution.python.common import table_options as py_options
from pypaimon import CatalogFactory, Schema
from pypaimon.table.table_factory import is_rust_table
from pypaimon.common.options.options import Options
from pypaimon.tests.commit_utils import python_commit


@pytest.fixture
def table(tmp_path):
    return _create_table(tmp_path)


def _create_table(tmp_path, **options):
    catalog = CatalogFactory.create({"warehouse": str(tmp_path), **options})
    catalog.create_database("db", True)
    schema = Schema.from_pyarrow_schema(
        pa.schema([("id", pa.int64())]),
        options={"commit.discard-duplicate-files": "true",
                 "row-tracking.enabled": "true"})
    catalog.create_table("db.t", schema, False)
    return catalog.get_table("db.t")


def _prepare(table, value):
    writer = table.new_batch_write_builder().new_write()
    try:
        writer.write_arrow(pa.table({"id": [value]}))
        return writer.prepare_commit()
    finally:
        writer.close()


def _publish(table, messages):
    commit = table.new_batch_write_builder().new_commit()
    try:
        commit.commit(messages)
    finally:
        commit.close()


def test_replay_from_another_commit_user(table):
    messages = _prepare(table, 1)
    _publish(table, messages)
    first = table.snapshot_manager().get_latest_snapshot()
    _publish(table, messages)
    latest = table.snapshot_manager().get_latest_snapshot()
    assert latest.commit_user != first.commit_user
    assert latest.total_record_count == 1
    assert latest.delta_record_count == 0
    assert latest.next_row_id == first.next_row_id


def test_retry_discards_only_files_published_by_concurrent_append(tmp_path):
    # This fault injection targets the Python snapshot publisher.
    table = _create_table(tmp_path, **{"native.enabled": False})
    _publish(table, _prepare(table, 0))
    shared = _prepare(table, 1)
    fresh = _prepare(table, 2)
    commit = table.new_batch_write_builder().new_commit()
    publisher = python_commit(commit).file_store_commit.snapshot_commit
    original = publisher.commit

    attempts = []

    def race(*args):
        attempts.append(args[1].id)
        if len(attempts) == 1:
            _publish(table, shared)
            return False
        return original(*args)

    try:
        with patch.object(publisher, "commit", side_effect=race):
            commit.commit(shared + fresh)
    finally:
        commit.close()

    latest = table.snapshot_manager().get_latest_snapshot()
    assert latest.total_record_count == 3
    assert latest.delta_record_count == 1
    assert latest.next_row_id == 3
    assert attempts == [2, 3]
    reader = table.new_read_builder()
    result = reader.new_read().to_arrow(reader.new_scan().plan().splits())
    assert sorted(result["id"].to_pylist()) == [0, 1, 2]


def test_disabled_by_default():
    assert not Options({}).get(py_options.COMMIT_DISCARD_DUPLICATE_FILES)


def test_enabled_option_keeps_selected_commit_backend(table):
    messages = _prepare(table, 1)
    commit = table.new_batch_write_builder().new_commit()
    try:
        commit.commit(messages)
        from pypaimon.execution.native.write.native_commit import NativeTableCommit
        assert isinstance(commit._execution, NativeTableCommit) == is_rust_table(table)
    finally:
        commit.close()
    assert table.snapshot_manager().get_latest_snapshot().total_record_count == 1


def test_overwrite_preserves_deletes(table):
    messages = _prepare(table, 1)
    _publish(table, messages)
    commit = table.new_batch_write_builder().overwrite().new_commit()
    try:
        commit.commit(_prepare(table, 2))
    finally:
        commit.close()
    latest = table.snapshot_manager().get_latest_snapshot()
    assert latest.commit_kind == "OVERWRITE"
    assert latest.total_record_count == 1
