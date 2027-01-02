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

"""Whole-partition deletes do not use the row-level changelog writer."""

from contextlib import ExitStack
from unittest.mock import patch

import pyarrow as pa
import pytest

from pypaimon import Schema
from pypaimon.tests.commit_utils import python_messages
from pypaimon.execution.native.rust_table import RustTable
from pypaimon.execution.python.write.table_update import PythonTableUpdate


def _table(catalog, guarded=False):
    schema = pa.schema([('id', pa.int32()), ('pt', pa.string()), ('value', pa.int32())])
    catalog.create_table('default.t', Schema.from_pyarrow_schema(
        schema, partition_keys=['pt'], primary_keys=['id', 'pt'], options={
            'bucket': '1', 'changelog-producer': 'input', 'query-auth.enabled': str(guarded).lower(),
        }), False)
    table = catalog.get_table('default.t')
    builder = table.new_batch_write_builder()
    writer, commit = builder.new_write(), builder.new_commit()
    try:
        writer.write_arrow(pa.Table.from_pylist([
            dict(id=1, pt='a', value=10), dict(id=2, pt='b', value=20),
        ], schema=schema))
        messages = writer.prepare_commit()
        assert sum(len(message.changelog_files) for message in python_messages(messages)) == 2
        commit.commit(messages)
    finally:
        writer.close()
        commit.close()
    return table


@pytest.mark.execution_defaults
def test_row_delete_rejected_for_input_changelog(rest_client):
    table = _table(rest_client)
    predicates = table.new_read_builder().new_predicate_builder()
    with pytest.raises(NotImplementedError, match='data-evolution.enabled'):
        table.new_batch_write_builder().new_update().delete_by_predicate(predicates.equal('id', 1))
    assert table.snapshot_manager().get_latest_snapshot().id == 1


@pytest.mark.parametrize('guarded', [False, True])
def test_input_changelog_partition_delete_keeps_other_partitions(rest_client, guarded):
    table = _table(rest_client, guarded)
    predicate = table.new_read_builder().new_predicate_builder().equal('pt', 'a')
    builder = table.new_batch_write_builder()
    with ExitStack() as stack:
        if isinstance(table, RustTable):
            stack.enter_context(patch.object(
                PythonTableUpdate, '_delete_by_partition_filter', side_effect=AssertionError('Python delete fallback')))
        messages = builder.new_update().delete_by_predicate(predicate)
    assert [tuple(message.partition) for message in python_messages(messages)] == [('a',)]
    assert sum(len(message.deleted_files) for message in python_messages(messages)) == 1
    assert all(not message.written_files() and not message.changelog_files for message in python_messages(messages))
    commit = builder.new_commit()
    try:
        commit.commit(messages)
    finally:
        commit.close()
    read = table.new_read_builder()
    assert read.new_read().to_arrow(read.new_scan().plan().splits()).to_pylist() == [
        dict(id=2, pt='b', value=20)]
