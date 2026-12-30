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

"""Java primary-key full-text files searched and read through Rust core."""

import shutil
from contextlib import ExitStack
from pathlib import Path
from unittest.mock import patch

import pytest

from pypaimon import Schema
from pypaimon.execution.python.rest.api_response import ErrorResponse
from pypaimon.execution.native.table import (_native_table)
from pypaimon.tests.table_utils import python_table
from pypaimon.table.source.full_text_search_builder import FullTextSearchBuilderImpl
from pypaimon.table.source.primary_key_scored_result import PrimaryKeyScoredResult
from pypaimon.tests.index import vector_search_test as vectors
from pypaimon.tests.vector_search_filter_test import match_query

pytestmark = pytest.mark.execution_defaults


golden_catalog = vectors.golden_catalog


@pytest.fixture
def source(rest_catalog, golden_catalog):
    catalog, server = rest_catalog
    golden = golden_catalog.get_table('default.test_pk_full_text_golden')
    schema = golden.table_schema
    options = {key: value for key, value in schema.options.items() if key != 'path'}
    catalog.create_table('default.pk_text', Schema(
        schema.fields, schema.partition_keys, schema.primary_keys, options), False)
    destination = Path(server.data_path) / server.warehouse / 'default' / 'pk_text'
    for directory in ('bucket-0', 'index', 'manifest', 'snapshot'):
        shutil.copytree(str(Path(golden.table_path) / directory), str(destination / directory))
    table = catalog.get_table('default.pk_text')
    assert table.table_path == destination.as_uri()
    assert table.catalog_loader is not None
    return table, server


def _builder(table, text='Paimon', limit=10):
    return table.new_full_text_search_builder().with_query('content', match_query(text)).with_limit(limit)


def _native(table, text='Paimon', limit=10):
    return (_native_table(table).new_full_text_search_builder()
            .with_query('content', match_query(text)).with_limit(limit))


def _compare(table, text='Paimon', limit=10):
    pytest.importorskip("paimon_ftindex")
    classic = python_table(table)
    native = table
    expected = _builder(classic, text, limit).execute_local()
    with patch.object(FullTextSearchBuilderImpl, 'new_full_text_scan',
                      side_effect=AssertionError('Python full-text search ran')):
        actual = _builder(native, text, limit).execute_local()
    assert isinstance(actual, PrimaryKeyScoredResult)
    assert actual.snapshot_id == expected.snapshot_id
    assert [(p.partition_bytes, p.bucket, p.data_file_name, p.row_position) for p in actual.positions] == [
        (p.partition_bytes, p.bucket, p.data_file_name, p.row_position) for p in expected.positions]
    assert [p.score for p in actual.positions] == pytest.approx([p.score for p in expected.positions], abs=1e-6)
    assert len(actual.splits) == len(expected.splits)
    for actual_split, expected_split in zip(actual.splits, expected.splits):
        assert len(actual_split.files()) == 1
        assert actual_split.row_ranges() == [(r.from_, r.to) for r in expected_split.row_ranges()]
        assert actual_split.scores() == pytest.approx(expected_split.scores(), abs=1e-6)
    rows = vectors._rows(native, actual)
    assert rows.to_pylist() == vectors._rows(classic, expected).to_pylist()
    return rows


@pytest.mark.parametrize('mask', ['row_ranges', 'deletion_vector'])
def test_python_pk_full_text_filters_before_top_k(golden_catalog, mask):
    pytest.importorskip('paimon_ftindex')
    from pypaimon.execution.python.deletionvectors.bitmap_deletion_vector import BitmapDeletionVector
    from pypaimon.execution.python.deletionvectors.deletion_vector import DeletionVector
    from pypaimon.table.source.deletion_file import DeletionFile
    from pypaimon.utils.range import Range

    table = python_table(golden_catalog.get_table('default.test_pk_full_text_golden'))
    builder = _builder(table, limit=1)
    plan = builder.new_full_text_scan().scan()
    split, = plan.splits()
    # The higher scoring document is at position 2. Position 0 must now win.
    vector = BitmapDeletionVector()
    vector.delete(2)
    if mask == 'row_ranges':
        split.row_ranges_by_file[split.data_split.files[0].file_name] = [Range(0, 0)]
    else:
        split.data_split.data_deletion_files = [DeletionFile("excluded.dv", 0, 0, 1)]
    with patch.object(DeletionVector, 'read', return_value=vector) as load:
        result = builder.new_full_text_read().read_plan(plan)
    assert load.call_count == int(mask == 'deletion_vector')
    assert [p.row_position for p in result.positions] == [0]


@pytest.mark.parametrize('snapshot', [None, 1, 5, 8])
@pytest.mark.parametrize('text', ['Paimon', 'Flink', 'no match'])
@pytest.mark.parametrize('limit', [1, 10])
def test_java_pk_archives_preserve_positions_scores_and_snapshot(source, snapshot, text, limit):
    table, _ = source
    if snapshot is not None:
        table = table.copy({'scan.snapshot-id': str(snapshot)})
    rows = _compare(table, text, limit)
    if snapshot is None and text == 'Paimon' and limit == 10:
        assert sorted(rows.column('id').to_pylist()) == [1, 3]


@pytest.mark.parametrize('projection', [['id'], ['content', 'id'], []])
def test_core_result_keeps_scored_selections_and_materializes_only_the_projection(source, projection):
    table, _ = source
    result = _native(table).execute()
    assert result.snapshot_id() == table.snapshot_manager().get_latest_snapshot().id
    with pytest.raises(Exception, match='physical file positions'):
        result.row_ids()
    positions = result.positions()
    assert positions and len(positions) == len(result)
    reader = result.new_read_builder().with_projection(projection)
    batches = list(reader.read())
    assert sum(batch.num_rows for batch in batches) == len(result)
    assert all(batch.schema.names == projection + ['__paimon_search_score'] for batch in batches)
    scores = [score for batch in batches for score in batch.column('__paimon_search_score').to_pylist()]
    assert scores == pytest.approx([p[4] for p in positions], abs=1e-6)
    # The original result can be read again without scanning or searching again.
    assert sum(batch.num_rows for batch in reader.read()) == len(result)


def test_captured_plan_does_not_resolve_latest_again_and_accepts_another_query(source):
    table, server = source
    builder = _native(table)
    plan = builder.new_full_text_scan().scan()
    snapshot_id = plan.snapshot().id()
    expected = _native(table, 'Flink', 1).execute().positions()
    reader = _native(table, 'Flink', 1).new_full_text_read()
    unavailable = server._mock_response(ErrorResponse('TABLE', 'pk_text', 'snapshot unavailable', 503), 503)
    with patch.object(server, '_table_snapshot_handle', return_value=unavailable):
        result = reader.read_plan(plan)
        assert result.snapshot_id() == snapshot_id
        assert result.positions() == expected
        assert sum(batch.num_rows for batch in result.new_read_builder().with_projection(['id']).read()) == len(result)


def test_search_returns_metadata_without_opening_user_parquet_files(source):
    table, server = source
    expected = _native(table).execute().positions()
    files = list((Path(server.data_path) / server.warehouse / 'default' / 'pk_text' / 'bucket-0').glob('*.parquet'))
    assert expected and files
    with ExitStack() as restore:
        for path in files:
            hidden = path.with_suffix('.held')
            path.rename(hidden)
            restore.callback(hidden.rename, path)
        result = _native(table).execute()
        assert result.positions() == expected
        with pytest.raises(Exception, match='NotFound|not found|No such file|does not exist'):
            result.new_read_builder().with_projection(['id']).read()


@pytest.mark.parametrize('case', ['family', 'kind', 'column'])
def test_pk_plan_validates_source_family_and_reader_requirements(source, case):
    table, _ = source
    plan = _native(table).new_full_text_scan().scan()
    if case == 'family':
        from pypaimon_rust.datafusion import FullTextScanPlan, RawVectorSearchSplit
        with pytest.raises(TypeError):
            FullTextScanPlan([RawVectorSearchSplit([(0, 1)])], plan.snapshot())
    elif case == 'kind':
        changed = table.copy({'pk-full-text.index.columns': ''})
        reader = _native(changed).new_full_text_read()
        with pytest.raises(Exception, match='Global full-text read requires global row-ID sources'):
            reader.read_plan(plan)
    else:
        reader = (_native_table(table).new_full_text_search_builder()
                  .with_query('id', match_query('Paimon')).with_limit(10))
        with pytest.raises(Exception, match='character string'):
            reader.new_full_text_read()


@pytest.mark.parametrize('mode', ['full', 'detail'])
def test_pk_full_text_rejects_non_fast_modes(source, mode):
    table, _ = source
    selected = table.copy({'full-text-index.search-mode': mode})
    with pytest.raises(ValueError, match='FAST'):
        _builder(selected).execute_local()


def test_pk_search_failure_does_not_retry_python(source):
    table, server = source
    unavailable = server._mock_response(ErrorResponse('TABLE', 'pk_text', 'snapshot unavailable', 503), 503)
    with patch.object(server, '_table_snapshot_handle', return_value=unavailable), \
            patch.object(FullTextSearchBuilderImpl, 'new_full_text_scan',
                         side_effect=AssertionError('Python search retried')):
        with pytest.raises(Exception, match='snapshot unavailable'):
            _builder(table).execute_local()


@pytest.mark.parametrize('method', ['execute_local', 'new_full_text_scan', 'new_full_text_read'])
@pytest.mark.parametrize('literal', [1, None])
def test_primary_key_full_text_rejects_data_predicates(source, method, literal):
    table, _ = source
    for view in (table, python_table(table)):
        predicate = view.new_read_builder().new_predicate_builder().equal('id', literal)
        builder = _builder(view).with_filter(predicate)
        with pytest.raises(NotImplementedError, match='non-partition'):
            getattr(builder, method)()


def test_primary_key_full_text_checks_fields_before_folding(rest_catalog):
    import pyarrow as pa
    catalog, _ = rest_catalog
    schema = pa.schema([('pt', pa.string()), ('id', pa.int32()), ('content', pa.string())])
    catalog.create_table('default.partitioned_text', Schema.from_pyarrow_schema(
        schema, partition_keys=['pt'], primary_keys=['pt', 'id'],
        options={'bucket': '1', 'deletion-vectors.enabled': 'true',
                 'pk-full-text.index.columns': 'content'}), False)
    table = catalog.get_table('default.partitioned_text')
    for view in (table, python_table(table)):
        pb = view.new_read_builder().new_predicate_builder()
        partition = pb.equal('pt', 'a')
        _builder(view).with_filter(partition).new_full_text_read()
        mixed = pb.or_predicates([pb.equal('id', None), partition])
        with pytest.raises(NotImplementedError, match='non-partition'):
            _builder(view).with_filter(mixed).new_full_text_read()
