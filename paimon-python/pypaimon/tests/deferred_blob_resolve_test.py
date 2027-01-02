# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

import json
import os
import shutil
import tempfile
import unittest
from unittest.mock import patch

import pyarrow as pa
import pytest

from pypaimon import CatalogFactory, Schema
from pypaimon.common.file_io import FileIO
from pypaimon.common.options import Options
from pypaimon.execution.python.read.reader.deferred_blob_resolve_reader import DeferredBlobResolveReader
from pypaimon.execution.python.read.reader.iface.record_batch_reader import RecordBatchReader
from pypaimon.execution.python.read.table_read import PythonTableRead
from pypaimon.catalog.table_query_auth import TableQueryAuthResult
from pypaimon.table.source.query_auth_split import QueryAuthSplit
from pypaimon.execution.python.read.reader.format_blob_reader import (BlobRecordIterator)
from pypaimon.table.row.blob import BlobDescriptor, BlobRef


_ROW_COUNT = 10
_TABLE_OPTIONS = {
    "row-tracking.enabled": "true",
    "data-evolution.enabled": "true",
}


class _BlobCountingFileIO:

    def __init__(self, inner):
        self._inner = inner
        self.blobs_fetched = 0
        self.concurrent_read_calls = 0

    def read_blobs_concurrent(self, blobs, parallelism):
        self.concurrent_read_calls += 1
        self.blobs_fetched += sum(blob is not None for blob in blobs)
        return self._inner.read_blobs_concurrent(blobs, parallelism)

    def __getattr__(self, name):
        return getattr(self._inner, name)


def _filter(index, name, field_type, function, literals):
    return json.dumps({
        "kind": "LEAF",
        "transform": {
            "name": "FIELD_REF",
            "fieldRef": {"index": index, "name": name, "type": field_type},
        },
        "function": function,
        "literals": literals,
    })


_REJECT_SCORE_ONE = _filter(2, "score", "INT", "NOT_EQUAL", [1])


@pytest.mark.python_only
class DeferredBlobResolveTest(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.tempdir = tempfile.mkdtemp()
        original_to_data = BlobRef.to_data

        def counted_to_data(blob):
            file_io = getattr(blob._uri_reader, "_file_io", None)
            if isinstance(file_io, _BlobCountingFileIO):
                file_io.blobs_fetched += 1
            return original_to_data(blob)

        cls.blob_ref_to_data_patch = patch.object(
            BlobRef, "to_data", counted_to_data)
        cls.blob_ref_to_data_patch.start()
        original_inline_read = BlobRecordIterator._read_inline_blob

        def counted_inline_read(reader, position, length):
            if isinstance(reader.file_io, _BlobCountingFileIO):
                reader.file_io.blobs_fetched += 1
            return original_inline_read(reader, position, length)

        cls.inline_blob_read_patch = patch.object(BlobRecordIterator, '_read_inline_blob', counted_inline_read)
        cls.inline_blob_read_patch.start()
        cls.catalog = CatalogFactory.create({
            "native.enabled": False, "warehouse": os.path.join(cls.tempdir, "warehouse")
        })
        cls.catalog.create_database("default", False)
        cls.schema = pa.schema([
            ("sample_id", pa.string()),
            ("payload", pa.large_binary()),
            ("score", pa.int32()),
        ])

    @classmethod
    def tearDownClass(cls):
        cls.inline_blob_read_patch.stop()
        cls.blob_ref_to_data_patch.stop()
        shutil.rmtree(cls.tempdir, ignore_errors=True)

    def _create_table(self, name, extra_options=None, payloads=None,
                      partition_keys=None, sample_ids=None):
        options = dict(_TABLE_OPTIONS)
        options.update(extra_options or {})
        identifier = "default.%s" % name
        self.catalog.create_table(
            identifier,
            Schema.from_pyarrow_schema(
                self.schema,
                partition_keys=partition_keys,
                options=options,
            ),
            False,
        )
        table = self.catalog.get_table(identifier)
        write_builder = table.new_batch_write_builder()
        writer = write_builder.new_write()
        commit = write_builder.new_commit()
        if sample_ids is None:
            sample_ids = [
                "sample_%d" % index for index in range(_ROW_COUNT)
            ]
        writer.write_arrow(pa.table({
            "sample_id": sample_ids,
            "payload": (
                payloads if payloads is not None else
                [bytes([index]) * 1024 for index in range(_ROW_COUNT)]
            ),
            "score": list(range(_ROW_COUNT)),
        }, schema=self.schema))
        commit.commit(writer.prepare_commit())
        writer.close()
        commit.close()
        return self.catalog.get_table(identifier)

    def _read(self, table, predicate, limit=None, blob_parallelism=None,
              projection=("sample_id", "payload", "score")):
        counting_file_io = _BlobCountingFileIO(table.file_io)
        table.file_io = counting_file_io
        read_builder = table.new_read_builder()
        if predicate is not None:
            read_builder = read_builder.with_filter(predicate)
        read_builder = read_builder.with_projection(list(projection))
        if limit is not None:
            read_builder = read_builder.with_limit(limit)
        splits = read_builder.new_scan().plan().splits()
        table_read = read_builder.new_read()
        if blob_parallelism is None:
            batch_reader = table_read.to_arrow_batch_reader(splits)
        else:
            batch_reader = table_read.to_arrow_batch_reader(
                splits, blob_parallelism=blob_parallelism)
        result = pa.Table.from_batches(batch_reader)
        return result, counting_file_io

    def test_fetches_payloads_only_for_filtered_rows(self):
        table = self._create_table("defer_filtered")
        predicate = table.new_read_builder().new_predicate_builder().less_than(
            "score", 5)

        result, counting_file_io = self._read(table, predicate)

        self.assertEqual(5, result.num_rows)
        self.assertEqual(5, counting_file_io.blobs_fetched)
        self.assertEqual(
            [bytes([index]) * 1024 for index in range(5)],
            result.column("payload").to_pylist(),
        )

    def test_applies_limit_before_fetching_payloads(self):
        table = self._create_table("defer_limit")
        predicate = table.new_read_builder().new_predicate_builder().less_than(
            "score", 8)

        result, counting_file_io = self._read(table, predicate, limit=2)

        self.assertEqual(2, result.num_rows)
        self.assertEqual(2, counting_file_io.blobs_fetched)

    def test_limit_without_predicate_defers_payloads(self):
        table = self._create_table("defer_limit_only")

        result, counting_file_io = self._read(table, None, limit=2)

        self.assertEqual(2, result.num_rows)
        self.assertEqual(2, counting_file_io.blobs_fetched)

    def test_limit_does_not_prefetch_payloads_across_splits(self):
        table = self._create_table(
            "defer_limit_splits",
            extra_options={"source.split.target-size": "1b"},
            partition_keys=["sample_id"],
        )
        counting_file_io = _BlobCountingFileIO(table.file_io)
        table.file_io = counting_file_io
        splits = table.new_read_builder().new_scan().plan().splits()
        read_builder = table.new_read_builder().with_limit(1)

        table_read = read_builder.new_read()
        with patch.object(
                PythonTableRead,
                "_to_arrow_parallel",
                side_effect=AssertionError("deferred LIMIT must run serially"),
        ) as parallel_read:
            result = table_read.to_arrow(splits, parallelism=4)

        self.assertGreater(len(splits), 1)
        parallel_read.assert_not_called()
        self.assertEqual(1, result.num_rows)
        self.assertEqual(1, counting_file_io.blobs_fetched)

    def test_limit_on_copied_read_does_not_prefetch_discarded_payloads(self):
        table = self._create_table(
            "defer_copied_limit", partition_keys=["sample_id"],
            sample_ids=["a"] * 5 + ["b"] * 5)
        table.file_io = _BlobCountingFileIO(table.file_io)
        builder = table.new_read_builder()
        splits = builder.new_scan().plan().splits()
        self.assertEqual([5, 5], [split.merged_row_count() for split in splits])
        original = builder.new_read()
        from pypaimon.common.read_support import copy_reader
        limited = copy_reader(original, limit=2)

        result = limited.to_arrow(splits, parallelism=2)
        self.assertEqual(2, result.num_rows)
        self.assertEqual(2, table.file_io.blobs_fetched)
        self.assertEqual(_ROW_COUNT, original.to_arrow(splits, parallelism=2).num_rows)

    def test_limit_covering_all_rows_preserves_parallelism(self):
        table = self._create_table(
            "defer_limit_all_rows",
            extra_options={"source.split.target-size": "1b"},
            partition_keys=["sample_id"],
        )
        counting_file_io = _BlobCountingFileIO(table.file_io)
        table.file_io = counting_file_io
        read_builder = table.new_read_builder().with_limit(_ROW_COUNT)
        splits = read_builder.new_scan().plan().splits()
        table_read = read_builder.new_read()

        with patch.object(
                PythonTableRead,
                "_to_arrow_parallel",
                autospec=True,
                side_effect=PythonTableRead._to_arrow_parallel,
        ) as parallel_read:
            result = table_read.to_arrow(splits, parallelism=4)

        self.assertGreater(len(splits), 1)
        parallel_read.assert_called_once()
        self.assertEqual(_ROW_COUNT, result.num_rows)
        self.assertEqual(_ROW_COUNT, counting_file_io.blobs_fetched)

    def test_iterator_passes_remaining_limit_across_splits(self):
        table = self._create_table(
            "defer_iterator_limit_splits",
            extra_options={"source.split.target-size": "1b"},
            partition_keys=["sample_id"],
            sample_ids=["a"] + ["b"] * (_ROW_COUNT - 1),
        )
        counting_file_io = _BlobCountingFileIO(table.file_io)
        table.file_io = counting_file_io
        read_builder = table.new_read_builder().with_projection(
            ["sample_id", "payload", "score"]
        ).with_limit(2)
        # The reader's remaining-limit behavior needs both partitions, even
        # when a planner could satisfy the limit with a single partition.
        splits = sorted(table.new_read_builder().new_scan().plan().splits(),
                        key=lambda split: split.partition.values)

        rows = list(read_builder.new_read().to_iterator(splits))

        self.assertEqual(2, len(splits))
        self.assertEqual(2, len(rows))
        self.assertEqual(2, counting_file_io.blobs_fetched)

    def test_iterator_applies_limit_after_auth_filter(self):
        table = self._create_table(
            "defer_iterator_auth_limit_splits",
            extra_options={"source.split.target-size": "1b"},
            partition_keys=["sample_id"],
            sample_ids=["a"] + ["b"] * (_ROW_COUNT - 1),
        )
        read_builder = table.new_read_builder().with_projection(
            ["sample_id", "payload", "score"]
        ).with_limit(2)
        counting_file_io = _BlobCountingFileIO(table.file_io)
        table.file_io = counting_file_io
        auth_result = TableQueryAuthResult([_REJECT_SCORE_ONE], None)
        splits = [
            QueryAuthSplit(split, auth_result)
            # Attach authorization after planning; do not push the reader's
            # limit into this unauthenticated scan. Order partitions explicitly.
            for split in sorted(table.new_read_builder().new_scan().plan().splits(),
                                key=lambda split: split.partition.values)
        ]

        scores = [
            row.get_field(2)
            for row in read_builder.new_read().to_iterator(splits)
        ]

        self.assertEqual([0, 2], scores)
        self.assertEqual(2, counting_file_io.blobs_fetched)

    def test_auth_blob_filter_keeps_eager_resolution(self):
        table = self._create_table("defer_auth_blob_filter")
        expected_payload = bytes([3]) * 1024
        counting_file_io = _BlobCountingFileIO(table.file_io)
        table.file_io = counting_file_io
        read_builder = table.new_read_builder().with_projection(
            ["sample_id", "payload", "score"]
        ).with_limit(1)
        auth_result = TableQueryAuthResult([
            _filter(1, "payload", "BYTES", "IS_NOT_NULL", []),
            _filter(2, "score", "INT", "EQUAL", [3]),
        ], None)
        splits = [
            QueryAuthSplit(split, auth_result)
            for split in read_builder.new_scan().plan().splits()
        ]

        result = pa.Table.from_batches(
            read_builder.new_read().to_arrow_batch_reader(
                splits, blob_parallelism=4)
        )

        self.assertEqual([expected_payload], result.column("payload").to_pylist())
        self.assertEqual(_ROW_COUNT, counting_file_io.blobs_fetched)

    def test_auth_only_defers_non_auth_payloads(self):
        # An auth filter with no predicate/limit still defers scalar BLOBs, so payloads of
        # the rows the auth filter drops are not read.
        table = self._create_table("defer_auth_only")
        counting_file_io = _BlobCountingFileIO(table.file_io)
        table.file_io = counting_file_io
        read_builder = table.new_read_builder().with_projection(
            ["sample_id", "payload", "score"])
        splits = [
            QueryAuthSplit(split, TableQueryAuthResult([_REJECT_SCORE_ONE], None))
            for split in read_builder.new_scan().plan().splits()
        ]

        result = pa.Table.from_batches(
            read_builder.new_read().to_arrow_batch_reader(
                splits, blob_parallelism=4))

        self.assertEqual(_ROW_COUNT - 1, result.num_rows)
        self.assertEqual(_ROW_COUNT - 1, counting_file_io.blobs_fetched)

    def test_post_mask_filter_defers_unrelated_payloads(self):
        table = self._create_table('defer_post_mask')
        auth = TableQueryAuthResult(None, {'sample_id': json.dumps({
            'name': 'UPPER', 'inputs': [{'index': 0, 'name': 'sample_id', 'type': 'STRING'}]})})
        table.catalog_environment.table_query_auth = lambda options, identifier: lambda select: auth
        predicate = table.new_read_builder().new_predicate_builder().is_not_null('sample_id')
        result, counting = self._read(table, predicate, limit=2)
        self.assertEqual(['SAMPLE_0', 'SAMPLE_1'], result.column('sample_id').to_pylist())
        self.assertEqual(2, counting.blobs_fetched)

    def test_post_mask_filter_keeps_blob_mask_inputs_eager(self):
        table = self._create_table('defer_post_mask_inputs', payloads=[b'keep'] * _ROW_COUNT)
        auth = TableQueryAuthResult(None, {'sample_id': json.dumps({
            'name': 'FIELD_REF', 'fieldRef': {'index': 1, 'name': 'payload', 'type': 'BLOB'}})})
        table.catalog_environment.table_query_auth = lambda options, identifier: lambda select: auth
        predicate = table.new_read_builder().new_predicate_builder().startswith('sample_id', 'keep')
        result, counting = self._read(table, predicate, limit=2)
        self.assertEqual(['keep', 'keep'], result.column('sample_id').to_pylist())
        self.assertEqual(_ROW_COUNT, counting.blobs_fetched)

    def test_post_mask_filter_defers_output_mask_inputs(self):
        for projection in (('sample_id', 'payload', 'score'), ('sample_id', 'score')):
            with self.subTest(projection=projection):
                table = self._create_table(
                    'defer_post_mask_output_inputs_%d' % len(projection),
                    payloads=[str(100 + index).encode() for index in range(_ROW_COUNT)])
                auth = TableQueryAuthResult(None, {
                    'sample_id': json.dumps({'name': 'UPPER', 'inputs': [
                        {'index': 0, 'name': 'sample_id', 'type': 'STRING'}]}),
                    'score': json.dumps({'name': 'FIELD_REF', 'fieldRef': {
                        'index': 1, 'name': 'payload', 'type': 'BLOB'}}),
                })
                table.catalog_environment.table_query_auth = lambda options, identifier: lambda select: auth
                predicate = table.new_read_builder().new_predicate_builder().is_not_null('sample_id')
                result, counting = self._read(table, predicate, limit=2, projection=projection)
                self.assertEqual(list(projection), result.column_names)
                self.assertEqual(['SAMPLE_0', 'SAMPLE_1'], result.column('sample_id').to_pylist())
                self.assertEqual([100, 101], result.column('score').to_pylist())
                if 'payload' in projection:
                    self.assertEqual([b'100', b'101'], result.column('payload').to_pylist())
                self.assertEqual(2, counting.blobs_fetched)

    def test_post_mask_filter_skips_null_masked_payloads(self):
        table = self._create_table('defer_post_mask_null_payloads')
        auth = TableQueryAuthResult(None, {
            'sample_id': json.dumps({'name': 'UPPER', 'inputs': [
                {'index': 0, 'name': 'sample_id', 'type': 'STRING'}]}),
            'payload': json.dumps({'name': 'NULL'}),
        })
        table.catalog_environment.table_query_auth = lambda options, identifier: lambda select: auth
        predicate = table.new_read_builder().new_predicate_builder().is_not_null('sample_id')
        result, counting = self._read(table, predicate, limit=2)
        self.assertEqual([None, None], result.column('payload').to_pylist())
        self.assertEqual(0, counting.blobs_fetched)

    def test_post_mask_filter_defers_payloads_without_limit(self):
        table = self._create_table('defer_post_mask_without_limit')
        auth = TableQueryAuthResult(None, {'sample_id': json.dumps({
            'name': 'UPPER', 'inputs': [{'index': 0, 'name': 'sample_id', 'type': 'STRING'}]})})
        table.catalog_environment.table_query_auth = lambda options, identifier: lambda select: auth
        predicate = table.new_read_builder().new_predicate_builder().startswith('sample_id', 'SAMPLE_1')
        result, counting = self._read(table, predicate, blob_parallelism=4)
        self.assertEqual([1], result.column('score').to_pylist())
        self.assertEqual(1, counting.blobs_fetched)

    def test_post_mask_limit_follows_row_authorization(self):
        table = self._create_table('defer_post_mask_row_auth')
        auth = TableQueryAuthResult([_REJECT_SCORE_ONE], {'sample_id': json.dumps({
            'name': 'UPPER', 'inputs': [{'index': 0, 'name': 'sample_id', 'type': 'STRING'}]})})
        table.catalog_environment.table_query_auth = lambda options, identifier: lambda select: auth
        predicate = table.new_read_builder().new_predicate_builder().is_not_null('sample_id')
        result, counting = self._read(table, predicate, limit=2)
        self.assertEqual([0, 2], result.column('score').to_pylist())
        self.assertEqual(2, counting.blobs_fetched)

    def test_post_mask_limit_defers_payloads_across_splits(self):
        for method in ('batches', 'iterator'):
            with self.subTest(method=method):
                table = self._create_table(
                    'defer_post_mask_splits_' + method, extra_options={'source.split.target-size': '1b'},
                    partition_keys=['sample_id'], sample_ids=['a'] + ['b'] * (_ROW_COUNT - 1))
                table.file_io = counting = _BlobCountingFileIO(table.file_io)
                auth = TableQueryAuthResult(None, {'sample_id': json.dumps({
                    'name': 'UPPER', 'inputs': [{'index': 0, 'name': 'sample_id', 'type': 'STRING'}]})})
                table.catalog_environment.table_query_auth = lambda options, identifier: lambda select: auth
                predicate = table.new_read_builder().new_predicate_builder().is_not_null('sample_id')
                builder = table.new_read_builder().with_filter(predicate).with_limit(2)
                splits = builder.new_scan().plan().splits()
                self.assertEqual(2, len(splits))
                reader = builder.new_read()
                if method == 'batches':
                    result = pa.Table.from_batches(reader.to_arrow_batch_reader(splits))
                    values = zip(result.column('score').to_pylist(), result.column('payload').to_pylist())
                else:
                    values = [(row.get_field(2), row.get_field(1)) for row in reader.to_iterator(splits)]
                values = list(values)
                self.assertEqual(2, len(values))
                self.assertEqual(2, counting.blobs_fetched)
                for score, payload in values:
                    self.assertEqual(bytes([score]) * 1024, payload)

    def test_auth_filter_preserves_file_io_for_blob_descriptors(self):
        table = self._create_table(
            "auth_blob_descriptor",
            extra_options={"blob-as-descriptor": "true"},
        )
        read_builder = table.new_read_builder().with_projection(
            ["sample_id", "payload", "score"])
        splits = [
            QueryAuthSplit(split, TableQueryAuthResult([_REJECT_SCORE_ONE], None))
            for split in read_builder.new_scan().plan().splits()
        ]

        payloads = [
            row.get_blob(1).to_data()
            for row in read_builder.new_read().to_iterator(splits)
        ]

        self.assertEqual(_ROW_COUNT - 1, len(payloads))
        self.assertEqual(
            [bytes([index]) * 1024 for index in range(_ROW_COUNT) if index != 1],
            payloads,
        )

    def test_hidden_auth_field_preserves_file_io_for_blob_descriptors(self):
        table = self._create_table(
            "hidden_auth_field_blob_descriptor",
            extra_options={"blob-as-descriptor": "true"},
        )
        read_builder = table.new_read_builder().with_projection(
            ["sample_id", "payload"])
        auth_result = TableQueryAuthResult(
            filter=[_REJECT_SCORE_ONE],
            column_masking=None,
        )
        splits = [
            QueryAuthSplit(split, auth_result)
            for split in read_builder.new_scan().plan().splits()
        ]

        payloads = [
            row.get_blob(1).to_data()
            for row in read_builder.new_read().to_iterator(splits)
        ]

        self.assertEqual(
            [bytes([index]) * 1024 for index in range(_ROW_COUNT) if index != 1],
            payloads,
        )

    def test_auth_masking_preserves_file_io_for_blob_descriptors(self):
        table = self._create_table(
            "auth_masking_blob_descriptor",
            extra_options={"blob-as-descriptor": "true"},
        )
        read_builder = table.new_read_builder().with_projection(
            ["sample_id", "payload"])
        auth_result = TableQueryAuthResult(
            filter=None,
            column_masking={"sample_id": json.dumps({"name": "NULL"})},
        )
        splits = [
            QueryAuthSplit(split, auth_result)
            for split in read_builder.new_scan().plan().splits()
        ]

        rows = [
            (row.get_field(0), row.get_blob(1).to_data())
            for row in read_builder.new_read().to_iterator(splits)
        ]

        self.assertEqual([None] * _ROW_COUNT, [row[0] for row in rows])
        self.assertEqual(
            [bytes([index]) * 1024 for index in range(_ROW_COUNT)],
            [row[1] for row in rows],
        )

    def test_preserves_null_payloads_after_filtering(self):
        payloads = [
            None if index == 1 else bytes([index]) * 1024
            for index in range(_ROW_COUNT)
        ]
        table = self._create_table("defer_null", payloads=payloads)
        predicate = table.new_read_builder().new_predicate_builder().less_than(
            "score", 4)

        result, counting_file_io = self._read(table, predicate)

        self.assertEqual(4, result.num_rows)
        self.assertEqual(3, counting_file_io.blobs_fetched)
        self.assertEqual(payloads[:4], result.column("payload").to_pylist())

    def test_blob_predicate_keeps_eager_resolution(self):
        table = self._create_table("defer_blob_predicate")
        expected_payload = bytes([3]) * 1024
        predicate = table.new_read_builder().new_predicate_builder().equal(
            "payload", expected_payload)

        result, counting_file_io = self._read(
            table, predicate, blob_parallelism=4)

        self.assertEqual(1, result.num_rows)
        self.assertEqual([expected_payload], result.column("payload").to_pylist())
        self.assertEqual(_ROW_COUNT, counting_file_io.blobs_fetched)

    def test_defers_payloads_for_blob_fallback_reader(self):
        table = self._create_table("defer_fallback")
        update_builder = table.new_batch_write_builder()
        table_update = update_builder.new_update().with_update_type(["payload"])
        updated_payload = b"updated-payload"
        update_messages = table_update.update_by_arrow_with_row_id(pa.table({
            "_ROW_ID": pa.array([3], type=pa.int64()),
            "payload": pa.array([updated_payload], type=pa.large_binary()),
        }))
        update_builder.new_commit().commit(update_messages)

        predicate = table.new_read_builder().new_predicate_builder().less_than(
            "score", 5)
        result, counting_file_io = self._read(table, predicate)

        self.assertEqual(5, result.num_rows)
        self.assertEqual(5, counting_file_io.blobs_fetched)
        payload_by_score = dict(zip(
            result.column("score").to_pylist(),
            result.column("payload").to_pylist(),
        ))
        self.assertEqual(
            updated_payload,
            payload_by_score[3],
        )


@pytest.mark.python_only
@pytest.mark.parametrize("options, expected_ranges", [
    ({}, [(0, 10)]),
    ({"file-io.read-coalesce.max-gap": "0b"}, [(0, 6), (8, 2)]),
    ({"file-io.read-coalesce.max-block": "5b"}, [(0, 4), (4, 2), (8, 2)]),
])
def test_single_worker_deferred_blobs_coalesce_ranges(tmp_path, options, expected_ranges):
    path = str(tmp_path / "payload.bin")
    (tmp_path / "payload.bin").write_bytes(b"abcdefghij")
    file_io = FileIO.get(str(tmp_path), Options(options))
    descriptors = [
        BlobDescriptor(path, 4, 2).serialize(),
        None,
        BlobDescriptor(path, 0, 4).serialize(),
        BlobDescriptor(path, 4, 2).serialize(),
        BlobDescriptor(path, 8, 2).serialize(),
    ]
    batch = pa.record_batch(
        [pa.array(descriptors, type=pa.large_binary())], names=["payload"])

    class BatchReader(RecordBatchReader):
        def read_arrow_batch(self):
            return batch

        def close(self):
            pass

    opened = []
    ranges = []
    closed = []
    original_open = file_io.new_input_stream

    class CountingStream:
        def __init__(self, stream):
            self.stream = stream

        def __getattr__(self, name):
            return getattr(self.stream, name)

        def read(self, size=-1):
            ranges.append((self.stream.tell(), size))
            return self.stream.read(size)

        def read_at(self, size, offset):
            ranges.append((offset, size))
            position = self.stream.tell()
            try:
                self.stream.seek(offset)
                return self.stream.read(size)
            finally:
                self.stream.seek(position)

        def close(self):
            closed.append(self)
            self.stream.close()

    def open_stream(source):
        stream = CountingStream(original_open(source))
        opened.append(stream)
        return stream

    with patch.object(file_io, "new_input_stream", side_effect=open_stream):
        reader = DeferredBlobResolveReader(BatchReader(), file_io, ["payload"])
        result = reader.read_arrow_batch()
        reader.close()

    assert result.column("payload").to_pylist() == [b"ef", None, b"abcd", b"ef", b"ij"]
    assert ranges == expected_ranges
    assert len(opened) == 1
    assert closed == opened


@pytest.mark.python_only
def test_deferred_blobs_fill_arrow_in_input_order(tmp_path):
    from pypaimon.execution.python.read.reader.deferred_blob_resolve_reader import _direct_blob_column
    from pypaimon.table.row.blob import Blob

    file_io = FileIO.get(str(tmp_path), Options({}))
    source = bytes(range(251)) * 4800
    for name in ('a', 'b'):
        (tmp_path / name).write_bytes(source)

    def ref(name, offset, length):
        return Blob.from_bytes(BlobDescriptor(str(tmp_path / name), offset, length).serialize(), file_io)

    spans = [('b', 700000, 8192), ('a', 0, 0), ('a', 64, 32768), ('b', 700000, 8192), ('a', 4096, 65536)] * 52
    blobs = [ref(*span) for span in spans]
    data = [blob.to_descriptor().serialize() for blob in blobs]
    batch = pa.record_batch([pa.array(data, type=pa.large_binary())], names=["payload"])

    class BatchReader(RecordBatchReader):
        def read_arrow_batch(self):
            return batch

        def close(self):
            pass

    reader = DeferredBlobResolveReader(BatchReader(), file_io, ["payload"], blob_parallelism=4)
    with patch.object(pa, 'array', side_effect=AssertionError('Rebuilding BLOBs from Python values')):
        result = reader.read_arrow_batch().column("payload")
    reader.close()
    result.validate(full=True)
    assert result.to_pylist() == [source[start:start + length] for _, start, length in spans]
    assert _direct_blob_column(file_io, blobs + [None], 4) is None
    assert _direct_blob_column(file_io, blobs + [ref('a', 0, -1)], 4) is None
    assert _direct_blob_column(file_io, blobs[:64], 4) is None
    assert _direct_blob_column(file_io, [ref('a', 0, 8 << 20)] * 64, 4) is None
    for method in ('read_ranges_coalesced', 'read_blobs_concurrent'):
        with patch.object(file_io, method) as wrapped:
            assert _direct_blob_column(file_io, blobs, 4) is None
            wrapped.assert_not_called()
    with pytest.raises(IOError, match='Unexpected EOF'):
        _direct_blob_column(file_io, blobs + [ref('b', len(source), 8)], 4)


if __name__ == "__main__":
    unittest.main()
