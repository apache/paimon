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

"""Tests for VectorSearch + scalar predicate pre-filter wiring in pypaimon.

Each test protects a distinct behavior introduced by this feature; no
redundancy.
"""

import io
import json
import struct
import sys
import types
import unittest
from typing import List
from unittest import mock

import pytest

from pypaimon.execution.python.common import table_options as py_options
from pypaimon.common.options.core_options import CoreOptions, GlobalIndexSearchMode
from pypaimon.common.options.options import Options
from pypaimon.common.predicate import Predicate
from pypaimon.common.predicate_builder import PredicateBuilder
from pypaimon.table.source.split import Split
from pypaimon.execution.python.globalindex.btree.btree_index_meta import BTreeIndexMeta
from pypaimon.globalindex.global_index_meta import GlobalIndexIOMeta, GlobalIndexMeta
from pypaimon.execution.python.globalindex.global_index_evaluator import GlobalIndexEvaluation
from pypaimon.globalindex.global_index_reader import _completed_future
from pypaimon.globalindex.global_index_result import GlobalIndexResult
from pypaimon.globalindex.vector_search import VectorSearch
from pypaimon.globalindex.vector_search_result import ScoredGlobalIndexResult
from pypaimon.index.index_file_meta import IndexFileMeta
from pypaimon.manifest.index_manifest_entry import IndexManifestEntry
from pypaimon.schema.data_types import AtomicType, DataField
from pypaimon.execution.python.file_store_table import FileStoreTable
from pypaimon.table.row.generic_row import GenericRow
from pypaimon.table.source.vector_search_builder import VectorSearchBuilderImpl
from pypaimon.utils.roaring_bitmap import RoaringBitmap64
from pypaimon.utils.range import Range


def match_query(terms, operator=None):
    body = {"query": terms}
    if operator is not None:
        body["operator"] = operator
    return json.dumps({"match": body}, separators=(",", ":"))


def phrase_query(terms, slop=0):
    return json.dumps(
        {"match_phrase": {"query": terms, "slop": slop}},
        separators=(",", ":"))


def boolean_query(queries):
    return json.dumps({"boolean": {"queries": queries}}, separators=(",", ":"))


def boost_query(positive, negative, negative_boost):
    positive = json.loads(positive) if isinstance(positive, str) else positive
    negative = json.loads(negative) if isinstance(negative, str) else negative
    return json.dumps(
        {
            "boost": {
                "positive": positive,
                "negative": negative,
                "negative_boost": negative_boost,
            }
        },
        separators=(",", ":"))


# ----------------------------- table stubs ---------------------------------


# These fixtures use Python index readers and synthetic table metadata.
pytestmark = pytest.mark.python_only


class _StubSchema:
    id = 0

    def __init__(self):
        self.options = {}


class _StubTable:
    """Minimal FileStoreTable stand-in."""

    from pypaimon.execution.python.read.search import factories as _search

    def __init__(self, fields, entries, partition_fields=None):
        self.fields = fields
        self.primary_keys: List[str] = []
        self.partition_keys_fields = partition_fields or []
        self.partition_keys: List[str] = [
            f.name for f in self.partition_keys_fields]
        self.table_schema = _StubSchema()
        self.options = CoreOptions(Options.from_none())
        self.file_io = object()
        self._entries = entries

    def metadata_reader(self):
        from pypaimon.table.metadata_reader import TableMetadataReader
        return TableMetadataReader(self)

    def tag_manager(self):
        return None

    def snapshot_manager(self):
        return types.SimpleNamespace(get_latest_snapshot=lambda: None)

    def path_factory(self):
        return types.SimpleNamespace(index_path=lambda: "/tmp/unused")

    def copy(self, options):
        return self

    def copy_without_time_travel(self, options):
        from copy import copy
        return copy(self)

    _copy_with_snapshot = FileStoreTable._copy_with_snapshot

    def new_vector_search_builder(self):
        from pypaimon.table.source.vector_search_builder import (
            VectorSearchBuilderImpl,
        )
        return VectorSearchBuilderImpl(self)

    def new_full_text_search_builder(self):
        from pypaimon.table.source.full_text_search_builder import (
            FullTextSearchBuilderImpl,
        )
        return FullTextSearchBuilderImpl(self)


def _field(fid, name, dtype="INT"):
    return DataField(id=fid, name=name,
                     type=AtomicType(dtype), description="")


def _entry(partition_row, field_id, index_type, file_name,
           row_range_start, row_range_end, external_path=None):
    meta = GlobalIndexMeta(
        row_range_start=row_range_start,
        row_range_end=row_range_end,
        index_field_id=field_id,
        index_meta=b"",
    )
    index_file = IndexFileMeta(
        index_type=index_type,
        file_name=file_name,
        file_size=1,
        row_count=row_range_end - row_range_start + 1,
        global_index_meta=meta,
        external_path=external_path,
    )
    return IndexManifestEntry(kind=0, partition=partition_row, bucket=0,
                              index_file=index_file)


def _bitmap(*row_ids):
    bitmap = RoaringBitmap64()
    for row_id in row_ids:
        bitmap.add(row_id)
    return bitmap


def _install_raw_vector_read_builder(table, vector_column_name, row_id_to_vector,
                                     calls=None):
    """Install a fake raw read builder which honors row ranges."""
    import pyarrow as pa

    calls = calls if calls is not None else {}

    class _Plan:
        def __init__(self, row_ids):
            self._row_ids = row_ids

        def splits(self):
            return list(self._row_ids)

    class _Scan:
        def __init__(self):
            self._row_ids = []

        def with_row_ranges(self, ranges):
            calls["raw_read_count"] = calls.get("raw_read_count", 0) + 1
            calls["global_index_ranges"] = list(ranges)
            self._row_ids = [
                row_id
                for row_id in sorted(row_id_to_vector)
                if any(r.contains(row_id) for r in ranges)
            ]
            calls["candidate_ids"] = list(self._row_ids)
            return self

        def plan(self):
            return _Plan(self._row_ids)

    class _Read:
        table = types.SimpleNamespace(options=Options({"read.parallelism": "1"}))

        def to_arrow(self, splits):
            row_ids = list(splits)
            return pa.table({
                vector_column_name: pa.array(
                    [row_id_to_vector[row_id] for row_id in row_ids]),
                "_ROW_ID": pa.array(row_ids, type=pa.int64()),
            })

        def _to_managed_arrow_batch_reader(self, splits):
            table = self.to_arrow(splits)
            return table.to_reader(max_chunksize=2)

    class _Builder:
        def with_partition_filter(self, predicate):
            calls["partition_filter"] = predicate
            return self

        def with_filter(self, predicate):
            calls["filter"] = predicate
            return self

        def with_projection(self, projection):
            calls["projection"] = list(projection)
            return self

        def new_scan(self):
            return _Scan()

        def new_read(self):
            return _Read()

    table.new_read_builder = lambda: _Builder()
    return calls


def _install_raw_full_text_read_builder(table, text_column_name, row_id_to_text,
                                        calls=None):
    """Install a fake raw read builder which honors row ranges."""
    import pyarrow as pa

    calls = calls if calls is not None else {}

    class _Plan:
        def __init__(self, row_ids):
            self._row_ids = row_ids

        def splits(self):
            return list(self._row_ids)

    class _Scan:
        def __init__(self):
            self._row_ids = []

        def with_row_ranges(self, ranges):
            calls["global_index_ranges"] = list(ranges)
            self._row_ids = [
                row_id
                for row_id in sorted(row_id_to_text)
                if any(r.contains(row_id) for r in ranges)
            ]
            calls["candidate_ids"] = list(self._row_ids)
            return self

        def plan(self):
            return _Plan(self._row_ids)

    class _Read:
        def to_arrow(self, splits):
            row_ids = list(splits)
            return pa.table({
                text_column_name: pa.array(
                    [row_id_to_text[row_id] for row_id in row_ids]),
                "_ROW_ID": pa.array(row_ids, type=pa.int64()),
            })

    class _Builder:
        def with_partition_filter(self, predicate):
            calls["partition_filter"] = predicate
            return self

        def with_projection(self, projection):
            calls["projection"] = list(projection)
            return self

        def new_scan(self):
            return _Scan()

        def new_read(self):
            return _Read()

    table.new_read_builder = lambda: _Builder()
    return calls


def _patch_snapshot(testcase, entries, snapshot=None):
    """Stub TableMetadataReader.index_entries + snapshot resolution."""

    if snapshot is None:
        snapshot = types.SimpleNamespace(id=1)
    elif not hasattr(snapshot, "id"):
        snapshot.id = 1

    mock.patch.stopall()
    for attr in ("_scan_patch", "_travel_patch"):
        patcher = getattr(testcase, attr, None)
        if patcher is not None:
            try:
                patcher.stop()
            except RuntimeError:
                pass

    def _scan(snapshot, entry_filter=None):
        if entry_filter is None:
            return list(entries)
        return [e for e in entries if entry_filter(e)]

    testcase._scan_patch = mock.patch(
        "pypaimon.table.metadata_reader.TableMetadataReader.index_entries",
        autospec=True, side_effect=lambda self_, s, f=None: _scan(s, f))
    testcase._scan_patch.start()
    testcase._travel_patch = mock.patch(
        "pypaimon.execution.python.snapshot.time_travel_util.TimeTravelUtil.resolve_snapshot",
        return_value=snapshot)
    testcase._travel_patch.start()


class _FakeFileIO:
    def new_input_stream(self, path):
        buf = io.BytesIO()
        buf.write(struct.pack(">i", 1))
        name = b"meta.json"
        buf.write(struct.pack(">i", len(name)))
        buf.write(name)
        data = b"{}"
        buf.write(struct.pack(">q", len(data)))
        buf.write(data)
        buf.seek(0)
        return buf


# ----------------------------- tests ---------------------------------------


class GlobalIndexLiveRowFilterTest(unittest.TestCase):

    def tearDown(self):
        mock.patch.stopall()

    def test_live_rows_noops_without_deletion_vectors(self):
        from pypaimon.execution.python.read.search import global_index_live_row_filter

        class _Table:
            _copy_with_snapshot = FileStoreTable._copy_with_snapshot
            options = CoreOptions.from_dict({'deletion-vectors.enabled': 'false'})

            def new_read_builder(self_inner):
                raise AssertionError("non-DV table must not be scanned")

        self.assertIsNone(global_index_live_row_filter.live_rows(_Table()))

    def test_live_rows_subtracts_deletion_vector_positions(self):
        from pypaimon.table.source.split import DataSplit
        from pypaimon.execution.python.read.search import global_index_live_row_filter
        from pypaimon.table.source.deletion_file import DeletionFile

        calls = {}

        class _File:
            first_row_id = 10
            row_count = 5

            def row_id_range(self_inner):
                return Range(10, 14)

        deletion_file = DeletionFile("dv", 0, 1, cardinality=2)
        split = DataSplit(
            files=[_File()],
            partition=None,
            bucket=0,
            data_deletion_files=[deletion_file],
        )

        class _Plan:
            def splits(self_inner):
                return [split]

        class _Scan:
            def plan(self_inner):
                return _Plan()

        class _Builder:
            def with_partition_filter(self_inner, predicate):
                calls["partition_filter"] = predicate
                return self_inner

            def new_scan(self_inner):
                calls["new_scan"] = True
                return _Scan()

        class _Table:
            _copy_with_snapshot = FileStoreTable._copy_with_snapshot
            options = CoreOptions.from_dict({'deletion-vectors.enabled': 'true'})
            table_schema = _StubSchema()
            file_io = object()

            def copy_without_time_travel(self_inner, options):
                calls.setdefault("copy_options", {}).update(options)
                return self_inner

            def new_read_builder(self_inner):
                calls["new_read_builder"] = True
                return _Builder()

        class _DeletionVector:
            def is_empty(self_inner):
                return False

            def bit_map(self_inner):
                return [1, 3]

        partition_filter = object()
        snapshot = types.SimpleNamespace(id=3)
        table = _Table()
        with mock.patch(
                "pypaimon.execution.python.read.search.global_index_live_row_filter."
                "DeletionVector.read",
                return_value=_DeletionVector()) as read:
            rows = global_index_live_row_filter.live_rows(
                table, partition_filter, snapshot)

        read.assert_called_once_with(_Table.file_io, deletion_file)
        self.assertEqual("from-snapshot", calls["copy_options"]["scan.mode"])
        self.assertEqual("3", calls["copy_options"]["scan.snapshot-id"])
        self.assertIs(partition_filter, calls["partition_filter"])
        self.assertTrue(calls["new_read_builder"])
        self.assertTrue(calls["new_scan"])
        self.assertEqual([10, 12, 14], rows.to_list())

    def test_live_rows_does_not_readd_deleted_rows_across_overlapping_files(self):
        from pypaimon.table.source.split import DataSplit
        from pypaimon.execution.python.read.search import global_index_live_row_filter
        from pypaimon.table.source.deletion_file import DeletionFile

        class _File:
            first_row_id = 10
            row_count = 5

            def row_id_range(self_inner):
                return Range(10, 14)

        # Anchor file carries a DV; the overlapping partial-column sibling does
        # not. Its range must not re-add the rows the anchor's DV removed.
        deletion_file = DeletionFile("dv", 0, 1, cardinality=2)
        split = DataSplit(
            files=[_File(), _File()],
            partition=None,
            bucket=0,
            data_deletion_files=[deletion_file],
        )

        class _Plan:
            def splits(self_inner):
                return [split]

        class _Scan:
            def plan(self_inner):
                return _Plan()

        class _Builder:
            def with_partition_filter(self_inner, predicate):
                return self_inner

            def new_scan(self_inner):
                return _Scan()

        class _Table:
            _copy_with_snapshot = FileStoreTable._copy_with_snapshot
            options = CoreOptions.from_dict({'deletion-vectors.enabled': 'true'})
            file_io = object()

            def copy_without_time_travel(self_inner, options):
                return self_inner

            def new_read_builder(self_inner):
                return _Builder()

        class _DeletionVector:
            def is_empty(self_inner):
                return False

            def bit_map(self_inner):
                return [1, 3]

        with mock.patch(
                "pypaimon.execution.python.read.search.global_index_live_row_filter."
                "DeletionVector.read",
                return_value=_DeletionVector()):
            rows = global_index_live_row_filter.live_rows(_Table())

        self.assertEqual([10, 12, 14], rows.to_list())


class VectorReaderFactoryTest(unittest.TestCase):
    """Vector reader factory compatibility."""

    def test_empty_row_id_filter_skips_vector_index_load(self):
        from pypaimon.execution.python.globalindex.lumina.lumina_vector_global_index_reader import (
            LuminaVectorGlobalIndexReader,
        )
        from pypaimon.execution.python.globalindex.vindex.vindex_vector_global_index_reader import (
            PythonVindexVectorGlobalIndexReader,
        )
        from pypaimon.execution.python.read.search.batch_vector_search import BatchVectorSearch

        args = (mock.Mock(), "/indexes", [GlobalIndexIOMeta("vec.index", 1)])
        batch = BatchVectorSearch([[1., 0.], [0., 1.]], 1, "embedding", include_row_ids=RoaringBitmap64())
        for reader in (PythonVindexVectorGlobalIndexReader(*args),
                       LuminaVectorGlobalIndexReader(*args)):
            with self.subTest(reader=type(reader).__name__), reader, mock.patch.object(
                    reader, "_ensure_loaded", side_effect=AssertionError("Unexpected index load")):
                self.assertIsNone(reader.visit_vector_search(batch.for_index(0)).result())
                self.assertEqual([None, None], reader.visit_batch_vector_search(batch).result())

    def test_lumina_reader_accepts_new_and_legacy_identifiers(self):
        from pypaimon.execution.python.globalindex.lumina.lumina_vector_global_index_reader import (
            LuminaVectorGlobalIndexReader,
        )
        from pypaimon.globalindex.index_types import LUMINA_IDENTIFIERS
        from pypaimon.execution.python.read.search.vector_search_read import _create_vector_reader

        io_meta = GlobalIndexIOMeta(file_name="vec.index", file_size=1)
        for index_type in LUMINA_IDENTIFIERS:
            reader = _create_vector_reader(
                index_type, object(), "/tmp/unused", [io_meta], {})
            try:
                self.assertIsInstance(reader, LuminaVectorGlobalIndexReader)
            finally:
                reader.close()


class VectorOptionsTest(unittest.TestCase):
    """VectorSearch options compatibility."""

    def test_shard_filters_share_inclusive_offsets(self):
        from pypaimon.execution.python.read.search.batch_vector_search import BatchVectorSearch
        from pypaimon.globalindex.full_text_search import FullTextSearch

        first = (1 << 32) - 2
        include = RoaringBitmap64()
        include.add_range(first - 1, first + 4)
        for query in (VectorSearch([1., 2.], 1, "v"),
                      BatchVectorSearch([[1., 2.], [3., 4.]], 1, "v"),
                      FullTextSearch("text", "term", 1)):
            self.assertIs(query.offset_range(first, first + 2), query)
            filtered = query.with_include_row_ids(include)
            self.assertEqual(filtered.offset_range(first, first + 2).include_row_ids.to_list(), [0, 1, 2])
            self.assertTrue(filtered.offset_range(0, 1).include_row_ids.is_empty())
            self.assertIs(filtered.include_row_ids, include)
        self.assertEqual(include.cardinality(), 6)

    def test_offset_range_preserves_options(self):
        search = VectorSearch(
            vector=[1.0, 0.0],
            limit=1,
            field_name="embedding",
            options={"ivf.nprobe": "16", "hnsw.ef_search": "64"},
        )
        include_row_ids = RoaringBitmap64()
        include_row_ids.add_range(100, 200)

        offset = search.with_include_row_ids(include_row_ids).offset_range(60, 150)

        self.assertEqual(
            {"ivf.nprobe": "16", "hnsw.ef_search": "64"},
            offset.options,
        )


class LuminaOptionsTest(unittest.TestCase):
    """Lumina query-time option compatibility."""

    def test_query_options_override_index_options(self):
        from pypaimon.execution.python.globalindex.lumina.lumina_vector_global_index_reader import (
            _merge_options,
        )

        merged = _merge_options(
            {"diskann.search.list_size": "16", "search.parallel_number": "2"},
            {"diskann.search.list_size": "32", "index.dimension": "4"},
            {"diskann.search.list_size": "64", "hnsw.ef_search": "128"},
        )

        self.assertEqual("64", merged["diskann.search.list_size"])
        self.assertEqual("2", merged["search.parallel_number"])
        self.assertEqual("4", merged["index.dimension"])
        self.assertEqual("128", merged["hnsw.ef_search"])


class FullTextIndexOptionsTest(unittest.TestCase):
    """Native full-text option metadata."""

    def test_empty_metadata_uses_empty_options(self):
        from pypaimon.execution.python.globalindex.full_text_options import NativeFullTextIndexOptions

        options = NativeFullTextIndexOptions.deserialize(b"")

        self.assertEqual({}, options.to_native_options())
        self.assertEqual(b"{}", options.serialize())

    def test_options_are_passed_through(self):
        from pypaimon.execution.python.globalindex.full_text_options import NativeFullTextIndexOptions

        options = NativeFullTextIndexOptions.from_options({
            "full-text.tokenizer": "ngram",
            "full-text.ngram.min-gram": "2",
            "full-text.custom-future-option": "future-value",
            "unrelated": "ignored",
        })

        self.assertEqual(
            {
                "tokenizer": "ngram",
                "ngram.min-gram": "2",
                "custom-future-option": "future-value",
            },
            options.to_native_options(),
        )

    def test_reader_delegates_query_json_to_paimon_ftindex(self):
        from pypaimon.globalindex.full_text_search import FullTextSearch
        from pypaimon.execution.python.read.native_full_text_global_index_reader import NativeFullTextGlobalIndexReader

        calls = []

        class _FakeFullTextIndexReader:
            def __init__(self, input_):
                self.input = input_

            def search(self, query, limit=10, filter_bytes=None):
                calls.append((query, limit, filter_bytes))
                return [7], [2.0]

            def close(self):
                pass

        old_module = sys.modules.get("paimon_ftindex")
        sys.modules["paimon_ftindex"] = types.SimpleNamespace(
            FullTextIndexReader=_FakeFullTextIndexReader)
        try:
            reader = NativeFullTextGlobalIndexReader(
                _FakeFileIO(),
                "/unused",
                [GlobalIndexIOMeta(file_name="ft.index", file_size=1)])
            try:
                result = reader.visit_full_text_search(
                    FullTextSearch("content", match_query("paimon"), 10)).result()
            finally:
                reader.close()
        finally:
            if old_module is None:
                sys.modules.pop("paimon_ftindex", None)
            else:
                sys.modules["paimon_ftindex"] = old_module

        self.assertEqual([7], sorted(list(result.results())))
        self.assertEqual(match_query("paimon"), calls[0][0])
        self.assertEqual(11, calls[0][1])  # One lookahead hit detects score ties at top-k.
        self.assertIsNone(calls[0][2])

    def test_reader_delegates_boolean_query_json_to_native(self):
        from pypaimon.globalindex.full_text_search import FullTextSearch
        from pypaimon.execution.python.read.native_full_text_global_index_reader import NativeFullTextGlobalIndexReader

        calls = []

        class _FakeFullTextIndexReader:
            def __init__(self, input_):
                pass

            def search(self, query, limit=10, filter_bytes=None):
                calls.append(query)
                return [7], [2.0]

            def close(self):
                pass

        old_module = sys.modules.get("paimon_ftindex")
        sys.modules["paimon_ftindex"] = types.SimpleNamespace(
            FullTextIndexReader=_FakeFullTextIndexReader)
        try:
            reader = NativeFullTextGlobalIndexReader(
                _FakeFileIO(),
                "/unused",
                [GlobalIndexIOMeta(file_name="ft.index", file_size=1)])
            try:
                query = boolean_query([
                    ["Must", json.loads(match_query("paimon"))],
                    ["MustNot", json.loads(phrase_query("bad phrase", 2))],
                ])
                reader.visit_full_text_search(
                    FullTextSearch("content", query, 10)).result()
            finally:
                reader.close()
        finally:
            if old_module is None:
                sys.modules.pop("paimon_ftindex", None)
            else:
                sys.modules["paimon_ftindex"] = old_module

        self.assertEqual(query, calls[0])

    def test_reader_uses_positional_input_adapter(self):
        from pypaimon.globalindex.full_text_search import FullTextSearch
        from pypaimon.execution.python.read.native_full_text_global_index_reader import NativeFullTextGlobalIndexReader

        reads = []

        class _FakeFullTextIndexReader:
            def __init__(self, input_):
                reads.append(input_.pread(0, 4))

            def search(self, query, limit=10, filter_bytes=None):
                return [7], [2.0]

            def close(self):
                pass

        old_module = sys.modules.get("paimon_ftindex")
        sys.modules["paimon_ftindex"] = types.SimpleNamespace(
            FullTextIndexReader=_FakeFullTextIndexReader)
        try:
            reader = NativeFullTextGlobalIndexReader(
                _FakeFileIO(),
                "/unused",
                [GlobalIndexIOMeta(file_name="ft.index", file_size=1)])
            try:
                reader.visit_full_text_search(
                    FullTextSearch("content", match_query("paimon"), 10)).result()
            finally:
                reader.close()
        finally:
            if old_module is None:
                sys.modules.pop("paimon_ftindex", None)
            else:
                sys.modules["paimon_ftindex"] = old_module

        self.assertEqual(struct.pack(">i", 1), reads[0])

    def test_reader_passes_include_row_ids_filter_to_native(self):
        from pypaimon.globalindex.full_text_search import FullTextSearch
        from pypaimon.execution.python.read.native_full_text_global_index_reader import NativeFullTextGlobalIndexReader

        filters = []

        class _FakeFullTextIndexReader:
            def __init__(self, input_):
                pass

            def search(self, query, limit=10, filter_bytes=None):
                filters.append(filter_bytes)
                return [3], [8.0]

            def close(self):
                pass

        old_module = sys.modules.get("paimon_ftindex")
        sys.modules["paimon_ftindex"] = types.SimpleNamespace(
            FullTextIndexReader=_FakeFullTextIndexReader)
        include_row_ids = _bitmap(3)
        try:
            reader = NativeFullTextGlobalIndexReader(
                _FakeFileIO(),
                "/unused",
                [GlobalIndexIOMeta(file_name="ft.index", file_size=1)])
            try:
                search = FullTextSearch("content", match_query("ranked"), 1).with_include_row_ids(_bitmap(3))
                result = reader.visit_full_text_search(search).result()
            finally:
                reader.close()
        finally:
            if old_module is None:
                sys.modules.pop("paimon_ftindex", None)
            else:
                sys.modules["paimon_ftindex"] = old_module

        self.assertEqual([3], sorted(list(result.results())))
        self.assertEqual(8.0, result.score_getter()(3))
        self.assertEqual(include_row_ids.serialize(), filters[0])


class FullTextSearchBuilderDslTest(unittest.TestCase):

    def tearDown(self):
        mock.patch.stopall()

    def test_full_text_builder_threads_structured_query_to_reader(self):
        from pypaimon.table.source.full_text_search_builder import (
            FullTextSearchBuilderImpl,
        )
        from pypaimon.execution.python.read.search.full_text_search_split import (
            IndexFullTextSearchSplit,
        )

        text_field = _field(1, "content", "STRING")
        entry = _entry(
            None, field_id=1, index_type="full-text",
            file_name="ft.index", row_range_start=0, row_range_end=9)
        table = _StubTable(fields=[text_field], entries=[entry])
        _patch_snapshot(self, [entry])
        captured_searches = []

        def _fake_create(index_type, file_io, index_path, index_io_meta_list, max_candidates=None):
            class _FakeReader:
                def visit_full_text_search(self_inner, fts):
                    captured_searches.append(fts)
                    return _completed_future(None)

                def close(self_inner):
                    pass
            return _FakeReader()

        split = IndexFullTextSearchSplit(
            column_name="content",
            row_range_start=0, row_range_end=9,
            full_text_index_files=[entry.index_file])

        with mock.patch(
                "pypaimon.execution.python.read.search.full_text_read._create_full_text_reader",
                side_effect=_fake_create):
            (
                FullTextSearchBuilderImpl(table)
                .with_query("content", match_query("paimon", "And"))
                .with_limit(10)
                .new_full_text_read()
                .read([split])
            )

        self.assertEqual(1, len(captured_searches))
        self.assertEqual("content", captured_searches[0].column)
        self.assertEqual(10, captured_searches[0].limit)
        self.assertEqual(match_query("paimon", "And"), captured_searches[0].query)

    def test_full_text_builder_sends_top_k_for_compound_queries(self):
        from pypaimon.table.source.full_text_search_builder import (
            FullTextSearchBuilderImpl,
        )
        from pypaimon.execution.python.read.search.full_text_search_split import (
            IndexFullTextSearchSplit,
        )

        text_field = _field(1, "content", "STRING")
        entry = _entry(
            None, field_id=1, index_type="full-text",
            file_name="ft.index", row_range_start=0, row_range_end=99)
        table = _StubTable(fields=[text_field], entries=[entry])
        _patch_snapshot(self, [entry])
        captured_limits = []

        def _fake_create(index_type, file_io, index_path, index_io_meta_list, max_candidates=None):
            class _FakeReader:
                def visit_full_text_search(self_inner, fts):
                    captured_limits.append(fts.limit)
                    return _completed_future(None)

                def close(self_inner):
                    pass
            return _FakeReader()

        split = IndexFullTextSearchSplit(
            column_name="content",
            row_range_start=0,
            row_range_end=99,
            full_text_index_files=[entry.index_file])

        with mock.patch(
                "pypaimon.execution.python.read.search.full_text_read._create_full_text_reader",
                side_effect=_fake_create):
            (
                FullTextSearchBuilderImpl(table)
                .with_query(
                    "content",
                    boost_query(match_query("paimon"), match_query("vector"), 0.1))
                .with_limit(3)
                .new_full_text_read()
                .read([split])
            )

        self.assertEqual([3], captured_limits)

    def test_full_text_scan_ignores_other_index_types_on_same_column(self):
        from pypaimon.execution.python.read.search.full_text_scan import DataEvolutionFullTextScan

        text_field = _field(1, "content", "STRING")
        ft_entry = _entry(
            None, field_id=1, index_type="full-text",
            file_name="ft.index", row_range_start=0, row_range_end=9)
        btree_entry = _entry(
            None, field_id=1, index_type="btree",
            file_name="btree.index", row_range_start=0, row_range_end=9)
        table = _StubTable(fields=[text_field], entries=[ft_entry, btree_entry])
        _patch_snapshot(self, [ft_entry, btree_entry])

        splits = DataEvolutionFullTextScan(table, [text_field]).scan().splits()

        self.assertEqual(1, len(splits))
        self.assertEqual(
            ["ft.index"],
            [f.file_name for f in splits[0].full_text_index_files])

    def test_full_text_scan_adds_raw_split_for_uncovered_ranges(self):
        from pypaimon.execution.python.read.search.full_text_scan import DataEvolutionFullTextScan
        from pypaimon.execution.python.read.search.full_text_search_split import (
            IndexFullTextSearchSplit,
            RawFullTextSearchSplit,
        )

        text_field = _field(1, "content", "STRING")
        entry = _entry(
            None, field_id=1, index_type="full-text",
            file_name="ft.index", row_range_start=0, row_range_end=4)
        table = _StubTable(fields=[text_field], entries=[entry])
        table.options = CoreOptions(Options({"global-index.search-mode": "full"}))
        _patch_snapshot(self, [entry], types.SimpleNamespace(next_row_id=10))

        splits = DataEvolutionFullTextScan(table, [text_field]).scan().splits()
        index = [split for split in splits if isinstance(split, IndexFullTextSearchSplit)]
        raw = [split for split in splits if isinstance(split, RawFullTextSearchSplit)]

        self.assertEqual(1, len(index))
        self.assertEqual(1, len(raw))
        self.assertEqual([Range(5, 9)], raw[0].row_ranges)

    def test_full_text_mode_overrides_global_mode_for_uncovered_ranges(self):
        from pypaimon.execution.python.read.search.full_text_scan import DataEvolutionFullTextScan
        from pypaimon.execution.python.read.search.full_text_search_split import RawFullTextSearchSplit

        text_field = _field(1, "content", "STRING")
        entry = _entry(
            None, field_id=1, index_type="full-text",
            file_name="ft.index", row_range_start=0, row_range_end=4)
        table = _StubTable(fields=[text_field], entries=[entry])
        table.options = CoreOptions(Options({
            "global-index.search-mode": "full",
            "full-text-index.search-mode": "fast",
        }))
        _patch_snapshot(self, [entry], types.SimpleNamespace(next_row_id=10))

        splits = DataEvolutionFullTextScan(table, [text_field]).scan().splits()

        self.assertFalse(any(isinstance(split, RawFullTextSearchSplit)
                             for split in splits))


class VectorSearchFilterTest(unittest.TestCase):
    """Non-partitioned wiring: scan + read + external_path plumbing."""

    def setUp(self):
        self.id_field = _field(0, "id")
        self.embedding_field = _field(1, "embedding", "FLOAT")
        # 2 vector files ([0,4], [5,9]) + 1 btree on `id` covering [0,9] with
        # an external_path so we can assert external_path is threaded through.
        self.entries = [
            _entry(None, field_id=1, index_type="lumina-vector-ann",
                   file_name="vec-0.index",
                   row_range_start=0, row_range_end=4,
                   external_path="oss://bucket/vec-0.index"),
            _entry(None, field_id=1, index_type="lumina-vector-ann",
                   file_name="vec-1.index",
                   row_range_start=5, row_range_end=9,
                   external_path="oss://bucket/vec-1.index"),
            _entry(None, field_id=0, index_type="btree",
                   file_name="id-btree-0.index",
                   row_range_start=0, row_range_end=9,
                   external_path="oss://bucket/id-btree-0.index"),
        ]
        self.table = _StubTable(fields=[self.id_field, self.embedding_field],
                                entries=self.entries)
        self.snapshot = types.SimpleNamespace(id=1, next_row_id=10)
        _patch_snapshot(self, self.entries, self.snapshot)

    def tearDown(self):
        mock.patch.stopall()

    def _builder(self, filter_pred=None):
        b = (VectorSearchBuilderImpl(self.table)
             .with_vector_column("embedding")
             .with_query_vector([1.0, 0.0, 0.0, 0.0])
             .with_limit(3))
        if filter_pred is not None:
            b = b.with_filter(filter_pred)
        return b

    def test_scan_attaches_overlapping_scalar_index_files(self):
        """``with_filter`` + scan: each vector-range split must carry the
        scalar index files whose row range overlaps it."""
        filter_pred = Predicate(method="greaterOrEqual", index=0, field="id",
                                literals=[5])
        splits = self._builder(filter_pred).new_vector_search_scan().scan().splits()

        self.assertEqual(2, len(splits))
        splits_sorted = sorted(splits, key=lambda s: s.row_range_start)
        for s in splits_sorted:
            self.assertEqual(1, len(s.vector_index_files))
            self.assertEqual(["id-btree-0.index"],
                             [f.file_name for f in s.scalar_index_files])
        self.assertEqual((0, 4),
                         (splits_sorted[0].row_range_start,
                          splits_sorted[0].row_range_end))
        self.assertEqual((5, 9),
                         (splits_sorted[1].row_range_start,
                          splits_sorted[1].row_range_end))

    def test_unsupported_scalar_coverage_still_plans_raw_split(self):
        from pypaimon.execution.python.read.search.vector_search_split import (
            IndexVectorSearchSplit,
            RawVectorSearchSplit,
        )

        entries = [
            _entry(None, field_id=1, index_type="lumina-vector-ann",
                   file_name="vec.index", row_range_start=0, row_range_end=9),
            _entry(None, field_id=0, index_type="full-text",
                   file_name="id-ft.index", row_range_start=0, row_range_end=9),
        ]
        table = _StubTable(
            fields=[self.id_field, self.embedding_field], entries=entries)
        table.options = CoreOptions(Options({
            "scalar-index.search-mode": "full",
            "vector-index.search-mode": "full",
        }))
        self._scan_patch.stop()
        self._travel_patch.stop()
        _patch_snapshot(
            self, entries, types.SimpleNamespace(id=1, next_row_id=10))

        predicate = Predicate(
            method="equal", index=0, field="id", literals=[5])
        splits = (
            VectorSearchBuilderImpl(table)
            .with_vector_column("embedding")
            .with_query_vector([1.0, 0.0, 0.0, 0.0])
            .with_limit(3)
            .with_filter(predicate)
            .new_vector_search_scan()
            .scan()
            .splits()
        )

        index = [s for s in splits if isinstance(s, IndexVectorSearchSplit)]
        raw = [s for s in splits if isinstance(s, RawVectorSearchSplit)]
        self.assertEqual(1, len(index))
        self.assertEqual([], index[0].scalar_index_files)
        self.assertEqual(1, len(raw))
        self.assertEqual([Range(0, 9)], raw[0].row_ranges)
        self.assertEqual([], raw[0].scalar_index_files)

    def test_composite_btree_does_not_cover_scalar_filter(self):
        from pypaimon.execution.python.read.search.vector_search_split import (
            IndexVectorSearchSplit,
            RawVectorSearchSplit,
        )

        self.table.fields.append(_field(2, "other"))
        self.entries[2].index_file.global_index_meta.row_range_end = 4
        composite = _entry(
            None, field_id=0, index_type="btree", file_name="composite.index",
            row_range_start=0, row_range_end=9)
        composite.index_file.global_index_meta.extra_field_ids = [2]
        self.entries.append(composite)
        predicate = Predicate(method="equal", index=0, field="id", literals=[7])

        for mode in ("fast", "full", "detail"):
            with self.subTest(mode=mode):
                self.table.options = CoreOptions(Options({
                    "scalar-index.search-mode": mode,
                    "vector-index.search-mode": "fast",
                }))
                self.table.data_ranges_for_data_evolution_global_index_coverage = (
                    lambda snapshot, partition_filter: [Range(0, 9)])
                splits = self._builder(predicate).new_vector_search_scan().scan().splits()
                indexed = [s for s in splits if isinstance(s, IndexVectorSearchSplit)]
                raw = [s for s in splits if isinstance(s, RawVectorSearchSplit)]
                self.assertEqual(2, len(indexed))
                attached = [f.file_name for s in indexed for f in s.scalar_index_files]
                self.assertEqual(["id-btree-0.index"], attached)
                if mode == "fast":
                    self.assertEqual([], raw)
                else:
                    self.assertEqual(1, len(raw))
                    self.assertEqual([Range(5, 9)], raw[0].row_ranges)
                    self.assertNotIn("composite.index",
                                     [f.file_name for f in raw[0].scalar_index_files])

    def test_read_threads_prefilter_bitmap_as_include_row_ids(self):
        for first_id, expected in ((5, None), (6, [1, 2, 3, 4])):
            with self.subTest(first_id=first_id):
                self._check_prefilter_bitmap_as_include_row_ids(first_id, expected)

    def _check_prefilter_bitmap_as_include_row_ids(self, first_id, expected):
        filter_pred = Predicate(method="greaterOrEqual", index=0, field="id",
                                literals=[first_id])
        scan_plan = self._builder(filter_pred).new_vector_search_scan().scan()

        bitmap = RoaringBitmap64()
        for rid in range(first_id, 10):
            bitmap.add(rid)
        scanner = mock.MagicMock()
        scanner.scan.return_value = GlobalIndexResult.create(bitmap)

        captured_searches = []
        captured_io_metas = []

        def _capture_create(index_type, file_io, index_path,
                            index_io_meta_list, options=None, *, metric_only=False):
            captured_io_metas.append(list(index_io_meta_list))

            class _FakeReader:
                def visit_vector_search(self_inner, vs):
                    captured_searches.append(vs)
                    return _completed_future(ScoredGlobalIndexResult.create_empty())

                def close(self_inner):
                    pass

                def __enter__(self_inner):
                    return self_inner

                def __exit__(self_inner, *a):
                    return False
            return _FakeReader()

        with mock.patch(
                "pypaimon.execution.python.read.search.vector_search_read."
                "global_index_live_row_filter.live_rows",
                return_value=None) as live_rows_fn, \
             mock.patch(
                "pypaimon.execution.python.globalindex.data_evolution_global_index_scanner."
                "DataEvolutionGlobalIndexScanner.create",
                return_value=scanner) as scanner_factory, \
             mock.patch(
                "pypaimon.execution.python.read.search.vector_search_read._create_vector_reader",
                side_effect=_capture_create):
            self._builder(filter_pred).new_vector_search_read().read_plan(scan_plan)

        self.assertIs(self.snapshot, scan_plan.snapshot())
        live_rows_fn.assert_called_once_with(self.table, None, self.snapshot)
        self.assertIs(self.snapshot, scanner_factory.call_args.kwargs["snapshot"])
        # Pre-filter happened once with our filter.
        self.assertEqual(1, scanner.scan.call_count)
        self.assertIs(filter_pred, scanner.scan.call_args[0][0])

        # Skip [0,4] and pass no bitmap when [5,9] is fully included.
        self.assertEqual(1, len(captured_searches))
        include = captured_searches[0].include_row_ids
        self.assertEqual(expected, None if include is None else include.to_list())

        # Vector reader io_meta carries external_path from IndexFileMeta.
        seen_paths = {meta.external_path
                      for metas in captured_io_metas
                      for meta in metas}
        self.assertEqual({"oss://bucket/vec-1.index"}, seen_paths)

    def test_indexed_vector_search_filters_deleted_rows(self):
        from pypaimon.globalindex.vector_search_result import (
            DictBasedScoredIndexResult,
        )
        from pypaimon.execution.python.read.search.vector_search_read import DataEvolutionVectorRead
        from pypaimon.execution.python.read.search.vector_search_split import IndexVectorSearchSplit

        entry = _entry(None, field_id=1, index_type="lumina-vector-ann",
                       file_name="vec.index", row_range_start=10,
                       row_range_end=14)
        table = _StubTable(fields=[self.embedding_field], entries=[entry])
        split = IndexVectorSearchSplit(
            row_range_start=10,
            row_range_end=14,
            vector_index_files=[entry.index_file],
        )
        live_rows = _bitmap(10, 12, 13, 14)
        captured = []

        def _fake_create(index_type, file_io, index_path,
                         index_io_meta_list, options=None, *, metric_only=False):
            class _FakeReader:
                def visit_vector_search(self_inner, vs):
                    captured.append(vs.include_row_ids)
                    return _completed_future(
                        DictBasedScoredIndexResult({2: 1.0}))

                def close(self_inner):
                    pass

            return _FakeReader()

        with mock.patch(
                "pypaimon.execution.python.read.search.vector_search_read."
                "global_index_live_row_filter.live_rows",
                return_value=live_rows), \
             mock.patch(
                "pypaimon.execution.python.read.search.vector_search_read._create_vector_reader",
                side_effect=_fake_create):
            result = DataEvolutionVectorRead(
                table,
                limit=3,
                vector_column=self.embedding_field,
                query_vector=[1.0],
            ).read([split])

        self.assertEqual([[0, 2, 3, 4]], [b.to_list() for b in captured])
        self.assertEqual([12], sorted(list(result.results())))

    def test_batch_indexed_vector_search_filters_deleted_rows(self):
        from pypaimon.globalindex.global_index_reader import GlobalIndexReader
        from pypaimon.globalindex.vector_search_result import (
            DictBasedScoredIndexResult,
        )
        from pypaimon.execution.python.read.search.vector_search_read import BatchVectorSearchReadImpl
        from pypaimon.execution.python.read.search.vector_search_split import IndexVectorSearchSplit

        entry = _entry(None, field_id=1, index_type="lumina-vector-ann",
                       file_name="vec.index", row_range_start=10,
                       row_range_end=14)
        table = _StubTable(fields=[self.embedding_field], entries=[entry])
        split = IndexVectorSearchSplit(
            row_range_start=10,
            row_range_end=14,
            vector_index_files=[entry.index_file],
        )
        live_rows = _bitmap(10, 12, 13, 14)
        captured = []

        def _fake_create(index_type, file_io, index_path,
                         index_io_meta_list, options=None, *, metric_only=False):
            class _FakeReader(GlobalIndexReader):
                def visit_batch_vector_search(self_inner, bvs):
                    captured.append(bvs.include_row_ids)
                    return _completed_future([
                        DictBasedScoredIndexResult({2: 1.0})
                        for _ in range(bvs.vector_count)
                    ])

                def close(self_inner):
                    pass

            return _FakeReader()

        with mock.patch(
                "pypaimon.execution.python.read.search.vector_search_read."
                "global_index_live_row_filter.live_rows",
                return_value=live_rows), \
             mock.patch(
                "pypaimon.execution.python.read.search.vector_search_read._create_vector_reader",
                side_effect=_fake_create):
            results = BatchVectorSearchReadImpl(
                table,
                limit=3,
                vector_column=self.embedding_field,
                query_vectors=[[1.0], [2.0]],
            ).read_batch([split])

        self.assertEqual([[0, 2, 3, 4]], [b.to_list() for b in captured])
        self.assertEqual([[12], [12]], [
            sorted(list(result.results()))
            for result in results
        ])

    def test_read_threads_options_to_vector_search(self):
        scan_plan = self._builder().new_vector_search_scan().scan()

        captured_searches = []

        def _capture_create(index_type, file_io, index_path,
                            index_io_meta_list, options=None, *, metric_only=False):
            class _FakeReader:
                def visit_vector_search(self_inner, vs):
                    captured_searches.append(vs)
                    return _completed_future(ScoredGlobalIndexResult.create_empty())

                def close(self_inner):
                    pass

            return _FakeReader()

        with mock.patch(
                "pypaimon.execution.python.read.search.vector_search_read._create_vector_reader",
                side_effect=_capture_create):
            (self._builder()
             .with_option("ivf.nprobe", "16")
             .with_options({"hnsw.ef_search": "64"})
             .new_vector_search_read()
             .read_plan(scan_plan))

        self.assertEqual(2, len(captured_searches))
        for search in captured_searches:
            self.assertEqual(
                {"ivf.nprobe": "16", "hnsw.ef_search": "64"},
                search.options,
            )

    def test_refine_factor_reranks_index_candidates_with_raw_vectors(self):
        from pypaimon.globalindex.vector_search_result import (
            DictBasedScoredIndexResult,
        )

        entry = _entry(None, field_id=1, index_type="ivf-pq",
                       file_name="vec.index", row_range_start=0,
                       row_range_end=2)
        table = _StubTable(fields=[self.id_field, self.embedding_field],
                           entries=[entry])
        _patch_snapshot(self, [entry])
        raw_calls = _install_raw_vector_read_builder(
            table, "embedding", {0: [0.0], 1: [10.0], 2: [20.0]})
        captured_limits = []

        def _fake_create(index_type, file_io, index_path,
                         index_io_meta_list, options=None, *, metric_only=False):
            class _FakeReader:
                def visit_vector_search(self_inner, vs):
                    captured_limits.append(vs.limit)
                    approximate_scores = [(2, 100.0), (1, 50.0), (0, 1.0)]
                    return _completed_future(
                        DictBasedScoredIndexResult(dict(approximate_scores[:vs.limit])))

                def close(self_inner):
                    pass

            return _FakeReader()

        with mock.patch(
                "pypaimon.execution.python.read.search.vector_search_read._create_vector_reader",
                side_effect=_fake_create):
            result = (
                VectorSearchBuilderImpl(table)
                .with_vector_column("embedding")
                .with_query_vector([0.0])
                .with_limit(1)
                .with_option("ivf.refine_factor", "3")
                .execute_local()
            )

        self.assertEqual([3], captured_limits)
        self.assertEqual([Range(0, 2)], raw_calls["global_index_ranges"])
        self.assertEqual([0, 1, 2], raw_calls["candidate_ids"])
        self.assertEqual(["embedding", "_ROW_ID"], raw_calls["projection"])
        self.assertEqual([0], sorted(list(result.results())))

        table.options = CoreOptions(Options({'fields.embedding.index-options': '{"refine_factor":3,"metric":"l2"}'}))
        captured_limits.clear()
        with mock.patch('pypaimon.execution.python.read.search.vector_search_read._create_vector_reader',
                        side_effect=_fake_create):
            result = (VectorSearchBuilderImpl(table).with_vector_column('embedding')
                      .with_query_vector([0.0]).with_limit(1).execute_local())
        self.assertEqual([3], captured_limits)
        self.assertEqual([0], sorted(list(result.results())))

    def test_refine_factor_one_reranks_without_expanding_candidates(self):
        from pypaimon.globalindex.vector_search_result import (
            DictBasedScoredIndexResult,
        )

        entry = _entry(None, field_id=1, index_type="ivf-pq",
                       file_name="vec.index", row_range_start=0,
                       row_range_end=2)
        table = _StubTable(fields=[self.id_field, self.embedding_field],
                           entries=[entry])
        _patch_snapshot(self, [entry])
        raw_calls = _install_raw_vector_read_builder(
            table, "embedding", {0: [0.0], 1: [10.0], 2: [20.0]})
        captured_limits = []

        def _fake_create(index_type, file_io, index_path,
                         index_io_meta_list, options=None, *, metric_only=False):
            class _FakeReader:
                def visit_vector_search(self_inner, vs):
                    captured_limits.append(vs.limit)
                    return _completed_future(
                        DictBasedScoredIndexResult({2: 100.0}))

                def close(self_inner):
                    pass

            return _FakeReader()

        with mock.patch(
                "pypaimon.execution.python.read.search.vector_search_read._create_vector_reader",
                side_effect=_fake_create):
            result = (
                VectorSearchBuilderImpl(table)
                .with_vector_column("embedding")
                .with_query_vector([0.0])
                .with_limit(1)
                .with_option("ivf.refine_factor", "1")
                .execute_local()
            )

        self.assertEqual([1], captured_limits)
        self.assertEqual([Range(2, 2)], raw_calls["global_index_ranges"])
        self.assertEqual([2], raw_calls["candidate_ids"])
        self.assertEqual(["embedding", "_ROW_ID"], raw_calls["projection"])
        self.assertEqual([2], sorted(list(result.results())))
        self.assertLess(result.score_getter()(2), 1.0)

    def test_raw_candidate_search_scores_only_candidate_bitmap(self):
        from pypaimon.execution.python.read.search.vector_search_read import DataEvolutionVectorRead

        table = _StubTable(fields=[self.id_field, self.embedding_field],
                           entries=[])
        raw_calls = _install_raw_vector_read_builder(
            table, "embedding", {0: [0.0], 1: [10.0], 2: [20.0]})

        reader = DataEvolutionVectorRead(
            table,
            limit=1,
            vector_column=self.embedding_field,
            query_vector=[0.0],
            filter_=None,
        )

        result = reader._read_raw_candidate_search(
            [Range(0, 2)], _bitmap(1), [0.0], "ivf-pq")

        self.assertEqual([Range(0, 2)], raw_calls["global_index_ranges"])
        self.assertEqual([0, 1, 2], raw_calls["candidate_ids"])
        self.assertEqual([1], sorted(list(result.results())))

    def test_refine_factor_query_options_override_table_options(self):
        from pypaimon.common.options.options import Options
        from pypaimon.globalindex.vector_search_result import (
            DictBasedScoredIndexResult,
        )

        entry = _entry(None, field_id=1, index_type="ivf-pq",
                       file_name="vec.index", row_range_start=0,
                       row_range_end=9)
        table = _StubTable(fields=[self.id_field, self.embedding_field],
                           entries=[entry])
        table.options = CoreOptions(Options({"ivf.refine_factor": "2"}))
        _patch_snapshot(self, [entry])
        _install_raw_vector_read_builder(
            table, "embedding", {i: [float(i)] for i in range(10)})
        captured_limits = []

        def _fake_create(index_type, file_io, index_path,
                         index_io_meta_list, options=None, *, metric_only=False):
            class _FakeReader:
                def visit_vector_search(self_inner, vs):
                    captured_limits.append(vs.limit)
                    return _completed_future(
                        DictBasedScoredIndexResult(
                            {i: float(i) for i in range(vs.limit)}))

                def close(self_inner):
                    pass

            return _FakeReader()

        with mock.patch(
                "pypaimon.execution.python.read.search.vector_search_read._create_vector_reader",
                side_effect=_fake_create):
            (
                VectorSearchBuilderImpl(table)
                .with_vector_column("embedding")
                .with_query_vector([0.0])
                .with_limit(1)
                .with_option("ivf.refine_factor", "3")
                .execute_local()
            )

        self.assertEqual([3], captured_limits)

    def test_refine_factor_validation(self):
        entry = _entry(None, field_id=1, index_type="ivf-pq",
                       file_name="vec.index", row_range_start=0,
                       row_range_end=2)
        table = _StubTable(fields=[self.id_field, self.embedding_field],
                           entries=[entry])
        _patch_snapshot(self, [entry])

        with self.assertRaisesRegex(ValueError, "refine factor must be positive"):
            (
                VectorSearchBuilderImpl(table)
                .with_vector_column("embedding")
                .with_query_vector([0.0])
                .with_limit(1)
                .with_option("refine_factor", "0")
                .execute_local()
            )

    def test_scanner_threads_external_path_to_btree_reader(self):
        """DataEvolutionGlobalIndexScanner (backing _pre_filter) must thread external_path
        onto the GlobalIndexIOMeta handed to the btree reader factory."""
        from pypaimon.execution.python.globalindex.data_evolution_global_index_scanner import (
            DataEvolutionGlobalIndexScanner)

        scalar_file = self.entries[2].index_file

        captured_io_metas = []

        class _FakeLazyReader:
            def __init__(self_inner, key_serializer, file_io, index_path,
                         io_metas, executor=None, fallback_scan_max_size=None, total_row_count=None):
                captured_io_metas.append(list(io_metas))

            def close(self_inner):
                pass

        with mock.patch(
                "pypaimon.execution.python.globalindex.btree.lazy_filtered_btree_reader.LazyFilteredBTreeReader",
                _FakeLazyReader):
            scanner = DataEvolutionGlobalIndexScanner(
                fields=self.table.fields,
                file_io=self.table.file_io,
                index_path="/unused/index-path",
                index_files=[scalar_file],
            )
            try:
                list(scanner._evaluator._readers_function(self.id_field))
            finally:
                scanner.close()

        self.assertEqual(1, len(captured_io_metas))
        self.assertEqual("oss://bucket/id-btree-0.index",
                         captured_io_metas[0][0].external_path)

    def test_full_mode_scan_adds_raw_split_for_unindexed_vector_rows(self):
        from pypaimon.execution.python.read.search.vector_search_split import (
            IndexVectorSearchSplit,
            RawVectorSearchSplit,
        )

        class _Snapshots:
            def get_latest_snapshot(self_inner):
                return types.SimpleNamespace(next_row_id=10)

        table = _StubTable(fields=[self.id_field, self.embedding_field],
                           entries=[self.entries[0]])
        table.options = CoreOptions(Options({"global-index.search-mode": "full"}))
        table.snapshot_manager = lambda: _Snapshots()
        self._scan_patch.stop()
        self._travel_patch.stop()
        _patch_snapshot(self, [self.entries[0]])
        self._travel_patch.stop()

        splits = (
            VectorSearchBuilderImpl(table)
            .with_vector_column("embedding")
            .with_query_vector([1.0, 0.0, 0.0, 0.0])
            .with_limit(3)
            .new_vector_search_scan()
            .scan()
            .splits()
        )

        self.assertEqual(2, len(splits))
        self.assertTrue(any(isinstance(s, IndexVectorSearchSplit)
                            for s in splits))
        raw = [s for s in splits if isinstance(s, RawVectorSearchSplit)]
        self.assertEqual(1, len(raw))
        self.assertEqual([Range(5, 9)], raw[0].row_ranges)

    def test_vector_mode_overrides_global_mode_for_unindexed_vector_rows(self):
        from pypaimon.execution.python.read.search.vector_search_split import RawVectorSearchSplit

        class _Snapshots:
            def get_latest_snapshot(self_inner):
                return types.SimpleNamespace(next_row_id=10)

        table = _StubTable(fields=[self.id_field, self.embedding_field],
                           entries=[self.entries[0]])
        table.options = CoreOptions(Options({
            "global-index.search-mode": "full",
            "vector-index.search-mode": "fast",
        }))
        table.snapshot_manager = lambda: _Snapshots()
        self._scan_patch.stop()
        self._travel_patch.stop()
        _patch_snapshot(self, [self.entries[0]])
        self._travel_patch.stop()

        splits = (
            VectorSearchBuilderImpl(table)
            .with_vector_column("embedding")
            .with_query_vector([1.0, 0.0, 0.0, 0.0])
            .with_limit(3)
            .new_vector_search_scan()
            .scan()
            .splits()
        )

        self.assertFalse(any(isinstance(split, RawVectorSearchSplit)
                             for split in splits))

    def test_query_search_modes_override_table_modes_without_mutating_options(self):
        from pypaimon.execution.python.read.search.vector_search_split import RawVectorSearchSplit

        for mode in ('full', 'detail'):
            for table_mode, scalar_mode, vector_mode, vector_end, expected in [
                ('fast', mode, 'fast', 9, [Range(5, 9)]),
                ('fast', 'fast', mode, 4, [Range(5, 9)]),
                (mode, 'fast', 'fast', 9, []),
            ]:
                with self.subTest(mode=mode, scalar=scalar_mode, vector=vector_mode, table=table_mode):
                    entries = [
                        _entry(None, field_id=1, index_type='lumina-vector-ann', file_name='vec.index',
                               row_range_start=0, row_range_end=vector_end),
                        _entry(None, field_id=0, index_type='btree', file_name='id.index',
                               row_range_start=0, row_range_end=4),
                    ]
                    table = _StubTable(fields=[self.id_field, self.embedding_field], entries=entries)
                    original_options = {'vector-index.search-mode': table_mode, 'scalar-index.search-mode': table_mode}
                    table.options = CoreOptions(Options(dict(original_options)))
                    table.data_ranges_for_data_evolution_global_index_coverage = (
                        lambda snapshot, partition: [Range(0, 9)])
                    _patch_snapshot(self, entries, types.SimpleNamespace(next_row_id=10))
                    predicate = Predicate(method='equal', index=0, field='id', literals=[7])
                    splits = (VectorSearchBuilderImpl(table).with_vector_column('embedding')
                              .with_filter(predicate).with_options({
                                  'scalar-index.search-mode': scalar_mode, 'vector-index.search-mode': vector_mode})
                              .new_vector_search_scan().scan().splits())
                    raw_ranges = [row_range for split in splits if isinstance(split, RawVectorSearchSplit)
                                  for row_range in split.row_ranges]
                    self.assertEqual(expected, raw_ranges)
                    self.assertEqual(original_options, table.options.to_map())

    def test_fast_vector_mode_limits_scalar_fallback_to_vector_coverage(self):
        from pypaimon.execution.python.read.search.vector_search_split import RawVectorSearchSplit

        entries = [
            _entry(None, field_id=1, index_type="lumina-vector-ann",
                   file_name="vec.index", row_range_start=0,
                   row_range_end=4),
            _entry(None, field_id=0, index_type="btree",
                   file_name="id.index", row_range_start=2,
                   row_range_end=4),
        ]
        table = _StubTable(fields=[self.id_field, self.embedding_field],
                           entries=entries)
        table.options = CoreOptions(Options({
            "vector-index.search-mode": "fast",
            "scalar-index.search-mode": "full",
        }))
        _patch_snapshot(self, entries, types.SimpleNamespace(next_row_id=10))
        filter_pred = Predicate(method="greaterOrEqual", index=0, field="id",
                                literals=[5])

        splits = (
            VectorSearchBuilderImpl(table)
            .with_vector_column("embedding")
            .with_query_vector([1.0, 0.0, 0.0, 0.0])
            .with_limit(3)
            .with_filter(filter_pred)
            .new_vector_search_scan()
            .scan()
            .splits()
        )

        raw = [split for split in splits
               if isinstance(split, RawVectorSearchSplit)]
        self.assertEqual(1, len(raw))
        self.assertEqual([Range(0, 1)], raw[0].row_ranges)

    def test_full_mode_scan_adds_raw_split_for_uncovered_scalar_filter(self):
        from pypaimon.execution.python.read.search.vector_search_split import RawVectorSearchSplit

        class _Snapshots:
            def get_latest_snapshot(self_inner):
                return types.SimpleNamespace(next_row_id=10)

        # Vector index covers all rows, but there is no scalar id index, so
        # full mode must produce a raw split for the scalar-filtered path.
        table = _StubTable(
            fields=[self.id_field, self.embedding_field],
            entries=[
                _entry(None, field_id=1,
                       index_type="lumina-vector-ann",
                       file_name="vec-all.index",
                       row_range_start=0,
                       row_range_end=9)
            ],
        )
        table.options = CoreOptions(Options({
            "scalar-index.search-mode": "full",
            "vector-index.search-mode": "fast",
        }))
        table.snapshot_manager = lambda: _Snapshots()
        self._scan_patch.stop()
        self._travel_patch.stop()
        _patch_snapshot(self, table._entries)
        self._travel_patch.stop()
        filter_pred = Predicate(method="greaterOrEqual", index=0, field="id",
                                literals=[5])

        splits = (
            VectorSearchBuilderImpl(table)
            .with_vector_column("embedding")
            .with_query_vector([1.0, 0.0, 0.0, 0.0])
            .with_limit(3)
            .with_filter(filter_pred)
            .new_vector_search_scan()
            .scan()
            .splits()
        )

        raw = [s for s in splits if isinstance(s, RawVectorSearchSplit)]
        self.assertEqual(1, len(raw))
        self.assertEqual([Range(0, 9)], raw[0].row_ranges)

    def test_raw_vector_pre_filter_uses_scalar_search_mode(self):
        from pypaimon.execution.python.read.search.vector_search_read import DataEvolutionVectorRead
        from pypaimon.execution.python.read.search.vector_search_split import RawVectorSearchSplit

        predicate = Predicate(method="equal", index=0, field="id", literals=[5])
        scalar_file = self.entries[2].index_file
        table = _StubTable(fields=[self.id_field, self.embedding_field], entries=[])
        table.options = CoreOptions(Options({
            "global-index.search-mode": "fast",
            "scalar-index.search-mode": "detail",
        }))
        scanner = mock.MagicMock()
        scanner.scan_with_coverage.return_value = GlobalIndexEvaluation(
            GlobalIndexResult.create_empty(), frozenset([0]))
        scanner.unindexed_ranges.return_value = []
        reader = DataEvolutionVectorRead(
            table,
            limit=3,
            vector_column=self.embedding_field,
            query_vector=[1.0, 0.0, 0.0, 0.0],
            filter_=predicate,
        )

        with mock.patch(
                "pypaimon.execution.python.globalindex.data_evolution_global_index_scanner."
                "DataEvolutionGlobalIndexScanner.create",
                return_value=scanner):
            result = reader._raw_pre_filter([
                RawVectorSearchSplit([Range(0, 9)], [scalar_file])])

        self.assertEqual([], result)
        scanner.unindexed_ranges.assert_called_once_with(
            predicate,
            search_mode=GlobalIndexSearchMode.DETAIL,
            contributing_field_ids=frozenset([0]),
        )

    def test_raw_pre_filter_query_mode_overrides_table_mode(self):
        from pypaimon.execution.python.read.search.vector_search_read import DataEvolutionVectorRead
        from pypaimon.execution.python.read.search.vector_search_split import RawVectorSearchSplit

        table = _StubTable(fields=[self.id_field, self.embedding_field], entries=[])
        table.options = CoreOptions(Options({'scalar-index.search-mode': 'fast'}))
        predicate = Predicate(method='equal', index=0, field='id', literals=[5])
        scanner = mock.MagicMock()
        scanner.scan_with_coverage.return_value = GlobalIndexEvaluation(
            GlobalIndexResult.create_empty(), frozenset([0]))
        scanner.unindexed_ranges.return_value = [Range(5, 9)]
        for mode in ('full', 'detail'):
            with self.subTest(mode=mode):
                scanner.reset_mock()
                reader = DataEvolutionVectorRead(table, limit=3, vector_column=self.embedding_field,
                                                 query_vector=[1, 0, 0, 0], filter_=predicate,
                                                 options={'scalar-index.search-mode': mode})
                with mock.patch('pypaimon.execution.python.globalindex.data_evolution_global_index_scanner.'
                                'DataEvolutionGlobalIndexScanner.create', return_value=scanner):
                    ranges = reader._raw_pre_filter([
                        RawVectorSearchSplit([Range(5, 9)], [self.entries[2].index_file])])
                self.assertEqual([Range(5, 9)], ranges)
                scanner.unindexed_ranges.assert_called_once_with(
                    predicate, search_mode=GlobalIndexSearchMode(mode), contributing_field_ids=frozenset([0]))
                self.assertEqual(GlobalIndexSearchMode.FAST, py_options.scalar_index_search_mode(table.options))

    def test_raw_vector_pre_filter_keeps_full_fallback_as_ranges(self):
        from pypaimon.execution.python.read.search.vector_search_read import DataEvolutionVectorRead
        from pypaimon.execution.python.read.search.vector_search_split import RawVectorSearchSplit

        predicate = Predicate(method="equal", index=0, field="id", literals=[5])
        scalar_file = self.entries[2].index_file
        table = _StubTable(fields=[self.id_field, self.embedding_field], entries=[])
        table.options = CoreOptions(Options({
            "scalar-index.search-mode": "full",
        }))
        scanner = mock.MagicMock()
        scanner.scan_with_coverage.return_value = GlobalIndexEvaluation(
            GlobalIndexResult.from_range(Range(5, 5)), frozenset([0]))
        scanner.unindexed_ranges.return_value = [Range(10, 10 ** 12)]
        scanner.unindexed_rows.side_effect = AssertionError(
            "FULL fallback must not enter a bitmap")
        reader = DataEvolutionVectorRead(
            table,
            limit=3,
            vector_column=self.embedding_field,
            query_vector=[1.0, 0.0, 0.0, 0.0],
            filter_=predicate,
        )

        with mock.patch(
                "pypaimon.execution.python.globalindex.data_evolution_global_index_scanner."
                "DataEvolutionGlobalIndexScanner.create",
                return_value=scanner):
            result = reader._raw_pre_filter([
                RawVectorSearchSplit([Range(0, 20)], [scalar_file])])

        self.assertEqual([Range(5, 5), Range(10, 20)], result)
        scanner.unindexed_ranges.assert_called_once_with(
            predicate,
            search_mode=GlobalIndexSearchMode.FULL,
            contributing_field_ids=frozenset([0]),
        )

    def test_raw_vector_read_passes_ranges_without_bitmap(self):
        from pypaimon.execution.python.read.search.vector_search_read import DataEvolutionVectorRead

        table = _StubTable(fields=[self.embedding_field], entries=[])
        calls = _install_raw_vector_read_builder(
            table,
            "embedding",
            {10: [1.0, 0.0, 0.0, 0.0]},
        )
        ranges = [Range(10, 10 ** 12)]
        reader = DataEvolutionVectorRead(
            table,
            limit=1,
            vector_column=self.embedding_field,
            query_vector=[1.0, 0.0, 0.0, 0.0],
        )

        with mock.patch.object(
                GlobalIndexResult,
                "from_ranges",
                side_effect=AssertionError("row ranges entered a bitmap")):
            result = reader._read_raw_search(ranges, None, reader._query_vector)

        self.assertEqual(ranges, calls["global_index_ranges"])
        self.assertEqual([10], result.results().to_list())

    def test_scan_threads_builder_options_to_raw_split_index_type(self):
        from pypaimon.execution.python.read.search.vector_search_split import RawVectorSearchSplit
        from pypaimon.table.source.batch_vector_search_builder import BatchVectorSearchBuilderImpl

        class _Snapshots:
            def get_latest_snapshot(self_inner):
                return types.SimpleNamespace(next_row_id=10)

        table = _StubTable(fields=[self.id_field, self.embedding_field],
                           entries=[])
        table.options = CoreOptions(Options({"vector-index.search-mode": "full"}))
        table.snapshot_manager = lambda: _Snapshots()
        self._scan_patch.stop()
        self._travel_patch.stop()
        _patch_snapshot(self, [])
        self._travel_patch.stop()

        for key, value in (
                ('global-index.ivf-flat.index-columns', 'embedding'),
                ('global-index.ivf-flat.index-column', 'embedding'),
                ('fields.embedding.pk-vector.index.type', 'ivf-flat')):
            for batch in (False, True):
                with self.subTest(key=key, batch=batch):
                    builder = (BatchVectorSearchBuilderImpl(table).with_query_vectors([[1.0, 0.0, 0.0, 0.0]])
                               if batch else VectorSearchBuilderImpl(table).with_query_vector([1.0, 0.0, 0.0, 0.0]))
                    splits = (builder.with_vector_column("embedding").with_limit(3).with_option(key, value)
                              .new_vector_search_scan().scan().splits())
                    raw = [s for s in splits if isinstance(s, RawVectorSearchSplit)]
                    self.assertEqual(1, len(raw))
                    self.assertEqual("ivf-flat", raw[0].index_type)

    def test_scan_excludes_composite_btree_when_filter_hits_extra_field(self):
        id_name_index = _entry(None, field_id=2, index_type="btree",
                               file_name="name-id.index",
                               row_range_start=0,
                               row_range_end=9)
        id_name_index.index_file.global_index_meta.extra_field_ids = [0]
        table = _StubTable(fields=[
            self.id_field,
            self.embedding_field,
            _field(2, "name", "STRING"),
        ], entries=[
            self.entries[0],
            id_name_index,
        ])
        self._scan_patch.stop()
        self._travel_patch.stop()
        _patch_snapshot(self, table._entries)
        filter_pred = Predicate(method="equal", index=0, field="id",
                                literals=[5])

        splits = (
            VectorSearchBuilderImpl(table)
            .with_vector_column("embedding")
            .with_query_vector([1.0, 0.0, 0.0, 0.0])
            .with_limit(3)
            .with_filter(filter_pred)
            .new_vector_search_scan()
            .scan()
            .splits()
        )

        self.assertEqual([], splits[0].scalar_index_files)


class VectorSearchMultiShardScalarTest(unittest.TestCase):
    """Scalar pre-filter across multiple btree shards of the same field.

    Exercises the real DataEvolutionGlobalIndexScanner reader-construction path (with
    OffsetGlobalIndexReader + UnionGlobalIndexReader wrapping) so that:
      - Local row ids from each shard are rebased to the global row-id space
        before being unioned.
      - An empty first shard does NOT short-circuit subsequent shards.
    """

    def tearDown(self):
        mock.patch.stopall()

    def test_hit_only_in_later_shard_returns_global_row_id(self):
        from pypaimon.globalindex.global_index_result import GlobalIndexResult
        from pypaimon.execution.python.globalindex.data_evolution_global_index_scanner import (
            DataEvolutionGlobalIndexScanner,
        )

        id_field = _field(0, "id")
        emb_field = _field(1, "embedding", "FLOAT")

        # Two btree shards: [0,4] and [5,9]. Predicate: id == 7, which only
        # exists in shard [5,9] at local row id 2 (= 7 - 5).
        shard_a = _entry(None, field_id=0, index_type="btree",
                         file_name="id-0.index",
                         row_range_start=0, row_range_end=4).index_file
        shard_b = _entry(None, field_id=0, index_type="btree",
                         file_name="id-1.index",
                         row_range_start=5, row_range_end=9).index_file
        table = _StubTable(fields=[id_field, emb_field], entries=[])

        # Stub BTreeIndexReader: shard_a returns empty, shard_b returns {2}
        # (local row id). After Offset wrapping the scanner should emit {7}.
        class _StubBTreeReader:
            def __init__(self_inner, key_serializer, file_io, index_path,
                         io_meta):
                self_inner._file = io_meta.file_name

            def visit_equal(self_inner, literal):
                bm = RoaringBitmap64()
                if self_inner._file == "id-1.index":
                    bm.add(2)  # local offset inside [5,9]
                return GlobalIndexResult.create(bm)

            def close(self_inner):
                pass

        import struct
        wide_meta = BTreeIndexMeta(
            first_key=struct.pack('<i', 0),
            last_key=struct.pack('<i', 9),
            has_nulls=False)

        with mock.patch(
                "pypaimon.execution.python.globalindex.btree.lazy_filtered_btree_reader."
                "BTreeIndexReader",
                _StubBTreeReader):
            with mock.patch(
                    "pypaimon.execution.python.globalindex.sorted_file_global_index_reader."
                    "SortedIndexFileMeta.deserialize",
                    return_value=wide_meta):
                scanner = DataEvolutionGlobalIndexScanner(
                    fields=table.fields,
                    file_io=table.file_io,
                    index_path="/unused",
                    index_files=[shard_a, shard_b],
                )
                try:
                    result = scanner.scan(
                        Predicate(method="equal", index=0, field="id",
                                  literals=[7]))
                finally:
                    scanner.close()

        self.assertIsNotNone(result)
        hits = sorted(list(result.results()))
        # Must be the GLOBAL row id (7 = 5 + 2), not the local (2).
        # Must not be empty despite shard_a being empty (no short-circuit).
        self.assertEqual([7], hits)

    def test_composite_btree_does_not_extend_primary_coverage(self):
        from pypaimon.globalindex.global_index_reader import GlobalIndexReader
        from pypaimon.execution.python.globalindex.data_evolution_global_index_scanner import (
            DataEvolutionGlobalIndexScanner,
        )

        fields = [_field(0, "a"), _field(1, "b"), _field(2, "c")]
        primary = _entry(None, field_id=2, index_type="btree",
                         file_name="c-primary.index",
                         row_range_start=0, row_range_end=4).index_file
        extra = _entry(None, field_id=0, index_type="btree",
                       file_name="a-c.index",
                       row_range_start=5, row_range_end=9).index_file
        extra.global_index_meta.extra_field_ids = [2]
        table = _StubTable(fields=fields, entries=[])
        table.options = CoreOptions(Options({
            "scalar-index.search-mode": "full",
        }))

        class _StubReader(GlobalIndexReader):
            def __init__(self_inner, file_name):
                self_inner._file_name = file_name

            def visit_equal(self_inner, field_ref, literal):
                bitmap = RoaringBitmap64()
                bitmap.add(1 if self_inner._file_name == "c-primary.index" else 2)
                return _completed_future(GlobalIndexResult.create(bitmap))

            def close(self_inner):
                pass

        def _stub_create_inner_readers(
                index_type, file_io, index_path, field, io_metas,
                executor=None, options=None, total_row_count=None):
            return [_StubReader(io_meta.file_name) for io_meta in io_metas]

        with mock.patch(
                "pypaimon.execution.python.globalindex.data_evolution_global_index_scanner."
                "_create_inner_readers",
                side_effect=_stub_create_inner_readers):
            scanner = DataEvolutionGlobalIndexScanner(
                fields=fields,
                file_io=object(),
                index_path="/unused",
                index_files=[primary, extra],
                options=table.options,
                table=table,
                snapshot=types.SimpleNamespace(next_row_id=10),
            )
            try:
                evaluation = scanner.scan_with_coverage(
                    Predicate(method="equal", index=2, field="c",
                              literals=[42]))
                fallback = scanner.unindexed_rows(
                    None,
                    search_mode=GlobalIndexSearchMode.FULL,
                    contributing_field_ids=(
                        evaluation.contributing_field_ids),
                )
            finally:
                scanner.close()

        self.assertEqual([Range(5, 9)], fallback.results().to_range_list())
        self.assertEqual([1], sorted(evaluation.result.results()))

    def test_unsupported_extra_field_index_does_not_poison_primary(self):
        from pypaimon.globalindex.global_index_reader import GlobalIndexReader
        from pypaimon.execution.python.globalindex.data_evolution_global_index_scanner import (
            DataEvolutionGlobalIndexScanner,
        )

        fields = [_field(0, "a"), _field(1, "b"), _field(2, "c")]
        primary = _entry(None, field_id=2, index_type="btree",
                         file_name="c-primary.index",
                         row_range_start=0, row_range_end=4).index_file
        unsupported = _entry(None, field_id=0, index_type="es-index",
                             file_name="a-c.index",
                             row_range_start=5, row_range_end=9).index_file
        unsupported.global_index_meta.extra_field_ids = [2]
        table = _StubTable(fields=fields, entries=[])
        table.options = CoreOptions(Options({
            "scalar-index.search-mode": "full",
        }))

        class _StubReader(GlobalIndexReader):
            def visit_equal(self_inner, field_ref, literal):
                bitmap = RoaringBitmap64()
                bitmap.add(1)
                return _completed_future(GlobalIndexResult.create(bitmap))

            def close(self_inner):
                pass

        observed_types = []

        def _stub_create_inner_readers(
                index_type, file_io, index_path, field, io_metas,
                executor=None, options=None, total_row_count=None):
            observed_types.append(index_type)
            return [_StubReader()]

        with mock.patch(
                "pypaimon.execution.python.globalindex.data_evolution_global_index_scanner."
                "_create_inner_readers",
                side_effect=_stub_create_inner_readers):
            scanner = DataEvolutionGlobalIndexScanner.create(
                table,
                index_files=[primary, unsupported],
                snapshot=types.SimpleNamespace(next_row_id=10),
            )
            try:
                evaluation = scanner.scan_with_coverage(
                    Predicate(method="equal", index=2, field="c",
                              literals=[42]))
                fallback = scanner.unindexed_ranges(
                    None,
                    search_mode=GlobalIndexSearchMode.FULL,
                    contributing_field_ids=(
                        evaluation.contributing_field_ids),
                )
            finally:
                scanner.close()

        self.assertEqual(["btree"], observed_types)
        self.assertEqual([1], sorted(evaluation.result.results()))
        self.assertEqual([Range(5, 9)], fallback)

    def test_scalar_reader_uses_only_the_primary_field(self):
        from pypaimon.globalindex.global_index_reader import GlobalIndexReader
        from pypaimon.execution.python.globalindex.data_evolution_global_index_scanner import (
            DataEvolutionGlobalIndexScanner,
        )

        a_field = _field(0, "a")
        b_field = _field(1, "b")
        c_field = _field(2, "c")

        short = _entry(None, field_id=0, index_type="bitmap",
                       file_name="a-c.index",
                       row_range_start=0, row_range_end=4).index_file
        short.global_index_meta.extra_field_ids = [2]
        long = _entry(None, field_id=2, index_type="bitmap",
                      file_name="c.index",
                      row_range_start=0, row_range_end=9).index_file

        class _StubReader(GlobalIndexReader):
            def __init__(self_inner, file_name):
                self_inner._file_name = file_name

            def visit_equal(self_inner, field_ref, literal):
                bm = RoaringBitmap64()
                if self_inner._file_name == "a-c.index":
                    for row_id in [1, 3, 4]:
                        bm.add(row_id)
                else:
                    for row_id in [1, 3, 7, 8]:
                        bm.add(row_id)
                return _completed_future(GlobalIndexResult.create(bm))

            def close(self_inner):
                pass

        def _stub_create_inner_readers(
                index_type, file_io, index_path, field, io_metas,
                executor=None, options=None, total_row_count=None):
            return [_StubReader(io_meta.file_name) for io_meta in io_metas]

        with mock.patch(
                "pypaimon.execution.python.globalindex.data_evolution_global_index_scanner._create_inner_readers",
                side_effect=_stub_create_inner_readers):
            scanner = DataEvolutionGlobalIndexScanner(
                fields=[a_field, b_field, c_field],
                file_io=object(),
                index_path="/unused",
                index_files=[short, long],
            )
            try:
                result = scanner.scan(
                    Predicate(method="equal", index=2, field="c",
                              literals=[42]))
            finally:
                scanner.close()

        self.assertIsNotNone(result)
        self.assertEqual([1, 3, 7, 8], sorted(list(result.results())))
        self.assertTrue(result.is_exact())

    def test_scalar_reader_unions_disjoint_primary_field_shards(self):
        from pypaimon.globalindex.global_index_reader import GlobalIndexReader
        from pypaimon.execution.python.globalindex.data_evolution_global_index_scanner import (
            DataEvolutionGlobalIndexScanner,
        )

        a_field = _field(0, "a")
        b_field = _field(1, "b")
        c_field = _field(2, "c")

        c_early = _entry(None, field_id=2, index_type="bitmap",
                         file_name="c-early.index",
                         row_range_start=2, row_range_end=3).index_file
        c_late = _entry(None, field_id=2, index_type="bitmap",
                        file_name="c-late.index",
                        row_range_start=7, row_range_end=9).index_file
        b_full = _entry(None, field_id=1, index_type="bitmap",
                        file_name="b-c-full.index",
                        row_range_start=0, row_range_end=9).index_file
        b_full.global_index_meta.extra_field_ids = [2]

        class _StubReader(GlobalIndexReader):
            def __init__(self_inner, file_name):
                self_inner._file_name = file_name

            def visit_equal(self_inner, field_ref, literal):
                bm = RoaringBitmap64()
                if self_inner._file_name == "c-early.index":
                    bm.add(0)  # global 2 after offset
                elif self_inner._file_name == "c-late.index":
                    for row_id in [0, 1]:  # global 7, 8 after offset
                        bm.add(row_id)
                else:
                    for row_id in [1, 2, 5, 7, 8]:
                        bm.add(row_id)
                return _completed_future(GlobalIndexResult.create(bm))

            def close(self_inner):
                pass

        def _stub_create_inner_readers(
                index_type, file_io, index_path, field, io_metas,
                executor=None, options=None, total_row_count=None):
            return [_StubReader(io_meta.file_name) for io_meta in io_metas]

        with mock.patch(
                "pypaimon.execution.python.globalindex.data_evolution_global_index_scanner._create_inner_readers",
                side_effect=_stub_create_inner_readers):
            scanner = DataEvolutionGlobalIndexScanner(
                fields=[a_field, b_field, c_field],
                file_io=object(),
                index_path="/unused",
                index_files=[c_early, c_late, b_full],
            )
            try:
                result = scanner.scan(
                    Predicate(method="equal", index=2, field="c",
                              literals=[42]))
            finally:
                scanner.close()

        self.assertIsNotNone(result)
        self.assertEqual([2, 7, 8], sorted(list(result.results())))
        self.assertTrue(result.is_exact())

    def test_scalar_shards_preserve_unknown_results(self):
        from pypaimon.globalindex.global_index_reader import GlobalIndexReader
        from pypaimon.execution.python.globalindex.data_evolution_global_index_scanner import (
            DataEvolutionGlobalIndexScanner,
        )

        a_field = _field(0, "a", "STRING")
        b_field = _field(1, "b", "STRING")
        c_field = _field(2, "c", "STRING")

        short = _entry(None, field_id=2, index_type="bitmap",
                       file_name="c-short.index",
                       row_range_start=0, row_range_end=4).index_file
        long = _entry(None, field_id=2, index_type="bitmap",
                      file_name="c-long.index",
                      row_range_start=5, row_range_end=9).index_file

        class _StubReader(GlobalIndexReader):
            def visit_contains(self_inner, field_ref, literal):
                return _completed_future(None)

            def close(self_inner):
                pass

        def _stub_create_inner_readers(
                index_type, file_io, index_path, field, io_metas,
                executor=None, options=None, total_row_count=None):
            return [_StubReader() for _ in io_metas]

        with mock.patch(
                "pypaimon.execution.python.globalindex.data_evolution_global_index_scanner._create_inner_readers",
                side_effect=_stub_create_inner_readers):
            scanner = DataEvolutionGlobalIndexScanner(
                fields=[a_field, b_field, c_field],
                file_io=object(),
                index_path="/unused",
                index_files=[short, long],
            )
            try:
                result = scanner.scan(
                    Predicate(method="contains", index=2, field="c",
                              literals=["x"]))
            finally:
                scanner.close()

        self.assertIsNone(result)

    def test_full_text_index_is_not_scalar_coverage(self):
        from pypaimon.globalindex.global_index_reader import GlobalIndexReader
        from pypaimon.execution.python.globalindex.data_evolution_global_index_scanner import (
            DataEvolutionGlobalIndexScanner,
        )

        field = _field(0, "name", "STRING")
        btree = _entry(None, field_id=0, index_type="btree",
                       file_name="name-btree.index",
                       row_range_start=0, row_range_end=4).index_file
        full_text = _entry(None, field_id=0, index_type="full-text",
                           file_name="name-ft.index",
                           row_range_start=5, row_range_end=9).index_file
        table = _StubTable(fields=[field], entries=[])
        table.options = CoreOptions(Options({
            "scalar-index.search-mode": "full",
        }))

        class _StubReader(GlobalIndexReader):
            def visit_equal(self_inner, field_ref, literal):
                bm = RoaringBitmap64()
                bm.add(1)
                return _completed_future(GlobalIndexResult.create(bm))

            def close(self_inner):
                pass

        observed_types = []

        def _stub_create_inner_readers(
                index_type, file_io, index_path, field, io_metas,
                executor=None, options=None, total_row_count=None):
            observed_types.append(index_type)
            return [_StubReader()]

        with mock.patch(
                "pypaimon.execution.python.globalindex.data_evolution_global_index_scanner."
                "_create_inner_readers",
                side_effect=_stub_create_inner_readers):
            scanner = DataEvolutionGlobalIndexScanner.create(
                table,
                index_files=[btree, full_text],
                snapshot=types.SimpleNamespace(next_row_id=10),
            )
            try:
                evaluation = scanner.scan_with_coverage(
                    Predicate(method="equal", index=0, field="name",
                              literals=["x"]))
                fallback = scanner.unindexed_ranges(
                    None,
                    search_mode=GlobalIndexSearchMode.FULL,
                    contributing_field_ids=(
                        evaluation.contributing_field_ids),
                )
            finally:
                scanner.close()

        self.assertEqual(["btree"], observed_types)
        self.assertEqual([1], sorted(evaluation.result.results()))
        self.assertEqual([Range(5, 9)], fallback)

    def test_like_predicate_is_dispatched_to_reader(self):
        """Evaluator must dispatch ``like`` to reader.visit_like — otherwise
        the pre-filter is silently skipped and vector search returns rows
        that violate the predicate."""
        from pypaimon.globalindex.global_index_result import GlobalIndexResult
        from pypaimon.execution.python.globalindex.data_evolution_global_index_scanner import (
            DataEvolutionGlobalIndexScanner,
        )

        name_field = _field(0, "name", "STRING")
        emb_field = _field(1, "embedding", "FLOAT")
        shard = _entry(None, field_id=0, index_type="btree",
                       file_name="name-0.index",
                       row_range_start=0, row_range_end=9).index_file
        table = _StubTable(fields=[name_field, emb_field], entries=[])

        observed_calls = []

        class _StubBTreeReader:
            def __init__(self_inner, key_serializer, file_io, index_path,
                         io_meta):
                pass

            def visit_like(self_inner, literal):
                observed_calls.append(("like", literal))
                bm = RoaringBitmap64()
                bm.add(3)  # local, will be offset-rebased to 3 (range starts at 0)
                return GlobalIndexResult.create(bm)

            def close(self_inner):
                pass

        with mock.patch(
                "pypaimon.execution.python.globalindex.btree.lazy_filtered_btree_reader.BTreeIndexReader",
                _StubBTreeReader):
            with mock.patch(
                    "pypaimon.execution.python.globalindex.sorted_file_global_index_reader."
                    "SortedIndexFileMeta.deserialize",
                    return_value=BTreeIndexMeta(first_key=b'', last_key=b'zzzz', has_nulls=False)):
                scanner = DataEvolutionGlobalIndexScanner(
                    fields=table.fields,
                    file_io=table.file_io,
                    index_path="/unused",
                    index_files=[shard],
                )
                try:
                    result = scanner.scan(
                        Predicate(method="like", index=0, field="name",
                                  literals=["a_c%"]))
                finally:
                    scanner.close()

        self.assertEqual([("like", "a_c%")], observed_calls)
        self.assertIsNotNone(result)
        self.assertEqual([3], sorted(list(result.results())))

    def test_scanner_reports_unindexed_rows_for_full_mode(self):
        from pypaimon.execution.python.globalindex.data_evolution_global_index_scanner import (
            DataEvolutionGlobalIndexScanner,
        )

        class _Snapshots:
            def get_latest_snapshot(self_inner):
                return types.SimpleNamespace(next_row_id=10)

        id_field = _field(0, "id")
        emb_field = _field(1, "embedding", "FLOAT")
        indexed = _entry(None, field_id=0, index_type="btree",
                         file_name="id-0.index",
                         row_range_start=0, row_range_end=4).index_file
        table = _StubTable(fields=[id_field, emb_field], entries=[])
        table.options = CoreOptions(Options({"scalar-index.search-mode": "full"}))
        table.snapshot_manager = lambda: _Snapshots()

        scanner = DataEvolutionGlobalIndexScanner.create(table, index_files=[indexed])
        try:
            result = scanner.unindexed_rows(
                Predicate(method="equal", index=0, field="id", literals=[7]))
        finally:
            scanner.close()

        self.assertEqual([Range(5, 9)], result.results().to_range_list())

    def test_scanner_create_does_not_match_extra_fields(self):
        from pypaimon.execution.python.globalindex.data_evolution_global_index_scanner import (
            DataEvolutionGlobalIndexScanner,
        )

        name_field = _field(0, "name", "STRING")
        id_field = _field(1, "id")
        emb_field = _field(2, "embedding", "FLOAT")
        multi = _entry(None, field_id=0, index_type="btree",
                       file_name="name-id.index",
                       row_range_start=0, row_range_end=9).index_file
        multi.global_index_meta.extra_field_ids = [1]
        table = _StubTable(
            fields=[name_field, id_field, emb_field],
            entries=[
                IndexManifestEntry(kind=0, partition=None,
                                   bucket=0, index_file=multi)
            ],
        )
        _patch_snapshot(self, table._entries)

        predicate = Predicate(method="equal", index=1, field="id", literals=[3])
        for index_type in ("btree", "bitmap"):
            with self.subTest(index_type=index_type):
                multi.index_type = index_type
                scanner = DataEvolutionGlobalIndexScanner.create(
                    table, predicate=predicate, allow_composite=True)
                if scanner is not None:
                    scanner.close()
                self.assertIsNone(scanner)


class VectorSearchPartitionedFilterTest(unittest.TestCase):
    """Partitioned-table paths: with_filter auto-split + partition-filter
    input validation."""

    def setUp(self):
        self.pt_field = _field(0, "pt")
        self.id_field = _field(1, "id")
        self.embedding_field = _field(2, "embedding", "FLOAT")

        partition_pt1 = GenericRow([1], [self.pt_field])
        partition_pt2 = GenericRow([2], [self.pt_field])
        self.entries = [
            _entry(partition_pt1, field_id=2,
                   index_type="lumina",
                   file_name="vec-pt1.index",
                   row_range_start=0, row_range_end=4),
            _entry(partition_pt2, field_id=2,
                   index_type="lumina",
                   file_name="vec-pt2.index",
                   row_range_start=5, row_range_end=9),
        ]
        self.table = _StubTable(
            fields=[self.pt_field, self.id_field, self.embedding_field],
            partition_fields=[self.pt_field],
            entries=self.entries)
        _patch_snapshot(self, self.entries)

    def tearDown(self):
        mock.patch.stopall()

    def test_with_filter_auto_splits_and_prunes_wrong_partition(self):
        """A normal full-row predicate ``pt == 2`` must (a) be auto-split
        into _partition_filter with indices re-based to the partition-only
        row, and (b) drop pt=1 entries during manifest pruning."""
        _patch_snapshot(
            self, self.entries, types.SimpleNamespace(next_row_id=10))
        pb = PredicateBuilder(self.table.fields)
        builder = (VectorSearchBuilderImpl(self.table)
                   .with_vector_column("embedding")
                   .with_query_vector([1.0, 0.0, 0.0, 0.0])
                   .with_limit(3)
                   .with_filter(pb.equal("pt", 2)))

        self.assertIsNone(builder._filter)
        # Partition filter's leaf index points into the partition-only row.
        self.assertEqual("pt", builder._partition_filter.field)
        self.assertEqual(0, builder._partition_filter.index)

        splits = builder.new_vector_search_scan().scan().splits()
        self.assertEqual(1, len(splits))
        self.assertEqual(["vec-pt2.index"],
                         [f.file_name for f in splits[0].vector_index_files])

    def test_partition_only_filter_is_not_scalar_prefilter(self):
        from pypaimon.globalindex.vector_search_result import (
            DictBasedScoredIndexResult,
        )
        from pypaimon.table.source.batch_vector_search_builder import (
            BatchVectorSearchBuilderImpl,
        )

        self.table.options = CoreOptions(Options({
            "scalar-index.search-mode": "fast",
        }))
        _patch_snapshot(
            self, self.entries, types.SimpleNamespace(next_row_id=10))
        searches = []

        def _fake_create(index_type, file_io, index_path,
                         index_io_meta_list, options=None, *, metric_only=False):
            class _FakeReader:
                def visit_vector_search(self_inner, search):
                    searches.append(search)
                    scores = {} if (search.include_row_ids is not None and
                                    search.include_row_ids.is_empty()) else {0: 1.0}
                    return _completed_future(
                        DictBasedScoredIndexResult(scores))

                def visit_batch_vector_search(self_inner, search):
                    searches.append(search)
                    scores = {} if (search.include_row_ids is not None and
                                    search.include_row_ids.is_empty()) else {0: 1.0}
                    return _completed_future([
                        DictBasedScoredIndexResult(scores)
                        for _ in range(search.vector_count)
                    ])

                def close(self_inner):
                    pass

            return _FakeReader()

        partition_filter = PredicateBuilder(self.table.fields).equal("pt", 2)
        with mock.patch(
                "pypaimon.execution.python.read.search.vector_search_read._create_vector_reader",
                side_effect=_fake_create):
            direct = (
                VectorSearchBuilderImpl(self.table)
                .with_vector_column("embedding")
                .with_query_vector([1.0, 0.0, 0.0, 0.0])
                .with_limit(3)
                .with_filter(partition_filter)
                .execute_local()
            )
            batch = (
                BatchVectorSearchBuilderImpl(self.table)
                .with_vector_column("embedding")
                .with_query_vectors([[1.0, 0.0, 0.0, 0.0]])
                .with_limit(3)
                .with_filter(partition_filter)
                .execute_batch_local()
            )

        self.assertEqual([5], list(direct.results()))
        self.assertEqual([[5]], [list(result.results()) for result in batch])
        self.assertTrue(all(search.include_row_ids is None for search in searches))

    def test_with_filter_keeps_only_data_conjuncts_as_scalar_filter(self):
        pb = PredicateBuilder(self.table.fields)
        builder = VectorSearchBuilderImpl(self.table).with_filter(
            PredicateBuilder.and_predicates([
                pb.equal("pt", 2),
                pb.greater_or_equal("id", 5),
            ]))

        self.assertEqual("pt", builder._partition_filter.field)
        self.assertEqual("id", builder._filter.field)

        cross_field_or = PredicateBuilder.or_predicates([
            pb.equal("pt", 2),
            pb.greater_or_equal("id", 5),
        ])
        builder = VectorSearchBuilderImpl(self.table).with_filter(cross_field_or)
        self.assertIsNone(builder._partition_filter)
        self.assertIs(cross_field_or, builder._filter)

    def test_partition_filters_accumulate_in_any_order(self):
        from pypaimon.table.source.batch_vector_search_builder import (
            BatchVectorSearchBuilderImpl,
        )

        _patch_snapshot(
            self, self.entries, types.SimpleNamespace(next_row_id=10))
        pb = PredicateBuilder(self.table.fields)
        auto_filter = pb.equal("pt", 2)
        explicit_filter = pb.equal("pt", 1)

        for builder_class in (
                VectorSearchBuilderImpl, BatchVectorSearchBuilderImpl):
            builders = [
                builder_class(self.table)
                .with_vector_column("embedding")
                .with_filter(auto_filter)
                .with_partition_filter(explicit_filter),
                builder_class(self.table)
                .with_vector_column("embedding")
                .with_partition_filter(explicit_filter)
                .with_filter(auto_filter),
            ]
            for builder in builders:
                self.assertEqual(
                    [], builder.new_vector_search_scan().scan().splits())

    def test_none_partition_filter_is_noop(self):
        from pypaimon.table.source.batch_vector_search_builder import (
            BatchVectorSearchBuilderImpl,
        )

        _patch_snapshot(
            self, self.entries, types.SimpleNamespace(next_row_id=10))
        partition_filter = PredicateBuilder(self.table.fields).equal("pt", 2)

        for builder_class in (
                VectorSearchBuilderImpl, BatchVectorSearchBuilderImpl):
            builders = [
                builder_class(self.table)
                .with_vector_column("embedding")
                .with_partition_filter(partition_filter)
                .with_partition_filter(None),
                builder_class(self.table)
                .with_vector_column("embedding")
                .with_partition_filter(None)
                .with_partition_filter(partition_filter),
            ]
            for builder in builders:
                splits = builder.new_vector_search_scan().scan().splits()
                self.assertEqual(1, len(splits))
                self.assertEqual(
                    ["vec-pt2.index"],
                    [f.file_name for f in splits[0].vector_index_files])

    def test_none_keeps_full_text_and_hybrid_partition_filters(self):
        from pypaimon.table.source.full_text_search_builder import FullTextSearchBuilderImpl
        from pypaimon.table.source.hybrid_search_builder import HybridSearchBuilderImpl

        predicate = PredicateBuilder(self.table.fields).equal("pt", 2)
        for builder_class in (FullTextSearchBuilderImpl, HybridSearchBuilderImpl):
            builder = builder_class(self.table).with_partition_filter(predicate)
            previous = builder._partition_filter
            self.assertIsNotNone(previous)
            self.assertIs(builder, builder.with_partition_filter(None))
            self.assertIs(previous, builder._partition_filter)

    def test_with_partition_filter_rejects_non_partition_field(self):
        """Non-partition conjuncts would be silently dropped by the splitter,
        producing wrong results; the API must refuse them up front."""
        pb = PredicateBuilder(self.table.fields)
        builder = VectorSearchBuilderImpl(self.table)
        with self.assertRaises(ValueError) as ctx:
            builder.with_partition_filter(
                PredicateBuilder.and_predicates(
                    [pb.equal("pt", 1), pb.equal("id", 5)]))
        self.assertIn("non-partition", str(ctx.exception))


class HybridSearchBuilderTest(unittest.TestCase):

    def tearDown(self):
        mock.patch.stopall()

    def test_hybrid_search_ranks_multiple_routes(self):
        from pypaimon.globalindex.vector_search_result import (
            DictBasedScoredIndexResult,
        )
        from pypaimon.table.source.hybrid_search_builder import (
            HybridSearchBuilderImpl,
        )

        id_field = _field(0, "id")
        title_embedding = _field(1, "title_embedding", "FLOAT")
        body_embedding = _field(2, "body_embedding", "FLOAT")
        content = _field(3, "content", "STRING")
        table = _StubTable(
            fields=[id_field, title_embedding, body_embedding, content],
            entries=[],
        )

        captured_builders = []

        class _FakeRouteBuilder:
            def __init__(self, result):
                self._result = result
                self.calls = []

            def with_vector_column(self, name):
                self.calls.append(("vector_column", name))
                return self

            def with_query_vector(self, vector):
                self.calls.append(("query_vector", vector))
                return self

            def with_query(self, field_name, query):
                self.calls.append(("query", field_name, query))
                return self

            def with_limit(self, limit):
                self.calls.append(("limit", limit))
                return self

            def with_options(self, options):
                self.calls.append(("options", options))
                return self

            def execute_local(self):
                return self._result

        vector_result = DictBasedScoredIndexResult({1: 0.9, 2: 0.8})
        text_result = DictBasedScoredIndexResult({2: 0.7, 3: 0.6})

        def new_vector_search_builder():
            builder = _FakeRouteBuilder(vector_result)
            captured_builders.append(builder)
            return builder

        def new_full_text_search_builder():
            builder = _FakeRouteBuilder(text_result)
            captured_builders.append(builder)
            return builder

        table.new_vector_search_builder = new_vector_search_builder
        table.new_full_text_search_builder = new_full_text_search_builder

        result = (
            HybridSearchBuilderImpl(table)
            .add_vector_route(
                "title_embedding", [1.0, 0.0], 10, weight=1.0,
                options={"ivf.nprobe": "32"})
            .add_full_text_route(
                "content",
                match_query("paimon search", "And"),
                10,
                weight=1.0)
            .with_limit(2)
            .with_rrf_ranker()
            .execute_local()
        )

        self.assertEqual(2, result.results().cardinality())
        self.assertIn(2, list(result.results()))
        self.assertGreater(result.score_getter()(2), result.score_getter()(1))
        self.assertIn(("options", {"ivf.nprobe": "32"}),
                      captured_builders[0].calls)
        self.assertEqual(("query", "content", match_query("paimon search", "And")),
                         captured_builders[1].calls[0])

    def test_hybrid_search_forwards_data_filter_to_full_text_route(self):
        from pypaimon.table.source.hybrid_search_builder import (
            HybridSearchBuilderImpl,
        )

        id_field = _field(0, "id")
        content = _field(1, "content", "STRING")
        table = _StubTable(fields=[id_field, content], entries=[])
        pb = PredicateBuilder(table.fields)

        builder = (
            HybridSearchBuilderImpl(table)
            .add_full_text_route(
                "content", match_query("paimon search"), 10)
            .with_filter(pb.equal("id", 1))
            .with_limit(5)
        )

        route = builder.route_builders()[0]
        self.assertEqual(pb.equal("id", 1), route.search_builder._filter)

    def test_hybrid_search_rejects_full_text_route_options(self):
        from pypaimon.table.source.hybrid_search_builder import (
            HybridSearchBuilderImpl,
        )

        id_field = _field(0, "id")
        content = _field(1, "content", "STRING")
        table = _StubTable(fields=[id_field, content], entries=[])

        with self.assertRaises(ValueError) as ctx:
            HybridSearchBuilderImpl(table).add_full_text_route(
                "content",
                match_query("paimon search"),
                10,
                options={"some.option": "x"})
        self.assertIn("Full-text hybrid route options are not supported yet",
                      str(ctx.exception))

    def test_hybrid_search_partition_filter_prunes_full_text_route(self):
        from pypaimon.table.source.hybrid_search_builder import (
            HybridSearchBuilderImpl,
        )

        pt_field = _field(0, "pt")
        content = _field(1, "content", "STRING")
        partition_pt1 = GenericRow([1], [pt_field])
        partition_pt2 = GenericRow([2], [pt_field])
        entries = [
            _entry(partition_pt1, field_id=1, index_type="full-text",
                   file_name="ft-pt1.index", row_range_start=0,
                   row_range_end=4),
            _entry(partition_pt2, field_id=1, index_type="full-text",
                   file_name="ft-pt2.index", row_range_start=5,
                   row_range_end=9),
        ]
        table = _StubTable(
            fields=[pt_field, content],
            entries=entries,
            partition_fields=[pt_field],
        )
        _patch_snapshot(self, entries)

        pb = PredicateBuilder(table.fields)
        route_builders = (
            HybridSearchBuilderImpl(table)
            .add_full_text_route(
                "content", match_query("paimon search"), 10)
            .with_filter(pb.equal("pt", 2))
            .with_limit(5)
            .route_builders()
        )
        splits = (
            route_builders[0]
            .search_builder
            .new_full_text_scan()
            .scan()
            .splits()
        )

        self.assertEqual(1, len(splits))
        self.assertEqual(
            ["ft-pt2.index"],
            [f.file_name for f in splits[0].full_text_index_files],
        )


class VectorSearchManySplitsTest(unittest.TestCase):

    def test_vector_search_with_many_splits(self):
        from pypaimon.globalindex.vector_search_result import (
            DictBasedScoredIndexResult,
        )
        from pypaimon.execution.python.read.search.vector_search_read import DataEvolutionVectorRead
        from pypaimon.execution.python.read.search.vector_search_split import VectorSearchSplit

        num_splits = 1200
        embedding_field = _field(1, "embedding", "FLOAT")
        entries = [
            _entry(None, field_id=1, index_type="lumina-vector-ann",
                   file_name="vec-%d.index" % i,
                   row_range_start=i, row_range_end=i)
            for i in range(num_splits)
        ]
        table = _StubTable(fields=[embedding_field], entries=entries)
        _patch_snapshot(self, entries)

        def _fake_create(index_type, file_io, index_path,
                         index_io_meta_list, options=None, *, metric_only=False):
            row_id = index_io_meta_list[0].file_name
            row_id = int(row_id.split("-")[1].split(".")[0])

            class _FakeReader:
                def visit_vector_search(self_inner, vs):
                    return _completed_future(
                        DictBasedScoredIndexResult({row_id: float(row_id)}))

                def close(self_inner):
                    pass

                def __enter__(self_inner):
                    return self_inner

                def __exit__(self_inner, *a):
                    return False
            return _FakeReader()

        splits = [
            VectorSearchSplit(
                row_range_start=i, row_range_end=i,
                vector_index_files=[entries[i].index_file])
            for i in range(num_splits)
        ]

        with mock.patch(
                "pypaimon.execution.python.read.search.vector_search_read._create_vector_reader",
                side_effect=_fake_create):
            reader = DataEvolutionVectorRead(
                table, limit=10, vector_column=embedding_field,
                query_vector=[1.0], filter_=None)
            result = reader.read(splits)

        self.assertLessEqual(result.results().cardinality(), 10)
        self.assertEqual(result.results().cardinality(), 10)
        scores = sorted(result.score_getter()(rid) for rid in result.results())
        self.assertEqual(scores, [float(i) for i in range(1190, 1200)])

    def test_read_merges_raw_search_results(self):
        from pypaimon.globalindex.vector_search_result import (
            DictBasedScoredIndexResult,
        )
        from pypaimon.execution.python.read.search.vector_search_read import DataEvolutionVectorRead
        from pypaimon.execution.python.read.search.vector_search_split import (
            IndexVectorSearchSplit,
            RawVectorSearchSplit,
        )

        embedding_field = _field(1, "embedding", "FLOAT")
        entry = _entry(None, field_id=1, index_type="lumina-vector-ann",
                       file_name="vec.index",
                       row_range_start=0, row_range_end=4)
        table = _StubTable(fields=[embedding_field], entries=[entry])

        def _fake_create(index_type, file_io, index_path,
                         index_io_meta_list, options=None, *, metric_only=False):
            class _FakeReader:
                def visit_vector_search(self_inner, vs):
                    return _completed_future(
                        DictBasedScoredIndexResult({0: float("nan"), 1: float("-inf")}))

                def close(self_inner):
                    pass

            return _FakeReader()

        split = IndexVectorSearchSplit(
            row_range_start=0,
            row_range_end=4,
            vector_index_files=[entry.index_file],
        )
        raw = RawVectorSearchSplit([Range(5, 9)], [], "lumina-vector-ann")

        with mock.patch(
                "pypaimon.execution.python.read.search.vector_search_read._create_vector_reader",
                side_effect=_fake_create):
            reader = DataEvolutionVectorRead(
                table, limit=2, vector_column=embedding_field,
                query_vector=[1.0], filter_=None)
            with mock.patch.object(
                    reader,
                    "_read_raw_search",
                    return_value=DictBasedScoredIndexResult({8: 0.9})) as raw_read:
                result = reader.read([split, raw])

        raw_read.assert_called_once()
        self.assertEqual([1, 8], sorted(list(result.results())))
        self.assertEqual(float("-inf"), result.score_getter()(1))

    def test_batch_merges_raw_search_results(self):
        from pypaimon.globalindex.global_index_reader import GlobalIndexReader
        from pypaimon.globalindex.vector_search_result import (
            DictBasedScoredIndexResult,
        )
        from pypaimon.execution.python.read.search.vector_search_read import BatchVectorSearchReadImpl
        from pypaimon.execution.python.read.search.vector_search_split import (
            IndexVectorSearchSplit,
            RawVectorSearchSplit,
        )

        embedding_field = _field(1, "embedding", "FLOAT")
        entry = _entry(None, field_id=1, index_type="lumina-vector-ann",
                       file_name="vec.index",
                       row_range_start=0, row_range_end=4)
        table = _StubTable(fields=[embedding_field], entries=[entry])

        def _fake_create(index_type, file_io, index_path,
                         index_io_meta_list, options=None, *, metric_only=False):
            class _FakeReader(GlobalIndexReader):
                def visit_vector_search(self_inner, vs):
                    row_id = int(vs.vector[0])
                    return _completed_future(
                        DictBasedScoredIndexResult({row_id: 0.5}))

                def close(self_inner):
                    pass
            return _FakeReader()

        split = IndexVectorSearchSplit(
            row_range_start=0,
            row_range_end=4,
            vector_index_files=[entry.index_file],
        )
        raw = RawVectorSearchSplit([Range(5, 9)], [], "lumina-vector-ann")

        with mock.patch(
                "pypaimon.execution.python.read.search.vector_search_read._create_vector_reader",
                side_effect=_fake_create):
            reader = BatchVectorSearchReadImpl(
                table, limit=5, vector_column=embedding_field,
                query_vectors=[[1.0], [2.0]], filter_=None)
            raw_calls = _install_raw_vector_read_builder(
                table, "embedding", {8: [1.5]})
            results = reader.read_batch([split, raw])

        # The raw fallback must be merged into EACH query, not dropped.
        self.assertEqual(1, raw_calls["raw_read_count"])
        self.assertEqual([1, 8], sorted(list(results[0].results())))
        self.assertEqual([2, 8], sorted(list(results[1].results())))

    def test_read_routes_index_ranges_to_raw_when_scalar_index_missing(self):
        from pypaimon.execution.python.read.search.vector_search_read import DataEvolutionVectorRead
        from pypaimon.execution.python.read.search.vector_search_split import IndexVectorSearchSplit

        id_field = _field(0, "id")
        embedding_field = _field(1, "embedding", "FLOAT")
        entry = _entry(None, field_id=1, index_type="lumina-vector-ann",
                       file_name="vec.index",
                       row_range_start=0, row_range_end=4)
        table = _StubTable(fields=[id_field, embedding_field], entries=[entry])
        filter_pred = Predicate(method="equal", index=0, field="id",
                                literals=[3])
        split = IndexVectorSearchSplit(
            row_range_start=0,
            row_range_end=4,
            vector_index_files=[entry.index_file],
            scalar_index_files=[],
        )

        reader = DataEvolutionVectorRead(
            table, limit=2, vector_column=embedding_field,
            query_vector=[1.0], filter_=filter_pred)

        with mock.patch('pypaimon.execution.python.globalindex.lumina.lumina_vector_global_index_reader.'
                        'LuminaVectorGlobalIndexReader', autospec=True) as create:
            indexed, raw = reader._prepare_search_splits([split], None)
        self.assertEqual([], indexed)
        self.assertEqual(1, len(raw))
        self.assertEqual([Range(0, 4)], raw[0].row_ranges)
        self.assertEqual('lumina-vector-ann', raw[0].index_type)
        create.return_value.close.assert_called_once_with()

    def test_raw_search_uses_partition_filter_and_index_type_metric(self):
        import pyarrow as pa

        from pypaimon.execution.python.read.search.vector_search_read import DataEvolutionVectorRead

        id_field = _field(0, "id")
        embedding_field = _field(1, "embedding", "FLOAT")
        table = _StubTable(fields=[id_field, embedding_field], entries=[])
        partition_filter = Predicate(method="equal", index=0, field="pt",
                                     literals=[1])
        filter_pred = Predicate(method="greaterOrEqual", index=0, field="id",
                                literals=[0])
        calls = {}

        class _Plan:
            def splits(self_inner):
                return ["split"]

        class _Scan:
            def with_row_ranges(self_inner, ranges):
                calls["global_index_ranges"] = list(ranges)
                return self_inner

            def plan(self_inner):
                return _Plan()

        class _Read:
            def to_arrow(self_inner, splits):
                calls["splits"] = list(splits)
                return pa.table({
                    "id": pa.array([5, 6], type=pa.int32()),
                    "embedding": pa.array([[1.0], [0.0]]),
                    "_ROW_ID": pa.array([5, 6], type=pa.int64()),
                })

            table = types.SimpleNamespace(options=Options({"read.parallelism": "1"}))

            def _to_managed_arrow_batch_reader(
                    self, splits: List[Split]
            ) -> pa.RecordBatchReader:
                table = self.to_arrow(splits)
                return table.to_reader()

        class _Builder:
            def with_partition_filter(self_inner, predicate):
                calls["partition_filter"] = predicate
                return self_inner

            def with_filter(self_inner, predicate):
                calls["filter"] = predicate
                return self_inner

            def with_projection(self_inner, projection):
                calls["projection"] = list(projection)
                return self_inner

            def new_scan(self_inner):
                return _Scan()

            def new_read(self_inner):
                return _Read()

        table.new_read_builder = lambda: _Builder()
        reader = DataEvolutionVectorRead(
            table,
            limit=1,
            vector_column=embedding_field,
            query_vector=[1.0],
            filter_=filter_pred,
            partition_filter=partition_filter,
            options={"ivf-flat.metric": "inner_product"},
        )

        result = reader._read_raw_search(
            [Range(5, 6)], None, [1.0], "ivf-flat")

        self.assertIs(partition_filter, calls["partition_filter"])
        self.assertIs(filter_pred, calls["filter"])
        self.assertEqual([Range(5, 6)], calls["global_index_ranges"])
        self.assertEqual(["embedding", "id", "_ROW_ID"], calls["projection"])
        self.assertEqual(["split"], calls["splits"])
        self.assertEqual([5], sorted(list(result.results())))

    def test_read_plan_pins_raw_search_to_planned_snapshot(self):
        from pypaimon.execution.python.read.search.vector_search_read import DataEvolutionVectorRead
        from pypaimon.execution.python.read.search.search_types import VectorSearchScanPlan
        from pypaimon.execution.python.read.search.vector_search_split import RawVectorSearchSplit

        snapshot = types.SimpleNamespace(id=7)
        embedding_field = _field(1, "embedding", "FLOAT")
        table = _StubTable(fields=[embedding_field], entries=[])
        read_table = _StubTable(fields=[embedding_field], entries=[])
        _install_raw_vector_read_builder(
            read_table, "embedding", {0: [1.0]})
        table.copy_without_time_travel = mock.Mock(return_value=read_table)
        plan = VectorSearchScanPlan(
            [RawVectorSearchSplit([Range(0, 0)], [], "ivf-flat")],
            snapshot,
        )

        result = DataEvolutionVectorRead(
            table,
            limit=1,
            vector_column=embedding_field,
            query_vector=[1.0],
        ).read_plan(plan)

        table.copy_without_time_travel.assert_called_once_with({
            CoreOptions.SCAN_MODE.key(): "from-snapshot",
            CoreOptions.SCAN_SNAPSHOT_ID.key(): "7",
        })
        self.assertEqual([0], sorted(list(result.results())))

    def test_read_does_not_reuse_snapshot_from_previous_plan(self):
        from pypaimon.execution.python.read.search.vector_search_read import DataEvolutionVectorRead
        from pypaimon.execution.python.read.search.search_types import VectorSearchScanPlan
        from pypaimon.execution.python.read.search.vector_search_split import RawVectorSearchSplit

        snapshot = types.SimpleNamespace(id=7)
        embedding_field = _field(1, "embedding", "FLOAT")
        table = _StubTable(fields=[embedding_field], entries=[])
        planned_table = _StubTable(fields=[embedding_field], entries=[])
        _install_raw_vector_read_builder(table, "embedding", {1: [1.0]})
        _install_raw_vector_read_builder(planned_table, "embedding", {0: [1.0]})
        table.copy_without_time_travel = mock.Mock(side_effect=lambda options: (
            planned_table if CoreOptions.SCAN_SNAPSHOT_ID.key() in options
            else _StubTable.copy_without_time_travel(table, options)))
        split = RawVectorSearchSplit([Range(0, 1)], [], "ivf-flat")
        reader = DataEvolutionVectorRead(
            table,
            limit=1,
            vector_column=embedding_field,
            query_vector=[1.0],
        )

        reader.read_plan(VectorSearchScanPlan([split], snapshot))
        table.copy_without_time_travel.reset_mock()
        result = reader.read([split])

        table.copy_without_time_travel.assert_not_called()
        self.assertEqual([1], sorted(list(result.results())))

    def test_read_batch_does_not_reuse_snapshot_from_previous_plan(self):
        from pypaimon.execution.python.read.search.vector_search_read import BatchVectorSearchReadImpl
        from pypaimon.execution.python.read.search.search_types import VectorSearchScanPlan
        from pypaimon.execution.python.read.search.vector_search_split import RawVectorSearchSplit

        snapshot = types.SimpleNamespace(id=7)
        embedding_field = _field(1, "embedding", "FLOAT")
        table = _StubTable(fields=[embedding_field], entries=[])
        planned_table = _StubTable(fields=[embedding_field], entries=[])
        _install_raw_vector_read_builder(table, "embedding", {1: [1.0]})
        _install_raw_vector_read_builder(planned_table, "embedding", {0: [1.0]})
        table.copy_without_time_travel = mock.Mock(side_effect=lambda options: (
            planned_table if CoreOptions.SCAN_SNAPSHOT_ID.key() in options
            else _StubTable.copy_without_time_travel(table, options)))
        split = RawVectorSearchSplit([Range(0, 1)], [], "ivf-flat")
        reader = BatchVectorSearchReadImpl(
            table,
            limit=1,
            vector_column=embedding_field,
            query_vectors=[[1.0]],
        )

        reader.read_batch_plan(VectorSearchScanPlan([split], snapshot))
        table.copy_without_time_travel.reset_mock()
        results = reader.read_batch([split])

        table.copy_without_time_travel.assert_not_called()
        self.assertEqual([1], sorted(list(results[0].results())))

    def test_read_plan_clears_conflicting_time_travel_options(self):
        from pypaimon.execution.python.read.search.vector_search_read import DataEvolutionVectorRead
        from pypaimon.execution.python.read.search.search_types import VectorSearchScanPlan
        from pypaimon.execution.python.read.search.vector_search_split import RawVectorSearchSplit

        snapshot = types.SimpleNamespace(id=7)
        embedding_field = _field(1, "embedding", "FLOAT")
        table = _StubTable(fields=[embedding_field], entries=[])
        table.table_schema.options = {
            CoreOptions.SCAN_TAG_NAME.key(): "tag-1",
            py_options.SCAN_TIMESTAMP.key(): "2026-08-03 12:00:00",
        }
        read_table = _StubTable(fields=[embedding_field], entries=[])
        _install_raw_vector_read_builder(
            read_table, "embedding", {0: [1.0]})
        table.copy_without_time_travel = mock.Mock(return_value=read_table)

        DataEvolutionVectorRead(
            table,
            limit=1,
            vector_column=embedding_field,
            query_vector=[1.0],
        ).read_plan(VectorSearchScanPlan(
            [RawVectorSearchSplit([Range(0, 0)], [], "ivf-flat")],
            snapshot,
        ))

        table.copy_without_time_travel.assert_called_once_with({
            CoreOptions.SCAN_MODE.key(): "from-snapshot",
            CoreOptions.SCAN_SNAPSHOT_ID.key(): "7",
            CoreOptions.SCAN_TAG_NAME.key(): None,
            py_options.SCAN_TIMESTAMP.key(): None,
        })
        self.assertIs(read_table._read_snapshot, snapshot)

    def tearDown(self):
        mock.patch.stopall()


class FullTextSearchManySplitsTest(unittest.TestCase):

    def test_full_text_read_threads_external_path_to_reader(self):
        from pypaimon.execution.python.read.search.full_text_read import DataEvolutionFullTextRead
        from pypaimon.execution.python.read.search.full_text_search_split import (
            IndexFullTextSearchSplit,
        )

        text_field = _field(1, "content", "STRING")
        entry = _entry(None, field_id=1, index_type="full-text",
                       file_name="ft.index",
                       row_range_start=0, row_range_end=9,
                       external_path="oss://bucket/ft.index")
        table = _StubTable(fields=[text_field], entries=[entry])
        captured_io_metas = []

        def _fake_create(index_type, file_io, index_path,
                         index_io_meta_list, max_candidates=None):
            captured_io_metas.append(list(index_io_meta_list))

            class _FakeReader:
                def visit_full_text_search(self_inner, fts):
                    return _completed_future(None)

                def close(self_inner):
                    pass
            return _FakeReader()

        split = IndexFullTextSearchSplit(
            column_name="content",
            row_range_start=0, row_range_end=9,
            full_text_index_files=[entry.index_file])

        with mock.patch(
                "pypaimon.execution.python.read.search.full_text_read._create_full_text_reader",
                side_effect=_fake_create):
            reader = DataEvolutionFullTextRead(
                table, limit=10, text_column=text_field,
                query=match_query("test"))
            reader.read([split])

        self.assertEqual(1, len(captured_io_metas))
        self.assertEqual("oss://bucket/ft.index",
                         captured_io_metas[0][0].external_path)

    def test_full_text_read_filters_deleted_rows(self):
        from pypaimon.globalindex.vector_search_result import (
            DictBasedScoredIndexResult,
        )
        from pypaimon.execution.python.read.search.full_text_read import DataEvolutionFullTextRead
        from pypaimon.execution.python.read.search.full_text_search_split import (
            IndexFullTextSearchSplit,
        )

        text_field = _field(1, "content", "STRING")
        entry = _entry(None, field_id=1, index_type="full-text",
                       file_name="ft.index", row_range_start=10,
                       row_range_end=14)
        table = _StubTable(fields=[text_field], entries=[entry])
        split = IndexFullTextSearchSplit(
            column_name="content",
            row_range_start=10,
            row_range_end=14,
            full_text_index_files=[entry.index_file],
        )
        live_rows = _bitmap(10, 12, 13, 14)
        partition_filter = object()
        captured = []

        def _fake_create(index_type, file_io, index_path, index_io_meta_list, max_candidates=None):
            class _FakeReader:
                def visit_full_text_search(self_inner, fts):
                    captured.append(fts.include_row_ids)
                    return _completed_future(
                        DictBasedScoredIndexResult({
                            row_id: float(row_id)
                            for row_id in fts.include_row_ids
                        }))

                def close(self_inner):
                    pass

            return _FakeReader()

        with mock.patch(
                "pypaimon.execution.python.read.search.full_text_read."
                "global_index_live_row_filter.live_rows",
                return_value=live_rows) as live_rows_fn, \
             mock.patch(
                "pypaimon.execution.python.read.search.full_text_read._create_full_text_reader",
                side_effect=_fake_create):
            result = DataEvolutionFullTextRead(
                table,
                limit=10,
                text_column=text_field,
                query=match_query("test"),
                partition_filter=partition_filter,
            ).read([split])

        live_rows_fn.assert_called_once_with(table, partition_filter)
        self.assertEqual([[0, 2, 3, 4]], [b.to_list() for b in captured])
        self.assertEqual([10, 12, 13, 14], sorted(list(result.results())))

    def test_full_text_read_searches_raw_splits(self):
        from pypaimon.globalindex.vector_search_result import (
            DictBasedScoredIndexResult,
        )
        from pypaimon.execution.python.read.search.full_text_read import DataEvolutionFullTextRead
        from pypaimon.execution.python.read.search.full_text_search_split import (
            IndexFullTextSearchSplit,
            RawFullTextSearchSplit,
        )

        text_field = _field(1, "content", "STRING")
        entry = _entry(None, field_id=1, index_type="full-text",
                       file_name="ft.index", row_range_start=0,
                       row_range_end=4)
        table = _StubTable(fields=[text_field], entries=[entry])
        calls = _install_raw_full_text_read_builder(
            table,
            "content",
            {
                5: "raw paimon",
                6: None,
                8: "raw full-text",
            },
        )
        index_split = IndexFullTextSearchSplit(
            column_name="content",
            row_range_start=0,
            row_range_end=4,
            full_text_index_files=[entry.index_file],
        )
        raw_split = RawFullTextSearchSplit([Range(5, 9)])

        def _fake_create(index_type, file_io, index_path, index_io_meta_list, max_candidates=None):
            class _FakeReader:
                def visit_full_text_search(self_inner, fts):
                    return _completed_future(DictBasedScoredIndexResult({2: 1.0}))

                def close(self_inner):
                    pass
            return _FakeReader()

        with mock.patch(
                "pypaimon.execution.python.read.search.full_text_read._create_full_text_reader",
                side_effect=_fake_create), \
             mock.patch(
                "pypaimon.execution.python.read.search.full_text_read."
                "DataEvolutionFullTextRead._build_raw_index",
                return_value=b"raw-index") as build_raw_index, \
             mock.patch(
                "pypaimon.execution.python.read.search.full_text_read._search_raw_full_text",
                return_value=DictBasedScoredIndexResult({8: 9.0})) as search_raw:
            result = DataEvolutionFullTextRead(
                table,
                limit=10,
                text_column=text_field,
                query=match_query("paimon"),
            ).read([index_split, raw_split])

        self.assertEqual([Range(5, 9)], calls["global_index_ranges"])
        self.assertEqual(["content", "_ROW_ID"], calls["projection"])
        self.assertEqual([5, 6, 8], calls["candidate_ids"])
        self.assertEqual(([5, 6, 8], ["raw paimon", None, "raw full-text"], 5),
                         build_raw_index.call_args.args)
        search_raw.assert_called_once_with(
            b"raw-index", 5, match_query("paimon"), 5, max_candidates=3)
        self.assertEqual([2, 8], sorted(list(result.results())))
        self.assertEqual(1.0, result.score_getter()(2))
        self.assertEqual(9.0, result.score_getter()(8))

    def test_full_text_search_with_many_splits(self):
        from pypaimon.globalindex.vector_search_result import (
            DictBasedScoredIndexResult,
        )
        from pypaimon.execution.python.read.search.full_text_read import DataEvolutionFullTextRead
        from pypaimon.execution.python.read.search.full_text_search_split import (
            IndexFullTextSearchSplit,
        )

        num_splits = 1200
        text_field = _field(1, "content", "STRING")
        entries = [
            _entry(None, field_id=1, index_type="full-text",
                   file_name="ft-%d.index" % i,
                   row_range_start=i, row_range_end=i)
            for i in range(num_splits)
        ]
        table = _StubTable(fields=[text_field], entries=entries)
        _patch_snapshot(self, entries)

        def _fake_create(index_type, file_io, index_path,
                         index_io_meta_list, max_candidates=None):
            row_id = index_io_meta_list[0].file_name
            row_id = int(row_id.split("-")[1].split(".")[0])

            class _FakeReader:
                def visit_full_text_search(self_inner, fts):
                    return _completed_future(
                        DictBasedScoredIndexResult({row_id: float(row_id)}))

                def close(self_inner):
                    pass
            return _FakeReader()

        splits = [
            IndexFullTextSearchSplit(
                column_name="content",
                row_range_start=i, row_range_end=i,
                full_text_index_files=[entries[i].index_file])
            for i in range(num_splits)
        ]

        with mock.patch(
                "pypaimon.execution.python.read.search.full_text_read._create_full_text_reader",
                side_effect=_fake_create):
            reader = DataEvolutionFullTextRead(
                table, limit=10, text_column=text_field,
                query=match_query("test"))
            result = reader.read(splits)

        self.assertLessEqual(result.results().cardinality(), 10)
        self.assertEqual(result.results().cardinality(), 10)
        scores = sorted(result.score_getter()(rid) for rid in result.results())
        self.assertEqual(scores, [float(i) for i in range(1190, 1200)])

    def tearDown(self):
        mock.patch.stopall()


class BatchVectorSearchTest(unittest.TestCase):
    """Batch vector search returns one result per query vector, in input order."""

    def test_batch_returns_per_query_results_in_order(self):
        from pypaimon.globalindex.global_index_reader import GlobalIndexReader
        from pypaimon.globalindex.vector_search_result import (
            DictBasedScoredIndexResult,
        )
        from pypaimon.table.source.batch_vector_search_builder import (
            BatchVectorSearchBuilderImpl,
        )

        embedding_field = _field(1, "embedding", "FLOAT")
        entry = _entry(None, field_id=1, index_type="lumina-vector-ann",
                       file_name="vec.index",
                       row_range_start=0, row_range_end=99)
        table = _StubTable(fields=[embedding_field], entries=[entry])
        _patch_snapshot(self, [entry])

        # A reader implementing only single search exercises the default batch
        # fan-out; it routes each query vector to a row id derived from the
        # vector itself, so result i must reflect query_vectors[i].
        def _fake_create(index_type, file_io, index_path,
                         index_io_meta_list, options=None, *, metric_only=False):
            class _FakeReader(GlobalIndexReader):
                def visit_vector_search(self_inner, vs):
                    row_id = int(vs.vector[0])
                    return _completed_future(
                        DictBasedScoredIndexResult({row_id: 1.0}))

                def close(self_inner):
                    pass
            return _FakeReader()

        query_vectors = [[10.0], [20.0], [30.0]]
        with mock.patch(
                "pypaimon.execution.python.read.search.vector_search_read._create_vector_reader",
                side_effect=_fake_create):
            results = (
                BatchVectorSearchBuilderImpl(table)
                .with_vector_column("embedding")
                .with_query_vectors(query_vectors)
                .with_limit(5)
                .execute_batch_local()
            )

        self.assertEqual(len(results), len(query_vectors))
        for i, query_vector in enumerate(query_vectors):
            expected_row = int(query_vector[0])
            self.assertTrue(results[i].results().contains(expected_row))
            self.assertEqual(results[i].results().cardinality(), 1)
        # Different query vectors yield different results.
        self.assertNotEqual(
            list(results[0].results()), list(results[1].results()))

    def test_batch_uses_reader_native_batch_when_available(self):
        from pypaimon.globalindex.global_index_reader import GlobalIndexReader
        from pypaimon.globalindex.vector_search_result import (
            DictBasedScoredIndexResult,
        )
        from pypaimon.table.source.batch_vector_search_builder import (
            BatchVectorSearchBuilderImpl,
        )

        embedding_field = _field(1, "embedding", "FLOAT")
        entry = _entry(None, field_id=1, index_type="lumina-vector-ann",
                       file_name="vec.index",
                       row_range_start=0, row_range_end=99)
        table = _StubTable(fields=[embedding_field], entries=[entry])
        _patch_snapshot(self, [entry])

        calls = {"single": 0, "batch": 0}

        # A reader that implements native batch must be driven through one
        # batch call per split, not per-vector single calls.
        def _fake_create(index_type, file_io, index_path,
                         index_io_meta_list, options=None, *, metric_only=False):
            class _FakeReader(GlobalIndexReader):
                def visit_vector_search(self_inner, vs):
                    calls["single"] += 1
                    return _completed_future(
                        DictBasedScoredIndexResult({int(vs.vector[0]): 1.0}))

                def visit_batch_vector_search(self_inner, bvs):
                    calls["batch"] += 1
                    return _completed_future([
                        DictBasedScoredIndexResult({int(bvs.vectors[i][0]): 1.0})
                        for i in range(bvs.vector_count)
                    ])

                def close(self_inner):
                    pass
            return _FakeReader()

        query_vectors = [[10.0], [20.0], [30.0]]
        with mock.patch(
                "pypaimon.execution.python.read.search.vector_search_read._create_vector_reader",
                side_effect=_fake_create):
            results = (
                BatchVectorSearchBuilderImpl(table)
                .with_vector_column("embedding")
                .with_query_vectors(query_vectors)
                .with_limit(5)
                .execute_batch_local()
            )

        self.assertEqual(calls["batch"], 1)
        self.assertEqual(calls["single"], 0)
        self.assertEqual(len(results), len(query_vectors))
        for i, query_vector in enumerate(query_vectors):
            self.assertTrue(results[i].results().contains(int(query_vector[0])))

    def test_batch_refine_factor_reranks_each_query(self):
        from pypaimon.globalindex.global_index_reader import GlobalIndexReader
        from pypaimon.globalindex.vector_search_result import (
            DictBasedScoredIndexResult,
        )
        from pypaimon.table.source.batch_vector_search_builder import (
            BatchVectorSearchBuilderImpl,
        )

        embedding_field = _field(1, "embedding", "FLOAT")
        entry = _entry(None, field_id=1, index_type="ivf-pq",
                       file_name="vec.index",
                       row_range_start=0, row_range_end=2)
        table = _StubTable(fields=[embedding_field], entries=[entry])
        table.options = CoreOptions(Options({'fields.embedding.index-options': '{"refine_factor":2,"metric":"l2"}'}))
        _patch_snapshot(self, [entry])
        raw_calls = _install_raw_vector_read_builder(
            table, "embedding", {0: [10.0], 1: [0.0], 2: [5.0]})
        captured_limits = []

        def _fake_create(index_type, file_io, index_path,
                         index_io_meta_list, options=None, *, metric_only=False):
            class _FakeReader(GlobalIndexReader):
                def vector_metric(self_inner):
                    return "l2"

                def visit_batch_vector_search(self_inner, bvs):
                    captured_limits.append(bvs.limit)
                    return _completed_future([
                        DictBasedScoredIndexResult({0: 100.0, 2: 50.0}),
                        DictBasedScoredIndexResult({1: 100.0, 2: 50.0}),
                    ])

                def close(self_inner):
                    pass

            return _FakeReader()

        with mock.patch(
                "pypaimon.execution.python.read.search.vector_search_read._create_vector_reader",
                side_effect=_fake_create):
            results = (
                BatchVectorSearchBuilderImpl(table)
                .with_vector_column("embedding")
                .with_query_vectors([[0.0], [20.0]])
                .with_limit(1)
                .execute_batch_local()
            )

        self.assertEqual([2], captured_limits)
        self.assertEqual(1, raw_calls["raw_read_count"])
        self.assertEqual([Range(0, 2)], raw_calls["global_index_ranges"])
        self.assertEqual([0, 1, 2], raw_calls["candidate_ids"])
        self.assertEqual(["embedding", "_ROW_ID"], raw_calls["projection"])
        self.assertEqual([2], sorted(list(results[0].results())))
        self.assertEqual([2], sorted(list(results[1].results())))

    def test_batch_empty_splits_returns_empty_per_query(self):
        from pypaimon.table.source.batch_vector_search_builder import (
            BatchVectorSearchBuilderImpl,
        )

        embedding_field = _field(1, "embedding", "FLOAT")
        table = _StubTable(fields=[embedding_field], entries=[])
        _patch_snapshot(self, [])

        results = (
            BatchVectorSearchBuilderImpl(table)
            .with_vector_column("embedding")
            .with_query_vectors([[1.0], [2.0]])
            .with_limit(5)
            .execute_batch_local()
        )
        self.assertEqual(len(results), 2)
        for result in results:
            self.assertEqual(result.results().cardinality(), 0)

    def tearDown(self):
        mock.patch.stopall()


class VectorSearchReaderCleanupTest(unittest.TestCase):

    def test_reader_lifetime_for_single_and_batch_search(self):
        from concurrent.futures import Future

        from pypaimon.execution.python.globalindex.offset_global_index_reader import OffsetGlobalIndexReader
        from pypaimon.execution.python.read.search.vector_search_read import DataEvolutionVectorRead

        column = _field(1, "embedding", "FLOAT")
        read = DataEvolutionVectorRead(_StubTable([column], []), 1, column, [1.0])
        for batch in (False, True):
            for outcome in ("sync_error", "pending_success", "pending_error", "completed"):
                with self.subTest(batch=batch, outcome=outcome):
                    stream = io.BytesIO(b"index")
                    reader = mock.Mock()
                    reader.close.side_effect = stream.close
                    visit = (reader.visit_batch_vector_search if batch
                             else reader.visit_vector_search)
                    error = ValueError("Query vector dimension mismatch")
                    source = Future()
                    result = [None, None] if batch else None
                    if outcome == "sync_error":
                        visit.side_effect = error
                    else:
                        visit.return_value = source
                        if outcome == "completed":
                            source.set_result(result)
                    offset = OffsetGlobalIndexReader(reader, 0, 10)
                    evaluate = read._eval_batch if batch else read._eval
                    query = [[1.0], [2.0]] if batch else [1.0]
                    with mock.patch.object(read, "_open_offset_reader",
                                           return_value=(reader, offset)):
                        if outcome == "sync_error":
                            with self.assertRaises(ValueError) as raised:
                                evaluate(0, 10, [object()], query, 1, None)
                            self.assertIs(error, raised.exception)
                        else:
                            future = evaluate(0, 10, [object()], query, 1, None)
                            if outcome.startswith("pending"):
                                reader.close.assert_not_called()
                                self.assertFalse(stream.closed)
                                if outcome == "pending_error":
                                    source.set_exception(error)
                                else:
                                    source.set_result(result)
                            if outcome == "pending_error":
                                with self.assertRaises(ValueError) as raised:
                                    future.result()
                                self.assertIs(error, raised.exception)
                            else:
                                self.assertEqual(result, future.result())
                    reader.close.assert_called_once_with()
                    self.assertTrue(stream.closed)


if __name__ == "__main__":
    unittest.main()
