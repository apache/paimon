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
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

import unittest
from unittest import mock
from types import SimpleNamespace

from pypaimon.common.options.core_options import CoreOptions, GlobalIndexSearchMode
from pypaimon.common.options.options import Options
from pypaimon.index.pk.primary_key_index_definitions import PrimaryKeyIndexDefinitions
from pypaimon.index.pk.primary_key_index_source_file import PrimaryKeyIndexSourceFile
from pypaimon.index.pk.primary_key_index_source_meta import PrimaryKeyIndexSourceMeta
from pypaimon.schema.data_types import AtomicType, DataField
from pypaimon.schema.table_schema import TableSchema
from pypaimon.table.file_store_table import FileStoreTable
from pypaimon.table.source.full_text_search_builder import FullTextSearchBuilderImpl
from pypaimon.execution.python.read.search.primary_key_full_text_read import PrimaryKeyFullTextRead
from pypaimon.execution.python.read.search.primary_key_full_text_scan import PrimaryKeyFullTextScan
from pypaimon.execution.python.read.search.primary_key_full_text_scan import (
    _current_payloads,
    _should_read_source as _full_text_should_read_source,
)
from pypaimon.execution.python.read.search.primary_key_vector_read import (
    PrimaryKeyVectorRead,
    _allowed,
    _include_row_ids,
    _indexed_payloads,
    _localized_candidates,
)
from pypaimon.execution.python.read.search.primary_key_vector_scan import (
    PrimaryKeyVectorScan,
    _bucket_splits,
    _should_read_source,
)
from pypaimon.table.source.primary_key_scored_result import (
    PrimaryKeyScoredResult, PrimaryKeySearchPosition)
from pypaimon.table.source.vector_search_builder import VectorSearchBuilderImpl
from pypaimon.manifest.schema.data_file_meta import DataFileMeta
from pypaimon.read.split import DataSplit
from pypaimon.table.row.generic_row import GenericRow
from pypaimon.utils.range import Range


class PrimaryKeyIndexDefinitionsTest(unittest.TestCase):

    def test_duplicate_columns_report_the_configured_declaration_key(self):
        for kind in ('btree', 'bitmap', 'full-text'):
            for key in ('global-index.%s.index-columns' % kind,
                        'global-index.%s.index-column' % kind, 'pk-%s.index.columns' % kind):
                with self.subTest(key=key):
                    schema = TableSchema(fields=[DataField(0, 'name', AtomicType('STRING'))],
                                         options={key: 'name,name'})
                    with self.assertRaises(ValueError) as error:
                        PrimaryKeyIndexDefinitions.create(schema)
                    self.assertIn(key, str(error.exception))
                    self.assertIn('duplicate column', str(error.exception))

    def test_shared_vector_and_full_text_definitions(self):
        schema = TableSchema(
            fields=[DataField(0, "embedding", AtomicType("VECTOR(3)")),
                    DataField(1, "content", AtomicType("STRING"))],
            options={
                "global-index.ivf-pq.index-columns": "embedding",
                "ivf-pq.dimension": "3",
                "fields.embedding.index-options": '{"nlist":64,"metric":"cosine"}',
                "global-index.full-text.index-column": "content",
                "fields.content.index-options": '{"tokenizer":"jieba"}',
            })
        definitions = PrimaryKeyIndexDefinitions.create(schema).definitions
        self.assertEqual(["ivf-pq", "full-text"], [d.index_type for d in definitions])
        self.assertEqual("64", definitions[0].options.to_map()["ivf-pq.nlist"])
        self.assertEqual("cosine", definitions[0].options.to_map()["ivf-pq.metric"])
        self.assertEqual("jieba", definitions[1].options.to_map()["full-text.tokenizer"])

    def test_bucket_planners_preserve_capture_and_physical_metadata(self):
        from pypaimon.execution.python.read.search.primary_key_full_text_scan import _full_text_bucket_splits
        from pypaimon.table.source.deletion_file import DeletionFile

        partition = GenericRow([], [])
        files = [DataFileMeta(
            file_name=name, file_size=10, row_count=2,
            min_key=None, max_key=None, key_stats=None, value_stats=None,
            min_sequence_number=0, max_sequence_number=0,
            schema_id=0, level=1, extra_files=[], file_source=1)
            for name in ('a.parquet', 'b.parquet')]
        deletion = DeletionFile('dv/index', 2, 10, 1)
        for snapshot_id in (None, 7):
            sources = [DataSplit(
                [file], partition, 3, snapshot_id=snapshot_id,
                data_deletion_files=[deletion] if ordinal == 0 else None,
                bucket_path='s3://warehouse/table/bucket-3', total_buckets=4)
                for ordinal, file in enumerate(files)]
            full_text = _full_text_bucket_splits(sources, [], 7)
            vector = _bucket_splits([(source, {}) for source in sources], [], 7)
            for planned in (full_text, vector):
                self.assertEqual(1, len(planned))
                data = planned[0].data_split
                self.assertEqual(7, data.snapshot_id)
                self.assertEqual('s3://warehouse/table/bucket-3', data.bucket_path)
                self.assertEqual(4, data.total_buckets)
                self.assertEqual(files, data.files)
                self.assertEqual([deletion, None], data.data_deletion_files)
            self.assertEqual([snapshot_id, snapshot_id], [source.snapshot_id for source in sources])
            self.assertEqual([[files[0]], [files[1]]], [source.files for source in sources])

    def test_definitions_follow_schema_order(self):
        schema = TableSchema(
            fields=[DataField(0, "id", AtomicType("INT")),
                    DataField(1, "name", AtomicType("STRING"))],
            options={"pk-btree.index.columns": "name",
                     "pk-bitmap.index.columns": "id",
                     "fields.name.pk-btree.index.options":
                         '{"block-size": "4096"}'},
        )

        definitions = PrimaryKeyIndexDefinitions.create(schema).definitions

        self.assertEqual(["id", "name"], [d.column for d in definitions])
        self.assertEqual(["bitmap", "btree"], [d.index_type for d in definitions])
        self.assertEqual(
            "4096", definitions[1].options.to_map()["btree-index.block-size"])

    def test_source_meta_uses_java_binary_layout(self):
        meta = PrimaryKeyIndexSourceMeta(
            2, [PrimaryKeyIndexSourceFile("数据-\0-😀.parquet", 7)])

        restored = PrimaryKeyIndexSourceMeta.deserialize(meta.serialize())

        self.assertEqual(meta, restored)

    def test_vector_and_full_text_definitions(self):
        schema = TableSchema(
            fields=[DataField(0, "embedding", AtomicType("VECTOR(3)")),
                    DataField(1, "content", AtomicType("STRING"))],
            options={
                "pk-vector.index.columns": "embedding",
                "fields.embedding.pk-vector.index.type": "vindex",
                "fields.embedding.pk-vector.index.options": '{"m": "16"}',
                "pk-full-text.index.columns": "content",
                "fields.content.pk-full-text.index.options": '{"analyzer": "english"}',
            })

        definitions = PrimaryKeyIndexDefinitions.create(schema).definitions

        self.assertEqual(["vindex", "full-text"], [d.index_type for d in definitions])
        self.assertEqual("16", definitions[0].options.to_map()["vindex.m"])
        self.assertEqual(
            "inner_product", definitions[0].options.to_map()["vindex.metric"])
        self.assertEqual(
            "english", definitions[1].options.to_map()["full-text.analyzer"])

    def test_builders_route_primary_key_searches(self):
        schema = TableSchema(
            fields=[DataField(0, "embedding", AtomicType("VECTOR(3)")),
                    DataField(1, "content", AtomicType("STRING")),
                    DataField(2, "id", AtomicType("INT"))],
            primary_keys=["id"],
            options={
                "pk-vector.index.columns": "embedding",
                "fields.embedding.pk-vector.index.type": "vindex",
                "pk-full-text.index.columns": "content",
            })
        table = SimpleNamespace(
            fields=schema.fields, table_schema=schema, partition_keys=[])

        vector = (VectorSearchBuilderImpl(table)
                  .with_vector_column("embedding")
                  .with_query_vector([1.0, 2.0, 3.0])
                  .with_limit(2))
        full_text = (FullTextSearchBuilderImpl(table)
                     .with_query("content", "paimon")
                     .with_limit(2))

        # A schema-only table selects the PK readers without a native table.
        self.assertIsInstance(vector.new_vector_search_scan(), PrimaryKeyVectorScan)
        self.assertIsInstance(vector.new_vector_search_read(), PrimaryKeyVectorRead)
        self.assertIsInstance(full_text.new_full_text_scan(), PrimaryKeyFullTextScan)
        self.assertIsInstance(full_text.new_full_text_read(), PrimaryKeyFullTextRead)

    def test_primary_key_full_text_only_supports_fast_mode(self):
        fields = [DataField(0, "id", AtomicType("INT")),
                  DataField(1, "content", AtomicType("STRING"))]

        def builder(mode):
            schema = TableSchema(
                fields=fields,
                primary_keys=['id'],
                options={"pk-full-text.index.columns": "content",
                         "global-index.search-mode": mode})
            table = SimpleNamespace(
                fields=fields, table_schema=schema, partition_keys=[])
            return (FullTextSearchBuilderImpl(table)
                    .with_query("content", "paimon").with_limit(2))

        self.assertIsInstance(
            builder("fast").new_full_text_read(), PrimaryKeyFullTextRead)
        schema = TableSchema(
            fields=fields,
            primary_keys=['id'],
            options={
                "pk-full-text.index.columns": "content",
                "global-index.search-mode": "full",
                "full-text-index.search-mode": "fast",
            })
        table = SimpleNamespace(
            fields=fields, table_schema=schema, partition_keys=[])
        self.assertIsInstance(
            FullTextSearchBuilderImpl(table)
            .with_query("content", "paimon")
            .with_limit(2)
            .new_full_text_read(),
            PrimaryKeyFullTextRead,
        )
        for mode in ("full", "detail"):
            with self.subTest(mode=mode), self.assertRaisesRegex(
                    NotImplementedError, "only supports the FAST"):
                builder(mode).new_full_text_read()

    def test_append_full_text_declarations_do_not_select_primary_key_reads(self):
        field = DataField(0, 'content', AtomicType('STRING'))
        for key in ('global-index.full-text.index-columns', 'global-index.full-text.index-column',
                    'pk-full-text.index.columns'):
            with self.subTest(key=key):
                schema = TableSchema(fields=[field], options={key: 'content'})
                table = SimpleNamespace(fields=[field], table_schema=schema, partition_keys=[])
                builder = FullTextSearchBuilderImpl(table).with_query('content', 'paimon').with_limit(2)
                self.assertIsNone(builder._primary_key_full_text_definition())

    def test_primary_key_full_text_reader_cannot_bypass_fast_mode(self):
        field = DataField(1, "content", AtomicType("STRING"))
        for mode in ("full", "detail"):
            schema = TableSchema(
                fields=[field],
                options={"global-index.search-mode": mode})
            table = SimpleNamespace(table_schema=schema)
            with self.subTest(mode=mode), self.assertRaisesRegex(
                    NotImplementedError, "only supports the FAST"):
                PrimaryKeyFullTextRead(
                    table, 1, field, "paimon", definition=None)

    def test_scored_result_uses_file_local_positions(self):
        partition = GenericRow([], [])
        data_file = DataFileMeta(
            file_name="data.parquet", file_size=10, row_count=5,
            min_key=None, max_key=None, key_stats=None, value_stats=None,
            min_sequence_number=0, max_sequence_number=0,
            schema_id=0, level=1, extra_files=[])
        source = DataSplit([data_file], partition, 3)
        from pypaimon.table.row.generic_row import GenericRowSerializer
        partition_bytes = GenericRowSerializer.to_bytes(partition)

        result = PrimaryKeyScoredResult(7, [source], [
            PrimaryKeySearchPosition(partition_bytes, 3, "data.parquet", 1, 0.9),
            PrimaryKeySearchPosition(partition_bytes, 3, "data.parquet", 2, 0.8),
            PrimaryKeySearchPosition(partition_bytes, 3, "data.parquet", 4, 0.7),
        ])

        self.assertEqual(7, result.snapshot_id)
        self.assertEqual(7, result.splits[0].snapshot_id)
        self.assertEqual([(1, 2), (4, 4)],
                         [(r.from_, r.to) for r in result.splits[0].row_ranges()])
        self.assertEqual([0.9, 0.8, 0.7], result.splits[0].scores())

    def test_search_position_partitions_use_java_binary_row_bytes(self):
        from pypaimon.table.row.binary_row import BinaryRow
        from pypaimon.table.row.generic_row import GenericRowSerializer
        from pypaimon.table.source.primary_key_scored_result import _partition_bytes

        self.assertEqual(bytes(12), _partition_bytes(GenericRow([], [])))
        fields = [DataField(0, 'pt', AtomicType('INT'))]
        for value in (None, 2, 10, -1):
            generic = GenericRow([value], fields)
            encoded = GenericRowSerializer.to_bytes(generic)
            self.assertEqual(encoded, _partition_bytes(generic))
            self.assertEqual(encoded, _partition_bytes(BinaryRow(encoded, fields)))
        # BinaryRow ordering is the Java physical-position tie breaker.
        self.assertLess(_partition_bytes(GenericRow([2], fields)),
                        _partition_bytes(GenericRow([10], fields)))

    def test_pk_vector_filter_is_applied_before_top_k(self):
        split = SimpleNamespace(row_ranges_by_file={
            "first.parquet": (Range(1, 2),),
            "second.parquet": (Range(0, 1),),
        })
        sources = [
            PrimaryKeyIndexSourceFile("first.parquet", 4),
            PrimaryKeyIndexSourceFile("second.parquet", 3),
        ]
        deleted = {"first.parquet": {1}}

        include = _include_row_ids(split, sources, deleted)

        # first[2] maps to payload row 2; second[0,1] map to rows 4 and 5.
        self.assertEqual([2, 4, 5], list(include))

    def test_deleted_source_preserves_later_payload_offsets(self):
        from pypaimon.table.source.deletion_file import DeletionFile
        from pypaimon.table.source.search_types import PrimaryKeyVectorSearchSplit

        first = PrimaryKeyIndexSourceFile("first.parquet", 4)
        second = PrimaryKeyIndexSourceFile("second.parquet", 3)
        meta = PrimaryKeyIndexSourceMeta(1, [first, second])
        payload = SimpleNamespace(global_index_meta=SimpleNamespace(source_meta=meta.serialize()))
        # The third file is in the split but outside this payload.
        extra = PrimaryKeyIndexSourceFile("extra.parquet", 2)
        for count, ranges in [(4, {}), (None, {"first.parquet": ()})]:
            with self.subTest(count=count):
                data = DataSplit([first, second, extra], GenericRow([], []), 0, data_deletion_files=[
                    DeletionFile("excluded.dv", 0, 0, count), DeletionFile("empty.dv", 0, 0, 0),
                    DeletionFile("unrelated.dv", 0, 0, 1)])
                ranges["second.parquet"] = (Range(0, 1),)
                split = PrimaryKeyVectorSearchSplit(data, (payload,), (), ranges)
                table = mock.Mock()
                (_, _, include), = _indexed_payloads(table, split)
                table.file_io.new_input_stream.assert_not_called()
                self.assertEqual([4, 5], list(include))

    def test_empty_pk_vector_ranges_mean_no_candidates(self):
        split = SimpleNamespace(row_ranges_by_file={"data.parquet": tuple()})
        source = PrimaryKeyIndexSourceFile("data.parquet", 3)

        include = _include_row_ids(split, [source], {})

        self.assertEqual([], list(include))
        self.assertFalse(_allowed(split, "data.parquet", 0))

    def test_pk_vector_refine_factor_overflow_is_rejected_before_search(self):
        table = SimpleNamespace(options=SimpleNamespace(
            options=Options({"global-index.ivf-pq.index-columns": "embedding"}),
            vector_index_search_mode=lambda: GlobalIndexSearchMode.FAST))
        reader = PrimaryKeyVectorRead(
            table, 2147483647, DataField(1, "embedding", AtomicType("VECTOR(1)")),
            [0.0], options={"ivf.refine_factor": "2"})

        from pypaimon.table.source.search_types import PrimaryKeyVectorScanPlan
        plan = PrimaryKeyVectorScanPlan(1, [])
        with self.assertRaisesRegex(ValueError, "limit overflow"):
            reader.read_plan(plan)

    def test_pk_vector_raw_fallback_uses_vector_search_mode(self):
        from pypaimon.table.source.search_types import PrimaryKeyVectorScanPlan, PrimaryKeyVectorSearchSplit

        field = DataField(1, "embedding", AtomicType("VECTOR(1)"))
        data_file = SimpleNamespace(file_name="data.parquet", row_count=1)
        source = DataSplit([data_file], GenericRow([], []), 0)
        split = PrimaryKeyVectorSearchSplit(source, (), (data_file.file_name,), {})
        plan = PrimaryKeyVectorScanPlan(1, [split])
        for mode, expected_calls in (
                (GlobalIndexSearchMode.FAST, 0),
                (GlobalIndexSearchMode.FULL, 1),
                (GlobalIndexSearchMode.DETAIL, 1)):
            table = SimpleNamespace(options=SimpleNamespace(
                options=Options({"global-index.ivf-pq.index-columns": "embedding"}),
                vector_index_search_mode=lambda mode=mode: mode))
            reader = PrimaryKeyVectorRead(table, 1, field, [0.0])
            with self.subTest(mode=mode), mock.patch.object(
                    reader, "_raw_candidates", return_value=[]) as raw_candidates:
                reader.read_plan(PrimaryKeyVectorScanPlan(1, []))
                raw_candidates.assert_not_called()
                reader.read_plan(plan)
                self.assertEqual(expected_calls, raw_candidates.call_count)

    def test_full_text_payload_planner_rejects_duplicate_and_stale_levels(self):
        files = [SimpleNamespace(file_name="a.parquet", row_count=2, level=1)]
        source_meta = PrimaryKeyIndexSourceMeta(
            1, [PrimaryKeyIndexSourceFile("a.parquet", 2)])

        def payload(name, row_count=2, start=0, end=1):
            return SimpleNamespace(
                file_name=name, row_count=row_count,
                global_index_meta=SimpleNamespace(
                    row_range_start=start, row_range_end=end))

        current = payload("current")
        duplicate = payload("duplicate")
        stale = payload("stale", end=0)
        with mock.patch.object(
                PrimaryKeyIndexSourceMeta, "from_index_file",
                return_value=source_meta):
            selected, covered = _current_payloads(
                files, [current, duplicate, stale])

        self.assertEqual([], selected)
        self.assertEqual(set(), covered)

    def test_vector_payload_planner_rejects_duplicate_level(self):
        partition = GenericRow([], [])
        data_file = DataFileMeta(
            file_name="a.parquet", file_size=10, row_count=2,
            min_key=None, max_key=None, key_stats=None, value_stats=None,
            min_sequence_number=0, max_sequence_number=0,
            schema_id=0, level=1, extra_files=[], file_source=1)
        split = DataSplit([data_file], partition, 0)
        source_meta = PrimaryKeyIndexSourceMeta(
            1, [PrimaryKeyIndexSourceFile("a.parquet", 2)])

        def payload(name):
            return SimpleNamespace(
                file_name=name, row_count=2,
                global_index_meta=SimpleNamespace(
                    row_range_start=0, row_range_end=1))

        entries = [
            SimpleNamespace(partition=partition, bucket=0,
                            index_file=payload("first")),
            SimpleNamespace(partition=partition, bucket=0,
                            index_file=payload("duplicate")),
        ]
        with mock.patch.object(
                PrimaryKeyIndexSourceMeta, "from_index_file",
                return_value=source_meta):
            planned = _bucket_splits([(split, {})], entries)

        self.assertEqual(tuple(), planned[0].payloads)
        self.assertEqual(("a.parquet",), planned[0].uncovered_data_files)

    def test_full_text_source_policy_matches_java(self):
        self.assertTrue(_full_text_should_read_source(
            SimpleNamespace(file_source=1, level=1)))
        self.assertFalse(_full_text_should_read_source(
            SimpleNamespace(file_source=1, level=0)))
        self.assertFalse(_full_text_should_read_source(
            SimpleNamespace(file_source=0, level=2)))

    def test_pk_vector_scan_pins_source_and_index_to_same_snapshot(self):
        schema = TableSchema(
            fields=[DataField(1, "embedding", AtomicType("VECTOR(1)"))],
            options={"pk-vector.index.columns": "embedding",
                     "scan.tag-name": "old-tag"})
        snapshot = SimpleNamespace(id=17)
        copied_options = []
        source_snapshots = []
        index_snapshots = []

        class _ScanTable:
            table_schema = schema
            fields = schema.fields

            def copy_without_time_travel(self, options):
                copied_options.append(options)
                return self

            def new_read_builder(self):
                source_snapshots.append(self._read_snapshot)
                plan = SimpleNamespace(splits=lambda: [])
                scan = SimpleNamespace(plan=lambda: plan)
                return SimpleNamespace(new_scan=lambda: scan)

        class _Table:
            table_schema = schema
            fields = schema.fields
            options = CoreOptions(Options(schema.options))
            _copy_with_snapshot = FileStoreTable._copy_with_snapshot

            def tag_manager(self):
                return None

            def snapshot_manager(self):
                return SimpleNamespace(get_latest_snapshot=lambda: snapshot)

            def copy_without_time_travel(self, options):
                copied_options.append(options)
                return _ScanTable()

        class _IndexHandler:
            def __init__(self, table):
                self.table = table

            def scan(self, selected_snapshot, entry_filter):
                index_snapshots.append(selected_snapshot)
                return []

        with mock.patch(
                "pypaimon.execution.python.read.search.primary_key_vector_scan."
                "TimeTravelUtil.try_travel_to_snapshot",
                return_value=snapshot), mock.patch(
                "pypaimon.execution.python.read.search.primary_key_vector_scan.IndexFileHandler",
                _IndexHandler):
            plan = PrimaryKeyVectorScan(
                _Table(), schema.fields[0], index_type="vindex").scan()

        self.assertEqual(17, plan.snapshot_id)
        self.assertEqual([snapshot], source_snapshots)
        self.assertEqual([snapshot], index_snapshots)
        self.assertEqual("from-snapshot", copied_options[0]["scan.mode"])
        self.assertEqual("17", copied_options[0]["scan.snapshot-id"])
        self.assertIsNone(copied_options[0]["scan.tag-name"])
        self.assertNotIn("scan.native-plan.enabled", copied_options[0])

    def test_pk_index_source_policy_matches_java(self):
        compact = SimpleNamespace(file_source=1, level=1)
        append = SimpleNamespace(file_source=0, level=1)
        level_zero = SimpleNamespace(file_source=1, level=0)
        legacy = SimpleNamespace(file_source=None, level=1)

        self.assertTrue(_should_read_source(compact))
        self.assertFalse(_should_read_source(append))
        self.assertFalse(_should_read_source(level_zero))
        self.assertFalse(_should_read_source(legacy))

    def test_vector_payload_planner_allows_pruned_source_subset_only_when_enabled(self):
        partition = GenericRow([], [])
        kept = DataFileMeta(
            file_name="b.parquet", file_size=10, row_count=3,
            min_key=None, max_key=None, key_stats=None, value_stats=None,
            min_sequence_number=0, max_sequence_number=0,
            schema_id=0, level=5, extra_files=[], file_source=1)
        extra = DataFileMeta(
            file_name="c.parquet", file_size=10, row_count=2,
            min_key=None, max_key=None, key_stats=None, value_stats=None,
            min_sequence_number=0, max_sequence_number=0,
            schema_id=0, level=5, extra_files=[], file_source=1)
        wrong_rows = DataFileMeta(
            file_name="b.parquet", file_size=10, row_count=4,
            min_key=None, max_key=None, key_stats=None, value_stats=None,
            min_sequence_number=0, max_sequence_number=0,
            schema_id=0, level=5, extra_files=[], file_source=1)

        def payload(name, sources):
            row_count = sum(source.row_count for source in sources)
            source_meta = PrimaryKeyIndexSourceMeta(5, sources).serialize()
            return SimpleNamespace(
                file_name=name,
                row_count=row_count,
                global_index_meta=SimpleNamespace(
                    row_range_start=0,
                    row_range_end=row_count - 1,
                    source_meta=source_meta))

        superset = payload("ann-ab", [
            PrimaryKeyIndexSourceFile("a.parquet", 2),
            PrimaryKeyIndexSourceFile("b.parquet", 3),
        ])
        exact = payload("ann-b", [PrimaryKeyIndexSourceFile("b.parquet", 3)])
        other_superset = payload("ann-bc", [
            PrimaryKeyIndexSourceFile("b.parquet", 3),
            PrimaryKeyIndexSourceFile("c.parquet", 2),
        ])
        pruned_split = DataSplit([kept], partition, 0)
        entry_superset = SimpleNamespace(partition=partition, bucket=0, index_file=superset)

        strict = _bucket_splits([(pruned_split, {})], [entry_superset], allow_pruned_sources=False)
        self.assertEqual(tuple(), strict[0].payloads)
        self.assertEqual(("b.parquet",), strict[0].uncovered_data_files)

        allowed = _bucket_splits([(pruned_split, {})], [entry_superset], allow_pruned_sources=True)
        self.assertEqual((superset,), allowed[0].payloads)
        self.assertEqual(tuple(), allowed[0].uncovered_data_files)

        missing_active = _bucket_splits(
            [(DataSplit([kept, extra], partition, 0), {})],
            [entry_superset],
            allow_pruned_sources=True)
        self.assertEqual(tuple(), missing_active[0].payloads)
        self.assertEqual(("b.parquet", "c.parquet"), missing_active[0].uncovered_data_files)

        mismatched_rows = _bucket_splits(
            [(DataSplit([wrong_rows], partition, 0), {})],
            [entry_superset],
            allow_pruned_sources=True)
        self.assertEqual(tuple(), mismatched_rows[0].payloads)
        self.assertEqual(("b.parquet",), mismatched_rows[0].uncovered_data_files)

        prefers_exact = _bucket_splits(
            [(pruned_split, {})],
            [entry_superset, SimpleNamespace(partition=partition, bucket=0, index_file=exact)],
            allow_pruned_sources=True)
        self.assertEqual((exact,), prefers_exact[0].payloads)
        self.assertEqual(tuple(), prefers_exact[0].uncovered_data_files)

        ambiguous = _bucket_splits(
            [(pruned_split, {})],
            [entry_superset, SimpleNamespace(partition=partition, bucket=0, index_file=other_superset)],
            allow_pruned_sources=True)
        self.assertEqual(tuple(), ambiguous[0].payloads)
        self.assertEqual(("b.parquet",), ambiguous[0].uncovered_data_files)

        reordered_equal = payload("ann-ba", [
            PrimaryKeyIndexSourceFile("b.parquet", 3),
            PrimaryKeyIndexSourceFile("a.parquet", 2),
        ])
        reordered_superset = payload("ann-cb", [
            PrimaryKeyIndexSourceFile("c.parquet", 2),
            PrimaryKeyIndexSourceFile("b.parquet", 3),
        ])
        first_l5 = DataFileMeta(
            file_name="a.parquet", file_size=10, row_count=2,
            min_key=None, max_key=None, key_stats=None, value_stats=None,
            min_sequence_number=0, max_sequence_number=0,
            schema_id=0, level=5, extra_files=[], file_source=1)
        rejected_equal = _bucket_splits(
            [(DataSplit([first_l5, kept], partition, 0), {})],
            [SimpleNamespace(partition=partition, bucket=0, index_file=reordered_equal)],
            allow_pruned_sources=True)
        self.assertEqual(tuple(), rejected_equal[0].payloads)
        self.assertEqual(("a.parquet", "b.parquet"), rejected_equal[0].uncovered_data_files)

        rejected_superset = _bucket_splits(
            [(pruned_split, {})],
            [SimpleNamespace(partition=partition, bucket=0, index_file=reordered_superset)],
            allow_pruned_sources=True)
        self.assertEqual(tuple(), rejected_superset[0].payloads)
        self.assertEqual(("b.parquet",), rejected_superset[0].uncovered_data_files)

    def test_pk_vector_pruned_sources_are_excluded_from_include_and_candidates(self):
        partition = GenericRow([], [])
        kept = DataFileMeta(
            file_name="second.parquet", file_size=10, row_count=3,
            min_key=None, max_key=None, key_stats=None, value_stats=None,
            min_sequence_number=0, max_sequence_number=0,
            schema_id=0, level=5, extra_files=[], file_source=1)
        split = SimpleNamespace(
            data_split=DataSplit([kept], partition, 0),
            row_ranges_by_file={"second.parquet": (Range(0, 2),)},
        )
        sources = [
            PrimaryKeyIndexSourceFile("first.parquet", 4),
            PrimaryKeyIndexSourceFile("second.parquet", 3),
        ]
        deleted = {"second.parquet": {1}}

        include = _include_row_ids(split, sources, deleted)
        # first.parquet (local rows 0..3) is pruned; second.parquet[0, 2] map to local rows 4 and 6.
        self.assertEqual([4, 6], list(include))
        self.assertFalse(_allowed(split, "first.parquet", 0))
        self.assertTrue(_allowed(split, "second.parquet", 0))

        raw_result = SimpleNamespace(
            results=lambda: [1, 4, 5, 6],
            score_getter=lambda: (lambda row_id: float(row_id)))
        source_meta = PrimaryKeyIndexSourceMeta(5, sources)
        positions = list(_localized_candidates(raw_result, split, source_meta, include))
        self.assertEqual(
            [("second.parquet", 0), ("second.parquet", 2)],
            [(p.data_file_name, p.row_position) for p in positions])

    def test_vector_payload_planner_rejects_cross_level_upgrade_and_overlap(self):
        partition = GenericRow([], [])
        file_a = DataFileMeta(
            file_name="a.parquet", file_size=10, row_count=2,
            min_key=None, max_key=None, key_stats=None, value_stats=None,
            min_sequence_number=0, max_sequence_number=0,
            schema_id=0, level=1, extra_files=[], file_source=1)
        file_b_l2 = DataFileMeta(
            file_name="b.parquet", file_size=10, row_count=3,
            min_key=None, max_key=None, key_stats=None, value_stats=None,
            min_sequence_number=0, max_sequence_number=0,
            schema_id=0, level=2, extra_files=[], file_source=1)
        file_c_l2 = DataFileMeta(
            file_name="c.parquet", file_size=10, row_count=4,
            min_key=None, max_key=None, key_stats=None, value_stats=None,
            min_sequence_number=0, max_sequence_number=0,
            schema_id=0, level=2, extra_files=[], file_source=1)

        def entry(name, level, sources):
            row_count = sum(source.row_count for source in sources)
            source_meta = PrimaryKeyIndexSourceMeta(level, sources).serialize()
            return SimpleNamespace(
                partition=partition,
                bucket=0,
                index_file=SimpleNamespace(
                    file_name=name,
                    row_count=row_count,
                    global_index_meta=SimpleNamespace(
                        row_range_start=0,
                        row_range_end=row_count - 1,
                        source_meta=source_meta)))

        old_l1 = entry("ann-l1-ab", 1, [
            PrimaryKeyIndexSourceFile("a.parquet", 2),
            PrimaryKeyIndexSourceFile("b.parquet", 3),
        ])
        new_l2 = entry("ann-l2-b", 2, [
            PrimaryKeyIndexSourceFile("b.parquet", 3),
        ])
        overlap_l2 = entry("ann-l2-bc", 2, [
            PrimaryKeyIndexSourceFile("b.parquet", 3),
            PrimaryKeyIndexSourceFile("c.parquet", 4),
        ])

        upgraded_split = DataSplit([file_a, file_b_l2], partition, 0)
        with_new = _bucket_splits(
            [(upgraded_split, {})], [old_l1, new_l2], allow_pruned_sources=True)
        self.assertEqual((new_l2.index_file,), with_new[0].payloads)
        self.assertEqual(("a.parquet",), with_new[0].uncovered_data_files)

        without_new = _bucket_splits(
            [(upgraded_split, {})], [old_l1], allow_pruned_sources=True)
        self.assertEqual(tuple(), without_new[0].payloads)
        self.assertEqual(("a.parquet", "b.parquet"), without_new[0].uncovered_data_files)

        pruned_overlap = _bucket_splits(
            [(DataSplit([file_a, file_c_l2], partition, 0), {})],
            [old_l1, overlap_l2],
            allow_pruned_sources=True)
        self.assertEqual(tuple(), pruned_overlap[0].payloads)
        self.assertEqual(("a.parquet", "c.parquet"), pruned_overlap[0].uncovered_data_files)

    def test_native_pk_vector_sources_downgrade_pruned_payloads_by_capability(self):
        from pypaimon.execution.native.read.native_search_plan import (
            _pk_vector_sources_for_native,
        )
        from pypaimon.table.source.search_types import PrimaryKeyVectorSearchSplit

        partition = GenericRow([], [])

        def make_file(name, row_count, level):
            return DataFileMeta(
                file_name=name, file_size=10, row_count=row_count,
                min_key=None, max_key=None, key_stats=None, value_stats=None,
                min_sequence_number=0, max_sequence_number=0,
                schema_id=0, level=level, extra_files=[], file_source=1)

        def make_payload(name, level, sources):
            row_count = sum(source.row_count for source in sources)
            source_meta = PrimaryKeyIndexSourceMeta(level, sources).serialize()
            return SimpleNamespace(
                file_name=name,
                row_count=row_count,
                global_index_meta=SimpleNamespace(
                    row_range_start=0,
                    row_range_end=row_count - 1,
                    source_meta=source_meta))

        kept_l5 = make_file("b.parquet", 3, 5)
        other_l5 = make_file("a.parquet", 2, 5)
        kept_l1 = make_file("c.parquet", 4, 1)
        uncovered_l2 = make_file("d.parquet", 1, 2)

        ann_exact_l5 = make_payload("ann-b", 5, [PrimaryKeyIndexSourceFile("b.parquet", 3)])
        ann_pruned_l5 = make_payload("ann-ab", 5, [
            PrimaryKeyIndexSourceFile("a.parquet", 2),
            PrimaryKeyIndexSourceFile("b.parquet", 3),
        ])
        ann_reordered_l5 = make_payload("ann-ba", 5, [
            PrimaryKeyIndexSourceFile("b.parquet", 3),
            PrimaryKeyIndexSourceFile("a.parquet", 2),
        ])
        ann_exact_l1 = make_payload("ann-c", 1, [PrimaryKeyIndexSourceFile("c.parquet", 4)])
        ann_stale_l2 = make_payload("ann-stale-l2", 2, [PrimaryKeyIndexSourceFile("b.parquet", 3)])

        exact_split = PrimaryKeyVectorSearchSplit(
            DataSplit([kept_l5], partition, 0), (ann_exact_l5,), (), {})
        reordered_split = PrimaryKeyVectorSearchSplit(
            DataSplit([other_l5, kept_l5], partition, 0), (ann_reordered_l5,), (), {})
        pruned_split = PrimaryKeyVectorSearchSplit(
            DataSplit([kept_l5], partition, 0), (ann_pruned_l5,), (), {})
        mixed_split = PrimaryKeyVectorSearchSplit(
            DataSplit([kept_l1, kept_l5, uncovered_l2], partition, 0),
            (ann_exact_l1, ann_pruned_l5),
            ("d.parquet",),
            {},
        )
        stale_and_pruned_split = PrimaryKeyVectorSearchSplit(
            DataSplit([kept_l5], partition, 0), (ann_stale_l2, ann_pruned_l5), (), {})

        with mock.patch(
            "pypaimon.execution.native.runtime.native_pk_vector_pruned_sources_supported",
            return_value=False,
        ):
            self.assertEqual(((ann_exact_l5,), []), _pk_vector_sources_for_native(exact_split))
            self.assertEqual(
                ((ann_reordered_l5,), []), _pk_vector_sources_for_native(reordered_split))
            self.assertEqual(
                ((), ["b.parquet"]), _pk_vector_sources_for_native(pruned_split))
            self.assertEqual(
                ((ann_exact_l1,), ["d.parquet", "b.parquet"]),
                _pk_vector_sources_for_native(mixed_split))
            self.assertEqual(
                ((ann_stale_l2,), ["b.parquet"]),
                _pk_vector_sources_for_native(stale_and_pruned_split))

        with mock.patch(
            "pypaimon.execution.native.runtime.native_pk_vector_pruned_sources_supported",
            return_value=True,
        ):
            self.assertEqual(
                ((ann_pruned_l5,), []), _pk_vector_sources_for_native(pruned_split))
            self.assertEqual(
                ((ann_exact_l1, ann_pruned_l5), ["d.parquet"]),
                _pk_vector_sources_for_native(mixed_split))


if __name__ == "__main__":
    unittest.main()
