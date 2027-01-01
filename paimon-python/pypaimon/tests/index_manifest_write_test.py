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

import os
import shutil
import tempfile
import unittest
import uuid
from dataclasses import replace
from types import SimpleNamespace
from unittest.mock import patch

import pyarrow as pa

from pypaimon import CatalogFactory, Schema
from pypaimon.globalindex.global_index_meta import GlobalIndexIOMeta, GlobalIndexMeta
from pypaimon.index.deletion_vector_meta import DeletionVectorMeta
from pypaimon.index.index_file_meta import IndexFileMeta
from pypaimon.execution.python.manifest.index_manifest_entry import IndexManifestEntry
from pypaimon.execution.python.manifest.index_manifest_file import IndexManifestFile
from pypaimon.table.row.generic_row import GenericRow


class IndexManifestWriteTest(unittest.TestCase):

    pa_schema = pa.schema([
        ('id', pa.int32()),
        ('vec', pa.string()),
    ])

    @classmethod
    def setUpClass(cls):
        cls.tempdir = tempfile.mkdtemp()
        cls.warehouse = os.path.join(cls.tempdir, 'warehouse')
        cls.catalog = CatalogFactory.create({'warehouse': cls.warehouse})
        cls.catalog.create_database('default', True)

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.tempdir, ignore_errors=True)

    def _table(self):
        name = f'default.idx_{uuid.uuid4().hex[:8]}'
        s = Schema.from_pyarrow_schema(self.pa_schema)
        self.catalog.create_table(name, s, False)
        return self.catalog.get_table(name)

    def _entry(self, file_name, field_id, meta=b'm', source_meta=None):
        partition = GenericRow([], [])
        index_file = IndexFileMeta(
            index_type='BTREE',
            file_name=file_name,
            file_size=123,
            row_count=10,
            global_index_meta=GlobalIndexMeta(
                row_range_start=0,
                row_range_end=10,
                index_field_id=field_id,
                extra_field_ids=[field_id + 1],
                index_meta=meta,
                source_meta=source_meta,
            ),
        )
        return IndexManifestEntry(kind=0, partition=partition, bucket=0, index_file=index_file)

    def test_read_snapshot_uses_only_the_selected_manifest(self):
        table = self._table()
        manifest = IndexManifestFile(table)
        entries = [self._entry("first", 0), self._entry("second", 1)]
        snapshot = SimpleNamespace(index_manifest=manifest.write(entries))
        with patch.object(table, "latest_snapshot", side_effect=AssertionError("unexpected head lookup")):
            self.assertEqual([], manifest.read_snapshot(None))
            self.assertEqual([], manifest.read_snapshot(SimpleNamespace(index_manifest=None)))
            with self.assertRaises(FileNotFoundError):
                manifest.read_snapshot(SimpleNamespace(index_manifest="missing"))
            self.assertEqual(entries, manifest.read_snapshot(snapshot))
            selected = manifest.read_snapshot(snapshot, lambda e: e.index_file.file_name == "second")
            self.assertEqual(entries[1:], selected)

    def test_varint_lengths_cover_offsets_and_row_ids(self):
        from pypaimon.execution.python.globalindex.index_file_utils import var_len_int_size, write_var_len_int
        from pypaimon.execution.python.globalindex.key_serializer import _read_var_len_int

        for value in (0, 1, 127, 128, 16383, 16384, 2 ** 31, 2 ** 63 - 1):
            encoded = write_var_len_int(value)
            self.assertEqual(len(encoded), var_len_int_size(value))
            self.assertEqual((value, len(encoded)), _read_var_len_int(encoded))
        for operation in (write_var_len_int, var_len_int_size):
            with self.assertRaises(ValueError):
                operation(-1)

    def test_index_keys_keep_order_but_exclude_centroid_filters(self):
        from pypaimon.execution.python.globalindex.index_file_utils import index_field_ids

        meta = GlobalIndexMeta(0, 10, 3, [5, 4])
        self.assertEqual((3, 5, 4), index_field_ids(meta))
        self.assertEqual((3,), index_field_ids(replace(meta, extra_field_ids=[])))
        self.assertEqual((3,), index_field_ids(replace(meta, index_meta=b'PAIMCENT\x01R')))
        self.assertEqual([5, 4], meta.extra_field_ids)

    def test_metadata_subclasses_share_the_base_fields_and_hash(self):
        class ExtendedMeta(GlobalIndexMeta):
            pass

        class ExtendedIO(GlobalIndexIOMeta):
            pass

        class ExtendedFile(IndexFileMeta):
            pass

        class ExtendedRange(DeletionVectorMeta):
            pass

        meta = GlobalIndexMeta(1, 3, 2, [4], b'index', b'source')
        io = GlobalIndexIOMeta('index', 42, b'meta', '/index', 3)
        index = self._entry('index', 3).index_file
        dv = DeletionVectorMeta('data', 1, 2, 3)
        for base, subclass in ((meta, ExtendedMeta), (io, ExtendedIO), (index, ExtendedFile), (dv, ExtendedRange)):
            extended = subclass(**vars(base))
            extended.description = 'client annotation'
            self.assertEqual(base, extended)
            self.assertEqual(extended, base)
            self.assertIn(extended, {base})
        self.assertNotEqual(io, replace(io, metadata=b'changed'))
        self.assertNotEqual(meta, replace(meta, extra_field_ids=[5]))
        self.assertNotEqual(replace(meta, extra_field_ids=None), replace(meta, extra_field_ids=[]))

    def test_delete_accepts_annotated_metadata_but_checks_persisted_fields(self):
        class AnnotatedFile(IndexFileMeta):
            def __eq__(self, other):
                # A client may still compare just the four original fields.
                return (self.index_type, self.file_name, self.file_size, self.row_count) == (
                    other.index_type, other.file_name, other.file_size, other.row_count)

        original = self._entry('index', 3)
        manifest = IndexManifestFile(self._table())
        previous = manifest.write([original])
        annotated = AnnotatedFile(**vars(original.index_file))
        annotated.note = 'client annotation'
        delete = replace(original, kind=1, index_file=annotated)
        self.assertIsNone(manifest.combine_deletes(previous, [delete]))
        for changed in (replace(annotated, external_path='/other/index'),
                        replace(annotated, global_index_meta=replace(annotated.global_index_meta, source_meta=b'new')),
                        replace(annotated, dv_ranges={'data': DeletionVectorMeta('data', 0, 1, 1)})):
            with self.assertRaisesRegex(RuntimeError, 'metadata does not match'):
                manifest.combine_deletes(previous, [replace(delete, index_file=changed)])

    def test_delete_compares_nested_records_by_persisted_fields(self):
        class ClientMeta(GlobalIndexMeta):
            def __eq__(self, other):
                return self.index_field_id == other.index_field_id

        class ClientRange(DeletionVectorMeta):
            def __eq__(self, other):
                return self.data_file_name == other.data_file_name

        original = self._entry('nested', 3, source_meta=b'current')
        original.index_file.dv_ranges = {'data': DeletionVectorMeta('data', 0, 1, 1)}
        manifest = IndexManifestFile(self._table())
        previous = manifest.write([original])
        meta = ClientMeta(**vars(original.index_file.global_index_meta))
        dv = ClientRange('data', 0, 1, 1)
        candidate = replace(original.index_file, global_index_meta=meta, dv_ranges={'data': dv})
        delete = replace(original, kind=1, index_file=candidate)
        self.assertIsNone(manifest.combine_deletes(previous, [delete]))
        for changed in (replace(candidate, global_index_meta=replace(meta, source_meta=b'stale')),
                        replace(candidate, dv_ranges={'data': replace(dv, offset=1)})):
            with self.assertRaisesRegex(RuntimeError, 'metadata does not match'):
                manifest.combine_deletes(previous, [replace(delete, index_file=changed)])

    def test_file_equality_includes_path_ranges_and_source(self):
        original = self._entry('index', 3)
        index = original.index_file
        meta = index.global_index_meta
        ranges = {'data': DeletionVectorMeta('data', 0, 1, 1)}
        manifest = IndexManifestFile(self._table())
        previous = manifest.write([original])
        for changed in (replace(index, external_path='/other/index'), replace(index, dv_ranges=ranges),
                        replace(index, global_index_meta=replace(meta, source_meta=b'changed'))):
            self.assertNotEqual(index, changed)
            with self.assertRaisesRegex(RuntimeError, 'metadata does not match'):
                manifest.combine_deletes(previous, [replace(original, index_file=changed)])
        files = {replace(index, dv_ranges=ranges)}
        self.assertIn(replace(index, dv_ranges=dict(ranges)), files)
        self.assertNotIn(replace(index, dv_ranges={'data': replace(ranges['data'], cardinality=2)}), files)

    def test_duplicate_global_add_is_idempotent_but_reassignment_is_rejected(self):
        manifest = IndexManifestFile(self._table())
        first = self._entry("part-1", 1)
        second = self._entry("part-2", 1)
        name = manifest.combine_changes(None, [first, first, second], [])
        self.assertEqual([first, second], manifest.read(name))
        with self.assertRaisesRegex(RuntimeError, "metadata does not match"):
            manifest.combine_changes(None, [first, replace(first, bucket=1)], [])
        with self.assertRaisesRegex(RuntimeError, "metadata does not match"):
            manifest.combine_changes(name, [self._entry("part-1", 2)], [])
        self.assertIsNone(manifest.combine_deletes(name, [replace(e, kind=1) for e in (first, second)]))

    def test_legacy_duplicate_adds_are_normalized_before_deleting(self):
        manifest = IndexManifestFile(self._table())
        entry = self._entry('part-1', 1)
        name = manifest.write([entry, entry])
        self.assertEqual([entry], manifest.read(name))
        delete = replace(entry, kind=1)
        self.assertIsNone(manifest.combine_deletes(name, [delete]))
        with self.assertRaisesRegex(RuntimeError, 'does not exist'):
            manifest.combine_deletes(name, [delete, delete])

        for other in (replace(entry, bucket=1), delete):
            conflict = manifest.write([entry, other])
            with self.assertRaisesRegex(RuntimeError, 'metadata does not match'):
                manifest.read(conflict)
            with self.assertRaisesRegex(RuntimeError, 'metadata does not match'):
                manifest.combine_deletes(conflict, [delete])

    def test_write_read_roundtrip(self):
        imf = IndexManifestFile(self._table())
        name = imf.write([self._entry('idx-a', 1), self._entry('idx-b', 2)])
        out = imf.read(name)
        self.assertEqual(2, len(out))
        by_name = {e.index_file.file_name: e for e in out}
        a = by_name['idx-a']
        self.assertEqual('BTREE', a.index_file.index_type)
        self.assertEqual(123, a.index_file.file_size)
        self.assertEqual(10, a.index_file.row_count)
        self.assertEqual(0, a.kind)
        gim = a.index_file.global_index_meta
        self.assertEqual(1, gim.index_field_id)
        self.assertEqual(0, gim.row_range_start)
        self.assertEqual(10, gim.row_range_end)
        self.assertEqual([2], gim.extra_field_ids)
        self.assertEqual(b'm', bytes(gim.index_meta))

    def test_write_read_primary_key_source_meta(self):
        source_meta = b'primary-key-source-meta'
        imf = IndexManifestFile(self._table())
        name = imf.write([self._entry('idx-pk', 1, source_meta=source_meta)])

        result = imf.read(name)[0].index_file.global_index_meta

        self.assertEqual(source_meta, bytes(result.source_meta))

    def test_combine_drops_named_files(self):
        imf = IndexManifestFile(self._table())
        previous = imf.write([self._entry('idx-a', 1), self._entry('idx-b', 2)])
        deletes = [self._entry('idx-a', 1)]
        new_name = imf.combine_deletes(previous, deletes)
        self.assertNotEqual(previous, new_name)
        survivors = {e.index_file.file_name for e in imf.read(new_name)}
        self.assertEqual({'idx-b'}, survivors)

    def test_combine_unknown_global_index_delete_is_rejected(self):
        imf = IndexManifestFile(self._table())
        previous = imf.write([self._entry('idx-a', 1)])
        with self.assertRaisesRegex(RuntimeError, 'does not exist'):
            imf.combine_deletes(previous, [self._entry('idx-zzz', 9)])
        self.assertEqual(['idx-a'], [e.index_file.file_name for e in imf.read(previous)])

    def test_combine_global_index_delete_retains_other_type_with_same_name(self):
        imf = IndexManifestFile(self._table())
        btree = self._entry('shared-name', 1)
        bitmap = self._entry('shared-name', 1)
        bitmap.index_file.index_type = 'bitmap'
        previous = imf.write([btree, bitmap])
        current = imf.combine_deletes(previous, [btree])
        self.assertEqual(['bitmap'], [e.index_file.index_type for e in imf.read(current)])

    def test_combine_hash_index_delete_keeps_bucketed_stale_delete_semantics(self):
        imf = IndexManifestFile(self._table())
        current = self._entry('current-hash', 1)
        current.index_file.index_type = 'HASH'
        current.index_file.global_index_meta = None
        previous = imf.write([current])
        stale = self._entry('old-hash', 1)
        stale.index_file.index_type = 'HASH'
        stale.index_file.global_index_meta = None
        self.assertIsNone(imf.combine_deletes(previous, [stale]))

    def test_combine_empty_deletes_returns_previous(self):
        imf = IndexManifestFile(self._table())
        previous = imf.write([self._entry('idx-a', 1)])
        self.assertEqual(previous, imf.combine_deletes(previous, []))

    def test_combine_all_deleted_returns_none(self):
        imf = IndexManifestFile(self._table())
        previous = imf.write([self._entry('idx-a', 1)])
        self.assertIsNone(imf.combine_deletes(previous, [self._entry('idx-a', 1)]))


if __name__ == '__main__':
    unittest.main()
