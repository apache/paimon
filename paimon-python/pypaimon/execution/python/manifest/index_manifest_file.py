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

import uuid
from collections import defaultdict
from io import BytesIO
from typing import Callable, List, Optional, TYPE_CHECKING

import fastavro

from pypaimon.execution.python.common import table_options as py_options
from pypaimon.globalindex.global_index_meta import GlobalIndexMeta
from pypaimon.index.deletion_vector_meta import DeletionVectorMeta
from pypaimon.index.index_file_meta import IndexFileMeta
from pypaimon.common.metadata import same_fields
from pypaimon.execution.python.globalindex.index_file_utils import index_field_ids
from pypaimon.execution.python.manifest.avro import avro_codec
from pypaimon.execution.python.manifest.centroid_index_groups import (
    centroid_routers, check_centroid_deletes,
)
from pypaimon.execution.python.manifest.index_manifest_entry import IndexManifestEntry
from pypaimon.table.row.generic_row import (GenericRowDeserializer,
                                            GenericRowSerializer)

if TYPE_CHECKING:
    from pypaimon.snapshot.snapshot import Snapshot
    from pypaimon.table.table import Table

# DV and global-index sub-schemas required by INDEX_MANIFEST_ENTRY_SCHEMA for
# Avro compatibility with Java; values are always null in data-evolution tables.
_DELETION_VECTOR_META_SCHEMA = {
    "type": "record",
    "name": "DeletionVectorMeta",
    "fields": [
        {"name": "f0", "type": "string"},
        {"name": "f1", "type": "int"},
        {"name": "f2", "type": "int"},
        {"name": "_CARDINALITY", "type": ["null", "long"], "default": None},
    ],
}

_GLOBAL_INDEX_META_SCHEMA = {
    "type": "record",
    "name": "GlobalIndexMeta",
    "fields": [
        {"name": "_ROW_RANGE_START", "type": "long"},
        {"name": "_ROW_RANGE_END", "type": "long"},
        {"name": "_INDEX_FIELD_ID", "type": "int"},
        {"name": "_EXTRA_FIELD_IDS",
         "type": ["null", {"type": "array", "items": "int"}], "default": None},
        {"name": "_INDEX_META", "type": ["null", "bytes"], "default": None},
        {"name": "_SOURCE_META", "type": ["null", "bytes"], "default": None},
    ],
}

INDEX_MANIFEST_ENTRY_SCHEMA = {
    "type": "record",
    "name": "IndexManifestEntry",
    "fields": [
        {"name": "_VERSION", "type": "int"},
        {"name": "_KIND", "type": "int"},
        {"name": "_PARTITION", "type": "bytes"},
        {"name": "_BUCKET", "type": "int"},
        {"name": "_INDEX_TYPE", "type": "string"},
        {"name": "_FILE_NAME", "type": "string"},
        {"name": "_FILE_SIZE", "type": "long"},
        {"name": "_ROW_COUNT", "type": "long"},
        {"name": "_DELETIONS_VECTORS_RANGES",
         "type": ["null", {"type": "array", "items": _DELETION_VECTOR_META_SCHEMA}],
         "default": None},
        {"name": "_EXTERNAL_PATH", "type": ["null", "string"], "default": None},
        {"name": "_GLOBAL_INDEX",
         "type": ["null", _GLOBAL_INDEX_META_SCHEMA], "default": None},
    ],
}

_INDEX_ENTRY_VERSION = 1
_ADD = 0
_HASH_INDEX = "HASH"


class IndexManifestFile:

    DELETION_VECTORS_INDEX = "DELETION_VECTORS"
    HASH_INDEX = _HASH_INDEX

    def __init__(self, table: "Table"):
        self.table = table

    def read_snapshot(
            self, snapshot: Optional["Snapshot"],
            entry_filter: Optional[Callable[[IndexManifestEntry], bool]] = None) -> List[IndexManifestEntry]:
        if snapshot is None or not snapshot.index_manifest:
            return []
        entries = self.read(snapshot.index_manifest)
        return entries if entry_filter is None else [entry for entry in entries if entry_filter(entry)]

    def _path(self, name):
        return f"{self.table.table_path.rstrip('/')}/manifest/{name}"

    def read(self, index_manifest_name: str) -> List[IndexManifestEntry]:
        return _unique_index_entries(self._read_entries(index_manifest_name), {})

    def _read_entries(self, index_manifest_name):
        index_manifest_path = self._path(index_manifest_name)

        with self.table.file_io.new_input_stream(index_manifest_path) as input_stream:
            file_bytes = input_stream.read()

        # Detect format: Avro files start with 'Obj' magic bytes
        if file_bytes.startswith(b'Obj'):
            return self._read_avro(file_bytes, index_manifest_path)
        else:
            # Fallback to JSON format (used by Python tests)
            return self._read_json(file_bytes, index_manifest_path)

    def _read_avro(self, file_bytes: bytes, index_manifest_path: str) -> List[IndexManifestEntry]:
        entries = []
        try:
            buffer = BytesIO(file_bytes)
            reader = fastavro.reader(buffer)
            partition_fields = self.table.partition_keys_fields

            for record in reader:
                # Parse deletion vector ranges
                dv_list = record.get('_DELETIONS_VECTORS_RANGES') or []
                file_dv_dict = {}
                for dv_meta_record in dv_list:
                    dv_meta = DeletionVectorMeta(
                        data_file_name=dv_meta_record['f0'],
                        offset=dv_meta_record['f1'],
                        length=dv_meta_record['f2'],
                        cardinality=dv_meta_record.get('_CARDINALITY')
                    )
                    file_dv_dict[dv_meta.data_file_name] = dv_meta

                # Parse global index meta if present
                global_index_meta = self._parse_global_index_meta(
                    record.get('_GLOBAL_INDEX')
                )

                # Create IndexFileMeta
                index_file_meta = IndexFileMeta(
                    index_type=record['_INDEX_TYPE'],
                    file_name=record['_FILE_NAME'],
                    file_size=record['_FILE_SIZE'],
                    row_count=record['_ROW_COUNT'],
                    dv_ranges=file_dv_dict if file_dv_dict else None,
                    external_path=record.get('_EXTERNAL_PATH'),
                    global_index_meta=global_index_meta
                )

                # Create IndexManifestEntry
                entry = IndexManifestEntry(
                    kind=record['_KIND'],
                    partition=GenericRowDeserializer.from_bytes(
                        record['_PARTITION'],
                        partition_fields
                    ),
                    bucket=record['_BUCKET'],
                    index_file=index_file_meta
                )
                entries.append(entry)

        except Exception as e:
            raise RuntimeError(
                f"Failed to read Avro index manifest file {index_manifest_path}: {e}"
            ) from e

        return entries

    def _read_json(
        self, file_bytes: bytes, index_manifest_path: str
    ) -> List[IndexManifestEntry]:
        """Read JSON formatted index manifest (used by Python tests)."""
        import json

        entries = []
        try:
            data = json.loads(file_bytes.decode('utf-8'))
            partition_fields = self.table.partition_keys_fields
            for record in data:
                index_file_data = record.get('index_file', {})
                global_index_data = index_file_data.get('global_index_meta')

                global_index_meta = None
                if global_index_data:
                    global_index_meta = GlobalIndexMeta(
                        row_range_start=global_index_data.get('row_range_start', 0),
                        row_range_end=global_index_data.get('row_range_end', 0),
                        index_field_id=global_index_data.get('index_field_id', 0),
                        extra_field_ids=global_index_data.get('extra_field_ids'),
                        index_meta=global_index_data.get('index_meta'),
                        source_meta=global_index_data.get('source_meta'),
                    )

                index_file_meta = IndexFileMeta(
                    index_type=index_file_data.get('index_type', ''),
                    file_name=index_file_data.get('file_name', ''),
                    file_size=index_file_data.get('file_size', 0),
                    row_count=index_file_data.get('row_count', 0),
                    dv_ranges=None,
                    external_path=index_file_data.get('external_path'),
                    global_index_meta=global_index_meta
                )

                from pypaimon.table.row.generic_row import GenericRow
                partition_values = record.get('partition', [])
                # Use partition key fields from table schema
                partition = GenericRow(partition_values, partition_fields)

                entry = IndexManifestEntry(
                    kind=record.get('kind', 0),
                    partition=partition,
                    bucket=record.get('bucket', 0),
                    index_file=index_file_meta
                )
                entries.append(entry)

        except Exception as e:
            raise RuntimeError(
                f"Failed to read JSON index manifest file {index_manifest_path}: {e}"
            ) from e

        return entries

    def _parse_global_index_meta(self, global_index_record) -> Optional[GlobalIndexMeta]:
        """Parse global index meta from Avro record."""
        if global_index_record is None:
            return None

        return GlobalIndexMeta(
            row_range_start=global_index_record.get('_ROW_RANGE_START', 0),
            row_range_end=global_index_record.get('_ROW_RANGE_END', 0),
            index_field_id=global_index_record.get('_INDEX_FIELD_ID', 0),
            extra_field_ids=global_index_record.get('_EXTRA_FIELD_IDS'),
            index_meta=global_index_record.get('_INDEX_META'),
            source_meta=global_index_record.get('_SOURCE_META'),
        )

    def combine_deletes(
        self,
        previous_name: Optional[str],
        deletes: List[IndexManifestEntry],
    ) -> Optional[str]:
        return self.combine_changes(previous_name, [], deletes)

    def combine_changes(
        self,
        previous_name: Optional[str],
        adds: List[IndexManifestEntry],
        deletes: List[IndexManifestEntry],
    ) -> Optional[str]:
        if not adds and not deletes:
            return previous_name
        current = {}
        previous = _unique_index_entries(self._read_entries(previous_name), current) if previous_name else []
        for entry in deletes:
            meta = entry.index_file
            original = current.pop(_file_key(entry), None)
            if _is_global_index(meta.index_type):
                if original is None:
                    raise RuntimeError(
                        'Trying to delete global index file %s which does not exist.' % meta.file_name)
                _check_same_index_entry(original, entry, deleting=True)

        survivors = [entry for entry in previous if _file_key(entry) in current]
        adds = _unique_index_entries(adds, current)
        check_centroid_deletes(survivors, deletes)
        routers = centroid_routers(adds, survivors)
        if routers:
            ordinary_adds = [entry for entry in adds if not _is_centroid_entry(entry)]
            _validate_retained_global_index_files(routers, ordinary_adds)
            for ranges in _global_index_ranges(routers).values():
                for retained, added in zip(ranges, ranges[1:]):
                    if _row_ranges_intersect(retained.index_file.global_index_meta,
                                             added.index_file.global_index_meta):
                        _raise_global_index_overlap(retained, added)
        _validate_retained_global_index_files(survivors, adds)
        combined = _combine_hash_indexes(survivors, adds, deletes)
        if not combined:
            return None
        return self.write(combined)

    def write(self, entries: List[IndexManifestEntry]) -> str:
        file_name = f"index-manifest-{uuid.uuid4()}"
        path = self._path(file_name)
        file_io = self.table.file_io
        codec = avro_codec(self.table.options.get(py_options.MANIFEST_COMPRESSION))
        records = [self._to_avro_record(e) for e in entries]
        try:
            buffer = BytesIO()
            fastavro.writer(
                buffer, INDEX_MANIFEST_ENTRY_SCHEMA, records,
                codec=codec)
            with file_io.new_output_stream(path) as output_stream:
                output_stream.write(buffer.getvalue())
        except Exception as e:
            file_io.delete_quietly(path)
            raise RuntimeError(
                f"Exception occurs when writing records to {path}. Clean up."
            ) from e
        return file_name

    def _to_avro_record(self, entry: IndexManifestEntry) -> dict:
        index_file = entry.index_file
        dv_ranges = None
        if index_file.dv_ranges:
            dv_ranges = [
                {"f0": dv.data_file_name, "f1": dv.offset, "f2": dv.length,
                 "_CARDINALITY": dv.cardinality}
                for dv in index_file.dv_ranges.values()
            ]
        global_index = None
        if index_file.global_index_meta is not None:
            gim = index_file.global_index_meta
            global_index = {
                "_ROW_RANGE_START": gim.row_range_start,
                "_ROW_RANGE_END": gim.row_range_end,
                "_INDEX_FIELD_ID": gim.index_field_id,
                "_EXTRA_FIELD_IDS": gim.extra_field_ids,
                "_INDEX_META": gim.index_meta,
                "_SOURCE_META": gim.source_meta,
            }
        return {
            "_VERSION": _INDEX_ENTRY_VERSION,
            "_KIND": entry.kind,
            "_PARTITION": GenericRowSerializer.to_bytes(entry.partition),
            "_BUCKET": entry.bucket,
            "_INDEX_TYPE": index_file.index_type,
            "_FILE_NAME": index_file.file_name,
            "_FILE_SIZE": index_file.file_size,
            "_ROW_COUNT": index_file.row_count,
            "_DELETIONS_VECTORS_RANGES": dv_ranges,
            "_EXTERNAL_PATH": index_file.external_path,
            "_GLOBAL_INDEX": global_index,
        }


def _file_key(entry):
    return entry.index_file.index_type, entry.index_file.file_name


def _unique_index_entries(entries, current):
    # Older manifests may repeat identical ADDs. Normalize them before planning
    # deletes, while preserving distinct files belonging to the same sorted run.
    result = []
    for entry in entries:
        key = _file_key(entry)
        if _is_global_index(entry.index_file.index_type) and key in current:
            _check_same_index_entry(current[key], entry)
            continue
        current[key] = entry
        result.append(entry)
    return result


def _check_same_index_entry(previous, entry, *, deleting=False):
    if ((not deleting and previous.kind != entry.kind)
            or previous.partition != entry.partition or previous.bucket != entry.bucket
            or not _same_file_metadata(previous.index_file, entry.index_file)):
        raise RuntimeError(
            'Index file %s metadata does not match the current entry.' % entry.index_file.file_name)


def _same_file_metadata(current: IndexFileMeta, deleted: IndexFileMeta) -> bool:
    # Type and name already matched. Neither the file nor its nested records
    # may delegate a persisted-field check to a client subclass's __eq__.
    if (current.file_size != deleted.file_size or current.row_count != deleted.row_count
            or current.external_path != deleted.external_path):
        return False
    meta = current.global_index_meta
    if meta is None:
        if deleted.global_index_meta is not None:
            return False
    elif not same_fields(GlobalIndexMeta, meta, deleted.global_index_meta):
        return False
    ranges, other = current.dv_ranges, deleted.dv_ranges
    if ranges is None or other is None:
        return ranges is other
    return ranges.keys() == other.keys() and all(
        same_fields(DeletionVectorMeta, dv, other[name]) for name, dv in ranges.items())


def _validate_retained_global_index_files(
    retained_entries: List[IndexManifestEntry],
    added_entries: List[IndexManifestEntry],
) -> None:
    additions = _global_index_ranges(added_entries)
    if not additions:
        return
    for key, ranges in _global_index_ranges(retained_entries).items():
        candidates = iter(additions.get(key, ()))
        added = next(candidates, None)
        for retained in ranges:
            retained_meta = retained.index_file.global_index_meta
            while (added is not None
                   and added.index_file.global_index_meta.row_range_end < retained_meta.row_range_start):
                added = next(candidates, None)
            if added is None:
                break
            if _row_ranges_intersect(retained_meta, added.index_file.global_index_meta):
                _raise_global_index_overlap(retained, added)


def _global_index_ranges(entries):
    groups = defaultdict(list)
    for entry in entries:
        file = entry.index_file
        meta = file.global_index_meta
        if entry.kind != _ADD or meta is None or not _is_global_index(file.index_type):
            continue
        # A centroid group has the same range and fields as its router.
        if meta.is_centroid_index() and not meta.is_centroid_router():
            continue
        groups[tuple(entry.partition.values), file.index_type, index_field_ids(meta)].append(entry)
    for ranges in groups.values():
        ranges.sort(key=lambda entry: entry.index_file.global_index_meta.row_range_start)
    return groups


def _raise_global_index_overlap(retained, added):
    retained_file = retained.index_file
    retained_meta = retained_file.global_index_meta
    added_file = added.index_file
    added_meta = added_file.global_index_meta
    raise RuntimeError(
        "Trying to add global index file %s of type %s for index field %s"
        " with row range [%s, %s], but previous file %s still exists"
        " with overlapping row range [%s, %s]. Remove the previous file first."
        % (added_file.file_name, added_file.index_type, added_meta.index_field_id,
           added_meta.row_range_start, added_meta.row_range_end, retained_file.file_name,
           retained_meta.row_range_start, retained_meta.row_range_end)
    )


def _combine_hash_indexes(retained_entries, added_entries, deleted_entries):
    """Java BucketedCombiner replaces HASH by (partition, bucket, index type).

    Writers submit a complete replacement file, so an ADD need not carry the
    previous file as a DELETE. Each bucket must have a single writer owner.
    """
    def key(entry):
        return tuple(entry.partition.values), entry.bucket

    hash_indexes = {key(entry): entry for entry in retained_entries
                    if entry.index_file.index_type == _HASH_INDEX}
    for entry in deleted_entries:
        if entry.index_file.index_type == _HASH_INDEX:
            hash_indexes.pop(key(entry), None)
    for entry in added_entries:
        if entry.index_file.index_type == _HASH_INDEX:
            hash_indexes[key(entry)] = entry
    return ([entry for entry in retained_entries + added_entries
             if entry.index_file.index_type != _HASH_INDEX]
            + list(hash_indexes.values()))


def _is_global_index(index_type: str) -> bool:
    return index_type not in (IndexManifestFile.DELETION_VECTORS_INDEX, _HASH_INDEX)


def _is_centroid_entry(entry: IndexManifestEntry) -> bool:
    meta = entry.index_file.global_index_meta
    return meta is not None and meta.is_centroid_index()


def _row_ranges_intersect(left, right) -> bool:
    return (
        left.row_range_start <= right.row_range_end
        and right.row_range_start <= left.row_range_end
    )
