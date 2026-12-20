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

"""Java DataEvolutionIndexSourceMeta stored in GlobalIndexMeta.source_meta."""

import json
import struct
from dataclasses import dataclass
from typing import Dict, Optional


@dataclass(frozen=True)
class DataEvolutionIndexSourceMeta:
    scan_snapshot_id: int
    source_schema_id: Optional[int] = None
    extra_field_index_types: Optional[Dict[int, str]] = None

    MAGIC = 0x44454958
    VERSION = 1
    VERSION_WITH_SCHEMA = 2
    _SNAPSHOT = struct.Struct('>iiq')
    _SNAPSHOT_AND_SCHEMA = struct.Struct('>iiqq')
    _INT = struct.Struct('>i')

    def __post_init__(self):
        if self.scan_snapshot_id <= 0:
            raise ValueError('Scan snapshot id must be positive.')
        if self.source_schema_id is not None and self.source_schema_id < -1:
            raise ValueError('Source schema id must be -1 or non-negative.')
        if self.extra_field_index_types and self.source_schema_id is None:
            raise ValueError('Extra field index types require source schema metadata.')
        if self.extra_field_index_types and any(
                not isinstance(field, int) or field < 0 or not isinstance(kind, str) or not kind
                for field, kind in self.extra_field_index_types.items()):
            raise ValueError('Invalid extra field index types.')

    def serialize(self):
        if self.source_schema_id is None:
            return self._SNAPSHOT.pack(self.MAGIC, self.VERSION, self.scan_snapshot_id)
        encoded = self._SNAPSHOT_AND_SCHEMA.pack(
            self.MAGIC, self.VERSION_WITH_SCHEMA, self.scan_snapshot_id, self.source_schema_id)
        if self.extra_field_index_types:
            types = json.dumps(self.extra_field_index_types, sort_keys=True,
                               separators=(',', ':')).encode('utf-8')
            encoded += self._INT.pack(len(types)) + types
        return encoded

    @classmethod
    def is_data_evolution_meta(cls, data):
        return data is not None and len(data) >= 4 and data[:4] == b'DEIX'

    @classmethod
    def deserialize(cls, data):
        if not cls.is_data_evolution_meta(data) or len(data) < 8:
            raise ValueError('Invalid data-evolution index source metadata.')
        _, version = struct.unpack_from('>ii', data)
        if version == cls.VERSION:
            codec = cls._SNAPSHOT
        elif version == cls.VERSION_WITH_SCHEMA:
            codec = cls._SNAPSHOT_AND_SCHEMA
        else:
            raise ValueError('Unsupported data-evolution index source version: {}.'.format(version))
        if len(data) < codec.size:
            raise ValueError('Invalid data-evolution index source metadata.')
        source = codec.unpack_from(data)[2:]
        if len(data) == codec.size:
            return cls(*source)
        if version != cls.VERSION_WITH_SCHEMA or len(data) <= codec.size + cls._INT.size:
            raise ValueError('Invalid data-evolution index source metadata.')
        length = cls._INT.unpack_from(data, codec.size)[0]
        offset = codec.size + cls._INT.size
        if len(data) - offset != length:
            raise ValueError('Invalid extra field index type metadata length.')
        types = json.loads(data[offset:].decode('utf-8'))
        if not isinstance(types, dict):
            raise ValueError('Invalid extra field index types.')
        return cls(source[0], source[1], {int(field): value for field, value in types.items()})
