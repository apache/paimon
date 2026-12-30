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

from dataclasses import dataclass
from enum import Enum

from pypaimon.common.options.options import Options
from pypaimon.execution.python.common.index_options import IndexOptions
from pypaimon.execution.python.globalindex.vector_index_options import VectorIndexOptions


class PrimaryKeyIndexFamily(str, Enum):
    BTREE = "BTREE"
    BITMAP = "BITMAP"
    VECTOR = "VECTOR"
    FULL_TEXT = "FULL_TEXT"


@dataclass(frozen=True)
class PrimaryKeyIndexDefinition:
    column: str
    field_id: int
    index_type: str
    options: Options
    family: PrimaryKeyIndexFamily


class PrimaryKeyIndexDefinitions:
    def __init__(self, definitions):
        self.definitions = tuple(definitions)

    @staticmethod
    def create(schema):
        return PrimaryKeyIndexDefinitions.from_fields(schema.fields, IndexOptions(Options(dict(schema.options))))

    @staticmethod
    def from_fields(fields, core: IndexOptions):
        """Resolve index definitions from table fields and their effective options."""
        btree = core.btree_index_columns()
        bitmap = core.bitmap_index_columns()
        vector = VectorIndexOptions.columns(core.options)
        full_text = core.full_text_index_columns()
        _validate_columns(btree, core.global_index_columns_option_key("btree"))
        _validate_columns(bitmap, core.global_index_columns_option_key("bitmap"))
        _validate_columns(vector, VectorIndexOptions.columns_option_key(core.options))
        _validate_columns(full_text, core.global_index_columns_option_key("full-text"))
        families = (btree, bitmap, vector, full_text)
        owned = set()
        for columns in families:
            overlap = owned.intersection(columns)
            if overlap:
                raise ValueError("Column '%s' can own at most one primary-key index." % sorted(overlap)[0])
            owned.update(columns)

        definitions = []
        for field in fields:
            if field.name in btree:
                definitions.append(PrimaryKeyIndexDefinition(
                    field.name, field.id, "btree",
                    core.btree_index_options(field.name),
                    PrimaryKeyIndexFamily.BTREE))
            elif field.name in bitmap:
                definitions.append(PrimaryKeyIndexDefinition(
                    field.name, field.id, "bitmap",
                    core.bitmap_index_options(field.name),
                    PrimaryKeyIndexFamily.BITMAP))
            elif field.name in vector:
                resolved = VectorIndexOptions.resolve(core.options, None, field.name)
                definitions.append(PrimaryKeyIndexDefinition(
                    field.name, field.id,
                    resolved.index_type, resolved.options,
                    PrimaryKeyIndexFamily.VECTOR))
            elif field.name in full_text:
                definitions.append(PrimaryKeyIndexDefinition(
                    field.name, field.id, "full-text",
                    core.full_text_index_options(field.name),
                    PrimaryKeyIndexFamily.FULL_TEXT))
        return PrimaryKeyIndexDefinitions(definitions)


def _validate_columns(columns, key):
    seen = set()
    for column in columns:
        if column in seen:
            raise ValueError("%s contains duplicate column '%s'." % (key, column))
        seen.add(column)
