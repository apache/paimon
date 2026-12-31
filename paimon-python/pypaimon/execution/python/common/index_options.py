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

"""Resolve Python index implementations and per-column options."""

import json
from typing import List, Optional

from pypaimon.common.options.options import Options


class IndexOptions:
    def __init__(self, options: Options):
        self.options = options

    def btree_index_columns(self) -> List[str]:
        return self.global_index_columns("btree")

    def bitmap_index_columns(self) -> List[str]:
        return self.global_index_columns("bitmap")

    def full_text_index_columns(self) -> List[str]:
        return self.global_index_columns("full-text")

    def global_index_types(self) -> List[str]:
        prefix = "global-index."
        return sorted({key[len(prefix):key.rfind('.')]
                       for key in self.options.to_map()
                       if key.startswith(prefix) and key.endswith((".index-columns", ".index-column"))
                       and key.rfind('.') >= len(prefix)})

    @staticmethod
    def _is_vector_index_type(index_type: str) -> bool:
        return index_type not in ("btree", "bitmap", "multivalue", "fm", "full-text")

    def global_index_columns(self, index_type: str) -> List[str]:
        values = self.options.to_map()
        columns = values.get("global-index.%s.index-columns" % index_type)
        if columns is None:
            columns = values.get("global-index.%s.index-column" % index_type)
        if columns is None:
            columns = values.get("pk-%s.index.columns" % index_type)
        return self._index_columns(columns)

    def global_index_columns_option_key(self, index_type: str) -> str:
        values = self.options.to_map()
        for suffix in ("index-columns", "index-column"):
            key = "global-index.%s.%s" % (index_type, suffix)
            if values.get(key) is not None:
                return key
        legacy = "pk-%s.index.columns" % index_type
        return legacy if values.get(legacy) is not None else "global-index.%s.index-columns" % index_type

    @staticmethod
    def _index_columns(columns) -> List[str]:
        return [] if columns is None else [column.strip() for column in str(columns).split(',')]

    @staticmethod
    def _field_index_option_keys(index_type: str, column: str):
        field = "fields.%s." % column
        family = "vector" if IndexOptions._is_vector_index_type(index_type) else index_type
        return (field + "index-options", field + "global-index.%s.index-options" % family,
                field + "pk-%s.index.options" % family)

    def global_index_options(self, index_type: Optional[str], column: str) -> Options:
        """Resolve the same implementation and field options for either table mode."""
        values = dict(self.options.to_map())
        if index_type is None:
            return Options(values)
        vector = self._is_vector_index_type(index_type)
        prefix = index_type + ("." if vector or index_type == "full-text" else "-index.")
        field_prefix = "fields.%s." % column
        keys = self._field_index_option_keys(index_type, column)
        option_key = next((key for key in keys if values.get(key) is not None), keys[-1])
        shared = option_key == keys[0]
        serialized = values.get(option_key)
        if serialized is not None and str(serialized).strip():
            try:
                parsed = json.loads(serialized)
            except (TypeError, ValueError) as exc:
                raise ValueError("%s must be a JSON object of option key-value pairs." % option_key) from exc
            if not isinstance(parsed, dict):
                raise ValueError("%s must be a JSON object of option key-value pairs." % option_key)
            for key, value in parsed.items():
                if not key.strip() or value is None:
                    raise ValueError("%s contains an invalid option." % option_key)
                if isinstance(value, bool):
                    value = str(value).lower()
                elif index_type == 'full-text' and isinstance(value, list):
                    value = ';'.join(str(item) for item in value)
                qualified = key if key.startswith((prefix, "fields.")) else prefix + key
                previous = values.get(qualified)
                if not shared and previous is not None and previous != str(value):
                    raise ValueError("%s defines conflicting values for %s." % (option_key, qualified))
                values[qualified] = str(value)
                if vector and qualified.startswith(prefix):
                    short_key = qualified[len(prefix):]
                    if shared or option_key == keys[1] or short_key == "sharding":
                        values[field_prefix + short_key] = str(value)
        return Options(values)

    def full_text_index_options(self, column: str) -> Options:
        return Options({key: value for key, value in self.global_index_options(
            "full-text", column).to_map().items() if key.startswith("full-text.")})

    def btree_index_options(self, column: str) -> Options:
        return self._sorted_index_options(column, "btree")

    def bitmap_index_options(self, column: str) -> Options:
        return self._sorted_index_options(column, "bitmap")

    def _sorted_index_options(self, column: str, index_type: str) -> Options:
        resolved = self.global_index_options(index_type, column).to_map()
        resolved.pop("sorted-index.records-per-file", None)
        resolved.pop("sorted-index.records-per-range", None)
        return Options(resolved)
