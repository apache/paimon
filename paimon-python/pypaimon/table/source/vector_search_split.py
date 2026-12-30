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

"""Splits of vector search."""

from dataclasses import dataclass, field
from typing import List, Optional

from pypaimon.table.source.search_split import SearchSplit
from pypaimon.index.index_file_meta import IndexFileMeta
from pypaimon.utils.range import Range


class VectorSearchSplit(SearchSplit):
    """Base split of vector search.

    The constructor keeps the historical ``VectorSearchSplit(...)`` shape as
    an alias for an indexed split so existing Python callers/tests continue to
    work while new code can distinguish split implementations with
    ``isinstance``.
    """

    def __new__(cls, *args, **kwargs):
        # Let each dataclass accept its own fields, including dataclasses.replace.
        return object.__new__(IndexVectorSearchSplit if cls is VectorSearchSplit else cls)


@dataclass
class IndexVectorSearchSplit(VectorSearchSplit):
    """Split to read vector index files."""

    row_range_start: int
    row_range_end: int
    vector_index_files: List[IndexFileMeta]
    scalar_index_files: List[IndexFileMeta] = field(default_factory=list)


@dataclass
class RawVectorSearchSplit(VectorSearchSplit):
    """Split to scan raw vectors."""

    row_ranges: List[Range]
    scalar_index_files: List[IndexFileMeta] = field(default_factory=list)
    index_type: Optional[str] = field(default_factory=lambda: None)
    _scalar_prefilter_ranges: List[Range] = field(default_factory=list, repr=False)
    # Metadata only. Partition pruning can leave a raw split without an ANN split.
    _metric_source: Optional[IndexVectorSearchSplit] = field(default=None, repr=False, compare=False)
